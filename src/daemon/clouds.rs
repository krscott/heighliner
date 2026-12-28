//! The daemon's side of Cloud Folders: their status, and what users ask of
//! this Node's.

use std::collections::BTreeSet;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};

use super::Remote;
use super::api::{Answer, Api, Refusal, rejected};
use crate::api::{CloudStatus, SyncCloud};
use crate::cloud::login::Options;
use crate::cloud::run::{Ask, Clouds};
use crate::cloud::{CloudFolder, CloudName, CloudStates, Remedy, TroubleKind, remedy};
use crate::config::Config;
use crate::hlc::Timestamp;
use crate::model::NodeId;
use crate::tailscale::LocalApi;

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route("/api/v1/clouds/{name}/sync", post(sync::<T>))
        .route("/api/v1/clouds/{name}/login", post(login::<T>))
        .with_state(api)
}

/// Every Node's Cloud Folders, `me`'s first, as their Nodes last said they
/// go, `mine` being how `me`'s do, and the problems that shows at `now`.
/// Another Node's are judged as of when its states were read.
pub(super) fn status(
    config: &Config,
    me: &NodeId,
    mine: Option<CloudStates>,
    remote: &Remote,
    name_of: impl Fn(&NodeId) -> Option<String>,
    now: Timestamp,
) -> (Vec<CloudStatus>, Vec<String>) {
    let mut clouds: Vec<CloudStatus> = Vec::new();
    for (node, declared) in &config.clouds {
        let read = remote.states.get(node);
        let states = if node == me {
            mine.as_ref()
        } else {
            read.and_then(|(_, read)| read.clouds.as_ref())
        };
        clouds.extend(declared.folders.iter().map(|(name, cloud)| CloudStatus {
            node: node.clone(),
            node_name: name_of(node),
            name: name.clone(),
            cloud: cloud.clone(),
            departed: config.departed.contains(node),
            read_at: read.filter(|_| node != me).map(|(read_at, _)| *read_at),
            state: states.and_then(|states| states.get(name)).cloned(),
        }));
    }
    clouds.sort_by(|a, b| {
        let key = |cloud: &CloudStatus| {
            (
                cloud.node != *me,
                cloud.node_name.clone(),
                cloud.node.clone(),
                cloud.name.clone(),
            )
        };
        key(a).cmp(&key(b))
    });
    let mut problems = Vec::new();
    // Syncing brings the same conflicting files to every Node.
    let mut conflicting = BTreeSet::new();
    for shown in clouds.iter().filter(|shown| !shown.departed) {
        let Some(state) = &shown.state else { continue };
        let (name, cloud, node) = (&shown.name, &shown.cloud, shown.node_name());
        if let Some(trouble) = state
            .problem(shown.read_at.unwrap_or(now))
            .filter(|_| !cloud.paused)
        {
            let what = match trouble.kind {
                TroubleKind::Files => "",
                _ => "isn't syncing: ",
            };
            let mut text = format!("cloud folder {name} on {node} {what}{}", trouble.message);
            if let Some(Remedy { lead, command }) = remedy(trouble.kind, name) {
                text.push_str(&format!("; {lead} `{command}` on {node}"));
            }
            problems.push(text);
        }
        if state.conflicts > 0 && conflicting.insert((name, cloud.place())) {
            let files = match state.conflicts {
                1 => "a file".to_owned(),
                files => format!("{files} files"),
            };
            problems.push(format!(
                "cloud folder {name} on {node} kept both versions of {files} changed on both sides; delete or rename each .conflict copy once you've kept what you need"
            ));
        }
    }
    (clouds, problems)
}

async fn sync<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(name): Path<CloudName>,
    sync: Result<Json<SyncCloud>, JsonRejection>,
) -> Answer<()> {
    let Json(SyncCloud { approve }) = sync.map_err(rejected)?;
    Ok(Json(api.sync_cloud(&name, approve)?))
}

async fn login<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(name): Path<CloudName>,
    login: Result<Json<Options>, JsonRejection>,
) -> Answer<()> {
    let Json(login) = login.map_err(rejected)?;
    let (clouds, cloud) = api.own_cloud(&name)?;
    if login.get("type").map(String::as_str) != Some(cloud.service.as_str()) {
        return Err(Refusal(
            StatusCode::CONFLICT,
            format!("the login isn't for {}, which {name} is in", cloud.service),
        ));
    }
    clouds.login(&name, login).await.map_err(|error| {
        Refusal(
            StatusCode::BAD_GATEWAY,
            format!("can't keep the login: {error}"),
        )
    })?;
    Ok(Json(()))
}

impl<T> Api<T> {
    /// Has one of this Node's Cloud Folders synced now, and if `approve`,
    /// however much that deletes.
    pub(super) fn sync_cloud(&self, name: &CloudName, approve: bool) -> Result<(), Refusal> {
        let (clouds, cloud) = self.own_cloud(name)?;
        if cloud.paused {
            return Err(Refusal(
                StatusCode::CONFLICT,
                format!("{name} is paused in this Node's config file"),
            ));
        }
        let ask = if approve { Ask::Approve } else { Ask::Sync };
        clouds
            .ask(name, ask)
            .map_err(|error| Refusal(StatusCode::CONFLICT, error))
    }

    /// How the Cloud Folders of this Node, `me`, go.
    pub(super) fn cloud_states(&self, config: &Config, me: &NodeId) -> Option<CloudStates> {
        let clouds = self.clouds.as_ref()?;
        let declared = config.clouds.get(me);
        Some(declared.map_or_else(CloudStates::new, |declared| clouds.states(declared)))
    }

    fn own_cloud(&self, name: &CloudName) -> Result<(&Clouds, CloudFolder), Refusal> {
        let clouds = self.clouds.as_deref();
        let declared = {
            let db = self.db.lock().unwrap();
            let own = db.config().clouds.remove(db.node());
            own.and_then(|mut own| own.folders.remove(name))
        };
        clouds.zip(declared).ok_or_else(|| {
            Refusal(
                StatusCode::NOT_FOUND,
                format!("this Node's config file declares no Cloud Folder named {name}"),
            )
        })
    }
}
