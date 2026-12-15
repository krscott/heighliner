//! The Fleet's TVs: each Node controls the TVs its config file declares,
//! and lists them for the others (ADR-0009). Actions on a TV go to the
//! Node that declares it.
//!
//! Actions run in tasks of their own, so that a client that gives up can't
//! cut one short, as while waiting for a TV to come on.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};

use super::api::{Api, Refusal, rejected};
use crate::api::{self, FleetTv, FleetTvs, Reach, Status, TvNode};
use crate::protocol::{self, NodeTvs};
use crate::tailscale::LocalApi;
use crate::tv::{self, Action, App, Input, Tv, TvName};

/// How long another Node may take to list its TVs.
const LIST_TIMEOUT: Duration = Duration::from_secs(4);

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(api::TVS, get(list::<T>))
        .route("/api/v1/tvs/{tv}", post(act::<T>))
        .route("/api/v1/tvs/{tv}/apps", get(apps::<T>))
        .route("/api/v1/tvs/{tv}/inputs", get(inputs::<T>))
        .route(protocol::TVS_PATH, get(node_list::<T>))
        .with_state(api)
}

/// The status a failed action on a TV is answered with.
fn refusal(error: tv::Error) -> Refusal {
    use tv::Error;
    let status = match &error {
        Error::Changed => StatusCode::CONFLICT,
        Error::TooLong => StatusCode::BAD_REQUEST,
        Error::Wake(_) => StatusCode::INTERNAL_SERVER_ERROR,
        Error::Unreachable(_)
        | Error::Pairing(_)
        | Error::Tls(_)
        | Error::NoMac(_)
        | Error::Failed(_)
        | Error::DidNotWake(_) => StatusCode::BAD_GATEWAY,
    };
    Refusal(status, error.to_string())
}

impl<T: LocalApi + Clone> Api<T> {
    /// The TVs this Node's config file declares.
    pub(super) fn own_tvs(&self) -> BTreeMap<TvName, Tv> {
        self.declarations.lock().unwrap().tvs()
    }

    /// The TVs of every Node of `status` that its latest round reached,
    /// this one first, asked at once.
    pub(super) async fn fleet_tvs(&self, status: Status) -> FleetTvs {
        let asking =
            status
                .nodes
                .into_iter()
                .filter(|node| !node.departed)
                .map(|node| async move {
                    let answer = match (&node.reach, node.ip) {
                        (Reach::Here, _) => Ok(self.own_tvs()),
                        (Reach::Live { .. }, Some(ip)) => {
                            let at = SocketAddr::new(ip, self.port);
                            match protocol::tvs(at, LIST_TIMEOUT).await {
                                Ok(NodeTvs { tvs }) => Ok(tvs),
                                Err(error) if error.is_not_found() => {
                                    Err("runs an older heighliner that has no TVs; upgrade it"
                                        .to_owned())
                                }
                                Err(error) if error.is_unreachable() => {
                                    Err("can't be reached".to_owned())
                                }
                                Err(error) => Err(format!("can't list its TVs: {error}")),
                            }
                        }
                        (Reach::Incompatible { .. }, _) => {
                            Err("speaks another version of the Node protocol".to_owned())
                        }
                        _ => Err("can't be reached".to_owned()),
                    };
                    (node.node, node.name, answer)
                });
        let mut view = FleetTvs {
            nodes: Vec::new(),
            tvs: Vec::new(),
        };
        for (node, name, answer) in futures_util::future::join_all(asking).await {
            let (tvs, problem) = match answer {
                Ok(tvs) => (tvs, None),
                Err(problem) => (BTreeMap::new(), Some(problem)),
            };
            view.tvs.extend(tvs.into_iter().map(|(name, tv)| FleetTv {
                node: node.clone(),
                name,
                tv,
            }));
            view.nodes.push(TvNode {
                node,
                name,
                problem,
            });
        }
        view
    }

    /// This Node's TV that `name` names, or why there's none, saying which
    /// Nodes have one by that name.
    pub(super) async fn own_tv(&self, name: &str) -> Result<(TvName, Tv), Refusal> {
        let not_found = |message: String| Refusal(StatusCode::NOT_FOUND, message);
        let name = TvName::new(name).map_err(not_found)?;
        if let Some(tv) = self.own_tvs().remove(&name) {
            return Ok((name, tv));
        }
        let view = self.fleet_tvs(self.status().await).await;
        let elsewhere: Vec<&str> = view
            .tvs
            .iter()
            .filter(|tv| tv.name == name)
            .map(|tv| view.node_name(&tv.node))
            .collect();
        Err(not_found(match &elsewhere[..] {
            [] => format!("no Node that could be asked declares a TV named {name}"),
            nodes => format!(
                "this Node declares no TV named {name}; {} does, so ask it, as with --on {}",
                nodes.join(" and "),
                nodes[0]
            ),
        }))
    }

    /// Carries out `action` on this Node's TV `name`, to the end even if
    /// the request is dropped.
    pub(super) async fn act_on_tv(&self, name: &str, action: Action) -> Result<(), Refusal> {
        let (name, tv) = self.own_tv(name).await?;
        let api = self.clone();
        tokio::spawn(async move {
            api.tvs
                .act_if_declared(&name, &tv, action, || api.own_tvs().get(&name) == Some(&tv))
                .await
        })
        .await
        .expect("TV actions don't panic")
        .map_err(refusal)
    }
}

async fn list<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Json<FleetTvs> {
    Json(api.fleet_tvs(api.status().await).await)
}

async fn act<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(tv): Path<String>,
    action: Result<Json<Action>, JsonRejection>,
) -> Result<Json<api::Done>, Refusal> {
    let Json(action) = action.map_err(rejected)?;
    api.act_on_tv(&tv, action).await?;
    Ok(Json(api::Done::default()))
}

async fn apps<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(tv): Path<String>,
) -> Result<Json<Vec<App>>, Refusal> {
    let (name, tv) = api.own_tv(&tv).await?;
    api.tvs.apps(&name, &tv).await.map(Json).map_err(refusal)
}

async fn inputs<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(tv): Path<String>,
) -> Result<Json<Vec<Input>>, Refusal> {
    let (name, tv) = api.own_tv(&tv).await?;
    let inputs = api.tvs.inputs(&name, &tv).await.map_err(refusal)?;
    Ok(Json(inputs))
}

async fn node_list<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Json<NodeTvs> {
    Json(NodeTvs { tvs: api.own_tvs() })
}
