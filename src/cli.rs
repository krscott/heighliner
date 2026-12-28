//! The command line's client of this Node's daemon (see [`crate::api`]).
//!
//! It reaches the daemon at this device's Tailscale address, as any other
//! client does, and leaves every decision to it.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::{Method, Request, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::TcpStream;

use crate::api::{
    self, AddReplica, Reach, Refused, Replication, SetPaused, Status, Track, Tracked,
};
use crate::app::{AppName, AppState};
use crate::cloud::{self, CloudName, Remedy, TroubleKind};
use crate::http::{self, BoxError};
use crate::model::{Direction, NodeId, ReplicaState};
use crate::tailscale::{self, LocalApi};
use crate::tv::{Action, App, Input, TvName};

/// How long a request may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// How long the daemon may take to act on a Peripheral, which can involve
/// another Node scanning for it, then pairing and connecting it.
const PERIPHERAL_TIMEOUT: Duration = Duration::from_secs(300);

/// How long the daemon may take to act on a TV, which can involve waiting
/// for someone to accept its pairing prompt, then waking it and selecting an app or input.
const TV_TIMEOUT: Duration = Duration::from_secs(210);

/// How long connecting to one of the daemon's addresses may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug)]
pub enum Error {
    Tailscale(tailscale::Error),
    /// This device, or the Node asked for, has no Tailscale address.
    NoAddress,
    /// No Node, or more than one, has that name.
    UnknownNode(String),
    Connect {
        addr: SocketAddr,
        source: io::Error,
    },
    Http {
        addr: SocketAddr,
        source: BoxError,
    },
    Timeout {
        addr: SocketAddr,
    },
    /// The daemon refused the request.
    Refused {
        status: StatusCode,
        message: String,
    },
    Decode {
        source: serde_json::Error,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tailscale(error) => write!(f, "can't ask Tailscale for this device: {error}"),
            Self::UnknownNode(name) => {
                write!(
                    f,
                    "no one Node of the owner's on the tailnet is named {name}"
                )
            }
            Self::NoAddress => f.write_str("the device has no Tailscale address; is Tailscale up?"),
            Self::Connect { addr, source } => write!(
                f,
                "can't reach this Node's daemon at {addr}: {source}; is it running, and are you running this as heighliner's user?"
            ),
            Self::Http { addr, source } => write!(f, "talking to the daemon at {addr}: {source}"),
            Self::Timeout { addr } => write!(f, "the daemon at {addr} didn't answer in time"),
            Self::Refused { message, .. } => f.write_str(message),
            Self::Decode { source } => write!(f, "the daemon's answer can't be read: {source}"),
        }
    }
}

impl std::error::Error for Error {}

/// This Node's daemon.
pub struct Client {
    /// The device's Tailscale addresses, tried in turn, starting with the
    /// one that last connected.
    addrs: Vec<SocketAddr>,
    last: AtomicUsize,
    me: NodeId,
    dns_name: String,
    name: String,
    /// Whether the daemon is this device's.
    here: bool,
}

impl Client {
    /// The daemon on this device, or on the Node `on` names by machine
    /// name or node ID, serving on `port`.
    pub async fn connect(
        tailscale: &impl LocalApi,
        port: u16,
        on: Option<&str>,
    ) -> Result<Self, Error> {
        let (device, here) = match on {
            None => (
                tailscale.this_device().await.map_err(Error::Tailscale)?,
                true,
            ),
            Some(name) => {
                let tailnet = tailscale.status().await.map_err(Error::Tailscale)?;
                let mut matching = std::iter::once(tailnet.me())
                    .chain(tailnet.owned_devices())
                    .filter(|device| device.name == name || device.id.as_str() == name);
                match (matching.next(), matching.next()) {
                    (Some(device), None) => (device.clone(), device.id == tailnet.me().id),
                    _ => return Err(Error::UnknownNode(name.to_owned())),
                }
            }
        };
        if device.ips.is_empty() {
            return Err(Error::NoAddress);
        }
        Ok(Self {
            addrs: device
                .ips
                .iter()
                .map(|ip| SocketAddr::new(*ip, port))
                .collect(),
            last: AtomicUsize::new(0),
            me: device.id,
            dns_name: device.dns_name,
            name: device.name,
            here,
        })
    }

    /// The Node whose daemon this is.
    pub fn me(&self) -> &NodeId {
        &self.me
    }

    /// Its machine name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether the daemon is this device's, whose paths are this machine's.
    pub fn is_here(&self) -> bool {
        self.here
    }

    /// The daemon's web UI, at the address that last connected.
    pub async fn url(&self) -> String {
        let port: Result<Option<u16>, _> = self
            .call(Method::GET, crate::api::HTTPS_PORT, None::<&()>)
            .await;
        if let Ok(Some(port)) = port
            && !self.dns_name.is_empty()
        {
            return format!("https://{}:{port}/", self.dns_name);
        }
        format!("http://{}/", self.addrs[self.last.load(Ordering::Relaxed)])
    }

    pub async fn conflicts(&self) -> Result<api::Conflicts, Error> {
        self.call(Method::GET, api::CONFLICTS, None::<&()>).await
    }

    pub async fn keep(&self, resolve: &api::Resolve) -> Result<(), Error> {
        self.call(Method::POST, api::KEEP, Some(resolve)).await
    }

    pub async fn swap(&self, resolve: &api::Resolve) -> Result<(), Error> {
        self.call(Method::POST, api::SWAP, Some(resolve)).await
    }

    pub async fn forget(&self, node: crate::model::NodeId) -> Result<(), Error> {
        let request = api::Forget {
            node,
            confirm: true,
        };
        self.call(Method::POST, api::FORGET, Some(&request)).await
    }

    pub async fn audio(&self) -> Result<Vec<api::AudioDevice>, Error> {
        self.call(Method::GET, api::AUDIO, None::<&()>).await
    }

    pub async fn change_audio(&self, action: &api::AudioAction) -> Result<(), Error> {
        self.call(Method::POST, api::AUDIO, Some(action)).await
    }

    pub async fn peripherals(&self) -> Result<api::Peripherals, Error> {
        self.call(Method::GET, api::PERIPHERALS, None::<&()>).await
    }

    /// Carries out `action` on `peripheral`, which can take a while, as
    /// when pairing scans for it.
    pub async fn act_on_peripheral(
        &self,
        peripheral: &str,
        action: &api::PeripheralAction,
    ) -> Result<api::Done, Error> {
        let path = api::peripheral(peripheral);
        self.call_for(Method::POST, &path, Some(action), PERIPHERAL_TIMEOUT)
            .await
    }

    pub async fn tvs(&self) -> Result<api::FleetTvs, Error> {
        self.call(Method::GET, api::TVS, None::<&()>).await
    }

    /// Carries out `action` on the daemon's TV `tv`, which can take a
    /// while, as when it waits for its pairing prompt to be accepted.
    pub async fn act_on_tv(&self, tv: &TvName, action: &Action) -> Result<(), Error> {
        self.call_for::<api::Done>(Method::POST, &api::tv(tv), Some(action), TV_TIMEOUT)
            .await
            .map(drop)
    }

    /// The apps of the daemon's TV `tv`.
    pub async fn tv_apps(&self, tv: &TvName) -> Result<Vec<App>, Error> {
        self.call_for(Method::GET, &api::tv_apps(tv), None::<&()>, TV_TIMEOUT)
            .await
    }

    /// The inputs of the daemon's TV `tv`.
    pub async fn tv_inputs(&self, tv: &TvName) -> Result<Vec<Input>, Error> {
        self.call_for(Method::GET, &api::tv_inputs(tv), None::<&()>, TV_TIMEOUT)
            .await
    }

    /// Has the daemon's Node serve what listens on its localhost's
    /// `local_port` as an App.
    pub async fn add_app(
        &self,
        name: AppName,
        local_port: NonZeroU16,
    ) -> Result<api::AppStatus, Error> {
        let add = api::AddApp { name, local_port };
        self.call(Method::POST, api::APPS, Some(&add)).await
    }

    pub async fn remove_app(&self, name: &AppName) -> Result<(), Error> {
        self.call(Method::DELETE, &api::app(name), None::<&()>)
            .await
    }

    /// Has the daemon's Node sync its Cloud Folder `name` now, and if
    /// `approve`, however much that deletes.
    pub async fn sync_cloud(&self, name: &CloudName, approve: bool) -> Result<(), Error> {
        let sync = api::SyncCloud { approve };
        self.call(Method::POST, &api::cloud_sync(name), Some(&sync))
            .await
    }

    /// Has this Node keep `login` for its Cloud Folder `name`.
    pub async fn log_in_to_cloud(
        &self,
        name: &CloudName,
        login: &cloud::login::Options,
    ) -> Result<(), Error> {
        self.call(Method::POST, &api::cloud_login(name), Some(login))
            .await
    }

    async fn call<R: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&impl Serialize>,
    ) -> Result<R, Error> {
        self.call_for(method, path, body, TIMEOUT).await
    }

    /// Sends a request, and waits up to `timeout` for its answer.
    async fn call_for<R: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&impl Serialize>,
        timeout: Duration,
    ) -> Result<R, Error> {
        let body = body.map_or_else(Bytes::new, |body| {
            Bytes::from(serde_json::to_vec(body).expect("requests serialize"))
        });
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .body(Full::new(body))
            .expect("a valid request");
        // The daemon may not have every address, so each is tried until
        // one connects; the request is sent only once.
        let mut connected = None;
        let mut failed = None;
        let first = self.last.load(Ordering::Relaxed);
        for i in (first..self.addrs.len()).chain(0..first) {
            let addr = self.addrs[i];
            match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    self.last.store(i, Ordering::Relaxed);
                    connected = Some((addr, stream));
                    break;
                }
                Ok(Err(source)) => failed = Some(Error::Connect { addr, source }),
                Err(_) => failed = Some(Error::Timeout { addr }),
            }
        }
        let Some((addr, stream)) = connected else {
            return Err(failed.expect("an address was tried"));
        };
        let host = addr.to_string();
        let exchange = http::send(stream, &host, request);
        let (status, body) = tokio::time::timeout(timeout, exchange)
            .await
            .map_err(|_| Error::Timeout { addr })?
            .map_err(|source| Error::Http { addr, source })?;
        if !status.is_success() {
            let message = match serde_json::from_slice::<Refused>(&body) {
                Ok(refused) => refused.error,
                Err(_) => match String::from_utf8_lossy(&body).trim() {
                    "" => format!("the daemon refused: {status}"),
                    text => format!("the daemon refused: {text}"),
                },
            };
            return Err(Error::Refused { status, message });
        }
        serde_json::from_slice(&body).map_err(|source| Error::Decode { source })
    }

    pub async fn status(&self) -> Result<Status, Error> {
        self.call(Method::GET, api::STATUS, None::<&()>).await
    }

    pub async fn track(&self, track: &Track) -> Result<Tracked, Error> {
        self.call(Method::POST, api::ITEMS, Some(track)).await
    }

    pub async fn add_replica(&self, item: &str, add: &AddReplica) -> Result<(), Error> {
        self.call(Method::POST, &api::replicas(item), Some(add))
            .await
    }

    pub async fn remove_replica(&self, item: &str, node: &str) -> Result<(), Error> {
        self.call(Method::DELETE, &api::replica(item, node), None::<&()>)
            .await
    }

    pub async fn untrack(&self, item: &str) -> Result<(), Error> {
        self.call(Method::DELETE, &api::item(item), None::<&()>)
            .await
    }

    pub async fn pause_item(&self, item: &str, paused: bool) -> Result<(), Error> {
        self.call(Method::PATCH, &api::item(item), Some(&SetPaused { paused }))
            .await
    }

    pub async fn pause_replica(&self, item: &str, node: &str, paused: bool) -> Result<(), Error> {
        let path = api::replica(item, node);
        self.call(Method::PATCH, &path, Some(&SetPaused { paused }))
            .await
    }

    pub async fn create_database(
        &self,
        create: &api::CreateDatabase,
    ) -> Result<api::DeclaredDatabase, Error> {
        self.call(Method::POST, api::DATABASES, Some(create)).await
    }

    pub async fn add_database(
        &self,
        database: &str,
        add: &api::AddDatabase,
    ) -> Result<api::DeclaredDatabase, Error> {
        self.call(Method::POST, &api::database_nodes(database), Some(add))
            .await
    }

    /// Pauses or resumes `database` on `node`, or on every Node that
    /// declares it if none.
    pub async fn pause_database(
        &self,
        database: &str,
        node: Option<&str>,
        paused: bool,
    ) -> Result<(), Error> {
        let path = match node {
            Some(node) => api::database_node(database, node),
            None => api::database(database),
        };
        self.call(Method::PATCH, &path, Some(&SetPaused { paused }))
            .await
    }

    pub async fn remove_database(
        &self,
        database: &str,
        node: &str,
    ) -> Result<api::RemovedDatabase, Error> {
        let path = api::database_node(database, node);
        self.call(Method::DELETE, &path, None::<&()>).await
    }
}

/// A `[node:]path` argument, split. A path on the daemon's Node, which
/// `local` names (by machine name or node ID) or which has no node, is
/// made absolute from `cwd`, if this is that Node, when it is relative,
/// with each `..` resolved on this machine; `~` is left for the daemon.
pub fn node_path(argument: &str, cwd: Option<&Path>, local: &[&str]) -> (Option<String>, String) {
    let here = |path: &str| match cwd {
        _ if path == "~" || path.starts_with("~/") => path.to_owned(),
        Some(cwd) => api::normalize(&resolve_parents(&cwd.join(path)).to_string_lossy()),
        None if path.starts_with('/') => api::normalize(path),
        None => path.to_owned(),
    };
    match argument.split_once(':') {
        Some((node, path))
            if !node.is_empty()
                && !node.contains('/')
                && !argument.starts_with(['/', '~', '.']) =>
        {
            if local.contains(&node) {
                (None, here(path))
            } else {
                (Some(node.to_owned()), path.to_owned())
            }
        }
        _ => (None, here(argument)),
    }
}

/// `path` with each `..` resolved as the filesystem does, after following
/// the symlinks before it, as far as the path exists.
fn resolve_parents(path: &Path) -> PathBuf {
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                if let Ok(real) = std::fs::canonicalize(&resolved) {
                    resolved = real;
                }
                resolved.pop();
            }
            component => resolved.push(component),
        }
    }
    resolved
}

/// `status` as text, one Item and its Replicas after another, then each
/// Database.
pub fn format_status(status: &Status) -> String {
    let mut out = String::new();
    if status.items.is_empty() {
        out.push_str("No items are tracked.\n");
    }
    for item in &status.items {
        let direction = match &item.direction {
            Some(Direction::OneWay { source }) => {
                let name = item
                    .replicas
                    .iter()
                    .find(|replica| &replica.node == source)
                    .and_then(|replica| replica.node_name.as_deref())
                    .unwrap_or(source.as_str());
                format!("one-way from {name}")
            }
            Some(Direction::TwoWay) => "two-way".to_owned(),
            None => item.no_direction().to_owned(),
        };
        let mut flags = String::new();
        for (set, flag) in [
            (item.paused, ", paused"),
            (item.inconsistent, ", replicas disagree"),
            (item.duplicate_name, ", name shared"),
        ] {
            if set {
                flags.push_str(flag);
            }
        }
        out.push_str(&format!(
            "{} ({}, {direction}{flags})\n",
            item.name, item.id
        ));
        match &item.replication {
            Replication::Full => out.push_str("  fully replicated\n"),
            Replication::Unconfirmed { oldest: Some(at) } => out.push_str(&format!(
                "  not confirmed fully replicated; the oldest confirmation is from {at}\n"
            )),
            Replication::Unconfirmed { oldest: None } => out.push_str(
                "  not confirmed fully replicated; a replica was never confirmed current\n",
            ),
        }
        if !item.excludes.is_empty() {
            out.push_str(&format!("  excludes {}\n", item.excludes.join(" ")));
        }
        for replica in &item.replicas {
            let node = replica
                .node_name
                .as_deref()
                .unwrap_or(replica.node.as_str());
            let mut line = format!("  {node}:{} {}", replica.path, replica.role);
            if replica.departed {
                line.push_str(", departed");
            }
            if status.offline(&replica.node) {
                line.push_str(", offline");
            }
            if replica.paused {
                line.push_str(", paused");
            }
            let partly = if replica.state == Some(ReplicaState::Current) && !replica.every_sender {
                " with only the senders it reaches"
            } else {
                ""
            };
            match (&replica.state, replica.state_read_at) {
                (Some(state), None) => line.push_str(&format!(", {state}{partly}")),
                (Some(state), Some(at)) => {
                    line.push_str(&format!(", {state}{partly} (as of {at})"));
                }
                (None, _) => {}
            }
            out.push_str(&line);
            out.push('\n');
        }
    }
    if !status.backups.is_empty() {
        out.push_str("Backups:\n");
    }
    for backup in &status.backups {
        let node = backup.node_name.as_deref().unwrap_or(backup.node.as_str());
        let offline = status.offline(&backup.node);
        let mut flags = String::new();
        if offline {
            flags.push_str(", offline");
        }
        if backup.departed {
            flags.push_str(", departed");
        }
        if backup.unscheduled.is_some() {
            flags.push_str(", can't run");
        }
        if let Some(at) = backup.read_at {
            flags.push_str(&format!(", as of {at}"));
        }
        out.push_str(&format!(
            "  {} on {node} ({}; keeps {}{flags})\n    {}\n",
            backup.name,
            backup.schedule,
            backup.keep,
            backup.taken(" ")
        ));
        for shown in &backup.destinations {
            let state = match &shown.run {
                run if shown.waiting(offline) => {
                    let mut state = if shown.receiver_offline {
                        "waiting for receiver to come online"
                    } else if offline {
                        "waiting for source to come online"
                    } else {
                        "waiting for retry"
                    }
                    .to_owned();
                    if let Some(at) = run.as_ref().and_then(|run| run.snapshot_at) {
                        state.push_str(&format!("; last snapshot at {at}"));
                    }
                    if run.as_ref().is_some_and(|run| run.missing.is_some()) {
                        state.push_str("; missing files");
                    }
                    state
                }
                None if !backup.reported => "unknown".to_owned(),
                None => "not tried yet".to_owned(),
                Some(run) => {
                    let mut state = match (&run.error, &run.missing) {
                        (Some(_), _) => format!("failed at {}", run.at),
                        (None, Some(_)) => format!("snapshot missing files at {}", run.at),
                        (None, None) => format!("snapshot at {}", run.at),
                    };
                    if run.failures > 1 {
                        state.push_str(&format!(", {} tries in a row", run.failures));
                    }
                    if let (Some(_), Some(at)) = (&run.error, run.snapshot_at) {
                        state.push_str(&format!("; last snapshot at {at}"));
                    }
                    state
                }
            };
            let retention = match &shown.retention {
                Some(run) if run.error.is_some() => "; retention failed",
                _ => "",
            };
            out.push_str(&format!("    {}: {state}{retention}\n", shown.destination));
        }
    }
    if !status.clouds.is_empty() {
        out.push_str("Cloud Folders:\n");
        out.push_str(&format_clouds(status));
    }
    format_databases(status, &mut out);
    if !status.nodes.is_empty() {
        out.push_str("Nodes:\n");
    }
    for node in &status.nodes {
        let name = node.name.as_deref().unwrap_or(node.node.as_str());
        let reach = match &node.reach {
            _ if node.offline && !node.departed => "offline".to_owned(),
            Reach::Here => "this Node".to_owned(),
            Reach::Live { .. } => "reachable".to_owned(),
            Reach::Unreachable { read_at: Some(at) } => format!("unreachable; last read at {at}"),
            Reach::Unreachable { read_at: None } => "never reached".to_owned(),
            Reach::Incompatible { protocol } => {
                let older = if *protocol < crate::protocol::MAJOR {
                    "upgrade it"
                } else {
                    "upgrade this Node"
                };
                format!(
                    "speaks protocol {protocol}, not {}; {older}",
                    crate::protocol::MAJOR
                )
            }
        };
        let departed = if node.departed { ", departed" } else { "" };
        out.push_str(&format!("  {name}: {reach}{departed}\n"));
    }
    if !status.problems.is_empty() {
        out.push_str("Problems:\n");
        for problem in &status.problems {
            // Its own lines indented under it.
            out.push_str(&format!("  {}\n", problem.text.replace('\n', "\n    ")));
        }
    }
    out
}

/// The answering Node's Databases: how each is placed, each pull, and the
/// documents whose conflicts its applications haven't resolved.
fn format_databases(status: &Status, out: &mut String) {
    use api::{DocumentConflicts, Placement, PullState};

    let count = |n: u64, one: &str, many: &str| format!("{n} {}", if n == 1 { one } else { many });
    if !status.databases.is_empty() {
        out.push_str("Databases:\n");
    }
    for database in &status.databases {
        let paused = if database.paused { ", paused" } else { "" };
        let Some(checked) = &database.checked else {
            out.push_str(&format!(
                "  {} ({}{paused}, not checked yet)\n",
                database.name, database.id
            ));
            continue;
        };
        out.push_str(&format!(
            "  {} ({}{paused}, as of {})\n",
            database.name, database.id, checked.at
        ));
        match checked.placement {
            Placement::Placed => {}
            Placement::HoldsOther { id } => out.push_str(&format!(
                "    not placed: {} holds Database {id}\n",
                database.name
            )),
            Placement::Unmarked => out.push_str(&format!(
                "    not placed: {} holds documents heighliner didn't place there\n",
                database.name
            )),
            Placement::Unknown => out.push_str("    placement unknown\n"),
        }
        for pull in &checked.pulls {
            let source = pull.source_name.as_deref().unwrap_or(pull.source.as_str());
            let mut state = match pull.state {
                state if state.caught_up() => "caught up".to_owned(),
                PullState::Running {
                    pending,
                    write_failures,
                } => {
                    let mut state = match pending {
                        Some(0) => "read every change".to_owned(),
                        Some(pending) => {
                            format!("running, {} to read", count(pending, "change", "changes"))
                        }
                        None => "running, progress unknown".to_owned(),
                    };
                    if write_failures > 0 {
                        let failed = count(write_failures, "document", "documents");
                        state.push_str(&format!(
                            "; {failed} couldn't be written since the pull began"
                        ));
                    }
                    state
                }
                PullState::Paused => "paused".to_owned(),
                PullState::Missing => "no job".to_owned(),
                PullState::Starting => "starting".to_owned(),
                PullState::Retrying { errors: 0 } => "failing".to_owned(),
                PullState::Retrying { errors } => {
                    format!("failing, {} in a row", count(errors, "error", "errors"))
                }
                PullState::Stopped => "stopped by CouchDB".to_owned(),
                PullState::Unknown => "unknown".to_owned(),
            };
            if status.departed(&pull.source) {
                state.push_str(", source departed");
            } else if status.offline(&pull.source) {
                state.push_str(", source offline");
            }
            out.push_str(&format!("    from {source}: {state}\n"));
        }
        let Some(conflicts) = &checked.conflicts else {
            out.push_str("    conflicts unknown\n");
            continue;
        };
        if conflicts.count == 0 {
            continue;
        }
        let total = u64::try_from(conflicts.count).unwrap_or(u64::MAX);
        out.push_str(&format!(
            "    {} with conflicts:\n",
            count(total, "document", "documents")
        ));
        for doc in conflicts.documents.iter().take(DocumentConflicts::SHOWN) {
            out.push_str(&format!(
                "      {} ({} revisions, since {})\n",
                quoted(&doc.id),
                doc.revisions,
                doc.first_seen
            ));
        }
        let more = conflicts
            .count
            .saturating_sub(conflicts.documents.len().min(DocumentConflicts::SHOWN));
        if more > 0 {
            out.push_str(&format!("      and {more} more\n"));
        }
    }
}

/// `text` from any Node's writes, quoted unless it is plain, so that it
/// can't break or reorder the line it is printed in.
pub(crate) fn quoted(text: &str) -> String {
    // Debug escapes control, format (such as bidi) and other unprintable
    // characters, and quotes.
    let escaped = format!("{text:?}");
    let plain = !text.is_empty()
        && !text.contains(char::is_whitespace)
        && escaped[1..escaped.len() - 1] == *text;
    if plain { text.to_owned() } else { escaped }
}

/// The Fleet's Peripherals as text: each one's Nodes and its state there,
/// then the Nodes that couldn't say.
pub fn format_peripherals(view: &api::Peripherals) -> String {
    let mut out = String::new();
    if view.peripherals.is_empty() {
        out.push_str("No Node that could be asked has a Peripheral paired.\n");
    }
    for peripheral in &view.peripherals {
        out.push_str(&format!("{} ({})\n", peripheral.alias, peripheral.address));
        for on in &peripheral.paired {
            let state = if on.connected {
                "connected"
            } else {
                "not connected"
            };
            let named = if on.alias == peripheral.alias {
                String::new()
            } else {
                format!(", named {:?}", on.alias)
            };
            out.push_str(&format!("  {}: {state}{named}\n", view.node_name(&on.node)));
        }
        for node in peripheral.pairable(&view.nodes) {
            out.push_str(&format!("  {}: not paired\n", view.node_name(&node.node)));
        }
    }
    let without: Vec<&str> = view
        .without_bluetooth()
        .map(|node| view.node_name(&node.node))
        .collect();
    if !without.is_empty() {
        out.push_str(&format!("Without Bluetooth: {}\n", without.join(", ")));
    }
    let unknown: Vec<String> = view
        .not_shown()
        .map(|(node, problem)| format!("  {} {problem}\n", view.node_name(&node.node)))
        .collect();
    if !unknown.is_empty() {
        out.push_str("Nodes not shown:\n");
        out.extend(unknown);
    }
    out
}

/// The Fleet's TVs as text, each with the Node that declares it, then the
/// Nodes that couldn't say.
pub fn format_tvs(view: &api::FleetTvs) -> String {
    let mut out = String::new();
    if view.tvs.is_empty() {
        out.push_str("No Node that could be asked declares a TV.\n");
    }
    for tv in &view.tvs {
        out.push_str(&format!(
            "{} ({}) on {}\n",
            tv.name,
            tv.tv.address,
            view.node_name(&tv.node)
        ));
    }
    let unknown: Vec<String> = view
        .nodes
        .iter()
        .filter_map(|node| {
            let problem = node.problem.as_ref()?;
            Some(format!("  {} {problem}\n", view.node_name(&node.node)))
        })
        .collect();
    if !unknown.is_empty() {
        out.push_str("Nodes not shown:\n");
        out.extend(unknown);
    }
    out
}

/// Every Node's Cloud Folders as text.
pub fn format_clouds(status: &Status) -> String {
    let mut out = String::new();
    for shown in &status.clouds {
        let state = shown.state.clone().unwrap_or_default();
        let synced = state
            .synced_at
            .map_or("never synced".to_owned(), |at| format!("synced at {at}"));
        let mut flags = String::new();
        for (set, flag) in [
            (shown.departed, ", departed"),
            (status.offline(&shown.node), ", offline"),
            (shown.cloud.paused, ", paused"),
            (state.syncing_since.is_some(), ", syncing now"),
        ] {
            if set {
                flags.push_str(flag);
            }
        }
        if let Some(at) = shown.read_at {
            flags.push_str(&format!(", as of {at}"));
        }
        out.push_str(&format!(
            "  {} on {}: {synced}{flags}\n    {} and {}\n",
            shown.name,
            shown.node_name(),
            shown.cloud.place(),
            shown.cloud.path
        ));
        if let Some(trouble) = state.trouble.as_ref().filter(|_| !shown.cloud.paused) {
            let what = match trouble.kind {
                TroubleKind::Files => "Partly synced",
                _ => "Not syncing",
            };
            out.push_str(&format!("    {what}: {}\n", trouble.message));
            if let Some(Remedy { lead, command }) = cloud::remedy(trouble.kind, &shown.name) {
                let node = shown.node_name();
                out.push_str(&format!("      {lead} on {node}: {command}\n"));
            }
        }
        if state.conflicts > 0 {
            out.push_str(&format!(
                "    Conflicting files, to delete or rename: {}\n",
                state.conflicts
            ));
            for path in &state.conflicting {
                out.push_str(&format!("      {}\n", quoted(path)));
            }
        }
        if let Some(documents) = state.documents.filter(|documents| *documents > 0) {
            out.push_str(&format!("    Google documents not synced: {documents}\n"));
        }
        if let Some(displaced) = &state.displaced {
            out.push_str(&format!("    Replaced and deleted files: {displaced}\n"));
        }
    }
    out
}

/// Every Node's Apps and links as text, under the Node's name.
pub fn format_apps(status: &api::Status) -> String {
    let mut out = String::new();
    if status.menus.is_empty() {
        out.push_str("No Node has any Apps.\n");
    }
    for menu in &status.menus {
        let offline = if menu.live { "" } else { " (offline)" };
        out.push_str(&format!("{}{offline}\n", menu.node_name()));
        for app in &menu.apps {
            let address = app.url.as_deref().unwrap_or("no address");
            out.push_str(&format!(
                "  {}: {address} (localhost:{})\n",
                app.name, app.local_port
            ));
            if let Some(trouble) = app_trouble(app).filter(|_| menu.live) {
                out.push_str(&format!("    {trouble}\n"));
            }
        }
        for (name, url) in &menu.links {
            out.push_str(&format!("  {name}: {} (link)\n", url.as_str()));
        }
    }
    out
}

/// What keeps `app` from working, if anything is known to.
pub fn app_trouble(app: &api::AppStatus) -> Option<String> {
    match app.state.as_ref()? {
        AppState::Running => None,
        AppState::NotRunning => Some(format!(
            "Not running: nothing is listening on localhost:{}",
            app.local_port
        )),
        AppState::Error { message } => Some(format!("Error: {message}")),
    }
}

/// A TV's inputs as text, with the ID to switch to each.
pub fn format_inputs(inputs: &[Input]) -> String {
    let mut out = String::new();
    for input in inputs {
        let unplugged = if input.connected != Some(false) {
            ""
        } else {
            " (nothing plugged in)"
        };
        out.push_str(&format!("{}: {}{unplugged}\n", input.id, input.label));
    }
    out
}

/// This Node's Data Conflicts as text.
pub fn format_conflicts(listed: &api::Conflicts) -> String {
    let mut out = String::new();
    if listed.conflicts.is_empty() {
        out.push_str("No data conflicts.\n");
    }
    for conflict in &listed.conflicts {
        out.push_str(&format!(
            "{} {}: device {}'s change won at {}; the other expires at {}\n  version {}\n",
            conflict.item_name,
            conflict.path,
            conflict.winner,
            conflict.local_time(),
            conflict.expires_at,
            conflict.version
        ));
    }
    for error in &listed.errors {
        out.push_str(&format!("Can't read the conflicts of {error}\n"));
    }
    out
}

#[cfg(test)]
mod tests;
