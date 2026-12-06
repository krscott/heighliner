//! Serving the restic repositories that Backups send their snapshots to,
//! this Node's own included.
//!
//! For each directory on this Node that a Backup names as a destination, a
//! restic REST server runs on a Unix socket, append-only, so that a source
//! can add snapshots but not delete them. The daemon serves them all on the
//! backup port, behind the same WhoIs check as its other servers, and tells
//! each REST server which Node is calling; the REST server lets a Node
//! reach only its own repository, the one named by its Node ID.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};

use super::{Backup, BackupName, Destination, Keep, REPOSITORY_MARKER, repository};
use crate::config::Config;
use crate::model::{AbsPath, NodeId};
use crate::tailscale::Identity;

/// The header the REST servers take the calling Node's ID from.
const NODE_HEADER: &str = "x-heighliner-node";

/// The directories this Node, `me`, named `my_name` on the tailnet, serves
/// repositories in, each with the Nodes whose Backups send snapshots there,
/// itself included. A departed Node sends none, and a departed receiver
/// serves none.
pub fn served(config: &Config, me: &NodeId, my_name: &str) -> BTreeMap<AbsPath, BTreeSet<NodeId>> {
    let mut served: BTreeMap<AbsPath, BTreeSet<NodeId>> = BTreeMap::new();
    for (node, _, _, destination) in sending(config, me, my_name) {
        served
            .entry(destination.path.clone())
            .or_default()
            .insert(node.clone());
    }
    served
}

/// The repositories this Node, `me`, named `my_name` on the tailnet, keeps
/// Backups in, by their paths, with the retention each Backup sending
/// there declares, as [`served`] serves them.
pub fn kept(
    config: &Config,
    me: &NodeId,
    my_name: &str,
) -> BTreeMap<AbsPath, BTreeMap<BackupName, Keep>> {
    let mut kept: BTreeMap<AbsPath, BTreeMap<BackupName, Keep>> = BTreeMap::new();
    for (node, name, backup, destination) in sending(config, me, my_name) {
        if let Ok(path) = AbsPath::new(destination.repository(node)) {
            kept.entry(path)
                .or_default()
                .insert(name.clone(), backup.keep.clone());
        }
    }
    kept
}

/// Each Backup that sends to `me`, named `my_name`, with its Node and the
/// destination on `me`. A departed Node sends none, and a departed receiver
/// receives none.
fn sending<'a>(
    config: &'a Config,
    me: &NodeId,
    my_name: &'a str,
) -> impl Iterator<Item = (&'a NodeId, &'a BackupName, &'a Backup, &'a Destination)> {
    let receives = !config.departed.contains(me);
    config
        .backups
        .iter()
        .filter(move |(node, _)| receives && !config.departed.contains(*node))
        .flat_map(|(node, backups)| {
            backups.iter().flat_map(move |(name, backup)| {
                backup
                    .destinations
                    .iter()
                    .map(move |destination| (node, name, backup, destination))
            })
        })
        .filter(move |(.., destination)| destination.node == my_name)
}

/// The REST servers this Node runs, one per directory it serves.
pub struct Receiver {
    /// Where the REST servers' sockets go.
    socket_dir: PathBuf,
    servers: Mutex<Servers>,
    /// The directories being checked.
    checks: Arc<Mutex<BTreeMap<AbsPath, Checks>>>,
}

/// The checks of a directory that haven't finished.
#[derive(Default)]
struct Checks {
    running: usize,
    /// Whether one has taken too long, so that no other is started until
    /// they all finish.
    hung: bool,
}

#[derive(Default)]
struct Servers {
    served: BTreeMap<AbsPath, Served>,
    /// The number in the next REST server's socket's name.
    next: usize,
}

struct Served {
    sources: BTreeSet<NodeId>,
    /// The running REST server, or why there is none.
    server: Result<Server, String>,
}

struct Server {
    socket: PathBuf,
    /// Killed when dropped.
    process: Child,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.socket);
    }
}

impl Receiver {
    /// A Receiver putting its REST servers' sockets in `socket_dir`, where
    /// it removes those an earlier daemon left.
    pub fn new(socket_dir: PathBuf) -> Self {
        if let Ok(entries) = fs::read_dir(&socket_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.starts_with("receiver-") && name.ends_with(".sock") {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        Self {
            socket_dir,
            servers: Mutex::default(),
            checks: Arc::default(),
        }
    }

    /// Runs a REST server for each directory in `served`, and stops the
    /// others. A server that stopped, or couldn't start, is started again.
    /// Nothing here looks at a directory, so a hung disk holds up nothing.
    pub fn serve(&self, served: BTreeMap<AbsPath, BTreeSet<NodeId>>) {
        let mut servers = self.servers.lock().unwrap();
        let Servers {
            served: running,
            next,
        } = &mut *servers;
        running.retain(|dir, _| served.contains_key(dir));
        for (dir, sources) in served {
            let last_error = match running.get_mut(&dir) {
                None => None,
                Some(served) => match &mut served.server {
                    Ok(server) => match server.process.try_wait() {
                        Ok(None) => {
                            served.sources = sources;
                            continue;
                        }
                        Ok(Some(status)) => {
                            tracing::warn!(dir = %dir, %status, "a backup receiver stopped; starting it again");
                            None
                        }
                        Err(error) => {
                            tracing::warn!(dir = %dir, %error, "can't tell whether a backup receiver runs; starting it again");
                            None
                        }
                    },
                    Err(error) => Some(error.clone()),
                },
            };
            // Stopped first, so its socket is gone before another's.
            running.remove(&dir);
            let server = start(&self.socket_dir, &dir, *next);
            *next += 1;
            match &server {
                // Logged once, not on every try.
                Err(error) if last_error.as_ref() != Some(error) => {
                    tracing::warn!(dir = %dir, %error, "can't receive backups");
                }
                Err(_) => {}
                Ok(_) => tracing::info!(dir = %dir, "receiving backups"),
            }
            running.insert(dir, Served { sources, server });
        }
    }

    /// The socket of the REST server for `caller`'s repository that `path`
    /// is in, and `path` within that server.
    async fn route(
        &self,
        caller: &NodeId,
        path: &str,
    ) -> Result<(PathBuf, String), (StatusCode, String)> {
        let (dir, rest, server) = {
            let servers = self.servers.lock().unwrap();
            let found = servers
                .served
                .iter()
                .rev()
                .filter(|(_, served)| served.sources.contains(caller))
                .find_map(|(dir, served)| {
                    let repository = repository(dir, caller);
                    let rest = path.strip_prefix(&repository)?;
                    (rest.is_empty() || rest.starts_with('/')).then_some((dir, served, rest))
                });
            let Some((dir, served, rest)) = found else {
                return Err((
                    StatusCode::FORBIDDEN,
                    "none of your Backups sends snapshots to this repository on this Node".into(),
                ));
            };
            let server = match &served.server {
                Ok(server) => Ok(server.socket.clone()),
                Err(error) => Err(error.clone()),
            };
            (dir.clone(), rest.to_owned(), server)
        };
        if !in_repository(&rest) {
            return Err((
                StatusCode::BAD_REQUEST,
                "that isn't a path in a restic repository".into(),
            ));
        }
        let unavailable = |error| (StatusCode::SERVICE_UNAVAILABLE, error);
        let socket =
            server.map_err(|error| unavailable(format!("can't receive backups: {error}")))?;
        // Checked on each request, since a disk unmounted under a running
        // REST server would have it make the repository again below, and on
        // a thread of its own, since a hung disk hangs it. Once a check
        // hangs, no other starts, so hung threads don't pile up.
        let hung = || unavailable(format!("{dir} isn't answering; is its disk hung?"));
        {
            let mut checks = self.checks.lock().unwrap();
            let checks = checks.entry(dir.clone()).or_default();
            if checks.hung {
                return Err(hung());
            }
            checks.running += 1;
        }
        let check = {
            let (dir, caller, checks) = (dir.clone(), caller.clone(), self.checks.clone());
            tokio::task::spawn_blocking(move || {
                let checked = check_dir(&dir, &caller);
                let mut checks = checks.lock().unwrap();
                if let Some(running) = checks.get_mut(&dir) {
                    running.running -= 1;
                    if running.running == 0 {
                        checks.remove(&dir);
                    }
                }
                checked
            })
        };
        match tokio::time::timeout(DIR_CHECK_TIMEOUT, check).await {
            Ok(Ok(Ok(()))) => Ok((socket, format!("/{caller}{rest}"))),
            Ok(Ok(Err(error))) => Err(unavailable(error)),
            Ok(Err(error)) => Err(unavailable(error.to_string())),
            Err(_) => {
                if let Some(checks) = self.checks.lock().unwrap().get_mut(&dir) {
                    checks.hung = true;
                }
                Err(hung())
            }
        }
    }
}

/// Starts a REST server for `dir`, on a socket in `socket_dir` numbered
/// `number`.
fn start(socket_dir: &Path, dir: &AbsPath, number: usize) -> Result<Server, String> {
    // Short, since a socket's path can't be longer than 107 bytes.
    let socket = socket_dir.join(format!("receiver-{number}.sock"));
    let process = Command::new("rest-server")
        .arg("--path")
        .arg(dir.as_str())
        .arg("--listen")
        .arg(format!("unix:{}", socket.display()))
        .args([
            "--append-only",
            "--private-repos",
            "--proxy-auth-username",
            NODE_HEADER,
        ])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| format!("can't run rest-server: {error}"))?;
    Ok(Server { socket, process })
}

/// How long a receiving directory has to be found, before a request is
/// refused.
const DIR_CHECK_TIMEOUT: Duration = Duration::from_secs(10);

/// Fails unless `dir` is a directory, and marks `source`'s repository
/// there, if it exists, so that this Node's snapshots leave it out. A
/// directory missing isn't made: it may be on a disk that isn't mounted,
/// and repositories written in its place would fill the disk below it.
fn check_dir(dir: &AbsPath, source: &NodeId) -> Result<(), String> {
    if !Path::new(dir.as_str()).is_dir() {
        return Err(format!(
            "{dir} isn't a directory on this Node; if it's on a disk, is the disk mounted? If not, make it to receive backups there"
        ));
    }
    let repository = Path::new(dir.as_str()).join(source.as_str());
    let marker = repository.join(REPOSITORY_MARKER);
    if repository.is_dir()
        && !marker.exists()
        && let Err(error) = fs::write(&marker, "")
    {
        tracing::warn!(path = %marker.display(), %error, "can't mark a repository to leave out of backups");
    }
    Ok(())
}

/// The kinds of file a restic repository holds, each in its own directory.
const FILE_KINDS: [&str; 5] = ["data", "index", "keys", "locks", "snapshots"];

/// Whether `rest`, a path within a repository, is one that restic's REST
/// protocol uses: the repository itself, its config, a kind of file, or
/// one file by its ID. Nothing else, such as `..` or a repository nested
/// in it, can reach past it.
fn in_repository(rest: &str) -> bool {
    let is_id = |name: &str| {
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    let parts: Vec<&str> = rest.strip_prefix('/').unwrap_or(rest).split('/').collect();
    match parts.as_slice() {
        [""] | ["config"] => true,
        [kind] | [kind, ""] => FILE_KINDS.contains(kind),
        [kind, name] => FILE_KINDS.contains(kind) && is_id(name),
        _ => false,
    }
}

/// Serves `receiver`'s repositories to the callers that send to them.
/// Handlers need the caller's [`Identity`] as a request extension, as
/// [`crate::auth::serve`] gives.
pub fn router(receiver: Arc<Receiver>) -> Router {
    Router::new().fallback(forward).with_state(receiver)
}

async fn forward(State(receiver): State<Arc<Receiver>>, mut request: Request) -> Response {
    let Some(caller) = request
        .extensions()
        .get::<Identity>()
        .map(|identity| identity.node.clone())
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let (socket, path) = match receiver.route(&caller, request.uri().path()).await {
        Ok(route) => route,
        Err(refused) => return refused.into_response(),
    };
    let path_and_query = match request.uri().query() {
        Some(query) => format!("{path}?{query}"),
        None => path,
    };
    *request.uri_mut() = match Uri::builder().path_and_query(path_and_query).build() {
        Ok(uri) => uri,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let headers = request.headers_mut();
    match HeaderValue::from_str(caller.as_str()) {
        Ok(node) => headers.insert(NODE_HEADER, node),
        Err(_) => return StatusCode::FORBIDDEN.into_response(),
    };
    headers.insert(
        axum::http::header::HOST,
        HeaderValue::from_static("localhost"),
    );
    match send(&socket, request).await {
        Ok(response) => response.map(Body::new),
        Err(error) => {
            tracing::warn!(socket = %socket.display(), %error, "can't reach a backup receiver");
            (
                StatusCode::BAD_GATEWAY,
                "this Node's backup receiver isn't answering",
            )
                .into_response()
        }
    }
}

async fn send(
    socket: &Path,
    request: Request,
) -> Result<hyper::Response<hyper::body::Incoming>, crate::http::BoxError> {
    let stream = UnixStream::connect(socket).await?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    Ok(sender.send_request(request).await?)
}
