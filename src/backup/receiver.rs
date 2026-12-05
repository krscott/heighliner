//! Serving the restic repositories that other Nodes' Backups send their
//! snapshots to.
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

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};

use super::repository;
use crate::config::Config;
use crate::model::{AbsPath, NodeId};
use crate::tailscale::Identity;

/// The header the REST servers take the calling Node's ID from.
const NODE_HEADER: &str = "x-heighliner-node";

/// The directories this Node, `me`, named `my_name` on the tailnet, serves
/// repositories in, each with the Nodes whose Backups send snapshots there.
/// A departed Node sends none, and a departed receiver serves none.
pub fn served(config: &Config, me: &NodeId, my_name: &str) -> BTreeMap<AbsPath, BTreeSet<NodeId>> {
    let mut served: BTreeMap<AbsPath, BTreeSet<NodeId>> = BTreeMap::new();
    if config.departed.contains(me) {
        return served;
    }
    let sources = config
        .backups
        .iter()
        .filter(|(node, _)| *node != me && !config.departed.contains(*node));
    for (node, backups) in sources {
        let destinations = backups.values().flat_map(|backup| &backup.destinations);
        for destination in destinations.filter(|destination| destination.node == my_name) {
            served
                .entry(destination.path.clone())
                .or_default()
                .insert(node.clone());
        }
    }
    served
}

/// The REST servers this Node runs, one per directory it serves.
pub struct Receiver {
    /// Where the REST servers' sockets go.
    socket_dir: PathBuf,
    servers: Mutex<Servers>,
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
    pub fn new(socket_dir: PathBuf) -> Self {
        Self {
            socket_dir,
            servers: Mutex::default(),
        }
    }

    /// Runs a REST server for each directory in `served`, and stops the
    /// others. A server that stopped, or couldn't start, is started again.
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
            let server = self.start(&dir, *next);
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

    fn start(&self, dir: &AbsPath, number: usize) -> Result<Server, String> {
        // Not made here: a missing directory may be a disk that isn't
        // mounted, and repositories written in its place would fill the
        // disk below it.
        if !Path::new(dir.as_str()).is_dir() {
            return Err(format!(
                "{dir} isn't a directory on this Node; make it to receive backups there"
            ));
        }
        // Short, since a socket's path can't be longer than 107 bytes.
        let socket = self.socket_dir.join(format!("receiver-{number}.sock"));
        match fs::remove_file(&socket) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("can't remove {}: {error}", socket.display())),
        }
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

    /// The socket of the REST server for `caller`'s repository that `path`
    /// is in, and `path` within that server.
    fn route(
        &self,
        caller: &NodeId,
        path: &str,
    ) -> Result<(PathBuf, String), (StatusCode, String)> {
        let servers = self.servers.lock().unwrap();
        let found = servers
            .served
            .iter()
            .rev()
            .filter(|(_, served)| served.sources.contains(caller))
            .find_map(|(dir, served)| {
                let repository = repository(dir, caller);
                let rest = path.strip_prefix(&repository)?;
                (rest.is_empty() || rest.starts_with('/')).then_some((served, rest))
            });
        let Some((served, rest)) = found else {
            return Err((
                StatusCode::NOT_FOUND,
                "none of your Backups sends snapshots to this repository on this Node".into(),
            ));
        };
        // restic's paths in a repository are made of letters, digits and
        // slashes; anything else, such as `..`, could reach past it.
        let parts = rest.strip_suffix('/').unwrap_or(rest).split('/').skip(1);
        if !parts
            .into_iter()
            .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric()))
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "that isn't a path in a restic repository".into(),
            ));
        }
        match &served.server {
            Ok(server) => Ok((server.socket.clone(), format!("/{caller}{rest}"))),
            Err(error) => Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("can't receive backups: {error}"),
            )),
        }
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
    let (socket, path) = match receiver.route(&caller, request.uri().path()) {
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
