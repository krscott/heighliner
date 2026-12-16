//! Carries CouchDB's continuous pulls between Nodes (ADR-0012), without
//! exposing CouchDB itself.
//!
//! CouchDB connects only to this machine, so a pull's source is this
//! daemon's loopback forwarder. Loopback doesn't identify the caller, so
//! the forwarder accepts only the replication account's credential. It
//! relays to the source Node's daemon over the tailnet. That daemon
//! identifies the calling device with WhoIs, as for any request, so it
//! trusts every local user of a participating Node, as the rest of
//! heighliner does, and relays to its own CouchDB as the replication
//! account. Each side relays only while both Nodes actively declare the
//! Database, and only the requests a pull makes of its source, with no
//! credentials or cookies from the request. Both sides check again while a
//! request is open, such as a continuous feed, and end it once access ends.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Extension, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use axum::routing::any;
use futures_util::StreamExt;
use http_body_util::{BodyStream, StreamBody};
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HOST};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

use crate::auth::Recheck;
use crate::config::ConfigDb;
use crate::couchdb::Replicator;
use crate::daemon::placement::Claimed;
use crate::database::{DatabaseId, DatabaseName};
use crate::http::{percent_decode, percent_encode};
use crate::model::NodeId;
use crate::tailscale::{Identity, LocalApi, Owner};

/// Where a Node serves its Databases to the other Nodes' forwarders.
const PATH: &str = "/node/v1/databases";

/// How long connecting to either end may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a response's head may take. A continuous feed's body then
/// streams for as long as CouchDB keeps it open.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);

/// How often access is checked again while a request is open.
const RECHECK_EVERY: Duration = if cfg!(test) {
    Duration::from_millis(100)
} else {
    crate::auth::RECHECK_EVERY
};

pub(crate) struct Transport<T> {
    pub tailscale: T,
    pub db: Arc<Mutex<ConfigDb>>,
    pub me: NodeId,
    pub owner: Owner,
    /// The port every Node's daemon serves the Node protocol on.
    pub port: u16,
    pub replicator: Replicator,
    /// The local names verified to hold the Databases declared under them.
    pub claimed: Arc<Mutex<Claimed>>,
}

impl<T: LocalApi> Transport<T> {
    /// This Node's name for Database `id`, if both it and `peer` declare the
    /// Database without pausing it, and the name is verified to hold it.
    /// Anything else fails closed.
    fn local_name(&self, peer: &NodeId, id: DatabaseId) -> Result<DatabaseName, StatusCode> {
        let name = self.participating(peer, id);
        if name.is_none() {
            tracing::info!(%peer, database = %id, "refused a pull: both Nodes must declare the Database without pausing it, and this Node must have placed it under its name");
        }
        name.ok_or(StatusCode::FORBIDDEN)
    }

    fn participating(&self, peer: &NodeId, id: DatabaseId) -> Option<DatabaseName> {
        if *peer == self.me {
            return None;
        }
        let config = self.db.lock().unwrap().config();
        let active = |node| {
            config
                .databases
                .get(node)?
                .iter()
                .find_map(|(name, declared)| {
                    (declared.id == id && !declared.paused).then(|| name.clone())
                })
        };
        active(peer)?;
        let name = active(&self.me)?;
        (self.claimed.lock().unwrap().get(&name) == Some(&id)).then_some(name)
    }
}

/// The source Node's side, behind WhoIs and the Host check.
pub(crate) fn peer_router<T: LocalApi>(transport: Arc<Transport<T>>) -> Router {
    Router::new()
        .route(&format!("{PATH}/{{*rest}}"), any(from_peer::<T>))
        .with_state(transport)
}

async fn from_peer<T: LocalApi>(
    State(transport): State<Arc<Transport<T>>>,
    Extension(caller): Extension<Identity>,
    Extension(recheck): Extension<Recheck<T>>,
    request: Request,
) -> Result<Response, StatusCode> {
    let segments = request.uri().path().strip_prefix(PATH).and_then(segments);
    let segments = segments.ok_or(StatusCode::NOT_FOUND)?;
    let (id, rest) = database(request.method(), &segments).ok_or(StatusCode::FORBIDDEN)?;
    let name = transport.local_name(&caller.node, id)?;
    let couchdb = SocketAddr::from(transport.replicator.couchdb());
    let stream = connect(couchdb).await.ok_or(StatusCode::BAD_GATEWAY)?;
    let authorization = Some(transport.replicator.authorization());
    let path = format!("/{name}{rest}");
    // The same local Database, since its name may move to another UUID.
    let revoked = revoked(move || {
        let same = transport.participating(&caller.node, id).as_ref() == Some(&name);
        let recheck = recheck.clone();
        async move { same && recheck.authorize().await.is_ok() }
    });
    forward(stream, couchdb, path, authorization, request, revoked).await
}

/// The target Node's side, for its CouchDB alone.
pub(crate) fn local_router<T: LocalApi>(transport: Arc<Transport<T>>) -> Router {
    Router::new()
        .fallback(from_couchdb::<T>)
        .with_state(transport)
}

async fn from_couchdb<T: LocalApi>(
    State(transport): State<Arc<Transport<T>>>,
    request: Request,
) -> Result<Response, StatusCode> {
    // CouchDB's replicator first asks the root for a session, then sends
    // the credential with each request if that isn't found. A 401 for that
    // probe would stop the job, so paths that name no Database get 404
    // before the credential is checked.
    let segments = segments(request.uri().path()).ok_or(StatusCode::NOT_FOUND)?;
    let (node, segments) = match segments.as_slice() {
        [node, segments @ ..] if !segments.is_empty() => (node, segments),
        _ => return Err(StatusCode::NOT_FOUND),
    };
    if !transport
        .replicator
        .accepts(request.headers().get(AUTHORIZATION))
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let (id, rest) = database(request.method(), segments).ok_or(StatusCode::FORBIDDEN)?;
    let node = NodeId::new(node.as_str()).map_err(|_| StatusCode::FORBIDDEN)?;
    transport.local_name(&node, id)?;
    let tailnet = transport.tailscale.status().await;
    let tailnet = tailnet.map_err(|_| StatusCode::BAD_GATEWAY)?;
    // Node IDs mean nothing on another login's tailnet.
    if (&tailnet.me().id, tailnet.owner()) != (&transport.me, transport.owner) {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let device = tailnet.owned_devices().find(|device| device.id == node);
    let addrs: Vec<_> = device
        .map(|device| device.ips.as_slice())
        .unwrap_or_default()
        .iter()
        .map(|ip| SocketAddr::new(*ip, transport.port))
        .collect();
    for addr in addrs {
        if let Some(stream) = connect(addr).await {
            let path = format!("{PATH}/{id}{rest}");
            let transport = transport.clone();
            let revoked = revoked(move || {
                let participating = transport.participating(&node, id).is_some();
                let transport = transport.clone();
                async move {
                    participating
                        && transport.tailscale.this_device().await.is_ok_and(|me| {
                            me.id == transport.me && transport.owner.owns(me.user, me.tagged)
                        })
                }
            });
            return forward(stream, addr, path, None, request, revoked).await;
        }
    }
    Err(StatusCode::BAD_GATEWAY)
}

/// Completes once `allowed` stops holding, checked every [`RECHECK_EVERY`].
async fn revoked<F: Future<Output = bool>>(mut allowed: impl FnMut() -> F) {
    loop {
        tokio::time::sleep(RECHECK_EVERY).await;
        if !allowed().await {
            return;
        }
    }
}

/// Splits a path into its decoded segments, dropping one trailing slash, as
/// in a pull's URL for the Database itself. None if any other is empty.
fn segments(path: &str) -> Option<Vec<String>> {
    let path = path.strip_prefix('/')?;
    let path = path.strip_suffix('/').unwrap_or(path);
    if path.is_empty() {
        return Some(Vec::new());
    }
    path.split('/')
        .map(|segment| percent_decode(segment).filter(|s| !s.is_empty()))
        .collect()
}

/// The Database, and the path within it re-encoded, if `segments` name a
/// request that pulling from it needs: reading it, its changes and its
/// documents, and reading and writing the checkpoints CouchDB keeps in
/// `_local` documents. Classified after decoding, as CouchDB routes.
fn database(method: &Method, segments: &[String]) -> Option<(DatabaseId, String)> {
    let (id, rest) = segments.split_first()?;
    let id = id.parse().ok()?;
    let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
    let document = |id: &str| !matches!(id, "." | "..");
    let allowed = match (method, rest.as_slice()) {
        (&Method::GET, [] | ["_changes"]) => true,
        (&Method::POST, ["_bulk_get" | "_ensure_full_commit"]) => true,
        (&Method::GET | &Method::PUT, ["_local", id]) => document(id),
        (&Method::GET, ["_design", id]) => document(id),
        (&Method::GET, [id]) => !id.starts_with('_') && document(id),
        _ => false,
    };
    allowed.then(|| {
        let path = rest.iter().map(|s| format!("/{}", percent_encode(s)));
        (id, path.collect())
    })
}

async fn connect(addr: SocketAddr) -> Option<TcpStream> {
    let connecting = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr));
    connecting.await.ok()?.ok()
}

/// Relays `request` to `path` over `stream`, keeping only the headers a
/// pull needs, and streams the response back. Stops whenever `revoked`
/// completes, even before the response starts.
async fn forward(
    stream: TcpStream,
    host: SocketAddr,
    path: String,
    authorization: Option<HeaderValue>,
    request: Request,
    revoked: impl Future<Output = ()> + Send + 'static,
) -> Result<Response, StatusCode> {
    let mut revoked = Box::pin(revoked);
    let (parts, body) = request.into_parts();
    let path = match parts.uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path,
    };
    let mut upstream = hyper::Request::new(body);
    *upstream.method_mut() = parts.method;
    *upstream.uri_mut() = path.parse().map_err(|_| StatusCode::FORBIDDEN)?;
    let headers = upstream.headers_mut();
    copy(&parts.headers, headers);
    let host = HeaderValue::from_str(&host.to_string()).expect("an address is a valid header");
    headers.insert(HOST, host);
    if let Some(authorization) = authorization {
        headers.insert(AUTHORIZATION, authorization);
    }
    let exchange = async {
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake::<_, Body>(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        sender.send_request(upstream).await
    };
    let exchange = tokio::time::timeout(RESPONSE_TIMEOUT, exchange);
    let response = match tokio::select! {
        response = exchange => response,
        // Possibly a failed lookup, so the caller may try again.
        () = &mut revoked => return Err(StatusCode::SERVICE_UNAVAILABLE),
    } {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            tracing::debug!(%error, "a replication request failed");
            return Err(StatusCode::BAD_GATEWAY);
        }
        Err(_) => return Err(StatusCode::GATEWAY_TIMEOUT),
    };
    let (parts, body) = response.into_parts();
    let body = StreamBody::new(BodyStream::new(body).take_until(revoked));
    let mut response = Response::new(Body::new(body));
    *response.status_mut() = parts.status;
    copy(&parts.headers, response.headers_mut());
    Ok(response)
}

/// Copies only the headers that describe a body, so no credential, cookie
/// or connection option crosses either way.
fn copy(from: &HeaderMap, to: &mut HeaderMap) {
    for name in [ACCEPT, CONTENT_TYPE] {
        if let Some(value) = from.get(&name) {
            to.insert(name, value.clone());
        }
    }
}

#[cfg(test)]
mod tests;
