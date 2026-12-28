//! Authorization: every request, from another Node, the CLI or the web UI,
//! must come from a device owned by the user who owns this Node.
//!
//! Tailscale's WhoIs identifies the device behind a connection, so this
//! needs no keys of its own. It relies on the caller's address being its
//! real tailnet address, so servers listen only on this Node's Tailscale
//! addresses. Anything that sends from an owned device's tailnet address
//! passes, including other local users and traffic the device forwards. On
//! a Node, the NixOS module's firewall refuses both.

use std::collections::{BTreeSet, HashMap};
use std::convert::Infallible;
use std::fmt;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

use crate::model::NodeId;
use crate::tailscale::{self, Identity, LocalApi, Owner, Tailnet};

/// Checks callers against the user who owns this Node.
///
/// The owner is read when the Authorizer is created. Each request also
/// checks that this device still has that owner, so while its login or
/// tags differ, every request is refused.
pub struct Authorizer<T> {
    api: T,
    me: NodeId,
    owner: Owner,
}

/// Why a caller was refused.
#[derive(Debug)]
pub enum Denied {
    /// The address isn't a tailnet device.
    NotOnTailnet(SocketAddr),
    /// The device belongs to another user, or is tagged.
    NotOwned(Identity),
    /// tailscaled couldn't be asked; requests are refused until it can.
    Lookup(tailscale::Error),
    /// This device's Tailscale login or tags changed since heighliner
    /// started.
    OwnerChanged,
}

impl fmt::Display for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotOnTailnet(addr) => write!(f, "{addr} is not on the tailnet"),
            Self::NotOwned(identity) => write!(
                f,
                "{} ({}) is not owned by this Node's user",
                identity.name, identity.node
            ),
            Self::Lookup(error) => write!(f, "can't identify the caller: {error}"),
            Self::OwnerChanged => f.write_str(
                "this device's Tailscale login or tags changed since heighliner started; restart heighliner",
            ),
        }
    }
}

impl Denied {
    /// The status and body to answer with. Lookup details stay in the log,
    /// away from unidentified callers.
    fn answer(&self) -> (StatusCode, String) {
        match self {
            Self::NotOnTailnet(_) | Self::NotOwned(_) => (StatusCode::FORBIDDEN, self.to_string()),
            Self::Lookup(_) => {
                tracing::warn!("{self}");
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "can't identify the caller right now; see heighliner's log".to_owned(),
                )
            }
            Self::OwnerChanged => {
                tracing::error!("{self}");
                (StatusCode::SERVICE_UNAVAILABLE, self.to_string())
            }
        }
    }
}

impl IntoResponse for Denied {
    fn into_response(self) -> Response {
        self.answer().into_response()
    }
}

impl<T: LocalApi> Authorizer<T> {
    /// Reads this Node's owner from `api`. Fails if this device is tagged.
    pub async fn new(api: T) -> Result<Self, tailscale::Error> {
        let tailnet = api.status().await?;
        Ok(Self::for_tailnet(api, &tailnet))
    }

    /// Uses the owner in a status `api` just gave.
    pub fn for_tailnet(api: T, tailnet: &Tailnet) -> Self {
        Self {
            owner: tailnet.owner(),
            me: tailnet.me().id.clone(),
            api,
        }
    }

    /// Identifies the caller at `addr`, if it may make requests.
    pub async fn authorize(&self, addr: SocketAddr) -> Result<Identity, Denied> {
        let identity = match self.api.whois(addr).await {
            Ok(Some(identity)) if self.owner.owns(identity.user, identity.tagged) => identity,
            Ok(Some(identity)) => return Err(Denied::NotOwned(identity)),
            Ok(None) => return Err(Denied::NotOnTailnet(addr)),
            Err(error) => return Err(Denied::Lookup(error)),
        };
        self.check_owner().await?;
        Ok(identity)
    }

    /// Checks that this device is still the one, with the same owner, that
    /// the Authorizer was created for.
    async fn check_owner(&self) -> Result<(), Denied> {
        let me = self.api.this_device().await.map_err(Denied::Lookup)?;
        if me.id != self.me || !self.owner.owns(me.user, me.tagged) {
            return Err(Denied::OwnerChanged);
        }
        Ok(())
    }
}

/// Serves `router` on `listener` to the callers `authorizer` accepts.
/// Handlers get the caller's [`Identity`] and a [`Recheck`] as request
/// extensions.
///
/// Each connection is authorized as it is accepted, before anything is
/// read from it; a refused caller gets a single error response and the
/// connection is closed. Each request on an accepted connection is
/// authorized again, since either device can change while it is open. A
/// connection upgraded to a WebSocket is no longer this server's, so its
/// handler authorizes its caller again itself, with the [`Recheck`], as
/// does a handler whose response may stream for a long time. A caller that
/// doesn't send a request's headers within [`HEADER_TIMEOUT`] is
/// disconnected.
pub async fn serve<T: LocalApi>(
    listener: TcpListener,
    router: Router,
    authorizer: Arc<Authorizer<T>>,
) -> Infallible {
    serve_with(listener, router, authorizer, HEADER_TIMEOUT, None).await
}

/// How often a handler that goes on serving a caller, as over a WebSocket
/// or a long response, authorizes it again.
pub(crate) const RECHECK_EVERY: Duration = Duration::from_secs(30);

/// How long a caller has to send a request's headers.
pub(crate) const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

/// How many connections on one listener may be waiting to be authorized or
/// being refused at once. Beyond that, new connections are closed at once,
/// so callers that aren't the owner's can't use up file descriptors.
const MAX_UNAUTHORIZED: usize = 256;

/// How many of those may come from one address. Tailscale authenticates
/// source addresses, so one device can't crowd out the owner's devices.
const MAX_UNAUTHORIZED_PER_ADDRESS: usize = 8;

/// How long a refused connection is kept open for the caller to read the
/// answer.
const REFUSE_LINGER: Duration = Duration::from_secs(1);

pub(crate) async fn serve_with<T: LocalApi>(
    listener: TcpListener,
    router: Router,
    authorizer: Arc<Authorizer<T>>,
    header_timeout: Duration,
    tls: Option<tokio::sync::watch::Receiver<Option<tokio_native_tls::TlsAcceptor>>>,
) -> Infallible {
    let unauthorized = Arc::new(Unauthorized::default());
    let mut last_warned = None;
    // Owned here, so that when the server stops, its connections close,
    // apart from those upgraded to WebSockets.
    let mut connections = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            Some(_) = connections.join_next() => continue,
        };
        let (stream, addr) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                // For example, out of file descriptors; try again shortly.
                tracing::warn!(%error, "can't accept a connection");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let Some(admission) = unauthorized.admit(addr.ip()) else {
            // Logged at most once a minute, since a flood would repeat it.
            if last_warned.is_none_or(|at: Instant| at.elapsed() > Duration::from_secs(60)) {
                tracing::warn!(%addr, "too many unauthorized connections; closing new ones");
                last_warned = Some(Instant::now());
            }
            continue;
        };
        let authorizer = authorizer.clone();
        let router = router.clone();
        let tls = tls.clone();
        connections.spawn(async move {
            match authorizer.authorize(addr).await {
                Ok(_) => {
                    drop(admission);
                    let router = router.layer(middleware::from_fn_with_state(
                        (authorizer, addr),
                        reauthorize,
                    ));
                    let stream: Box<dyn Transport> = if let Some(tls) = tls {
                        let Some(acceptor) = tls.borrow().clone() else {
                            return;
                        };
                        let Ok(Ok(stream)) =
                            tokio::time::timeout(HEADER_TIMEOUT, acceptor.accept(stream)).await
                        else {
                            return;
                        };
                        Box::new(stream)
                    } else {
                        Box::new(stream)
                    };
                    let service = TowerToHyperService::new(router);
                    let connection = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(header_timeout)
                        .serve_connection(TokioIo::new(stream), service)
                        // For the Remote Input page's WebSocket.
                        .with_upgrades();
                    if let Err(error) = connection.await {
                        tracing::debug!(%addr, %error, "connection ended");
                    }
                }
                Err(denied) if tls.is_none() => refuse(stream, &denied).await,
                Err(_) => {}
            }
        });
    }
}

trait Transport: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> Transport for T {}

/// Counts the connections waiting to be authorized or being refused, in
/// all and per source address, so that neither many callers nor one can
/// crowd out the owner's devices.
#[derive(Default)]
struct Unauthorized {
    per_address: Mutex<HashMap<IpAddr, usize>>,
}

/// A connection counted in [`Unauthorized`] until it is dropped.
struct Admission {
    unauthorized: Arc<Unauthorized>,
    ip: IpAddr,
}

impl Unauthorized {
    fn admit(self: &Arc<Self>, ip: IpAddr) -> Option<Admission> {
        let mut per_address = self.per_address.lock().unwrap();
        let total: usize = per_address.values().sum();
        let count = per_address.entry(ip).or_default();
        if total >= MAX_UNAUTHORIZED || *count >= MAX_UNAUTHORIZED_PER_ADDRESS {
            if *count == 0 {
                per_address.remove(&ip);
            }
            return None;
        }
        *count += 1;
        Some(Admission {
            unauthorized: self.clone(),
            ip,
        })
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        let mut per_address = self.unauthorized.per_address.lock().unwrap();
        if let Some(count) = per_address.get_mut(&self.ip) {
            *count -= 1;
            if *count == 0 {
                per_address.remove(&self.ip);
            }
        }
    }
}

/// Sends `denied`'s answer without reading the request, then closes.
async fn refuse(mut stream: TcpStream, denied: &Denied) {
    let (status, body) = denied.answer();
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/plain; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let send = async {
        stream.write_all(response.as_bytes()).await?;
        stream.shutdown().await?;
        // Read what the caller sent until it closes, so that closing doesn't
        // reset the connection before the caller reads the answer.
        let mut discard = [0; 4096];
        while stream.read(&mut discard).await? > 0 {}
        io::Result::Ok(())
    };
    let _ = tokio::time::timeout(REFUSE_LINGER, send).await;
}

/// Authorizes each request on a connection from `addr` again, since the
/// caller's device or this one can change while a connection is open.
async fn reauthorize<T: LocalApi>(
    State((authorizer, addr)): State<(Arc<Authorizer<T>>, SocketAddr)>,
    mut request: Request,
    next: Next,
) -> Response {
    match authorizer.authorize(addr).await {
        Ok(identity) => {
            request.extensions_mut().insert(identity);
            request
                .extensions_mut()
                .insert(Recheck { authorizer, addr });
            next.run(request).await
        }
        Err(denied) => denied.into_response(),
    }
}

/// Authorizes a request's caller again, for a handler that goes on serving
/// it after answering, such as a WebSocket's.
pub struct Recheck<T> {
    authorizer: Arc<Authorizer<T>>,
    addr: SocketAddr,
}

impl<T> Clone for Recheck<T> {
    fn clone(&self) -> Self {
        Self {
            authorizer: self.authorizer.clone(),
            addr: self.addr,
        }
    }
}

impl<T: LocalApi> Recheck<T> {
    pub async fn authorize(&self) -> Result<(), Denied> {
        self.authorizer.authorize(self.addr).await.map(drop)
    }

    /// Completes once the caller is no longer authorized, checked every
    /// [`RECHECK_EVERY`].
    pub(crate) async fn revoked(self) {
        loop {
            tokio::time::sleep(RECHECK_EVERY).await;
            if self.authorize().await.is_err() {
                return;
            }
        }
    }
}

/// Refuses requests to `router` whose `Host` isn't one of `hosts`, in
/// lowercase, such as this device's Tailscale addresses with the port. A
/// web page whose
/// domain was rebound to such an address would otherwise reach it as its
/// own origin, from the user's own device, which WhoIs accepts.
pub fn only_for_hosts(router: Router, hosts: BTreeSet<String>) -> Router {
    router.layer(middleware::from_fn_with_state(Arc::new(hosts), check_host))
}

async fn check_host(
    State(hosts): State<Arc<BTreeSet<String>>>,
    request: Request,
    next: Next,
) -> Response {
    let host = request
        .headers()
        .get(axum::http::header::HOST)
        .and_then(|host| host.to_str().ok())
        .map(str::to_ascii_lowercase);
    match host {
        Some(host) if hosts.contains(&host) => next.run(request).await,
        _ => (
            StatusCode::MISDIRECTED_REQUEST,
            "this server answers only at this device's Tailscale addresses",
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use axum::extract::Extension;
    use axum::routing::get;
    use http_body_util::{BodyExt, Empty};
    use hyper::body::Bytes;
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpSocket;

    use super::*;
    use crate::tailscale::UserId;
    use crate::tailscale::fake::{Fake, device};

    const OWNER: UserId = UserId::new(1);
    const OTHER: UserId = UserId::new(2);

    fn fake() -> Fake {
        let fake = Fake::new(device("me", OWNER, "127.0.0.1"));
        fake.add_device(device("laptop", OWNER, "127.0.0.2"));
        fake.add_device(device("friend", OTHER, "127.0.0.3"));
        let mut tagged = device("server", OWNER, "127.0.0.4");
        tagged.tagged = true;
        fake.add_device(tagged);
        fake.fail_whois_for("127.0.0.5".parse().unwrap());
        fake
    }

    /// Serves a route that answers with the caller's name.
    async fn start(fake: Fake) -> SocketAddr {
        let authorizer = Arc::new(Authorizer::new(fake).await.unwrap());
        let router = Router::new().route(
            "/",
            get(|Extension(caller): Extension<Identity>| async move { caller.name }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, router, authorizer));
        addr
    }

    /// Sends a GET for `path` to `server` from the address `from`.
    async fn get_from(from: &str, server: SocketAddr, path: &str) -> (StatusCode, String) {
        let socket = TcpSocket::new_v4().unwrap();
        socket
            .bind(SocketAddr::new(from.parse().unwrap(), 0))
            .unwrap();
        let stream = socket.connect(server).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(connection);
        let request = hyper::Request::get(path)
            .header(hyper::header::HOST, "heighliner")
            .body(Empty::<Bytes>::new())
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn owners_devices_are_allowed() {
        let server = start(fake()).await;
        assert_eq!(
            get_from("127.0.0.1", server, "/").await,
            (StatusCode::OK, "me".into())
        );
        assert_eq!(
            get_from("127.0.0.2", server, "/").await,
            (StatusCode::OK, "laptop".into())
        );
    }

    #[tokio::test]
    async fn others_are_refused_on_every_route() {
        let server = start(fake()).await;
        for (from, name) in [
            ("127.0.0.3", Some("friend")),
            ("127.0.0.4", Some("server")),
            ("127.0.0.6", None),
        ] {
            for path in ["/", "/no-such-route"] {
                let (status, body) = get_from(from, server, path).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{from} {path}");
                if let Some(name) = name {
                    assert!(body.contains(name), "{body}");
                }
            }
        }
    }

    #[tokio::test]
    async fn failed_lookups_refuse_the_request_without_details() {
        let server = start(fake()).await;
        let (status, body) = get_from("127.0.0.5", server, "/").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body,
            "can't identify the caller right now; see heighliner's log"
        );
    }

    #[tokio::test]
    async fn tagging_this_device_while_running_refuses_requests() {
        let fake = fake();
        let authorizer = Authorizer::new(fake.clone()).await.unwrap();
        let laptop = "127.0.0.2:1".parse().unwrap();
        assert!(authorizer.authorize(laptop).await.is_ok());

        let mut me = device("me", OWNER, "127.0.0.1");
        me.tagged = true;
        fake.set_me(me);
        assert!(matches!(
            authorizer.authorize(laptop).await,
            Err(Denied::OwnerChanged)
        ));
    }

    /// Connects to `server` from `from`.
    async fn connect_from(from: &str, server: SocketAddr) -> TcpStream {
        let socket = TcpSocket::new_v4().unwrap();
        socket
            .bind(SocketAddr::new(from.parse().unwrap(), 0))
            .unwrap();
        socket.connect(server).await.unwrap()
    }

    #[tokio::test]
    async fn strangers_are_answered_before_they_send_anything() {
        let server = start(fake()).await;
        let mut stream = connect_from("127.0.0.6", server).await;
        let mut answer = String::new();
        tokio::time::timeout(Duration::from_secs(2), stream.read_to_string(&mut answer))
            .await
            .unwrap()
            .unwrap();
        assert!(answer.starts_with("HTTP/1.1 403 Forbidden\r\n"), "{answer}");
        assert!(answer.contains("is not on the tailnet"), "{answer}");
    }

    #[tokio::test]
    async fn idle_connections_are_closed() {
        let authorizer = Arc::new(Authorizer::new(fake()).await.unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = listener.local_addr().unwrap();
        tokio::spawn(serve_with(
            listener,
            Router::new(),
            authorizer,
            Duration::from_millis(200),
            None,
        ));
        let mut stream = connect_from("127.0.0.2", server).await;
        let mut rest = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut rest))
            .await
            .expect("the server closes an idle connection")
            .unwrap();
    }

    #[tokio::test]
    async fn each_request_on_a_connection_is_authorized() {
        let fake = fake();
        let server = start(fake.clone()).await;
        let stream = connect_from("127.0.0.2", server).await;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(connection);
        let get = || {
            hyper::Request::get("/")
                .header(hyper::header::HOST, "heighliner")
                .body(Empty::<Bytes>::new())
                .unwrap()
        };
        let first = sender.send_request(get()).await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        first.into_body().collect().await.unwrap();

        // The laptop is tagged while its connection stays open.
        let mut tagged = device("laptop", OWNER, "127.0.0.2");
        tagged.tagged = true;
        fake.add_device(tagged);
        let second = sender.send_request(get()).await.unwrap();
        assert_eq!(second.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn unauthorized_connections_are_capped_per_address() {
        let unauthorized = Arc::new(Unauthorized::default());
        let stranger: IpAddr = "127.0.0.9".parse().unwrap();
        let admitted: Vec<_> = (0..MAX_UNAUTHORIZED_PER_ADDRESS)
            .map(|_| unauthorized.admit(stranger).unwrap())
            .collect();
        assert!(unauthorized.admit(stranger).is_none());
        assert!(unauthorized.admit("127.0.0.2".parse().unwrap()).is_some());
        drop(admitted);
        assert!(unauthorized.per_address.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn stopping_a_server_closes_its_connections() {
        let authorizer = Arc::new(Authorizer::new(fake()).await.unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = listener.local_addr().unwrap();
        let serving = tokio::spawn(serve(listener, Router::new(), authorizer));
        let mut stream = connect_from("127.0.0.2", server).await;
        // Let the server accept and authorize the connection.
        tokio::time::sleep(Duration::from_millis(100)).await;
        serving.abort();
        let mut rest = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut rest))
            .await
            .expect("the connection closes with its server")
            .unwrap();
    }

    #[tokio::test]
    async fn a_tagged_node_refuses_to_start() {
        let mut me = device("me", OWNER, "127.0.0.1");
        me.tagged = true;
        assert!(matches!(
            Authorizer::new(Fake::new(me)).await,
            Err(tailscale::Error::Tagged)
        ));
    }
}
