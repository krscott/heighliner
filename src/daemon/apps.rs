//! This Node's Apps (ADR-0014): each is served on a port of its own, on
//! this Node's Tailscale addresses, to the owner's devices, and relayed to
//! where it listens on localhost.
//!
//! An App may have no protection of its own against other web sites, so a
//! browser's write, WebSocket or read by a script is relayed only from the
//! App's own pages, and only names of this Node reach it, which rebound
//! domains aren't. Other sites can still link to an App or embed it.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::pending;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU16;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Extension, Path, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Version, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, post};
use axum::{Json, Router};
use futures_util::{StreamExt, stream};
use http_body_util::{BodyStream, StreamBody};
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

use super::api::{Answer, Api, Refusal, rejected};
use super::ui::https::Certificate;
use super::{Changes, Declarations, hosts, signal};
use crate::api::{self, AddApp, AppStatus};
use crate::app::{App, AppName, AppPort, AppState};
use crate::auth::{self, Authorizer, Recheck};
use crate::http::BoxError;
use crate::protocol::NodeApps;
use crate::tailscale::{Device, LocalApi};

/// How long connecting to an App may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long until an App that couldn't be served is tried again.
const RETRY_EVERY: Duration = Duration::from_secs(30);

/// How long adding an App may take to say whether it is served.
const SERVE_TIMEOUT: Duration = Duration::from_secs(5);

/// What came of serving each App, as declared when it was tried: why it
/// can't be reached, if it can't.
pub(super) type Outcomes = Arc<watch::Sender<BTreeMap<AppName, (App, Result<(), String>)>>>;

/// How this Node serves its Apps, as its API shows it.
#[derive(Clone)]
pub(super) struct Here {
    pub https: bool,
    pub outcomes: Outcomes,
}

/// Where the owner's devices open the App on `port` of `device`, as they
/// open its UI: by name over HTTPS, as its certificate needs, and by
/// address over HTTP, which works without MagicDNS.
pub(super) fn url(https: bool, device: &Device, port: AppPort) -> Option<String> {
    if https {
        return Some(format!("https://{}:{port}/", device.dns_name));
    }
    let ip = device.ips.iter().find(|ip| ip.is_ipv4());
    let ip = ip.or(device.ips.first())?;
    let addr = SocketAddr::new(*ip, port.into());
    Some(format!("http://{addr}/"))
}

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(api::APPS, post(add::<T>))
        .route("/api/v1/apps/{name}", delete(remove::<T>))
        .with_state(api)
}

async fn add<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    add: Result<Json<AddApp>, JsonRejection>,
) -> Answer<AppStatus> {
    let Json(AddApp { name, local_port }) = add.map_err(rejected)?;
    api.edit_file("apps", |file, text| file.add_app(text, &name, local_port))?;
    api.applied()?;
    let app = api.declarations.lock().unwrap().apps().get(&name).copied();
    let mut outcomes = api.apps.outcomes.subscribe();
    let tried = outcomes.wait_for(|outcomes| outcomes.get(&name).map(|(app, _)| *app) == app);
    // Later, its status says.
    let _ = tokio::time::timeout(SERVE_TIMEOUT, tried).await;
    let status = api.status().await;
    let added = status
        .menus
        .into_iter()
        .find(|menu| menu.node == status.node)
        .and_then(|menu| menu.apps.into_iter().find(|app| app.name == name));
    added.map(Json).ok_or_else(|| {
        Refusal(
            StatusCode::CONFLICT,
            format!("{name} was removed again while it was being added"),
        )
    })
}

async fn remove<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(name): Path<AppName>,
) -> Answer<()> {
    api.edit_file("apps", |file, text| file.remove_app(text, &name))?;
    Ok(Json(api.applied()?))
}

impl<T: LocalApi + Clone> Api<T> {
    /// How this Node's Apps are.
    pub(super) fn own_apps(&self) -> NodeApps {
        let apps = self.declarations.lock().unwrap().apps();
        let listening = if apps.is_empty() {
            BTreeSet::new()
        } else {
            listening()
        };
        let outcomes = self.apps.outcomes.borrow();
        let states = apps
            .into_iter()
            .filter_map(|(name, app)| {
                // Unknown until it was tried as it is declared.
                let (_, outcome) = outcomes.get(&name).filter(|(tried, _)| *tried == app)?;
                let state = match outcome {
                    Err(message) => AppState::Error {
                        message: message.clone(),
                    },
                    Ok(()) if listening.contains(&app.local_port.get()) => AppState::Running,
                    Ok(()) => AppState::NotRunning,
                };
                Some((name, state))
            })
            .collect();
        NodeApps {
            https: self.apps.https,
            states,
        }
    }
}

/// The ports anything listens on at localhost, by the kernel's lists of TCP
/// sockets, which show whether an App runs without connecting to it, as
/// that would wake one that starts on demand.
fn listening() -> BTreeSet<u16> {
    // Addresses are shown as native-endian words.
    let words = |octets: &[u8]| -> String {
        octets
            .as_chunks()
            .0
            .iter()
            .map(|word| format!("{:08X}", u32::from_ne_bytes(*word)))
            .collect()
    };
    let localhost = [
        words(&Ipv4Addr::LOCALHOST.octets()),
        words(&Ipv4Addr::UNSPECIFIED.octets()),
        words(&Ipv6Addr::LOCALHOST.octets()),
        words(&Ipv6Addr::UNSPECIFIED.octets()),
        words(&Ipv4Addr::LOCALHOST.to_ipv6_mapped().octets()),
    ];
    const LISTEN: &str = "0A";
    // Either is missing if its protocol is off.
    let v4 = std::fs::read_to_string("/proc/net/tcp").unwrap_or_default();
    let v6 = std::fs::read_to_string("/proc/net/tcp6").unwrap_or_default();
    let port = |line: &str| {
        let mut fields = line.split_whitespace().skip(1);
        let (addr, port) = fields.next()?.split_once(':')?;
        let listens = fields.nth(1) == Some(LISTEN) && localhost.iter().any(|ip| ip == addr);
        u16::from_str_radix(port, 16).ok().filter(|_| listens)
    };
    v4.lines().chain(v6.lines()).filter_map(port).collect()
}

/// Serves the Apps the config file declares, as it changes.
pub(super) struct Server<T> {
    pub declarations: Arc<Mutex<Declarations>>,
    pub changes: Changes,
    pub authorizer: Arc<Authorizer<T>>,
    pub me: Device,
    /// Those of this device's addresses that this machine has.
    pub ips: Vec<IpAddr>,
    /// Given if Apps are served over HTTPS.
    pub certificate: Option<Certificate>,
    pub outcomes: Outcomes,
}

/// An App being served. Dropping it closes its connections.
struct Serving {
    app: App,
    /// A server for each address.
    servers: JoinSet<Infallible>,
    /// Closes the WebSockets, which outlive their server, when dropped.
    _open: watch::Sender<()>,
}

impl<T: LocalApi> Server<T> {
    pub(super) async fn run(mut self) -> Infallible {
        let mut changed = self.changes.subscribe();
        let mut serving: BTreeMap<AppName, Serving> = BTreeMap::new();
        loop {
            let apps = self.declarations.lock().unwrap().apps();
            // First, since one may have had a port another now has.
            let stopped: Vec<AppName> = serving
                .iter()
                .filter(|(name, serving)| apps.get(name) != Some(&serving.app))
                .map(|(name, _)| name.clone())
                .collect();
            for name in stopped {
                if let Some(mut stopped) = serving.remove(&name) {
                    // Until its ports are free.
                    stopped.servers.shutdown().await;
                }
            }
            let certified = self.certified();
            let mut outcomes = BTreeMap::new();
            for (name, app) in apps {
                let mut outcome = certified.clone();
                if !serving.contains_key(&name) {
                    match self.serve(&name, app).await {
                        Ok(started) => {
                            serving.insert(name.clone(), started);
                        }
                        Err(error) => outcome = Err(error),
                    }
                }
                outcomes.insert(name, (app, outcome));
            }
            self.report(outcomes);
            let certificate_changed = async {
                match &mut self.certificate {
                    Some(certificate) => {
                        if certificate.changed().await.is_err() {
                            pending().await
                        }
                    }
                    None => pending().await,
                }
            };
            tokio::select! {
                _ = changed.changed() => {}
                () = certificate_changed => {}
                () = tokio::time::sleep(RETRY_EVERY) => {}
            }
        }
    }

    /// Whether connections can be answered: over HTTPS, not without a
    /// certificate.
    fn certified(&self) -> Result<(), String> {
        match &self.certificate {
            Some(certificate) if certificate.borrow().is_none() => Err(
                "its Node has no valid HTTPS certificate; check `journalctl -u heighliner-certificate` there"
                    .to_owned(),
            ),
            _ => Ok(()),
        }
    }

    /// Shows `outcomes`, and logs what went wrong, if they are news.
    fn report(&self, outcomes: BTreeMap<AppName, (App, Result<(), String>)>) {
        let news = self.outcomes.send_if_modified(|shown| {
            for (name, outcome) in &outcomes {
                if let (_, Err(error)) = outcome
                    && shown.get(name) != Some(outcome)
                {
                    tracing::error!(%name, %error, "can't serve an app");
                }
            }
            let news = *shown != outcomes;
            *shown = outcomes;
            news
        });
        if news {
            signal(&self.changes);
        }
    }

    async fn serve(&self, name: &AppName, app: App) -> Result<Serving, String> {
        let port = u16::from(app.port);
        let mut listeners = Vec::new();
        for ip in &self.ips {
            let addr = SocketAddr::new(*ip, port);
            let listener = TcpListener::bind(addr)
                .await
                .map_err(|error| format!("can't listen on {addr}: {error}"))?;
            listeners.push(listener);
        }
        let (open, closed) = watch::channel(());
        let proxy = Arc::new(Proxy {
            name: name.clone(),
            node: self.me.name.clone(),
            local_port: app.local_port,
            scheme: match self.certificate {
                Some(_) => "https",
                None => "http",
            },
            closed,
        });
        let router = Router::new().fallback(relay::<T>).with_state(proxy);
        let router = auth::only_for_hosts(router, hosts(&self.me, port));
        let mut servers = JoinSet::new();
        for listener in listeners {
            servers.spawn(auth::serve_with(
                listener,
                router.clone(),
                self.authorizer.clone(),
                auth::HEADER_TIMEOUT,
                self.certificate.clone(),
            ));
        }
        tracing::info!(%name, port, local_port = app.local_port, "serving an app");
        Ok(Serving {
            app,
            servers,
            _open: open,
        })
    }
}

/// How requests to an App reach it.
struct Proxy {
    name: AppName,
    /// This Node's machine name.
    node: String,
    local_port: NonZeroU16,
    scheme: &'static str,
    /// Fails once the App is no longer served.
    closed: watch::Receiver<()>,
}

/// Whether a browser may have sent a request with `headers` for a page of
/// another site.
fn from_another_site(headers: &HeaderMap, scheme: &str) -> bool {
    let text = |name: HeaderName| headers.get(name).and_then(|value| value.to_str().ok());
    match text(HeaderName::from_static("sec-fetch-site")) {
        // Says so even where a page's policy has Origin hidden, as null.
        Some("same-origin" | "none") => return false,
        Some(_) => return true,
        // Browsers leave it out over HTTP, and other clients always.
        None => {}
    }
    headers.contains_key(header::ORIGIN)
        && text(header::ORIGIN)
            .zip(text(header::HOST))
            .is_none_or(|(origin, host)| {
                !origin.eq_ignore_ascii_case(&format!("{scheme}://{host}"))
            })
}

/// Removes the headers that are about one connection rather than what it
/// carries.
fn remove_connection_headers(headers: &mut HeaderMap) {
    let named: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();
    for name in named.into_iter().chain([
        header::CONNECTION,
        header::PROXY_AUTHENTICATE,
        header::PROXY_AUTHORIZATION,
        header::TE,
        header::TRAILER,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
        HeaderName::from_static("keep-alive"),
        HeaderName::from_static("proxy-connection"),
    ]) {
        headers.remove(name);
    }
}

async fn relay<T: LocalApi>(
    State(proxy): State<Arc<Proxy>>,
    Extension(recheck): Extension<Recheck<T>>,
    request: Request,
) -> Response {
    let headers = request.headers();
    // Browsers name the origin when a script means to read the answer,
    // which an App may let any site do, but not when following a link.
    let links = matches!(*request.method(), Method::GET | Method::HEAD)
        && !headers.contains_key(header::UPGRADE)
        && !headers.contains_key(header::ORIGIN);
    if !links && from_another_site(headers, proxy.scheme) {
        return (
            StatusCode::FORBIDDEN,
            format!(
                "only {}'s own pages can send this; heighliner refused it, since it came from another site",
                proxy.name
            ),
        )
            .into_response();
    }
    let Some(stream) = connect(proxy.local_port).await else {
        return (
            StatusCode::BAD_GATEWAY,
            format!(
                "{} isn't running: nothing answers on localhost port {} of {}. Start it there, or remove it with `heighliner app remove`.",
                proxy.name, proxy.local_port, proxy.node
            ),
        )
            .into_response();
    };
    let mut closed = proxy.closed.clone();
    let ended = async move {
        tokio::select! {
            // It never changes; this ends once the App isn't served.
            _ = closed.changed() => {}
            () = recheck.revoked() => {}
        }
    };
    match exchange(stream, proxy.scheme, request, Box::pin(ended)).await {
        Ok(response) => response,
        Err(error) => {
            tracing::debug!(name = %proxy.name, %error, "a request to an app failed");
            (
                StatusCode::BAD_GATEWAY,
                format!("{} didn't answer: {error}", proxy.name),
            )
                .into_response()
        }
    }
}

/// Connects to whichever address of localhost an App listens on.
async fn connect(port: NonZeroU16) -> Option<TcpStream> {
    let localhost: [IpAddr; 2] = [Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()];
    for ip in localhost {
        let connecting = TcpStream::connect((ip, port.get()));
        if let Ok(Ok(stream)) = tokio::time::timeout(CONNECT_TIMEOUT, connecting).await {
            let _ = stream.set_nodelay(true);
            return Some(stream);
        }
    }
    None
}

/// Why a request was ended early.
const CUT_OFF: &str = "the App or the caller's access to it was removed";

/// Sends `request` over `stream` and streams the response back, or relays
/// the WebSocket it opens, until `ended`.
async fn exchange(
    stream: TcpStream,
    scheme: &'static str,
    mut request: Request,
    mut ended: Pin<Box<dyn Future<Output = ()> + Send>>,
) -> Result<Response, BoxError> {
    let websocket = HeaderValue::from_static("websocket");
    let browser = request
        .headers()
        .get(header::UPGRADE)
        .is_some_and(|to| to.as_bytes().eq_ignore_ascii_case(websocket.as_bytes()))
        .then(|| hyper::upgrade::on(&mut request));
    let (mut parts, body) = request.into_parts();
    let headers = &mut parts.headers;
    remove_connection_headers(headers);
    if browser.is_some() {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        headers.insert(header::UPGRADE, websocket.clone());
    }
    // An App may trust these to describe how it was reached.
    for name in [
        "forwarded",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-real-ip",
    ] {
        headers.remove(name);
    }
    headers.insert("x-forwarded-proto", HeaderValue::from_static(scheme));
    // Without a scheme and host, as servers expect.
    let path = parts.uri.path_and_query().map_or("/", |path| path.as_str());
    let mut upstream = hyper::Request::new(body);
    *upstream.uri_mut() = path.parse()?;
    *upstream.method_mut() = parts.method;
    *upstream.headers_mut() = parts.headers;

    let (mut sender, connection) =
        hyper::client::conn::http1::handshake::<_, Body>(TokioIo::new(stream)).await?;
    tokio::spawn(connection.with_upgrades());
    let mut response = tokio::select! {
        response = sender.send_request(upstream) => response?,
        () = &mut ended => return Err(CUT_OFF.into()),
    };
    // Whatever the App speaks, this connection's own version applies.
    *response.version_mut() = Version::HTTP_11;
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        let browser = browser.ok_or("it changed protocols unasked")?;
        let app = hyper::upgrade::on(&mut response);
        tokio::spawn(crate::http::tunnel(browser, app, ended));
        let headers = response.headers_mut();
        remove_connection_headers(headers);
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        headers.insert(header::UPGRADE, websocket);
        return Ok(response.map(Body::new));
    }
    remove_connection_headers(response.headers_mut());
    // It would hold for every port of this Node's name, and so break the
    // UI over HTTP.
    response
        .headers_mut()
        .remove(header::STRICT_TRANSPORT_SECURITY);
    Ok(response.map(|body| {
        let relayed = (BodyStream::new(body), ended);
        let body = stream::unfold(relayed, async |(mut body, mut ended)| {
            let frame = tokio::select! {
                frame = body.next() => frame?.map_err(BoxError::from),
                // An error, so that what arrived doesn't pass for all of it.
                () = &mut ended => Err(CUT_OFF.into()),
            };
            Some((frame, (body, ended)))
        });
        Body::new(StreamBody::new(body))
    }))
}

#[cfg(test)]
mod tests;
