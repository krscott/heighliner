//! HTTPS keeps a single browser origin. The destination renders its own
//! pages under /via/<Node ID>/ and never forwards again.
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Request, State},
    http::{Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use hyper_util::rt::TokioIo;
use maud::{Markup, html};
use openssl::{
    asn1::{Asn1Time, Asn1TimeRef},
    x509::X509,
};
use tokio::{net::TcpStream, sync::watch, task::JoinSet, time::timeout};
use tokio_native_tls::{TlsAcceptor, native_tls};

use super::{Api, actions, api, percent_encode};
use crate::{
    auth::Recheck,
    http::BoxError,
    model::NodeId,
    tailscale::{Device, Identity, LocalApi},
};

type Certificate = watch::Receiver<Option<TlsAcceptor>>;

fn current(cert: &X509, now: &Asn1TimeRef) -> bool {
    cert.not_before() <= now && cert.not_after() > now
}

pub(super) fn certificate(
    pem: &[u8],
    dns: &str,
    now: &Asn1TimeRef,
) -> Result<(X509, TlsAcceptor), BoxError> {
    let cert = X509::from_pem(pem)?;
    if !current(&cert, now) {
        return Err("certificate is outside its validity period".into());
    }
    if !cert.subject_alt_names().is_some_and(|names| {
        names.iter().any(|n| {
            n.dnsname()
                .is_some_and(|name| name.eq_ignore_ascii_case(dns))
        })
    }) {
        return Err(format!("certificate does not cover {dns}").into());
    }
    let key = openssl::pkey::PKey::private_key_from_pem(pem)?;
    if !cert.public_key()?.public_eq(&key) {
        return Err("certificate and private key do not match".into());
    }
    let identity = native_tls::Identity::from_pkcs8(pem, pem)?;
    Ok((cert, native_tls::TlsAcceptor::new(identity)?.into()))
}

pub(in crate::daemon) fn watch(
    path: PathBuf,
    dns: String,
    servers: &mut JoinSet<Infallible>,
) -> Certificate {
    let (send, receive) = watch::channel(None);
    let reload = async move {
        let mut last_error = None;
        let mut loaded: Option<(Vec<u8>, X509)> = None;
        loop {
            let mut refresh = || -> Result<_, BoxError> {
                let now = Asn1Time::days_from_now(0)?;
                if loaded
                    .as_ref()
                    .is_some_and(|(_, cert)| !current(cert, &now))
                {
                    send.send_replace(None);
                    loaded = None;
                }
                let pem = std::fs::read(&path)?;
                if loaded.as_ref().is_none_or(|(previous, _)| *previous != pem) {
                    let (cert, tls) = certificate(&pem, &dns, &now)?;
                    send.send_replace(Some(tls));
                    loaded = Some((pem, cert));
                    tracing::info!("loaded HTTPS certificate");
                }
                Ok(())
            };
            let error = refresh().err().map(|e| e.to_string());
            if let Some(error) = &error
                && Some(error) != last_error.as_ref()
            {
                tracing::warn!(%error, file=%path.display(),"can't load HTTPS certificate; check certificate provisioning");
            }
            last_error = error;
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    };
    servers.spawn(reload);
    receive
}

struct Forwarded {
    entry: Identity,
    prefix: String,
    direct: String,
}

enum Route {
    Http,
    Https,
    Forwarded(Forwarded),
}

// Scope the rendering context to one request, including fragments and redirects.
tokio::task_local! { static ROUTE: Route; }

fn route<R>(f: impl Fn(&Route) -> R) -> R {
    ROUTE.try_with(&f).unwrap_or_else(|_| f(&Route::Http))
}

pub(super) fn local(path: impl AsRef<str>) -> String {
    let path = path.as_ref();
    route(|route| match route {
        Route::Forwarded(r) => format!("{}{path}", r.prefix),
        _ => path.to_owned(),
    })
}

pub(super) fn node_url(id: &NodeId, addr: SocketAddr) -> String {
    route(|route| match route {
        Route::Http => format!("http://{addr}/"),
        Route::Forwarded(r) if &r.entry.node == id => "/".to_owned(),
        _ => format!("/via/{}/", percent_encode(id.as_str())),
    })
}

// Forwarded requests arrive over HTTP after the entry Node checks the browser's HTTPS origin.
pub(super) fn listener_scheme() -> &'static str {
    route(|r| match r {
        Route::Https => "https",
        Route::Forwarded(_) | Route::Http => "http",
    })
}

pub(super) fn installable() -> bool {
    route(|r| !matches!(r, Route::Http))
}

pub(super) fn entry_id(here: &NodeId) -> Option<String> {
    route(|r| match r {
        Route::Http => None,
        Route::Https => Some(percent_encode(here.as_str())),
        Route::Forwarded(r) => Some(percent_encode(r.entry.node.as_str())),
    })
}

pub(super) fn forwarded() -> bool {
    route(|r| matches!(r, Route::Forwarded(_)))
}

pub(super) fn connection(path: &str) -> Markup {
    route(|route| {
        html! {
            @if let Route::Forwarded(r) = route {
                p.note { "Connected via " (r.entry.name) }
                a #direct href={ (r.direct) (path) } target="_blank" rel="noopener noreferrer" {
                    "Open directly" @if r.direct.starts_with("http:") { " over HTTP" } " ↗"
                }
            }
        }
    })
}

pub(in crate::daemon) fn http(
    web: Router,
    me: Device,
    addr: SocketAddr,
    tls: Option<(u16, Certificate)>,
) -> Router {
    let ready = move || {
        tls.as_ref()
            .and_then(|(port, cert)| cert.borrow().as_ref().map(|_| *port))
    };
    let advertised = ready.clone();
    let forwarded = web
        .clone()
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            let entry = request.extensions().get::<Identity>().unwrap().clone();
            let direct = match ready() {
                Some(port) => format!("https://{}:{port}", me.dns_name),
                None => format!("http://{addr}"),
            };
            let route = Forwarded {
                entry,
                prefix: format!("/via/{}", percent_encode(me.id.as_str())),
                direct,
            };
            async move {
                let mut response = ROUTE
                    .scope(Route::Forwarded(route), next.run(request))
                    .await;
                response
                    .headers_mut()
                    .insert("x-heighliner-ui", "1".parse().unwrap());
                response
            }
        }));
    web.nest("/forward/", forwarded).route(
        api::HTTPS_PORT,
        get(move || async move { Json(advertised()) }),
    )
}

pub(in crate::daemon) fn router<T: LocalApi + Clone>(web: Router, api: Api<T>) -> Router {
    let via = Router::new()
        .route("/via/{node}/", any(forward::<T>))
        .route("/via/{node}/{*path}", any(forward::<T>))
        .with_state(api);
    web.merge(via)
        .route(
            "/manifest.webmanifest",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "application/manifest+json")],
                    include_str!("manifest.webmanifest"),
                )
            }),
        )
        .route(
            "/icon-192.png",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "image/png")],
                    include_bytes!("icon-192.png").as_slice(),
                )
            }),
        )
        .route(
            "/icon-512.png",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "image/png")],
                    include_bytes!("icon-512.png").as_slice(),
                )
            }),
        )
        .layer(middleware::from_fn(|req: Request, next: Next| async move {
            ROUTE
                .scope(Route::Https, async move {
                    if needs_origin(&req) {
                        actions::same_origin(req, next).await
                    } else {
                        next.run(req).await
                    }
                })
                .await
        }))
}

fn needs_origin(req: &Request) -> bool {
    !matches!(*req.method(), Method::GET | Method::HEAD)
        || req.headers().contains_key(header::UPGRADE)
}

#[derive(serde::Deserialize)]
struct Target {
    node: NodeId,
}

async fn forward<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(target): Path<Target>,
    request: Request,
) -> Response {
    let id = target.node;
    let Ok(net) = api.current_tailnet().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(device) = net.owned_devices().find(|d| d.id == id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(path) = request
        .uri()
        .path_and_query()
        .unwrap()
        .as_str()
        .strip_prefix(&format!("/via/{}/", percent_encode(id.as_str())))
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let path = format!("/{path}");
    let incompatible = {
        let remote = api.remote.lock().unwrap();
        let incompatible = remote.incompatible.contains_key(&id);
        if !incompatible && !remote.states.contains_key(&id) {
            return (StatusCode::NOT_FOUND, "Could not verify this Node. Check that both Nodes are online and running Heighliner.").into_response();
        }
        incompatible
    };
    // Pairing a Peripheral can take minutes.
    let posting = request.method() == Method::POST;
    let wait = if posting { 300 } else { 30 };
    match timeout(
        Duration::from_secs(wait),
        relay::<T>(request, device, api.port, &path, incompatible),
    )
    .await
    {
        Ok(Ok(response)) => response,
        result => {
            tracing::warn!(%id, ?result, "UI forwarding failed");
            (
                StatusCode::BAD_GATEWAY,
                if posting {
                    "Could not confirm the action. Check the current state before trying again."
                } else {
                    "Lost contact with this Node. Check its connection before retrying."
                },
            )
                .into_response()
        }
    }
}

async fn relay<T: LocalApi>(
    mut request: Request,
    device: &Device,
    port: u16,
    path: &str,
    incompatible: bool,
) -> Result<Response, BoxError> {
    // Try alternate addresses only before sending anything, never replay a POST.
    let mut connected = None;
    for ip in &device.ips {
        let addr = SocketAddr::new(*ip, port);
        if let Ok(Ok(stream)) = timeout(Duration::from_secs(3), TcpStream::connect(addr)).await {
            connected = Some((addr, stream));
            break;
        }
    }
    let Some((addr, stream)) = connected else {
        return Ok((
            StatusCode::BAD_GATEWAY,
            "Could not reach this Node. Check its connection before retrying.",
        )
            .into_response());
    };
    if incompatible {
        return Ok(upgrade_notice(addr, path));
    }
    stream.set_nodelay(true)?;
    let (mut client, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(connection.with_upgrades());
    // Construct a fresh request. Never pass browser credentials or let an
    // incoming Host, absolute URL or forwarding header select a destination.
    let mut builder = hyper::Request::builder()
        .method(request.method())
        .uri(format!("/forward{path}"))
        .header(header::HOST, addr.to_string());
    for key in [
        header::CONTENT_TYPE,
        header::HeaderName::from_static("x-heighliner-session"),
    ] {
        if let Some(value) = request.headers().get(&key) {
            builder = builder.header(key, value);
        }
    }
    let upgrade = request.headers().contains_key(header::UPGRADE);
    if needs_origin(&request) {
        builder = builder.header(header::ORIGIN, format!("http://{addr}"));
    }
    let browser = if upgrade {
        builder = builder
            .header(header::CONNECTION, "upgrade")
            .header(header::UPGRADE, "websocket");
        for key in [header::SEC_WEBSOCKET_KEY, header::SEC_WEBSOCKET_VERSION] {
            builder = builder.header(
                &key,
                request
                    .headers()
                    .get(&key)
                    .ok_or("missing WebSocket header")?,
            );
        }
        let recheck = request
            .extensions()
            .get::<Recheck<T>>()
            .ok_or("no caller")?
            .clone();
        Some((hyper::upgrade::on(&mut request), recheck))
    } else {
        None
    };
    let mut response = client
        .send_request(builder.body(request.into_body())?)
        .await?;
    // TODO(#83): Drop the upgrade notice once every Node serves /forward.
    if !response.headers().contains_key("x-heighliner-ui") {
        if response.status() != StatusCode::NOT_FOUND {
            return Ok((
                StatusCode::BAD_GATEWAY,
                format!(
                    "The destination Node refused forwarding ({}). Check its Tailscale connection.",
                    response.status()
                ),
            )
                .into_response());
        }
        return Ok(upgrade_notice(addr, path));
    }
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        let (browser, recheck) = browser.ok_or("unexpected upgrade")?;
        let server = hyper::upgrade::on(&mut response);
        tokio::spawn(async move {
            let (Ok(browser), Ok(server)) = tokio::join!(browser, server) else {
                return;
            };
            let mut browser = TokioIo::new(browser);
            let mut server = TokioIo::new(server);
            tokio::select! {
                _ = tokio::io::copy_bidirectional(&mut browser, &mut server) => {},
                _ = async {
                    loop {
                        tokio::time::sleep(super::input::RECHECK_EVERY).await;
                        if recheck.authorize().await.is_err() { break; }
                    }
                } => {}
            }
        });
    }
    response.headers_mut().remove(header::TRANSFER_ENCODING);
    response.headers_mut().remove(header::SET_COOKIE);
    response.headers_mut().remove("x-heighliner-ui");
    Ok(response.map(Body::new))
}

fn upgrade_notice(addr: SocketAddr, path: &str) -> Response {
    let notice = html! {
        p {"These Nodes can't forward this page. Upgrade the older version of Heighliner."}
        a href={ "http://" (addr) (path) } {"Open directly over HTTP"}
    };
    (
        StatusCode::BAD_GATEWAY,
        axum::response::Html(notice.into_string()),
    )
        .into_response()
}
