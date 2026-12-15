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

pub(in crate::daemon) fn watch(path: PathBuf, servers: &mut JoinSet<Infallible>) -> Certificate {
    let (send, receive) = watch::channel(None);
    let reload = async move {
        let mut previous = Vec::new();
        loop {
            match std::fs::read(&path) {
                Ok(pem) if pem != previous => match native_tls::Identity::from_pkcs8(&pem, &pem)
                    .and_then(native_tls::TlsAcceptor::new)
                {
                    Ok(tls) => {
                        send.send_replace(Some(tls.into()));
                        previous = pem;
                        tracing::info!("loaded HTTPS certificate");
                    }
                    Err(error) => {
                        tracing::error!(%error, file=%path.display(),"invalid HTTPS certificate")
                    }
                },
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error,file=%path.display(),"can't read HTTPS certificate; check certificate provisioning")
                }
            }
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

// Scoped to polling one request, including its HTML fragments and redirects.
// An HTTPS request here has no prefix. Ordinary HTTP has no routing context.
tokio::task_local! { static ROUTE: Option<Forwarded>; }

pub(super) fn local(path: impl AsRef<str>) -> String {
    let path = path.as_ref();
    ROUTE
        .try_with(|route| route.as_ref().map(|r| format!("{}{path}", r.prefix)))
        .ok()
        .flatten()
        .unwrap_or_else(|| path.to_owned())
}

pub(super) fn node_url(id: &NodeId, addr: SocketAddr) -> String {
    ROUTE
        .try_with(|route| {
            if route.as_ref().is_some_and(|r| &r.entry.node == id) {
                "/".to_owned()
            } else {
                format!("/via/{}/", percent_encode(id.as_str()))
            }
        })
        .unwrap_or_else(|_| format!("http://{addr}/"))
}

pub(super) fn secure() -> bool {
    ROUTE.try_with(Option::is_none).unwrap_or(false)
}

pub(super) fn forwarded() -> bool {
    ROUTE.try_with(Option::is_some).unwrap_or(false)
}

pub(super) fn connection(path: &str) -> Markup {
    ROUTE
        .try_with(|route| {
            html! {
                @if let Some(r)=route {
                    p.note { "Connected via " (r.entry.name) }
                    a #direct href={ (r.direct) (path) } target="_blank" rel="noopener noreferrer" {
                        "Open directly" @if r.direct.starts_with("http:") { " over HTTP" } " ↗"
                    }
                }
            }
        })
        .unwrap_or_default()
}

pub(in crate::daemon) fn http(
    web: Router,
    me: Device,
    port: u16,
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
                None => format!("http://{}", SocketAddr::new(me.ips[0], port)),
            };
            let route = Forwarded {
                entry,
                prefix: format!("/via/{}", percent_encode(me.id.as_str())),
                direct,
            };
            async move {
                let mut response = ROUTE.scope(Some(route), next.run(request)).await;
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
                .scope(None, async move {
                    if req.method() != Method::GET && req.method() != Method::HEAD
                        || req.headers().contains_key(header::UPGRADE)
                    {
                        actions::same_origin(req, next).await
                    } else {
                        next.run(req).await
                    }
                })
                .await
        }))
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
    if !api.remote.lock().unwrap().states.contains_key(&id) {
        return (
            StatusCode::NOT_FOUND,
            "Unknown Node. Wait for Fleet discovery or open the Node directly.",
        )
            .into_response();
    }
    let Ok(net) = api.current_tailnet().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(ip) = net
        .owned_devices()
        .find(|d| d.id == id)
        .and_then(|d| d.ips.first())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let addr = SocketAddr::new(*ip, api.port);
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
    // Pairing a Peripheral can take minutes.
    let wait = if request.method() == Method::POST {
        300
    } else {
        30
    };
    match timeout(Duration::from_secs(wait), relay::<T>(request, addr, &path)).await {
        Ok(Ok(response)) => response,
        result => {
            tracing::warn!(%id,?result,"UI forwarding failed");
            (
                StatusCode::BAD_GATEWAY,
                "Could not reach this Node. Check its connection before retrying.",
            )
                .into_response()
        }
    }
}

async fn relay<T: LocalApi>(
    mut request: Request,
    addr: SocketAddr,
    path: &str,
) -> Result<Response, BoxError> {
    let stream = timeout(Duration::from_secs(5), TcpStream::connect(addr)).await??;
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
    if upgrade || request.method() == Method::POST {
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
        return Ok((
            StatusCode::BAD_GATEWAY,
            axum::response::Html(
                html! {
                    p {"Upgrade this Node to use it through Heighliner."}
                    a href={ "http://" (addr) (path) } {"Open directly over HTTP"}
                }
                .into_string(),
            ),
        )
            .into_response());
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
                _=tokio::io::copy_bidirectional(&mut browser,&mut server)=>{},
                _=async {
                    loop {
                        tokio::time::sleep(super::input::RECHECK_EVERY).await;
                        if recheck.authorize().await.is_err(){break}
                    }
                }=>{}
            }
        });
    }
    response.headers_mut().remove(header::TRANSFER_ENCODING);
    response.headers_mut().remove(header::SET_COOKIE);
    response.headers_mut().remove("x-heighliner-ui");
    Ok(response.map(Body::new))
}
