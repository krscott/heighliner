use std::path::Path as FilePath;

use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::http::request::Builder;
use axum::routing::{any, get};
use futures_util::{SinkExt, TryStreamExt};
use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpSocket;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use super::*;
use crate::cli::Client;
use crate::daemon::Daemon;
use crate::tailscale::UserId;
use crate::tailscale::fake::{Fake, device};

const OWNER: UserId = UserId::new(1);
/// The owner's other device, from which tests connect by default.
const PHONE: &str = "127.0.0.1";
const STRANGER: &str = "127.0.8.8";
const WAIT: Duration = Duration::from_secs(10);

/// A daemon serving at `ip`, which no other test may use: Apps' ports are
/// the same for all.
struct Node {
    ip: IpAddr,
    fake: Fake,
    daemon: Daemon<Fake>,
    client: Client,
    port: u16,
    _servers: JoinSet<Infallible>,
    dir: tempfile::TempDir,
}

async fn node(ip: &str) -> Node {
    node_with(ip, |_, _| {}).await
}

async fn node_with(ip: &str, set_up: impl FnOnce(&mut Daemon<Fake>, &FilePath)) -> Node {
    let fake = Fake::new(device("desk", OWNER, ip));
    fake.add_device(device("phone", OWNER, PHONE));
    fake.add_device(device("stranger", UserId::new(2), STRANGER));
    let port = crate::syncthing::test_instance::free_port();
    let dir = tempfile::tempdir().unwrap();
    let mut daemon = Daemon::open(fake.clone(), dir.path(), port).await.unwrap();
    set_up(&mut daemon, dir.path());
    let servers = daemon.listen().await.unwrap();
    Node {
        ip: ip.parse().unwrap(),
        client: Client::connect(&fake, port, None).await.unwrap(),
        fake,
        daemon,
        port,
        _servers: servers,
        dir,
    }
}

impl Node {
    /// Adds an App listening on `local`, and returns where it is served.
    async fn add(&self, name: &str, local: u16) -> SocketAddr {
        let local = NonZeroU16::new(local).unwrap();
        let app = self.client.add_app(app_name(name), local).await.unwrap();
        let url: axum::http::Uri = app.url.unwrap().parse().unwrap();
        SocketAddr::new(self.ip, url.port_u16().unwrap())
    }

    async fn apps(&self) -> Vec<AppStatus> {
        let status = self.client.status().await.unwrap();
        status
            .menus
            .into_iter()
            .flat_map(|menu| menu.apps)
            .collect()
    }
}

fn app_name(name: &str) -> AppName {
    name.parse().unwrap()
}

async fn eventually(mut holds: impl AsyncFnMut() -> bool) {
    let holds = async {
        while !holds().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(WAIT, holds).await.expect("in time");
}

/// Runs `router` on localhost, and returns its port.
async fn app(router: Router) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, router).await });
    port
}

/// Answers with the request as it arrived.
async fn echo(request: Request) -> String {
    let (parts, body) = request.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    let body = String::from_utf8_lossy(&body);
    format!(
        "{} {}\n{:?}\n{body}",
        parts.method, parts.uri, parts.headers
    )
}

async fn send(addr: SocketAddr, request: Request) -> hyper::Response<hyper::body::Incoming> {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake::<_, Body>(TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(connection);
    sender.send_request(request).await.unwrap()
}

async fn text(response: hyper::Response<hyper::body::Incoming>) -> String {
    let body = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(body.to_vec()).unwrap()
}

fn request(method: Method, addr: SocketAddr, path: &str) -> Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, addr.to_string())
}

#[tokio::test]
async fn an_app_is_served_until_it_is_removed() {
    let node = node("127.0.7.1").await;
    let local = app(Router::new().fallback(echo)).await;
    let addr = node.add("gallery", local).await;
    assert_eq!(
        node.apps().await,
        [AppStatus {
            name: app_name("gallery"),
            url: Some(format!("http://{addr}/")),
            local_port: local.try_into().unwrap(),
            state: Some(AppState::Running),
        }]
    );

    // The path, query, body and headers arrive, but for what a client could
    // pretend about how it got here.
    let request = request(Method::POST, addr, "/a%20b/?q=1&r")
        .header("x-custom", "kept")
        .header("x-forwarded-for", "10.0.0.1")
        .header(header::CONNECTION, "x-hop")
        .header("x-hop", "dropped")
        .body(Body::from("hello"))
        .unwrap();
    let echoed = text(send(addr, request).await).await;
    assert!(echoed.starts_with("POST /a%20b/?q=1&r\n"), "{echoed}");
    assert!(echoed.ends_with("\nhello"), "{echoed}");
    for header in [
        format!(r#""host": "{addr}""#),
        r#""x-forwarded-proto": "http""#.to_owned(),
        r#""x-custom": "kept""#.to_owned(),
    ] {
        assert!(echoed.contains(&header), "{header}: {echoed}");
    }
    assert!(!echoed.contains("10.0.0.1"), "{echoed}");
    assert!(!echoed.contains("dropped"), "{echoed}");

    // Its declaration is all there is to it: added again, it stays.
    let again = node
        .client
        .add_app(app_name("gallery"), local.try_into().unwrap())
        .await
        .unwrap();
    assert_eq!(again.url, Some(format!("http://{addr}/")));
    let moved = node
        .client
        .add_app(app_name("gallery"), NonZeroU16::MIN)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        moved.contains(&format!("localhost port {local}")),
        "{moved}"
    );

    let kept = TcpStream::connect(addr).await.unwrap();
    node.client.remove_app(&app_name("gallery")).await.unwrap();
    eventually(async || TcpStream::connect(addr).await.is_err()).await;
    tokio::time::timeout(WAIT, kept.readable())
        .await
        .expect("closed")
        .unwrap();
    assert!(node.apps().await.is_empty());
    assert!(node.client.remove_app(&app_name("gallery")).await.is_err());
}

#[tokio::test]
async fn an_app_that_isnt_running_says_so() {
    let node = node("127.0.7.2").await;
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local = free.local_addr().unwrap().port();
    drop(free);
    let addr = node.add("gallery", local).await;
    assert_eq!(node.apps().await[0].state, Some(AppState::NotRunning));
    let get = request(Method::GET, addr, "/").body(Body::empty()).unwrap();
    let response = send(addr, get).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let said = text(response).await;
    assert!(said.contains("gallery isn't running"), "{said}");
}

#[tokio::test]
async fn an_app_whose_port_is_taken_is_served_once_it_is_free() {
    let node = node("127.0.7.3").await;
    let port = crate::app::NodeMenu::default()
        .free_port(&app_name("gallery"))
        .unwrap();
    let taken = TcpListener::bind((node.ip, port.into())).await.unwrap();
    let local = NonZeroU16::MIN;
    let added = node.client.add_app(app_name("gallery"), local).await;
    let added = added.unwrap();
    assert!(
        matches!(&added.state, Some(AppState::Error { message }) if message.contains("can't listen")),
        "{added:?}"
    );
    assert_eq!(added.url, None, "it leads to what has the port");

    drop(taken);
    signal(&node.daemon.changes);
    eventually(async || node.apps().await[0].state == Some(AppState::NotRunning)).await;
}

#[tokio::test]
async fn other_sites_can_neither_write_to_nor_read_an_app() {
    let node = node("127.0.7.4").await;
    let local = app(Router::new().fallback(echo)).await;
    let addr = node.add("gallery", local).await;
    let own = format!("http://{addr}");
    let status = async |method: Method, headers: &[(&str, &str)]| {
        let mut request = request(method, addr, "/");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = send(addr, request.body(Body::empty()).unwrap()).await;
        response.status()
    };
    let (post, get) = (Method::POST, Method::GET);
    // From a program, the App's own pages, and links from elsewhere.
    for (method, headers) in [
        (&post, &[][..]),
        (&post, &[("origin", own.as_str())]),
        (
            &post,
            &[("origin", "null"), ("sec-fetch-site", "same-origin")],
        ),
        (&get, &[("sec-fetch-site", "cross-site")]),
    ] {
        assert_eq!(
            status(method.clone(), headers).await,
            StatusCode::OK,
            "{headers:?}"
        );
    }
    let other_app = format!("http://{}:1", node.ip);
    for (method, headers) in [
        (&post, &[("origin", "https://evil.example")][..]),
        (&post, &[("origin", other_app.as_str())]),
        (&post, &[("origin", "null")]),
        (&get, &[("origin", "https://evil.example")]),
        (&Method::DELETE, &[("sec-fetch-site", "same-site")]),
        (
            &get,
            &[
                ("origin", "https://evil.example"),
                ("connection", "upgrade"),
                ("upgrade", "websocket"),
            ],
        ),
    ] {
        assert_eq!(
            status(method.clone(), headers).await,
            StatusCode::FORBIDDEN,
            "{headers:?}"
        );
    }

    // Another name that was made to lead here.
    let rebound = Request::builder()
        .uri("/")
        .header(header::HOST, format!("evil.example:{}", addr.port()))
        .body(Body::empty())
        .unwrap();
    assert!(!send(addr, rebound).await.status().is_success());
}

#[tokio::test]
async fn only_the_owners_devices_reach_an_app() {
    let node = node("127.0.7.5").await;
    let local = app(Router::new().fallback(echo)).await;
    let addr = node.add("gallery", local).await;
    let socket = TcpSocket::new_v4().unwrap();
    socket
        .bind(SocketAddr::new(STRANGER.parse().unwrap(), 0))
        .unwrap();
    let mut stream = socket.connect(addr).await.unwrap();
    // Before it has asked for anything.
    let mut answer = [0; 22];
    stream.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"HTTP/1.1 403 Forbidden");
}

#[tokio::test]
async fn responses_stream_until_the_app_is_removed() {
    let node = node("127.0.7.6").await;
    let (chunks, received) = mpsc::unbounded_channel::<&'static str>();
    let received = Arc::new(Mutex::new(Some(received)));
    let local = app(Router::new().route(
        "/",
        get(async move || {
            let received = received.lock().unwrap().take().unwrap();
            let chunks = stream::unfold(received, async |mut received| {
                let chunk = received.recv().await?;
                Some((Ok::<_, Infallible>(chunk), received))
            });
            Body::from_stream(chunks)
        }),
    ))
    .await;
    let addr = node.add("gallery", local).await;
    let get = request(Method::GET, addr, "/").body(Body::empty()).unwrap();
    let mut body = send(addr, get).await.into_body();
    for chunk in ["one", "two"] {
        chunks.send(chunk).unwrap();
        let frame = tokio::time::timeout(WAIT, body.frame()).await.unwrap();
        assert_eq!(frame.unwrap().unwrap().into_data().unwrap(), chunk);
    }
    node.client.remove_app(&app_name("gallery")).await.unwrap();
    let end = tokio::time::timeout(WAIT, body.frame()).await.unwrap();
    assert!(end.unwrap().is_err(), "cut off, not complete");
}

#[tokio::test]
async fn websockets_work_until_the_app_is_removed() {
    let node = node("127.0.7.7").await;
    let local = app(Router::new().route(
        "/ws",
        any(async |upgrade: WebSocketUpgrade| {
            upgrade.protocols(["chat"]).on_upgrade(async |mut socket| {
                while let Some(Ok(Message::Text(said))) = socket.recv().await {
                    let answer = Message::Text(format!("{said}!").into());
                    socket.send(answer).await.unwrap();
                }
            })
        }),
    ))
    .await;
    let addr = node.add("gallery", local).await;
    let mut request = format!("ws://{addr}/ws").into_client_request().unwrap();
    let headers = request.headers_mut();
    headers.insert(header::ORIGIN, format!("http://{addr}").parse().unwrap());
    headers.insert("sec-websocket-protocol", "chat".parse().unwrap());
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut socket, response) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap();
    assert_eq!(response.headers()["sec-websocket-protocol"], "chat");
    for said in ["hello", "again"] {
        socket.send(said.into()).await.unwrap();
        let answer = socket.try_next().await.unwrap().unwrap();
        assert_eq!(answer.into_text().unwrap().as_str(), format!("{said}!"));
    }
    node.client.remove_app(&app_name("gallery")).await.unwrap();
    let end = tokio::time::timeout(WAIT, socket.next()).await.unwrap();
    assert!(!matches!(end, Some(Ok(_))), "{end:?}");
}

#[tokio::test]
async fn apps_are_served_over_https_where_the_ui_is() {
    use tokio_native_tls::{TlsConnector, native_tls};
    let certificate = || {
        let (key, leaf) = crate::daemon::tests::self_signed("desk.tail.ts.net");
        [key, leaf].concat()
    };
    let node = node_with("127.0.7.8", |daemon, dir| {
        let pem = dir.join("server.pem");
        std::fs::write(&pem, certificate()).unwrap();
        let port = crate::syncthing::test_instance::free_port();
        daemon.https = Some((port, pem));
    })
    .await;
    let local = app(Router::new().fallback(async |request: Request| {
        let hsts = (header::STRICT_TRANSPORT_SECURITY, "max-age=31536000");
        ([hsts], echo(request).await)
    }))
    .await;
    let addr = node.add("gallery", local).await;
    let host = format!("desk.tail.ts.net:{}", addr.port());
    let url = node.apps().await.remove(0).url;
    assert_eq!(url, Some(format!("https://{host}/")));

    let connector = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let tcp = TcpStream::connect(addr).await.unwrap();
    let stream = TlsConnector::from(connector)
        .connect("desk.tail.ts.net", tcp)
        .await
        .unwrap();
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake::<_, Empty<Bytes>>(TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(connection);
    let request = Request::post("/")
        .header(header::HOST, &host)
        .header(header::ORIGIN, format!("https://{host}"))
        .body(Empty::new())
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    // It would apply to the UI's HTTP port too.
    let hsts = header::STRICT_TRANSPORT_SECURITY;
    assert!(!response.headers().contains_key(hsts));
    let echoed = text(response).await;
    assert!(
        echoed.contains(r#""x-forwarded-proto": "https""#),
        "{echoed}"
    );
}

#[tokio::test]
async fn an_app_without_a_certificate_says_so() {
    let node = node_with("127.0.7.11", |daemon, dir| {
        let port = crate::syncthing::test_instance::free_port();
        daemon.https = Some((port, dir.join("missing.pem")));
    })
    .await;
    let local = app(Router::new().fallback(echo)).await;
    let local = NonZeroU16::new(local).unwrap();
    let added = node.client.add_app(app_name("gallery"), local).await;
    let added = added.unwrap();
    assert!(
        matches!(&added.state, Some(AppState::Error { message }) if message.contains("certificate")),
        "{added:?}"
    );
    assert_eq!(added.url, None);
}

/// Like many, Python's own server speaks HTTP/1.0.
#[tokio::test]
async fn an_app_speaking_http_1_0_is_relayed_over_1_1() {
    let node = node("127.0.7.12").await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local = listener.local_addr().unwrap().port();
    let addr = node.add("gallery", local).await;
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 1024];
        assert!(stream.read(&mut request).await.unwrap() > 0);
        stream
            .write_all(b"HTTP/1.0 200 OK\r\n\r\nhello")
            .await
            .unwrap();
    });
    let get = request(Method::GET, addr, "/").body(Body::empty()).unwrap();
    let response = send(addr, get).await;
    assert_eq!(response.version(), Version::HTTP_11);
    assert_eq!(text(response).await, "hello");
}

#[tokio::test]
async fn an_upload_ends_when_the_app_is_removed() {
    let node = node("127.0.7.13").await;
    let local = app(Router::new().fallback(echo)).await;
    let addr = node.add("gallery", local).await;
    let endless = stream::once(async { Ok::<_, Infallible>("part") }).chain(stream::pending());
    let post = request(Method::POST, addr, "/")
        .body(Body::from_stream(endless))
        .unwrap();
    let sent = tokio::spawn(async move {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake::<_, Body>(TokioIo::new(stream))
                .await
                .unwrap();
        tokio::spawn(connection);
        sender
            .send_request(post)
            .await
            .is_ok_and(|r| r.status().is_success())
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    node.client.remove_app(&app_name("gallery")).await.unwrap();
    let answered = tokio::time::timeout(WAIT, sent).await.unwrap().unwrap();
    assert!(!answered);
}

#[tokio::test]
async fn every_nodes_menu_shows_the_whole_fleet() {
    let desk = node("127.0.7.9").await;
    let config = desk.dir.path().join(crate::config_file::DEFAULT_NAME);
    std::fs::write(&config, "[links]\nWiki = \"https://wiki.example/\"\n").unwrap();
    desk.daemon.reload().unwrap();
    desk.daemon.reload().unwrap();
    let local = app(Router::new().fallback(echo)).await;
    let addr = desk.add("gallery", local).await;

    // Another Node, on the same port as Nodes find each other by it.
    let fake = Fake::new(device("nas", OWNER, "127.0.7.10"));
    let desk_device = device("desk", OWNER, "127.0.7.9");
    fake.add_device(desk_device.clone());
    fake.add_device(device("phone", OWNER, PHONE));
    desk.fake.add_device(device("nas", OWNER, "127.0.7.10"));
    let dir = tempfile::tempdir().unwrap();
    let nas = Daemon::open(fake.clone(), dir.path(), desk.port)
        .await
        .unwrap();
    let _servers = nas.listen().await.unwrap();
    nas.pull_round().await.unwrap();
    let client = Client::connect(&fake, desk.port, None).await.unwrap();
    let nas_app = client
        .add_app(app_name("backups"), NonZeroU16::MIN)
        .await
        .unwrap();
    assert_eq!(nas_app.state, Some(AppState::NotRunning));

    let status = client.status().await.unwrap();
    let names: Vec<&str> = status.menus.iter().map(|menu| menu.node_name()).collect();
    assert_eq!(names, ["nas", "desk"], "its own come first");
    let menu = &status.menus[1];
    assert!(menu.live);
    assert_eq!(menu.apps, desk.apps().await);
    assert_eq!(menu.apps[0].url, Some(format!("http://{addr}/")));
    assert_eq!(menu.apps[0].state, Some(AppState::Running));
    assert!(menu.links.contains_key("Wiki"));

    // Away, it stays until it is forgotten.
    let mut away = desk_device;
    away.online = Some(false);
    fake.remove_device(&away.id);
    fake.add_device(away.clone());
    let status = client.status().await.unwrap();
    assert!(!status.menus[1].live);
    fake.remove_device(&away.id);
    client.forget(away.id).await.unwrap();
    let status = client.status().await.unwrap();
    assert_eq!(status.menus.len(), 1);
}
