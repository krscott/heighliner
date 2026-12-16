use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};

use axum::body::Bytes;
use axum::http::Uri;
use futures_util::StreamExt;
use http_body_util::BodyExt;
use hyper::header::{COOKIE, SET_COOKIE};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use super::*;
use crate::couchdb::Client;
use crate::daemon::Daemon;
use crate::tailscale::UserId;
use crate::tailscale::fake::{Fake, device};

const OWNER: UserId = UserId::new(1);
const ID: &str = "dd7d9254-577f-44a8-a71c-2b25ec016a71";
const SOURCE_PASSWORD: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TARGET_PASSWORD: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

/// What a fake CouchDB was asked: method, path and query, credential,
/// whether a cookie came along, and the body.
type Seen = (Method, String, Option<HeaderValue>, bool, Bytes);

/// A CouchDB that answers JSON with a cookie, except for `_changes`, whose
/// feed sends one line and stays open.
async fn couchdb() -> (SocketAddrV4, mpsc::UnboundedReceiver<Seen>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let (send, seen) = mpsc::unbounded_channel();
    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let cookie = headers.contains_key(COOKIE);
            let authorization = headers.get(AUTHORIZATION).cloned();
            let changes = uri.path().ends_with("/_changes");
            let longpoll = uri.query().is_some_and(|q| q.contains("feed=longpoll"));
            send.send((method, uri.to_string(), authorization, cookie, body))
                .unwrap();
            async move {
                if longpoll {
                    // Answers only once a change comes, which none does.
                    std::future::pending::<()>().await;
                }
                let mut response = if changes {
                    let line = futures_util::stream::once(async {
                        Ok::<_, std::io::Error>(Bytes::from("{\"seq\":1}\n"))
                    });
                    Response::new(Body::from_stream(
                        line.chain(futures_util::stream::pending()),
                    ))
                } else {
                    Response::new(Body::from("{\"ok\":true}"))
                };
                let headers = response.headers_mut();
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                headers.insert(SET_COOKIE, HeaderValue::from_static("AuthSession=secret"));
                response
            }
        },
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr, seen)
}

fn tailnet(me: &str, others: &[&str]) -> Fake {
    let fake = Fake::new(device(me, OWNER, me));
    for other in others {
        fake.add_device(device(other, OWNER, other));
    }
    fake
}

fn declare(dir: &std::path::Path, name: &str, paused: bool) {
    let text = format!("[databases.{name}]\nid = '{ID}'\npaused = {paused}\n");
    fs::write(dir.join(crate::config_file::DEFAULT_NAME), text).unwrap();
}

fn claim(daemon: &Daemon<Fake>, name: &str) {
    let name = DatabaseName::new(name).unwrap();
    daemon
        .claimed
        .lock()
        .unwrap()
        .insert(name, ID.parse().unwrap());
}

fn settle(daemon: &Daemon<Fake>) {
    daemon.reload().unwrap();
    daemon.reload().unwrap();
}

struct Fleet {
    source: Daemon<Fake>,
    source_dir: tempfile::TempDir,
    source_tailnet: Fake,
    source_couchdb: mpsc::UnboundedReceiver<Seen>,
    source_replicator: Replicator,
    target: Daemon<Fake>,
    target_dir: tempfile::TempDir,
    target_tailnet: Fake,
    /// The target's forwarder.
    forwarder: SocketAddr,
    target_replicator: Replicator,
    _servers: Vec<tokio::task::JoinSet<std::convert::Infallible>>,
}

/// A source Node at 127.0.0.2 and a target at 127.0.0.1, the address
/// loopback connections come from, both declaring the Database, and an
/// owned device at 127.0.0.3 that doesn't.
async fn fleet() -> Fleet {
    let port = crate::syncthing::test_instance::free_port();
    let (source_dir, target_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    declare(source_dir.path(), "notes", false);
    declare(target_dir.path(), "local-notes", false);
    let (source_addr, source_couchdb) = couchdb().await;
    let source_tailnet = tailnet("127.0.0.2", &["127.0.0.1", "127.0.0.3"]);
    let source = Daemon::open(source_tailnet.clone(), source_dir.path(), port)
        .await
        .unwrap()
        .with_databases(Client::at(source_addr, SOURCE_PASSWORD));
    let (target_addr, _) = couchdb().await;
    let target_tailnet = tailnet("127.0.0.1", &["127.0.0.2"]);
    let target = Daemon::open(target_tailnet.clone(), target_dir.path(), port)
        .await
        .unwrap()
        .with_databases(Client::at(target_addr, TARGET_PASSWORD));
    let servers = vec![
        source.listen().await.unwrap(),
        target.listen().await.unwrap(),
    ];
    source.pull_round().await.unwrap();
    target.pull_round().await.unwrap();
    // As placement would, once it has checked each local Database.
    claim(&source, "notes");
    claim(&target, "local-notes");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let forwarder = listener.local_addr().unwrap();
    let router = local_router(target.replication().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Fleet {
        source_replicator: source.replication().unwrap().replicator.clone(),
        target_replicator: target.replication().unwrap().replicator.clone(),
        source,
        source_dir,
        source_tailnet,
        source_couchdb,
        target,
        target_dir,
        target_tailnet,
        forwarder,
        _servers: servers,
    }
}

/// Sends a request to `addr` and returns the response, its body unread.
async fn send(
    addr: SocketAddr,
    method: Method,
    path: &str,
    headers: &[(hyper::header::HeaderName, HeaderValue)],
    body: &'static str,
) -> hyper::Response<hyper::body::Incoming> {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    let mut request = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, addr.to_string());
    for (name, value) in headers {
        request = request.header(name, value);
    }
    let request = request.body(http_body_util::Full::new(Bytes::from(body)));
    sender.send_request(request.unwrap()).await.unwrap()
}

impl Fleet {
    /// Asks the target's forwarder, as CouchDB's replicator would.
    async fn pull(&self, method: Method, path: &str) -> StatusCode {
        let authorization = (AUTHORIZATION, self.target_replicator.authorization());
        let path = format!("/n-127.0.0.2/{ID}{path}");
        send(self.forwarder, method, &path, &[authorization], "")
            .await
            .status()
    }

    /// The path and query of the source CouchDB's next request, once it comes.
    async fn next_path(&mut self) -> String {
        let next = tokio::time::timeout(Duration::from_secs(5), self.source_couchdb.recv());
        next.await.expect("a request reaches the source").unwrap().1
    }

    /// The source CouchDB's next request, if one came.
    fn seen(&mut self) -> Option<Seen> {
        self.source_couchdb.try_recv().ok()
    }
}

#[tokio::test]
async fn pulls_reach_the_source_as_its_replication_account_and_stream_back() {
    let mut fleet = fleet().await;
    let credential = (AUTHORIZATION, fleet.target_replicator.authorization());
    let cookie = (COOKIE, HeaderValue::from_static("AuthSession=target"));
    let response = send(
        fleet.forwarder,
        Method::PUT,
        &format!("/n-127.0.0.2/{ID}/_local/a%2Fb?x=1"),
        &[
            credential.clone(),
            cookie,
            (CONTENT_TYPE, HeaderValue::from_static("application/json")),
            (
                "x-couch-full-commit".parse().unwrap(),
                HeaderValue::from_static("false"),
            ),
        ],
        "{\"history\":[]}",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    assert!(!response.headers().contains_key(SET_COOKIE));
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, "{\"ok\":true}");
    let (method, path, authorization, cookie, body) = fleet.seen().unwrap();
    assert_eq!(
        (method, path.as_str()),
        (Method::PUT, "/notes/_local/a%2Fb?x=1")
    );
    assert_eq!(authorization, Some(fleet.source_replicator.authorization()));
    assert!(!cookie);
    assert_eq!(body, "{\"history\":[]}");

    for (method, path, upstream) in [
        (Method::GET, "/", "/notes"),
        (
            Method::GET,
            "/_design/d?revs=true",
            "/notes/_design/d?revs=true",
        ),
        (Method::GET, "/doc%20one", "/notes/doc%20one"),
        (
            Method::POST,
            "/_bulk_get?latest=true",
            "/notes/_bulk_get?latest=true",
        ),
        (
            Method::POST,
            "/_ensure_full_commit",
            "/notes/_ensure_full_commit",
        ),
    ] {
        assert_eq!(fleet.pull(method.clone(), path).await, StatusCode::OK);
        let (seen, seen_path, ..) = fleet.seen().unwrap();
        assert_eq!((seen, seen_path.as_str()), (method, upstream));
    }

    // A continuous feed's lines arrive while it stays open.
    let path = format!("/n-127.0.0.2/{ID}/_changes?feed=continuous");
    let response = send(fleet.forwarder, Method::GET, &path, &[credential], "").await;
    let mut body = response.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("the first line streams before the feed ends");
    assert_eq!(
        frame.unwrap().unwrap().into_data().unwrap(),
        "{\"seq\":1}\n"
    );
}

#[tokio::test]
async fn open_requests_end_once_access_does() {
    type Event = (&'static str, fn(&Fleet));
    let events: [Event; 5] = [
        ("the source pauses", |fleet| {
            declare(fleet.source_dir.path(), "notes", true);
            settle(&fleet.source);
        }),
        ("the source renames its copy", |fleet| {
            declare(fleet.source_dir.path(), "renamed", false);
            settle(&fleet.source);
        }),
        ("the source sees the target change owner", |fleet| {
            let other = device("127.0.0.1", UserId::new(2), "127.0.0.1");
            fleet.source_tailnet.add_device(other);
        }),
        ("the target pauses", |fleet| {
            declare(fleet.target_dir.path(), "local-notes", true);
            settle(&fleet.target);
        }),
        ("the target sees itself change owner", |fleet| {
            let other = device("127.0.0.1", UserId::new(2), "127.0.0.1");
            fleet.target_tailnet.set_me(other);
        }),
    ];
    for (event, happen) in events {
        let mut fleet = fleet().await;
        let credential = (AUTHORIZATION, fleet.target_replicator.authorization());
        let feed = format!("/n-127.0.0.2/{ID}/_changes?feed=continuous");
        let response = send(
            fleet.forwarder,
            Method::GET,
            &feed,
            std::slice::from_ref(&credential),
            "",
        )
        .await;
        let mut body = response.into_body();
        body.frame().await.unwrap().unwrap();
        // A long poll whose response hasn't started.
        let (forwarder, poll) = (
            fleet.forwarder,
            format!("/n-127.0.0.2/{ID}/_changes?feed=longpoll"),
        );
        let waiting = tokio::spawn(async move {
            send(forwarder, Method::GET, &poll, &[credential], "")
                .await
                .status()
        });
        assert!(fleet.next_path().await.ends_with("feed=continuous"));
        assert!(fleet.next_path().await.ends_with("feed=longpoll"));
        // Both stay open across rechecks while access holds.
        let holds = tokio::time::timeout(RECHECK_EVERY * 4, body.frame()).await;
        assert!(holds.is_err() && !waiting.is_finished(), "before {event}");
        happen(&fleet);
        let end = tokio::time::timeout(Duration::from_secs(5), body.frame())
            .await
            .unwrap_or_else(|_| panic!("the feed goes on after {event}"));
        assert!(end.is_none_or(|frame| frame.is_err()), "{event}");
        let status = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap_or_else(|_| panic!("the long poll goes on after {event}"))
            .unwrap();
        // Possibly a failed lookup, so CouchDB's replicator may retry.
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{event}");
    }
}

#[tokio::test]
async fn nothing_is_relayed_after_this_device_changes_owner() {
    let mut fleet = fleet().await;
    let other = device("127.0.0.1", UserId::new(2), "127.0.0.1");
    fleet.target_tailnet.set_me(other);
    assert_eq!(
        fleet.pull(Method::GET, "/").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(fleet.seen().is_none());
}

#[tokio::test]
async fn only_the_replication_account_may_use_the_forwarder() {
    let mut fleet = fleet().await;
    let path = format!("/n-127.0.0.2/{ID}/");
    let others = [
        vec![],
        vec![(AUTHORIZATION, fleet.source_replicator.authorization())],
        vec![(
            AUTHORIZATION,
            HeaderValue::from_static("Basic aGVpZ2hsaW5lcjo="),
        )],
    ];
    for headers in others {
        let response = send(fleet.forwarder, Method::GET, &path, &headers, "").await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    // The replicator's session request isn't refused, so it falls back to
    // the credential.
    for path in ["/_session", "/", "/n-127.0.0.2"] {
        let response = send(fleet.forwarder, Method::POST, path, &[], "").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
    assert!(fleet.seen().is_none());
}

#[tokio::test]
async fn requests_a_pull_does_not_make_are_refused() {
    let mut fleet = fleet().await;
    for (method, path) in [
        (Method::GET, "/_all_docs"),
        (Method::GET, "/%5Fall_docs"),
        (Method::GET, "/_security"),
        (Method::PUT, "/_security"),
        (Method::GET, "/_design/d/_view/v"),
        (Method::GET, "/_design%2Fd"),
        (Method::GET, "/doc/attachment"),
        (Method::GET, "/.."),
        (Method::GET, "/%2E%2E"),
        (Method::GET, "/_local"),
        (Method::DELETE, "/doc"),
        (Method::PUT, "/doc"),
        (Method::POST, "/"),
        (Method::DELETE, "/"),
        (Method::POST, "/_changes"),
        (Method::GET, "//doc"),
        (Method::GET, "/%zz"),
    ] {
        let status = fleet.pull(method.clone(), path).await;
        assert!(
            [StatusCode::FORBIDDEN, StatusCode::NOT_FOUND].contains(&status),
            "{method} {path}: {status}"
        );
    }
    // Other Databases and Nodes.
    let authorization = (AUTHORIZATION, fleet.target_replicator.authorization());
    for path in [
        "/n-127.0.0.2/6a0c1f5e-0b5f-4c3e-9f0a-2d1f7a3b9c11/".to_owned(),
        format!("/n-127.0.0.3/{ID}/"),
        format!("/n-127.0.0.1/{ID}/"),
        "/n-127.0.0.2/notes/".to_owned(),
        "/_users/_all_docs".to_owned(),
    ] {
        let response = send(
            fleet.forwarder,
            Method::GET,
            &path,
            std::slice::from_ref(&authorization),
            "",
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
    }
    assert!(fleet.seen().is_none());
}

#[tokio::test]
async fn either_node_pausing_or_leaving_the_database_stops_pulls() {
    let mut fleet = fleet().await;
    assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::OK);
    assert!(fleet.seen().is_some());

    // The target refuses at once, since it reads its own declaration.
    declare(fleet.target_dir.path(), "local-notes", true);
    settle(&fleet.target);
    assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::FORBIDDEN);
    declare(fleet.target_dir.path(), "local-notes", false);
    settle(&fleet.target);
    assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::OK);
    assert!(fleet.seen().is_some());

    // The source refuses as soon as it pauses, even before the target hears.
    declare(fleet.source_dir.path(), "notes", true);
    settle(&fleet.source);
    assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::FORBIDDEN);
    fs::write(
        fleet
            .source_dir
            .path()
            .join(crate::config_file::DEFAULT_NAME),
        "",
    )
    .unwrap();
    settle(&fleet.source);
    assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::FORBIDDEN);
    assert!(fleet.seen().is_none());
}

#[tokio::test]
async fn names_not_verified_to_hold_the_database_are_refused() {
    let mut fleet = fleet().await;
    for daemon in [&fleet.target, &fleet.source] {
        let claimed = daemon.claimed.lock().unwrap().clone();
        daemon.claimed.lock().unwrap().clear();
        assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::FORBIDDEN);
        // Placement found this name holding another Database.
        let other = "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1".parse().unwrap();
        let (name, _) = claimed.first_key_value().unwrap();
        daemon.claimed.lock().unwrap().insert(name.clone(), other);
        assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::FORBIDDEN);
        *daemon.claimed.lock().unwrap() = claimed;
    }
    assert!(fleet.seen().is_none());
    assert_eq!(fleet.pull(Method::GET, "/").await, StatusCode::OK);
}

#[tokio::test]
async fn devices_that_dont_declare_the_database_are_refused() {
    let mut fleet = fleet().await;
    // An owned device that WhoIs accepts, but which takes no part.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.3:0".parse().unwrap()).unwrap();
    let source = SocketAddr::new("127.0.0.2".parse().unwrap(), fleet.source.port);
    let stream = socket.connect(source).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    let request = hyper::Request::get(format!("{PATH}/{ID}/"))
        .header(HOST, source.to_string())
        .header(AUTHORIZATION, fleet.source_replicator.authorization())
        .body(http_body_util::Empty::<Bytes>::new())
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(fleet.seen().is_none());
}

#[tokio::test]
async fn nodes_without_databases_serve_no_replication() {
    let port = crate::syncthing::test_instance::free_port();
    let dir = tempfile::tempdir().unwrap();
    declare(dir.path(), "notes", false);
    let fake = tailnet("127.0.0.2", &["127.0.0.1"]);
    let daemon = Daemon::open(fake, dir.path(), port).await.unwrap();
    assert!(daemon.replication().is_none());
    let _servers = daemon.listen().await.unwrap();
    let addr = SocketAddr::new("127.0.0.2".parse().unwrap(), port);
    let response = send(addr, Method::GET, &format!("{PATH}/{ID}/"), &[], "").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[test]
fn paths_are_classified_as_couchdb_decodes_them() {
    assert_eq!(segments("/a/b/").unwrap(), ["a", "b"]);
    assert_eq!(segments("/a%2Fb/%5F").unwrap(), ["a/b", "_"]);
    assert!(segments("/a//b").is_none());
    assert!(segments("/a/%e2%82").is_none());
    assert!(segments("a").is_none());
    let id: DatabaseId = ID.parse().unwrap();
    let parse = |method, path: String| database(&method, &segments(&path).unwrap());
    assert_eq!(
        parse(Method::GET, format!("/{ID}/_local/a%2F..")),
        Some((id, "/_local/a%2F..".into()))
    );
    assert_eq!(
        parse(Method::GET, format!("/{ID}/caf%C3%A9")),
        Some((id, "/caf%C3%A9".into()))
    );
    assert_eq!(parse(Method::GET, "/notes/".into()), None);
}
