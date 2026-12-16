use super::*;

use axum::Router;
use hyper::{HeaderMap, Uri};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

const PASSWORD: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const ID: &str = "dd7d9254-577f-44a8-a71c-2b25ec016a71";

fn client() -> Client {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("couchdb-password"), PASSWORD).unwrap();
    Client::from_directory(dir.path().to_owned()).unwrap()
}

fn authorization() -> String {
    let basic = openssl::base64::encode_block(format!("heighliner:{PASSWORD}").as_bytes());
    format!("Basic {basic}")
}

async fn server(
    responses: Vec<(u16, Value)>,
) -> (Client, tokio::sync::mpsc::Receiver<(Method, String, Value)>) {
    let mut client = client();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    client
        .address
        .set_port(listener.local_addr().unwrap().port());
    let host = client.address.to_string();
    let (send, recv) = tokio::sync::mpsc::channel(responses.len());
    let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let send = send.clone();
            assert_eq!(headers[AUTHORIZATION], authorization());
            assert_eq!(headers["host"], host);
            assert_eq!(headers[CONTENT_TYPE], "application/json");
            let (status, reply) = responses.lock().unwrap().pop_front().unwrap();
            async move {
                let body = if body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&body).unwrap()
                };
                send.send((method, uri.to_string(), body)).await.unwrap();
                (StatusCode::from_u16(status).unwrap(), axum::Json(reply))
            }
        },
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (client, recv)
}

fn pull(target: &str) -> Pull {
    Pull {
        source: NodeId::new("n/1").unwrap(),
        id: ID.parse().unwrap(),
        target: DatabaseName::new(target).unwrap(),
    }
}

fn endpoint(client: &Client, url: String) -> Value {
    json!({"url":url,"auth":{"basic":{"username":REPLICATOR,"password":client.replicator.password}}})
}

/// The document a pull from `n/1` into `target` is saved as.
fn pull_document(client: &Client, target: &str) -> Value {
    json!({
        "source": endpoint(client, format!("http://127.0.0.1:15985/n%2F1/{ID}")),
        "target": endpoint(client, format!("http://{}/{target}", client.address)),
        "continuous": true,
    })
}

#[test]
fn loads_only_the_module_credential_and_redacts_it() {
    let dir = tempfile::tempdir().unwrap();
    for value in [None, Some(""), Some("invalid")] {
        if let Some(value) = value {
            std::fs::write(dir.path().join("couchdb-password"), value).unwrap();
        }
        assert!(matches!(
            Client::from_directory(dir.path().to_owned()),
            Err(Error::Credential)
        ));
    }
    let again = client().replicator.password;
    let client = client();
    // Stable, so saved jobs keep working, and unrelated to the admin's.
    assert_eq!(client.replicator.password, again);
    assert_eq!(client.address.to_string(), "127.0.0.1:15984");
    assert!(client.authorization.is_sensitive());
    let replicator = client.replicator();
    assert!(replicator.authorization().is_sensitive());
    let password = &replicator.password;
    assert_eq!(password.len(), 64);
    assert!(!password.contains(PASSWORD) && !PASSWORD.contains(password.as_str()));
    let debug = format!("{client:?}");
    for secret in [PASSWORD, password, &authorization()] {
        assert!(!debug.contains(secret), "{debug}");
    }
    assert!(replicator.accepts(Some(&replicator.authorization())));
    for wrong in [authorization(), "Basic".into(), String::new()] {
        assert!(!replicator.accepts(Some(&HeaderValue::from_str(&wrong).unwrap())));
    }
    assert!(!replicator.accepts(None));
}

#[tokio::test]
async fn database_creation_tolerates_a_race_but_not_other_failures() {
    let (client, mut requests) = server(vec![
        (404, Value::Null),
        (201, json!({"ok":true})),
        (200, Value::Null),
        (412, json!({"error":"file_exists"})),
        (401, Value::Null),
        (409, Value::Null),
    ])
    .await;
    let db = DatabaseName::new("notes-1").unwrap();
    assert!(!client.database_exists(&db).await.unwrap());
    client.ensure_database(&db).await.unwrap();
    assert!(client.database_exists(&db).await.unwrap());
    client.ensure_database(&db).await.unwrap();
    assert!(matches!(
        client.database_exists(&db).await,
        Err(Error::Status(StatusCode::UNAUTHORIZED))
    ));
    assert!(matches!(
        client.ensure_database(&db).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    for method in [Method::HEAD, Method::PUT].into_iter().cycle().take(6) {
        assert_eq!(
            requests.recv().await.unwrap(),
            (method, "/notes-1".into(), Value::Null)
        );
    }
}

#[tokio::test]
async fn saving_a_pull_does_not_imply_the_scheduler_can_authenticate() {
    let (client, mut requests) = server(vec![
        (
            200,
            json!({"rows":[{"id":"_design/other"},{"id":"pull/a?"}]}),
        ),
        (404, Value::Null),
        (404, Value::Null),
        (201, json!({"ok":true})),
        (200, json!({"state":null,"error_count":0})),
        (
            200,
            json!({"state":"crashing","error_count":1,"info":{"error":"unauthorized"}}),
        ),
    ])
    .await;
    let id = "pull/a?";
    assert_eq!(client.document_ids().await.unwrap(), ["_design/other", id]);
    assert!(client.job(id).await.unwrap().is_none());
    assert!(client.scheduler_status(id).await.unwrap().is_none());
    client.create(id, &pull("notes")).await.unwrap();
    let status = client.scheduler_status(id).await.unwrap().unwrap();
    assert_eq!(status.state, None);
    assert_eq!(status.error_count, 0);
    let status = client.scheduler_status(id).await.unwrap().unwrap();
    assert_eq!(status.state, Some(State::Crashing));
    assert_eq!(status.error_count, 1);
    let path = "/_replicator/pull%2Fa%3F";
    let scheduler = format!("/_scheduler/docs{path}");
    for expected in ["/_replicator/_all_docs", path, &scheduler] {
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::GET, expected.into(), Value::Null)
        );
    }
    assert_eq!(
        requests.recv().await.unwrap(),
        (Method::PUT, path.into(), pull_document(&client, "notes"))
    );
    for _ in 0..2 {
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::GET, scheduler.clone(), Value::Null)
        );
    }
}

#[tokio::test]
async fn reads_back_only_pulls_it_would_write_now() {
    let client = client();
    let mut doc = pull_document(&client, "notes");
    doc["_id"] = json!("pull");
    doc["_rev"] = json!("1-abc");
    let read = |doc: &Value| client.read_pull(doc);
    assert_eq!(read(&doc), Some(pull("notes")));
    let mut stale = doc.clone();
    stale["source"]["auth"]["basic"]["password"] = json!("old");
    let mut foreign = doc.clone();
    foreign["source"] = json!("http://127.0.0.1:15984/other");
    let mut once = doc.clone();
    once["continuous"] = json!(false);
    let mut elsewhere = doc.clone();
    elsewhere["target"]["url"] = json!("http://127.0.0.1:15984/notes/../_users");
    for doc in [stale, foreign, once, elsewhere] {
        assert_eq!(read(&doc), None, "{doc}");
    }
}

#[tokio::test]
async fn writes_use_the_observed_revision_and_surface_conflicts() {
    let (client, mut requests) = server(vec![
        (
            200,
            json!({"_id":"pull","_rev":"1-abc","source":"http://elsewhere/db","target":"old"}),
        ),
        (409, Value::Null),
        (201, json!({"ok":true})),
        (409, Value::Null),
        (409, Value::Null),
    ])
    .await;
    let job = client.job("pull").await.unwrap().unwrap();
    assert_eq!(job.pull, None);
    let pull = pull("new");
    assert!(matches!(
        client.create("pull", &pull).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    client.update(&job, &pull).await.unwrap();
    assert!(matches!(
        client.update(&job, &pull).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    assert!(matches!(
        client.remove(&job).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    let path = "/_replicator/pull";
    let mut doc = pull_document(&client, "new");
    assert_eq!(
        requests.recv().await.unwrap(),
        (Method::GET, path.into(), Value::Null)
    );
    assert_eq!(
        requests.recv().await.unwrap(),
        (Method::PUT, path.into(), doc.clone())
    );
    doc["_rev"] = json!("1-abc");
    for _ in 0..2 {
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::PUT, path.into(), doc.clone())
        );
    }
    assert_eq!(
        requests.recv().await.unwrap(),
        (Method::DELETE, format!("{path}?rev=1-abc"), Value::Null)
    );
}

#[tokio::test]
async fn the_replication_account_is_set_up_without_dropping_security_rules() {
    let security = json!({
        "members": {"roles": ["_admin"]},
        "admins": {"names": ["alice"], "roles": ["ops"]},
        "extension": 1,
    });
    let (client, mut requests) = server(vec![
        (404, Value::Null),
        (201, json!({"ok":true})),
        (
            200,
            json!({"_id":"org.couchdb.user:heighliner-replicator","_rev":"1-a"}),
        ),
        (201, json!({"ok":true})),
        (200, security.clone()),
        (200, json!({"ok":true})),
        (200, json!({"admins":{"names":[REPLICATOR]}})),
        (200, json!({})),
        (200, json!({"ok":true})),
        (200, json!([])),
        (404, Value::Null),
    ])
    .await;
    client.ensure_replicator().await.unwrap();
    client.ensure_replicator().await.unwrap();
    let db = DatabaseName::new("notes").unwrap();
    for _ in 0..3 {
        client.grant_replicator(&db).await.unwrap();
    }
    assert!(matches!(
        client.grant_replicator(&db).await,
        Err(Error::InvalidResponse)
    ));
    assert!(matches!(
        client.grant_replicator(&db).await,
        Err(Error::Status(StatusCode::NOT_FOUND))
    ));
    let user = "/_users/org.couchdb.user:heighliner-replicator";
    let mut doc = json!({
        "name": REPLICATOR,
        "password": client.replicator.password,
        "roles": [],
        "type": "user",
    });
    for rev in [None, Some("1-a")] {
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::GET, user.into(), Value::Null)
        );
        if let Some(rev) = rev {
            doc["_rev"] = json!(rev);
        }
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::PUT, user.into(), doc.clone())
        );
    }
    let path = "/notes/_security";
    let get = (Method::GET, path.to_owned(), Value::Null);
    let mut granted = security;
    granted["admins"]["names"] = json!(["alice", REPLICATOR]);
    let added = json!({"admins":{"names":[REPLICATOR]}});
    for expected in [
        get.clone(),
        (Method::PUT, path.into(), granted),
        get.clone(),
        get.clone(),
        (Method::PUT, path.into(), added),
        get.clone(),
        get,
    ] {
        assert_eq!(requests.recv().await.unwrap(), expected);
    }
}

#[tokio::test]
async fn errors_never_echo_response_data() {
    let (client, _requests) = server(vec![
        (500, json!({"reason":PASSWORD})),
        (200, json!({"state":authorization(),"error_count":0})),
        (200, json!({"_id":"other","_rev":"1-a"})),
        (302, Value::Null),
    ])
    .await;
    for error in [
        client.scheduler_status("a").await.unwrap_err(),
        client.scheduler_status("b").await.unwrap_err(),
    ] {
        let message = format!("{error} {error:?}");
        assert!(!message.contains(PASSWORD));
        assert!(!message.contains(&authorization()));
    }
    assert!(matches!(client.job("a").await, Err(Error::InvalidResponse)));
    assert!(matches!(
        client.job("b").await,
        Err(Error::Status(StatusCode::FOUND))
    ));
}

#[test]
fn rejects_reserved_job_ids() {
    for id in ["", ".", "..", "_all_docs", "_design/other"] {
        assert!(matches!(job_path(id), Err(Error::InvalidJobId)));
    }
}
