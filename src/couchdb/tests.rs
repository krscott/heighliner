use super::*;

use axum::Router;
use hyper::HeaderMap;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

const PASSWORD: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const SOURCE: &str = "http://127.0.0.1:8000/proxy/db";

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
    let client = client();
    assert_eq!(client.address.to_string(), "127.0.0.1:15984");
    assert!(client.authorization.is_sensitive());
    assert!(!format!("{client:?}").contains(&authorization()));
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
    client
        .create(
            id,
            &SOURCE.parse().unwrap(),
            &DatabaseName::new("notes").unwrap(),
        )
        .await
        .unwrap();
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
    let doc = json!({"continuous":true,"source":SOURCE,"target":format!("http://{}/notes",client.address)});
    assert_eq!(
        requests.recv().await.unwrap(),
        (Method::PUT, path.into(), doc)
    );
    for _ in 0..2 {
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::GET, scheduler.clone(), Value::Null)
        );
    }
}

#[tokio::test]
async fn writes_use_the_observed_revision_and_surface_conflicts() {
    let (client, mut requests) = server(vec![
        (200, json!({"_id":"pull","_rev":"1-abc","source":SOURCE,"target":"old","continuous":true,"owner":"heighliner"})),
        (409, Value::Null), (201, json!({"ok":true})), (409, Value::Null), (409, Value::Null)
    ]).await;
    let job = client.job("pull").await.unwrap().unwrap();
    assert_eq!(job.source, SOURCE);
    assert_eq!(job.target, "old");
    assert!(job.continuous);
    let db = DatabaseName::new("new").unwrap();
    let source = SOURCE.parse().unwrap();
    assert!(matches!(
        client.create("pull", &source, &db).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    client.update(&job, &source, &db).await.unwrap();
    assert!(matches!(
        client.update(&job, &source, &db).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    assert!(matches!(
        client.remove(&job).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    let path = "/_replicator/pull";
    let mut doc =
        json!({"continuous":true,"source":SOURCE,"target":format!("http://{}/new",client.address)});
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
async fn errors_never_echo_response_data() {
    let (client, _requests) = server(vec![
        (500, json!({"reason":PASSWORD})),
        (200, json!({"state":authorization(),"error_count":0})),
        (
            200,
            json!({"_id":"other","_rev":"1-a","continuous":true,"source":SOURCE,"target":"local"}),
        ),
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

#[tokio::test]
async fn rejects_reserved_paths_and_credentials_before_connecting() {
    for id in ["", ".", "..", "_all_docs", "_design/other"] {
        assert!(matches!(job_path(id), Err(Error::InvalidJobId)));
    }
    for source in [
        "/db",
        "http://user:secret@localhost/db",
        "http://localhost/db?x=1",
        "ftp://localhost/db",
    ] {
        let result = client()
            .create(
                "pull",
                &source.parse().unwrap(),
                &DatabaseName::new("notes").unwrap(),
            )
            .await;
        assert!(matches!(result, Err(Error::InvalidSource)));
    }
}
