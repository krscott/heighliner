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
    Client::from_directory(dir.path().to_owned(), &[]).unwrap()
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
            // Checking an account's password authenticates as it.
            if uri.path() != "/_session" {
                assert_eq!(headers[AUTHORIZATION], authorization());
            }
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
            Client::from_directory(dir.path().to_owned(), &[]),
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
        (201, json!({"ok":true})),
        (412, json!({"error":"file_exists"})),
        (409, Value::Null),
    ])
    .await;
    // Any name CouchDB takes, as a path segment.
    let db = "notes$1";
    assert!(client.create_database(db).await.unwrap());
    assert!(!client.create_database(db).await.unwrap());
    assert!(matches!(
        client.create_database(db).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    for _ in 0..3 {
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::PUT, "/notes%241".into(), Value::Null)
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
    assert_eq!(
        client.ensure_pull(id, &pull("notes")).await.unwrap(),
        Saved::Written
    );
    let status = client.scheduler_status(id).await.unwrap().unwrap();
    assert_eq!(status.state, None);
    assert_eq!(status.error_count, 0);
    let status = client.scheduler_status(id).await.unwrap().unwrap();
    assert_eq!(status.state, Some(State::Crashing));
    assert_eq!(status.error_count, 1);
    let path = "/_replicator/pull%2Fa%3F";
    let scheduler = format!("/_scheduler/docs{path}");
    for expected in ["/_replicator/_all_docs", path, &scheduler, path] {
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
async fn pulls_are_saved_with_the_observed_revision() {
    let old = json!({"_id":"pull","_rev":"1-abc","source":"http://elsewhere/db","target":"old"});
    let (client, mut requests) = server(vec![
        (200, old.clone()),
        (201, json!({"ok":true})),
        (200, old.clone()),
        (409, Value::Null),
        (200, json!({"_id":"pull","source":"http://elsewhere/db"})),
        (200, old),
        (409, Value::Null),
    ])
    .await;
    let pull = pull("new");
    assert_eq!(
        client.ensure_pull("pull", &pull).await.unwrap(),
        Saved::Written
    );
    assert!(matches!(
        client.ensure_pull("pull", &pull).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    assert!(matches!(
        client.ensure_pull("pull", &pull).await,
        Err(Error::InvalidResponse)
    ));
    let job = client.job("pull").await.unwrap().unwrap();
    assert!(matches!(
        client.remove(&job).await,
        Err(Error::Status(StatusCode::CONFLICT))
    ));
    let path = "/_replicator/pull";
    let get = (Method::GET, path.to_owned(), Value::Null);
    let mut doc = pull_document(&client, "new");
    doc["_rev"] = json!("1-abc");
    let put = (Method::PUT, path.to_owned(), doc);
    for expected in [
        get.clone(),
        put.clone(),
        get.clone(),
        put,
        get.clone(),
        get,
        (Method::DELETE, format!("{path}?rev=1-abc"), Value::Null),
    ] {
        assert_eq!(requests.recv().await.unwrap(), expected);
    }
}

#[tokio::test]
async fn the_replication_account_is_set_up_without_dropping_security_rules() {
    let security = json!({
        "members": {"roles": ["_admin"]},
        "admins": {"names": ["alice"], "roles": ["ops"]},
        "extension": 1,
    });
    let mut claimed = security.clone();
    claimed["admins"]["names"] = json!(["alice", REPLICATOR]);
    claimed["heighliner"] = json!({"database": ID});
    let other = "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1";
    let saved_replicator = json!({
        "_id": "org.couchdb.user:heighliner-replicator",
        "_rev": "1-a",
        "name": REPLICATOR,
        "derived_key": "kept until the password is hashed again",
        "roles": ["granted-by-hand"],
        "type": "user",
    });
    let empty = json!({"doc_count":0,"doc_del_count":0});
    let created = (201, json!({"ok":true}));
    let (client, mut requests) = server(vec![
        (404, Value::Null),
        created.clone(),
        (200, saved_replicator.clone()),
        // Locked after failed logins: setting the password unlocks it.
        (403, Value::Null),
        created.clone(),
        // A new Database is marked and granted in one write, whatever
        // reached it meanwhile.
        (404, Value::Null),
        created,
        (200, security.clone()),
        (200, json!({"ok":true})),
        // So is an empty one this call didn't create.
        (200, security.clone()),
        (200, empty),
        (200, json!({"ok":true})),
        // Then nothing changes.
        (200, claimed.clone()),
        // A marked one only needs the grant.
        (200, json!({"heighliner":{"database":ID}})),
        (200, json!({"ok":true})),
        (200, json!({"heighliner":{"database":other}})),
        (200, json!({"heighliner":"unknown"})),
        // Deleted documents count as content too.
        (200, security.clone()),
        (200, json!({"doc_count":0,"doc_del_count":1})),
        (200, json!([])),
        (404, Value::Null),
        (401, Value::Null),
    ])
    .await;
    client.ensure_replicator().await.unwrap();
    client.ensure_replicator().await.unwrap();
    let db = DatabaseName::new("notes").unwrap();
    let id: DatabaseId = ID.parse().unwrap();
    for _ in 0..4 {
        assert_eq!(client.claim(&db, id).await.unwrap(), Ok(()));
    }
    assert_eq!(
        client.claim(&db, id).await.unwrap(),
        Err(Collision::Holds(other.parse().unwrap()))
    );
    for _ in 0..2 {
        assert_eq!(
            client.claim(&db, id).await.unwrap(),
            Err(Collision::Unmarked)
        );
    }
    assert!(matches!(
        client.claim(&db, id).await,
        Err(Error::InvalidResponse)
    ));
    assert!(matches!(
        client.claim(&db, id).await,
        Err(Error::Status(StatusCode::UNAUTHORIZED))
    ));
    let user = "/_users/org.couchdb.user:heighliner-replicator";
    let created = json!({
        "name": REPLICATOR,
        "password": client.replicator.password,
        "roles": [],
        "type": "user",
    });
    let mut reset = saved_replicator;
    reset["password"] = json!(client.replicator.password);
    reset["roles"] = json!([]);
    let session = (Method::GET, "/_session".to_owned(), Value::Null);
    for (doc, check) in [(created, None), (reset, Some(session))] {
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::GET, user.into(), Value::Null)
        );
        if let Some(check) = check {
            assert_eq!(requests.recv().await.unwrap(), check);
        }
        assert_eq!(
            requests.recv().await.unwrap(),
            (Method::PUT, user.into(), doc)
        );
    }
    let create = (Method::PUT, "/notes".to_owned(), Value::Null);
    let info = (Method::GET, "/notes".to_owned(), Value::Null);
    let path = "/notes/_security";
    let get = (Method::GET, path.to_owned(), Value::Null);
    let granted = json!({"heighliner":{"database":ID},"admins":{"names":[REPLICATOR]}});
    for expected in [
        get.clone(),
        create.clone(),
        get.clone(),
        (Method::PUT, path.into(), claimed.clone()),
        get.clone(),
        info.clone(),
        (Method::PUT, path.into(), claimed),
        get.clone(),
        get.clone(),
        (Method::PUT, path.into(), granted),
        get.clone(),
        get.clone(),
        get.clone(),
        info,
        get.clone(),
        get,
        create,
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

#[test]
fn loads_each_valid_client_credential_and_redacts_it() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("couchdb-password"), PASSWORD).unwrap();
    let app = "1111111111111111111111111111111111111111111111111111111111111111";
    std::fs::write(dir.path().join("couchdb-client-app"), app).unwrap();
    std::fs::write(dir.path().join("couchdb-client-short"), &app[1..]).unwrap();
    let clients: Vec<DatabaseClient> = ["app=notes", "short=notes", "missing=notes"]
        .iter()
        .map(|client| client.parse().unwrap())
        .collect();
    let client = Client::from_directory(dir.path().to_owned(), &clients).unwrap();
    let [account] = client.accounts() else {
        panic!("{:?}", client.accounts());
    };
    assert_eq!(account.client, clients[0]);
    assert_eq!(account.user(), "heighliner-client-app");
    assert_eq!(account.password, app);
    assert!(!format!("{client:?}").contains(app));
}

#[tokio::test]
async fn a_member_role_is_admitted_only_where_its_database_is_held() {
    let id: DatabaseId = ID.parse().unwrap();
    let marked = json!({"heighliner": {"database": ID}, "members": {"names": ["bob"]}, "x": 1});
    let mut admitted = marked.clone();
    admitted["members"]["roles"] = json!([format!("heighliner-database:notes:{ID}")]);
    let (client, mut requests) = server(vec![
        (200, marked),
        (200, json!({"ok": true})),
        (200, admitted.clone()),
        (200, json!({"heighliner": {"database": "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1"}, "members": {"roles": ["_admin"]}})),
        (200, json!({"members": {"roles": ["_admin"]}})),
        (200, json!({"heighliner": {"database": ID}, "members": {"names": [], "roles": []}})),
        (404, Value::Null),
    ])
    .await;
    let db = DatabaseName::new("notes").unwrap();
    for _ in 0..6 {
        client.admit(&db, id).await.unwrap();
    }
    let get = (Method::GET, "/notes/_security".to_owned(), Value::Null);
    assert_eq!(requests.recv().await.unwrap(), get);
    let put = (Method::PUT, "/notes/_security".to_owned(), admitted);
    assert_eq!(requests.recv().await.unwrap(), put);
    for _ in 0..5 {
        assert_eq!(requests.recv().await.unwrap(), get);
    }
}

#[test]
fn only_progress_reads_as_progress() {
    let info = |info: Value| {
        let status = json!({"state": "running", "error_count": 0, "info": info});
        serde_json::from_value::<SchedulerStatus>(status)
            .unwrap()
            .info
    };
    for other in [
        Value::Null,
        json!({}),
        json!({"error": "unauthorized"}),
        json!({"changes_pending": 0}),
        json!("text"),
    ] {
        assert!(info(other.clone()).is_none(), "{other}");
    }
    let progress = info(json!({"changes_pending": null, "doc_write_failures": 2, "docs_read": 3}));
    let progress = progress.unwrap();
    assert_eq!(
        (progress.changes_pending, progress.doc_write_failures),
        (None, 2)
    );
    let status = json!({"state": "pending", "error_count": 0});
    let status: SchedulerStatus = serde_json::from_value(status).unwrap();
    assert!(status.info.is_none());
}

#[tokio::test]
async fn conflicts_are_listed_by_page_with_design_documents_and_no_bodies() {
    let page = |from: usize, count: usize| -> Vec<Value> {
        (from..from + count)
            .map(|i| json!({"_id": format!("doc-{i:04}"), "_conflicts": ["2-a"]}))
            .collect()
    };
    let (client, mut requests) = server(vec![
        (200, json!({"docs": page(0, 1000), "bookmark": "one"})),
        (200, json!({"docs": page(1000, 2), "bookmark": "two"})),
        (
            200,
            json!({"rows": [
                {"id": "_design/app", "doc": {"_id": "_design/app", "views": {}, "_conflicts": ["2-b", "2-c"]}},
                {"id": "_design/plain", "doc": {"_id": "_design/plain", "views": {}}},
            ]}),
        ),
        (200, json!({"docs": page(0, 1000), "bookmark": "stuck"})),
        (200, json!({"docs": page(0, 1000), "bookmark": "stuck"})),
    ])
    .await;
    let db = DatabaseName::new("notes").unwrap();
    let found = client.conflicts(&db).await.unwrap();
    assert_eq!(found.len(), 1003);
    assert_eq!(found["doc-1001"], 2);
    assert_eq!(found["_design/app"], 3);
    assert!(!found.contains_key("_design/plain"));
    // A bookmark that doesn't move would never end.
    assert!(matches!(
        client.conflicts(&db).await,
        Err(Error::InvalidResponse)
    ));
    let query = |bookmark: Option<&str>| {
        let mut query = json!({
            "selector": {"_conflicts": {"$exists": true}},
            "conflicts": true,
            "fields": ["_id", "_conflicts"],
            "limit": 1000,
        });
        if let Some(bookmark) = bookmark {
            query["bookmark"] = json!(bookmark);
        }
        (Method::POST, "/notes/_find".to_owned(), query)
    };
    assert_eq!(requests.recv().await.unwrap(), query(None));
    assert_eq!(requests.recv().await.unwrap(), query(Some("one")));
    assert_eq!(
        requests.recv().await.unwrap(),
        (
            Method::GET,
            "/notes/_design_docs?include_docs=true&conflicts=true".into(),
            Value::Null
        )
    );
    assert_eq!(requests.recv().await.unwrap(), query(None));
    assert_eq!(requests.recv().await.unwrap(), query(Some("stuck")));
}
