use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;
use crate::config::Problem;
use crate::database::DatabaseDeclaration;
use crate::record::RecordKey;

pub(crate) const PASSWORD: &str =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OTHER_PASSWORD: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
pub(crate) const U: &str = "dd7d9254-577f-44a8-a71c-2b25ec016a71";
pub(crate) const V: &str = "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1";
const W: &str = "5f0e7c8a-61d6-4b8e-9f53-0a4c1d2e3b4f";

/// A CouchDB that keeps Databases, their security objects and document
/// counts, and replication documents with revisions.
#[derive(Default)]
pub(crate) struct Couch {
    databases: BTreeMap<String, (Value, u64)>,
    jobs: BTreeMap<String, (u64, Value)>,
    /// Accounts, with revisions, whose password is kept as `hash:<password>`.
    pub(crate) users: BTreeMap<String, (u64, Value)>,
    /// Every write, as method and path.
    writes: Vec<String>,
    down: bool,
    /// A Database whose requests fail.
    pub(crate) broken: Option<String>,
    /// What `_scheduler/docs` says of each job it knows.
    scheduler: BTreeMap<String, Value>,
}

pub(crate) type Shared = Arc<Mutex<Couch>>;

fn answer(couch: &mut Couch, method: &Method, path: &str, body: Value) -> (StatusCode, Value) {
    let broken = couch.broken.as_ref().map(|db| format!("/{db}"));
    if couch.down || broken.is_some_and(|db| path == db || path.starts_with(&format!("{db}/"))) {
        return (StatusCode::INTERNAL_SERVER_ERROR, Value::Null);
    }
    if *method != Method::GET {
        couch.writes.push(format!("{method} {path}"));
    }
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let segments: Vec<String> = path[1..]
        .split('/')
        .map(|s| crate::http::percent_decode(s).unwrap())
        .collect();
    let ok = (StatusCode::OK, json!({"ok": true}));
    let not_found = (StatusCode::NOT_FOUND, Value::Null);
    let conflict = (StatusCode::CONFLICT, Value::Null);
    let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
    match (method.clone(), segments.as_slice()) {
        (Method::GET, ["_scheduler", "docs", "_replicator", id]) => {
            match couch.scheduler.get(*id) {
                Some(status) => (StatusCode::OK, status.clone()),
                None => not_found,
            }
        }
        (Method::GET, ["_users", "_all_docs"]) => {
            let rows: Vec<_> = couch.users.keys().map(|id| json!({"id": id})).collect();
            (StatusCode::OK, json!({ "rows": rows }))
        }
        (Method::GET, ["_users", id]) => match couch.users.get(*id) {
            Some((rev, doc)) => {
                let mut doc = doc.clone();
                doc["_id"] = json!(id);
                doc["_rev"] = json!(format!("{rev}-u"));
                (StatusCode::OK, doc)
            }
            None => not_found,
        },
        (Method::PUT, ["_users", id]) => {
            let current = couch.users.get(*id).map(|(rev, _)| *rev);
            let mut doc = body;
            let doc_object = doc.as_object_mut().unwrap();
            doc_object.remove("_id");
            let given = doc_object.remove("_rev");
            if given != current.map(|rev| json!(format!("{rev}-u"))) {
                return conflict;
            }
            if let Some(password) = doc_object.remove("password") {
                let hash = format!("hash:{}", password.as_str().unwrap());
                doc_object.insert("derived_key".into(), json!(hash));
            }
            couch
                .users
                .insert(id.to_string(), (current.unwrap_or(0) + 1, doc));
            ok
        }
        (Method::DELETE, ["_users", id]) => match couch.users.get(*id) {
            Some((rev, _)) if query == format!("rev={rev}-u") => {
                couch.users.remove(*id);
                ok
            }
            Some(_) => conflict,
            None => not_found,
        },
        (Method::GET, ["_replicator", "_all_docs"]) => {
            let rows: Vec<_> = couch.jobs.keys().map(|id| json!({"id": id})).collect();
            (StatusCode::OK, json!({ "rows": rows }))
        }
        (Method::GET, ["_replicator", id]) => match couch.jobs.get(*id) {
            Some((rev, doc)) => {
                let mut doc = doc.clone();
                doc["_id"] = json!(id);
                doc["_rev"] = json!(format!("{rev}-x"));
                // As CouchDB adds.
                doc["owner"] = json!("heighliner");
                (StatusCode::OK, doc)
            }
            None => not_found,
        },
        (Method::PUT, ["_replicator", id]) => {
            let mut doc = body;
            let given = doc.as_object_mut().unwrap().remove("_rev");
            let current = couch
                .jobs
                .get(*id)
                .map(|(rev, _)| json!(format!("{rev}-x")));
            if given != current {
                return conflict;
            }
            let rev = couch.jobs.get(*id).map_or(1, |(rev, _)| rev + 1);
            couch.jobs.insert(id.to_string(), (rev, doc));
            ok
        }
        (Method::DELETE, ["_replicator", id]) => match couch.jobs.get(*id) {
            Some((rev, _)) if query == format!("rev={rev}-x") => {
                couch.jobs.remove(*id);
                ok
            }
            Some(_) => conflict,
            None => not_found,
        },
        (Method::PUT, [db]) if couch.databases.contains_key(*db) => {
            (StatusCode::PRECONDITION_FAILED, Value::Null)
        }
        (Method::PUT, [db]) => {
            let security = json!({"members":{"roles":["_admin"]},"admins":{"roles":["_admin"]}});
            couch.databases.insert(db.to_string(), (security, 0));
            (StatusCode::CREATED, json!({"ok": true}))
        }
        (Method::GET, [db]) => match couch.databases.get(*db) {
            Some((_, docs)) => (
                StatusCode::OK,
                json!({"doc_count": docs, "doc_del_count": 0}),
            ),
            None => not_found,
        },
        (Method::GET, [db, "_security"]) => match couch.databases.get(*db) {
            Some((security, _)) => (StatusCode::OK, security.clone()),
            None => not_found,
        },
        (Method::PUT, [db, "_security"]) => match couch.databases.get_mut(*db) {
            Some((security, _)) => {
                *security = body;
                ok
            }
            None => not_found,
        },
        _ => panic!("unexpected request {method} {path}"),
    }
}

/// Who `headers` authenticate as, against the accounts' passwords.
fn session(couch: &Couch, headers: &HeaderMap) -> (StatusCode, Value) {
    let basic = headers[AUTHORIZATION]
        .to_str()
        .unwrap()
        .strip_prefix("Basic ");
    let decoded = openssl::base64::decode_block(basic.unwrap()).unwrap();
    let (name, password) = std::str::from_utf8(&decoded)
        .unwrap()
        .split_once(':')
        .unwrap();
    let id = format!("org.couchdb.user:{name}");
    match couch.users.get(&id) {
        Some((_, user)) if user["derived_key"] == json!(format!("hash:{password}")) => (
            StatusCode::OK,
            json!({"ok": true, "userCtx": {"name": name, "roles": user["roles"]}}),
        ),
        _ => (StatusCode::UNAUTHORIZED, Value::Null),
    }
}

async fn couch() -> (SocketAddrV4, Shared) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let couch = Shared::default();
    let state = couch.clone();
    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let mut couch = state.lock().unwrap();
            let (status, reply) = if uri.path() == "/_session" {
                session(&couch, &headers)
            } else {
                answer(&mut couch, &method, &uri.to_string(), body)
            };
            async move { (status, axum::Json(reply)) }
        },
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr, couch)
}

pub(crate) fn node(id: &str) -> NodeId {
    NodeId::new(id).unwrap()
}

pub(crate) fn name(name: &str) -> DatabaseName {
    DatabaseName::new(name).unwrap()
}

pub(crate) fn uuid(id: &str) -> DatabaseId {
    id.parse().unwrap()
}

/// A Node's declarations, as `(name, id, paused)`.
pub(crate) type Declared<'a> = &'a [(&'a str, &'a str, bool)];

pub(crate) fn config(declared: &[(&str, Declared)]) -> Config {
    let mut config = Config::default();
    for (on, declarations) in declared {
        let declarations = declarations
            .iter()
            .map(|(local, id, paused)| {
                let id = uuid(id);
                (
                    name(local),
                    DatabaseDeclaration {
                        id,
                        paused: *paused,
                    },
                )
            })
            .collect();
        config.databases.insert(node(on), declarations);
    }
    config
}

pub(crate) fn unreadable(config: &mut Config, on: &str) {
    config.databases.remove(&node(on));
    config.problems.push(Problem::Unreadable {
        key: RecordKey {
            kind: "databases".into(),
            id: on.into(),
        },
        error: "from a newer version".into(),
    });
}

pub(crate) struct Placement {
    addr: SocketAddrV4,
    pub(crate) client: Client,
    pub(crate) couch: Shared,
    pub(crate) claimed: Mutex<Claimed>,
}

impl Placement {
    pub(crate) async fn new() -> Self {
        let (addr, couch) = couch().await;
        Self {
            addr,
            client: Client::at(addr, PASSWORD),
            couch,
            claimed: Mutex::default(),
        }
    }

    pub(crate) async fn reconcile(&self, config: &Config) -> Result<Placed, Error> {
        reconcile(&self.client, &node("a"), config, &self.claimed).await
    }

    /// Each job's ID with its target's URL and source's path.
    fn jobs(&self) -> BTreeMap<String, (String, String)> {
        let couch = self.couch.lock().unwrap();
        let url = |doc: &Value, end: &str| doc[end]["url"].as_str().unwrap_or_default().to_owned();
        let jobs = couch.jobs.iter();
        jobs.map(|(id, (_, doc))| (id.clone(), (url(doc, "target"), url(doc, "source"))))
            .collect()
    }

    /// A pull's URLs as [`Self::jobs`] gives them.
    fn pulls(&self, target: &str, source: &str, id: &str) -> (String, String) {
        let source = format!("http://127.0.0.1:15985/{source}/{id}");
        (format!("http://{}/{target}", self.addr), source)
    }

    pub(crate) fn take_writes(&self) -> Vec<String> {
        std::mem::take(&mut self.couch.lock().unwrap().writes)
    }

    fn claimed(&self) -> Claimed {
        self.claimed.lock().unwrap().clone()
    }

    pub(crate) fn security(&self, db: &str) -> Value {
        self.couch.lock().unwrap().databases[db].0.clone()
    }

    pub(crate) fn add_database(&self, db: &str, security: Value, docs: u64) {
        let mut couch = self.couch.lock().unwrap();
        couch.databases.insert(db.into(), (security, docs));
    }

    fn add_job(&self, id: &str, doc: Value) {
        self.couch.lock().unwrap().jobs.insert(id.into(), (1, doc));
    }
}

fn job(source: &str, id: &str) -> String {
    job_id(&node(source), uuid(id))
}

#[tokio::test]
async fn databases_are_placed_without_peers_and_pulled_from_each_active_participant() {
    let placement = Placement::new().await;
    // Alone, or with every other Node unreachable, each declaration still
    // gets a writable local Database, paused or not.
    let alone = config(&[("a", &[("notes", U, false), ("held", V, true)])]);
    placement.reconcile(&alone).await.unwrap();
    assert!(placement.jobs().is_empty());
    let claimed = Claimed::from([(name("notes"), uuid(U)), (name("held"), uuid(V))]);
    assert_eq!(placement.claimed(), claimed);
    assert_eq!(
        placement.security("notes"),
        json!({
            "members": {"roles": ["_admin"]},
            "admins": {"roles": ["_admin"], "names": ["heighliner-replicator"]},
            "heighliner": {"database": U},
        })
    );

    let fleet = config(&[
        ("a", &[("notes", U, false), ("held", V, true)]),
        ("b", &[("b-notes", U, false), ("held", V, false)]),
        ("c", &[("c-notes", U, true)]),
        ("d", &[("notes", W, false)]),
        ("e:1", &[("e-notes", U, false)]),
    ]);
    placement.take_writes();
    placement.reconcile(&fleet).await.unwrap();
    assert_eq!(
        placement.jobs(),
        BTreeMap::from([
            (job("b", U), placement.pulls("notes", "b", U)),
            (job("e:1", U), placement.pulls("notes", "e%3A1", U)),
        ])
    );
    let saved = placement.couch.lock().unwrap().jobs[&job("b", U)].1.clone();
    assert_eq!(saved["continuous"], json!(true));
    assert_eq!(placement.claimed(), claimed);
    assert_eq!(placement.take_writes().len(), 2);
    // Converged: later rounds only read.
    for _ in 0..2 {
        placement.reconcile(&fleet).await.unwrap();
        assert_eq!(placement.take_writes(), Vec::<String>::new());
    }
    // CouchDB never retries a failed job, such as a duplicate of another
    // document's replication, so it's saved again.
    let failed = job("b", U);
    if let Some((_, doc)) = placement.couch.lock().unwrap().jobs.get_mut(&failed) {
        doc["_replication_state"] = json!("failed");
    }
    placement.reconcile(&fleet).await.unwrap();
    let path = crate::http::percent_encode(&failed);
    assert_eq!(
        placement.take_writes(),
        [format!("PUT /_replicator/{path}")]
    );
}

#[tokio::test]
async fn pausing_renaming_and_removing_move_or_stop_pulls_but_keep_documents() {
    let placement = Placement::new().await;
    let fleet = |mine: &[(&str, &str, bool)], theirs: &[(&str, &str, bool)]| {
        config(&[("a", mine), ("b", theirs)])
    };
    let active = [("notes", U, false)];
    placement.reconcile(&fleet(&active, &active)).await.unwrap();
    let pull = job("b", U);
    assert_eq!(placement.jobs()[&pull], placement.pulls("notes", "b", U));

    // The pull moves to the new name, stopped before that is created. The
    // old Database stays as it was.
    let renamed = [("renamed", U, false)];
    placement.take_writes();
    placement
        .reconcile(&fleet(&renamed, &active))
        .await
        .unwrap();
    let path = crate::http::percent_encode(&pull);
    assert_eq!(
        placement.take_writes(),
        [
            format!("DELETE /_replicator/{path}?rev=1-x"),
            "PUT /renamed".into(),
            "PUT /renamed/_security".into(),
            format!("PUT /_replicator/{path}"),
        ]
    );
    assert_eq!(placement.jobs()[&pull], placement.pulls("renamed", "b", U));
    assert_eq!(
        placement.claimed(),
        Claimed::from([(name("renamed"), uuid(U))])
    );
    assert_eq!(placement.security("notes")["heighliner"]["database"], U);

    // Either side pausing stops the pull, and resuming starts it again.
    let paused = [("renamed", U, true)];
    for (mine, theirs) in [(&paused, &active), (&renamed, &paused)] {
        placement.reconcile(&fleet(mine, theirs)).await.unwrap();
        assert!(placement.jobs().is_empty());
        placement
            .reconcile(&fleet(&renamed, &active))
            .await
            .unwrap();
        assert_eq!(placement.jobs()[&pull], placement.pulls("renamed", "b", U));
    }
    // Paused here, the Database stays claimed for local writes.
    placement.reconcile(&fleet(&paused, &active)).await.unwrap();
    assert_eq!(
        placement.claimed(),
        Claimed::from([(name("renamed"), uuid(U))])
    );

    // So does removing either declaration, or the other Node's record.
    placement
        .reconcile(&fleet(&renamed, &active))
        .await
        .unwrap();
    placement.reconcile(&fleet(&renamed, &[])).await.unwrap();
    assert!(placement.jobs().is_empty());
    placement
        .reconcile(&fleet(&renamed, &active))
        .await
        .unwrap();
    placement
        .reconcile(&config(&[("a", &renamed)]))
        .await
        .unwrap();
    assert!(placement.jobs().is_empty());
    placement
        .reconcile(&fleet(&renamed, &active))
        .await
        .unwrap();
    // Serving stops with the declaration.
    placement.reconcile(&fleet(&[], &active)).await.unwrap();
    assert!(placement.jobs().is_empty());
    assert!(placement.claimed().is_empty());
    let couch = placement.couch.lock().unwrap();
    assert!(couch.databases.contains_key("notes") && couch.databases.contains_key("renamed"));
    let deleted = couch.writes.iter().filter(|w| w.starts_with("DELETE"));
    assert!(
        deleted
            .clone()
            .all(|w| w.starts_with("DELETE /_replicator/"))
    );
    assert_eq!(deleted.count(), 6);
}

#[tokio::test]
async fn names_holding_other_documents_fail_closed() {
    let placement = Placement::new().await;
    let marked = json!({"admins":{"names":["alice"]},"heighliner":{"database":V}});
    placement.add_database("notes", marked.clone(), 3);
    let unmarked = json!({"members":{"names":["app"]}});
    placement.add_database("app", unmarked.clone(), 1);
    placement.add_database("fresh", json!({}), 0);
    // A job left from before `notes` held V.
    let target = format!("http://{}/notes", placement.addr);
    placement.add_job(&job("b", U), json!({ "target": { "url": target } }));
    let declared = [("notes", U, false), ("app", W, false), ("fresh", V, false)];
    let theirs = [("x", U, false), ("y", W, false), ("z", V, false)];
    placement
        .reconcile(&config(&[("a", &declared), ("b", &theirs)]))
        .await
        .unwrap();
    // Only the Database placed for V can be served or pulled into, even
    // though another name already holds V.
    assert_eq!(
        placement.claimed(),
        Claimed::from([(name("fresh"), uuid(V))])
    );
    assert_eq!(
        placement.jobs(),
        BTreeMap::from([(job("b", V), placement.pulls("fresh", "b", V))])
    );
    assert_eq!(placement.security("notes"), marked);
    assert_eq!(placement.security("app"), unmarked);
    assert_eq!(placement.security("fresh")["heighliner"]["database"], V);
}

#[tokio::test]
async fn a_reused_name_is_created_only_after_stale_pulls_into_it_stop() {
    let placement = Placement::new().await;
    let theirs = [("x", U, false), ("y", V, false)];
    placement
        .reconcile(&config(&[("a", &[("notes", U, false)]), ("b", &theirs)]))
        .await
        .unwrap();
    // The user deletes notes, then gives its name to V and moves U.
    placement.couch.lock().unwrap().databases.remove("notes");
    placement.take_writes();
    let moved = config(&[
        ("a", &[("archive", U, false), ("notes", V, false)]),
        ("b", &theirs),
    ]);
    placement.reconcile(&moved).await.unwrap();
    let stopped = format!(
        "DELETE /_replicator/{}?rev=1-x",
        crate::http::percent_encode(&job("b", U))
    );
    let writes = placement.take_writes();
    assert_eq!(writes[0], stopped, "{writes:?}");
    assert_eq!(
        placement.jobs(),
        BTreeMap::from([
            (job("b", U), placement.pulls("archive", "b", U)),
            (job("b", V), placement.pulls("notes", "b", V)),
        ])
    );
    assert_eq!(placement.security("notes")["heighliner"]["database"], V);
}

#[tokio::test]
async fn a_deleted_target_is_pulled_into_only_once_marked_again() {
    let placement = Placement::new().await;
    let both = config(&[("a", &[("notes", U, false)]), ("b", &[("x", U, false)])]);
    placement.reconcile(&both).await.unwrap();
    let job = crate::http::percent_encode(&job("b", U));
    let replaced = [
        format!("DELETE /_replicator/{job}?rev=1-x"),
        "PUT /notes/_security".into(),
        format!("PUT /_replicator/{job}"),
    ];
    // Deleted, or recreated empty by an app, notes gets its pull back only
    // after it is marked, so nothing heighliner didn't place lands there
    // unmarked.
    placement.couch.lock().unwrap().databases.remove("notes");
    placement.take_writes();
    placement.reconcile(&both).await.unwrap();
    let mut writes = placement.take_writes();
    assert_eq!(writes.remove(1), "PUT /notes");
    assert_eq!(writes, replaced);
    placement.add_database("notes", json!({}), 0);
    placement.reconcile(&both).await.unwrap();
    assert_eq!(placement.take_writes(), replaced);
    assert_eq!(
        placement.claimed(),
        Claimed::from([(name("notes"), uuid(U))])
    );
}

#[tokio::test]
async fn one_failing_database_leaves_the_others_placed() {
    let placement = Placement::new().await;
    let declared = [("notes", U, false), ("other", V, false)];
    let both = config(&[("a", &declared), ("b", &declared)]);
    placement.reconcile(&both).await.unwrap();
    placement.couch.lock().unwrap().broken = Some("notes".into());
    // Pausing other stops its pull; notes' pull stays as it was, and so
    // does serving it.
    let paused = [("notes", U, false), ("other", V, true)];
    placement
        .reconcile(&config(&[("a", &declared), ("b", &paused)]))
        .await
        .unwrap();
    assert_eq!(
        placement.jobs(),
        BTreeMap::from([(job("b", U), placement.pulls("notes", "b", U))])
    );
    let both = Claimed::from([(name("notes"), uuid(U)), (name("other"), uuid(V))]);
    assert_eq!(placement.claimed(), both);
    // Unless notes now holds another Database.
    let reassigned = [("notes", W, false), ("other", V, false)];
    placement
        .reconcile(&config(&[("a", &reassigned), ("b", &declared)]))
        .await
        .unwrap();
    assert_eq!(
        placement.claimed(),
        Claimed::from([(name("other"), uuid(V))])
    );
}

#[tokio::test]
async fn a_pull_that_keeps_crashing_is_started_afresh() {
    let placement = Placement::new().await;
    let active = [("notes", U, false)];
    let both = config(&[("a", &active), ("b", &active)]);
    placement.reconcile(&both).await.unwrap();
    let pull = job("b", U);
    let crashing = |count| json!({"state": "crashing", "error_count": count});
    placement
        .couch
        .lock()
        .unwrap()
        .scheduler
        .insert(pull.clone(), crashing(4));
    placement.take_writes();
    placement.reconcile(&both).await.unwrap();
    assert_eq!(placement.take_writes(), Vec::<String>::new());
    // CouchDB would wait 8 minutes before the next try, then longer.
    placement
        .couch
        .lock()
        .unwrap()
        .scheduler
        .insert(pull.clone(), crashing(5));
    placement.reconcile(&both).await.unwrap();
    let path = crate::http::percent_encode(&pull);
    assert_eq!(
        placement.take_writes(),
        [
            format!("DELETE /_replicator/{path}?rev=1-x"),
            format!("PUT /_replicator/{path}"),
        ]
    );
    assert_eq!(placement.jobs()[&pull], placement.pulls("notes", "b", U));
    // Not one from a Node whose declarations can't be read, as its job is
    // the only record that it's wanted, nor one whose target can't be
    // checked.
    let mut unknown = config(&[("a", &active)]);
    unreadable(&mut unknown, "b");
    placement.take_writes();
    placement.reconcile(&unknown).await.unwrap();
    assert_eq!(placement.take_writes(), Vec::<String>::new());
    placement.couch.lock().unwrap().broken = Some("notes".into());
    placement.reconcile(&both).await.unwrap();
    assert_eq!(placement.take_writes(), Vec::<String>::new());
    placement.couch.lock().unwrap().broken = None;
    // A scheduler that can't be read restarts nothing.
    placement
        .couch
        .lock()
        .unwrap()
        .scheduler
        .insert(pull.clone(), json!("garbage"));
    placement.take_writes();
    placement.reconcile(&both).await.unwrap();
    assert_eq!(placement.take_writes(), Vec::<String>::new());
}

#[tokio::test]
async fn jobs_heighliner_does_not_own_are_left_alone() {
    let placement = Placement::new().await;
    let unrelated = [
        "pull-notes".to_owned(),
        "heighliner-pull:garbage".to_owned(),
        format!("heighliner-pull:{}:b", U.to_uppercase()),
        format!("heighliner-pull:{U}"),
        format!("heighliner-pull:{U}:"),
        format!("heighliner-pull:{U}:b c"),
        format!("x{}", job("b", U)),
    ];
    for id in &unrelated {
        placement.add_job(id, json!({"target":{"url":"http://127.0.0.1:15984/notes"}}));
    }
    let active = [("notes", U, false)];
    for declared in [config(&[]), config(&[("a", &active), ("b", &active)])] {
        placement.reconcile(&declared).await.unwrap();
    }
    let jobs = placement.jobs();
    assert!(unrelated.iter().all(|id| jobs.contains_key(id)));
    assert_eq!(jobs.len(), unrelated.len() + 1);
    let written = placement.take_writes();
    assert!(
        written
            .iter()
            .all(|w| !w.contains("pull-notes") && !w.starts_with("DELETE"))
    );
}

#[tokio::test]
async fn failures_remove_nothing_and_later_rounds_converge() {
    let placement = Placement::new().await;
    let active = [("notes", U, false)];
    let both = config(&[("a", &active), ("b", &active)]);
    placement.reconcile(&both).await.unwrap();
    let before = placement.jobs();
    placement.couch.lock().unwrap().down = true;
    let paused = config(&[("a", &active), ("b", &[("notes", U, true)])]);
    for declared in [&both, &paused] {
        assert!(placement.reconcile(declared).await.is_err());
    }
    placement.couch.lock().unwrap().down = false;
    assert_eq!(placement.jobs(), before);
    assert_eq!(
        placement.claimed(),
        Claimed::from([(name("notes"), uuid(U))])
    );
    placement.reconcile(&paused).await.unwrap();
    assert!(placement.jobs().is_empty());
}

#[tokio::test]
async fn unreadable_declarations_leave_pulls_as_they_were() {
    let placement = Placement::new().await;
    let active = [("notes", U, false)];
    placement
        .reconcile(&config(&[("a", &active), ("b", &active)]))
        .await
        .unwrap();
    let before = placement.jobs();
    placement.take_writes();
    // Another Node's record from a newer version neither starts nor stops a pull.
    let mut declared = config(&[("a", &active)]);
    unreadable(&mut declared, "b");
    unreadable(&mut declared, "c");
    placement.reconcile(&declared).await.unwrap();
    assert_eq!(placement.jobs(), before);
    // Nor does this Node's own: nothing changes.
    let mut declared = config(&[("b", &[])]);
    unreadable(&mut declared, "a");
    placement.reconcile(&declared).await.unwrap();
    assert_eq!(placement.jobs(), before);
    assert_eq!(placement.take_writes(), Vec::<String>::new());
    assert_eq!(
        placement.claimed(),
        Claimed::from([(name("notes"), uuid(U))])
    );
}

#[tokio::test]
async fn jobs_are_saved_again_when_the_credential_changes() {
    let placement = Placement::new().await;
    let active = [("notes", U, false)];
    let both = config(&[("a", &active), ("b", &active)]);
    placement.reconcile(&both).await.unwrap();
    let couch = placement.couch.clone();
    let rotated = Client::at(placement.addr, OTHER_PASSWORD);
    let password = |couch: &Shared| {
        let couch = couch.lock().unwrap();
        couch.jobs[&job("b", U)].1["source"]["auth"]["basic"]["password"].clone()
    };
    let old = password(&couch);
    placement.take_writes();
    for _ in 0..2 {
        reconcile(&rotated, &node("a"), &both, &placement.claimed)
            .await
            .unwrap();
    }
    assert_ne!(password(&couch), old);
    assert_eq!(
        placement.take_writes(),
        [format!(
            "PUT /_replicator/{}",
            crate::http::percent_encode(&job("b", U))
        )]
    );
}

#[test]
fn job_ids_name_exactly_one_pull() {
    let id = job("n:1/x", U);
    assert_eq!(id, format!("heighliner-pull:{U}:n:1/x"));
    assert_eq!(parse_job_id(&id), Some((node("n:1/x"), uuid(U))));
}
