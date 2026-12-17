use std::time::Duration;

use hyper::Method;
use serde_json::{Value, json};

use super::*;
use crate::couchdb::Progress;
use crate::couchdb::test_instance::CouchDb;
use crate::daemon::placement::tests::{U, V, config, name, node, uuid};

/// Checks as the daemon does after a round that placed `placed`.
async fn checked(couch: &CouchDb, config: &Config, placed: &[&str]) -> Vec<DatabaseStatus> {
    let placed = placed
        .iter()
        .map(|local| (name(local), Placement::Placed))
        .collect();
    let health = Mutex::default();
    check(&couch.client, &node("a"), config, &placed, &health).await;
    health.lock().unwrap().status(&node("a"), config, |_| None)
}

async fn put(couch: &CouchDb, path: &str, body: Value) -> Value {
    couch
        .request(Method::PUT, path, Some(body))
        .await
        .unwrap_or_else(|error| panic!("PUT {path}: {error}"))
}

/// Saves job `id`, pulling local `source` into local `target`.
async fn job(couch: &CouchDb, id: &str, source: Value, target: &str) {
    let path = format!("/_replicator/{}", crate::http::percent_encode(id));
    let doc = json!({"source": source, "target": couch.endpoint(target), "continuous": true});
    put(couch, &path, doc).await;
}

async fn until<T>(what: &str, mut attempt: impl AsyncFnMut() -> Option<T>) -> T {
    for _ in 0..240 {
        if let Some(done) = attempt().await {
            return done;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("timed out waiting until {what}");
}

fn pull(status: &DatabaseStatus, source: &str) -> PullState {
    let found = status.pulls.iter().find(|pull| pull.source == node(source));
    found
        .unwrap_or_else(|| panic!("no pull from {source}"))
        .state
}

/// Two copies of one Database, as two Nodes hold them, take the same
/// document while they can't reach each other. Once they reconnect, both
/// keep both revisions, and status lists the conflict without either body
/// until an application resolves it.
#[tokio::test]
async fn offline_writes_conflict_on_reconnection_and_are_reported_not_resolved() {
    let couch = CouchDb::start().await;
    let client = &couch.client;
    // b's copy, under another name, in the same CouchDB.
    let declared = config(&[
        ("a", &[("notes", U, false)]),
        ("b", &[("beta-notes", U, false)]),
    ]);
    assert_eq!(client.claim(&name("notes"), uuid(U)).await.unwrap(), Ok(()));
    assert_eq!(
        client.claim(&name("beta-notes"), uuid(U)).await.unwrap(),
        Ok(())
    );

    put(&couch, "/notes/shared", json!({"secret": "written-on-a"})).await;
    put(
        &couch,
        "/beta-notes/shared",
        json!({"secret": "written-on-b"}),
    )
    .await;
    put(&couch, "/notes/only-a", json!({"secret": "a-only"})).await;
    let [offline] = &checked(&couch, &declared, &["notes"]).await[..] else {
        panic!()
    };
    assert!(offline.checked_at.is_some());
    assert_eq!(offline.placement, Placement::Placed);
    assert_eq!(pull(offline, "b"), PullState::Missing);
    let none = DocumentConflicts {
        count: 0,
        documents: vec![],
    };
    assert_eq!(offline.conflicts, Some(none.clone()));

    // Reconnected: each pulls from the other.
    job(
        &couch,
        &job_id(&node("b"), uuid(U)),
        couch.endpoint("beta-notes"),
        "notes",
    )
    .await;
    job(&couch, "into-b", couch.endpoint("notes"), "beta-notes").await;
    let health = Mutex::default();
    let recheck = async || {
        let placed = [(name("notes"), Placement::Placed)].into();
        check(client, &node("a"), &declared, &placed, &health).await;
        let status = health
            .lock()
            .unwrap()
            .status(&node("a"), &declared, |_| None);
        status.into_iter().next().unwrap()
    };
    let conflicted = until(
        "both copies hold the conflict and a's pull caught up",
        async || {
            let status = recheck().await;
            let both = async |db: &str| {
                let path = format!("/{db}/shared?conflicts=true");
                let doc = couch.request(Method::GET, &path, None).await;
                doc.ok()?
                    .get("_conflicts")
                    .map(|revs| revs.as_array().unwrap().len())
            };
            let caught_up = pull(&status, "b").caught_up();
            (caught_up && both("notes").await == Some(1) && both("beta-notes").await == Some(1))
                .then_some(status)
        },
    )
    .await;
    let conflicts = conflicted.conflicts.as_ref().unwrap();
    assert_eq!(conflicts.count, 1);
    let [document] = &conflicts.documents[..] else {
        panic!()
    };
    assert_eq!((document.id.as_str(), document.revisions), ("shared", 2));
    let first_seen = document.first_seen;

    // Both revisions survive, and the same one wins on each copy.
    let mut winners = Vec::new();
    for db in ["notes", "beta-notes"] {
        let path = format!("/{db}/shared?conflicts=true");
        let winner = couch.request(Method::GET, &path, None).await.unwrap();
        let loser = winner["_conflicts"][0].as_str().unwrap();
        let path = format!("/{db}/shared?rev={loser}");
        let loser = couch.request(Method::GET, &path, None).await.unwrap();
        let mut secrets = [&winner, &loser].map(|leaf| leaf["secret"].as_str().unwrap().to_owned());
        secrets.sort();
        assert_eq!(secrets, ["written-on-a", "written-on-b"]);
        winners.push(winner["_rev"].clone());
    }
    assert_eq!(winners[0], winners[1]);
    // Status names the document, never a body or credential.
    let json = serde_json::to_string(&conflicted).unwrap();
    for secret in [
        "written-on",
        "a-only",
        crate::couchdb::test_instance::PASSWORD,
    ] {
        assert!(!json.contains(secret), "{json}");
    }

    // A later change lists it again, still first seen when it was.
    put(&couch, "/notes/later", json!({})).await;
    let again = recheck().await.conflicts.unwrap();
    assert_eq!(again.documents[0].first_seen, first_seen);

    // Once an application deletes the losing revision, it is resolved.
    let doc = couch.request(Method::GET, "/notes/shared?conflicts=true", None);
    let loser = doc.await.unwrap()["_conflicts"][0]
        .as_str()
        .unwrap()
        .to_owned();
    let path = format!("/notes/shared?rev={loser}");
    couch.request(Method::DELETE, &path, None).await.unwrap();
    assert_eq!(recheck().await.conflicts, Some(none));
}

/// Each pull's state is what CouchDB's scheduler says: neither saving a
/// job nor its running means caught up.
#[tokio::test]
async fn pulls_report_the_scheduler_not_job_acceptance() {
    let couch = CouchDb::start().await;
    let client = &couch.client;
    let declared = config(&[
        ("a", &[("notes", U, false), ("other", V, false)]),
        ("b", &[("b-notes", U, false), ("b-other", V, false)]),
        ("c", &[("c-notes", U, true)]),
        ("d", &[("d-notes", U, false)]),
    ]);
    for (local, id) in [("notes", U), ("other", V), ("b-other", V)] {
        assert_eq!(client.claim(&name(local), uuid(id)).await.unwrap(), Ok(()));
    }
    // The source can't be reached.
    let closed = crate::syncthing::test_instance::free_port();
    let unreachable = json!({"url": format!("http://127.0.0.1:{closed}/gone")});
    job(&couch, &job_id(&node("b"), uuid(U)), unreachable, "notes").await;
    // The target refuses a document, and the job runs on.
    let refuse = "function (doc) { if (doc.refused) throw({forbidden: 'no'}); }";
    put(
        &couch,
        "/other/_design/refuse",
        json!({"validate_doc_update": refuse}),
    )
    .await;
    put(&couch, "/b-other/refused", json!({"refused": true})).await;
    job(
        &couch,
        &job_id(&node("b"), uuid(V)),
        couch.endpoint("b-other"),
        "other",
    )
    .await;

    let placed = ["notes", "other"];
    let statuses = until("the scheduler reports both jobs", async || {
        let statuses = checked(&couch, &declared, &placed).await;
        let failing =
            matches!(pull(&statuses[0], "b"), PullState::Retrying { errors } if errors > 0);
        let reported = matches!(
            pull(&statuses[1], "b"),
            PullState::Running {
                write_failures: 1,
                ..
            }
        );
        (failing && reported).then_some(statuses)
    })
    .await;
    let [notes, other] = &statuses[..] else {
        panic!()
    };
    assert_eq!(pull(notes, "c"), PullState::Paused);
    assert_eq!(pull(notes, "d"), PullState::Missing);
    assert_eq!(notes.pulls.len(), 3);
    assert!(!pull(other, "b").caught_up());

    // Pausing here pauses every pull without a job; the jobs still there
    // report what they do until placement removes them.
    let paused = config(&[
        ("a", &[("notes", U, true)]),
        ("b", &[("b-notes", U, false)]),
        ("d", &[("d-notes", U, false)]),
    ]);
    let [notes] = &checked(&couch, &paused, &["notes"]).await[..] else {
        panic!()
    };
    assert!(notes.paused);
    assert!(matches!(pull(notes, "b"), PullState::Retrying { .. }));
    assert_eq!(pull(notes, "d"), PullState::Paused);
}

#[tokio::test]
async fn an_unreachable_couchdb_or_unplaced_name_reports_unknown() {
    let couch = CouchDb::start().await;
    let declared = config(&[
        ("a", &[("notes", U, false)]),
        ("b", &[("b-notes", U, false)]),
    ]);
    let placed = [(name("notes"), Placement::HoldsOther { id: uuid(V) })].into();
    let health = Mutex::default();
    check(&couch.client, &node("a"), &declared, &placed, &health).await;
    let [status] = &health
        .lock()
        .unwrap()
        .status(&node("a"), &declared, |_| None)[..]
    else {
        panic!()
    };
    assert_eq!(status.placement, Placement::HoldsOther { id: uuid(V) });
    assert_eq!(status.conflicts, None);
    assert_eq!(pull(status, "b"), PullState::Missing);

    // Nothing listens on port 1.
    let stopped = crate::couchdb::Client::at(
        std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
        crate::couchdb::test_instance::PASSWORD,
    );
    let placed = Placed::new();
    check(&stopped, &node("a"), &declared, &placed, &health).await;
    let [status] = &health
        .lock()
        .unwrap()
        .status(&node("a"), &declared, |_| None)[..]
    else {
        panic!()
    };
    assert!(status.checked_at.is_some());
    assert_eq!(status.placement, Placement::Unknown);
    assert_eq!(pull(status, "b"), PullState::Unknown);
    assert_eq!(status.conflicts, None);
}

#[test]
fn a_declaration_not_checked_under_its_name_and_id_is_unknown() {
    let mut health = Health::default();
    let renamed = config(&[("a", &[("notes", V, false)])]);
    health.0.insert(
        name("notes"),
        Checked {
            id: uuid(U),
            at: Timestamp::now(),
            placement: Placement::Placed,
            pulls: vec![(node("b"), PullState::Paused)],
            conflicts: Scan {
                seq: Some(json!("1")),
                docs: BTreeMap::new(),
            },
        },
    );
    let status = health.status(&node("a"), &renamed, |_| None);
    assert_eq!(
        status,
        [DatabaseStatus {
            name: name("notes"),
            id: uuid(V),
            paused: false,
            checked_at: None,
            placement: Placement::Unknown,
            pulls: vec![],
            conflicts: None,
        }]
    );
}

#[test]
fn scheduler_states_map_conservatively() {
    let status = |state, info: Option<Progress>| SchedulerStatus {
        state,
        error_count: 3,
        info,
    };
    let progress = |pending, write_failures| Progress {
        changes_pending: pending,
        doc_write_failures: write_failures,
    };
    for (scheduled, expected) in [
        (None, PullState::Starting),
        (Some(status(None, None)), PullState::Starting),
        (
            Some(status(Some(State::Pending), None)),
            PullState::Starting,
        ),
        (
            Some(status(Some(State::Running), None)),
            PullState::Starting,
        ),
        (
            Some(status(Some(State::Running), Some(progress(None, 0)))),
            PullState::Running {
                pending: None,
                write_failures: 0,
            },
        ),
        (
            Some(status(Some(State::Running), Some(progress(Some(0), 2)))),
            PullState::Running {
                pending: Some(0),
                write_failures: 2,
            },
        ),
        (
            Some(status(Some(State::Crashing), None)),
            PullState::Retrying { errors: 3 },
        ),
        (Some(status(Some(State::Failed), None)), PullState::Stopped),
        (
            Some(status(Some(State::Completed), None)),
            PullState::Stopped,
        ),
    ] {
        let caught_up = matches!(
            expected,
            PullState::Running {
                pending: Some(0),
                write_failures: 0
            }
        );
        let state = pull_state(scheduled);
        assert_eq!(state, expected);
        assert_eq!(state.caught_up(), caught_up);
    }
    assert!(
        PullState::Running {
            pending: Some(0),
            write_failures: 0
        }
        .caught_up()
    );
}
