use serde_json::json;

use super::*;
use crate::couchdb::Progress;
use crate::daemon::placement::tests::{U, V, config, name, node, uuid};

mod against_couchdb;

#[test]
fn a_declaration_not_checked_under_its_name_and_id_is_unknown() {
    let mut health = Health::default();
    let renamed = config(&[("a", &[("notes", V, false)])]);
    health.checked.insert(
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
            checked: None,
        }]
    );
}

#[tokio::test]
async fn an_unreachable_couchdb_is_unknown_and_says_why() {
    let declared = config(&[
        ("a", &[("notes", U, false)]),
        ("b", &[("b-notes", U, false)]),
    ]);
    // Nothing listens on port 1.
    let stopped = crate::couchdb::Client::at(
        std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
        crate::couchdb::test_instance::PASSWORD,
    );
    let health = Mutex::default();
    check(&stopped, &node("a"), &declared, &Placed::new(), &health).await;
    let health = health.lock().unwrap();
    let [status] = &health.status(&node("a"), &declared, |_| None)[..] else {
        panic!()
    };
    let checked = status.checked.as_ref().unwrap();
    assert_eq!(checked.placement, Placement::Unknown);
    assert_eq!(checked.pulls[0].state, PullState::Unknown);
    assert_eq!(checked.conflicts, None);
    assert!(health.error().unwrap().contains("can't connect to CouchDB"));
}

#[test]
fn conflicts_are_reported_longest_seen_first() {
    let at = Timestamp::from_millis;
    let scan = Scan {
        seq: Some(json!("9")),
        docs: [("a", 3), ("b", 1), ("c", 2), ("d", 1)]
            .map(|(id, seen)| (id.to_owned(), (2, at(seen))))
            .into(),
    };
    let report = scan.report().unwrap();
    assert_eq!(report.count, 4);
    let ids: Vec<&str> = report.documents.iter().map(|doc| doc.id.as_str()).collect();
    assert_eq!(ids, ["b", "d", "c", "a"]);
    assert_eq!(Scan { seq: None, ..scan }.report(), None);
}

#[test]
fn couchdb_times_parse_as_utc() {
    for millis in [0, 951_782_400_000, 1_797_469_466_000, 4_102_444_799_000] {
        let at = Timestamp::from_millis(millis);
        assert_eq!(parse_utc(&at.to_string()), Some(at), "{at}");
    }
    for text in [
        "",
        "2026-12-17T00:50:49",
        "2026-12-17 00:50:49Z",
        "2026-13-17T00:50:49Z",
        "2026-12-17T24:00:00Z",
        "1969-12-31T23:59:59Z",
        "+026-12-17T00:50:49Z",
        "2026-12-17T00:50:49.5Z",
    ] {
        assert_eq!(parse_utc(text), None, "{text}");
    }
}

#[test]
fn scheduler_states_map_conservatively() {
    let now = parse_utc("2026-12-17T01:00:00Z").unwrap();
    let status = |state, error_count, info: Option<Progress>| SchedulerStatus {
        state,
        error_count,
        last_updated: Some("2026-12-17T00:59:00Z".into()),
        info,
    };
    let started = |at: Option<&str>, status: SchedulerStatus| SchedulerStatus {
        last_updated: at.map(str::to_owned),
        ..status
    };
    let progress = |pending, write_failures| {
        Some(Progress {
            changes_pending: pending,
            doc_write_failures: write_failures,
        })
    };
    let running = |pending, write_failures| PullState::Running {
        pending,
        write_failures,
    };
    let caught_up = running(Some(0), 0);
    let again = || status(Some(State::Running), 2, progress(Some(0), 0));
    for (scheduled, expected) in [
        (None, PullState::Starting),
        (Some(status(None, 0, None)), PullState::Starting),
        (
            Some(status(Some(State::Pending), 0, None)),
            PullState::Starting,
        ),
        (
            Some(status(Some(State::Running), 0, None)),
            PullState::Starting,
        ),
        (
            Some(status(Some(State::Running), 0, progress(None, 0))),
            running(None, 0),
        ),
        (
            Some(status(Some(State::Running), 0, progress(Some(0), 2))),
            running(Some(0), 2),
        ),
        (
            Some(status(Some(State::Running), 0, progress(Some(0), 0))),
            caught_up,
        ),
        // Running again soon after failing, with the progress from before.
        (Some(again()), PullState::Retrying { errors: 2 }),
        (
            Some(started(None, again())),
            PullState::Retrying { errors: 2 },
        ),
        (
            Some(started(Some("not a time"), again())),
            PullState::Retrying { errors: 2 },
        ),
        // Long enough that CouchDB counts it healthy, though it keeps the
        // count until the job next stops.
        (
            Some(started(Some("2026-12-17T00:58:00Z"), again())),
            caught_up,
        ),
        (
            Some(status(Some(State::Crashing), 3, None)),
            PullState::Retrying { errors: 3 },
        ),
        (
            Some(status(Some(State::Crashing), 0, None)),
            PullState::Retrying { errors: 0 },
        ),
        (
            Some(status(Some(State::Failed), 1, None)),
            PullState::Stopped,
        ),
        (
            Some(status(Some(State::Completed), 0, None)),
            PullState::Stopped,
        ),
    ] {
        let state = pull_state(scheduled, now);
        assert_eq!(state, expected);
        assert_eq!(state.caught_up(), expected == caught_up);
    }
}
