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

#[test]
fn scheduler_states_map_conservatively() {
    let status = |state, error_count, info: Option<Progress>| SchedulerStatus {
        state,
        error_count,
        info,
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
        // Running again after failing, with the progress from before.
        (
            Some(status(Some(State::Running), 2, progress(Some(0), 0))),
            PullState::Retrying { errors: 2 },
        ),
        (
            Some(status(Some(State::Crashing), 3, None)),
            PullState::Retrying { errors: 3 },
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
        let state = pull_state(scheduled);
        assert_eq!(state, expected);
        assert_eq!(state.caught_up(), expected == caught_up);
    }
}
