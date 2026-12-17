//! What the local CouchDB says of the Databases this Node declares: where
//! each is placed, each pull's state in CouchDB's scheduler, and its
//! documents with unresolved conflicts. It is read after each placement
//! round, apart from it, and kept, so that neither placement nor status
//! waits for it.
//!
//! Whatever can't be read is reported unknown, never as healthy. Nothing
//! here returns a document's body, resolves a conflict or writes to
//! CouchDB.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use serde_json::Value;

use super::{Placed, job_id, parse_job_id};
use crate::api::{
    ConflictedDocument, DatabaseCheck, DatabaseStatus, DocumentConflicts, Placement, PullState,
    PullStatus,
};
use crate::config::Config;
use crate::couchdb::{Client, SchedulerStatus, State};
use crate::database::{DatabaseDeclaration, DatabaseId, DatabaseName};
use crate::hlc::Timestamp;
use crate::model::NodeId;

/// The latest check of each local name.
#[derive(Default)]
pub(crate) struct Health {
    checked: BTreeMap<DatabaseName, Checked>,
    /// Why the local CouchDB couldn't be set up, or the latest check
    /// couldn't list its replication jobs.
    error: Option<String>,
}

struct Checked {
    id: DatabaseId,
    at: Timestamp,
    placement: Placement,
    pulls: Vec<(NodeId, PullState)>,
    conflicts: Scan,
}

/// The conflicts last listed, kept while a listing fails so that each
/// document keeps when it was first seen.
#[derive(Clone, Default)]
struct Scan {
    /// The update sequence they were listed at, or None if the latest
    /// listing failed or there hasn't been one.
    seq: Option<Value>,
    /// Each document's conflicting revisions and when it was first seen.
    docs: BTreeMap<String, (usize, Timestamp)>,
}

impl Health {
    /// Each Database this Node declares in `config`, as last checked
    /// under its name.
    pub(crate) fn status(
        &self,
        me: &NodeId,
        config: &Config,
        name_of: impl Fn(&NodeId) -> Option<String>,
    ) -> Vec<DatabaseStatus> {
        let Some(mine) = config.databases.get(me) else {
            return Vec::new();
        };
        let status = |(name, declared): (&DatabaseName, &DatabaseDeclaration)| {
            let checked = self
                .checked
                .get(name)
                .filter(|checked| checked.id == declared.id);
            let pull = |(source, state): &(NodeId, PullState)| PullStatus {
                source: source.clone(),
                source_name: name_of(source),
                state: *state,
            };
            DatabaseStatus {
                name: name.clone(),
                id: declared.id,
                paused: declared.paused,
                checked: checked.map(|checked| DatabaseCheck {
                    at: checked.at,
                    placement: checked.placement,
                    pulls: checked.pulls.iter().map(pull).collect(),
                    conflicts: checked.conflicts.report(),
                }),
            }
        };
        mine.iter().map(status).collect()
    }

    /// Why the local CouchDB couldn't be read, if it couldn't.
    pub(crate) fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Records whether the local CouchDB could be set up, before any check.
    pub(crate) fn set_up(&mut self, result: Result<(), &crate::couchdb::Error>) {
        self.error = result.err().map(ToString::to_string);
    }
}

impl Scan {
    fn report(&self) -> Option<DocumentConflicts> {
        self.seq.as_ref()?;
        let mut documents: Vec<_> = self.docs.iter().collect();
        documents.sort_by_key(|(id, (_, first_seen))| (*first_seen, *id));
        let documents = documents.into_iter().take(DocumentConflicts::LISTED);
        let documents = documents.map(|(id, (revisions, first_seen))| ConflictedDocument {
            id: id.clone(),
            revisions: *revisions,
            first_seen: *first_seen,
        });
        Some(DocumentConflicts {
            count: self.docs.len(),
            documents: documents.collect(),
        })
    }
}

/// Reads the local CouchDB for each Database this Node declares in
/// `config`, which a placement round that ended with `placed` used, and
/// keeps what it found in `health`.
pub(crate) async fn check(
    couchdb: &Client,
    me: &NodeId,
    config: &Config,
    placed: &Placed,
    health: &Mutex<Health>,
) {
    let Some(mine) = config.databases.get(me) else {
        *health.lock().unwrap() = Health::default();
        return;
    };
    // None if the jobs can't be listed, so whether each exists is unknown.
    let (owned, error): (Option<BTreeSet<_>>, _) = match couchdb.document_ids().await {
        Ok(ids) => (
            Some(ids.iter().filter_map(|job| parse_job_id(job)).collect()),
            None,
        ),
        Err(error) => (None, Some(error.to_string())),
    };
    // Every pull is read before any conflicts are listed, which can be
    // slow, so that the pulls are read close together.
    let mut pulls = Vec::new();
    for declared in mine.values() {
        let id = declared.id;
        let declaring = config.databases.iter().filter(|(node, declarations)| {
            *node != me && declarations.values().any(|declared| declared.id == id)
        });
        let pulled = owned.iter().flatten().filter(|(_, db)| *db == id);
        let shown: BTreeSet<&NodeId> = declaring
            .map(|(node, _)| node)
            .chain(pulled.map(|(node, _)| node))
            .collect();
        let mut read = Vec::new();
        for source in shown {
            let state = match &owned {
                None => PullState::Unknown,
                Some(owned) if !owned.contains(&(source.clone(), id)) => {
                    // Placement wants a job for each such source.
                    if !declared.paused && config.active_database(source, id).is_some() {
                        PullState::Missing
                    } else {
                        PullState::Paused
                    }
                }
                Some(_) => match couchdb.scheduler_status(&job_id(source, id)).await {
                    Ok(status) => pull_state(status, Timestamp::now()),
                    Err(error) => {
                        tracing::warn!(%error, "can't read the pull of Database {id} from {source}, so its state is unknown");
                        PullState::Unknown
                    }
                },
            };
            read.push((source.clone(), state));
        }
        pulls.push((Timestamp::now(), read));
    }
    let mut checked = BTreeMap::new();
    for ((name, declared), (at, pulls)) in mine.iter().zip(pulls) {
        let id = declared.id;
        let placement = placed.get(name).copied().unwrap_or(Placement::Unknown);
        let previous = health.lock().unwrap().checked.get(name).map(|checked| {
            let scan = &checked.conflicts;
            (checked.id == id).then(|| scan.clone())
        });
        let previous = previous.flatten().unwrap_or_default();
        let conflicts = if placement == Placement::Placed {
            scan(couchdb, name, previous, at).await
        } else {
            Scan {
                seq: None,
                docs: previous.docs,
            }
        };
        checked.insert(
            name.clone(),
            Checked {
                id,
                at,
                placement,
                pulls,
                conflicts,
            },
        );
    }
    *health.lock().unwrap() = Health { checked, error };
}

/// Lists Database `name`'s conflicts again, unless it is unchanged since
/// `previous`, and dates those not seen before with the check's time `at`.
async fn scan(couchdb: &Client, name: &DatabaseName, previous: Scan, at: Timestamp) -> Scan {
    // Read before listing, so a write in between lists them again next time.
    let seq = match couchdb.update_seq(name).await {
        Ok(Some(seq)) => seq,
        Ok(None) => {
            return Scan {
                seq: None,
                ..previous
            };
        }
        Err(error) => {
            tracing::warn!(%error, "can't read the local CouchDB database {name}, so its conflicts are unknown");
            return Scan {
                seq: None,
                ..previous
            };
        }
    };
    if previous.seq.as_ref() == Some(&seq) {
        return previous;
    }
    let found = couchdb.conflicts(name).await;
    let Ok(found) = found.inspect_err(|error| {
        tracing::warn!(%error, "can't list the conflicts in the local CouchDB database {name}, so they are unknown");
    }) else {
        return Scan {
            seq: None,
            ..previous
        };
    };
    let docs = found.into_iter().map(|(doc, revisions)| {
        let first_seen = previous.docs.get(&doc).map_or(at, |(_, seen)| *seen);
        (doc, (revisions, first_seen))
    });
    Scan {
        seq: Some(seq),
        docs: docs.collect(),
    }
}

/// How long a job must run after starting again before CouchDB stops
/// counting its earlier crashes as recent: its default `health_threshold`.
const HEALTH_THRESHOLD: Duration = Duration::from_secs(120);

/// A saved job's state at `now`. `None` if the scheduler doesn't know it
/// yet. Running alone doesn't mean caught up: only progress says so. A job
/// running again after failing shows the progress from before, and its
/// crashes until it next stops.
fn pull_state(status: Option<SchedulerStatus>, now: Timestamp) -> PullState {
    let Some(status) = status else {
        return PullState::Starting;
    };
    let errors = status.error_count;
    // Unknown counts as just started.
    let started = status.last_updated.as_deref().and_then(parse_utc);
    let recovering =
        errors > 0 && started.is_none_or(|started| now < started.saturating_add(HEALTH_THRESHOLD));
    match (status.state, status.info) {
        (Some(State::Crashing | State::Error), _) => PullState::Retrying { errors },
        (Some(State::Running), _) if recovering => PullState::Retrying { errors },
        (None | Some(State::Initializing | State::Pending), _) => PullState::Starting,
        (Some(State::Running), None) => PullState::Starting,
        (Some(State::Running), Some(progress)) => PullState::Running {
            pending: progress.changes_pending,
            write_failures: progress.doc_write_failures,
        },
        (Some(State::Completed | State::Failed), _) => PullState::Stopped,
    }
}

/// A UTC time written as CouchDB writes it, such as `2026-11-21T07:39:10Z`.
fn parse_utc(text: &str) -> Option<Timestamp> {
    let shape = text.len() == 20
        && text.bytes().enumerate().all(|(i, b)| match i {
            4 | 7 => b == b'-',
            10 => b == b'T',
            13 | 16 => b == b':',
            19 => b == b'Z',
            _ => b.is_ascii_digit(),
        });
    if !shape {
        return None;
    }
    let number = |range: std::ops::Range<usize>| text[range].parse::<u64>().ok();
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second) = (number(11..13)?, number(14..16)?, number(17..19)?);
    if !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    // Howard Hinnant's days-from-civil algorithm, the inverse of
    // Timestamp's Display.
    let year = year - u64::from(month <= 2);
    let (era, year_of_era) = (year / 400, year % 400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = (era * 146_097 + day_of_era).checked_sub(719_468)?;
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second;
    Some(Timestamp::from_millis(seconds * 1000))
}

#[cfg(test)]
mod tests;
