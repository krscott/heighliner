//! What the local CouchDB says of the Databases this Node declares: where
//! each is placed, each pull's state in CouchDB's scheduler, and its
//! documents with unresolved conflicts. It is read after each placement
//! round and kept, so that status never waits for CouchDB.
//!
//! Whatever can't be read is reported unknown, never as healthy. Nothing
//! here reads a document's body into the result, resolves a conflict or
//! writes to CouchDB.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use serde_json::Value;

use super::{Placed, job_id, parse_job_id, sources};
use crate::api::{
    ConflictedDocument, DatabaseStatus, DocumentConflicts, Placement, PullState, PullStatus,
};
use crate::config::Config;
use crate::couchdb::{Client, SchedulerStatus, State};
use crate::database::{DatabaseDeclaration, DatabaseId, DatabaseName};
use crate::hlc::Timestamp;
use crate::model::NodeId;

/// The latest check of each local name.
#[derive(Default)]
pub(crate) struct Health(BTreeMap<DatabaseName, Checked>);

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
            let checked = self.0.get(name).filter(|checked| checked.id == declared.id);
            DatabaseStatus {
                name: name.clone(),
                id: declared.id,
                paused: declared.paused,
                checked_at: checked.map(|checked| checked.at),
                placement: checked.map_or(Placement::Unknown, |checked| checked.placement),
                pulls: checked.map_or_else(Vec::new, |checked| {
                    let pull = |(source, state): &(NodeId, PullState)| PullStatus {
                        source: source.clone(),
                        source_name: name_of(source),
                        state: *state,
                    };
                    checked.pulls.iter().map(pull).collect()
                }),
                conflicts: checked.and_then(|checked| checked.conflicts.report()),
            }
        };
        mine.iter().map(status).collect()
    }
}

impl Scan {
    fn report(&self) -> Option<DocumentConflicts> {
        self.seq.as_ref()?;
        let documents = self.docs.iter().take(DocumentConflicts::LISTED);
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
    let owned: Option<BTreeSet<_>> = couchdb.document_ids().await.ok().map(|ids| {
        let owned = ids.iter().filter_map(|job| parse_job_id(job));
        owned.collect()
    });
    let mut checked = BTreeMap::new();
    for (name, declared) in mine {
        let id = declared.id;
        let placement = placed.get(name).copied().unwrap_or(Placement::Unknown);
        let wanted = match &owned {
            Some(owned) if !declared.paused => sources(me, config, id, owned),
            _ => BTreeSet::new(),
        };
        let declaring = config.databases.iter().filter(|(node, declarations)| {
            *node != me && declarations.values().any(|declared| declared.id == id)
        });
        let pulled = owned.iter().flatten().filter(|(_, db)| *db == id);
        let shown: BTreeSet<&NodeId> = declaring
            .map(|(node, _)| node)
            .chain(pulled.map(|(node, _)| node))
            .collect();
        let mut pulls = Vec::new();
        for source in shown {
            let state = match &owned {
                None => PullState::Unknown,
                Some(owned) if !owned.contains(&(source.clone(), id)) => {
                    if wanted.contains(source) {
                        PullState::Missing
                    } else {
                        PullState::Paused
                    }
                }
                Some(_) => match couchdb.scheduler_status(&job_id(source, id)).await {
                    Ok(status) => pull_state(status),
                    Err(_) => PullState::Unknown,
                },
            };
            pulls.push((source.clone(), state));
        }
        let previous = health.lock().unwrap().0.get(name).map(|checked| {
            let scan = &checked.conflicts;
            (checked.id == id).then(|| scan.clone())
        });
        let previous = previous.flatten().unwrap_or_default();
        let conflicts = if placement == Placement::Placed {
            scan(couchdb, name, previous).await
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
                at: Timestamp::now(),
                placement,
                pulls,
                conflicts,
            },
        );
    }
    *health.lock().unwrap() = Health(checked);
}

/// Lists Database `name`'s conflicts again, unless it is unchanged since
/// `previous`.
async fn scan(couchdb: &Client, name: &DatabaseName, previous: Scan) -> Scan {
    // Read before listing, so a write in between lists them again next time.
    let seq = match couchdb.update_seq(name).await {
        Ok(Some(seq)) => seq,
        Ok(None) | Err(_) => {
            return Scan {
                seq: None,
                ..previous
            };
        }
    };
    if previous.seq.as_ref() == Some(&seq) {
        return previous;
    }
    let Ok(found) = couchdb.conflicts(name).await else {
        return Scan {
            seq: None,
            ..previous
        };
    };
    let now = Timestamp::now();
    let docs = found.into_iter().map(|(doc, revisions)| {
        let first_seen = previous.docs.get(&doc).map_or(now, |(_, at)| *at);
        (doc, (revisions, first_seen))
    });
    Scan {
        seq: Some(seq),
        docs: docs.collect(),
    }
}

/// A saved job's state. `None` if the scheduler doesn't know it yet.
/// Running alone doesn't mean caught up: only progress says so.
fn pull_state(status: Option<SchedulerStatus>) -> PullState {
    let Some(status) = status else {
        return PullState::Starting;
    };
    match (status.state, status.info) {
        (None | Some(State::Initializing | State::Pending), _) => PullState::Starting,
        (Some(State::Running), None) => PullState::Starting,
        (Some(State::Running), Some(progress)) => PullState::Running {
            pending: progress.changes_pending,
            write_failures: progress.doc_write_failures,
        },
        (Some(State::Crashing | State::Error), _) => PullState::Retrying {
            errors: status.error_count,
        },
        (Some(State::Completed | State::Failed), _) => PullState::Stopped,
    }
}

#[cfg(test)]
mod tests;
