//! Places this Node's Databases in its local CouchDB (ADR-0012). Each
//! declared Database exists and takes local writes whether or not any other
//! Node is reachable. While it isn't paused, a continuous job pulls it from
//! each other Node that declares it without pausing it.
//!
//! A pull writes straight into a local name, so a name is used only once it
//! is marked as holding the Database's UUID, and the transport serves only
//! names verified that way. A name that holds another Database, or
//! documents heighliner didn't place there, fails closed until the
//! declaration changes. Neither that nor pausing or removing a declaration
//! deletes a Database or a document.
//!
//! A job's ID names its source Node and UUID, so it keeps its checkpoints
//! across restarts, renames and pauses. Jobs with other IDs are left alone.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use crate::config::Config;
use crate::couchdb::{Client, Collision, Error, Pull};
use crate::database::{DatabaseId, DatabaseName};
use crate::model::NodeId;

/// The local names verified to hold the Database declared under them.
pub(crate) type Claimed = BTreeMap<DatabaseName, DatabaseId>;

const JOB_PREFIX: &str = "heighliner-pull:";

/// The ID of the job that pulls Database `id` from `source`.
pub(crate) fn job_id(source: &NodeId, id: DatabaseId) -> String {
    format!("{JOB_PREFIX}{id}:{source}")
}

/// The pull a job ID names, if [`job_id`] makes exactly that ID.
fn parse_job_id(job: &str) -> Option<(NodeId, DatabaseId)> {
    let (id, source) = job.strip_prefix(JOB_PREFIX)?.split_once(':')?;
    let (source, id) = (NodeId::new(source).ok()?, id.parse().ok()?);
    (job_id(&source, id) == job).then_some((source, id))
}

/// Brings the local CouchDB in line with `config`, and records in `claimed`
/// the names that may be served. A failed request to CouchDB before the
/// jobs are compared stops the round with nothing removed. Each job is then
/// saved or removed on its own, and the next round retries any that fail.
pub(crate) async fn reconcile(
    couchdb: &Client,
    me: &NodeId,
    config: &Config,
    claimed: &Mutex<Claimed>,
) -> Result<(), Error> {
    if config.has_unreadable_databases(me) {
        tracing::warn!(
            "can't read this Node's Database Declarations, so its local CouchDB is left as it is"
        );
        return Ok(());
    }
    let none = BTreeMap::new();
    let mine = config.databases.get(me).unwrap_or(&none);
    let mut verified = Claimed::new();
    for (name, declared) in mine {
        let id = declared.id;
        match couchdb.claim(name, id).await? {
            Ok(()) => {
                verified.insert(name.clone(), id);
            }
            Err(Collision::Holds(held)) => tracing::error!(
                "the local CouchDB database {name} holds Database {held}, so it can't hold {id}; declare {id} under another name, or delete {name} if its documents aren't needed"
            ),
            Err(Collision::Unmarked) => tracing::error!(
                "the local CouchDB database {name} has documents heighliner didn't place there, so it can't hold Database {id}; declare {id} under another name, or move those documents elsewhere and delete {name}"
            ),
        }
    }
    *claimed.lock().unwrap() = verified.clone();

    let owned: BTreeSet<_> = couchdb
        .document_ids()
        .await?
        .iter()
        .filter_map(|job| parse_job_id(job))
        .collect();
    let active = |node: &NodeId, id| {
        config.databases.get(node).is_some_and(|declared| {
            declared
                .values()
                .any(|declared| declared.id == id && !declared.paused)
        })
    };
    let mut wanted = BTreeMap::new();
    for (name, declared) in mine {
        let id = declared.id;
        if declared.paused || verified.get(name) != Some(&id) {
            continue;
        }
        let sources = config
            .databases
            .keys()
            .filter(|node| *node != me && active(node, id));
        // Unknown isn't removed: keep pulling as before.
        let unreadable = owned
            .iter()
            .filter(|(node, job)| *job == id && config.has_unreadable_databases(node))
            .map(|(node, _)| node);
        for source in sources.chain(unreadable) {
            wanted.insert((source.clone(), id), name.clone());
        }
    }

    // Stop pulls into a name before another starts.
    for (source, id) in owned.iter().filter(|pull| !wanted.contains_key(pull)) {
        let job = job_id(source, *id);
        let removed = match couchdb.job(&job).await {
            Ok(Some(saved)) => couchdb.remove(&saved).await,
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        match removed {
            Ok(()) => tracing::info!(%job, "stopped pulling Database {id} from {source}"),
            Err(error) => {
                tracing::warn!(%job, %error, "can't stop pulling Database {id} from {source}; retrying after the next pull round")
            }
        }
    }
    for ((source, id), target) in wanted {
        let job = job_id(&source, id);
        let pull = Pull { source, id, target };
        match couchdb.ensure_pull(&job, &pull).await {
            Ok(true) => {
                tracing::info!(%job, "pulling Database {id} from {} into {}", pull.source, pull.target)
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(%job, %error, "can't pull Database {id} from {}; retrying after the next pull round", pull.source)
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
