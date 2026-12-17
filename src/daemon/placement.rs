//! Places this Node's Databases in its local CouchDB (ADR-0012). Each
//! declared Database exists and takes local writes whether or not any other
//! Node is reachable. While it isn't paused, a continuous job pulls it from
//! each other Node that declares it without pausing it.
//!
//! A pull writes straight into a local name, so a name is used only once it
//! is marked as holding the Database's UUID, and the transport serves only
//! names verified that way. A name that holds another Database, or
//! documents heighliner didn't place there, fails closed until the
//! declaration or that name's contents change. Neither that nor pausing or
//! removing a declaration deletes a Database or a document.
//!
//! A job's ID names its source Node and UUID, so there is at most one per
//! pull, and saving it again only when it differs leaves CouchDB's job
//! running. Jobs with other IDs are left alone.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use crate::api::Placement;
use crate::config::Config;
use crate::couchdb::{Client, Collision, Error, Pull, Saved, State};
use crate::database::{DatabaseId, DatabaseName};
use crate::model::NodeId;

/// The local names verified to hold the Database declared under them.
pub(crate) type Claimed = BTreeMap<DatabaseName, DatabaseId>;

const JOB_PREFIX: &str = "heighliner-pull:";

/// After this many crashes in a row, a job is started afresh. CouchDB waits
/// twice as long after each, up to hours, even once the source is back.
const RESTART_AFTER_CRASHES: u64 = 5;

/// How long CouchDB gets to stop the jobs a round removed before the round
/// goes on. It stops one shortly after its document is deleted, giving it
/// up to 5 seconds to finish.
const STOP_GRACE: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(10)
};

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

/// The Nodes an unpaused declaration of Database `id` pulls from, given the
/// pulls `owned` by jobs now.
fn sources(
    me: &NodeId,
    config: &Config,
    id: DatabaseId,
    owned: &BTreeSet<(NodeId, DatabaseId)>,
) -> BTreeSet<NodeId> {
    let active = config.databases.keys();
    let active = active.filter(|node| *node != me && config.active_database(node, id).is_some());
    // Unknown isn't removed: keep pulling as before.
    let unreadable = owned
        .iter()
        .filter(|(node, db)| *db == id && config.has_unreadable_databases(node))
        .map(|(node, _)| node);
    active.chain(unreadable).cloned().collect()
}

/// What each of this Node's local names held when a round last checked.
pub(crate) type Placed = BTreeMap<DatabaseName, Placement>;

/// Brings the local CouchDB in line with `config`, and records in `claimed`
/// the names that may be served. A failed listing, read or removal of a
/// job while stopping pulls ends the round with no name created. After
/// that, each name and job succeeds or fails on its own. The next round
/// retries what failed.
pub(crate) async fn reconcile(
    couchdb: &Client,
    me: &NodeId,
    config: &Config,
    claimed: &Mutex<Claimed>,
) -> Result<Placed, Error> {
    if config.has_unreadable_databases(me) {
        tracing::warn!(
            "can't read this Node's Database Declarations, so its local CouchDB is left as it is"
        );
        return Ok(Placed::new());
    }
    let none = BTreeMap::new();
    let mine = config.databases.get(me).unwrap_or(&none);
    let owned: BTreeSet<_> = couchdb
        .document_ids()
        .await?
        .iter()
        .filter_map(|job| parse_job_id(job))
        .collect();
    let mut wanted = BTreeMap::new();
    for (name, declared) in mine.iter().filter(|(_, declared)| !declared.paused) {
        for source in sources(me, config, declared.id, &owned) {
            wanted.insert((source, declared.id), name);
        }
    }

    // A pull writes into its target whatever that holds, so before any name
    // is created or marked, stop each pull that isn't wanted, writes
    // elsewhere, or whose target isn't marked as holding its Database: one
    // that was deleted, perhaps to be declared for another. A pull saved
    // again below resumes from its checkpoints, and one that keeps failing
    // gets CouchDB's shortest retry delay again. But a pull's job is the only
    // record of a source whose declarations can't be read, so it isn't
    // restarted.
    let mut stopped = false;
    let stopping = async {
        for pull @ (source, id) in &owned {
            let job = job_id(source, *id);
            let Some(saved) = couchdb.job(&job).await? else {
                continue;
            };
            // A failed read restarts nothing.
            let restart = || async {
                let status = couchdb.scheduler_status(&job).await.ok().flatten();
                status.is_some_and(|status| {
                    status.state == Some(State::Crashing)
                        && status.error_count >= RESTART_AFTER_CRASHES
                })
            };
            let reason = match wanted.get(pull) {
                None => "it isn't wanted".into(),
                Some(name) if !couchdb.targets(&saved, name) => "it writes elsewhere".into(),
                Some(name) => match couchdb.holds(name, *id).await {
                    // A mark that can't be read keeps the job as it is.
                    Err(_) => continue,
                    Ok(false) => {
                        claimed.lock().unwrap().remove(*name);
                        format!("{name} is missing or isn't marked as holding it")
                    }
                    Ok(true) if !config.has_unreadable_databases(source) && restart().await => {
                        "it keeps failing, and CouchDB waits ever longer to retry it".into()
                    }
                    Ok(true) => continue,
                },
            };
            // Even a removal that seems to fail may have happened.
            stopped = true;
            couchdb.remove(&saved).await?;
            tracing::info!("stopped pulling Database {id} from {source}, since {reason}");
        }
        Ok(())
    };
    let result = stopping.await;
    // Even when a failure ends the round, as the next may follow at once.
    if stopped {
        tokio::time::sleep(STOP_GRACE).await;
    }
    result?;

    let mut verified = Claimed::new();
    let mut unknown = BTreeSet::new();
    let mut placed = Placed::new();
    for (name, declared) in mine {
        let id = declared.id;
        let placement = match couchdb.claim(name, id).await {
            Ok(Ok(())) => {
                verified.insert(name.clone(), id);
                Placement::Placed
            }
            Ok(Err(Collision::Holds(held))) => {
                tracing::error!(
                    "the local CouchDB database {name} holds Database {held}, so it can't hold {id}; declare {id} under another name, or delete {name} if its documents aren't needed"
                );
                Placement::HoldsOther { id: held }
            }
            Ok(Err(Collision::Unmarked)) => {
                tracing::error!(
                    "the local CouchDB database {name} has contents heighliner didn't place there, so it can't hold Database {id}; declare {id} under another name, and copy any documents it needs from {name} with a local replication"
                );
                Placement::Unmarked
            }
            Err(error) => {
                tracing::warn!(%error, "can't place Database {id} as {name} in the local CouchDB; retrying after the next pull round");
                unknown.insert(name);
                Placement::Unknown
            }
        };
        placed.insert(name.clone(), placement);
    }
    {
        // A name that can't be checked now keeps serving as it did.
        let mut claimed = claimed.lock().unwrap();
        let kept = unknown.iter().filter_map(|name| {
            let id = claimed.get(*name)?;
            (mine.get(*name)?.id == *id).then(|| ((*name).clone(), *id))
        });
        let kept: Vec<_> = kept.collect();
        *claimed = verified.clone();
        claimed.extend(kept);
    }

    for ((source, id), target) in wanted {
        if !verified.contains_key(target) {
            continue;
        }
        let job = job_id(&source, id);
        let pull = Pull {
            source: source.clone(),
            id,
            target: target.clone(),
        };
        match couchdb.ensure_pull(&job, &pull).await {
            Ok(Saved::Unchanged) => {}
            Ok(Saved::Written) => {
                tracing::info!("pulling Database {id} from {source} into {target}");
            }
            Ok(Saved::Failed) => {
                tracing::warn!(%job, "CouchDB stopped pulling Database {id} from {source} for good, so the job is saved again; delete any other job with the same source and target");
            }
            Err(error) => {
                tracing::warn!(%job, %error, "can't update the pull of Database {id} from {source}; retrying after the next pull round");
            }
        }
    }
    Ok(placed)
}

pub(crate) mod health;

#[cfg(test)]
mod tests;
