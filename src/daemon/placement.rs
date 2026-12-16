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
/// goes on. It stops one shortly after its document is deleted.
const STOP_GRACE: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(5)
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

/// Brings the local CouchDB in line with `config`, and records in `claimed`
/// the names that may be served. A failed request while stopping pulls
/// ends the round with no name created. After that, each name and job
/// succeeds or fails on its own. The next round retries what failed.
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
    let owned: BTreeSet<_> = couchdb
        .document_ids()
        .await?
        .iter()
        .filter_map(|job| parse_job_id(job))
        .collect();
    let mut wanted = BTreeMap::new();
    for (name, declared) in mine.iter().filter(|(_, declared)| !declared.paused) {
        let id = declared.id;
        let sources = config.databases.keys();
        let sources =
            sources.filter(|node| *node != me && config.active_database(node, id).is_some());
        // Unknown isn't removed: keep pulling as before.
        let unreadable = owned
            .iter()
            .filter(|(node, db)| *db == id && config.has_unreadable_databases(node))
            .map(|(node, _)| node);
        for source in sources.chain(unreadable) {
            wanted.insert((source.clone(), id), name);
        }
    }

    // A name may have been deleted and declared for another Database, so
    // before any is created, stop the pulls that aren't wanted or write
    // elsewhere. A pull to a new name starts afresh anyway. So does one
    // that keeps failing, saved again below.
    let mut stopped = false;
    for pull @ (source, id) in &owned {
        let job = job_id(source, *id);
        let Some(saved) = couchdb.job(&job).await? else {
            continue;
        };
        // Only a shortcut, so a failed read means no.
        let restart = || async {
            let status = couchdb.scheduler_status(&job).await.ok().flatten();
            status.is_some_and(|status| {
                status.state == Some(State::Crashing) && status.error_count >= RESTART_AFTER_CRASHES
            })
        };
        let reason = match wanted.get(pull) {
            None => "it isn't wanted",
            Some(name) if !couchdb.targets(&saved, name) => "it writes elsewhere",
            Some(_) if restart().await => {
                "it keeps failing, and CouchDB waits ever longer to retry it"
            }
            Some(_) => continue,
        };
        couchdb.remove(&saved).await?;
        tracing::info!("stopped pulling Database {id} from {source}, since {reason}");
        stopped = true;
    }
    if stopped {
        tokio::time::sleep(STOP_GRACE).await;
    }

    let mut verified = Claimed::new();
    let mut unknown = BTreeSet::new();
    for (name, declared) in mine {
        let id = declared.id;
        match couchdb.claim(name, id).await {
            Ok(Ok(())) => {
                verified.insert(name.clone(), id);
            }
            Ok(Err(Collision::Holds(held))) => tracing::error!(
                "the local CouchDB database {name} holds Database {held}, so it can't hold {id}; declare {id} under another name, or delete {name} if its documents aren't needed"
            ),
            Ok(Err(Collision::Unmarked)) => tracing::error!(
                "the local CouchDB database {name} has contents heighliner didn't place there, so it can't hold Database {id}; declare {id} under another name, and copy any documents it needs from {name} with a local replication"
            ),
            Err(error) => {
                tracing::warn!(%error, "can't place Database {id} as {name} in the local CouchDB; retrying after the next pull round");
                unknown.insert(name);
            }
        }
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
        let job = job_id(&source, id);
        let result = if unknown.contains(target) {
            continue;
        } else if verified.contains_key(target) {
            let pull = Pull {
                source: source.clone(),
                id,
                target: target.clone(),
            };
            match couchdb.ensure_pull(&job, &pull).await {
                Ok(Saved::Unchanged) => Ok(()),
                Ok(Saved::Written) => {
                    tracing::info!("pulling Database {id} from {source} into {target}");
                    Ok(())
                }
                Ok(Saved::Failed) => {
                    tracing::warn!(%job, "CouchDB stopped pulling Database {id} from {source} for good, so the job is saved again; delete any other job with the same source and target");
                    Ok(())
                }
                Err(error) => Err(error),
            }
        } else {
            match couchdb.job(&job).await {
                Ok(Some(saved)) => couchdb.remove(&saved).await.map(|()| {
                    tracing::info!(
                        "stopped pulling Database {id} from {source}, since {target} can't hold it"
                    );
                }),
                Ok(None) => Ok(()),
                Err(error) => Err(error),
            }
        };
        if let Err(error) = result {
            tracing::warn!(%job, %error, "can't update the pull of Database {id} from {source}; retrying after the next pull round");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
