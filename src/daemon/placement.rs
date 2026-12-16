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
/// the names that may be served. Until every pull writes only where it
/// should, a failed request stops the round with no name created. After
/// that, each name and job succeeds or fails on its own, and the next round
/// retries what failed.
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
    // elsewhere. A pull to a new name starts afresh anyway.
    for pull @ (source, id) in &owned {
        let Some(saved) = couchdb.job(&job_id(source, *id)).await? else {
            continue;
        };
        if wanted
            .get(pull)
            .is_none_or(|name| !couchdb.targets(&saved, name))
        {
            couchdb.remove(&saved).await?;
            tracing::info!("stopped pulling Database {id} from {source}");
        }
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
    *claimed.lock().unwrap() = verified.clone();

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
                Ok(true) => {
                    tracing::info!("pulling Database {id} from {source} into {target}");
                    Ok(())
                }
                Ok(false) => Ok(()),
                Err(error) => Err(error),
            }
        } else {
            match couchdb.job(&job).await {
                Ok(Some(saved)) => couchdb.remove(&saved).await,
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
