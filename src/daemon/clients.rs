//! Database Clients: local applications' own accounts in the local CouchDB,
//! each reading and writing one Database (ADR-0012).
//!
//! An account's only role names the local name and UUID that this Node
//! declares for its client's Database, so it reaches only a Database that
//! placement verified holds that UUID under that name, and only while the
//! declaration stays. Renaming, re-identifying or removing the declaration,
//! or a name that holds something else, leaves the account reaching
//! nothing, and every document in place. A Database admits the role as a
//! member, which reads and writes documents but can't change design
//! documents or security rules. The role stays admitted, since without the
//! role it reaches no one.
//!
//! The accounts of clients that are no longer configured are deleted.
//! While this Node's declarations are unknown, as at startup before the
//! first pull round, accounts keep their roles.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use crate::config::Config;
use crate::couchdb::{Client, Error, member_role};
use crate::model::NodeId;

use super::placement::Claimed;

/// Brings the Database Clients' accounts in line with this Node's
/// declarations in `config`, or only their passwords, and removes the
/// accounts of clients that are gone, when `config` is None or its
/// declarations can't be read. Each account succeeds or fails on its own,
/// and the first failure is returned once all are tried.
pub(crate) async fn reconcile(
    couchdb: &Client,
    me: &NodeId,
    config: Option<&Config>,
    claimed: &Mutex<Claimed>,
) -> Result<(), Error> {
    let mut result = Ok(());
    let mut failed = |error: Error, what: &str| {
        tracing::warn!(%error, "can't update the local CouchDB account {what}");
        if result.is_ok() {
            result = Err(error);
        }
    };
    let wanted: BTreeSet<_> = couchdb.accounts().iter().map(|a| a.user()).collect();
    for user in couchdb.account_users().await? {
        if wanted.contains(&user) {
            continue;
        }
        match couchdb.remove_user(&user).await {
            Ok(()) => tracing::info!(
                "removed the local CouchDB account {user}, whose Database Client is gone"
            ),
            Err(error) => failed(error, &user),
        }
    }

    let none = BTreeMap::new();
    let config = config.filter(|config| !config.has_unreadable_databases(me));
    let mine = config.map(|config| config.databases.get(me).unwrap_or(&none));
    for account in couchdb.accounts() {
        let (client, database) = (&account.client.name, &account.client.database);
        let declared = mine.map(|mine| mine.get(database).map(|d| d.id));
        let roles = declared.map(|id| id.map(|id| member_role(database, id)).into_iter().collect());
        match couchdb.ensure_account(account, roles).await {
            Ok(true) if declared == Some(None) => tracing::warn!(
                "this Node declares no Database {database}, so Database Client {client} can't reach any"
            ),
            Ok(_) => {}
            Err(error) => failed(error, &account.user()),
        }
        let verified = claimed.lock().unwrap().get(database).copied();
        if let Some(id) = verified.filter(|id| declared == Some(Some(*id)))
            && let Err(error) = couchdb.admit(database, id).await
        {
            failed(error, &account.user());
        }
    }
    result
}

#[cfg(test)]
mod tests;
