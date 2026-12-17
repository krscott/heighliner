//! Database Clients: local applications that read and write one Database
//! in the local CouchDB, each through an account of its own (ADR-0012).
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

use std::collections::BTreeSet;
use std::sync::Mutex;

use crate::config::Config;
use crate::couchdb::{Client, Error, member_role};
use crate::model::NodeId;

use super::placement::Claimed;

/// Brings the Database Clients' accounts in line with `config`, setting
/// their passwords too when `reset`. Removals come first, and a failed one
/// ends the round. After that, each account succeeds or fails on its own,
/// and the first failure is returned once all are tried.
pub(crate) async fn reconcile(
    couchdb: &Client,
    me: &NodeId,
    config: &Config,
    claimed: &Mutex<Claimed>,
    reset: bool,
) -> Result<(), Error> {
    let wanted: BTreeSet<_> = couchdb.accounts().iter().map(|a| a.user()).collect();
    for user in couchdb.account_users().await? {
        if !wanted.contains(&user) {
            couchdb.remove_user(&user).await?;
            tracing::info!(
                "removed the local CouchDB account {user}, whose Database Client is gone"
            );
        }
    }

    // While the declarations can't be read, accounts keep their roles.
    let mine = (!config.has_unreadable_databases(me)).then(|| config.databases.get(me));
    let mut result = Ok(());
    for account in couchdb.accounts() {
        let (client, database) = (&account.client.name, &account.client.database);
        let declared = mine.map(|mine| mine.and_then(|mine| mine.get(database)).map(|d| d.id));
        let update = async {
            let verified = claimed.lock().unwrap().get(database).copied();
            if let Some(id) = verified.filter(|id| declared == Some(Some(*id))) {
                couchdb.admit(database, id).await?;
            }
            let roles =
                declared.map(|id| id.map(|id| member_role(database, id)).into_iter().collect());
            couchdb.ensure_account(account, reset, roles).await
        };
        match update.await {
            Ok(true) if declared == Some(None) => tracing::warn!(
                "this Node declares no Database {database}, so Database Client {client} can't reach any"
            ),
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%error, "can't update Database Client {client}'s local CouchDB account");
                if result.is_ok() {
                    result = Err(error);
                }
            }
        }
    }
    result
}

#[cfg(test)]
mod tests;
