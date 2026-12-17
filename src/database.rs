//! A Node's participation in document replication (ADR-0012).

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::model::InvalidValue;

/// A Database's permanent identity across Nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DatabaseId(Uuid);

impl DatabaseId {
    /// A new Database's identity.
    pub fn generate() -> Self {
        Self(Uuid::new_v4())
    }
}

impl TryFrom<String> for DatabaseId {
    type Error = InvalidValue;

    fn try_from(id: String) -> Result<Self, InvalidValue> {
        id.parse()
    }
}

impl From<DatabaseId> for String {
    fn from(id: DatabaseId) -> Self {
        id.to_string()
    }
}

impl FromStr for DatabaseId {
    type Err = InvalidValue;

    fn from_str(id: &str) -> Result<Self, InvalidValue> {
        let uuid = Uuid::try_parse(id).map_err(|_| InvalidValue {
            what: "database ID",
            value: id.to_owned(),
            reason: "must be a UUID",
        })?;
        if uuid.is_nil() {
            return Err(InvalidValue {
                what: "database ID",
                value: id.to_owned(),
                reason: "the nil UUID can't identify a database",
            });
        }
        Ok(Self(uuid))
    }
}

impl fmt::Display for DatabaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The stable name applications use to reach a Database in local CouchDB.
/// Keep it to one URL path segment and a bare TOML key, leaving room
/// for CouchDB's suffixes in shard filenames.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DatabaseName(String);

impl TryFrom<String> for DatabaseName {
    type Error = InvalidValue;

    fn try_from(name: String) -> Result<Self, InvalidValue> {
        Self::new(name)
    }
}

impl From<DatabaseName> for String {
    fn from(name: DatabaseName) -> Self {
        name.0
    }
}

/// A name that fits in a URL path segment, a bare TOML key, a file name
/// and a CouchDB account name.
fn local_name(what: &'static str, name: String) -> Result<String, InvalidValue> {
    let mut bytes = name.bytes();
    if name.len() > 128
        || !matches!(bytes.next(), Some(b'a'..=b'z'))
        || !bytes.all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
    {
        return Err(InvalidValue {
            what,
            value: name,
            reason: "start with a-z and use only a-z, 0-9, _ and - (128 characters at most)",
        });
    }
    Ok(name)
}

impl DatabaseName {
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidValue> {
        local_name("database name", name.into()).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DatabaseName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The name of a Database Client, which its credential and CouchDB account
/// are named after.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientName(String);

impl ClientName {
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidValue> {
        local_name("database client name", name.into()).map(Self)
    }
}

impl fmt::Display for ClientName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A Database Client: a local application's own CouchDB account, which
/// reads and writes whichever Database this Node declares under `database`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseClient {
    pub name: ClientName,
    pub database: DatabaseName,
}

impl FromStr for DatabaseClient {
    type Err = InvalidValue;

    /// Parses `<client>=<database>`.
    fn from_str(value: &str) -> Result<Self, InvalidValue> {
        let (name, database) = value.split_once('=').ok_or_else(|| InvalidValue {
            what: "database client",
            value: value.to_owned(),
            reason: "must be <client>=<database>",
        })?;
        Ok(Self {
            name: ClientName::new(name)?,
            database: DatabaseName::new(database)?,
        })
    }
}

/// What a Node declares under one local Database name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseDeclaration {
    pub id: DatabaseId,
    /// Pauses replication only. The local Database remains writable.
    pub paused: bool,
}

/// A change to one Database Declaration in a Node's config file, which
/// names the Database by its UUID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "change", content = "with", rename_all = "kebab-case")]
pub enum DatabaseChange {
    /// Declares it under this local name, not paused.
    Add(DatabaseName),
    Pause(bool),
    /// Removes the declaration. The local Database keeps its documents.
    Remove,
}

/// Validate a Node's declarations together, whether from TOML or its record.
pub(crate) fn declarations(
    entries: impl IntoIterator<Item = (String, String, bool)>,
) -> Result<BTreeMap<DatabaseName, DatabaseDeclaration>, String> {
    let mut databases = BTreeMap::new();
    let mut names_by_id = BTreeMap::new();
    for (key, id, paused) in entries {
        let name = DatabaseName::new(key).map_err(|error| format!("databases: {error}"))?;
        let id: DatabaseId = id
            .parse()
            .map_err(|error| format!("databases.{name}.id: {error}"))?;
        if let Some(other) = names_by_id.insert(id, name.clone()) {
            return Err(format!(
                "databases.{name}.id: {id} is already declared as databases.{other}. Use only one local name per database"
            ));
        }
        databases.insert(name, DatabaseDeclaration { id, paused });
    }
    Ok(databases)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn database_clients_parse_from_client_and_database_names() {
        let client: DatabaseClient = "notes-app=notes".parse().unwrap();
        assert_eq!(client.name.to_string(), "notes-app");
        assert_eq!(client.database.as_str(), "notes");
        for invalid in [
            "notes",
            "=notes",
            "app=",
            "App=notes",
            "app=_users",
            "a:b=notes",
        ] {
            assert!(invalid.parse::<DatabaseClient>().is_err(), "{invalid}");
        }
    }
}
