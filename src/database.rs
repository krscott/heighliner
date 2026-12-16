//! A Node's participation in document replication (ADR-0012).

use std::fmt;
use std::str::FromStr;

use uuid::Uuid;

use crate::model::InvalidValue;

/// A Database's permanent identity across Nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(Uuid);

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
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseName(String);

impl DatabaseName {
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidValue> {
        let name = name.into();
        let mut bytes = name.bytes();
        if name.len() > 128
            || !matches!(bytes.next(), Some(b'a'..=b'z'))
            || !bytes.all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
        {
            return Err(InvalidValue {
                what: "database name",
                value: name,
                reason: "start with a-z and use only a-z, 0-9, _ and - (128 characters at most)",
            });
        }
        Ok(Self(name))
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

/// What a Node declares under one local Database name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseDeclaration {
    pub id: DatabaseId,
    /// Pauses replication only. The local Database remains writable.
    pub paused: bool,
}
