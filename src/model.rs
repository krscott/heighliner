//! Domain types: Node identity, Items, Replicas, Roles and Replica State.
//!
//! The vocabulary follows `GLOSSARY.md`.

use std::fmt;
use std::num::NonZeroU32;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::hlc::{Hlc, Timestamp};

/// Fields of a record that this version of heighliner does not know. They are
/// kept and written back unchanged.
type UnknownFields = Map<String, Value>;

/// A value that failed validation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvalidValue {
    pub what: &'static str,
    pub value: String,
    pub reason: &'static str,
}

impl fmt::Display for InvalidValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid {} {:?}: {}", self.what, self.value, self.reason)
    }
}

impl std::error::Error for InvalidValue {}

/// A Node's stable Tailscale node ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct NodeId(String);

impl NodeId {
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidValue> {
        let id = id.into();
        if id.is_empty() || id.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(InvalidValue {
                what: "node ID",
                value: id,
                reason: "must be non-empty without whitespace",
            });
        }
        Ok(Self(id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for NodeId {
    type Error = InvalidValue;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        Self::new(id)
    }
}

impl From<NodeId> for String {
    fn from(id: NodeId) -> Self {
        id.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An Item's permanent identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ItemId(Uuid);

impl ItemId {
    pub fn generate() -> Self {
        Self(Uuid::new_v4())
    }

    #[cfg(test)]
    pub(crate) const fn from_u128(id: u128) -> Self {
        Self(Uuid::from_u128(id))
    }
}

impl FromStr for ItemId {
    type Err = InvalidValue;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        Uuid::try_parse(id).map(Self).map_err(|_| InvalidValue {
            what: "item ID",
            value: id.to_owned(),
            reason: "must be a UUID",
        })
    }
}

impl fmt::Display for ItemId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.hyphenated().fmt(f)
    }
}

/// A normalized absolute path on some Node: it starts with `/` and has no
/// empty, `.` or `..` components and no trailing `/`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AbsPath(String);

impl AbsPath {
    pub fn new(path: impl Into<String>) -> Result<Self, InvalidValue> {
        let path = path.into();
        let invalid = |reason| InvalidValue {
            what: "path",
            value: path.clone(),
            reason,
        };
        let Some(rest) = path.strip_prefix('/') else {
            return Err(invalid("must be absolute"));
        };
        if path.contains('\0') {
            return Err(invalid("must not contain NUL"));
        }
        if !rest.is_empty()
            && rest
                .split('/')
                .any(|c| c.is_empty() || c == "." || c == "..")
        {
            return Err(invalid("must be normalized"));
        }
        Ok(Self(path))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn components(&self) -> impl Iterator<Item = &str> {
        self.0.split('/').filter(|c| !c.is_empty())
    }

    /// Whether one path is the other or contains it.
    pub fn overlaps(&self, other: &Self) -> bool {
        self.components()
            .zip(other.components())
            .all(|(a, b)| a == b)
    }
}

impl TryFrom<String> for AbsPath {
    type Error = InvalidValue;

    fn try_from(path: String) -> Result<Self, Self::Error> {
        Self::new(path)
    }
}

impl From<AbsPath> for String {
    fn from(path: AbsPath) -> Self {
        path.0
    }
}

impl fmt::Display for AbsPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One line of an Item's exclude patterns, in Syncthing's `.stignore` syntax,
/// without the surrounding whitespace Syncthing ignores.
///
/// Directives (`#include`, `#escape`) and the `(?d)` flag are refused: the
/// flag lets Syncthing delete excluded files.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ExcludePattern(String);

impl ExcludePattern {
    pub fn new(pattern: impl Into<String>) -> Result<Self, InvalidValue> {
        let pattern = pattern.into();
        let pattern = match pattern.trim() {
            trimmed if trimmed.len() == pattern.len() => pattern,
            trimmed => trimmed.to_owned(),
        };
        let reason = if pattern.is_empty() || pattern.contains(['\n', '\r']) {
            "must be one non-blank line"
        } else if pattern.starts_with('#') {
            "must not start with # (write [#] for a literal #)"
        } else if pattern.contains("(?d)") {
            "must not use the (?d) flag"
        } else {
            return Ok(Self(pattern));
        };
        Err(InvalidValue {
            what: "exclude pattern",
            value: pattern,
            reason,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ExcludePattern {
    type Error = InvalidValue;

    fn try_from(pattern: String) -> Result<Self, Self::Error> {
        Self::new(pattern)
    }
}

impl From<ExcludePattern> for String {
    fn from(pattern: ExcludePattern) -> Self {
        pattern.0
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Source => "source",
            Self::Mirror => "mirror",
            Self::Peer => "peer",
        })
    }
}

/// Whether an Item is one-way, from the Replica on `source`, or two-way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Direction {
    OneWay { source: NodeId },
    TwoWay,
}

impl Direction {
    /// The Role of an Item's Replica on `node`.
    pub fn role(&self, node: &NodeId, mirror: bool) -> Role {
        match self {
            Self::OneWay { source } if source == node => Role::Source,
            Self::OneWay { .. } => Role::Mirror,
            Self::TwoWay if mirror => Role::Mirror,
            Self::TwoWay => Role::Peer,
        }
    }
}

/// How a Replica takes part in its Item.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Role {
    Source,
    Mirror,
    Peer,
}

/// A tracked directory tree.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ItemRecord", into = "ItemRecord")]
pub struct Item {
    pub name: String,
    pub excludes: Vec<ExcludePattern>,
    pub direction: Direction,
    pub paused: bool,
    /// How many days its Displaced Versions, including Data Conflicts, are
    /// kept, instead of the Retention Window.
    pub retention_days: Option<NonZeroU32>,
    /// The latest untrack of this Item that the Node writing these settings
    /// had seen. A newer untrack means the settings were edited without
    /// seeing it.
    seen_untrack: Option<Hlc>,
    unknown_fields: UnknownFields,
}

impl Item {
    /// How long its Displaced Versions are kept: its own Retention Window,
    /// or `default`.
    pub fn retention(&self, default: std::time::Duration) -> std::time::Duration {
        self.retention_days.map_or(default, |days| {
            std::time::Duration::from_secs(u64::from(days.get()) * 24 * 60 * 60)
        })
    }

    pub fn new(name: impl Into<String>, direction: Direction) -> Self {
        Self {
            name: name.into(),
            excludes: Vec::new(),
            direction,
            paused: false,
            retention_days: None,
            seen_untrack: None,
            unknown_fields: UnknownFields::new(),
        }
    }

    pub(crate) fn seen_untrack(&self) -> Option<&Hlc> {
        self.seen_untrack.as_ref()
    }

    /// Carries over the fields of `original` that only heighliner sets, and
    /// records `seen_untrack` as the latest untrack seen.
    pub(crate) fn keep_hidden_fields(&mut self, original: Self, seen_untrack: Option<Hlc>) {
        self.seen_untrack = seen_untrack;
        self.unknown_fields = original.unknown_fields;
    }
}

/// How an Item is stored: flat, so every unknown field is at the top level.
#[derive(Serialize, Deserialize)]
struct ItemRecord {
    name: String,
    #[serde(default)]
    excludes: Vec<ExcludePattern>,
    direction: DirectionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<NodeId>,
    #[serde(default)]
    paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention_days: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seen_untrack: Option<Hlc>,
    #[serde(flatten)]
    unknown_fields: UnknownFields,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum DirectionKind {
    OneWay,
    TwoWay,
}

impl TryFrom<ItemRecord> for Item {
    type Error = &'static str;

    fn try_from(record: ItemRecord) -> Result<Self, Self::Error> {
        let direction = match (record.direction, record.source) {
            (DirectionKind::OneWay, Some(source)) => Direction::OneWay { source },
            (DirectionKind::TwoWay, None) => Direction::TwoWay,
            (DirectionKind::OneWay, None) => return Err("one-way item without a source"),
            (DirectionKind::TwoWay, Some(_)) => return Err("two-way item with a source"),
        };
        Ok(Self {
            name: record.name,
            excludes: record.excludes,
            direction,
            paused: record.paused,
            retention_days: record.retention_days,
            seen_untrack: record.seen_untrack,
            unknown_fields: record.unknown_fields,
        })
    }
}

impl From<Item> for ItemRecord {
    fn from(item: Item) -> Self {
        let (direction, source) = match item.direction {
            Direction::OneWay { source } => (DirectionKind::OneWay, Some(source)),
            Direction::TwoWay => (DirectionKind::TwoWay, None),
        };
        Self {
            name: item.name,
            excludes: item.excludes,
            direction,
            source,
            paused: item.paused,
            retention_days: item.retention_days,
            seen_untrack: item.seen_untrack,
            unknown_fields: item.unknown_fields,
        }
    }
}

/// One copy of an Item on one Node. An Item has at most one Replica per Node,
/// so the Replica is identified by its Item and Node. Its path is fixed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Replica {
    path: AbsPath,
    /// Whether this Replica only receives changes in a two-way Item.
    #[serde(default)]
    pub mirror: bool,
    #[serde(default)]
    pub paused: bool,
    /// Whether the Replica may start at a path that already holds files,
    /// merging them with the Item's. Otherwise a non-empty path is refused.
    #[serde(default)]
    pub adopt: bool,
    #[serde(flatten)]
    unknown_fields: UnknownFields,
}

impl Replica {
    pub fn new(path: AbsPath) -> Self {
        Self {
            path,
            mirror: false,
            paused: false,
            adopt: false,
            unknown_fields: UnknownFields::new(),
        }
    }

    pub fn path(&self) -> &AbsPath {
        &self.path
    }

    /// Carries over the path of `original` and the fields this version
    /// doesn't know.
    pub(crate) fn keep_fixed_fields(&mut self, original: Self) {
        self.path = original.path;
        self.unknown_fields = original.unknown_fields;
    }
}

/// A Syncthing device ID, in Syncthing's canonical form: eight groups of
/// seven base32 characters, separated by `-`, with Syncthing's check
/// characters.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DeviceId(String);

impl DeviceId {
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidValue> {
        let id = id.into().to_ascii_uppercase();
        let groups: Vec<&str> = id.split('-').collect();
        let valid = groups.len() == 8
            && groups.iter().all(|group| {
                group.len() == 7
                    && group
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || (b'2'..=b'7').contains(&b))
            });
        if !valid {
            return Err(InvalidValue {
                what: "Syncthing device ID",
                value: id,
                reason: "must be eight dash-separated groups of seven base32 characters",
            });
        }
        // The 56 characters are four groups of 13, each followed by its
        // check character.
        let chars: Vec<u8> = id.bytes().filter(|&b| b != b'-').collect();
        if !chars
            .chunks(14)
            .all(|group| luhn32(&group[..13]) == group[13])
        {
            return Err(InvalidValue {
                what: "Syncthing device ID",
                value: id,
                reason: "has a wrong check character; check for typos",
            });
        }
        Ok(Self(id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

const BASE32: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

/// The check character Syncthing computes for a group of base32 characters
/// (its variant of the Luhn mod N algorithm).
fn luhn32(group: &[u8]) -> u8 {
    const N: usize = 32;
    let mut factor = 1;
    let mut sum = 0;
    for byte in group {
        let codepoint = BASE32
            .iter()
            .position(|c| c == byte)
            .expect("validated as base32");
        let addend = factor * codepoint;
        factor = if factor == 2 { 1 } else { 2 };
        sum += addend / N + addend % N;
    }
    BASE32[(N - sum % N) % N]
}

impl TryFrom<String> for DeviceId {
    type Error = InvalidValue;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        Self::new(id)
    }
}

impl From<DeviceId> for String {
    fn from(id: DeviceId) -> Self {
        id.0
    }
}

impl fmt::Display for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a Node publishes about itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    /// The device ID of the Node's Syncthing instance.
    pub device_id: DeviceId,
    /// Its daemon's user's home, which `~` in a path on it stands for, if
    /// the daemon knows it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<AbsPath>,
    #[serde(flatten)]
    unknown_fields: UnknownFields,
}

impl NodeInfo {
    pub fn new(device_id: DeviceId, home: Option<AbsPath>) -> Self {
        Self {
            device_id,
            home,
            unknown_fields: UnknownFields::new(),
        }
    }

    /// Carries over the fields of `original` that this version doesn't know.
    pub(crate) fn keep_unknown_fields(&mut self, original: Self) {
        self.unknown_fields = original.unknown_fields;
    }
}

/// What a Replica knows about its own freshness.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum ReplicaState {
    /// Has everything its reachable senders have.
    Current,
    Syncing {
        files_left: u64,
        bytes_left: u64,
    },
    /// It is connected to none of its senders, for `cause`.
    /// `last_current` is when it was last confirmed current, if ever.
    Behind {
        last_current: Option<Timestamp>,
        #[serde(default)]
        cause: BehindCause,
    },
    Error {
        message: String,
    },
    Paused,
}

/// Why a Replica is connected to none of its senders.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BehindCause {
    /// Every one of its senders is paused.
    SendersPaused,
    /// Its Node has departed, so it syncs with no other Node.
    Departed,
    /// Its senders that aren't paused can't be reached.
    Unreachable,
    /// Not given: from a version that doesn't give one, or one that this
    /// version doesn't know. So that older versions can read newer
    /// causes, a cause carries no data.
    #[default]
    #[serde(other)]
    Unknown,
}

/// As a clause about the Replica, such as "its senders are paused".
impl fmt::Display for BehindCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SendersPaused => "its senders are paused",
            Self::Departed => "its Node has left the Fleet",
            Self::Unreachable => "none of its unpaused senders can be reached",
            Self::Unknown => "it is connected to none of its senders",
        })
    }
}

/// As a predicate of the Replica, such as "is current".
impl fmt::Display for ReplicaState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Current => f.write_str("is current"),
            Self::Syncing {
                files_left,
                bytes_left,
            } => write!(
                f,
                "is syncing: {files_left} items ({bytes_left} bytes) left"
            ),
            Self::Behind {
                last_current: Some(at),
                cause,
            } => write!(f, "is behind: {cause}; last confirmed current at {at}"),
            Self::Behind {
                last_current: None,
                cause,
            } => write!(
                f,
                "is behind: {cause}, and it hasn't been confirmed current"
            ),
            Self::Error { message } => f.write_str(message),
            Self::Paused => f.write_str("is paused"),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn path(p: &str) -> AbsPath {
        AbsPath::new(p).unwrap()
    }

    #[test]
    fn abs_path_validation() {
        for ok in ["/", "/a", "/a/b.c", "/a/.b", "/a/..b"] {
            assert!(AbsPath::new(ok).is_ok(), "{ok}");
        }
        for bad in [
            "", "a", "a/b", "//", "/a/", "/a//b", "/a/./b", "/a/..", "/a\0b",
        ] {
            assert!(AbsPath::new(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn exclude_pattern_validation() {
        for ok in [
            "*.tmp",
            "!keep",
            "(?i)cache",
            "// comment",
            "a#b",
            "[#]",
            "{a,b}",
        ] {
            assert!(ExcludePattern::new(ok).is_ok(), "{ok}");
        }
        assert_eq!(ExcludePattern::new("  *.tmp \t").unwrap().as_str(), "*.tmp");
        for bad in [
            "",
            " ",
            "a\nb",
            "#include x",
            "  #include x",
            "#escape=\\",
            "(?d)*",
            "!(?i)(?d)x",
        ] {
            assert!(ExcludePattern::new(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn device_id_validation() {
        let id = "MFZWI3D-BONSGYC-YLTMRWG-C43ENR5-QXGZDMM-FZWI3DP-BONSGYY-LTMRWAD";
        assert_eq!(DeviceId::new(id).unwrap().as_str(), id);
        assert_eq!(DeviceId::new(id.to_lowercase()).unwrap().as_str(), id);
        for bad in [
            "",
            "MFZWI3D",
            &id[..id.len() - 1],
            &id.replace('-', ""),
            &id.replace('M', "1"),
            // A wrong check character.
            &format!("{}E", &id[..id.len() - 1]),
        ] {
            assert!(DeviceId::new(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn abs_path_overlap() {
        assert!(path("/a").overlaps(&path("/a")));
        assert!(path("/a").overlaps(&path("/a/b")));
        assert!(path("/a/b").overlaps(&path("/a")));
        assert!(path("/").overlaps(&path("/a")));
        assert!(!path("/a").overlaps(&path("/ab")));
        assert!(!path("/a/b").overlaps(&path("/a/c")));
    }

    #[test]
    fn roles() {
        let a = NodeId::new("a").unwrap();
        let b = NodeId::new("b").unwrap();
        let one_way = Direction::OneWay { source: a.clone() };
        assert_eq!(one_way.role(&a, true), Role::Source);
        assert_eq!(one_way.role(&b, false), Role::Mirror);
        assert_eq!(Direction::TwoWay.role(&a, false), Role::Peer);
        assert_eq!(Direction::TwoWay.role(&a, true), Role::Mirror);
    }

    #[test]
    fn item_round_trip_keeps_unknown_fields() {
        let stored = json!({
            "name": "docs",
            "excludes": ["*.tmp"],
            "direction": "one-way",
            "source": "n1",
            "paused": false,
            "future": {"nested": [1, 2]},
        });
        let item: Item = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(
            item.direction,
            Direction::OneWay {
                source: NodeId::new("n1").unwrap()
            }
        );
        assert_eq!(serde_json::to_value(&item).unwrap(), stored);
    }

    #[test]
    fn item_rejects_inconsistent_direction() {
        for stored in [
            json!({"name": "x", "direction": "one-way"}),
            json!({"name": "x", "direction": "two-way", "source": "n1"}),
            json!({"name": "x", "direction": "n-way"}),
        ] {
            assert!(serde_json::from_value::<Item>(stored).is_err());
        }
    }

    #[test]
    fn replica_round_trip_keeps_unknown_fields() {
        let stored =
            json!({"path": "/srv/a", "mirror": true, "paused": false, "adopt": false, "future": 1});
        let replica: Replica = serde_json::from_value(stored.clone()).unwrap();
        assert!(replica.mirror);
        assert_eq!(serde_json::to_value(&replica).unwrap(), stored);
    }

    #[test]
    fn a_behind_state_from_another_version_reads() {
        let read = |value| serde_json::from_value::<ReplicaState>(value).unwrap();
        let behind = |cause| ReplicaState::Behind {
            last_current: None,
            cause,
        };
        // Without a cause, from an older version.
        assert_eq!(
            read(json!({ "state": "behind", "last_current": null })),
            behind(BehindCause::Unknown)
        );
        // With one this version doesn't know, from a newer one.
        assert_eq!(
            read(json!({ "state": "behind", "last_current": null, "cause": "eclipsed" })),
            behind(BehindCause::Unknown)
        );
        let paused = behind(BehindCause::SendersPaused);
        assert_eq!(read(serde_json::to_value(&paused).unwrap()), paused);

        // And an older version, which knows no cause, reads one.
        #[derive(Debug, PartialEq, Deserialize)]
        #[serde(tag = "state", rename_all = "kebab-case")]
        enum Older {
            Behind { last_current: Option<Timestamp> },
        }
        let at = Timestamp::from_millis(1);
        let state = ReplicaState::Behind {
            last_current: Some(at),
            cause: BehindCause::Departed,
        };
        let older: Older = serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
        assert_eq!(
            older,
            Older::Behind {
                last_current: Some(at)
            }
        );
    }
}
