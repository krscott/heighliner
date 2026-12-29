//! The daemon's API, which the CLI uses and the web UI shows: its paths
//! and the JSON they take and give.
//!
//! It is served with the Node protocol on each Node's Tailscale addresses,
//! so the same ownership check authorizes every request (ADR-0003). Items
//! are named by ID or, when only one has it, by name, Databases by UUID
//! or by local name, a named Node's own or else one only one Database has
//! on any Node, and Nodes by node ID or machine name. A path is absolute
//! or starts with `~`, the home of the daemon's user on the path's Node.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::num::{NonZeroU16, NonZeroU32};

use serde::{Deserialize, Serialize};

use crate::app::{AppName, AppState, LinkUrl};
use crate::backup::BackupName;
use crate::backup::retention::RetentionRun;
use crate::backup::run::DestinationRun;
use crate::bluetooth::Address;
use crate::cloud::{CloudFolder, CloudName, CloudState};
use crate::database::{DatabaseId, DatabaseName};
use crate::hlc::Timestamp;
use crate::model::{AbsPath, Direction, ItemId, NodeId, ReplicaState, Role};
use crate::tv::{Tv, TvName};

/// `path`, absolute, with `.` and empty components dropped. A `..` is
/// kept, since resolving it by name alone would be wrong after a symlink;
/// only the Node the path is on can resolve it.
pub fn normalize(path: &str) -> String {
    let parts: Vec<&str> = path
        .split('/')
        .filter(|part| !part.is_empty() && *part != ".")
        .collect();
    format!("/{}", parts.join("/"))
}

/// `path` written as a Replica's path is: absolute and normalized, without
/// a `..`, which only the Node the path is on can resolve.
pub fn replica_path(path: &str) -> Result<AbsPath, String> {
    if !path.starts_with('/') {
        return Err(format!("{path} isn't absolute"));
    }
    let path = normalize(path);
    if path.split('/').any(|part| part == "..") {
        return Err(format!(
            "{path} has a .. in it, which only its Node can resolve; give the path without it"
        ));
    }
    AbsPath::new(path).map_err(|error| error.to_string())
}

/// This Node's view of the Fleet's configuration.
pub const STATUS: &str = "/api/v1/status";

/// Items: POST tracks a path as a new one.
pub const ITEMS: &str = "/api/v1/items";

/// An Item, by ID or name: PATCH pauses or resumes it, DELETE untracks it.
pub fn item(item: &str) -> String {
    format!("{ITEMS}/{}", crate::http::percent_encode(item))
}

/// An Item's Replicas: POST adds one.
pub fn replicas(item: &str) -> String {
    format!("{}/replicas", self::item(item))
}

/// An Item's Replica on a Node, by node ID or machine name: PATCH pauses or
/// resumes it, DELETE removes it.
pub fn replica(item: &str, node: &str) -> String {
    format!("{}/{}", replicas(item), crate::http::percent_encode(node))
}

/// Databases: POST declares a new one on a Node, with a fresh UUID or one
/// no Node declares.
pub const DATABASES: &str = "/api/v1/databases";

/// A Database, by UUID or local name: PATCH pauses or resumes it on every
/// Node that declares it.
pub fn database(database: &str) -> String {
    format!("{DATABASES}/{}", crate::http::percent_encode(database))
}

/// The Nodes that declare a Database: POST declares it on another.
pub fn database_nodes(database: &str) -> String {
    format!("{}/nodes", self::database(database))
}

/// A Node's declaration of a Database, by node ID or machine name, where
/// a local name is first that Node's: PATCH pauses or resumes it, DELETE
/// removes it, keeping the local Database.
pub fn database_node(database: &str, node: &str) -> String {
    format!(
        "{}/{}",
        database_nodes(database),
        crate::http::percent_encode(node)
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    /// The Node answering.
    pub node: NodeId,
    /// The Nodes the records name, the ones whose states were read unless
    /// Tailscale says they have left the tailnet, and the ones that speak
    /// another major version of the Node protocol.
    #[serde(default)]
    pub nodes: Vec<NodeStatus>,
    pub items: Vec<ItemStatus>,
    /// Every Node's Backups.
    #[serde(default)]
    pub backups: Vec<BackupStatus>,
    /// The Databases the Node answering declares, if it runs its local
    /// CouchDB.
    #[serde(default)]
    pub databases: Vec<DatabaseStatus>,
    /// What each Node, the answering one first, puts in the Apps menu, for
    /// those still in the Fleet that put anything there.
    #[serde(default)]
    pub menus: Vec<MenuStatus>,
    #[serde(default)]
    pub clouds: Vec<CloudStatus>,
    /// The Fleet's problems.
    pub problems: Vec<Problem>,
}

impl Status {
    pub(crate) fn offline(&self, id: &NodeId) -> bool {
        self.nodes
            .iter()
            .any(|node| node.node == *id && node.offline && !node.departed)
    }

    pub(crate) fn departed(&self, id: &NodeId) -> bool {
        self.nodes
            .iter()
            .any(|node| node.node == *id && node.departed)
    }
}

/// One of the Fleet's problems: a sentence, and what it is about.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub text: String,
    pub about: Subject,
}

/// What a problem is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Subject {
    /// One or more Items or their Replicas, or a Replica's record.
    Item,
    /// A Backup or its record, or retention on a receiver.
    Backup,
    Cloud,
    /// A Node's Databases or their record, or its local CouchDB.
    Database,
    /// The Fleet as a whole, as a Node's config file or a record of a
    /// Node, or something only a newer version names.
    #[serde(other)]
    Fleet,
}

/// A Backup, and how it last went at each destination, as its Node last
/// said.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupStatus {
    pub node: NodeId,
    /// Its Node's machine name, if the Node is on the tailnet.
    pub node_name: Option<String>,
    pub name: BackupName,
    pub paths: Vec<String>,
    /// The Databases it dumps, by their names on its Node.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub databases: Vec<String>,
    pub schedule: String,
    /// Which snapshots its receivers keep, as "30 daily, 12 monthly".
    pub keep: String,
    /// Whether its Node left the Fleet, so it takes no snapshots.
    pub departed: bool,
    /// When its Node's states were last read, unless it is the Node
    /// answering; None if they never were.
    pub read_at: Option<Timestamp>,
    /// Whether its Node has said how its Backups go: not if it hasn't been
    /// reached, or runs a version that doesn't say.
    pub reported: bool,
    /// Why its Node can't tell when it is due, if it can't.
    pub unscheduled: Option<String>,
    pub destinations: Vec<DestinationStatus>,
}

impl BackupStatus {
    /// What its snapshots take: its paths, joined by `separator`, then its
    /// Databases.
    pub fn taken(&self, separator: &str) -> String {
        let mut taken = self.paths.join(separator);
        if !self.databases.is_empty() {
            if !taken.is_empty() {
                taken.push_str("; ");
            }
            taken.push_str(&format!("databases: {}", self.databases.join(", ")));
        }
        taken
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DestinationStatus {
    /// As `node:path`.
    pub destination: String,
    /// Whether it is on another Node than the Backup's.
    pub off_node: bool,
    /// Tailscale reports the remote receiver offline.
    #[serde(default)]
    pub receiver_offline: bool,
    /// The latest try there, if its Node said.
    pub run: Option<DestinationRun>,
    /// How retention was last applied in its repository there, if its
    /// receiver said.
    pub retention: Option<RetentionRun>,
}

impl DestinationStatus {
    /// A successful snapshot or an actual failure remains visible while offline.
    pub(crate) fn waiting(&self, source_offline: bool) -> bool {
        let offline = source_offline || self.receiver_offline;
        self.run
            .as_ref()
            .map_or(offline, |run| run.waiting(offline))
    }
}

/// A Database the Node answering declares. Nothing here says every copy
/// has every change: a pull that is caught up has only what its source had.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseStatus {
    pub name: DatabaseName,
    pub id: DatabaseId,
    /// Whether this Node pauses its replication.
    pub paused: bool,
    /// What the local CouchDB last showed of it; None if it hasn't been
    /// read since it was declared under this name, so nothing is known.
    pub checked: Option<DatabaseCheck>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseCheck {
    /// When its pulls were read.
    pub at: Timestamp,
    pub placement: Placement,
    /// One for each other Node that declares it, or that a job still
    /// pulls it from.
    pub pulls: Vec<PullStatus>,
    /// Its documents with unresolved conflicts; None if they couldn't be
    /// listed.
    pub conflicts: Option<DocumentConflicts>,
}

/// Whether a local name holds the Database declared under it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum Placement {
    /// Marked as holding it, so it is pulled into and served.
    Placed,
    /// The name holds Database `id`, so it can't hold this one.
    HoldsOther { id: DatabaseId },
    /// The name holds documents heighliner didn't place there.
    Unmarked,
    /// Not checked, or the check failed.
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullStatus {
    pub source: NodeId,
    /// Its machine name, if the Node is on the tailnet.
    pub source_name: Option<String>,
    #[serde(flatten)]
    pub state: PullState,
}

/// What the local CouchDB says of the job that pulls a Database from
/// another Node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum PullState {
    /// This Node or the source pauses the Database, so there is no job.
    Paused,
    /// There is no job, though there should be: placement hasn't saved it
    /// yet, or the name can't hold the Database.
    Missing,
    /// Saved, but CouchDB hasn't started it, or has no progress to report.
    Starting,
    /// Running. `pending` counts the source's changes it hasn't read, if
    /// CouchDB knows. `write_failures` counts documents it read but
    /// couldn't write since the pull began, so it never goes down, even
    /// once a document is written later. CouchDB doesn't retry one until
    /// it changes again.
    Running {
        pending: Option<u64>,
        write_failures: u64,
    },
    /// It keeps failing, as while the source can't be reached, and CouchDB
    /// retries it, waiting longer each time. `errors` counts failures in a
    /// row that came soon after it started, so it is 0 when it failed after
    /// running a while. A job running again with such failures counts as
    /// failing until it has run for two minutes, as CouchDB judges.
    Retrying { errors: u64 },
    /// CouchDB stopped it for good. Placement saves it again.
    Stopped,
    /// It couldn't be read.
    #[serde(other)]
    Unknown,
}

impl PullState {
    /// Whether, when it was read, it had nothing left to read from its
    /// source and had never failed to write a document. CouchDB updates
    /// the count it has left to read only every so often.
    pub fn caught_up(self) -> bool {
        self == Self::Running {
            pending: Some(0),
            write_failures: 0,
        }
    }
}

/// How many of a Database's documents have unresolved conflicts, and the
/// ones seen longest. These are documents, not Data Conflicts, and
/// resolving them is up to the applications.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentConflicts {
    pub count: usize,
    /// At most [`DocumentConflicts::LISTED`], the longest seen first.
    pub documents: Vec<ConflictedDocument>,
}

impl DocumentConflicts {
    pub const LISTED: usize = 100;
    /// Of those listed, how many the CLI and the web UI name.
    pub const SHOWN: usize = 10;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictedDocument {
    pub id: String,
    /// How many leaf revisions conflict, the winning one included.
    pub revisions: usize,
    /// When this Node's daemon first saw it conflicted since it started.
    pub first_seen: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub node: NodeId,
    /// Its machine name, if the Node is on the tailnet.
    pub name: Option<String>,
    /// A Tailscale address of it, if it is on the tailnet.
    pub ip: Option<IpAddr>,
    /// Whether it left the Fleet.
    pub departed: bool,
    /// Tailscale reports this Node offline, independently of the last round.
    #[serde(default)]
    pub offline: bool,
    pub reach: Reach,
}

/// Whether the Node answering can reach a Node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reach", rename_all = "kebab-case")]
pub enum Reach {
    /// It is the Node answering.
    Here,
    /// Its latest round read the Node's states, at `read_at`.
    Live { read_at: Timestamp },
    /// Its latest round couldn't read the Node's states; they were last
    /// read at `read_at`, if ever.
    Unreachable { read_at: Option<Timestamp> },
    /// The Node speaks major version `protocol` of the Node protocol, not
    /// the answering Node's, so the two exchange nothing until the older one
    /// is upgraded.
    Incompatible { protocol: u32 },
}

/// Whether every copy of an Item is known to be current.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "replication", rename_all = "kebab-case")]
pub enum Replication {
    /// Every Replica on a Node still in the Fleet is current and connected
    /// to every Replica that sends to it, live here or as the answering
    /// Node's latest round read.
    Full,
    /// Not every one is confirmed current now. `oldest` is the oldest time
    /// one of them was last confirmed so, or none if one never was.
    Unconfirmed { oldest: Option<Timestamp> },
}

impl Default for Replication {
    fn default() -> Self {
        Self::Unconfirmed { oldest: None }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemStatus {
    pub id: ItemId,
    /// Its name, as most of its Replicas give it, as for its excludes and
    /// retention.
    pub name: String,
    /// Its Direction, unless its Replicas' Roles fit neither.
    pub direction: Option<Direction>,
    pub excludes: Vec<String>,
    /// Whether every Replica is paused, leaving out a Departed Node's
    /// unless only those are left.
    pub paused: bool,
    pub retention_days: Option<NonZeroU32>,
    /// Whether its Replicas give it different settings, or Roles that
    /// don't fit together; the problems say how.
    #[serde(default)]
    pub inconsistent: bool,
    /// Whether another Item has its name.
    #[serde(default)]
    pub duplicate_name: bool,
    #[serde(default)]
    pub replication: Replication,
    pub replicas: Vec<ReplicaStatus>,
}

impl ItemStatus {
    /// Why it has no Direction, for one that has none.
    pub fn no_direction(&self) -> &'static str {
        if self
            .replicas
            .iter()
            .all(|replica| replica.role == Role::Mirror)
        {
            "no replica sends"
        } else {
            "roles that don't fit together"
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaStatus {
    pub node: NodeId,
    /// Its machine name, if the Node is on the tailnet.
    pub node_name: Option<String>,
    pub path: String,
    pub role: Role,
    /// Whether the Replica is paused.
    pub paused: bool,
    /// Whether its Node left the Fleet.
    #[serde(default)]
    pub departed: bool,
    /// Its state: live for a Replica on the Node answering, and otherwise
    /// as its Node last said, if it has.
    pub state: Option<ReplicaState>,
    /// When another Node's state was read.
    #[serde(default)]
    pub state_read_at: Option<Timestamp>,
    /// When its Node last confirmed it current, if ever.
    #[serde(default)]
    pub confirmed_at: Option<Timestamp>,
    /// Whether, when its state was read, it was connected to every Replica
    /// that sends to it now, so that being current means it has what they
    /// all have.
    #[serde(default)]
    pub every_sender: bool,
}

/// Tracks a path as a new Item, with its first Replica there, which adopts
/// the files already at it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Track {
    /// Its Node; this one if none.
    pub node: Option<String>,
    pub path: String,
    /// Its name; the path's last component if none.
    pub name: Option<String>,
    /// Whether it is one-way, from this first Replica.
    pub one_way: bool,
    pub excludes: Vec<String>,
    pub retention_days: Option<NonZeroU32>,
}

/// Adds a Replica of an Item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddReplica {
    /// Its Node; this one if none.
    pub node: Option<String>,
    pub path: String,
    pub mirror: bool,
    /// Whether it may start at a path that already holds files, merging
    /// them with the Item's.
    pub adopt: bool,
}

/// Declares a new Database on a Node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateDatabase {
    /// Its local name there.
    pub name: String,
    /// Its Node; this one if none.
    pub node: Option<String>,
    /// Its UUID, one no Node declares any more, to bring back a Database
    /// whose last declaration was removed; a fresh one if none.
    pub id: Option<DatabaseId>,
}

/// Declares a Database other Nodes declare on a Node, joining it by UUID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddDatabase {
    /// Its Node; this one if none.
    pub node: Option<String>,
    /// Its local name there; if none, the name it was asked for by, or
    /// else the one most Nodes give it.
    pub name: Option<String>,
}

/// A Database Declaration just made.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclaredDatabase {
    pub id: DatabaseId,
    pub name: DatabaseName,
}

/// A Database Declaration just removed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemovedDatabase {
    pub id: DatabaseId,
    /// Its local name there, which keeps its documents, as the answering
    /// Node last heard; none if it hadn't heard of the declaration.
    pub name: Option<DatabaseName>,
}

/// Pauses or resumes an Item or a Replica, or a Database's replication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetPaused {
    pub paused: bool,
}

/// This Node's Data Conflicts: GET lists them.
pub const CONFLICTS: &str = "/api/v1/conflicts";

/// POST a [`Resolve`] to keep a Data Conflict's winning change.
pub const KEEP: &str = "/api/v1/conflicts/keep";

/// POST a [`Resolve`] to make a Data Conflict's losing change the file's
/// content again.
pub const SWAP: &str = "/api/v1/conflicts/swap";

/// POST a [`Forget`] to remove a departed Node's declarations.
pub const FORGET: &str = "/api/v1/forget";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Conflicts {
    pub conflicts: Vec<Conflict>,
    /// Replicas whose conflicts can't be read, and why.
    pub errors: Vec<String>,
}

impl Conflict {
    /// When it happened, as `2026-11-22 20:50:22`, in the local time of
    /// the device that saw it, or as Syncthing wrote it if it can't be read.
    pub fn local_time(&self) -> String {
        let at = self.at.as_bytes();
        let digits = |range: std::ops::Range<usize>| at[range].iter().all(u8::is_ascii_digit);
        if at.len() != 15 || at[8] != b'-' || !digits(0..8) || !digits(9..15) {
            return self.at.clone();
        }
        let at = &self.at;
        format!(
            "{}-{}-{} {}:{}:{}",
            &at[0..4],
            &at[4..6],
            &at[6..8],
            &at[9..11],
            &at[11..13],
            &at[13..15]
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Conflict {
    pub item: ItemId,
    pub item_name: String,
    /// The file's path in the Replica.
    pub path: String,
    /// When it happened, in Syncthing's local-time format.
    pub at: String,
    /// The short ID of the Syncthing device whose change won.
    pub winner: String,
    /// What identifies it, to keep or swap it.
    pub version: String,
    /// When its losing side expires, unless it is resolved first.
    pub expires_at: Timestamp,
}

/// Removes a departed Node's declarations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Forget {
    pub node: NodeId,
    pub confirm: bool,
}

/// Keeps or swaps a Data Conflict.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resolve {
    /// Its Item, by ID or name.
    pub item: String,
    pub version: String,
}

/// The Fleet's Peripherals: GET lists them, as [`Peripherals`].
pub const PERIPHERALS: &str = "/api/v1/peripherals";

/// A Peripheral, by address or by a name a Node gives it: POST a
/// [`PeripheralAction`] to act on it.
pub fn peripheral(peripheral: &str) -> String {
    format!("{PERIPHERALS}/{}", crate::http::percent_encode(peripheral))
}

/// The Peripherals paired with the Nodes that could be asked, and what
/// each Node answered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Peripherals {
    /// The Fleet's Nodes, the answering one first.
    pub nodes: Vec<BluetoothNode>,
    pub peripherals: Vec<Peripheral>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BluetoothNode {
    pub node: NodeId,
    /// Its machine name, if the Node is on the tailnet.
    pub name: Option<String>,
    pub bluetooth: BluetoothState,
}

/// What a Node said of its Bluetooth.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum BluetoothState {
    /// It listed its Peripherals.
    Ready,
    /// It has no Bluetooth adapter, or BlueZ isn't running there.
    NoAdapter,
    Unreachable,
    /// Its heighliner is older than Peripherals.
    Older,
    /// It speaks another major version of the Node protocol.
    Incompatible,
    /// It couldn't list them.
    Failed {
        error: String,
    },
}

impl BluetoothState {
    /// Why the Node's Peripherals aren't known, if they aren't.
    pub fn problem(&self) -> Option<String> {
        match self {
            Self::Ready => None,
            Self::NoAdapter => Some("has no Bluetooth adapter, or BlueZ isn't running".into()),
            Self::Unreachable => Some("can't be reached".into()),
            Self::Older => {
                Some("runs an older heighliner that can't manage Peripherals; upgrade it".into())
            }
            Self::Incompatible => Some("speaks another version of the Node protocol".into()),
            Self::Failed { error } => Some(format!("can't list its Peripherals: {error}")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Peripheral {
    pub address: Address,
    /// The name shown: the alias of the first Node it is paired with, in
    /// the order of [`Peripherals::nodes`], so the answering Node's when it
    /// is paired there.
    pub alias: String,
    /// The Nodes it is paired with, in the order of [`Peripherals::nodes`].
    pub paired: Vec<PairedOn>,
}

/// A Peripheral as one Node it is paired with sees it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairedOn {
    pub node: NodeId,
    /// What that Node calls it.
    pub alias: String,
    pub connected: bool,
}

impl Peripheral {
    /// Each name its Nodes give it, with those Nodes, in the order they
    /// first appear.
    pub fn aliases(&self) -> Vec<(&str, Vec<&NodeId>)> {
        let mut aliases: Vec<(&str, Vec<&NodeId>)> = Vec::new();
        for paired in &self.paired {
            match aliases.iter_mut().find(|(alias, _)| *alias == paired.alias) {
                Some((_, nodes)) => nodes.push(&paired.node),
                None => aliases.push((&paired.alias, vec![&paired.node])),
            }
        }
        aliases
    }

    /// The Nodes of `nodes` that can pair with it: those that listed
    /// their Peripherals without it.
    pub fn pairable<'a>(
        &'a self,
        nodes: &'a [BluetoothNode],
    ) -> impl Iterator<Item = &'a BluetoothNode> {
        nodes.iter().filter(|node| {
            node.bluetooth == BluetoothState::Ready
                && !self.paired.iter().any(|paired| paired.node == node.node)
        })
    }
}

impl Peripherals {
    /// The Nodes that said they have no Bluetooth.
    pub fn without_bluetooth(&self) -> impl Iterator<Item = &BluetoothNode> {
        self.nodes
            .iter()
            .filter(|node| node.bluetooth == BluetoothState::NoAdapter)
    }

    /// The Nodes whose Peripherals aren't known, with why: they may have
    /// some paired, or connected.
    pub fn not_shown(&self) -> impl Iterator<Item = (&BluetoothNode, String)> {
        self.nodes
            .iter()
            .filter(|node| node.bluetooth != BluetoothState::NoAdapter)
            .filter_map(|node| Some((node, node.bluetooth.problem()?)))
    }

    /// `node`'s machine name, or its node ID.
    pub fn node_name<'a>(&'a self, node: &'a NodeId) -> &'a str {
        self.nodes
            .iter()
            .find(|known| known.node == *node)
            .and_then(|known| known.name.as_deref())
            .unwrap_or(node.as_str())
    }
}

/// What to do with a Peripheral. Each Node is named by node ID or machine
/// name, and is this one if none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "kebab-case")]
pub enum PeripheralAction {
    /// Connect it on the Node, disconnecting it from every other.
    Handoff {
        node: Option<String>,
    },
    /// Disconnect it from every other Node, then pair it with the Node,
    /// where it must be in pairing mode, and connect it there.
    Pair {
        node: Option<String>,
    },
    Disconnect {
        node: Option<String>,
    },
    /// Unpair it from the Node.
    Forget {
        node: Option<String>,
    },
    /// Give it `alias`, a name one of its Nodes gives it, on every Node it
    /// is paired with.
    Name {
        alias: String,
    },
}

/// The Fleet's TVs: GET lists them, as [`FleetTvs`].
pub const TVS: &str = "/api/v1/tvs";

/// One of the answering Node's TVs: POST a [`crate::tv::Action`] to act on
/// it.
pub fn tv(name: &TvName) -> String {
    format!("{TVS}/{name}")
}

/// GET the TV's launchable apps, most recently launched first.
pub fn tv_apps(name: &TvName) -> String {
    format!("{TVS}/{name}/apps")
}

/// One of the answering Node's TVs' inputs: GET lists them, as a list of
/// [`crate::tv::Input`].
pub fn tv_inputs(name: &TvName) -> String {
    format!("{TVS}/{name}/inputs")
}

/// The TVs declared by the Nodes that could be asked, and what each Node
/// answered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetTvs {
    /// The Fleet's Nodes, the answering one first.
    pub nodes: Vec<TvNode>,
    /// Their TVs, by Node in the order of `nodes`, then by name.
    pub tvs: Vec<FleetTv>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TvNode {
    pub node: NodeId,
    /// Its machine name, if the Node is on the tailnet.
    pub name: Option<String>,
    /// Why its TVs aren't known, if they aren't.
    pub problem: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetTv {
    /// The Node that declares it, through which it is reached.
    pub node: NodeId,
    pub name: TvName,
    pub tv: Tv,
}

impl FleetTvs {
    /// `node`'s machine name, or its node ID.
    pub fn node_name<'a>(&'a self, node: &'a NodeId) -> &'a str {
        self.nodes
            .iter()
            .find(|known| known.node == *node)
            .and_then(|known| known.name.as_deref())
            .unwrap_or(node.as_str())
    }
}

/// The answering Node's Apps: POST adds one, as an [`AddApp`], and answers
/// with its [`AppStatus`].
pub const APPS: &str = "/api/v1/apps";

/// One of the answering Node's Apps: DELETE removes it.
pub fn app(name: &AppName) -> String {
    format!("{APPS}/{}", crate::http::percent_encode(name.as_str()))
}

/// Serves what listens on the Node's localhost as an App. Adding one again
/// alike changes nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddApp {
    pub name: AppName,
    pub local_port: NonZeroU16,
}

/// What a Node puts in the Apps menu.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MenuStatus {
    pub node: NodeId,
    /// Its machine name, if the Node is on the tailnet.
    pub node_name: Option<String>,
    /// Whether the Node can be reached; if not, its Apps' states are as
    /// last read.
    pub live: bool,
    pub apps: Vec<AppStatus>,
    /// Web links, each by its label.
    pub links: BTreeMap<String, LinkUrl>,
}

impl MenuStatus {
    /// Its Node's machine name, or ID for want of one.
    pub fn node_name(&self) -> &str {
        self.node_name.as_deref().unwrap_or(self.node.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppStatus {
    pub name: AppName,
    /// Where to open it, if known and served.
    pub url: Option<String>,
    pub local_port: NonZeroU16,
    /// Its state, if its Node has said.
    pub state: Option<AppState>,
}

/// A Cloud Folder, and how it goes, as its Node last said.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudStatus {
    pub node: NodeId,
    /// Its Node's machine name, if the Node is on the tailnet.
    pub node_name: Option<String>,
    pub name: CloudName,
    pub cloud: CloudFolder,
    /// Whether its Node left the Fleet, so it doesn't sync.
    pub departed: bool,
    /// When its Node's states were last read, unless it is the Node
    /// answering; None if they never were.
    pub read_at: Option<Timestamp>,
    /// How it goes, if its Node has said.
    pub state: Option<CloudState>,
}

impl CloudStatus {
    /// Its Node's machine name, or ID for want of one.
    pub fn node_name(&self) -> &str {
        self.node_name.as_deref().unwrap_or(self.node.as_str())
    }
}

/// Syncs one of the answering Node's Cloud Folders now: POST a
/// [`SyncCloud`].
pub fn cloud_sync(name: &CloudName) -> String {
    format!("/api/v1/clouds/{name}/sync")
}

/// Gives the answering Node a login for one of its Cloud Folders: POST the
/// options rclone keeps for it.
pub fn cloud_login(name: &CloudName) -> String {
    format!("/api/v1/clouds/{name}/login")
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncCloud {
    /// Whether to however much that deletes.
    #[serde(default)]
    pub approve: bool,
}

/// An action that was carried out, with what went wrong along the way
/// without stopping it, as sentences.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tracked {
    pub id: ItemId,
}

/// Why a request was refused.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refused {
    pub error: String,
}

/// HTTPS UI port while a certificate is available.
pub const HTTPS_PORT: &str = "/ui/https-port";

/// GET this Node's audio devices, POST an AudioAction.
pub const AUDIO: &str = "/api/v1/audio";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum AudioKind {
    Output,
    Input,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AudioDevice {
    pub kind: AudioKind,
    /// PipeWire's node name, independent of its transient numeric ID.
    pub name: String,
    pub description: String,
    pub selected: bool,
    /// Volume as a percentage, possibly above 100 when boosted elsewhere.
    /// `None` if PipeWire doesn't report a volume for this device.
    pub volume: Option<u32>,
    /// Whether the device is muted. `None` if PipeWire doesn't report its mute state.
    pub muted: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize, clap::Subcommand)]
#[serde(tag = "action", rename_all = "lowercase", deny_unknown_fields)]
pub enum AudioAction {
    /// Choose a default by the name shown by 'audio'.
    Select { kind: AudioKind, name: String },
    /// Set the default device's volume (0 to 100).
    Volume {
        kind: AudioKind,
        #[arg(value_parser = clap::value_parser!(u8).range(..=100))]
        percent: u8,
        /// Refuse if the default has changed.
        #[arg(long)]
        device: Option<String>,
    },
    /// Mute or unmute the default device.
    Mute {
        kind: AudioKind,
        #[arg(action = clap::ArgAction::Set)]
        muted: bool,
        /// Refuse if the default has changed.
        #[arg(long)]
        device: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_times_read_as_dates() {
        let conflict = |at: &str| Conflict {
            item: ItemId::from_u128(1),
            item_name: "docs".into(),
            path: "notes.txt".into(),
            at: at.into(),
            winner: "ABCDEFG".into(),
            version: "v".into(),
            expires_at: Timestamp::from_millis(0),
        };
        assert_eq!(
            conflict("20261122-205022").local_time(),
            "2026-11-22 20:50:22"
        );
        // Anything else is shown as Syncthing wrote it.
        for odd in ["2026112-205022", "20261122_205022", "2026112x-205022", ""] {
            assert_eq!(conflict(odd).local_time(), odd);
        }
    }
}
