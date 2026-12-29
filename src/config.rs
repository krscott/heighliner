//! The Fleet's configuration, derived from each Node's records.
//!
//! [`Config`] is derived from a [`Store`], so every merge result has a valid
//! configuration. Items are the Replicas that share an Item ID. Merges and
//! Replicas that give their Item different settings can produce situations
//! local edits never would, such as overlapping Replicas, and the
//! configuration reports those as [`Problem`]s instead of rejecting them.
//!
//! [`ConfigDb`] is one Node's copy of the store. It refuses local edits that
//! would add a Problem, and versions edits with the Node's clock.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::app::NodeMenu;
use crate::backup::{Backup, BackupName};
use crate::cloud::NodeClouds;
use crate::config_file::Declared;
use crate::database::{self, DatabaseDeclaration, DatabaseId, DatabaseName};
use crate::hlc::{Clock, Hlc, Timestamp};
use crate::model::{
    AbsPath, DeviceId, Direction, ExcludePattern, ItemId, NodeId, NodeInfo, Replica, Role,
    UnknownFields,
};
use crate::record::{Content, Record, RecordKey, Store};

pub const REPLICA_KIND: &str = "replica";
pub const BACKUP_KIND: &str = "backup";
pub const DATABASES_KIND: &str = "databases";
/// What a Node puts in the Apps menu, as one [`NodeMenu`].
const MENU_KIND: &str = "menu";
/// A Node's Cloud Folders, as one [`NodeClouds`].
pub const CLOUDS_KIND: &str = "clouds";
pub const NODE_KIND: &str = "node";
/// The record schema version this version of heighliner reads and writes.
///
/// Adding fields doesn't change it, since unknown fields are preserved. A
/// change that older versions would misread increments it, and records with
/// a newer schema are kept but not used. Schema 2 moved an Item's settings
/// onto its Replicas.
pub const SCHEMA: u32 = 2;

/// How far ahead of the local clock a merged version may be. Later versions
/// are left out until the local clock catches up, so one Node's wrong clock
/// can't drag every Node's clock forward.
pub const MAX_CLOCK_DRIFT: Duration = Duration::from_secs(5 * 60);

fn node_key(node: &NodeId) -> RecordKey {
    RecordKey {
        kind: NODE_KIND.to_owned(),
        id: node.to_string(),
    }
}

fn databases_key(node: &NodeId) -> RecordKey {
    RecordKey {
        kind: DATABASES_KIND.to_owned(),
        id: node.to_string(),
    }
}

fn menu_key(node: &NodeId) -> RecordKey {
    RecordKey {
        kind: MENU_KIND.to_owned(),
        id: node.to_string(),
    }
}

fn clouds_key(node: &NodeId) -> RecordKey {
    RecordKey {
        kind: CLOUDS_KIND.to_owned(),
        id: node.to_string(),
    }
}

/// One version for the whole Node so a rename or name swap can never
/// leave two local names for one UUID, even after merging stale records.
#[derive(Default, Serialize, Deserialize)]
struct Databases {
    declarations: BTreeMap<String, Declaration>,
    #[serde(flatten)]
    unknown: UnknownFields,
}

#[derive(Serialize, Deserialize)]
struct Declaration {
    id: String,
    paused: bool,
    #[serde(flatten)]
    unknown: UnknownFields,
}

impl Databases {
    fn read(self) -> Result<BTreeMap<DatabaseName, DatabaseDeclaration>, String> {
        if self.declarations.is_empty() {
            return Err("expected at least one database declaration".into());
        }
        database::declarations(
            self.declarations
                .into_iter()
                .map(|(name, db)| (name, db.id, db.paused)),
        )
    }
}

fn backup_key(node: &NodeId, name: &BackupName) -> RecordKey {
    RecordKey {
        kind: BACKUP_KIND.to_owned(),
        id: format!("{node}/{name}"),
    }
}

/// Parses a Backup record's ID, `node/name`.
fn parse_backup_id(id: &str) -> Result<(NodeId, BackupName), String> {
    let (node, name) = id
        .rsplit_once('/')
        .ok_or_else(|| format!("invalid backup ID {id:?}"))?;
    Ok((
        NodeId::new(node).map_err(|e| format!("{e}"))?,
        BackupName::new(name)?,
    ))
}

fn replica_key(item: ItemId, node: &NodeId) -> RecordKey {
    RecordKey {
        kind: REPLICA_KIND.to_owned(),
        id: format!("{item}/{node}"),
    }
}

/// Parses an Item ID in a record ID, which must be the ID's canonical form
/// so that every Replica has exactly one record.
fn parse_item_id(id: &str) -> Result<ItemId, String> {
    let item: ItemId = id.parse().map_err(|e| format!("{e}"))?;
    if item.to_string() != id {
        return Err(format!("item ID {id:?} is not in canonical form"));
    }
    Ok(item)
}

fn parse_replica_id(id: &str) -> Result<(ItemId, NodeId), String> {
    let (item, node) = id
        .split_once('/')
        .ok_or_else(|| format!("invalid replica ID {id:?}"))?;
    Ok((
        parse_item_id(item)?,
        NodeId::new(node).map_err(|e| format!("{e}"))?,
    ))
}

fn parse_fields<T: DeserializeOwned>(content: &Content) -> Option<Result<T, String>> {
    match content {
        Content::Live { schema, .. } if *schema > SCHEMA => Some(Err(format!(
            "schema {schema} is newer than this version's {SCHEMA}"
        ))),
        Content::Live { fields, .. } => {
            Some(serde_json::from_value(Value::Object(fields.clone())).map_err(|e| e.to_string()))
        }
        Content::Deleted => None,
    }
}

fn is_live(record: Option<&Record>) -> bool {
    record.is_some_and(|record| matches!(record.latest().1, Content::Live { .. }))
}

/// The value most of `values` have; of those as common, the least.
fn most_common<'a, T: Ord + 'a>(values: impl Iterator<Item = &'a T>) -> Option<&'a T> {
    let mut counts: BTreeMap<&T, usize> = BTreeMap::new();
    for value in values {
        *counts.entry(value).or_default() += 1;
    }
    // max_by_key keeps the last of equals, so go from the greatest value.
    counts
        .into_iter()
        .rev()
        .max_by_key(|(_, count)| *count)
        .map(|(value, _)| value)
}

/// An Item: its Replicas, keyed by Node. Never empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemEntry {
    pub replicas: BTreeMap<NodeId, Replica>,
}

impl ItemEntry {
    /// The Role of the Replica on `node`, if there is one.
    pub fn role(&self, node: &NodeId) -> Option<Role> {
        self.replicas.get(node).map(|replica| replica.role)
    }

    fn agreed<'a, T: Ord + 'a>(&'a self, setting: impl Fn(&'a Replica) -> &'a T) -> &'a T {
        most_common(self.replicas.values().map(setting)).expect("items have replicas")
    }

    /// Its name, as most of its Replicas give it.
    pub fn name(&self) -> &str {
        self.agreed(|replica| &replica.name)
    }

    /// Its exclude patterns, as most of its Replicas give them.
    pub fn excludes(&self) -> &[ExcludePattern] {
        self.agreed(|replica| &replica.excludes)
    }

    /// How many days its Displaced Versions are kept, as most of its
    /// Replicas say, if not for the Retention Window.
    pub fn retention_days(&self) -> Option<NonZeroU32> {
        *self.agreed(|replica| &replica.retention_days)
    }

    /// Its Direction, unless its Roles fit neither: a source alongside
    /// another Replica that sends, or no Replica that sends.
    pub fn direction(&self) -> Option<Direction> {
        let mut senders = self
            .replicas
            .iter()
            .filter(|(_, replica)| replica.role != Role::Mirror);
        match (senders.next(), senders.next()) {
            (Some((source, replica)), None) if replica.role == Role::Source => {
                Some(Direction::OneWay {
                    source: source.clone(),
                })
            }
            (None, _) => None,
            _ if self
                .replicas
                .values()
                .any(|replica| replica.role == Role::Source) =>
            {
                None
            }
            _ => Some(Direction::TwoWay),
        }
    }

    fn has_sender(&self) -> bool {
        self.replicas
            .values()
            .any(|replica| replica.role != Role::Mirror)
    }

    /// The settings its Replicas don't agree on.
    fn disagreements(&self) -> Vec<Setting> {
        let differ = |same: fn(&Replica, &Replica) -> bool| {
            let mut replicas = self.replicas.values();
            let first = replicas.next().expect("items have replicas");
            replicas.any(|other| !same(first, other))
        };
        [
            (Setting::Name, differ(|a, b| a.name == b.name)),
            (Setting::Excludes, differ(|a, b| a.excludes == b.excludes)),
            (
                Setting::Retention,
                differ(|a, b| a.retention_days == b.retention_days),
            ),
        ]
        .into_iter()
        .filter_map(|(setting, differs)| differs.then_some(setting))
        .collect()
    }
}

impl Config {
    /// Departure is local to one successful view of the tailnet.
    pub fn on_tailnet(mut self, tailnet: &crate::tailscale::Tailnet) -> Self {
        self.departed = self
            .declaring_nodes()
            .filter(|node| tailnet.has_departed(node))
            .cloned()
            .collect();
        self
    }

    pub(crate) fn declaring_nodes(&self) -> impl Iterator<Item = &NodeId> {
        self.items
            .values()
            .flat_map(|entry| entry.replicas.keys())
            .chain(self.backups.keys())
            .chain(self.databases.keys())
            .chain(self.menus.keys())
            .chain(self.clouds.keys())
    }

    /// The Nodes whose Replicas of `entry` send to its Replica on `node`:
    /// the others that aren't mirrors, on Nodes still in the Fleet.
    pub fn senders_to(&self, entry: &ItemEntry, node: &NodeId) -> BTreeSet<NodeId> {
        entry
            .replicas
            .iter()
            .filter(|(other, replica)| {
                *other != node && replica.role != Role::Mirror && !self.departed.contains(*other)
            })
            .map(|(other, _)| other.clone())
            .collect()
    }

    /// Whether `item` is paused: every Replica of it is, leaving out a
    /// Departed Node's unless only those are left.
    pub fn paused(&self, item: ItemId) -> bool {
        let Some(entry) = self.items.get(&item) else {
            return false;
        };
        let mut staying = entry
            .replicas
            .iter()
            .filter(|(node, _)| !self.departed.contains(*node))
            .peekable();
        if staying.peek().is_none() {
            return entry.replicas.values().all(|replica| replica.paused);
        }
        staying.all(|(_, replica)| replica.paused)
    }

    /// A new Replica of `item` at `path` that gives the Item the settings
    /// most of its Replicas give it, and is paused if the Item is: a mirror
    /// on a one-way Item or if `mirror`, and otherwise a peer.
    pub fn new_replica(&self, item: ItemId, path: AbsPath, mirror: bool) -> Option<Replica> {
        let entry = self.items.get(&item)?;
        let role = match entry.direction() {
            Some(Direction::OneWay { .. }) => Role::Mirror,
            _ if mirror => Role::Mirror,
            _ => Role::Peer,
        };
        let mut replica = Replica::new(path, entry.name(), role);
        replica.excludes = entry.excludes().to_vec();
        replica.retention_days = entry.retention_days();
        replica.paused = self.paused(item);
        Some(replica)
    }

    /// Whether the Replica of `item` on `node` was removed, as far as the
    /// records still show.
    pub fn was_removed(&self, item: ItemId, node: &NodeId) -> bool {
        self.removed.contains(&(item, node.clone()))
    }

    /// Even a departed Node's unreadable Backup might require keeping
    /// more snapshots than the Receiver's last known policy.
    pub fn has_unreadable_backups(&self) -> bool {
        self.problems.iter().any(
            |problem| matches!(problem, Problem::Unreadable { key, .. } if key.kind == BACKUP_KIND),
        )
    }

    /// `node`'s local name for Database `id`, if it declares the Database
    /// without pausing it.
    pub fn active_database(&self, node: &NodeId, id: DatabaseId) -> Option<&DatabaseName> {
        let declared = self.databases.get(node)?.iter();
        declared
            .filter(|(_, declared)| declared.id == id && !declared.paused)
            .map(|(name, _)| name)
            .next()
    }

    /// The local name most Nodes give Database `id`, if any declares it.
    pub fn database_name(&self, id: DatabaseId) -> Option<&DatabaseName> {
        let names = self.databases.values().flatten();
        most_common(
            names
                .filter(|(_, declared)| declared.id == id)
                .map(|(name, _)| name),
        )
    }

    /// Whether `node` has Database Declarations that can't be read, so
    /// which Databases it takes part in is unknown.
    pub fn has_unreadable_databases(&self, node: &NodeId) -> bool {
        self.problems.iter().any(|problem| {
            matches!(problem, Problem::Unreadable { key, .. }
                if key.kind == DATABASES_KIND && key.id == node.as_str())
        })
    }

    /// The Items with a Replica on `node` that exists but can't be used,
    /// because its record can't be read.
    pub fn unusable_on(&self, node: &NodeId) -> BTreeSet<ItemId> {
        self.problems
            .iter()
            .filter_map(|problem| match problem {
                Problem::Unreadable { key, .. } if key.kind == REPLICA_KIND => {
                    parse_replica_id(&key.id)
                        .ok()
                        .filter(|(_, on)| on == node)
                        .map(|(item, _)| item)
                }
                _ => None,
            })
            .collect()
    }
}

/// One of a Node's Replicas, with what its Syncthing should do with it.
#[derive(Clone, Copy, Debug)]
pub struct LocalReplica<'a> {
    pub item_id: ItemId,
    pub entry: &'a ItemEntry,
    pub replica: &'a Replica,
    /// Overlaps another Replica on the Node, so it must not be synced.
    pub overlaps: bool,
}

impl Config {
    /// The Replicas on `node`, in Item order.
    pub fn replicas_on(&self, node: &NodeId) -> Vec<LocalReplica<'_>> {
        self.items
            .iter()
            .filter_map(|(item_id, entry)| {
                let replica = entry.replicas.get(node)?;
                let overlaps = self.problems.iter().any(|problem| {
                    matches!(problem, Problem::Overlap { node: on, items } if on == node && items.contains(item_id))
                });
                Some(LocalReplica {
                    item_id: *item_id,
                    entry,
                    replica,
                    overlaps,
                })
            })
            .collect()
    }
}

/// Something in a configuration that needs the user's attention.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Problem {
    /// A record of a known kind that this version can't read, for example
    /// one with a newer schema. It is kept but not used.
    Unreadable { key: RecordKey, error: String },
    /// Items that share a name.
    DuplicateName { name: String, items: Vec<ItemId> },
    /// Different Databases using the same local name across Nodes.
    DatabaseNameConflict {
        name: DatabaseName,
        nodes: BTreeMap<NodeId, DatabaseId>,
    },
    /// Replicas of an Item that give it different settings. Each Node uses
    /// its own.
    Disagreement { item: ItemId, setting: Setting },
    /// An Item with a source and another Replica that sends: another
    /// source, or a peer.
    MixedRoles { item: ItemId },
    /// An Item none of whose Replicas sends: all of them are mirrors.
    NoSender { item: ItemId },
    /// Two Replicas on one Node whose paths overlap. Neither may be synced.
    Overlap { node: NodeId, items: [ItemId; 2] },
}

/// A setting every Replica of an Item should give it alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setting {
    Name,
    Excludes,
    Retention,
}

impl fmt::Display for Setting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Name => "names",
            Self::Excludes => "excludes",
            Self::Retention => "retention",
        })
    }
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable { key, error } => {
                write!(f, "record {}/{} can't be read: {error}", key.kind, key.id)
            }
            Self::DuplicateName { name, items } => {
                write!(f, "{} items are named {name:?}", items.len())
            }
            Self::DatabaseNameConflict { name, nodes } => {
                write!(f, "database name {name} refers to different UUIDs")?;
                for (node, id) in nodes {
                    write!(f, ", {id} on {node}")?;
                }
                Ok(())
            }
            Self::Disagreement { item, setting } => write!(
                f,
                "the replicas of item {item} give it different {setting}; each Node uses its own"
            ),
            Self::MixedRoles { item } => write!(
                f,
                "item {item} has a source and another replica that sends; make the others mirrors, or the source a peer"
            ),
            Self::NoSender { item } => write!(f, "no replica of item {item} sends changes"),
            Self::Overlap {
                node,
                items: [a, b],
            } => write!(f, "the replicas of items {a} and {b} on {node} overlap"),
        }
    }
}

/// The configuration derived from a store.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    pub items: BTreeMap<ItemId, ItemEntry>,
    /// What each Node has published about itself.
    pub nodes: BTreeMap<NodeId, NodeInfo>,
    /// Local names belong to the declaring Node. Only matching UUIDs identify the same Database.
    pub databases: BTreeMap<NodeId, BTreeMap<DatabaseName, DatabaseDeclaration>>,
    /// Each Node's Backups.
    pub backups: BTreeMap<NodeId, BTreeMap<BackupName, Backup>>,
    /// What each Node puts in the Apps menu.
    pub menus: BTreeMap<NodeId, NodeMenu>,
    /// Each Node's Cloud Folders.
    pub clouds: BTreeMap<NodeId, NodeClouds>,
    /// Departed Nodes, which have left the Fleet; none syncs with them.
    pub departed: BTreeSet<NodeId>,
    pub problems: Vec<Problem>,
    /// Replicas whose record is a tombstone.
    removed: BTreeSet<(ItemId, NodeId)>,
}

impl Config {
    pub fn new(store: &Store) -> Self {
        let mut config = Self::default();
        for (key, record) in store.records() {
            let unreadable = |error: String| Problem::Unreadable {
                key: key.clone(),
                error,
            };
            match key.kind.as_str() {
                REPLICA_KIND => {
                    let (item, node) = match parse_replica_id(&key.id) {
                        Ok(id) => id,
                        Err(e) => {
                            config.problems.push(unreadable(e));
                            continue;
                        }
                    };
                    match parse_fields::<Replica>(record.latest().1) {
                        Some(Ok(replica)) => {
                            config
                                .items
                                .entry(item)
                                .or_insert_with(|| ItemEntry {
                                    replicas: BTreeMap::new(),
                                })
                                .replicas
                                .insert(node, replica);
                        }
                        Some(Err(e)) => config.problems.push(unreadable(e)),
                        None => {
                            config.removed.insert((item, node));
                        }
                    }
                }
                NODE_KIND => {
                    let node = match NodeId::new(key.id.clone()) {
                        Ok(node) => node,
                        Err(e) => {
                            config.problems.push(unreadable(e.to_string()));
                            continue;
                        }
                    };
                    match parse_fields::<NodeInfo>(record.latest().1) {
                        Some(Ok(info)) => {
                            config.nodes.insert(node, info);
                        }
                        Some(Err(e)) => config.problems.push(unreadable(e)),
                        None => {}
                    }
                }
                DATABASES_KIND => {
                    let Some(record) = parse_fields::<Databases>(record.latest().1) else {
                        continue;
                    };
                    match (NodeId::new(&key.id), record.and_then(Databases::read)) {
                        (Ok(node), Ok(databases)) => {
                            config.databases.insert(node, databases);
                        }
                        (Err(e), _) => config.problems.push(unreadable(e.to_string())),
                        (_, Err(e)) => config.problems.push(unreadable(e)),
                    }
                }
                MENU_KIND => {
                    let Some(menu) = parse_fields::<NodeMenu>(record.latest().1) else {
                        continue;
                    };
                    match (NodeId::new(&key.id), menu) {
                        (Ok(node), Ok(menu)) => {
                            config.menus.insert(node, menu);
                        }
                        (Err(e), _) => config.problems.push(unreadable(e.to_string())),
                        (_, Err(e)) => config.problems.push(unreadable(e)),
                    }
                }
                CLOUDS_KIND => {
                    let Some(clouds) = parse_fields::<NodeClouds>(record.latest().1) else {
                        continue;
                    };
                    let clouds = clouds.and_then(|clouds| clouds.check().map(|()| clouds));
                    match (NodeId::new(&key.id), clouds) {
                        (Ok(node), Ok(clouds)) => {
                            config.clouds.insert(node, clouds);
                        }
                        (Err(e), _) => config.problems.push(unreadable(e.to_string())),
                        (_, Err(e)) => config.problems.push(unreadable(e)),
                    }
                }
                // A deleted one says nothing, even with an ID this version
                // can't read.
                BACKUP_KIND if !matches!(record.latest().1, Content::Live { .. }) => {}
                BACKUP_KIND => {
                    let (node, name) = match parse_backup_id(&key.id) {
                        Ok(id) => id,
                        Err(e) => {
                            config.problems.push(unreadable(e));
                            continue;
                        }
                    };
                    match parse_fields::<Backup>(record.latest().1)
                        .map(|backup| backup.and_then(|backup| backup.check().map(|()| backup)))
                    {
                        Some(Ok(backup)) => {
                            config.backups.entry(node).or_default().insert(name, backup);
                        }
                        Some(Err(e)) => config.problems.push(unreadable(e)),
                        None => {}
                    }
                }
                // Kinds from newer versions, and the Item records of older
                // ones, are kept in the store and ignored.
                _ => {}
            }
        }
        config.find_duplicate_names();
        config.find_item_problems();
        config.find_overlaps();
        config
    }

    fn find_duplicate_names(&mut self) {
        let mut by_name: BTreeMap<&str, Vec<ItemId>> = BTreeMap::new();
        for (id, entry) in &self.items {
            by_name.entry(entry.name()).or_default().push(*id);
        }
        for (name, items) in by_name {
            if items.len() > 1 {
                self.problems.push(Problem::DuplicateName {
                    name: name.to_owned(),
                    items,
                });
            }
        }
        let mut databases: BTreeMap<_, BTreeMap<_, _>> = BTreeMap::new();
        for (node, declarations) in &self.databases {
            for (name, db) in declarations {
                databases
                    .entry(name)
                    .or_default()
                    .insert(node.clone(), db.id);
            }
        }
        for (name, nodes) in databases {
            if let Some(first) = nodes.values().next()
                && nodes.values().any(|id| id != first)
            {
                self.problems.push(Problem::DatabaseNameConflict {
                    name: name.clone(),
                    nodes,
                });
            }
        }
    }

    fn find_item_problems(&mut self) {
        for (id, entry) in &self.items {
            let item = *id;
            self.problems.extend(
                entry
                    .disagreements()
                    .into_iter()
                    .map(|setting| Problem::Disagreement { item, setting }),
            );
            if !entry.has_sender() {
                self.problems.push(Problem::NoSender { item });
            } else if entry.direction().is_none() {
                self.problems.push(Problem::MixedRoles { item });
            }
        }
    }

    fn find_overlaps(&mut self) {
        let mut by_node: BTreeMap<&NodeId, Vec<(ItemId, &AbsPath)>> = BTreeMap::new();
        for (id, entry) in &self.items {
            for (node, replica) in &entry.replicas {
                by_node.entry(node).or_default().push((*id, replica.path()));
            }
        }
        let mut overlaps = Vec::new();
        for (node, paths) in by_node {
            for (i, (a, a_path)) in paths.iter().enumerate() {
                for (b, b_path) in &paths[i + 1..] {
                    if a_path.overlaps(b_path) {
                        overlaps.push(Problem::Overlap {
                            node: node.clone(),
                            items: [*a, *b],
                        });
                    }
                }
            }
        }
        self.problems.extend(overlaps);
    }
}

/// A change to one Replica.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "change", content = "with", rename_all = "kebab-case")]
pub enum Change {
    /// Adds it, which starts a new Item if the Item has no other Replica.
    Add(Replica),
    Pause(bool),
    /// Removes it, even if this version can't read it. Its files stay in
    /// place.
    Remove,
}

/// A [`Change`] to the Replica of `item` on `node`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edit {
    pub item: ItemId,
    pub node: NodeId,
    pub change: Change,
}

/// Why a local edit was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EditError {
    ReplicaExists {
        item: ItemId,
        node: NodeId,
    },
    UnknownReplica {
        item: ItemId,
        node: NodeId,
    },
    /// The record exists, but this version can't read it, so it can't be
    /// edited without losing what it holds.
    Unreadable(RecordKey),
    /// The edit would cause a Problem that wasn't there before.
    WouldCause(Problem),
}

impl fmt::Display for EditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReplicaExists { item, node } => {
                write!(f, "item {item} already has a replica on {node}")
            }
            Self::UnknownReplica { item, node } => {
                write!(f, "item {item} has no replica on {node}")
            }
            Self::Unreadable(key) => write!(
                f,
                "record {}/{} was written by another heighliner version; upgrade to edit it",
                key.kind, key.id
            ),
            Self::WouldCause(problem) => write!(f, "refused, because {problem}"),
        }
    }
}

impl std::error::Error for EditError {}

/// One Node's copy of the Fleet's configuration records.
#[derive(Clone, Debug)]
pub struct ConfigDb {
    store: Store,
    clock: Clock,
}

impl ConfigDb {
    /// Opens `store` on `node`. The clock starts after every stored version,
    /// so local edits supersede them even if the wall clock went back.
    /// Pruning can remove the latest versions the clock has seen, so this
    /// only bounds the clock by what is still stored.
    pub fn new(node: NodeId, store: Store) -> Self {
        let mut clock = Clock::new(node);
        if let Some(hlc) = store.max_hlc() {
            clock.observe(hlc);
        }
        Self { store, clock }
    }

    pub fn node(&self) -> &NodeId {
        self.clock.node()
    }

    /// Reopens a saved `store` whose clock's last reading was `last`, so
    /// the clock resumes after it even if pruning removed the versions that
    /// carried it.
    pub fn resume(node: NodeId, store: Store, last: &Hlc) -> Self {
        let mut db = Self::new(node, store);
        db.clock.observe(last);
        db
    }

    /// The clock's latest reading, to save with the store for
    /// [`ConfigDb::resume`].
    pub fn last_reading(&self) -> Hlc {
        self.clock.last()
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Whether any record names `node`, even one this version can't read.
    pub fn knows_node(&self, node: &NodeId) -> bool {
        let suffix = format!("/{node}");
        self.store
            .records()
            .any(|(key, _)| match key.kind.as_str() {
                REPLICA_KIND => key.id.ends_with(&suffix),
                BACKUP_KIND => key.id.starts_with(&format!("{node}/")),
                NODE_KIND | DATABASES_KIND | MENU_KIND | CLOUDS_KIND => key.id == node.as_str(),
                _ => false,
            })
    }

    /// The Nodes with a Replica of `item`, including ones this version
    /// can't read.
    pub fn replica_nodes(&self, item: ItemId) -> Vec<NodeId> {
        let prefix = format!("{item}/");
        self.store
            .records()
            .filter(|(key, record)| {
                key.kind == REPLICA_KIND && key.id.starts_with(&prefix) && is_live(Some(record))
            })
            .filter_map(|(key, _)| parse_replica_id(&key.id).ok())
            .map(|(_, node)| node)
            .collect()
    }

    pub fn config(&self) -> Config {
        Config::new(&self.store)
    }

    /// Merges records from another Node, and returns how many versions were
    /// left out for being more than [`MAX_CLOCK_DRIFT`] ahead of `now`.
    /// Later local edits supersede everything merged.
    pub fn merge(&mut self, other: &Store, now: Timestamp) -> usize {
        let limit = now.saturating_add(MAX_CLOCK_DRIFT);
        let rejected = self.store.merge(other, |hlc| hlc.wall <= limit);
        if let Some(hlc) = self.store.max_hlc() {
            self.clock.observe(hlc);
        }
        rejected
    }

    /// Drops versions and tombstones that expired more than `window` ago.
    pub fn prune(&mut self, now: Timestamp, window: Duration) {
        self.store.prune(now, window);
    }

    /// Makes this Node's declaration records match `declared`, what
    /// its config file declares, which is the source of truth for them,
    /// whatever Problems that brings. Returns whether anything changed.
    pub fn declare(&mut self, now: Timestamp, declared: &Declared) -> bool {
        let config = self.config();
        let me = self.node().clone();
        let suffix = format!("/{me}");
        let undeclared: Vec<RecordKey> = self
            .store
            .records()
            .filter(|(key, record)| {
                key.kind == REPLICA_KIND && key.id.ends_with(&suffix) && is_live(Some(record))
            })
            .filter(|(key, _)| {
                parse_replica_id(&key.id)
                    .is_ok_and(|(item, _)| !declared.replicas.contains_key(&item))
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut changed = !undeclared.is_empty();
        for key in undeclared {
            self.delete(now, key);
        }
        for (item, replica) in &declared.replicas {
            let current = config
                .items
                .get(item)
                .and_then(|entry| entry.replicas.get(&me));
            if current != Some(replica) {
                self.write(now, replica_key(*item, &me), replica);
                changed = true;
            }
        }
        changed
            | self.declare_backups(now, &config, &declared.backups)
            | self.declare_databases(now, &config, &declared.databases)
            | self.declare_whole(
                now,
                menu_key(&me),
                config.menus.get(&me),
                &declared.menu,
                declared.menu.is_empty(),
            )
            | self.declare_whole(
                now,
                clouds_key(&me),
                config.clouds.get(&me),
                &declared.clouds,
                declared.clouds.folders.is_empty(),
            )
    }

    /// Has the record at `key`, which holds `current`, hold `declared`, or
    /// deletes it if that is `empty`.
    fn declare_whole<D: PartialEq + Serialize>(
        &mut self,
        now: Timestamp,
        key: RecordKey,
        current: Option<&D>,
        declared: &D,
        empty: bool,
    ) -> bool {
        if empty {
            let live = is_live(self.store.get(&key));
            if live {
                self.delete(now, key);
            }
            return live;
        }
        if current == Some(declared) {
            return false;
        }
        self.write(now, key, declared);
        true
    }

    fn declare_databases(
        &mut self,
        now: Timestamp,
        config: &Config,
        declared: &BTreeMap<DatabaseName, DatabaseDeclaration>,
    ) -> bool {
        let key = databases_key(self.node());
        let current = config.databases.get(self.node());
        if current == Some(declared) {
            return false;
        }
        if declared.is_empty() {
            if !is_live(self.store.get(&key)) {
                return false;
            }
            self.delete(now, key);
            return true;
        }
        let mut record = self
            .store
            .get(&key)
            .and_then(|record| parse_fields::<Databases>(record.latest().1))
            .and_then(Result::ok)
            .unwrap_or_default();
        // Extensions belong to the UUID, even when its local name changes.
        let mut extensions = BTreeMap::new();
        if let Some(current) = current {
            for (name, db) in current {
                if let Some(previous) = record.declarations.remove(name.as_str()) {
                    extensions.insert(db.id, previous.unknown);
                }
            }
        }
        record.declarations = declared
            .iter()
            .map(|(name, db)| {
                (
                    name.to_string(),
                    Declaration {
                        id: db.id.to_string(),
                        paused: db.paused,
                        unknown: extensions.remove(&db.id).unwrap_or_default(),
                    },
                )
            })
            .collect();
        self.write(now, key, &record);
        true
    }

    fn declare_backups(
        &mut self,
        now: Timestamp,
        config: &Config,
        declared: &BTreeMap<BackupName, Backup>,
    ) -> bool {
        let me = self.node().clone();
        let prefix = format!("{me}/");
        let undeclared: Vec<RecordKey> = self
            .store
            .records()
            .filter(|(key, record)| {
                key.kind == BACKUP_KIND && key.id.starts_with(&prefix) && is_live(Some(record))
            })
            .filter(|(key, _)| {
                parse_backup_id(&key.id).is_ok_and(|(_, name)| !declared.contains_key(&name))
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut changed = !undeclared.is_empty();
        for key in undeclared {
            self.delete(now, key);
        }
        for (name, backup) in declared {
            let current = config
                .backups
                .get(&me)
                .and_then(|backups| backups.get(name));
            if current != Some(backup) {
                self.write(now, backup_key(&me, name), backup);
                changed = true;
            }
        }
        changed
    }

    /// This Node's readable declarations, as its config file would declare them.
    pub fn own(&self) -> Declared {
        let me = self.node();
        let mut config = self.config();
        Declared {
            replicas: config
                .items
                .into_iter()
                .filter_map(|(item, mut entry)| Some((item, entry.replicas.remove(me)?)))
                .collect(),
            backups: config.backups.remove(me).unwrap_or_default(),
            databases: config.databases.remove(me).unwrap_or_default(),
            menu: config.menus.remove(me).unwrap_or_default(),
            clouds: config.clouds.remove(me).unwrap_or_default(),
            // Only the file declares TVs.
            ..Default::default()
        }
    }

    /// A partial file could reset settings on upgrade. Check the wire fields
    /// before projecting the record onto the settings this version knows.
    pub(crate) fn recover(&self) -> Result<Declared, String> {
        if let Some(record) = self.store.get(&databases_key(self.node()))
            && let Some(databases) = parse_fields::<Databases>(record.latest().1)
        {
            let databases = databases?;
            if !databases.unknown.is_empty()
                || databases
                    .declarations
                    .values()
                    .any(|db| !db.unknown.is_empty())
            {
                return Err("unknown database settings require a newer heighliner".into());
            }
            databases.read()?;
        }
        self.knows_whole::<NodeMenu>(&menu_key(self.node()), "app or link")?;
        self.knows_whole::<NodeClouds>(&clouds_key(self.node()), "cloud folder")?;
        Ok(self.own())
    }

    /// Whether this version knows every setting in the record at `key`, of
    /// `what`.
    fn knows_whole<D: DeserializeOwned + Serialize>(
        &self,
        key: &RecordKey,
        what: &str,
    ) -> Result<(), String> {
        if let Some(record) = self.store.get(key)
            && let content @ Content::Live { fields, .. } = record.latest().1
            && let Some(declared) = parse_fields::<D>(content)
        {
            let known = serde_json::to_value(declared?).map_err(|e| e.to_string())?;
            if known != Value::Object(fields.clone()) {
                return Err(format!(
                    "unknown {what} settings require a newer heighliner"
                ));
            }
        }
        Ok(())
    }

    /// Whether `edits` could be made, without making them.
    pub fn check(&self, now: Timestamp, edits: &[Edit]) -> Result<(), EditError> {
        self.clone().apply(now, edits)
    }

    /// Makes `edits`, all or none. Pausing keeps the fields this version
    /// doesn't know.
    pub fn apply(&mut self, now: Timestamp, edits: &[Edit]) -> Result<(), EditError> {
        self.edit(|db| {
            for edit in edits {
                db.apply_one(now, edit)?;
            }
            Ok(())
        })
    }

    fn apply_one(&mut self, now: Timestamp, edit: &Edit) -> Result<(), EditError> {
        let Edit { item, node, change } = edit;
        let key = replica_key(*item, node);
        let unknown = || EditError::UnknownReplica {
            item: *item,
            node: node.clone(),
        };
        let latest = self.store.get(&key).map(|record| record.latest().1);
        match (change, latest) {
            (Change::Add(_), Some(Content::Live { .. })) => Err(EditError::ReplicaExists {
                item: *item,
                node: node.clone(),
            }),
            (Change::Add(replica), _) => {
                self.write(now, key, replica);
                Ok(())
            }
            (Change::Pause(paused), Some(content)) => {
                let mut replica: Replica = match parse_fields(content) {
                    Some(Ok(replica)) => replica,
                    Some(Err(_)) => return Err(EditError::Unreadable(key)),
                    None => return Err(unknown()),
                };
                replica.paused = *paused;
                self.write(now, key, &replica);
                Ok(())
            }
            (Change::Remove, Some(Content::Live { .. })) => {
                self.delete(now, key);
                Ok(())
            }
            (Change::Pause(_) | Change::Remove, _) => Err(unknown()),
        }
    }

    /// Publishes this Node's Syncthing device ID and its daemon's user's
    /// home. Does nothing if they are unchanged.
    pub fn publish(
        &mut self,
        now: Timestamp,
        device_id: DeviceId,
        home: Option<AbsPath>,
    ) -> Result<(), EditError> {
        let key = node_key(self.node());
        let mut info = NodeInfo::new(device_id, home);
        match self.config().nodes.remove(self.node()) {
            Some(original)
                if (&original.device_id, &original.home) == (&info.device_id, &info.home) =>
            {
                return Ok(());
            }
            Some(original) => info.keep_unknown_fields(original),
            None if is_live(self.store.get(&key)) => return Err(EditError::Unreadable(key)),
            None => {}
        }
        self.edit(|db| {
            db.write(now, key, &info);
            Ok(())
        })
    }

    /// Remove the declarations of a Node absent from the owner's tailnet.
    /// Validate the whole change before committing any of it.
    pub fn forget(&mut self, now: Timestamp, node: &NodeId) -> Result<(), EditError> {
        self.edit(|db| {
            let config = db.config();
            for problem in &config.problems {
                if let Problem::Unreadable { key, .. } = problem {
                    let owner = match key.kind.as_str() {
                        REPLICA_KIND => parse_replica_id(&key.id).ok().map(|(_, id)| id),
                        DATABASES_KIND | MENU_KIND | CLOUDS_KIND => NodeId::new(&key.id).ok(),
                        BACKUP_KIND => parse_backup_id(&key.id).ok().map(|(id, _)| id),
                        _ => None,
                    };
                    if owner.as_ref() == Some(node) {
                        return Err(EditError::Unreadable(key.clone()));
                    }
                }
            }
            for (item, entry) in &config.items {
                if entry.replicas.contains_key(node) {
                    db.delete(now, replica_key(*item, node));
                }
            }
            if config.databases.contains_key(node) {
                db.delete(now, databases_key(node));
            }
            if config.menus.contains_key(node) {
                db.delete(now, menu_key(node));
            }
            if config.clouds.contains_key(node) {
                db.delete(now, clouds_key(node));
            }
            if let Some(backups) = config.backups.get(node) {
                for name in backups.keys() {
                    db.delete(now, backup_key(node, name));
                }
            }
            Ok(())
        })
    }

    /// Applies `write` unless it fails or would add a Problem. Items may
    /// share a name, and forgetting a Node can change the list of Nodes
    /// in an existing Database name conflict.
    fn edit(
        &mut self,
        write: impl FnOnce(&mut Self) -> Result<(), EditError>,
    ) -> Result<(), EditError> {
        let before = self.config().problems;
        let mut after = self.clone();
        write(&mut after)?;
        let added = after.config().problems.into_iter().find(|problem| {
            !matches!(
                problem,
                Problem::DuplicateName { .. } | Problem::DatabaseNameConflict { .. }
            ) && !before.contains(problem)
        });
        if let Some(problem) = added {
            return Err(EditError::WouldCause(problem));
        }
        *self = after;
        Ok(())
    }

    fn write(&mut self, now: Timestamp, key: RecordKey, value: &impl Serialize) {
        let Value::Object(fields) = serde_json::to_value(value).expect("records serialize") else {
            unreachable!("records serialize to JSON objects");
        };
        let hlc = self.clock.tick(now);
        self.store.insert(
            key,
            hlc,
            Content::Live {
                schema: SCHEMA,
                fields,
            },
        );
    }

    fn delete(&mut self, now: Timestamp, key: RecordKey) {
        let hlc = self.clock.tick(now);
        self.store.insert(key, hlc, Content::Deleted);
    }
}

/// Shorthands for tests' edits.
#[cfg(test)]
impl ConfigDb {
    fn edit_one(
        &mut self,
        now: Timestamp,
        item: ItemId,
        node: &NodeId,
        change: Change,
    ) -> Result<(), EditError> {
        let node = node.clone();
        self.apply(now, &[Edit { item, node, change }])
    }

    /// Starts `item` with `replica` on `node`, which adopts its files.
    pub(crate) fn track(
        &mut self,
        now: Timestamp,
        item: ItemId,
        node: &NodeId,
        mut replica: Replica,
    ) -> Result<(), EditError> {
        replica.adopt = true;
        self.edit_one(now, item, node, Change::Add(replica))
    }

    pub(crate) fn add_replica(
        &mut self,
        now: Timestamp,
        item: ItemId,
        node: &NodeId,
        replica: Replica,
    ) -> Result<(), EditError> {
        self.edit_one(now, item, node, Change::Add(replica))
    }

    pub(crate) fn remove_replica(
        &mut self,
        now: Timestamp,
        item: ItemId,
        node: &NodeId,
    ) -> Result<(), EditError> {
        self.edit_one(now, item, node, Change::Remove)
    }

    /// Edits the Replica of `item` on `node`, by removing it and adding it
    /// again, in one edit.
    pub(crate) fn update_replica(
        &mut self,
        now: Timestamp,
        item: ItemId,
        node: &NodeId,
        edit: impl FnOnce(&mut Replica),
    ) -> Result<(), EditError> {
        let mut replica = self
            .config()
            .items
            .get(&item)
            .and_then(|entry| entry.replicas.get(node))
            .cloned()
            .ok_or_else(|| EditError::UnknownReplica {
                item,
                node: node.clone(),
            })?;
        edit(&mut replica);
        let edit = |change| Edit {
            item,
            node: node.clone(),
            change,
        };
        self.apply(now, &[edit(Change::Remove), edit(Change::Add(replica))])
    }

    /// Edits every Replica of `item` alike, in one edit.
    pub(crate) fn update_item(
        &mut self,
        now: Timestamp,
        item: ItemId,
        edit: impl Fn(&mut Replica),
    ) -> Result<(), EditError> {
        let replicas = self
            .config()
            .items
            .remove(&item)
            .map(|entry| entry.replicas)
            .unwrap_or_default();
        let edits: Vec<Edit> = replicas
            .into_iter()
            .flat_map(|(node, mut replica)| {
                edit(&mut replica);
                [
                    Edit {
                        item,
                        node: node.clone(),
                        change: Change::Remove,
                    },
                    Edit {
                        item,
                        node,
                        change: Change::Add(replica),
                    },
                ]
            })
            .collect();
        self.apply(now, &edits)
    }

    pub(crate) fn untrack(&mut self, now: Timestamp, item: ItemId) -> Result<(), EditError> {
        let edits: Vec<Edit> = self
            .replica_nodes(item)
            .into_iter()
            .map(|node| Edit {
                item,
                node,
                change: Change::Remove,
            })
            .collect();
        self.apply(now, &edits)
    }
}

#[cfg(test)]
mod tests;
