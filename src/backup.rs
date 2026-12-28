//! Backups: restic snapshots of paths on a Node, kept in restic repositories
//! on the Nodes it names, apart from Items and Syncthing (ADR-0008).
//!
//! A Backup's source Node runs restic on its schedule ([`run`]); a Node
//! named as a destination serves an append-only restic REST server for it
//! ([`receiver`]), so a source can add snapshots but not delete them, and
//! deletes those the Backup's retention doesn't keep ([`retention`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use serde::{Deserialize, Serialize};
use tokio::task::{AbortHandle, JoinSet};

use crate::config::ConfigDb;
use crate::couchdb;
use crate::database::DatabaseName;
use crate::hlc::Timestamp;
use crate::model::{AbsPath, NodeId, UnknownFields};
use crate::tailscale::LocalApi;

pub mod dump;
pub mod receiver;
pub mod retention;
pub mod run;
pub mod schedule;
pub mod sqlite;

/// The port Nodes serve the repositories they receive Backups in on,
/// unless configured otherwise. Every Node must use the same one.
pub const DEFAULT_PORT: u16 = 7131;

/// The file in each repository that a receiver serves, which marks it for
/// snapshots to leave out, so that no Node backs up the repositories it
/// keeps, whether or not any Backup still sends there.
pub const REPOSITORY_MARKER: &str = ".heighliner-repository";

/// How often this Node's Backups are checked for being due.
const RUN_CHECK_EVERY: Duration = Duration::from_secs(60);

/// How often the directories this Node receives Backups in are checked,
/// for new Backups that send there and for REST servers to start again.
const RECEIVE_CHECK_EVERY: Duration = Duration::from_secs(15);

/// How often the repositories this Node keeps are checked for retention
/// being due.
const RETENTION_CHECK_EVERY: Duration = Duration::from_secs(60);

/// How long retention waits to pull another Node's records before it
/// starts without them.
const FIRST_PULL_WAIT: Duration = Duration::from_secs(10 * 60);

/// How this Node's part in Backups goes, as the Node protocol gives it to
/// other Nodes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupStates {
    /// How each of this Node's Backups last went at each destination.
    #[serde(default)]
    pub runs: BTreeMap<BackupName, run::Runs>,
    /// Why this Node can't tell when some of its Backups are due.
    #[serde(default)]
    pub unscheduled: BTreeMap<BackupName, String>,
    /// How retention was last applied in each repository this Node keeps,
    /// by its path.
    #[serde(default)]
    pub retention: BTreeMap<AbsPath, retention::RetentionRun>,
}

/// This Node's part in Backups: taking its own Backups' snapshots, and
/// receiving those of the Backups that name it, its own included.
pub struct Backups {
    /// The port receivers serve repositories on.
    pub port: u16,
    runner: run::Runner,
    receiver: Arc<receiver::Receiver>,
    retention: retention::Retention,
    /// Why this Node can't tell when some of its Backups are due.
    unscheduled: Mutex<BTreeMap<BackupName, String>>,
    /// Whether this Node has pulled another Node's records, so that it
    /// knows a `keep` changed while it was down.
    pulled: tokio::sync::watch::Sender<bool>,
    /// Signalled when Backup declarations change, so receivers and retention
    /// recheck right away rather than waiting for their next tick.
    config_changed: tokio::sync::watch::Sender<()>,
}

impl Backups {
    /// Backups keeping their state, and their REST servers' sockets, in
    /// `state_dir`, sending to receivers on `port`, with the repositories'
    /// password in `password_file`; without one, this Node only receives.
    /// Backups dump their Databases from `couchdb`, if this Node runs one.
    pub fn open(
        state_dir: &Path,
        port: u16,
        password_file: Option<PathBuf>,
        couchdb: Option<couchdb::Client>,
    ) -> io::Result<Self> {
        Ok(Self {
            port,
            runner: run::Runner::open(state_dir, password_file.clone(), port)?
                .with_couchdb(couchdb),
            receiver: Arc::new(receiver::Receiver::new(state_dir.to_owned())),
            retention: retention::Retention::open(state_dir, password_file)?,
            unscheduled: Mutex::default(),
            pulled: tokio::sync::watch::Sender::new(false),
            config_changed: tokio::sync::watch::Sender::new(()),
        })
    }

    /// Says that this Node has pulled another Node's records.
    pub fn pulled(&self) {
        self.pulled.send_replace(true);
    }

    /// Signals that Backup declarations may have changed, waking receivers
    /// and retention without waiting for their next tick.
    pub fn config_changed(&self) {
        self.config_changed.send_replace(());
    }

    #[cfg(test)]
    pub(crate) fn subscribe_config_changed(&self) -> tokio::sync::watch::Receiver<()> {
        self.config_changed.subscribe()
    }

    /// How this Node's part in Backups goes.
    pub fn states(&self) -> BackupStates {
        BackupStates {
            runs: self.runner.last_runs(),
            unscheduled: self.unscheduled.lock().unwrap().clone(),
            retention: self.retention.runs(),
        }
    }

    /// Serves the repositories this Node receives, to the Nodes that send
    /// to them.
    pub fn router(&self) -> Router {
        receiver::router(self.receiver.clone())
    }

    /// Takes this Node's Backups' snapshots as they come due, until
    /// dropped. Each Backup runs on its own, so a slow one holds up no
    /// other, and only once at a time; a run whose Backup is changed or
    /// removed is stopped.
    pub async fn run<T: LocalApi>(self: Arc<Self>, api: &T, db: &Mutex<ConfigDb>) {
        let mut checks = tokio::time::interval(RUN_CHECK_EVERY);
        checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut runs = JoinSet::new();
        // Each running Backup, as it was when its run started.
        let mut running: BTreeMap<tokio::task::Id, (BackupName, Backup, AbortHandle)> =
            BTreeMap::new();
        loop {
            tokio::select! {
                _ = checks.tick() => {}
                Some(done) = runs.join_next_with_id() => {
                    let id = match done {
                        Ok((id, ())) => id,
                        Err(error) => error.id(),
                    };
                    running.remove(&id);
                    continue;
                }
            }
            let (me, config) = {
                let db = db.lock().unwrap();
                (db.node().clone(), db.config())
            };
            let backups = config.backups.get(&me).cloned().unwrap_or_default();
            let databases = Arc::new(config.databases.get(&me).cloned().unwrap_or_default());
            for (name, backup, run) in running.values() {
                if !backups
                    .get(name)
                    .is_some_and(|declared| declared.snapshots_alike(backup))
                {
                    tracing::info!(backup = %name, "stopping a backup's run, since the backup changed");
                    run.abort();
                }
            }
            self.runner.forget_others(&backups, &me);
            self.unscheduled
                .lock()
                .unwrap()
                .retain(|name, _| backups.contains_key(name));
            let mut tailnet = None;
            for (name, backup) in backups {
                if running.values().any(|(running, ..)| *running == name) {
                    continue;
                }
                let due = self.runner.due(&name, &backup, Timestamp::now()).await;
                let destinations = {
                    let mut unscheduled = self.unscheduled.lock().unwrap();
                    match due {
                        Ok(destinations) => {
                            unscheduled.remove(&name);
                            destinations
                        }
                        Err(error) => {
                            // Logged when it first appears.
                            if unscheduled.get(&name) != Some(&error) {
                                tracing::warn!(backup = %name, %error, "can't tell when a backup is due");
                                unscheduled.insert(name.clone(), error);
                            }
                            continue;
                        }
                    }
                };
                if destinations.is_empty() {
                    continue;
                }
                if tailnet.is_none() {
                    match api.status().await {
                        Ok(status) => tailnet = Some(Arc::new(status)),
                        Err(error) => {
                            tracing::warn!(%error, "can't ask Tailscale where backups go; trying again later");
                            break;
                        }
                    }
                }
                let tailnet = tailnet.clone().expect("asked above");
                let (this, me, run_name, run_backup, databases) = (
                    self.clone(),
                    me.clone(),
                    name.clone(),
                    backup.clone(),
                    databases.clone(),
                );
                let run = runs.spawn(async move {
                    this.runner
                        .run(
                            &run_name,
                            &run_backup,
                            &databases,
                            &destinations,
                            &me,
                            &tailnet,
                        )
                        .await;
                });
                running.insert(run.id(), (name, backup, run));
            }
        }
    }

    /// Runs a REST server for each directory Backups send
    /// snapshots to on this Node, until dropped.
    pub async fn receive<T: LocalApi>(&self, api: &T, db: &Mutex<ConfigDb>) {
        let mut checks = tokio::time::interval(RECEIVE_CHECK_EVERY);
        checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut changed = self.config_changed.subscribe();
        loop {
            tokio::select! {
                _ = checks.tick() => {}
                Ok(()) = changed.changed() => {}
            }
            // Destinations name Nodes by machine name, which can change.
            let net = match api.status().await {
                Ok(net) => net,
                Err(error) => {
                    tracing::debug!(%error, "can't ask Tailscale for the Fleet");
                    continue;
                }
            };
            let served = {
                let db = db.lock().unwrap();
                receiver::served(&db.config().on_tailnet(&net), db.node(), &net.me().name)
            };
            self.receiver.serve(served);
        }
    }

    /// Applies Backups' retention in the repositories this Node keeps, as
    /// it comes due, until dropped. It starts once this Node has pulled
    /// another Node's records, so that a `keep` changed while it was down
    /// isn't applied as it was, or after [`FIRST_PULL_WAIT`] if it can
    /// reach none, as when they are all off. It waits while a
    /// Backup's record can't be read, since that Backup's `keep` may keep
    /// more than the last one seen, and it can't be told where it sends.
    pub async fn retain<T: LocalApi>(&self, api: &T, db: &Mutex<ConfigDb>) {
        let mut changed = self.config_changed.subscribe();
        let mut pulled = self.pulled.subscribe();
        let _ = tokio::time::timeout(FIRST_PULL_WAIT, pulled.wait_for(|pulled| *pulled)).await;
        let _ = changed.borrow_and_update();
        let mut checks = tokio::time::interval(RETENTION_CHECK_EVERY);
        checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut waiting = false;
        loop {
            tokio::select! {
                _ = checks.tick() => {}
                Ok(()) = changed.changed() => {}
            }
            let unreadable = db.lock().unwrap().config().has_unreadable_backups();
            if unreadable != waiting {
                waiting = unreadable;
                match waiting {
                    true => tracing::warn!(
                        "a backup's record can't be read; applying no retention until it can"
                    ),
                    false => tracing::info!(
                        "every backup's record can be read; applying retention again"
                    ),
                }
            }
            if waiting {
                continue;
            }
            // Destinations name Nodes by machine name, which can change.
            let net = match api.status().await {
                Ok(net) => net,
                Err(error) => {
                    tracing::debug!(%error, "can't ask Tailscale for the Fleet");
                    continue;
                }
            };
            let declared = || {
                let db = db.lock().unwrap();
                let config = db.config().on_tailnet(&net);
                (!config.has_unreadable_backups())
                    .then(|| receiver::kept(&config, db.node(), &net.me().name))
            };
            self.retention.apply_due(Timestamp::now(), declared).await;
        }
    }
}

/// Removes the directory at `dir`, if there is one.
pub(crate) fn remove_dir(dir: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

/// The tag on every snapshot a Backup takes, naming it, so that a
/// repository can hold several Backups' snapshots, told apart.
pub fn snapshot_tag(name: &BackupName) -> String {
    format!("heighliner-backup={name}")
}

/// A Backup's name, unique among its Node's Backups: lowercase letters,
/// digits, `-`, `_` and `.`, starting with a letter or digit, so that it
/// can stand in a restic tag and a record ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BackupName(String);

impl BackupName {
    pub fn new(name: impl Into<String>) -> Result<Self, String> {
        let name = name.into();
        let fits = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "-_.".contains(c);
        match name.chars().next() {
            Some(first) if first.is_ascii_alphanumeric() && name.chars().all(fits) => {
                Ok(Self(name))
            }
            _ => Err(format!(
                "{name:?} isn't a backup name: use lowercase letters, digits, -, _ and ., starting with a letter or digit"
            )),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for BackupName {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::new(name)
    }
}

impl From<BackupName> for String {
    fn from(name: BackupName) -> Self {
        name.0
    }
}

impl fmt::Display for BackupName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where a Backup's snapshots go: restic repositories under a directory on
/// a Node, named by its machine name, written `node:path`. Each source
/// Node has its own repository there, named by its Node ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Destination {
    pub node: String,
    pub path: AbsPath,
}

impl Destination {
    /// The repository `source`'s snapshots go to, on the destination's
    /// Node.
    pub fn repository(&self, source: &NodeId) -> String {
        repository(&self.path, source)
    }
}

/// The repository of `source` in the directory `dir`.
pub fn repository(dir: &AbsPath, source: &NodeId) -> String {
    match dir.as_str() {
        "/" => format!("/{source}"),
        dir => format!("{dir}/{source}"),
    }
}

impl FromStr for Destination {
    type Err = String;

    fn from_str(destination: &str) -> Result<Self, Self::Err> {
        let (node, path) = destination
            .split_once(':')
            .ok_or_else(|| format!("{destination:?} isn't node:path"))?;
        if node.is_empty()
            || !node
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(format!(
                "{destination:?}: {node:?} isn't a Node's machine name"
            ));
        }
        // As they stand in a URL, so a receiver matches them as written.
        if !path
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "/-_.~".contains(c))
        {
            return Err(format!(
                "{destination:?}: a destination's path can only have letters, digits, /, -, _, . and ~"
            ));
        }
        let path =
            crate::api::replica_path(path).map_err(|error| format!("{destination:?}: {error}"))?;
        Ok(Self {
            node: node.to_owned(),
            path,
        })
    }
}

impl TryFrom<String> for Destination {
    type Error = String;

    fn try_from(destination: String) -> Result<Self, Self::Error> {
        destination.parse()
    }
}

impl From<Destination> for String {
    fn from(destination: Destination) -> Self {
        destination.to_string()
    }
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.node, self.path.as_str())
    }
}

/// The schedule a Backup has unless it gives one.
pub const DEFAULT_SCHEDULE: &str = "daily";

/// How many snapshots of a level to keep: a number, or all of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "CountForm", into = "CountForm")]
pub enum Count {
    Last(std::num::NonZeroU32),
    Forever,
}

/// A [`Count`] as written: a number, or `"forever"`.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum CountForm {
    Number(i64),
    Word(String),
}

impl TryFrom<CountForm> for Count {
    type Error = String;

    fn try_from(form: CountForm) -> Result<Self, Self::Error> {
        let fix = "give a number of snapshots, or \"forever\" to keep all; leave a level out to keep none of it";
        match form {
            CountForm::Number(n) => u32::try_from(n)
                .ok()
                .and_then(std::num::NonZeroU32::new)
                .map(Self::Last)
                .ok_or_else(|| format!("{n} isn't a count: {fix}")),
            CountForm::Word(word) if word == "forever" => Ok(Self::Forever),
            CountForm::Word(word) => Err(format!("{word:?} isn't a count: {fix}")),
        }
    }
}

impl From<Count> for CountForm {
    fn from(count: Count) -> Self {
        match count {
            Count::Last(n) => Self::Number(n.get().into()),
            Count::Forever => Self::Word("forever".to_owned()),
        }
    }
}

/// Which of a Backup's snapshots its receivers keep, as restic's
/// `forget --keep-*` options: for each level, the latest snapshot of each
/// of that many hours, days and so on that have one. A snapshot any level
/// keeps is kept.
// A level this version doesn't know is refused, not ignored: a receiver
// ignoring it would delete what it keeps.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Keep {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<Count>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hourly: Option<Count>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily: Option<Count>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weekly: Option<Count>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monthly: Option<Count>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yearly: Option<Count>,
}

impl Default for Keep {
    /// 30 daily and 12 monthly snapshots.
    fn default() -> Self {
        let count = |n| Some(Count::Last(std::num::NonZeroU32::new(n).expect("not 0")));
        Self {
            last: None,
            hourly: None,
            daily: count(30),
            weekly: None,
            monthly: count(12),
            yearly: None,
        }
    }
}

impl Keep {
    /// Each level kept, by its name, as restic's `--keep-<name>` option
    /// takes it.
    pub fn levels(&self) -> Vec<(&'static str, Count)> {
        [
            ("last", self.last),
            ("hourly", self.hourly),
            ("daily", self.daily),
            ("weekly", self.weekly),
            ("monthly", self.monthly),
            ("yearly", self.yearly),
        ]
        .into_iter()
        .filter_map(|(level, count)| Some((level, count?)))
        .collect()
    }

    /// restic's `forget` options for it.
    pub fn options(&self) -> Vec<String> {
        self.levels()
            .into_iter()
            .flat_map(|(level, count)| {
                let count = match count {
                    Count::Last(n) => n.to_string(),
                    Count::Forever => "unlimited".to_owned(),
                };
                [format!("--keep-{level}"), count]
            })
            .collect()
    }
}

impl fmt::Display for Keep {
    /// As "the last 3, 30 daily, all yearly".
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let levels: Vec<String> = self
            .levels()
            .into_iter()
            .map(|level| match level {
                ("last", Count::Last(n)) => format!("the last {n}"),
                ("last", Count::Forever) => "all".to_owned(),
                (level, Count::Last(n)) => format!("{n} {level}"),
                (level, Count::Forever) => format!("all {level}"),
            })
            .collect();
        f.write_str(&levels.join(", "))
    }
}

/// What a Backup snapshots, where to, and when.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backup {
    pub paths: Vec<AbsPath>,
    /// restic exclude patterns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excludes: Vec<String>,
    /// A command, by absolute path or by name in the daemon's `PATH`, to
    /// run before a run's snapshots, for example to dump a database that
    /// isn't SQLite into a path the Backup includes. If it fails, that run
    /// takes no snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook: Option<String>,
    /// SQLite databases, as glob patterns of absolute paths, copied with
    /// SQLite's online backup after the hook, so that each snapshot takes
    /// a copy of each as it was at one moment in place of its live files.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sqlite: Vec<AbsPath>,
    /// This Node's Databases, by their local names, each dumped from its
    /// local CouchDB after the SQLite copies ([`dump`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub databases: Vec<DatabaseName>,
    pub destinations: Vec<Destination>,
    /// When to take a snapshot, as a systemd calendar event.
    #[serde(default = "default_schedule")]
    pub schedule: String,
    /// Which snapshots its receivers keep.
    #[serde(default)]
    pub keep: Keep,
    #[serde(flatten)]
    unknown_fields: UnknownFields,
}

fn default_schedule() -> String {
    DEFAULT_SCHEDULE.to_owned()
}

impl Backup {
    /// A Backup of `paths` to `destinations` on the default schedule.
    pub fn new(paths: Vec<AbsPath>, destinations: Vec<Destination>) -> Self {
        Self {
            paths,
            excludes: Vec::new(),
            hook: None,
            sqlite: Vec::new(),
            databases: Vec::new(),
            destinations,
            schedule: default_schedule(),
            keep: Keep::default(),
            unknown_fields: UnknownFields::new(),
        }
    }

    /// Whether it takes the same snapshots as `other`, whatever each
    /// keeps, which only receivers use.
    pub fn snapshots_alike(&self, other: &Backup) -> bool {
        let keep = |backup: &Backup| Backup {
            keep: Keep::default(),
            ..backup.clone()
        };
        keep(self) == keep(other)
    }

    /// Why the Backup can't be run as it stands, if it can't.
    pub fn check(&self) -> Result<(), String> {
        if self.paths.is_empty() && self.databases.is_empty() {
            return Err("paths: it needs at least one, or a database".into());
        }
        if self.destinations.is_empty() {
            return Err("destinations: it needs at least one".into());
        }
        let mut named = BTreeSet::new();
        if let Some(twice) = self
            .destinations
            .iter()
            .find(|destination| !named.insert(*destination))
        {
            return Err(format!("destinations: {twice} is named twice"));
        }
        let mut named = BTreeSet::new();
        if let Some(twice) = self.databases.iter().find(|name| !named.insert(*name)) {
            return Err(format!("databases: {twice} is named twice"));
        }
        if let Some(exclude) = self
            .excludes
            .iter()
            .find(|exclude| exclude.trim().is_empty() || exclude.contains(['\n', '\0']))
        {
            return Err(format!("excludes: {exclude:?} isn't a pattern"));
        }
        if let Some(hook) = &self.hook
            && (hook.trim().is_empty() || hook.contains('\0'))
        {
            return Err(format!("hook: {hook:?} isn't a command"));
        }
        for pattern in &self.sqlite {
            sqlite::names(pattern.as_str()).map_err(|why| format!("sqlite: {pattern} {why}"))?;
        }
        if self.schedule.trim().is_empty() {
            return Err("schedule: it can't be blank".into());
        }
        if self.keep.levels().is_empty() {
            return Err(
                "keep: it needs at least one level; to keep every snapshot, give last = \"forever\""
                    .into(),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
