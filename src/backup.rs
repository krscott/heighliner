//! Backups: restic snapshots of paths on a Node, kept in restic repositories
//! on the Nodes it names, apart from Items and Syncthing (ADR-0008).
//!
//! A Backup's source Node runs restic on its schedule ([`run`]); a Node
//! named as a destination serves an append-only restic REST server for it
//! ([`receiver`]), so a source can add snapshots but not delete them.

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
use crate::hlc::Timestamp;
use crate::model::{AbsPath, NodeId, UnknownFields};
use crate::tailscale::LocalApi;

pub mod receiver;
pub mod run;
pub mod schedule;

/// The port Nodes serve the repositories they receive Backups in on,
/// unless configured otherwise. Every Node must use the same one.
pub const DEFAULT_PORT: u16 = 7131;

/// How often this Node's Backups are checked for being due.
const RUN_CHECK_EVERY: Duration = Duration::from_secs(60);

/// How often the directories this Node receives Backups in are checked,
/// for new Backups that send there and for REST servers to start again.
const RECEIVE_CHECK_EVERY: Duration = Duration::from_secs(15);

/// This Node's part in Backups: taking its own Backups' snapshots, and
/// receiving those of the Backups that name it, its own included.
pub struct Backups {
    /// The port receivers serve repositories on.
    pub port: u16,
    runner: run::Runner,
    receiver: Arc<receiver::Receiver>,
}

impl Backups {
    /// Backups keeping their state, and their REST servers' sockets, in
    /// `state_dir`, sending to receivers on `port`, with the repositories'
    /// password in `password_file`; without one, this Node only receives.
    pub fn open(state_dir: &Path, port: u16, password_file: Option<PathBuf>) -> io::Result<Self> {
        Ok(Self {
            port,
            runner: run::Runner::open(state_dir, password_file, port)?,
            receiver: Arc::new(receiver::Receiver::new(state_dir.to_owned())),
        })
    }

    /// Serves the repositories this Node receives, to the Nodes that send
    /// to them.
    pub fn router(&self) -> Router {
        receiver::router(self.receiver.clone())
    }

    /// Takes this Node's Backups' snapshots as they come due, until
    /// dropped. Each Backup runs on its own, so a slow one holds up no
    /// other, and only once at a time; a run whose Backup is changed or
    /// removed is stopped. A departed Node takes none.
    pub async fn run<T: LocalApi>(self: Arc<Self>, api: &T, db: &Mutex<ConfigDb>) {
        let mut checks = tokio::time::interval(RUN_CHECK_EVERY);
        checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut runs = JoinSet::new();
        // Each running Backup, as it was when its run started.
        let mut running: BTreeMap<tokio::task::Id, (BackupName, Backup, AbortHandle)> =
            BTreeMap::new();
        // Each Backup's schedule's error, logged when it first appears.
        let mut invalid: BTreeMap<BackupName, String> = BTreeMap::new();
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
            let backups = match config.departed.contains(&me) {
                true => BTreeMap::new(),
                false => config.backups.get(&me).cloned().unwrap_or_default(),
            };
            for (name, backup, run) in running.values() {
                if backups.get(name) != Some(backup) {
                    tracing::info!(backup = %name, "stopping a backup's run, since the backup changed");
                    run.abort();
                }
            }
            self.runner.forget_others(&backups, &me);
            invalid.retain(|name, _| backups.contains_key(name));
            let mut tailnet = None;
            for (name, backup) in backups {
                if running.values().any(|(running, ..)| *running == name) {
                    continue;
                }
                let destinations = match self.runner.due(&name, &backup, Timestamp::now()).await {
                    Ok(destinations) => destinations,
                    Err(error) => {
                        if invalid.get(&name) != Some(&error) {
                            tracing::warn!(backup = %name, %error, "can't tell when a backup is due");
                            invalid.insert(name.clone(), error);
                        }
                        continue;
                    }
                };
                invalid.remove(&name);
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
                let excluded = repositories_on(&config, &tailnet.me().name);
                let (this, me, run_name, run_backup) =
                    (self.clone(), me.clone(), name.clone(), backup.clone());
                let run = runs.spawn(async move {
                    this.runner
                        .run(
                            &run_name,
                            &run_backup,
                            &destinations,
                            &me,
                            &tailnet,
                            &excluded,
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
        loop {
            checks.tick().await;
            // Destinations name Nodes by machine name, which can change.
            let me = match api.this_device().await {
                Ok(me) => me,
                Err(error) => {
                    tracing::debug!(%error, "can't ask Tailscale this Node's name");
                    continue;
                }
            };
            let served = {
                let db = db.lock().unwrap();
                receiver::served(&db.config(), db.node(), &me.name)
            };
            // Off the runtime's threads, since a hung disk hangs a look at
            // its directory.
            let receiver = self.receiver.clone();
            let _ = tokio::task::spawn_blocking(move || receiver.serve(served)).await;
        }
    }
}

/// The repositories on the Node named `name`, which its snapshots leave
/// out: every Node's that sends there, departed Nodes' included, since
/// their repositories stay.
fn repositories_on(config: &crate::config::Config, name: &str) -> Vec<AbsPath> {
    let repositories: BTreeSet<AbsPath> = config
        .backups
        .iter()
        .flat_map(|(source, backups)| {
            backups
                .values()
                .flat_map(|backup| &backup.destinations)
                .filter(|destination| destination.node == name)
                .filter_map(move |destination| AbsPath::new(destination.repository(source)).ok())
        })
        .collect();
    repositories.into_iter().collect()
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

/// What a Backup snapshots, where to, and when.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backup {
    pub paths: Vec<AbsPath>,
    /// restic exclude patterns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excludes: Vec<String>,
    /// A command, by absolute path or by name in the daemon's `PATH`, to
    /// run before each snapshot, for example to write a database's backup
    /// copy into a path the Backup includes. If it fails, that run takes
    /// no snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook: Option<String>,
    pub destinations: Vec<Destination>,
    /// When to take a snapshot, as a systemd calendar event.
    #[serde(default = "default_schedule")]
    pub schedule: String,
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
            destinations,
            schedule: default_schedule(),
            unknown_fields: UnknownFields::new(),
        }
    }

    /// Why the Backup can't be run as it stands, if it can't.
    pub fn check(&self) -> Result<(), String> {
        if self.paths.is_empty() {
            return Err("paths: it needs at least one".into());
        }
        if self.destinations.is_empty() {
            return Err("destinations: it needs at least one".into());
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
        if self.schedule.trim().is_empty() {
            return Err("schedule: it can't be blank".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
