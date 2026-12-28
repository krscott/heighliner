//! Syncing this Node's Cloud Folders on their schedules, with rclone's
//! two-way sync, bisync.
//!
//! bisync compares each side with the listings it made of them at the last
//! sync, so it knows a deleted file from a new one. Without listings there
//! is nothing to compare with: a first sync makes the local directory like
//! the cloud's folder, and one whose listings were lost, or that excludes
//! other files than before, copies what either side lacks.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::watch;

use super::login::Options;
use super::rclone::{Client, Error};
use super::{CloudFolder, CloudName, CloudState, CloudStates, Trouble, TroubleKind};
use crate::atomic;
use crate::config::ConfigDb;
use crate::hlc::Timestamp;

/// How often Cloud Folders are checked for being due.
const CHECK_EVERY: Duration = Duration::from_secs(60);

/// How often the service's own documents are counted, which takes listing
/// the whole folder once more.
const COUNT_EVERY: Duration = Duration::from_secs(24 * 60 * 60);

/// The percentage of a side's files whose deletion a sync doesn't pass on
/// unasked.
const MAX_DELETE: u32 = 10;

/// What rclone names a file it hasn't finished writing.
const PARTIAL_SUFFIX: &str = ".hl-partial";

/// How many conflicting files a state names.
const NAMED_CONFLICTS: usize = 20;

/// How to have a Node sync Cloud Folders.
const ENABLE_CLOUDS: &str =
    "run the daemon with --rclone-socket (services.heighliner.cloud.enable on NixOS)";

/// What a user asked of a Cloud Folder.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ask {
    /// To sync now.
    Sync,
    /// To sync now, however much that deletes or changes.
    Approve,
}

/// What this Node remembers of a Cloud Folder.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Kept {
    #[serde(default)]
    state: CloudState,
    /// The folder as declared at the latest try, and when that ended.
    #[serde(default)]
    tried: Option<(CloudFolder, Timestamp)>,
    /// The folder as declared when both sides were last made the same,
    /// unless they were empty, of which bisync can't tell a later deletion.
    #[serde(default)]
    synced: Option<CloudFolder>,
    /// When its documents were last counted.
    #[serde(default)]
    counted: Option<Timestamp>,
    #[serde(skip)]
    asked: Option<Ask>,
}

/// Why a sync didn't finish.
#[derive(Debug, PartialEq, Eq)]
enum Failure {
    /// The folder's declaration changed.
    Stopped,
    Trouble(TroubleKind, String),
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        let text = error.to_string();
        match error {
            Error::Stopped => Self::Stopped,
            Error::Rclone(_) => explain(&text),
            Error::Unreachable(_) => failed(text),
        }
    }
}

fn failed(message: impl Into<String>) -> Failure {
    Failure::Trouble(TroubleKind::Failed, message.into())
}

/// What rclone's `error` means for the user.
fn explain(error: &str) -> Failure {
    let has = |text: &str| error.contains(text);
    if has("too many deletes") {
        // As in "too many deletes (>10%, 14 of 20) on Path2", the path that
        // is missing them.
        let count = error
            .split_once("%, ")
            .and_then(|(_, rest)| rest.split_once(')'))
            .map_or("many", |(count, _)| count);
        let (gone, from) = if has(" on Path2") {
            ("here", "the cloud")
        } else {
            ("from the cloud", "this Node")
        };
        return Failure::Trouble(
            TroubleKind::Approval,
            format!("{count} files are gone {gone}, and syncing would delete them from {from} too"),
        );
    }
    if has("all files were changed") {
        return Failure::Trouble(
            TroubleKind::Approval,
            "every file on one side changed, and syncing would replace those on the other".into(),
        );
    }
    let login = [
        "invalid_grant",
        "invalid_client",
        "unauthorized_client",
        "empty token found",
        "Error 401",
        "didn't find section in config file",
    ];
    if login.iter().any(|sign| has(sign)) {
        return Failure::Trouble(
            TroubleKind::Login,
            format!("the login no longer works: {error}"),
        );
    }
    failed(error)
}

/// This Node's Cloud Folders.
pub struct Clouds {
    /// None if this Node isn't set up to sync them.
    rclone: Option<Client>,
    /// Holds each folder's listings and displaced files.
    dir: PathBuf,
    state_file: PathBuf,
    kept: Mutex<BTreeMap<CloudName, Kept>>,
    /// How long displaced files are kept.
    retention: Duration,
    /// Signalled when a declaration or a state may have changed.
    changes: Arc<watch::Sender<()>>,
    /// Held while changing a login or stopping rclone's leftover jobs,
    /// which would otherwise stop the change.
    calls: tokio::sync::Mutex<()>,
}

impl Clouds {
    /// Cloud Folders synced by the rclone at `socket`, if any, keeping their
    /// state in `state_dir`, and files they displace for `retention`.
    pub fn open(
        state_dir: &Path,
        socket: Option<PathBuf>,
        retention: Duration,
        changes: Arc<watch::Sender<()>>,
    ) -> io::Result<Self> {
        let state_file = state_dir.join("clouds.json");
        let mut kept: BTreeMap<CloudName, Kept> = match fs::read(&state_file) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| {
                // Starting afresh would undo changes made here since.
                io::Error::other(format!("{}: {error}", state_file.display()))
            })?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => return Err(error),
        };
        for kept in kept.values_mut() {
            kept.state.syncing_since = None;
        }
        Ok(Self {
            rclone: socket.map(Client::new),
            dir: state_dir.join("cloud"),
            state_file,
            kept: Mutex::new(kept),
            retention,
            changes,
            calls: tokio::sync::Mutex::default(),
        })
    }

    /// How each Cloud Folder goes.
    pub fn states(&self) -> CloudStates {
        let kept = self.kept.lock().unwrap();
        kept.iter()
            .map(|(name, kept)| (name.clone(), kept.state.clone()))
            .collect()
    }

    /// Has `name` synced as soon as may be.
    pub fn ask(&self, name: &CloudName, ask: Ask) {
        {
            let mut kept = self.kept.lock().unwrap();
            let kept = kept.entry(name.clone()).or_default();
            kept.asked = kept.asked.max(Some(ask));
        }
        self.changes.send_replace(());
    }

    /// Keeps `login`, rclone's options for the Cloud Folder `name`, and has
    /// it synced.
    pub async fn login(&self, name: &CloudName, mut login: Options) -> Result<(), Error> {
        let Some(rclone) = &self.rclone else {
            return Err(Error::Unreachable(ENABLE_CLOUDS.into()));
        };
        let service = login.remove("type").unwrap_or_default();
        // rclone would otherwise log in again, or ask whether to.
        for question in ["config_refresh_token", "config_change_team_drive"] {
            login.insert(question.into(), "false".into());
        }
        {
            let _calls = self.calls.lock().await;
            let create = json!({
                "name": name,
                "type": service,
                "parameters": login,
                "opt": { "nonInteractive": true, "noObscure": true },
            });
            rclone.call("config/create", &create).await?;
            // It keeps using the old login otherwise.
            rclone.call("fscache/clear", &json!({})).await?;
        }
        self.ask(name, Ask::Sync);
        Ok(())
    }

    /// Changes what is kept of `name`, saves it and shows it.
    fn update(&self, name: &CloudName, change: impl FnOnce(&mut Kept)) {
        change(self.kept.lock().unwrap().entry(name.clone()).or_default());
        self.save();
    }

    fn save(&self) {
        let bytes = serde_json::to_vec_pretty(&*self.kept.lock().unwrap()).expect("plain data");
        if let Err(error) = atomic::write(&self.state_file, &bytes, 0o600) {
            tracing::error!(%error, path = %self.state_file.display(), "can't save how cloud folders went");
        }
        self.changes.send_replace(());
    }

    /// Syncs each Cloud Folder this Node declares when it is due, until
    /// dropped. One at a time, since bisync mixes up what several runs in
    /// one rclone log.
    pub async fn run(&self, db: &Mutex<ConfigDb>) {
        let mut changed = self.changes.subscribe();
        loop {
            changed.borrow_and_update();
            let clouds = declared(db);
            let due = match &self.rclone {
                Some(rclone) => {
                    self.forget_others(rclone, &clouds).await;
                    self.expire_displaced();
                    self.due(&clouds, Timestamp::now()).map(|due| (rclone, due))
                }
                None => {
                    self.disabled(&clouds);
                    None
                }
            };
            let Some((rclone, (name, cloud))) = due else {
                tokio::select! {
                    () = tokio::time::sleep(CHECK_EVERY) => {}
                    Ok(()) = changed.changed() => {}
                }
                continue;
            };
            let (stop, mut stopped) = watch::channel(false);
            let run = self.try_sync(rclone, name, cloud, &mut stopped);
            tokio::pin!(run);
            loop {
                tokio::select! {
                    () = &mut run => break,
                    Ok(()) = changed.changed() => {
                        if declared(db).get(name) != Some(cloud) {
                            stop.send_replace(true);
                        }
                    }
                }
            }
        }
    }

    /// Says that `clouds` aren't synced, since this Node isn't set up to.
    fn disabled(&self, clouds: &BTreeMap<CloudName, CloudFolder>) {
        let said = |kept: &Kept| {
            let trouble = kept.state.trouble.as_ref();
            trouble.is_some_and(|trouble| trouble.kind == TroubleKind::Disabled)
        };
        let unsaid = {
            let mut kept = self.kept.lock().unwrap();
            let before = kept.len();
            kept.retain(|name, _| clouds.contains_key(name));
            before != kept.len() || clouds.keys().any(|name| !kept.get(name).is_some_and(said))
        };
        if !unsaid {
            return;
        }
        for name in clouds.keys() {
            self.update(name, |kept| {
                kept.asked = None;
                kept.state.trouble = Some(Trouble {
                    kind: TroubleKind::Disabled,
                    message: format!(
                        "this Node isn't set up to sync Cloud Folders; {ENABLE_CLOUDS}"
                    ),
                    since: Timestamp::now(),
                });
            });
        }
    }

    /// Drops the logins and listings of Cloud Folders that aren't among
    /// `clouds`. Their displaced files stay until they expire.
    async fn forget_others(&self, rclone: &Client, clouds: &BTreeMap<CloudName, CloudFolder>) {
        let others: Vec<CloudName> = {
            let kept = self.kept.lock().unwrap();
            kept.keys()
                .filter(|name| !clouds.contains_key(name))
                .cloned()
                .collect()
        };
        for name in others {
            let forgotten = async {
                let _calls = self.calls.lock().await;
                rclone
                    .call("config/delete", &json!({ "name": name }))
                    .await
                    .map_err(|error| error.to_string())?;
                let listings = self.listings(&name);
                crate::backup::remove_dir(&listings).map_err(|error| error.to_string())?;
                // Unless it still holds displaced files.
                let _ = listings.parent().map(fs::remove_dir);
                Ok::<_, String>(())
            };
            match forgotten.await {
                Ok(()) => {
                    self.kept.lock().unwrap().remove(&name);
                    self.save();
                    tracing::info!(cloud = %name, "forgot a cloud folder's login, since it is no longer declared");
                }
                Err(error) => {
                    tracing::warn!(cloud = %name, %error, "can't forget a cloud folder; trying again later");
                }
            }
        }
    }

    /// The Cloud Folder of `clouds` to sync first at `now`, if any is due:
    /// one that was asked for, or else that was tried the longest ago.
    fn due<'a>(
        &self,
        clouds: &'a BTreeMap<CloudName, CloudFolder>,
        now: Timestamp,
    ) -> Option<(&'a CloudName, &'a CloudFolder)> {
        let all = self.kept.lock().unwrap();
        clouds
            .iter()
            .filter(|(_, cloud)| !cloud.paused)
            .filter_map(|(name, cloud)| {
                let kept = all.get(name);
                let asked = kept.is_some_and(|kept| kept.asked.is_some());
                let tried = kept
                    .and_then(|kept| kept.tried.as_ref())
                    .filter(|(tried, _)| tried == cloud)
                    .map(|(_, at)| *at);
                let every = Duration::from_secs(60 * u64::from(cloud.every_minutes.get()));
                // A clock set back mustn't put it off.
                let due = tried.is_none_or(|at| now < at || now >= at.saturating_add(every));
                (asked || due).then_some(((!asked, tried), (name, cloud)))
            })
            .min_by_key(|(order, _)| *order)
            .map(|(_, cloud)| cloud)
    }

    fn listings(&self, name: &CloudName) -> PathBuf {
        self.dir.join(name.as_str()).join("listings")
    }

    fn displaced(&self, name: &CloudName) -> PathBuf {
        self.dir.join(name.as_str()).join("displaced")
    }

    /// Deletes files whose Retention Window has passed.
    fn expire_displaced(&self) {
        for cloud in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
            let displaced = cloud.path().join("displaced");
            for run in fs::read_dir(displaced).into_iter().flatten().flatten() {
                let age = run
                    .metadata()
                    .and_then(|metadata| metadata.modified())
                    .ok()
                    .and_then(|at| at.elapsed().ok());
                if age.is_some_and(|age| age > self.retention)
                    && let Err(error) = fs::remove_dir_all(run.path())
                {
                    tracing::warn!(%error, path = %run.path().display(), "can't delete expired files of a cloud folder");
                }
            }
        }
    }

    /// Syncs `cloud` and keeps how that went.
    async fn try_sync(
        &self,
        rclone: &Client,
        name: &CloudName,
        cloud: &CloudFolder,
        stop: &mut watch::Receiver<bool>,
    ) {
        let started = Timestamp::now();
        let mut before = Kept::default();
        self.update(name, |kept| {
            before = kept.clone();
            kept.asked = None;
            kept.state.syncing_since = Some(started);
        });
        let result = self.sync(rclone, name, cloud, &before, started, stop).await;
        let ended = Timestamp::now();
        let path = PathBuf::from(cloud.path.as_str());
        let (conflicts, conflicting) =
            tokio::task::spawn_blocking(move || conflicts(&path, NAMED_CONFLICTS))
                .await
                .expect("doesn't panic");
        let displaced = self.displaced(name);
        let displaced = fs::read_dir(&displaced)
            .is_ok_and(|mut runs| runs.next().is_some())
            .then(|| displaced.display().to_string());
        self.update(name, |kept| {
            kept.state.syncing_since = None;
            kept.state.conflicts = conflicts;
            kept.state.conflicting = conflicting;
            kept.state.displaced = displaced;
            match result {
                Ok(empty) => {
                    if kept.state.trouble.take().is_some() || kept.state.synced_at.is_none() {
                        tracing::info!(cloud = %name, "synced a cloud folder");
                    }
                    kept.state.synced_at = Some(ended);
                    kept.synced = (!empty).then(|| cloud.clone());
                    kept.tried = Some((cloud.clone(), ended));
                }
                // What replaced it, if anything, is due now.
                Err(Failure::Stopped) => {}
                Err(Failure::Trouble(kind, message)) => {
                    let last = kept.state.trouble.take();
                    if last.as_ref().map(|last| &last.message) != Some(&message) {
                        tracing::warn!(cloud = %name, error = %message, "can't sync a cloud folder");
                    }
                    kept.state.trouble = Some(Trouble {
                        kind,
                        message,
                        since: last.map_or(ended, |last| last.since),
                    });
                    kept.tried = Some((cloud.clone(), ended));
                }
            }
        });
        let synced = self
            .states()
            .get(name)
            .is_some_and(|state| state.trouble.is_none());
        if synced && !*stop.borrow() {
            self.count_documents(rclone, name, cloud, before.counted, stop)
                .await;
        }
    }

    /// Makes both sides of `cloud` the same, and returns whether they are
    /// empty.
    async fn sync(
        &self,
        rclone: &Client,
        name: &CloudName,
        cloud: &CloudFolder,
        kept: &Kept,
        started: Timestamp,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<bool, Failure> {
        let listings = self.listings(name);
        {
            // Such as one a daemon that has since stopped left running.
            let _calls = self.calls.lock().await;
            rclone.stop_all().await?;
        }
        let login = rclone.call("config/get", &json!({ "name": name })).await?;
        if login["type"] != cloud.service.as_str() {
            let message = format!("nobody has logged in to {} on this Node", cloud.service);
            return Err(Failure::Trouble(TroubleKind::Login, message));
        }

        let remote = remote(name, cloud, "");
        let path = cloud.path.as_str();
        let displaced = self.displaced(name).join(started.to_string());
        let mut excludes = cloud.excludes.clone();
        excludes.push(format!("*{PARTIAL_SUFFIX}"));
        let filter = json!({ "ExcludeRule": excludes });
        let synced = kept.synced.as_ref().filter(|synced| {
            (&synced.service, &synced.folder, &synced.path)
                == (&cloud.service, &cloud.folder, &cloud.path)
        });
        let compare = if let Some(synced) = synced {
            if !fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_some()) {
                return Err(failed(format!(
                    "{path} is missing or empty, so it isn't synced; is its disk there? If you emptied it yourself, put any file in it to go on"
                )));
            }
            restore_listings(&listings)
                .map_err(|error| failed(format!("{}: {error}", listings.display())))?
                && synced.excludes == cloud.excludes
        } else {
            crate::backup::remove_dir(&listings)
                .and_then(|()| fs::create_dir_all(&listings))
                .map_err(|error| failed(format!("{}: {error}", listings.display())))?;
            // Its parent has to be there, as a disk that isn't mounted
            // doesn't have it.
            if let Err(error) = fs::create_dir(path)
                && error.kind() != io::ErrorKind::AlreadyExists
            {
                return Err(failed(format!("can't make {path}: {error}")));
            }
            let list = json!({
                "fs": remote,
                "remote": "",
                "opt": { "noModTime": true, "noMimeType": true },
            });
            let list = rclone.run("operations/list", list, stop).await;
            let there = list.map_err(|error| match error {
                Error::Rclone(error) if error.contains("directory not found") => failed(format!(
                    "there is no folder {:?} in {}",
                    cloud.folder, cloud.service
                )),
                error => error.into(),
            })?;
            // An empty one gets what is here instead.
            if there["list"]
                .as_array()
                .is_some_and(|list| !list.is_empty())
            {
                let seed = json!({
                    "srcFs": remote,
                    "dstFs": path,
                    "createEmptySrcDirs": true,
                    "_config": {
                        "BackupDir": displaced,
                        "PartialSuffix": PARTIAL_SUFFIX,
                        "UseListR": true,
                    },
                    "_filter": filter,
                });
                rclone.run("sync/sync", seed, stop).await?;
            }
            false
        };
        let sync = json!({
            "path1": remote,
            "path2": path,
            "workdir": listings,
            "backupdir2": displaced,
            "resync": !compare,
            "resyncMode": if compare { "none" } else { "newer" },
            "force": kept.asked == Some(Ask::Approve),
            "maxDelete": MAX_DELETE,
            "conflictResolve": "newer",
            "conflictLoser": "num",
            "createEmptySrcDirs": true,
            "resilient": true,
            "recover": true,
            // One left locked by an rclone that died.
            "maxLock": "2m",
            "_config": {
                "SuffixKeepExtension": true,
                "PartialSuffix": PARTIAL_SUFFIX,
                "UseListR": true,
            },
            "_filter": filter,
        });
        rclone.run("sync/bisync", sync, stop).await?;
        listed_nothing(&listings)
            .map_err(|error| failed(format!("{}: {error}", listings.display())))
    }

    /// Counts the documents of `cloud` that a service keeps but that aren't
    /// files, if it has such and they weren't counted lately.
    async fn count_documents(
        &self,
        rclone: &Client,
        name: &CloudName,
        cloud: &CloudFolder,
        counted: Option<Timestamp>,
        stop: &mut watch::Receiver<bool>,
    ) {
        let now = Timestamp::now();
        if !cloud.service.is_google_drive()
            || counted.is_some_and(|at| now >= at && now < at.saturating_add(COUNT_EVERY))
        {
            return;
        }
        let size = json!({
            "fs": remote(name, cloud, ",skip_gdocs=false"),
            "_config": { "UseListR": true },
            "_filter": { "ExcludeRule": cloud.excludes },
        });
        match rclone.run("operations/size", size, stop).await {
            Ok(size) => self.update(name, |kept| {
                kept.state.documents = size["sizeless"].as_u64();
                kept.counted = Some(now);
            }),
            Err(Error::Stopped) => {}
            Err(error) => {
                tracing::warn!(cloud = %name, %error, "can't count a cloud folder's documents");
            }
        }
    }
}

/// What rclone calls `cloud`'s folder in the cloud, with `options` that
/// differ from its login's.
fn remote(name: &CloudName, cloud: &CloudFolder, options: &str) -> String {
    format!("{name}{options}:{}", cloud.folder)
}

fn declared(db: &Mutex<ConfigDb>) -> BTreeMap<CloudName, CloudFolder> {
    let db = db.lock().unwrap();
    let me = db.node().clone();
    let clouds = db.config().clouds.remove(&me);
    clouds.unwrap_or_default().folders
}

/// Readies the listings in `dir` for the next sync to compare with, and
/// returns whether both are there.
///
/// bisync sets them aside when copying any file fails, to be told what to
/// do. They are still right: what that sync did get to is the same on both
/// sides, which bisync leaves be, and the rest still differs from them.
fn restore_listings(dir: &Path) -> io::Result<bool> {
    let mut found = 0;
    // Read whole first, as what is renamed could come up again.
    let entries: Vec<_> = fs::read_dir(dir)?.collect::<Result<_, _>>()?;
    for entry in entries {
        let path = entry.path();
        match path.extension().and_then(OsStr::to_str) {
            Some("lst") => found += 1,
            Some("lst-err") => {
                let listing = path.with_extension("lst");
                if listing.exists() {
                    fs::remove_file(&path)?;
                } else {
                    fs::rename(&path, listing)?;
                    found += 1;
                }
            }
            // Only one sync runs at a time, so its rclone died.
            Some("lck") => fs::remove_file(&path)?,
            _ => {}
        }
    }
    Ok(found >= 2)
}

/// Whether the listings in `dir` that a sync left have nothing in them.
fn listed_nothing(dir: &Path) -> io::Result<bool> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension() == Some(OsStr::new("lst"))
            && fs::read_to_string(&path)?
                .lines()
                .any(|line| !line.starts_with('#'))
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// How many files under `dir` a sync set aside as the older version of one
/// that both sides had changed, and the first `named` of them.
fn conflicts(dir: &Path, named: usize) -> (usize, Vec<String>) {
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_owned()];
    while let Some(next) = dirs.pop() {
        for entry in fs::read_dir(next).into_iter().flatten().flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file()
                && is_conflict(&entry.file_name().to_string_lossy())
                && let Ok(path) = entry.path().strip_prefix(dir)
            {
                found.push(path.to_string_lossy().into_owned());
            }
        }
    }
    found.sort();
    let count = found.len();
    found.truncate(named);
    (count, found)
}

/// Whether bisync gave a file its `name`, such as `budget.conflict1.xlsx`.
fn is_conflict(name: &str) -> bool {
    name.split('.').skip(1).any(|part| {
        part.strip_prefix("conflict")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    })
}

#[cfg(test)]
mod tests;
