//! Syncing this Node's Cloud Folders on their schedules, with rclone's
//! two-way sync, bisync.
//!
//! bisync compares each side with the listings it made of them at the last
//! sync, so it knows a deleted file from a new one. Without usable listings
//! it merges: each side gets the files it lacks, and the newer version of
//! those that differ. Before a folder's first merge, local files that the
//! cloud doesn't have alike are moved out, so that the cloud's side wins.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;

use super::login::Options;
use super::rclone::{Client, Error};
use super::{CloudFolder, CloudName, CloudState, CloudStates, NodeClouds, Trouble, TroubleKind};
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

/// Why a Node without rclone syncs no Cloud Folders.
const NOT_SET_UP: &str = "this Node isn't set up to sync Cloud Folders; run the daemon with --rclone-socket (services.heighliner.cloud.enable on NixOS)";

/// How many times a sync runs, each time without the files that the last
/// couldn't sync.
const PASSES: usize = 4;

/// Files that can't be synced, and why.
type LeftOut = BTreeMap<String, String>;

/// What a user asked of a Cloud Folder.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ask {
    /// To sync now.
    Sync,
    /// To sync now, however much that deletes.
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
    /// The folder as declared when what its directory held before was moved
    /// out, since when the two sides are equals.
    #[serde(default)]
    joined: Option<CloudFolder>,
    /// What the listings left out, if they are of a sync that finished.
    #[serde(default)]
    listed: Option<Vec<String>>,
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
            Error::Rclone { .. } => explain(&text),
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
        let (gone, from) = match (has(" on Path1"), has(" on Path2")) {
            (true, false) => ("from the cloud", "this Node"),
            (false, true) => ("here", "the cloud"),
            _ => ("from one side", "the other"),
        };
        return Failure::Trouble(
            TroubleKind::Approval,
            format!("{count} files are gone {gone}, and syncing would delete them from {from} too"),
        );
    }
    if has("Empty current Path1 listing") {
        return failed(
            "the cloud's folder is empty, though it had files at the last sync, so nothing is synced; to go on, put any file in it",
        );
    }
    if has("Empty current Path2 listing") {
        return failed(
            "the directory has no files to sync left, though it had at the last sync, so nothing is synced; to go on, put any file in it",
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

    /// How each of this Node's Cloud Folders, `declared`, goes.
    pub fn states(&self, declared: &NodeClouds) -> CloudStates {
        let kept = self.kept.lock().unwrap();
        let names = declared.folders.keys();
        names
            .filter_map(|name| {
                let mut state = kept.get(name).map(|kept| kept.state.clone());
                if self.rclone.is_none() {
                    state.get_or_insert_default().trouble = Some(Trouble {
                        kind: TroubleKind::Disabled,
                        message: NOT_SET_UP.into(),
                        since: Timestamp::now(),
                    });
                }
                Some((name.clone(), state?))
            })
            .collect()
    }

    /// Has `name` synced as soon as may be, or says why it can't be.
    pub fn ask(&self, name: &CloudName, ask: Ask) -> Result<(), String> {
        if self.rclone.is_none() {
            return Err(NOT_SET_UP.into());
        }
        {
            let mut kept = self.kept.lock().unwrap();
            let kept = kept.entry(name.clone()).or_default();
            kept.asked = kept.asked.max(Some(ask));
        }
        self.changes.send_replace(());
        Ok(())
    }

    /// Keeps `login`, rclone's options for the Cloud Folder `name`, and has
    /// it synced.
    pub async fn login(&self, name: &CloudName, mut login: Options) -> Result<(), String> {
        let Some(rclone) = &self.rclone else {
            return Err(NOT_SET_UP.into());
        };
        let service = login.remove("type").unwrap_or_default();
        // What rclone would otherwise ask about a login that it has.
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
            let kept = rclone.call("config/create", &create).await;
            kept.map_err(|error| error.to_string())?;
            // It keeps using the old login otherwise.
            let cleared = rclone.call("fscache/clear", &json!({})).await;
            cleared.map_err(|error| error.to_string())?;
        }
        self.ask(name, Ask::Sync)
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
            self.expire_displaced().await;
            let due = match &self.rclone {
                Some(rclone) => {
                    self.forget_others(rclone, &clouds).await;
                    self.due(&clouds, Timestamp::now()).map(|due| (rclone, due))
                }
                None => None,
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
                in_blocking(move || {
                    crate::backup::remove_dir(&listings)?;
                    // Unless it still holds displaced files.
                    let _ = listings.parent().map(fs::remove_dir);
                    Ok(())
                })
                .await
                .map_err(|error| error.to_string())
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
    async fn expire_displaced(&self) {
        let (dir, retention) = (self.dir.clone(), self.retention);
        let expired = in_blocking(move || {
            for cloud in fs::read_dir(&dir).into_iter().flatten().flatten() {
                let displaced = cloud.path().join("displaced");
                for run in fs::read_dir(displaced).into_iter().flatten().flatten() {
                    let at = run.metadata()?.modified()?;
                    if at.elapsed().is_ok_and(|age| age > retention) {
                        fs::remove_dir_all(run.path())?;
                    }
                }
            }
            Ok(())
        });
        if let Err(error) = expired.await {
            tracing::warn!(%error, "can't delete expired files of cloud folders");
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
        let result = self.sync(rclone, name, cloud, &before, stop).await;
        let ended = Timestamp::now();
        let (path, displaced) = (PathBuf::from(cloud.path.as_str()), self.displaced(name));
        let looked = in_blocking(move || {
            let displaced = fs::read_dir(&displaced)
                .is_ok_and(|mut runs| runs.next().is_some())
                .then(|| displaced.display().to_string());
            Ok((conflicts(&path, NAMED_CONFLICTS), displaced))
        });
        let looked = looked.await;
        let synced = result.is_ok();
        self.update(name, |kept| {
            let state = &mut kept.state;
            state.syncing_since = None;
            if let Ok(((conflicts, conflicting), displaced)) = looked {
                (state.conflicts, state.conflicting) = (conflicts, conflicting);
                state.displaced = displaced;
            }
            let trouble = match result {
                // What replaced it, if anything, is due now.
                Err(Failure::Stopped) => return,
                Err(Failure::Trouble(kind, message)) => Some((kind, message)),
                Ok(left_out) => {
                    if state.synced_at.replace(ended).is_none() {
                        tracing::info!(cloud = %name, "synced a cloud folder for the first time");
                    }
                    (!left_out.is_empty()).then(|| (TroubleKind::Files, describe(&left_out)))
                }
            };
            let last = state.trouble.take();
            if last.as_ref().map(|last| &last.message) != trouble.as_ref().map(|(_, new)| new) {
                match &trouble {
                    Some((_, error)) => {
                        tracing::warn!(cloud = %name, %error, "trouble syncing a cloud folder");
                    }
                    None => tracing::info!(cloud = %name, "a cloud folder syncs again"),
                }
            }
            state.trouble = trouble.map(|(kind, message)| Trouble {
                kind,
                message,
                since: last.map_or(ended, |last| last.since),
            });
            // Of another folder, or without files that are now left out.
            let same = before.tried.as_ref().is_some_and(|(tried, _)| {
                (&tried.service, &tried.folder, &tried.excludes)
                    == (&cloud.service, &cloud.folder, &cloud.excludes)
            });
            if !same {
                state.documents = None;
                kept.counted = None;
            }
            kept.tried = Some((cloud.clone(), ended));
        });
        if synced {
            self.count_documents(rclone, name, cloud, stop).await;
        }
    }

    /// Makes both sides of `cloud` the same, but for the files it returns.
    async fn sync(
        &self,
        rclone: &Client,
        name: &CloudName,
        cloud: &CloudFolder,
        kept: &Kept,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<LeftOut, Failure> {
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
        let run = Run {
            clouds: self,
            rclone,
            name,
            cloud,
            listings: self.listings(name),
            displaced: self.displaced(name),
        };
        let joined = kept.joined.as_ref().is_some_and(|joined| {
            (&joined.service, &joined.folder, &joined.path)
                == (&cloud.service, &cloud.folder, &cloud.path)
        });
        let mut listings = None;
        if joined {
            let (path, dir) = (PathBuf::from(cloud.path.as_str()), run.listings.clone());
            let empty = in_blocking(move || Ok(fs::read_dir(path)?.next().is_none())).await;
            if kept.listed.is_some() {
                let read = in_blocking(move || Listings::read(&dir)).await;
                listings = read.map_err(|error| unusable(&run.listings, &error))?;
            }
            // An empty one is fine if it was so at the last sync.
            if empty.map_or(true, |empty| empty && listings.is_some()) {
                return Err(failed(format!(
                    "{} is missing or empty, so it isn't synced; is its disk there? If you emptied it yourself, put any file in it to go on",
                    cloud.path
                )));
            }
            // Those of a sync that the daemon didn't see the end of.
            run.put_back(listings.as_ref()).await?;
        }
        run.finish_displacing().await?;
        if !joined {
            run.join(stop).await?;
            run.finish_displacing().await?;
            self.update(name, |kept| {
                kept.joined = Some(cloud.clone());
                kept.listed = None;
            });
        }
        let approved = kept.asked == Some(Ask::Approve);
        if let (Some(listed), Some(listings)) = (&kept.listed, listings) {
            // Changes made under other excludes, first.
            let left_out = run.sync(listed, Some(&listings), approved, stop).await?;
            if *listed == cloud.excludes {
                return Ok(left_out);
            }
        }
        run.sync(&cloud.excludes, None, approved, stop).await
    }

    /// Counts the documents of `cloud` that a service keeps but that aren't
    /// files, if it has such and they weren't counted lately.
    async fn count_documents(
        &self,
        rclone: &Client,
        name: &CloudName,
        cloud: &CloudFolder,
        stop: &mut watch::Receiver<bool>,
    ) {
        let now = Timestamp::now();
        let counted = self
            .kept
            .lock()
            .unwrap()
            .get(name)
            .and_then(|kept| kept.counted);
        if !cloud.service.is_google_drive()
            || counted.is_some_and(|at| now >= at && now < at.saturating_add(COUNT_EVERY))
        {
            return;
        }
        let size = json!({
            "fs": remote(name, cloud, ",skip_gdocs=false,show_all_gdocs=true"),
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

/// One sync of a Cloud Folder.
struct Run<'a> {
    clouds: &'a Clouds,
    rclone: &'a Client,
    name: &'a CloudName,
    cloud: &'a CloudFolder,
    /// The directory with bisync's listings.
    listings: PathBuf,
    /// The directory with the files that syncs replaced or deleted locally.
    displaced: PathBuf,
}

impl Run<'_> {
    /// Moves files out of the local directory that the cloud's folder
    /// doesn't have alike, unless that has none at all. Makes the directory
    /// if it is missing.
    async fn join(&self, stop: &mut watch::Receiver<bool>) -> Result<(), Failure> {
        let path = self.cloud.path.as_str();
        // Its parent has to be there, as a disk that isn't mounted doesn't
        // have it.
        let made = PathBuf::from(path);
        match in_blocking(move || fs::create_dir(made)).await {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                return Err(failed(format!("can't make {path}: {error}")));
            }
            _ => {}
        }
        let check = json!({
            "srcFs": remote(self.name, self.cloud, ""),
            "dstFs": path,
            "match": true,
            "differ": true,
            "missingOnSrc": true,
            "missingOnDst": true,
            "error": true,
            "_config": { "UseListR": true },
            "_filter": { "ExcludeRule": excluding(&self.cloud.excludes, &LeftOut::new()) },
        });
        let checked = self.rclone.run("operations/check", check, stop).await?;
        let status = checked["status"].as_str().unwrap_or_default();
        // Anything else means that it couldn't compare them all.
        if checked["success"] != true && !status.ends_with(" differences found") {
            return Err(if status.contains("directory not found") {
                failed(format!(
                    "there is no folder {:?} in {}",
                    self.cloud.folder, self.cloud.service
                ))
            } else {
                explain(status)
            });
        }
        let files = |list: &str| -> Vec<String> {
            let files = checked[list].as_array().into_iter().flatten();
            files
                .filter_map(|file| Some(file.as_str()?.to_owned()))
                .collect()
        };
        let mut unlike = files("differ");
        // Such as one that can't be read here.
        unlike.append(&mut files("error"));
        if unlike.is_empty() && files("match").is_empty() && files("missingOnDst").is_empty() {
            return Ok(());
        }
        unlike.append(&mut files("missingOnSrc"));
        if unlike.is_empty() {
            return Ok(());
        }
        let set_aside = json!({
            "srcFs": path,
            "dstFs": self.displacing(),
            "_filter": self.only(unlike).await?,
        });
        self.rclone.run("sync/move", set_aside, stop).await?;
        Ok(())
    }

    /// rclone's filter for `files` alone.
    async fn only(&self, files: Vec<String>) -> Result<Value, Failure> {
        let (dir, list) = (self.listings.clone(), self.listings.join("files"));
        let filter = json!({ "FilesFromRaw": [list] });
        let written = in_blocking(move || {
            fs::create_dir_all(dir)?;
            fs::write(list, files.join("\n") + "\n")
        });
        written
            .await
            .map_err(|error| unusable(&self.listings, &error))?;
        Ok(filter)
    }

    /// Where files go that this sync replaces or deletes locally, until it
    /// finishes.
    fn displacing(&self) -> PathBuf {
        self.displaced.join("unfinished")
    }

    /// Puts files that an unfinished sync moved out back where there is
    /// none now. rclone moves a file out before it gets the new version,
    /// so it would look deleted. Those that `listings` don't have were
    /// deleted by a sync that did finish, though the daemon didn't see it.
    async fn put_back(&self, listings: Option<&Listings>) -> Result<(), Failure> {
        let displacing = self.displacing();
        let exists = in_blocking(move || displacing.try_exists()).await;
        if !exists.map_err(|error| unusable(&self.displaced, &error))? {
            return Ok(());
        }
        let filter = match listings {
            Some(listings) => self.only(listings.files()).await?,
            // A merge deletes nothing.
            None => json!({}),
        };
        let back = json!({
            "srcFs": self.displacing(),
            "dstFs": self.cloud.path,
            "deleteEmptySrcDirs": true,
            "_config": { "IgnoreExisting": true },
            "_filter": filter,
        });
        // Even if the sync was told to stop.
        let (_, mut never) = watch::channel(false);
        self.rclone.run("sync/move", back, &mut never).await?;
        Ok(())
    }

    /// Files what was moved out under the current time, to be kept for the
    /// Retention Window.
    async fn finish_displacing(&self) -> Result<(), Failure> {
        let (from, to) = (self.displacing(), self.displaced.clone());
        let finished = in_blocking(move || {
            if !from.try_exists()? || fs::remove_dir(&from).is_ok() {
                return Ok(());
            }
            let now = Timestamp::now().to_string();
            let mut to = to.join(&now);
            for n in 2.. {
                if !to.try_exists()? {
                    break;
                }
                to.set_file_name(format!("{now}-{n}"));
            }
            fs::rename(from, to)
        });
        finished
            .await
            .map_err(|error| unusable(&self.displaced, &error))
    }

    /// Makes both sides the same, comparing them with `listings`, or
    /// without any, merging them. Returns the files that it left out as they
    /// can't be synced.
    async fn sync(
        &self,
        excludes: &[String],
        listings: Option<&Listings>,
        approved: bool,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<LeftOut, Failure> {
        let listed = |listed: Option<Vec<String>>| {
            self.clouds.update(self.name, |kept| kept.listed = listed);
        };
        if listings.is_none() {
            // Until it finishes, a merge leaves listings of what it meant to
            // do.
            listed(None);
            let listings = self.listings.clone();
            in_blocking(move || {
                crate::backup::remove_dir(&listings)?;
                fs::create_dir_all(&listings)
            })
            .await
            .map_err(|error| unusable(&self.listings, &error))?;
        }
        let mut left_out = LeftOut::new();
        let synced = self
            .bisync(excludes, listings, approved, &mut left_out, stop)
            .await;
        // The files left out keep their history, or else the next sync would
        // take them for new on both sides.
        if let Some(listings) = listings.cloned() {
            let (failed, left_out) = (synced.is_err(), left_out.clone());
            in_blocking(move || {
                if failed {
                    listings.write_without(&LeftOut::new()).map(|_| ())
                } else {
                    listings.append(&left_out)
                }
            })
            .await
            .map_err(|error| unusable(&self.listings, &error))?;
        }
        match synced {
            Ok(()) => {
                self.finish_displacing().await?;
                listed(Some(excludes.to_vec()));
                Ok(left_out)
            }
            Err(error) => {
                if error
                    .to_string()
                    .contains("cannot find prior Path1 or Path2 listings")
                {
                    // They are another folder's, so the next sync merges.
                    listed(None);
                }
                Err(error.into())
            }
        }
    }

    /// Runs bisync. If it can't sync some files, it runs again without
    /// them, as they would otherwise hold up most of the rest, and they are
    /// added to `left_out`.
    async fn bisync(
        &self,
        excludes: &[String],
        listings: Option<&Listings>,
        approved: bool,
        left_out: &mut LeftOut,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<(), Error> {
        let mut force = approved;
        let mut pass = 1;
        loop {
            let sync = json!({
                "path1": remote(self.name, self.cloud, ""),
                "path2": self.cloud.path,
                "workdir": self.listings,
                "backupdir2": self.displacing(),
                "resync": listings.is_none(),
                "resyncMode": if listings.is_none() { "newer" } else { "none" },
                "force": force,
                "maxDelete": MAX_DELETE,
                "conflictResolve": "newer",
                "conflictLoser": "num",
                "createEmptySrcDirs": true,
                "resilient": true,
                "_config": {
                    "SuffixKeepExtension": true,
                    "PartialSuffix": PARTIAL_SUFFIX,
                    "UseListR": true,
                },
                "_filter": { "ExcludeRule": excluding(excludes, left_out) },
            });
            let Err(error) = self.rclone.run("sync/bisync", sync, stop).await else {
                return Ok(());
            };
            if let Err(Failure::Trouble(_, problem)) = self.put_back(listings).await {
                // The next sync tries that again first.
                tracing::warn!(cloud = %self.name, error = problem, "can't put files back");
                return Err(error);
            }
            let Error::Rclone { message, files } = &error else {
                return Err(error);
            };
            let known = left_out.len();
            left_out.extend(files.clone());
            // It refuses to replace every file, as when there is only one,
            // but not before it has checked how many it would delete.
            let all_changed = !force && message.contains("all files were changed");
            force |= all_changed;
            if pass == PASSES || !(left_out.len() > known || all_changed) {
                return Err(error);
            }
            pass += 1;
            if let Some(listings) = listings.cloned() {
                // Or else those left out would look deleted.
                let left_out = left_out.clone();
                let written = in_blocking(move || listings.write_without(&left_out)).await;
                // Without any others, there is nothing left to compare.
                if !written.unwrap_or(false) {
                    return Err(error);
                }
            }
        }
    }
}

/// That heighliner's own `path` can't be used.
fn unusable(path: &Path, error: &io::Error) -> Failure {
    failed(format!("{}: {error}", path.display()))
}

/// `left_out` as a sentence.
fn describe(left_out: &LeftOut) -> String {
    let named: Vec<String> = left_out
        .iter()
        .take(3)
        .map(|(file, error)| format!("{} ({error})", crate::cli::quoted(file)))
        .collect();
    let more = match left_out.len() - named.len() {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    format!("can't sync {}{more}; the rest is in sync", named.join(", "))
}

/// rclone's patterns for leaving out what matches `excludes`, the files of
/// `left_out`, and files it hasn't finished writing.
fn excluding(excludes: &[String], left_out: &LeftOut) -> Vec<String> {
    let mut patterns = excludes.to_vec();
    patterns.push(format!("*{PARTIAL_SUFFIX}"));
    patterns.extend(left_out.keys().map(|file| {
        let mut pattern = String::from("/");
        for c in file.chars() {
            if "\\*?[]{}".contains(c) {
                pattern.push('\\');
            }
            pattern.push(c);
        }
        pattern
    }));
    patterns
}

/// Runs `work`, which uses files and so may take long, off the daemon's
/// thread.
async fn in_blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|error| Err(io::Error::other(error)))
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

/// bisync's listings of both sides, by path, as the last sync that finished
/// left them.
#[derive(Clone)]
struct Listings(BTreeMap<PathBuf, String>);

impl Listings {
    /// Reads those in `dir`, if there are any files in both.
    ///
    /// bisync sets them aside when it fails, to be told what to do. They
    /// still serve: what that sync did get to is the same on both sides,
    /// which bisync leaves be, and the rest still differs from them. Those of
    /// an empty folder don't, nor do ones lost in a crash, which are empty
    /// too.
    fn read(dir: &Path) -> io::Result<Option<Self>> {
        let mut found = BTreeMap::new();
        let entries = match fs::read_dir(dir) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            entries => entries?,
        };
        for entry in entries {
            let path = entry?.path();
            match path.extension().and_then(OsStr::to_str) {
                Some("lst") => {
                    let text = fs::read_to_string(&path)?;
                    found.entry(path).or_insert(text);
                }
                Some("lst-err") => {
                    let text = fs::read_to_string(&path)?;
                    found.insert(path.with_extension("lst"), text);
                }
                // No other sync runs, so its rclone died.
                Some("lck") => fs::remove_file(path)?,
                _ => {}
            }
        }
        found.retain(|_, text| has_entries(text));
        let listings = Self(found);
        if listings.0.len() != 2 {
            return Ok(None);
        }
        listings.write_without(&LeftOut::new())?;
        Ok(Some(listings))
    }

    /// Writes them for bisync to compare with, but for the lines of
    /// `left_out`, and returns whether both still have any files.
    fn write_without(&self, left_out: &LeftOut) -> io::Result<bool> {
        let mut any = true;
        for (path, text) in &self.0 {
            let lines = text.split_inclusive('\n');
            let kept: String = lines.filter(|line| !lists(line, left_out)).collect();
            any &= has_entries(&kept);
            atomic::write(path, kept.as_bytes(), 0o600)?;
            match fs::remove_file(path.with_extension("lst-err")) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        Ok(any)
    }

    /// The paths they list.
    fn files(&self) -> Vec<String> {
        let lines = self.0.values().flat_map(|text| text.lines());
        let files: BTreeSet<String> = lines.filter_map(listed_path).collect();
        files.into_iter().collect()
    }

    /// Adds their lines of `left_out` to the listings that bisync has since
    /// written.
    fn append(&self, left_out: &LeftOut) -> io::Result<()> {
        if left_out.is_empty() {
            return Ok(());
        }
        for (path, text) in &self.0 {
            let mut now = fs::read_to_string(path)?;
            now.extend(
                text.split_inclusive('\n')
                    .filter(|line| lists(line, left_out)),
            );
            atomic::write(path, now.as_bytes(), 0o600)?;
        }
        Ok(())
    }
}

/// Whether `listing` lists anything.
fn has_entries(listing: &str) -> bool {
    listing.lines().any(|line| !line.starts_with('#'))
}

/// The path that `line` of a listing ends in, in quotes.
fn listed_path(line: &str) -> Option<String> {
    let (_, path) = line.split_once(" \"")?;
    serde_json::from_str(&format!("\"{path}")).ok()
}

/// Whether `line` of a listing is of one of `files`.
fn lists(line: &str, files: &LeftOut) -> bool {
    listed_path(line).is_some_and(|path| files.contains_key(&path))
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
