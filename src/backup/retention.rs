//! Applying Backups' retention in the repositories this Node receives them
//! in.
//!
//! Only a receiver forgets snapshots and prunes, since its REST servers are
//! append-only (ADR-0008). For each repository it has served a Backup in,
//! it keeps the last `keep` it saw for that Backup, and applies it each day
//! with `restic forget`, finding the Backup's snapshots by their tag, also
//! once no Backup sends there any more; then it prunes the repository once.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::run::{restic_command, restic_output, tail};
use super::{BackupName, Keep, snapshot_tag};
use crate::hlc::Timestamp;
use crate::model::AbsPath;

/// How long after retention was applied in a repository it is applied
/// again.
const APPLY_EVERY: Duration = Duration::from_secs(24 * 60 * 60);

/// How long after retention failed in a repository it is tried again.
const RETRY_AFTER: Duration = Duration::from_secs(60 * 60);

/// How long after a repository was found locked, as while a snapshot is
/// being taken, retention is tried again there.
const BUSY_RETRY_AFTER: Duration = Duration::from_secs(10 * 60);

/// How long a repository may stay locked before that is reported.
const BUSY_FOR_LONG: Duration = Duration::from_secs(24 * 60 * 60);

/// How long applying retention in a repository may take before restic is
/// stopped, so that a hung disk holds up the others only this long.
const APPLY_TIMEOUT: Duration = Duration::from_secs(6 * 60 * 60);

/// The exit code with which restic says it couldn't lock the repository.
const LOCKED: i32 = 11;

/// The exit codes with which restic says it found no repository, or
/// couldn't open it with the password, so it forgot nothing.
const UNOPENED: [i32; 2] = [10, 12];

/// How long since a lock was last written it is taken to be left by a
/// restic that was stopped: restic rewrites its own every 5 minutes, and
/// takes one 30 minutes old to be stale.
const STALE_LOCK_AGE: Duration = Duration::from_secs(30 * 60);

/// How retention was last applied in a repository.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionRun {
    /// When the try ended.
    pub at: Timestamp,
    /// Why it failed, if it did.
    pub error: Option<String>,
    /// How many tries in a row, this one included, failed.
    pub failures: u32,
}

impl RetentionRun {
    fn next_at(&self) -> Timestamp {
        let after = match self.error {
            Some(_) => RETRY_AFTER,
            None => APPLY_EVERY,
        };
        self.at.saturating_add(after)
    }
}

/// A repository this Node has served Backups in.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Repository {
    /// Each Backup's `keep`, as last seen.
    keep: BTreeMap<BackupName, Keep>,
    /// How applying it last went, unless it has changed since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last: Option<RetentionRun>,
    /// Whether snapshots were forgotten since it was last pruned, so a
    /// prune cut short is made up.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    unpruned: bool,
}

/// What [`Retention`] keeps in its state file.
#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    repositories: BTreeMap<AbsPath, Repository>,
}

/// Each repository found locked, since when, and when to try it again.
type Busy = BTreeMap<AbsPath, (Timestamp, Timestamp)>;

/// The `keep` each Backup sending to each repository on this Node
/// declares, by the repository's path.
pub type Declared = BTreeMap<AbsPath, BTreeMap<BackupName, Keep>>;

/// Applies Backups' retention in the repositories this Node receives them
/// in, keeping what it last saw of each in a file in the state directory.
pub struct Retention {
    /// The repositories' password, if this Node was given one.
    password_file: Option<PathBuf>,
    cache_dir: PathBuf,
    state_file: PathBuf,
    state: Mutex<State>,
    busy: Mutex<Busy>,
}

/// Why retention couldn't be applied in a repository.
enum Failure {
    /// The repository was locked, as while a snapshot is being taken.
    Locked(String),
    Error(String),
}

impl Retention {
    /// A Retention keeping its state in `state_dir`, as it last saved it
    /// there.
    pub fn open(state_dir: &Path, password_file: Option<PathBuf>) -> io::Result<Self> {
        let state_file = state_dir.join("retention.json");
        let state = match fs::read(&state_file) {
            // Lost, the `keep` of Backups no longer declared is forgotten,
            // so their snapshots are kept rather than deleted.
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(%error, path = %state_file.display(), "can't read backups' retention; snapshots of backups no longer declared are kept");
                State::default()
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => State::default(),
            Err(error) => return Err(error),
        };
        Ok(Self {
            password_file,
            cache_dir: state_dir.join("restic-cache"),
            state_file,
            state: Mutex::new(state),
            busy: Mutex::default(),
        })
    }

    /// Keeps `declared` over what was seen before. A repository whose
    /// retention changed has it applied at once, even if it was lately
    /// found locked.
    pub fn learn(&self, declared: Declared) {
        let mut state = self.state.lock().unwrap();
        let mut changed = false;
        for (path, backups) in declared {
            let repository = state.repositories.entry(path.clone()).or_default();
            for (name, keep) in backups {
                if repository.keep.get(&name) != Some(&keep) {
                    repository.keep.insert(name, keep);
                    repository.last = None;
                    self.busy.lock().unwrap().remove(&path);
                    changed = true;
                }
            }
        }
        if changed {
            self.save(&state);
        }
    }

    /// How retention was last applied in each repository, where it was.
    pub fn runs(&self) -> BTreeMap<AbsPath, RetentionRun> {
        let state = self.state.lock().unwrap();
        state
            .repositories
            .iter()
            .filter_map(|(path, repository)| Some((path.clone(), repository.last.clone()?)))
            .collect()
    }

    /// Applies retention in each repository it is due in at `now`, with the
    /// `keep` each Backup sending there declares as `declared` gives it just
    /// before, so a `keep` changed meanwhile isn't applied as it was; when
    /// it gives none, as when a `keep` can't be read, it stops. A
    /// repository that doesn't exist, perhaps on a disk that isn't mounted,
    /// is left for later.
    pub async fn apply_due(&self, now: Timestamp, declared: impl Fn() -> Option<Declared>) {
        let Some(first) = declared() else { return };
        self.learn(first);
        let paths: Vec<AbsPath> = self
            .state
            .lock()
            .unwrap()
            .repositories
            .keys()
            .cloned()
            .collect();
        for path in paths {
            if !self.is_due(&path, now) {
                continue;
            }
            // Learnt again, since applying the last one may have taken long.
            let Some(declared) = declared() else { return };
            self.learn(declared);
            let Some(keep) = self.due_keep(&path, now) else {
                continue;
            };
            let applied = tokio::time::timeout(APPLY_TIMEOUT, self.apply(&path, &keep))
                .await
                .unwrap_or_else(|_| {
                    Err(Failure::Error(format!(
                        "it didn't finish within {} hours",
                        APPLY_TIMEOUT.as_secs() / 3600
                    )))
                });
            if !matches!(applied, Err(Failure::Locked(_))) {
                self.busy.lock().unwrap().remove(&path);
            }
            let error = match applied {
                Ok(false) => continue,
                Ok(true) => {
                    tracing::info!(repository = %path, "applied backups' retention");
                    None
                }
                Err(Failure::Locked(error)) => {
                    let mut busy = self.busy.lock().unwrap();
                    let at = Timestamp::now();
                    let since = busy.get(&path).map_or(at, |(since, _)| *since);
                    busy.insert(path.clone(), (since, at.saturating_add(BUSY_RETRY_AFTER)));
                    if since.saturating_add(BUSY_FOR_LONG) > at {
                        tracing::info!(repository = %path, "a backup repository is locked; applying retention later");
                        continue;
                    }
                    Some(format!("it has been locked for over a day: {error}"))
                }
                Err(Failure::Error(error)) => Some(error),
            };
            if let Some(error) = &error {
                tracing::warn!(repository = %path, %error, "can't apply backups' retention");
            }
            let mut state = self.state.lock().unwrap();
            let Some(repository) = state.repositories.get_mut(&path) else {
                continue;
            };
            // Changed meanwhile, it is applied again as it is now.
            if repository.keep != keep {
                continue;
            }
            let failures = match error {
                Some(_) => repository
                    .last
                    .as_ref()
                    .map_or(0, |last| last.failures)
                    .saturating_add(1),
                None => 0,
            };
            repository.last = Some(RetentionRun {
                at: Timestamp::now(),
                error,
                failures,
            });
            self.save(&state);
        }
    }

    /// Whether retention is due at `now` in the repository at `path`: if
    /// it never was applied there, or not since it changed, or its next
    /// time has come, unless it was found locked a little earlier.
    fn is_due(&self, path: &AbsPath, now: Timestamp) -> bool {
        let locked_lately = self
            .busy
            .lock()
            .unwrap()
            .get(path)
            .is_some_and(|(_, retry_at)| *retry_at > now);
        !locked_lately && self.due_keep(path, now).is_some()
    }

    /// The `keep` of each Backup in the repository at `path`, if retention
    /// is due there at `now`, as far as its last try says.
    fn due_keep(&self, path: &AbsPath, now: Timestamp) -> Option<BTreeMap<BackupName, Keep>> {
        let state = self.state.lock().unwrap();
        let repository = state.repositories.get(path)?;
        repository
            .last
            .as_ref()
            .is_none_or(|last| last.next_at() <= now)
            .then(|| repository.keep.clone())
    }

    /// Applies `keep`, each Backup's, in the repository at `path`, then
    /// prunes it if any snapshot was forgotten, here or by a try cut short,
    /// and says whether it could: not if there's no repository there.
    /// Locks left by restic runs that were stopped are removed first.
    async fn apply(
        &self,
        path: &AbsPath,
        keep: &BTreeMap<BackupName, Keep>,
    ) -> Result<bool, Failure> {
        // On a thread of its own, since a hung disk hangs it.
        let repository = PathBuf::from(path.as_str());
        let found = tokio::task::spawn_blocking(move || {
            if !repository.join("config").is_file() {
                return Ok(false);
            }
            remove_stale_locks(&repository.join("locks")).map(|()| true)
        })
        .await;
        match found {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) | Err(_) => return Ok(false),
            Ok(Err(error)) => {
                return Err(Failure::Error(format!("can't remove stale locks: {error}")));
            }
        }
        let Some(password_file) = &self.password_file else {
            return Err(Failure::Error(
                "this Node has no restic password file, so it can't apply retention".to_owned(),
            ));
        };
        let restic = |args: &[&str]| {
            restic_output(restic_command(
                path.as_str(),
                args,
                Some(password_file),
                &self.cache_dir,
            ))
        };
        let failed = |output: &std::process::Output, what: &str| {
            let said = said(output);
            match output.status.code() {
                Some(LOCKED) => Failure::Locked(said),
                _ => Failure::Error(format!("{what}: {said}")),
            }
        };
        // Kept first, since a forget cut short may have forgotten some.
        let pruning_due = self.unpruned(path);
        self.set_unpruned(path, true);
        let mut forgot = false;
        // Each Backup's snapshots are forgotten, even if another's fail,
        // unless the repository is locked, which forgets nothing.
        let mut locked = None;
        let mut errors = Vec::new();
        for (name, keep) in keep {
            let tag = snapshot_tag(name);
            let options = keep.options();
            let mut args = vec!["forget", "--json", "--tag", &tag, "--group-by", "host,tags"];
            args.extend(options.iter().map(String::as_str));
            let output = restic(&args).await.map_err(Failure::Error)?;
            if !output.status.success() {
                match failed(&output, &format!("backup {name}")) {
                    Failure::Locked(said) => {
                        locked = Some(said);
                        break;
                    }
                    Failure::Error(error) => errors.push(error),
                }
                // It may have forgotten some before failing.
                forgot |= !output
                    .status
                    .code()
                    .is_some_and(|code| UNOPENED.contains(&code));
                continue;
            }
            forgot |= forgot_any(&output.stdout);
        }
        if !forgot && !pruning_due {
            self.set_unpruned(path, false);
        }
        if let Some(said) = locked {
            if errors.is_empty() {
                return Err(Failure::Locked(said));
            }
            errors.push(said);
            return Err(Failure::Error(errors.join("; ")));
        }
        if self.unpruned(path) {
            let output = restic(&["prune"]).await.map_err(Failure::Error)?;
            match output.status.success() {
                true => self.set_unpruned(path, false),
                false => match failed(&output, "pruning") {
                    locked @ Failure::Locked(_) if errors.is_empty() => return Err(locked),
                    Failure::Locked(error) => errors.push(format!("pruning: {error}")),
                    Failure::Error(error) => errors.push(error),
                },
            }
        }
        match errors.is_empty() {
            true => Ok(true),
            false => Err(Failure::Error(errors.join("; "))),
        }
    }

    fn unpruned(&self, path: &AbsPath) -> bool {
        let state = self.state.lock().unwrap();
        state
            .repositories
            .get(path)
            .is_some_and(|repository| repository.unpruned)
    }

    fn set_unpruned(&self, path: &AbsPath, unpruned: bool) {
        let mut state = self.state.lock().unwrap();
        if let Some(repository) = state.repositories.get_mut(path)
            && repository.unpruned != unpruned
        {
            repository.unpruned = unpruned;
            self.save(&state);
        }
    }

    fn save(&self, state: &State) {
        let saved = serde_json::to_vec(state).expect("the state serializes");
        if let Err(error) = crate::atomic::write(&self.state_file, &saved, 0o600) {
            tracing::warn!(%error, path = %self.state_file.display(), "can't save backups' retention");
        }
    }
}

/// Removes the locks in `locks`, a repository's, that no restic has written
/// for [`STALE_LOCK_AGE`], by this machine's clock, whichever machine took
/// them, so that a running restic keeps its own.
fn remove_stale_locks(locks: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(locks) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        // restic removes its lock when it rewrites it, and when it's done.
        let modified = match entry.metadata().and_then(|metadata| metadata.modified()) {
            Ok(modified) => modified,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let age = modified.elapsed().unwrap_or_default();
        if age >= STALE_LOCK_AGE {
            tracing::info!(lock = %entry.path().display(), "removing a stale restic lock");
            match fs::remove_file(entry.path()) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
    }
    Ok(())
}

/// What restic said on failing: with `--json`, the message of the error it
/// writes as JSON.
fn said(output: &std::process::Output) -> String {
    #[derive(Deserialize)]
    struct ExitError {
        message_type: String,
        message: String,
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    stderr
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<ExitError>(line).ok())
        .filter(|error| error.message_type == "exit_error")
        .map_or_else(|| tail(output), |error| error.message.trim().to_owned())
}

/// Whether `restic forget --json`, saying `json`, forgot any snapshot. If
/// what it said can't be read, it is taken to have, so the repository is
/// pruned.
fn forgot_any(json: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Group {
        remove: Option<Vec<serde_json::Value>>,
    }
    if json.iter().all(u8::is_ascii_whitespace) {
        return false;
    }
    serde_json::from_slice::<Vec<Group>>(json).map_or(true, |groups| {
        groups.iter().any(|group| {
            group
                .remove
                .as_ref()
                .is_some_and(|removed| !removed.is_empty())
        })
    })
}

#[cfg(test)]
mod tests;
