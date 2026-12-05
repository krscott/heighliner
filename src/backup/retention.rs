//! Applying Backups' retention in the repositories this Node receives them
//! in.
//!
//! Only a receiver forgets snapshots and prunes, since its REST servers are
//! append-only (ADR-0008). For each repository it has served a Backup in,
//! it keeps the last retention it saw for that Backup, and applies it each
//! day with `restic forget --prune`, finding the Backup's snapshots by
//! their tag, also once no Backup sends there any more.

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

/// How long applying retention in a repository may take before restic is
/// stopped, so that a hung disk holds up the others only this long.
const APPLY_TIMEOUT: Duration = Duration::from_secs(6 * 60 * 60);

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
    /// Each Backup's retention, as last seen.
    keep: BTreeMap<BackupName, Keep>,
    /// How applying it last went, unless it has changed since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last: Option<RetentionRun>,
}

/// What [`Retention`] keeps in its state file.
#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    repositories: BTreeMap<AbsPath, Repository>,
}

/// Applies Backups' retention in the repositories this Node receives them
/// in, keeping what it last saw of each in a file in the state directory.
pub struct Retention {
    /// The repositories' password, if this Node was given one.
    password_file: Option<PathBuf>,
    cache_dir: PathBuf,
    state_file: PathBuf,
    state: Mutex<State>,
}

impl Retention {
    /// A Retention keeping its state in `state_dir`, as it last saved it
    /// there.
    pub fn open(state_dir: &Path, password_file: Option<PathBuf>) -> io::Result<Self> {
        let state_file = state_dir.join("retention.json");
        let state = match fs::read(&state_file) {
            // Lost, the retention of Backups no longer declared is
            // forgotten, so their snapshots are kept rather than deleted.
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
        })
    }

    /// Keeps `declared`, the retention each Backup sending to a repository
    /// on this Node now declares, over what was seen before. A repository
    /// whose retention changed has it applied at once.
    pub fn learn(&self, declared: BTreeMap<AbsPath, BTreeMap<BackupName, Keep>>) {
        let mut state = self.state.lock().unwrap();
        let mut changed = false;
        for (path, backups) in declared {
            let repository = state.repositories.entry(path).or_default();
            for (name, keep) in backups {
                if repository.keep.get(&name) != Some(&keep) {
                    repository.keep.insert(name, keep);
                    repository.last = None;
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

    /// Applies retention in each repository it is due in at `now`: those
    /// it never was, or not since it changed, and those whose next time
    /// has come. One that doesn't exist, perhaps on a disk that isn't
    /// mounted, is left for later.
    pub async fn apply_due(&self, now: Timestamp) {
        let due: Vec<(AbsPath, BTreeMap<BackupName, Keep>)> = {
            let state = self.state.lock().unwrap();
            state
                .repositories
                .iter()
                .filter(|(_, repository)| {
                    repository
                        .last
                        .as_ref()
                        .is_none_or(|last| last.next_at() <= now)
                })
                .map(|(path, repository)| (path.clone(), repository.keep.clone()))
                .collect()
        };
        for (path, keep) in due {
            let applied = tokio::time::timeout(APPLY_TIMEOUT, self.apply(&path, &keep))
                .await
                .unwrap_or_else(|_| {
                    Err(format!(
                        "it didn't finish within {} hours",
                        APPLY_TIMEOUT.as_secs() / 3600
                    ))
                });
            let error = match applied {
                Ok(false) => continue,
                Ok(true) => {
                    tracing::info!(repository = %path, "applied backups' retention");
                    None
                }
                Err(error) => {
                    tracing::warn!(repository = %path, %error, "can't apply backups' retention");
                    Some(error)
                }
            };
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

    /// Applies `keep`, each Backup's retention, in the repository at
    /// `path`, and says whether it could: not if there's no repository
    /// there.
    async fn apply(
        &self,
        path: &AbsPath,
        keep: &BTreeMap<BackupName, Keep>,
    ) -> Result<bool, String> {
        // On a thread of its own, since a hung disk hangs it.
        let config = Path::new(path.as_str()).join("config");
        let exists = tokio::task::spawn_blocking(move || config.is_file()).await;
        if !exists.unwrap_or(false) {
            return Ok(false);
        }
        let Some(password_file) = &self.password_file else {
            return Err(
                "this Node has no restic password file, so it can't apply retention".to_owned(),
            );
        };
        for (name, keep) in keep {
            let tag = snapshot_tag(name);
            let options = keep.options();
            let mut args = vec!["forget", "--tag", &tag, "--group-by", "host,tags"];
            args.extend(options.iter().map(String::as_str));
            args.push("--prune");
            let command =
                restic_command(path.as_str(), &args, Some(password_file), &self.cache_dir);
            let output = restic_output(command).await?;
            if !output.status.success() {
                return Err(format!("backup {name}: {}", tail(&output)));
            }
        }
        Ok(true)
    }

    fn save(&self, state: &State) {
        let saved = serde_json::to_vec(state).expect("the state serializes");
        if let Err(error) = crate::atomic::write(&self.state_file, &saved, 0o600) {
            tracing::warn!(%error, path = %self.state_file.display(), "can't save backups' retention");
        }
    }
}

#[cfg(test)]
mod tests;
