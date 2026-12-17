//! Taking this Node's Backups' snapshots on their schedules, with restic.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::net::TcpStream;
use tokio::process::Command;

use super::dump::{self, Dumps};
use super::sqlite::{self, Staged};
use super::{Backup, BackupName, Destination, REPOSITORY_MARKER, schedule, snapshot_tag};
use crate::couchdb;
use crate::database::{DatabaseDeclaration, DatabaseId, DatabaseName};
use crate::hlc::Timestamp;
use crate::model::{AbsPath, NodeId};
use crate::tailscale::Tailnet;

/// The exit code with which restic says it saved a snapshot without some
/// files it couldn't read.
const INCOMPLETE: i32 = 3;

/// How much of a command's output a failure keeps, from its end.
const KEPT_OUTPUT: usize = 2000;

/// How long after a destination is missed it is first tried again, if its
/// Backup's schedule doesn't come due sooner; each further failure there
/// doubles it, up to [`MAX_RETRY_AFTER`]. A Backup's first run often
/// fails at a receiver that hasn't pulled the Backup's record yet.
const RETRY_AFTER: Duration = Duration::from_secs(60);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60 * 60);

/// How long a hook may run before it, and whatever it started, is stopped
/// and the run fails.
const HOOK_TIMEOUT: Duration = Duration::from_secs(60 * 60);

/// How long a receiver has to say whether a repository exists. restic
/// itself retries an unreachable receiver for many minutes, so it is asked
/// only once this answers.
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// How the latest try at one of a Backup's destinations went.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DestinationRun {
    /// When the try there ended, which its schedule and retries count
    /// from.
    pub at: Timestamp,
    /// Why no snapshot was taken there, if none was.
    pub error: Option<String>,
    /// How the attempt failed, if classified by its Node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub miss: Option<Miss>,
    /// What the latest snapshot there is missing, if anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
    /// Consecutive failures, excluding waits for an offline receiver.
    pub failures: u32,
    /// When the try that took the latest snapshot there ended, if one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_at: Option<Timestamp>,
    /// When the next snapshot after that one is due by the schedule as it
    /// was last checked, if it ever is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_due: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Miss {
    /// Unanswered while offline. Counted only for retry backoff.
    Offline {
        tries: u32,
    },
    Unreachable,
    Other,
}

#[derive(Debug)]
enum Failure {
    Unreachable(String),
    Other(String),
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl DestinationRun {
    pub(crate) fn waiting(&self, offline: bool) -> bool {
        match self.miss {
            Some(Miss::Offline { .. }) => true,
            Some(Miss::Other) => false,
            Some(Miss::Unreachable) => offline,
            // Reports without a classification carry only probe's diagnostic.
            None => {
                offline
                    && self.error.as_deref().is_some_and(|error| {
                        error.starts_with("can't reach the receiver at ")
                            || (error.starts_with("the receiver at ")
                                && error.ends_with(" isn't answering"))
                    })
            }
        }
    }

    fn offline_tries(&self) -> u32 {
        match self.miss {
            Some(Miss::Offline { tries }) => tries,
            _ => 0,
        }
    }

    /// When the destination is tried again, if it was missed.
    fn retry_at(&self) -> Option<Timestamp> {
        let doublings = self
            .failures
            .max(self.offline_tries())
            .checked_sub(1)?
            .min(16);
        let delay = RETRY_AFTER
            .saturating_mul(1 << doublings)
            .min(MAX_RETRY_AFTER);
        Some(self.at.saturating_add(delay))
    }
}

/// How the latest try at each of a Backup's destinations went.
pub type Runs = BTreeMap<Destination, DestinationRun>;

/// What a Runner keeps in its state file.
#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    runs: BTreeMap<BackupName, Runs>,
    /// This Node's repositories that have been found or made, by their
    /// Node and path. One missing later isn't made again: it may be on a
    /// disk that isn't mounted.
    found: BTreeSet<Destination>,
}

/// Runs this Node's Backups, and keeps how each last went at each
/// destination in a file in the state directory, so that a restart neither
/// repeats a snapshot nor skips one that came due meanwhile.
pub struct Runner {
    /// The restic repositories' password, if this Node was given one.
    password_file: Option<PathBuf>,
    /// The port receivers serve their repositories on.
    port: u16,
    state_file: PathBuf,
    cache_dir: PathBuf,
    /// Where each Backup's database copies are made, in a directory named
    /// by the Backup, while it runs.
    copies_dir: PathBuf,
    /// Where each Backup's Database dumps are made, in a directory named
    /// by the Backup, while it runs.
    dumps_dir: PathBuf,
    /// The local CouchDB, if this Node runs one.
    couchdb: Option<couchdb::Client>,
    state: Mutex<State>,
    /// Held while looking for a repository not yet found and making it, so
    /// two Backups sending to one don't both make it.
    making: Arc<tokio::sync::Mutex<()>>,
}

/// The local CouchDB, and the Databases a run dumps from it, each by its
/// local name and the Database it must hold.
type Selected<'a> = (&'a couchdb::Client, Vec<(DatabaseName, DatabaseId)>);

/// What a run's snapshots take, made ready once for all its Destinations.
struct Prepared {
    /// The paths each snapshot takes: the Backup's, less its databases'
    /// live files, and the directories of its database copies and dumps,
    /// if it has any.
    targets: Vec<String>,
    staged: Option<Staged>,
    dumps: Option<Dumps>,
}

impl Runner {
    /// A Runner keeping its state in `state_dir`, as it last saved it there.
    pub fn open(state_dir: &Path, password_file: Option<PathBuf>, port: u16) -> io::Result<Self> {
        let state_file = state_dir.join("backups.json");
        let state = match fs::read(&state_file) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(%error, path = %state_file.display(), "can't read when backups last ran; running them now");
                State::default()
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => State::default(),
            Err(error) => return Err(error),
        };
        // As restic's ls names them: absolute, with no links or `..`.
        let (copies_dir, dumps_dir) = {
            let state_dir = fs::canonicalize(state_dir)?;
            (state_dir.join("sqlite"), state_dir.join("couchdb"))
        };
        // Left by a run that was stopped with the daemon.
        sqlite::remove(&copies_dir)?;
        sqlite::remove(&dumps_dir)?;
        Ok(Self {
            password_file,
            port,
            state_file,
            cache_dir: state_dir.join("restic-cache"),
            copies_dir,
            dumps_dir,
            couchdb: None,
            state: Mutex::new(state),
            making: Arc::default(),
        })
    }

    /// Makes Backups dump their Databases from `couchdb`, if this Node runs
    /// one.
    pub fn with_couchdb(mut self, couchdb: Option<couchdb::Client>) -> Self {
        self.couchdb = couchdb;
        self
    }

    /// How each Backup last went at each destination.
    pub fn last_runs(&self) -> BTreeMap<BackupName, Runs> {
        self.state.lock().unwrap().runs.clone()
    }

    /// Forgets the runs of Backups, and destinations, other than
    /// `declared`, this Node's, `me`'s, and the repositories none of them
    /// sends to, so that one declared again starts afresh.
    pub fn forget_others(&self, declared: &BTreeMap<BackupName, Backup>, me: &NodeId) {
        let repositories: BTreeSet<Destination> = declared
            .values()
            .flat_map(|backup| &backup.destinations)
            .filter_map(|destination| repository_of(destination, me).ok())
            .collect();
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        let mut forgot = false;
        state.runs.retain(|name, runs| {
            let Some(backup) = declared.get(name) else {
                forgot = true;
                return false;
            };
            let before = runs.len();
            runs.retain(|destination, _| backup.destinations.contains(destination));
            forgot |= runs.len() != before;
            true
        });
        let before = state.found.len();
        state.found.retain(|found| repositories.contains(found));
        if forgot || state.found.len() != before {
            self.save(state);
        }
    }

    /// The destinations `backup`, named `name`, is due to take snapshots
    /// at, at `now`: those never tried, those its schedule has elapsed at
    /// since they last were, and those last missed, once they are to be
    /// tried again. Each one's next snapshot is kept as due by the schedule
    /// as it is now.
    pub async fn due(
        &self,
        name: &BackupName,
        backup: &Backup,
        now: Timestamp,
    ) -> Result<Vec<Destination>, String> {
        let runs = self.state.lock().unwrap().runs.get(name).cloned();
        let runs = runs.unwrap_or_default();
        let mut due = Vec::new();
        for destination in &backup.destinations {
            let Some(run) = runs.get(destination) else {
                due.push(destination.clone());
                continue;
            };
            // A success kept by an older version has no snapshot_at.
            let snapshot_at = run
                .snapshot_at
                .or_else(|| run.error.is_none().then_some(run.at));
            let next_due = match snapshot_at {
                Some(at) => schedule::next_after(&backup.schedule, at).await?,
                None => None,
            };
            if (snapshot_at, next_due) != (run.snapshot_at, run.next_due) {
                self.set_next_due(name, destination, snapshot_at, next_due);
            }
            let is_due = match &run.error {
                _ if run.retry_at().is_some_and(|at| at <= now) => true,
                // The latest try took the latest snapshot.
                None => next_due.is_some_and(|next| next <= now),
                Some(_) => schedule::next_after(&backup.schedule, run.at)
                    .await?
                    .is_some_and(|next| next <= now),
            };
            if is_due {
                due.push(destination.clone());
            }
        }
        Ok(due)
    }

    /// Keeps that the snapshot after `name`'s latest at `destination`,
    /// taken at `snapshot_at`, is due at `next_due`.
    fn set_next_due(
        &self,
        name: &BackupName,
        destination: &Destination,
        snapshot_at: Option<Timestamp>,
        next_due: Option<Timestamp>,
    ) {
        let mut state = self.state.lock().unwrap();
        let Some(run) = state
            .runs
            .get_mut(name)
            .and_then(|runs| runs.get_mut(destination))
        else {
            return;
        };
        run.snapshot_at = snapshot_at;
        run.next_due = next_due;
        self.save(&state);
    }

    /// Runs `backup`, named `name`, from this Node, `me`, at `destinations`,
    /// and keeps how it went at each as soon as it's known, so a run
    /// stopped partway keeps what it took. Its hook runs, and its
    /// databases are copied and dumped, once, and only if a destination's
    /// receiver answers, so a retry at one that is down doesn't redo them.
    /// `databases` are this Node's Database Declarations.
    pub async fn run(
        &self,
        name: &BackupName,
        backup: &Backup,
        databases: &BTreeMap<DatabaseName, DatabaseDeclaration>,
        destinations: &[Destination],
        me: &NodeId,
        tailnet: &Tailnet,
    ) -> Runs {
        tracing::info!(backup = %name, "taking a backup's snapshots");
        let keep = |destination: &Destination, taken, next_due| {
            let offline = tailnet
                .owned_devices()
                .any(|device| device.name == destination.node && device.online == Some(false));
            self.keep(name, destination, taken, next_due, offline)
        };
        let mut tried = Runs::new();
        let mut answering = Vec::new();
        for destination in destinations {
            match self.reach(destination, me, tailnet).await {
                Ok(addr) => answering.push((destination, addr)),
                Err(error) => {
                    let run = keep(destination, Err(error), None);
                    tried.insert(destination.clone(), run);
                }
            }
        }
        if answering.is_empty() {
            return tried;
        }
        let prepared = self.prepare(name, backup, databases).await;
        for (destination, addr) in answering {
            let taken = match &prepared {
                Ok(prepared) => {
                    self.snapshot_to(addr, destination, name, backup, me, prepared)
                        .await
                }
                Err(error) => Err(error.clone().into()),
            };
            let next_due = match taken {
                Ok(_) => schedule::next_after(&backup.schedule, Timestamp::now())
                    .await
                    .ok()
                    .flatten(),
                Err(_) => None,
            };
            let run = keep(destination, taken, next_due);
            tried.insert(destination.clone(), run);
        }
        tried
    }

    /// Where the receiver of `me`'s repository at `destination` serves
    /// it, once it answers.
    async fn reach(
        &self,
        destination: &Destination,
        me: &NodeId,
        tailnet: &Tailnet,
    ) -> Result<SocketAddr, Failure> {
        if self.password_file.is_none() {
            return Err(
                "this Node has no restic password file, so it can't take snapshots"
                    .to_owned()
                    .into(),
            );
        }
        let addr = receiver_address(destination, tailnet, self.port)?;
        let found = repository_of(destination, me)?;
        let known = self.state.lock().unwrap().found.contains(&found);
        if !probe(addr, found.path.as_str()).await? && known {
            return Err(gone(destination).into());
        }
        Ok(addr)
    }

    /// Runs `backup`'s hook, then copies its SQLite databases and dumps
    /// its Databases, declared in `databases`, if it has any, and works out
    /// what `name`'s snapshots take, failing if that's nothing.
    async fn prepare(
        &self,
        name: &BackupName,
        backup: &Backup,
        databases: &BTreeMap<DatabaseName, DatabaseDeclaration>,
    ) -> Result<Prepared, String> {
        let selected = self.select(&backup.databases, databases)?;
        if let Some(hook) = &backup.hook {
            run_hook(hook).await?;
        }
        let staged = if backup.sqlite.is_empty() {
            None
        } else {
            let dir = self.copies_dir.join(name.as_str());
            Some(sqlite::stage(&backup.sqlite, dir).await?)
        };
        let mut targets: Vec<String> = backup
            .paths
            .iter()
            .map(AbsPath::as_str)
            .filter(|path| {
                !staged
                    .as_ref()
                    .is_some_and(|staged| staged.is_live_file(path))
            })
            .map(str::to_owned)
            .collect();
        // Its directory is made only by a copy.
        if let Some(staged) = staged.as_ref().filter(|staged| !staged.copies.is_empty()) {
            targets.push(staged.dir.to_string_lossy().into_owned());
        }
        let dumps = match selected {
            Some((couchdb, selected)) => {
                let dir = self.dumps_dir.join(name.as_str());
                let dumps = dump::stage(couchdb, &selected, dir).await?;
                targets.push(dumps.dir.to_string_lossy().into_owned());
                Some(dumps)
            }
            None => None,
        };
        // Its paths are only databases, none of which it copied.
        if targets.is_empty() {
            let unread = staged.map(|staged| staged.unread.join("; "));
            return Err(match unread.filter(|unread| !unread.is_empty()) {
                Some(unread) => format!("nothing to snapshot: {}", shorten(&unread)),
                None => "nothing to snapshot: its databases are gone".to_owned(),
            });
        }
        Ok(Prepared {
            targets,
            staged,
            dumps,
        })
    }

    /// The local CouchDB and the Databases named in `names`, each with the
    /// one `declared` under its name, unless it names none.
    fn select(
        &self,
        names: &[DatabaseName],
        declared: &BTreeMap<DatabaseName, DatabaseDeclaration>,
    ) -> Result<Option<Selected<'_>>, String> {
        if names.is_empty() {
            return Ok(None);
        }
        let Some(couchdb) = &self.couchdb else {
            return Err(
                "databases: this Node doesn't run heighliner's local CouchDB; enable services.heighliner.databases"
                    .to_owned(),
            );
        };
        let selected = names
            .iter()
            .map(|name| match declared.get(name) {
                Some(declaration) => Ok((name.clone(), declaration.id)),
                None => Err(format!(
                    "databases: this Node declares no Database named {name} in its databases"
                )),
            })
            .collect::<Result<_, String>>()?;
        Ok(Some((couchdb, selected)))
    }

    /// Keeps that `name`'s try at `destination` just took a snapshot,
    /// missing what it says, if anything, after which the next is due at
    /// `next_due`, or why it didn't.
    fn keep(
        &self,
        name: &BackupName,
        destination: &Destination,
        taken: Result<Option<String>, Failure>,
        next_due: Option<Timestamp>,
        offline: bool,
    ) -> DestinationRun {
        match &taken {
            Ok(None) => tracing::info!(backup = %name, %destination, "took a snapshot"),
            Ok(Some(missing)) => {
                tracing::warn!(backup = %name, %destination, %missing, "took a snapshot missing files")
            }
            Err(Failure::Unreachable(_)) if offline => {
                tracing::info!(backup = %name, %destination, "waiting for the receiver to come online")
            }
            Err(Failure::Unreachable(error) | Failure::Other(error)) => {
                tracing::warn!(backup = %name, %destination, %error, "couldn't take a snapshot")
            }
        }
        let mut state = self.state.lock().unwrap();
        let runs = state.runs.entry(name.clone()).or_default();
        let at = Timestamp::now();
        let last = runs.get(destination);
        let run = match taken {
            Ok(missing) => DestinationRun {
                at,
                error: None,
                miss: None,
                missing,
                failures: 0,
                snapshot_at: Some(at),
                next_due,
            },
            Err(error) => {
                let (message, miss) = match error {
                    Failure::Other(message) => (message, Miss::Other),
                    Failure::Unreachable(message) if offline => (
                        message,
                        Miss::Offline {
                            tries: last
                                .map_or(0, DestinationRun::offline_tries)
                                .saturating_add(1),
                        },
                    ),
                    Failure::Unreachable(message) => (message, Miss::Unreachable),
                };
                DestinationRun {
                    at,
                    miss: Some(miss),
                    error: Some(message),
                    missing: last.and_then(|run| run.missing.clone()),
                    failures: if matches!(miss, Miss::Offline { .. }) {
                        0
                    } else {
                        last.map_or(0, |run| run.failures).saturating_add(1)
                    },
                    snapshot_at: last.and_then(|run| run.snapshot_at),
                    next_due: last.and_then(|run| run.next_due),
                }
            }
        };
        runs.insert(destination.clone(), run.clone());
        self.save(&state);
        run
    }

    fn save(&self, state: &State) {
        let saved = serde_json::to_vec(state).expect("the state serializes");
        if let Err(error) = crate::atomic::write(&self.state_file, &saved, 0o600) {
            tracing::warn!(%error, path = %self.state_file.display(), "can't save when backups last ran");
        }
    }

    /// Takes a snapshot in `me`'s repository at `destination`, served at
    /// `addr`, made first if it doesn't exist and never has, and says what
    /// it is missing, if anything, of what's `prepared`.
    async fn snapshot_to(
        &self,
        addr: SocketAddr,
        destination: &Destination,
        name: &BackupName,
        backup: &Backup,
        me: &NodeId,
        prepared: &Prepared,
    ) -> Result<Option<String>, Failure> {
        let staged = prepared.staged.as_ref();
        let found = repository_of(destination, me)?;
        let path = found.path.as_str();
        let repository = format!("rest:http://{addr}{path}/");
        let is_known = || self.state.lock().unwrap().found.contains(&found);
        // Only a repository not yet found may be made, by one Backup at a
        // time, so whether it's been found is asked again on this one's turn.
        let mut making = None;
        if !is_known() {
            let turn = self.making.clone().lock_owned().await;
            if !is_known() {
                making = Some(turn);
            }
        }
        // Asked again, though the run asked first: the repository may have
        // been made since, by another Backup while this one waited its turn.
        match (probe(addr, path).await?, making) {
            (true, None) => {}
            (false, None) => return Err(gone(destination).into()),
            (found_there, Some(making)) => {
                let making = if found_there {
                    making
                } else {
                    // Made in a task of its own, which a stopped run
                    // doesn't stop, since a repository half made can't be
                    // made again.
                    let init = self.restic_command(&repository, &["init"]);
                    let (making, init) = tokio::spawn(async move {
                        let init = restic_output(init).await;
                        (making, init)
                    })
                    .await
                    .map_err(|error| format!("can't make the repository: {error}"))?;
                    let init = init?;
                    if !init.status.success() {
                        let output = tail(&init);
                        let hint = match output.contains("already contains keys") {
                            true => format!(
                                "; {path} on {node} has keys but no config, as when making it stopped partway or its config was lost. Restore {path}/config from a copy if there is one; else move {path} aside on {node}, and a new repository will be made",
                                node = destination.node
                            ),
                            false => String::new(),
                        };
                        return Err(format!("can't make the repository: {output}{hint}").into());
                    }
                    making
                };
                let mut state = self.state.lock().unwrap();
                state.found.insert(found);
                self.save(&state);
                drop(making);
            }
        }
        let tag = snapshot_tag(name);
        // Waiting for the receiver's retention, which locks the repository.
        let mut args = vec![
            "backup",
            "--json",
            "--retry-lock",
            "1h",
            "--host",
            me.as_str(),
            "--tag",
            &tag,
        ];
        args.extend(["--exclude-if-present", REPOSITORY_MARKER]);
        for exclude in &backup.excludes {
            args.extend(["--exclude", exclude]);
        }
        let live = staged.map(Staged::excludes).unwrap_or_default();
        for exclude in &live {
            args.extend(["--exclude", exclude]);
        }
        args.push("--");
        args.extend(prepared.targets.iter().map(String::as_str));
        let output = self.restic(&repository, &args).await?;
        let missing = match output.status.code() {
            Some(0) => None,
            Some(INCOMPLETE) => Some(restic_tail(&output)),
            _ => return Err(restic_tail(&output).into()),
        };
        let left_out = self.left_out(&repository, &output, prepared).await;
        // Its own notes last, which shortening keeps.
        let unread = staged.into_iter().flat_map(|staged| &staged.unread);
        let missing: Vec<&str> = missing
            .as_deref()
            .into_iter()
            .chain(left_out.as_deref())
            .chain(unread.map(String::as_str))
            .collect();
        Ok((!missing.is_empty()).then(|| shorten(&missing.join("; "))))
    }

    /// What of `prepared`'s database copies and dumps the snapshot in
    /// `repository` that `backup`, restic's output, says it took left out,
    /// as its excludes may, if anything.
    async fn left_out(
        &self,
        repository: &str,
        backup: &Output,
        prepared: &Prepared,
    ) -> Option<String> {
        let staged = (prepared.staged.as_ref()).filter(|staged| !staged.copies.is_empty());
        let dumps = prepared.dumps.as_ref();
        let dirs: Vec<String> = (staged.map(|staged| &staged.dir).into_iter())
            .chain(dumps.map(|dumps| &dumps.dir))
            .map(|dir| dir.to_string_lossy().into_owned())
            .collect();
        if dirs.is_empty() {
            return None;
        }
        let unchecked =
            |why: String| Some(format!("can't check its database copies are in it: {why}"));
        let Some(snapshot) = String::from_utf8_lossy(&backup.stdout)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find_map(|line| Some(line.get("snapshot_id")?.as_str()?.to_owned()))
        else {
            return unchecked("restic didn't say which snapshot it took".to_owned());
        };
        // Waiting, as the snapshot did, for the receiver's retention.
        let mut args = vec![
            "ls",
            "--json",
            "--recursive",
            "--retry-lock",
            "1h",
            &snapshot,
            "--",
        ];
        args.extend(dirs.iter().map(String::as_str));
        let listed = match self.restic(repository, &args).await {
            Ok(listed) if listed.status.success() => listed,
            Ok(listed) => return unchecked(restic_tail(&listed)),
            Err(error) => return unchecked(error),
        };
        let taken: BTreeSet<String> = String::from_utf8_lossy(&listed.stdout)
            .lines()
            .filter_map(|line| {
                let node: serde_json::Value = serde_json::from_str(line).ok()?;
                Some(node.get("path")?.as_str()?.to_owned())
            })
            .collect();
        let is_taken = |path: &Path| taken.contains(path.to_string_lossy().as_ref());
        let copies: Vec<String> = (staged.into_iter())
            .flat_map(|staged| {
                (staged.copies.iter())
                    .filter(|copy| !is_taken(copy))
                    .filter_map(|copy| copy.strip_prefix(&staged.dir).ok())
            })
            .map(|database| format!("/{}", database.display()))
            .collect();
        let dumps: Vec<&str> = (dumps.into_iter())
            .flat_map(|dumps| &dumps.files)
            .filter(|(dump, _)| !is_taken(dump))
            .map(|(_, database)| database.as_str())
            .collect();
        let left_out: Vec<String> = [("copies", copies.join(", ")), ("dumps", dumps.join(", "))]
            .into_iter()
            .filter(|(_, databases)| !databases.is_empty())
            .map(|(what, databases)| {
                format!("it's missing the {what} of its databases {databases}; do its excludes leave them out?")
            })
            .collect();
        (!left_out.is_empty()).then(|| left_out.join("; "))
    }

    async fn restic(&self, repository: &str, args: &[&str]) -> Result<Output, String> {
        restic_output(self.restic_command(repository, args)).await
    }

    fn restic_command(&self, repository: &str, args: &[&str]) -> Command {
        restic_command(
            repository,
            args,
            self.password_file.as_deref(),
            &self.cache_dir,
        )
    }
}

/// restic, run with `args` on `repository`, with the password in
/// `password_file`, if given, and its cache in `cache_dir`. It is killed if
/// dropped.
pub(super) fn restic_command(
    repository: &str,
    args: &[&str],
    password_file: Option<&Path>,
    cache_dir: &Path,
) -> Command {
    let mut command = Command::new("restic");
    command
        .arg("--quiet")
        .args(args)
        .env("RESTIC_REPOSITORY", repository)
        .envs(password_file.map(|path| ("RESTIC_PASSWORD_FILE", path)))
        .env("RESTIC_CACHE_DIR", cache_dir)
        .kill_on_drop(true);
    command
}

/// What restic, run as `command`, said.
pub(super) async fn restic_output(mut command: Command) -> Result<Output, String> {
    command
        .output()
        .await
        .map_err(|error| format!("can't run restic: {error}"))
}

/// Why no snapshot can be taken at `destination`, whose repository was
/// found there before but isn't now.
fn gone(destination: &Destination) -> String {
    format!(
        "the repository it took snapshots in at {destination} is gone; if it was on a disk, is the disk mounted? To start one afresh there, take {destination} out of this Node's Backups for a few minutes, then put it back"
    )
}

/// `me`'s repository at `destination`, as a Node and path.
fn repository_of(destination: &Destination, me: &NodeId) -> Result<Destination, String> {
    let path = AbsPath::new(destination.repository(me)).map_err(|error| error.to_string())?;
    Ok(Destination {
        node: destination.node.clone(),
        path,
    })
}

/// Runs `hook` in a process group of its own, which is killed when it
/// exits, takes longer than [`HOOK_TIMEOUT`] or the run is stopped, so that
/// nothing it started, such as a database dump, outlives it.
async fn run_hook(hook: &str) -> Result<(), String> {
    /// The process group led by the hook, killed once.
    struct Group(Option<rustix::process::Pid>);
    impl Group {
        fn kill(&mut self) {
            if let Some(group) = self.0.take() {
                let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
            }
        }
    }
    impl Drop for Group {
        fn drop(&mut self) {
            self.kill();
        }
    }
    let mut child = Command::new(hook)
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| format!("can't run its hook {hook}: {error}"))?;
    let mut group = Group(
        child
            .id()
            .and_then(|id| rustix::process::Pid::from_raw(id.try_into().ok()?)),
    );
    let (stdout, stderr) = (child.stdout.take(), child.stderr.take());
    let ran = async {
        let wait = async {
            let status = child.wait().await;
            // What it left running goes with it, so its output ends. While
            // any of it runs, the group's ID can't be another's.
            group.kill();
            status
        };
        let (status, stdout, stderr) = tokio::join!(wait, read_tail(stdout), read_tail(stderr));
        status.map(|status| Output {
            status,
            stdout,
            stderr,
        })
    };
    let output = match tokio::time::timeout(HOOK_TIMEOUT, ran).await {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => return Err(format!("can't run its hook {hook}: {error}")),
        Err(_) => {
            return Err(format!(
                "its hook {hook} didn't finish within {} minutes",
                HOOK_TIMEOUT.as_secs() / 60
            ));
        }
    };
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "its hook {hook} failed ({}): {}",
            output.status,
            tail(&output)
        ))
    }
}

/// The end of what `pipe` gives, if there is one, as much as [`tail`]
/// keeps, so a hook that writes a dump to its output isn't held in memory.
async fn read_tail(pipe: Option<impl AsyncRead + Unpin>) -> Vec<u8> {
    // A character takes up to 4 bytes.
    const KEPT: usize = KEPT_OUTPUT * 4;
    let mut kept = Vec::new();
    if let Some(mut pipe) = pipe {
        let mut read = [0; 8192];
        while let Ok(n @ 1..) = pipe.read(&mut read).await {
            kept.extend_from_slice(&read[..n]);
            kept.drain(..kept.len().saturating_sub(KEPT));
        }
    }
    kept
}

/// Where the receiver of `destination`, which may be this Node, serves its
/// repositories.
pub fn receiver_address(
    destination: &Destination,
    tailnet: &Tailnet,
    port: u16,
) -> Result<SocketAddr, String> {
    let device = std::iter::once(tailnet.me())
        .chain(tailnet.owned_devices())
        .find(|device| device.name == destination.node)
        .ok_or_else(|| format!("no Node named {} is on the tailnet", destination.node))?;
    let ip = device
        .ips
        .iter()
        .find(|ip| ip.is_ipv4())
        .or(device.ips.first())
        .ok_or_else(|| format!("{} has no Tailscale address", destination.node))?;
    Ok(SocketAddr::new(*ip, port))
}

/// Whether the repository at `path` exists on the receiver at `addr`. A
/// receiver that refuses says why here, which restic wouldn't show.
async fn probe(addr: SocketAddr, path: &str) -> Result<bool, Failure> {
    let ask = async {
        let stream = TcpStream::connect(addr).await?;
        crate::http::get(stream, &addr.to_string(), &format!("{path}/config")).await
    };
    let (status, body) = tokio::time::timeout(PROBE_TIMEOUT, ask)
        .await
        .map_err(|_| Failure::Unreachable(format!("the receiver at {addr} isn't answering")))?
        .map_err(|error| {
            Failure::Unreachable(format!("can't reach the receiver at {addr}: {error}"))
        })?;
    match status.as_u16() {
        200 => Ok(true),
        404 => Ok(false),
        _ => Err(format!(
            "the receiver refused ({status}): {}",
            String::from_utf8_lossy(&body).trim()
        )
        .into()),
    }
}

/// The end of what a command wrote, errors last.
pub(super) fn tail(output: &Output) -> String {
    shorten(&format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    ))
}

/// [`tail`] of restic run with `--json`, its messages as text.
fn restic_tail(output: &Output) -> String {
    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    // restic reports a file it can't read both as it scans and as it
    // reads, so each is kept once.
    let mut said = BTreeSet::new();
    let text: Vec<String> = stdout
        .lines()
        .chain(stderr.lines())
        .filter_map(as_text)
        .filter(|line| said.insert(line.clone()))
        .collect();
    shorten(&text.join("\n"))
}

/// The end of `text`, as much as is kept.
fn shorten(text: &str) -> String {
    let text = text.trim();
    match text.char_indices().rev().nth(KEPT_OUTPUT) {
        Some((start, _)) => format!("…{}", &text[start..]),
        None if text.is_empty() => "it said nothing".to_owned(),
        None => text.to_owned(),
    }
}

/// `line`, of a command's output, as text: a restic JSON message as what
/// it says, or none for one that only reports progress.
fn as_text(line: &str) -> Option<String> {
    let Ok(message) = serde_json::from_str::<serde_json::Value>(line) else {
        return Some(line.to_owned());
    };
    let text = |value: Option<&serde_json::Value>| value?.as_str().map(str::to_owned);
    match text(message.get("message_type")).as_deref() {
        Some("error") => {
            let error = text(message.get("error").and_then(|error| error.get("message")))?;
            Some(match text(message.get("item")) {
                Some(item) if !error.contains(&item) => format!("{item}: {error}"),
                _ => error,
            })
        }
        Some("exit_error") => text(message.get("message")),
        Some(_) => None,
        None => Some(line.to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;

    use tokio::net::TcpListener;

    use super::*;
    use crate::backup::receiver::{self, Receiver};
    use crate::tailscale::fake::device;
    use crate::tailscale::{Identity, UserId};

    /// Serves `receiver` as if every caller were `node`.
    async fn serve_as(receiver: &Arc<Receiver>, node: &NodeId) -> SocketAddr {
        let identity = Identity {
            node: node.clone(),
            name: node.as_str().to_owned(),
            user: UserId::new(1),
            tagged: false,
        };
        let router = receiver::router(receiver.clone()).layer(axum::Extension(identity));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await });
        addr
    }

    /// alpha, with nas at 127.0.0.1, where tests serve a receiver.
    fn tailnet() -> Tailnet {
        let me = device("alpha", UserId::new(1), "100.64.0.1");
        let nas = device("nas", UserId::new(1), "127.0.0.1");
        Tailnet::new(me, vec![nas]).unwrap()
    }

    async fn status(addr: SocketAddr, path: &str) -> u16 {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (status, _) = crate::http::get(stream, "localhost", path).await.unwrap();
        status.as_u16()
    }

    async fn wait_for(socket: &Path) {
        for _ in 0..100 {
            if socket.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} never appeared", socket.display());
    }

    /// Writes a shell script at `path` from another process: a file this
    /// one held open for writing would be inherited by any child forked
    /// meanwhile on another thread, and couldn't be run ("Text file busy").
    fn script(path: &Path, body: &str) {
        let written = std::process::Command::new("sh")
            .args([
                "-c",
                r#"printf '#!/bin/sh\n%s' "$1" >"$2" && chmod 755 "$2""#,
            ])
            .args(["sh", body])
            .arg(path)
            .status()
            .unwrap();
        assert!(written.success());
    }

    fn abs(path: &Path) -> AbsPath {
        AbsPath::new(path.to_str().unwrap()).unwrap()
    }

    fn errors(runs: &Runs) -> Vec<(String, Option<String>)> {
        runs.iter()
            .map(|(destination, run)| (destination.to_string(), run.error.clone()))
            .collect()
    }

    #[tokio::test]
    async fn database_dumps_go_in_snapshots_and_restore() {
        use crate::couchdb::test_instance::CouchDb;
        use crate::database::DatabaseId;
        use hyper::Method;

        let notes_id: DatabaseId = "dd7d9254-577f-44a8-a71c-2b25ec016a71".parse().unwrap();
        let tasks_id: DatabaseId = "0f8fad5b-d9cb-469f-a165-70867728950e".parse().unwrap();
        let (notes, tasks) = (
            DatabaseName::new("notes").unwrap(),
            DatabaseName::new("tasks").unwrap(),
        );
        let couch = CouchDb::start().await;
        for (name, id) in [(&notes, notes_id), (&tasks, tasks_id)] {
            couch.client.claim(name, id).await.unwrap().unwrap();
        }
        let conflict = serde_json::json!({"new_edits": false, "docs": [
            {"_id": "c", "_rev": "1-aaa", "v": 1},
            {"_id": "c", "_rev": "1-bbb", "v": 2},
            {"_id": "_design/app", "_rev": "1-ccc", "views": {}},
        ]});
        couch
            .send(Method::POST, "/notes/_bulk_docs", &conflict.to_string())
            .await;
        couch
            .send(Method::PUT, "/tasks/t", r#"{"done":false}"#)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let (state, data, dest) = (
            dir.path().join("s"),
            dir.path().join("data"),
            dir.path().join("dest"),
        );
        for dir in [&state, &data, &dest] {
            fs::create_dir(dir).unwrap();
        }
        fs::write(data.join("file"), "kept").unwrap();
        let password = dir.path().join("password");
        fs::write(&password, "secret").unwrap();
        let (dest, tailnet) = (abs(&dest), tailnet());
        let alpha = tailnet.me().id.clone();
        let receiver = Arc::new(Receiver::new(state.clone()));
        receiver.serve(BTreeMap::from([(
            dest.clone(),
            BTreeSet::from([alpha.clone()]),
        )]));
        wait_for(&state.join("receiver-0.sock")).await;
        let as_alpha = serve_as(&receiver, &alpha).await;
        let open = |couchdb: Option<couchdb::Client>| {
            Runner::open(&state, Some(password.clone()), as_alpha.port())
                .unwrap()
                .with_couchdb(couchdb)
        };
        let runner = open(Some(couch.client.clone()));
        let nas: Destination = format!("nas:{dest}").parse().unwrap();
        let declared = |pairs: &[(&DatabaseName, DatabaseId)]| -> BTreeMap<_, _> {
            pairs
                .iter()
                .map(|(name, id)| {
                    let declaration = DatabaseDeclaration {
                        id: *id,
                        paused: true,
                    };
                    ((*name).clone(), declaration)
                })
                .collect()
        };
        // Paused only stops replication: the Database is still backed up.
        let databases = declared(&[(&notes, notes_id), (&tasks, tasks_id)]);
        let name = BackupName::new("db").unwrap();
        let mut only = Backup::new(Vec::new(), vec![nas.clone()]);
        only.databases = vec![notes.clone(), tasks.clone()];
        only.check().unwrap();
        let at = std::slice::from_ref(&nas);
        let run =
            async |runner: &Runner,
                   backup: &Backup,
                   databases: &BTreeMap<DatabaseName, DatabaseDeclaration>| {
                runner
                    .run(&name, backup, databases, at, &alpha, &tailnet)
                    .await
                    .remove(&nas)
                    .unwrap()
            };
        let taken = run(&runner, &only, &databases).await;
        assert_eq!((taken.error, taken.missing), (None, None));
        assert!(!state.join("couchdb/db").exists(), "the dumps are removed");

        let on_disk = crate::backup::repository(&dest, &alpha);
        let restic = |args: &'static [&'static str]| {
            let (runner, on_disk) = (&runner, &on_disk);
            async move {
                let output = runner.restic(on_disk, args).await.unwrap();
                assert!(output.status.success(), "{}", tail(&output));
                String::from_utf8(output.stdout).unwrap()
            }
        };
        let dumps = format!("{}/couchdb/db", fs::canonicalize(&state).unwrap().display());
        let files = |listed: String| -> BTreeSet<String> {
            listed
                .lines()
                .filter(|line| line.ends_with(".ndjson") || line.contains("/data/"))
                .map(str::to_owned)
                .collect()
        };
        let (notes_dump, tasks_dump) = (
            format!("{dumps}/notes.ndjson"),
            format!("{dumps}/tasks.ndjson"),
        );
        assert_eq!(
            files(restic(&["ls", "latest"]).await),
            BTreeSet::from([notes_dump.clone(), tasks_dump.clone()])
        );
        // What the snapshot holds restores the Database as it was.
        let output = runner
            .restic(&on_disk, &["dump", "latest", &notes_dump])
            .await
            .unwrap();
        let dumped = String::from_utf8(output.stdout).unwrap();
        let mut lines: Vec<&str> = dumped.lines().collect();
        let end: serde_json::Value = serde_json::from_str(lines.pop().unwrap()).unwrap();
        let header: serde_json::Value = serde_json::from_str(lines.remove(0)).unwrap();
        assert_eq!(header["database"], notes_id.to_string());
        assert_eq!(end, serde_json::json!({"end": true, "revisions": 3}));
        couch.send(Method::PUT, "/restored", "").await;
        let body = format!(r#"{{"new_edits":false,"docs":[{}]}}"#, lines.join(","));
        couch
            .send(Method::POST, "/restored/_bulk_docs", &body)
            .await;
        let leaves = |db: &'static str| {
            let couch = &couch;
            async move {
                let ids = r#"{"docs":[{"id":"c"},{"id":"_design/app"}]}"#;
                let path = format!("/{db}/_bulk_get?revs=true");
                couch.send(Method::POST, &path, ids).await
            }
        };
        assert_eq!(leaves("restored").await, leaves("notes").await);

        // Mixed with paths, both are taken.
        let mut mixed = Backup::new(vec![abs(&data)], vec![nas.clone()]);
        mixed.databases = vec![notes.clone()];
        let taken = run(&runner, &mixed, &databases).await;
        assert_eq!((taken.error, taken.missing), (None, None));
        let data_file = format!("{}/file", data.display());
        let listed = restic(&["ls", "latest"]).await;
        assert!(listed.lines().any(|line| line == data_file), "{listed}");
        assert!(listed.lines().any(|line| line == notes_dump), "{listed}");

        // Excludes leaving out a dump take a snapshot that says so.
        let mut excluding = mixed.clone();
        excluding.excludes = vec!["*.ndjson".into()];
        let taken = run(&runner, &excluding, &databases).await;
        assert_eq!(
            taken.missing.as_deref(),
            Some("it's missing the dumps of its databases notes; do its excludes leave them out?")
        );

        // A Database that can't be dumped takes no snapshot.
        let snapshots = || async {
            let listed = restic(&["snapshots", "--json"]).await;
            serde_json::from_str::<Vec<serde_json::Value>>(&listed)
                .unwrap()
                .len()
        };
        let before = snapshots().await;
        let swapped = declared(&[(&notes, tasks_id), (&tasks, notes_id)]);
        mixed.databases.push(tasks.clone());
        for (runner, databases, error) in [
            (
                &runner,
                declared(&[(&notes, notes_id)]),
                "databases: this Node declares no Database named tasks in its databases".to_owned(),
            ),
            (
                &runner,
                swapped,
                format!("can't dump the database notes: the local CouchDB has no database notes marked as holding Database {tasks_id}; the daemon's log says why it couldn't place it"),
            ),
            (
                &open(None),
                databases.clone(),
                "databases: this Node doesn't run heighliner's local CouchDB; enable services.heighliner.databases".to_owned(),
            ),
        ] {
            let taken = run(runner, &mixed, &databases).await;
            assert_eq!(taken.error, Some(error));
        }
        assert_eq!(snapshots().await, before);
    }

    #[tokio::test]
    async fn snapshots_go_through_the_receiver_append_only() {
        let dir = tempfile::tempdir().unwrap();
        let (state, data) = (dir.path().join("s"), dir.path().join("data"));
        // The repositories are in the paths backed up, and left out, but
        // nothing else beside them.
        let dest = data.join("dest");
        for dir in [&state, &data, &dest] {
            fs::create_dir(dir).unwrap();
        }
        fs::write(data.join("notes"), "hello").unwrap();
        fs::write(dest.join("beside"), "kept").unwrap();
        // A database its app has open, mid-write, with its WAL beside it.
        let app_db = data.join("app.db");
        let app = rusqlite::Connection::open(&app_db).unwrap();
        app.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
            .unwrap();
        app.execute_batch("CREATE TABLE t (n); INSERT INTO t VALUES (7);")
            .unwrap();
        let password = dir.path().join("password");
        fs::write(&password, "secret").unwrap();
        let dest = abs(&dest);
        let tailnet = tailnet();
        let alpha = tailnet.me().id.clone();
        let beta = NodeId::new("n-beta").unwrap();

        let receiver = Arc::new(Receiver::new(state.clone()));
        receiver.serve(BTreeMap::from([(
            dest.clone(),
            BTreeSet::from([alpha.clone()]),
        )]));
        wait_for(&state.join("receiver-0.sock")).await;
        let as_alpha = serve_as(&receiver, &alpha).await;
        let as_beta = serve_as(&receiver, &beta).await;

        let runner = Runner::open(&state, Some(password), as_alpha.port()).unwrap();
        let name = BackupName::new("docs").unwrap();
        let mut backup = Backup::new(
            vec![abs(&data)],
            vec![
                format!("nas:{dest}").parse().unwrap(),
                "laptop:/b".parse().unwrap(),
            ],
        );
        // Past, so only first tries and retries are due.
        backup.schedule = "2000-01-01".into();
        backup.sqlite = vec![abs(&data.join("*.db"))];
        // Named as a path, the live database is still left out.
        backup.paths.push(abs(&app_db));
        let (nas, laptop) = (
            backup.destinations[0].clone(),
            backup.destinations[1].clone(),
        );
        let run = |destinations: Vec<Destination>| {
            let (runner, name, backup, alpha, tailnet) =
                (&runner, &name, &backup, &alpha, &tailnet);
            async move {
                runner
                    .run(
                        name,
                        backup,
                        &BTreeMap::new(),
                        &destinations,
                        alpha,
                        tailnet,
                    )
                    .await
            }
        };
        // The first makes the repository; laptop isn't on the tailnet.
        let first = run(backup.destinations.clone()).await;
        assert_eq!(
            errors(&first),
            [
                (
                    laptop.to_string(),
                    Some("no Node named laptop is on the tailnet".to_owned())
                ),
                (nas.to_string(), None),
            ]
        );
        assert_eq!(first[&laptop].failures, 1);
        let repository = repository_of(&nas, &alpha).unwrap();
        assert!(runner.state.lock().unwrap().found.contains(&repository));
        // A destination added since is due at once; laptop's retry isn't
        // put off by the added one's run.
        let mut added = backup.clone();
        let new: Destination = "nas:/new".parse().unwrap();
        added.destinations.push(new.clone());
        let at = first[&nas].at;
        let due = runner.due(&name, &added, at).await.unwrap();
        assert_eq!(due, std::slice::from_ref(&new));
        runner
            .run(&name, &added, &BTreeMap::new(), &due, &alpha, &tailnet)
            .await;
        assert_eq!(runner.last_runs()[&name][&laptop], first[&laptop]);
        // Taken out again, it is forgotten, so it's new if put back.
        runner.forget_others(&BTreeMap::from([(name.clone(), backup.clone())]), &alpha);
        assert_eq!(runner.last_runs()[&name], first);
        // Only laptop is tried again, and nas keeps its snapshot's run.
        let retry = first[&laptop].at.saturating_add(RETRY_AFTER);
        let due = runner.due(&name, &backup, retry).await.unwrap();
        assert_eq!(due, std::slice::from_ref(&laptop));
        let second = run(due).await;
        assert_eq!(runner.last_runs()[&name][&nas], first[&nas]);
        let missed = &second[&laptop];
        assert_eq!(missed.failures, 2);
        assert_eq!(
            missed.retry_at(),
            Some(missed.at.saturating_add(RETRY_AFTER * 2))
        );
        // A hook failing fails only the destinations tried.
        let mut hooked = backup.clone();
        hooked.hook = Some("false".into());
        let third = runner
            .run(
                &name,
                &hooked,
                &BTreeMap::new(),
                std::slice::from_ref(&nas),
                &alpha,
                &tailnet,
            )
            .await;
        assert_eq!(runner.last_runs()[&name][&laptop], second[&laptop]);
        let error = third[&nas].error.as_deref().unwrap();
        assert!(error.contains("hook false failed"), "{error}");
        // Found, the repository takes another snapshot.
        let fourth = run(vec![nas.clone()]).await;
        assert_eq!(errors(&fourth), [(nas.to_string(), None)]);
        // Its copy is in it, so it misses nothing.
        assert_eq!(fourth[&nas].missing, None);
        assert_eq!(first[&nas].missing, None);
        // Its database copies are gone once the run ends.
        assert!(!state.join("sqlite/docs").exists());

        let on_disk = crate::backup::repository(&dest, &alpha);
        let listed = runner
            .restic(&on_disk, &["snapshots", "--json"])
            .await
            .unwrap();
        assert!(listed.status.success(), "{}", tail(&listed));
        let snapshots: Vec<serde_json::Value> = serde_json::from_slice(&listed.stdout).unwrap();
        assert_eq!(snapshots.len(), 2);
        assert_eq!(snapshots[0]["hostname"], alpha.as_str());
        assert_eq!(
            snapshots[0]["tags"],
            serde_json::json!(["heighliner-backup=docs"])
        );
        let files = runner.restic(&on_disk, &["ls", "latest"]).await.unwrap();
        let files = String::from_utf8_lossy(&files.stdout);
        assert!(files.contains("/notes"), "{files}");
        // The database's copy is taken, at its path under the copies'
        // directory, and its live files aren't.
        let lines: BTreeSet<&str> = files.lines().collect();
        let app_db = app_db.to_str().unwrap();
        let copy = format!("{}/sqlite/docs{app_db}", state.display());
        assert!(lines.contains(copy.as_str()), "{files}");
        for live in [app_db.to_owned(), format!("{app_db}-wal")] {
            assert!(Path::new(&live).exists(), "{live}");
            assert!(!lines.contains(live.as_str()), "{files}");
        }
        let dumped = runner
            .restic(&on_disk, &["dump", "latest", &copy])
            .await
            .unwrap();
        let restored = dir.path().join("restored.db");
        fs::write(&restored, &dumped.stdout).unwrap();
        let restored = rusqlite::Connection::open(&restored).unwrap();
        let n: i64 = restored
            .query_row("SELECT n FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(n, 7);
        drop(app);
        assert!(files.contains("/dest/beside"), "{files}");
        assert!(!files.contains(&format!("/dest/{alpha}/config")), "{files}");

        // The source can't delete what it sent.
        let id = snapshots[0]["id"].as_str().unwrap();
        let remote = format!("rest:http://{as_alpha}{on_disk}/");
        let forget = runner.restic(&remote, &["forget", id]).await.unwrap();
        assert!(!forget.status.success(), "{}", tail(&forget));
        assert!(tail(&forget).contains("403"), "{}", tail(&forget));

        // Nor can another Node reach it, or a path out of it.
        let config = format!("{on_disk}/config");
        assert_eq!(status(as_alpha, &config).await, 200);
        assert_eq!(status(as_beta, &config).await, 403);
        for beyond in [
            format!("{on_disk}/../{beta}/config"),
            format!("{on_disk}/{beta}/config"),
            format!("{on_disk}/data/ab/{id}"),
            format!("{on_disk}/keys/x"),
        ] {
            assert_eq!(status(as_alpha, &beyond).await, 400, "{beyond}");
        }
        assert_eq!(
            status(as_alpha, &format!("/elsewhere/{alpha}/config")).await,
            403
        );

        // Excludes leaving out a copy take a snapshot that says it's
        // missing the database, as does a directory it can't look in.
        let mut excluding = backup.clone();
        excluding.excludes = vec!["**/*.db".into()];
        let locked = dir.path().join("locked");
        fs::create_dir(&locked).unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
        excluding.sqlite.push(abs(&locked.join("*.db")));
        let taken = runner
            .run(
                &name,
                &excluding,
                &BTreeMap::new(),
                std::slice::from_ref(&nas),
                &alpha,
                &tailnet,
            )
            .await;
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(taken[&nas].error, None);
        let missing = taken[&nas].missing.as_deref().unwrap();
        assert!(
            missing.contains("do its excludes leave them out") && missing.contains(app_db),
            "{missing}"
        );
        let locked = locked.to_str().unwrap();
        assert!(
            missing.contains(&format!("can't look for databases matching {locked}/*.db")),
            "{missing}"
        );

        // With its paths gone and no databases copied, as on a disk that
        // isn't mounted, it takes no snapshot of nothing.
        let mut unmounted = backup.clone();
        let away = dir.path().join("unmounted");
        unmounted.paths = vec![abs(&away)];
        unmounted.sqlite = vec![abs(&away.join("*.db"))];
        let taken = runner
            .run(
                &name,
                &unmounted,
                &BTreeMap::new(),
                std::slice::from_ref(&nas),
                &alpha,
                &tailnet,
            )
            .await;
        assert!(taken[&nas].error.is_some(), "{:?}", taken[&nas]);

        // With only a database it can't read, it fails, saying why.
        let only = dir.path().join("only.db");
        fs::write(&only, "").unwrap();
        fs::set_permissions(&only, fs::Permissions::from_mode(0o000)).unwrap();
        let mut unreadable = backup.clone();
        unreadable.paths = vec![abs(&only)];
        unreadable.sqlite = vec![abs(&only)];
        let taken = runner
            .run(
                &name,
                &unreadable,
                &BTreeMap::new(),
                std::slice::from_ref(&nas),
                &alpha,
                &tailnet,
            )
            .await;
        fs::set_permissions(&only, fs::Permissions::from_mode(0o644)).unwrap();
        let error = taken[&nas].error.as_deref().unwrap_or_default();
        assert!(
            error.contains("can't read the database") && error.contains("only.db"),
            "{:?}",
            taken[&nas]
        );

        // A repository it found, gone, isn't made again, as on a disk that
        // isn't mounted.
        fs::rename(&on_disk, dir.path().join("away")).unwrap();
        let gone = run(vec![nas.clone()]).await;
        assert!(
            errors(&gone)[0].1.as_ref().unwrap().contains("is gone"),
            "{gone:?}"
        );
        assert!(!Path::new(&on_disk).exists());

        // A directory no Backup sends to any more is no longer served.
        receiver.serve(BTreeMap::new());
        assert_eq!(status(as_alpha, &config).await, 403);
    }

    #[tokio::test]
    async fn the_next_snapshot_is_due_by_the_schedule_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let runner = Runner::open(dir.path(), None, 0).unwrap();
        let name = BackupName::new("docs").unwrap();
        let nas: Destination = "nas:/b".parse().unwrap();
        let mut backup = Backup::new(vec![AbsPath::new("/a").unwrap()], vec![nas.clone()]);
        // 2026-01-01T10:00:00Z, kept by an older version, which kept no
        // snapshot_at.
        let at = Timestamp::from_millis(1_767_261_600_000);
        let kept = DestinationRun {
            miss: None,
            at,
            error: None,
            missing: None,
            failures: 0,
            snapshot_at: None,
            next_due: None,
        };
        runner
            .state
            .lock()
            .unwrap()
            .runs
            .insert(name.clone(), BTreeMap::from([(nas.clone(), kept)]));
        assert_eq!(runner.due(&name, &backup, at).await.unwrap(), []);
        let run = runner.last_runs()[&name][&nas].clone();
        assert_eq!(run.snapshot_at, Some(at));
        let daily = run.next_due.unwrap();
        assert!(daily > at && daily <= at.saturating_add(Duration::from_secs(24 * 60 * 60)));
        backup.schedule = "monthly".into();
        runner.due(&name, &backup, at).await.unwrap();
        assert!(runner.last_runs()[&name][&nas].next_due.unwrap() > daily);
    }

    #[test]
    fn restics_json_messages_read_as_text() {
        let output = Output {
            status: std::process::ExitStatus::default(),
            stdout: br#"{"message_type":"summary","snapshot_id":"ab"}"#.to_vec(),
            stderr: concat!(
                r#"{"message_type":"error","error":{"message":"permission denied"},"item":"/a/b"}"#,
                "\n",
                r#"{"message_type":"error","error":{"message":"permission denied"},"item":"/a/b"}"#,
                "\n",
                r#"{"message_type":"exit_error","code":3,"message":"Warning: at least one source file could not be read"}"#,
                "\nplain\n",
            )
            .as_bytes()
            .to_vec(),
        };
        assert_eq!(
            restic_tail(&output),
            "/a/b: permission denied\nWarning: at least one source file could not be read\nplain"
        );
    }

    #[test]
    fn a_failed_try_keeps_what_the_latest_snapshot_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let runner = Runner::open(dir.path(), None, 0).unwrap();
        let name = BackupName::new("docs").unwrap();
        let nas: Destination = "nas:/b".parse().unwrap();
        let taken = runner.keep(&name, &nas, Ok(Some("/a/secret".into())), None, false);
        let failed = runner.keep(&name, &nas, Err("refused".to_owned().into()), None, false);
        assert_eq!(failed.snapshot_at, taken.snapshot_at);
        assert_eq!(failed.missing.as_deref(), Some("/a/secret"));
        let complete = runner.keep(&name, &nas, Ok(None), None, false);
        assert_eq!(complete.missing, None);
    }

    #[tokio::test]
    async fn a_missing_directory_is_reported_not_made() {
        let dir = tempfile::tempdir().unwrap();
        let alpha = NodeId::new("n-alpha").unwrap();
        let missing = abs(&dir.path().join("missing"));
        let receiver = Arc::new(Receiver::new(dir.path().to_owned()));
        receiver.serve(BTreeMap::from([(
            missing.clone(),
            BTreeSet::from([alpha.clone()]),
        )]));
        let as_alpha = serve_as(&receiver, &alpha).await;
        let repository = crate::backup::repository(&missing, &alpha);
        let Failure::Other(error) = probe(as_alpha, &repository).await.unwrap_err() else {
            panic!("expected a refusal")
        };
        assert!(
            error.contains("503") && error.contains("isn't a directory"),
            "{error}"
        );
        assert!(!Path::new(missing.as_str()).exists());
    }

    #[tokio::test]
    async fn a_destination_not_answering_runs_no_hook() {
        let dir = tempfile::tempdir().unwrap();
        let password = dir.path().join("password");
        fs::write(&password, "secret").unwrap();
        // Nothing serves port 1.
        let runner = Runner::open(dir.path(), Some(password), 1).unwrap();
        let mut backup = Backup::new(
            vec![AbsPath::new("/nonexistent").unwrap()],
            vec!["nas:/b".parse().unwrap()],
        );
        let (hook, ran) = (dir.path().join("hook"), dir.path().join("ran"));
        script(&hook, &format!("touch {}\n", ran.display()));
        backup.hook = Some(hook.to_str().unwrap().into());
        backup.sqlite = vec![abs(&dir.path().join("*.db"))];
        let tailnet = tailnet();
        let me = tailnet.me().id.clone();
        let name = BackupName::new("docs").unwrap();
        let runs = runner
            .run(
                &name,
                &backup,
                &BTreeMap::new(),
                &backup.destinations,
                &me,
                &tailnet,
            )
            .await;
        let run = &runs[&backup.destinations[0]];
        let error = run.error.as_deref().unwrap();
        assert_eq!(run.miss, Some(Miss::Unreachable));
        assert!(error.contains("can't reach the receiver"), "{error}");
        assert!(!ran.exists());
        assert!(!dir.path().join("sqlite").exists());
        // Kept, and read back by the next Runner.
        let reopened = Runner::open(dir.path(), None, 1).unwrap();
        assert_eq!(reopened.last_runs()[&name], runs);
        // Tried again RETRY_AFTER later, whatever the schedule says.
        let retry = run.at.saturating_add(RETRY_AFTER);
        assert_eq!(
            reopened.due(&name, &backup, retry).await.unwrap(),
            backup.destinations
        );
        // Forgotten once it isn't declared.
        reopened.forget_others(&BTreeMap::new(), &me);
        assert!(
            Runner::open(dir.path(), None, 1)
                .unwrap()
                .last_runs()
                .is_empty()
        );
        let many = DestinationRun {
            failures: 40,
            ..run.clone()
        };
        assert_eq!(
            many.retry_at(),
            Some(many.at.saturating_add(MAX_RETRY_AFTER))
        );
    }

    #[tokio::test]
    async fn offline_tries_back_off_but_do_not_count_as_failures_after_rejoin() {
        let dir = tempfile::tempdir().unwrap();
        let open = || Runner::open(dir.path(), Some(dir.path().join("password")), 1).unwrap();
        let runner = open();
        let online = tailnet();
        let mut nas = online.others()[0].clone();
        nas.online = Some(false);
        let offline = Tailnet::new(online.me().clone(), vec![nas]).unwrap();
        let dest = "nas:/b".parse::<Destination>().unwrap();
        let backup = Backup::new(vec![AbsPath::new("/a").unwrap()], vec![dest.clone()]);
        let name = BackupName::new("docs").unwrap();
        let me = &online.me().id;
        for tries in 1..=2 {
            let runs = runner
                .run(
                    &name,
                    &backup,
                    &BTreeMap::new(),
                    &backup.destinations,
                    me,
                    &offline,
                )
                .await;
            let run = &runs[&dest];
            assert_eq!(run.failures, 0);
            assert_eq!(run.miss, Some(Miss::Offline { tries }));
            assert_eq!(
                run.retry_at(),
                Some(run.at.saturating_add(RETRY_AFTER * tries))
            );
        }
        drop(runner);
        let runner = open();
        assert!(runner.last_runs()[&name][&dest].waiting(false));
        for failures in 1..=2 {
            let runs = runner
                .run(
                    &name,
                    &backup,
                    &BTreeMap::new(),
                    &backup.destinations,
                    me,
                    &online,
                )
                .await;
            assert_eq!(runs[&dest].failures, failures);
            assert!(!runs[&dest].waiting(false));
        }
    }

    #[tokio::test]
    async fn without_a_password_no_snapshot_is_taken() {
        let dir = tempfile::tempdir().unwrap();
        let runner = Runner::open(dir.path(), None, 1).unwrap();
        let backup = Backup::new(
            vec![AbsPath::new("/a").unwrap()],
            vec!["nas:/b".parse().unwrap()],
        );
        let tailnet = tailnet();
        let me = tailnet.me().id.clone();
        let name = BackupName::new("docs").unwrap();
        let runs = runner
            .run(
                &name,
                &backup,
                &BTreeMap::new(),
                &backup.destinations,
                &me,
                &tailnet,
            )
            .await;
        let error = runs[&backup.destinations[0]].error.as_deref().unwrap();
        assert!(error.contains("no restic password file"), "{error}");
    }

    #[tokio::test]
    async fn a_stopped_hook_takes_what_it_started_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let (hook, pid) = (dir.path().join("hook"), dir.path().join("pid"));
        script(
            &hook,
            &format!("sleep 1000 &\necho $! >{}\nwait\n", pid.display()),
        );
        let hook = hook.to_str().unwrap();
        let started = async {
            while !fs::read_to_string(&pid).is_ok_and(|pid| pid.ends_with('\n')) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            _ = run_hook(hook) => panic!("the hook finished"),
            () = started => {}
        }
        // The run was stopped, so the sleep it started is gone too.
        dies(&pid).await;
    }

    /// Waits for the process whose ID is in the file at `pid` to die.
    async fn dies(pid: &Path) {
        let pid = fs::read_to_string(pid).unwrap();
        let stat = format!("/proc/{}/stat", pid.trim());
        for _ in 0..100 {
            let state = fs::read_to_string(&stat).unwrap_or_default();
            // Gone, or dead and waiting to be reaped.
            if state
                .split_whitespace()
                .nth(2)
                .is_none_or(|state| state == "Z")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the hook's sleep outlived it");
    }

    #[tokio::test]
    async fn only_the_end_of_a_hooks_output_is_kept() {
        let mut output = vec![b'a'; 100_000];
        output.extend_from_slice(b"the end");
        let kept = read_tail(Some(output.as_slice())).await;
        assert_eq!(kept.len(), KEPT_OUTPUT * 4);
        assert!(kept.ends_with(b"the end"));
    }

    #[tokio::test]
    async fn a_hook_takes_what_it_left_running_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let (hook, pid) = (dir.path().join("hook"), dir.path().join("pid"));
        script(
            &hook,
            &format!("sleep 1000 &\necho $! >{}\n", pid.display()),
        );
        // Done once it exits, though the sleep it left holds its output.
        let ran = tokio::time::timeout(Duration::from_secs(10), run_hook(hook.to_str().unwrap()));
        assert_eq!(ran.await, Ok(Ok(())));
        dies(&pid).await;
    }

    #[test]
    fn receivers_are_found_by_machine_name() {
        let tailnet = tailnet();
        let addr =
            |destination: &str| receiver_address(&destination.parse().unwrap(), &tailnet, 7131);
        assert_eq!(
            addr("nas:/srv/backups"),
            Ok("127.0.0.1:7131".parse().unwrap())
        );
        // This Node receives its own, append-only too.
        assert_eq!(addr("alpha:/b"), Ok("100.64.0.1:7131".parse().unwrap()));
        assert!(
            addr("laptop:/b")
                .unwrap_err()
                .contains("no Node named laptop")
        );
    }
}
