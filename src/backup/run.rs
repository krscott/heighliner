//! Taking this Node's Backups' snapshots on their schedules, with restic.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::process::Command;

use super::{Backup, BackupName, Destination, schedule, snapshot_tag};
use crate::hlc::Timestamp;
use crate::model::{AbsPath, NodeId};
use crate::tailscale::Tailnet;

/// The exit code with which restic says it saved a snapshot without some
/// files it couldn't read.
const INCOMPLETE: i32 = 3;

/// How much of a command's output a failure keeps, from its end.
const KEPT_OUTPUT: usize = 2000;

/// How long after a run that failed somewhere the destinations it missed
/// are first tried again, if its schedule doesn't come due sooner; each
/// further failure doubles it, up to [`MAX_RETRY_AFTER`]. A Backup's first
/// run often fails at a receiver that hasn't pulled the Backup's record
/// yet.
const RETRY_AFTER: Duration = Duration::from_secs(60);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60 * 60);

/// How long a hook may run before it is stopped and the run fails.
const HOOK_TIMEOUT: Duration = Duration::from_secs(60 * 60);

/// How long a receiver has to say whether a repository exists. restic
/// itself retries an unreachable receiver for many minutes, so it is asked
/// only once this answers.
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// How a Backup's last run went.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRun {
    /// When it started.
    pub at: Timestamp,
    /// What it did, with what earlier runs did at the destinations it
    /// didn't try.
    pub outcome: Outcome,
    /// How many runs in a row, this one included, failed somewhere.
    #[serde(default)]
    pub failures: u32,
    /// The destinations where its repository has been found or made. One
    /// missing there later isn't made again: it may be on a disk that
    /// isn't mounted.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub found: BTreeSet<Destination>,
}

impl LastRun {
    /// When the destinations it missed are tried again, if any failed.
    fn retry_at(&self) -> Option<Timestamp> {
        let doublings = self.failures.checked_sub(1)?.min(16);
        let delay = RETRY_AFTER
            .saturating_mul(1 << doublings)
            .min(MAX_RETRY_AFTER);
        Some(self.at.saturating_add(delay))
    }

    /// Those of `backup`'s destinations where it took no snapshot.
    fn missed(&self, backup: &Backup) -> Vec<Destination> {
        let taken = |destination: &Destination| match &self.outcome {
            Outcome::Failed { .. } => false,
            Outcome::Ran { destinations } => destinations
                .iter()
                .any(|run| run.destination == *destination && run.error.is_none()),
        };
        backup
            .destinations
            .iter()
            .filter(|destination| !taken(destination))
            .cloned()
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "kebab-case")]
pub enum Outcome {
    /// It took no snapshot, for example because its hook failed.
    Failed { error: String },
    /// It took a snapshot at each destination, or says why it couldn't.
    Ran { destinations: Vec<DestinationRun> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DestinationRun {
    pub destination: Destination,
    /// When the snapshot there was tried.
    pub at: Timestamp,
    /// Why no snapshot was taken there, if none was.
    pub error: Option<String>,
    /// What the snapshot taken there is missing, if anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
}

impl Outcome {
    /// Whether every destination took its snapshot.
    pub fn succeeded(&self) -> bool {
        match self {
            Self::Failed { .. } => false,
            Self::Ran { destinations } => destinations.iter().all(|run| run.error.is_none()),
        }
    }
}

/// Runs this Node's Backups, and keeps how each last run went in a file in
/// the state directory, so that a restart neither repeats a run nor skips
/// one that came due meanwhile.
pub struct Runner {
    /// The restic repositories' password, if this Node was given one.
    password_file: Option<PathBuf>,
    /// The port receivers serve their repositories on.
    port: u16,
    state_file: PathBuf,
    cache_dir: PathBuf,
    last: Mutex<BTreeMap<BackupName, LastRun>>,
}

impl Runner {
    /// A Runner keeping its state in `state_dir`, as it last saved it there.
    pub fn open(state_dir: &Path, password_file: Option<PathBuf>, port: u16) -> io::Result<Self> {
        let state_file = state_dir.join("backups.json");
        let last = match fs::read(&state_file) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(%error, path = %state_file.display(), "can't read when backups last ran; running them now");
                BTreeMap::new()
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => return Err(error),
        };
        Ok(Self {
            password_file,
            port,
            state_file,
            cache_dir: state_dir.join("restic-cache"),
            last: Mutex::new(last),
        })
    }

    /// How each Backup last ran.
    pub fn last_runs(&self) -> BTreeMap<BackupName, LastRun> {
        self.last.lock().unwrap().clone()
    }

    /// Forgets the runs of Backups other than `declared`, so that one
    /// declared again starts afresh.
    pub fn forget_others<'a>(&self, declared: impl IntoIterator<Item = &'a BackupName>) {
        let declared: BTreeSet<&BackupName> = declared.into_iter().collect();
        let mut last = self.last.lock().unwrap();
        let before = last.len();
        last.retain(|name, _| declared.contains(name));
        if last.len() != before {
            self.save(&last);
        }
    }

    /// The destinations `backup`, named `name`, is due to take snapshots
    /// at, at `now`: all of them if it has never run or its schedule has
    /// elapsed since it last did, else those its last run missed, once
    /// they are to be tried again, which a destination new since then is
    /// at once.
    pub async fn due(
        &self,
        name: &BackupName,
        backup: &Backup,
        now: Timestamp,
    ) -> Result<Vec<Destination>, String> {
        let last = self.last.lock().unwrap().get(name).cloned();
        let Some(last) = last else {
            return Ok(backup.destinations.clone());
        };
        if schedule::next_after(&backup.schedule, last.at).await? <= now {
            return Ok(backup.destinations.clone());
        }
        let missed = last.missed(backup);
        match last.retry_at() {
            Some(at) if at > now => Ok(Vec::new()),
            _ => Ok(missed),
        }
    }

    /// Runs `backup`, named `name`, from this Node, `me`, at `destinations`,
    /// leaving out `excluded`, and keeps how it went.
    pub async fn run(
        &self,
        name: &BackupName,
        backup: &Backup,
        destinations: &[Destination],
        me: &NodeId,
        tailnet: &Tailnet,
        excluded: &[AbsPath],
    ) -> LastRun {
        let at = Timestamp::now();
        tracing::info!(backup = %name, "taking a backup's snapshots");
        let found = self
            .last
            .lock()
            .unwrap()
            .get(name)
            .map(|run| run.found.clone())
            .unwrap_or_default();
        let (outcome, newly_found) = self
            .snapshot(name, backup, destinations, me, tailnet, excluded, &found)
            .await;
        match &outcome {
            Outcome::Failed { error } => {
                tracing::warn!(backup = %name, %error, "a backup took no snapshot")
            }
            Outcome::Ran { destinations } => {
                for run in destinations {
                    let destination = &run.destination;
                    match (&run.error, &run.missing) {
                        (None, None) => {
                            tracing::info!(backup = %name, %destination, "took a snapshot")
                        }
                        (None, Some(missing)) => {
                            tracing::warn!(backup = %name, %destination, %missing, "took a snapshot without files it couldn't read")
                        }
                        (Some(error), _) => {
                            tracing::warn!(backup = %name, %destination, %error, "couldn't take a snapshot")
                        }
                    }
                }
            }
        }
        let mut last = self.last.lock().unwrap();
        let previous = last.get(name);
        // The destinations not tried keep what the last run did there.
        let outcome = match (outcome, previous.map(|run| &run.outcome)) {
            (
                Outcome::Ran {
                    destinations: tried,
                },
                Some(Outcome::Ran {
                    destinations: before,
                }),
            ) => {
                let destinations = backup
                    .destinations
                    .iter()
                    .filter_map(|destination| {
                        let find = |runs: &[DestinationRun]| {
                            runs.iter()
                                .find(|run| run.destination == *destination)
                                .cloned()
                        };
                        find(&tried).or_else(|| find(before))
                    })
                    .collect();
                Outcome::Ran { destinations }
            }
            (outcome, _) => outcome,
        };
        let failures = match outcome.succeeded() {
            true => 0,
            false => previous.map_or(0, |run| run.failures).saturating_add(1),
        };
        let found = found
            .into_iter()
            .chain(newly_found)
            .filter(|destination| backup.destinations.contains(destination))
            .collect();
        let run = LastRun {
            at,
            outcome,
            failures,
            found,
        };
        last.insert(name.clone(), run.clone());
        self.save(&last);
        run
    }

    fn save(&self, last: &BTreeMap<BackupName, LastRun>) {
        let saved = serde_json::to_vec(last).expect("runs serialize");
        if let Err(error) = crate::atomic::write(&self.state_file, &saved, 0o600) {
            tracing::warn!(%error, path = %self.state_file.display(), "can't save when backups last ran");
        }
    }

    /// Takes `backup`'s snapshots at `destinations`, and says where its
    /// repository was found or made.
    #[allow(clippy::too_many_arguments)]
    async fn snapshot(
        &self,
        name: &BackupName,
        backup: &Backup,
        destinations: &[Destination],
        me: &NodeId,
        tailnet: &Tailnet,
        excluded: &[AbsPath],
        found: &BTreeSet<Destination>,
    ) -> (Outcome, Vec<Destination>) {
        if self.password_file.is_none() {
            let error = "this Node has no restic password file, so it can't take snapshots";
            return (
                Outcome::Failed {
                    error: error.into(),
                },
                Vec::new(),
            );
        }
        if let Some(hook) = &backup.hook {
            let error = match tokio::time::timeout(
                HOOK_TIMEOUT,
                Command::new(hook).kill_on_drop(true).output(),
            )
            .await
            {
                Ok(Ok(output)) if output.status.success() => None,
                Ok(Ok(output)) => Some(format!(
                    "its hook {hook} failed ({}): {}",
                    output.status,
                    tail(&output)
                )),
                Ok(Err(error)) => Some(format!("can't run its hook {hook}: {error}")),
                Err(_) => Some(format!(
                    "its hook {hook} didn't finish within {} minutes",
                    HOOK_TIMEOUT.as_secs() / 60
                )),
            };
            if let Some(error) = error {
                return (Outcome::Failed { error }, Vec::new());
            }
        }
        let mut runs = Vec::new();
        let mut newly_found = Vec::new();
        for destination in destinations {
            let at = Timestamp::now();
            let taken = match receiver_address(destination, tailnet, self.port) {
                Ok(addr) => {
                    let allowed = !found.contains(destination);
                    let taken = self
                        .snapshot_to(addr, destination, name, backup, me, excluded, allowed)
                        .await;
                    if taken.0 {
                        newly_found.push(destination.clone());
                    }
                    taken.1
                }
                Err(error) => Err(error),
            };
            let (error, missing) = match taken {
                Ok(missing) => (None, missing),
                Err(error) => (Some(error), None),
            };
            runs.push(DestinationRun {
                destination: destination.clone(),
                at,
                error,
                missing,
            });
        }
        (Outcome::Ran { destinations: runs }, newly_found)
    }

    /// Takes a snapshot in `me`'s repository at `destination`, served at
    /// `addr`, made first if it doesn't exist and `may_make`. Says whether
    /// the repository was found or made, and what the snapshot is missing,
    /// if anything.
    #[allow(clippy::too_many_arguments)]
    async fn snapshot_to(
        &self,
        addr: SocketAddr,
        destination: &Destination,
        name: &BackupName,
        backup: &Backup,
        me: &NodeId,
        excluded: &[AbsPath],
        may_make: bool,
    ) -> (bool, Result<Option<String>, String>) {
        let path = destination.repository(me);
        let repository = format!("rest:http://{addr}{path}/");
        match probe(addr, &path).await {
            Ok(true) => {}
            Ok(false) if may_make => {
                let init = match self.restic(&repository, &["init"]).await {
                    Ok(init) => init,
                    Err(error) => return (false, Err(error)),
                };
                if !init.status.success() {
                    return (
                        false,
                        Err(format!("can't make the repository: {}", tail(&init))),
                    );
                }
            }
            Ok(false) => {
                return (
                    false,
                    Err(format!(
                        "the repository it took snapshots in at {destination} is gone; if it was on a disk, is the disk mounted?"
                    )),
                );
            }
            Err(error) => return (false, Err(error)),
        }
        let tag = snapshot_tag(name);
        let mut args = vec!["backup", "--host", me.as_str(), "--tag", &tag];
        for exclude in backup
            .excludes
            .iter()
            .map(String::as_str)
            .chain(excluded.iter().map(AbsPath::as_str))
        {
            args.extend(["--exclude", exclude]);
        }
        args.push("--");
        args.extend(backup.paths.iter().map(|path| path.as_str()));
        let output = match self.restic(&repository, &args).await {
            Ok(output) => output,
            Err(error) => return (true, Err(error)),
        };
        let taken = match output.status.code() {
            Some(0) => Ok(None),
            Some(INCOMPLETE) => Ok(Some(tail(&output))),
            _ => Err(tail(&output)),
        };
        (true, taken)
    }

    async fn restic(&self, repository: &str, args: &[&str]) -> Result<Output, String> {
        Command::new("restic")
            .arg("--quiet")
            .args(args)
            .env("RESTIC_REPOSITORY", repository)
            .envs(
                self.password_file
                    .iter()
                    .map(|path| ("RESTIC_PASSWORD_FILE", path)),
            )
            .env("RESTIC_CACHE_DIR", &self.cache_dir)
            .kill_on_drop(true)
            .output()
            .await
            .map_err(|error| format!("can't run restic: {error}"))
    }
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
async fn probe(addr: SocketAddr, path: &str) -> Result<bool, String> {
    let ask = async {
        let stream = TcpStream::connect(addr).await?;
        crate::http::get(stream, &addr.to_string(), &format!("{path}/config")).await
    };
    let (status, body) = tokio::time::timeout(PROBE_TIMEOUT, ask)
        .await
        .map_err(|_| format!("the receiver at {addr} isn't answering"))?
        .map_err(|error| format!("can't reach the receiver at {addr}: {error}"))?;
    match status.as_u16() {
        200 => Ok(true),
        404 => Ok(false),
        _ => Err(format!(
            "the receiver refused ({status}): {}",
            String::from_utf8_lossy(&body).trim()
        )),
    }
}

/// The end of what a command wrote, errors last.
fn tail(output: &Output) -> String {
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let text = text.trim();
    match text.char_indices().rev().nth(KEPT_OUTPUT) {
        Some((start, _)) => format!("…{}", &text[start..]),
        None if text.is_empty() => "it said nothing".to_owned(),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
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

    fn abs(path: &Path) -> AbsPath {
        AbsPath::new(path.to_str().unwrap()).unwrap()
    }

    fn errors(run: &LastRun) -> Vec<(String, Option<String>)> {
        let Outcome::Ran { destinations } = &run.outcome else {
            panic!("{run:?}");
        };
        destinations
            .iter()
            .map(|run| (run.destination.to_string(), run.error.clone()))
            .collect()
    }

    #[tokio::test]
    async fn snapshots_go_through_the_receiver_append_only() {
        let dir = tempfile::tempdir().unwrap();
        let (state, data) = (dir.path().join("s"), dir.path().join("data"));
        // The repositories are in the paths backed up, and left out.
        let dest = data.join("dest");
        for dir in [&state, &data, &dest] {
            fs::create_dir(dir).unwrap();
        }
        fs::write(data.join("notes"), "hello").unwrap();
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
        let backup = Backup::new(
            vec![abs(&data)],
            vec![
                format!("nas:{dest}").parse().unwrap(),
                "laptop:/b".parse().unwrap(),
            ],
        );
        let nas = backup.destinations[0].clone();
        let run = |destinations: Vec<Destination>| {
            let (runner, name, backup, alpha, tailnet, dest) =
                (&runner, &name, &backup, &alpha, &tailnet, &dest);
            async move {
                runner
                    .run(
                        name,
                        backup,
                        &destinations,
                        alpha,
                        tailnet,
                        std::slice::from_ref(dest),
                    )
                    .await
            }
        };
        // The first makes the repository; laptop isn't on the tailnet.
        let first = run(backup.destinations.clone()).await;
        assert_eq!(
            errors(&first),
            [
                (nas.to_string(), None),
                (
                    "laptop:/b".to_owned(),
                    Some("no Node named laptop is on the tailnet".to_owned())
                )
            ]
        );
        assert_eq!(
            (first.failures, first.found.clone()),
            (1, BTreeSet::from([nas.clone()]))
        );
        // Only laptop is tried again, and nas keeps its snapshot's run.
        let retry = first.at.saturating_add(RETRY_AFTER);
        let due = runner.due(&name, &backup, retry).await.unwrap();
        assert_eq!(due, [backup.destinations[1].clone()]);
        let second = run(due).await;
        let Outcome::Ran { destinations } = &second.outcome else {
            panic!("{second:?}");
        };
        assert_eq!(destinations[0].at, {
            let Outcome::Ran { destinations } = &first.outcome else {
                unreachable!()
            };
            destinations[0].at
        });
        assert_eq!(second.failures, 2);
        assert_eq!(
            second.retry_at(),
            Some(second.at.saturating_add(RETRY_AFTER * 2))
        );
        // Found, the repository takes another snapshot.
        run(vec![nas.clone()]).await;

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
        assert!(!files.contains("/dest"), "{files}");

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
        let error = probe(as_alpha, &repository).await.unwrap_err();
        assert!(
            error.contains("503") && error.contains("isn't a directory"),
            "{error}"
        );
        assert!(!Path::new(missing.as_str()).exists());
    }

    #[tokio::test]
    async fn a_failing_hook_takes_no_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let password = dir.path().join("password");
        fs::write(&password, "secret").unwrap();
        let runner = Runner::open(dir.path(), Some(password), 1).unwrap();
        let mut backup = Backup::new(
            vec![AbsPath::new("/nonexistent").unwrap()],
            vec!["nas:/b".parse().unwrap()],
        );
        backup.hook = Some("false".into());
        let tailnet = tailnet();
        let me = tailnet.me().id.clone();
        let name = BackupName::new("docs").unwrap();
        let run = runner
            .run(&name, &backup, &backup.destinations, &me, &tailnet, &[])
            .await;
        let Outcome::Failed { error } = &run.outcome else {
            panic!("{run:?}");
        };
        assert!(error.contains("hook false failed"), "{error}");
        // Kept, and read back by the next Runner.
        let reopened = Runner::open(dir.path(), None, 1).unwrap();
        assert_eq!(reopened.last_runs()[&name], run);
        // Tried again RETRY_AFTER later, whatever the schedule says.
        let retry = run.at.saturating_add(RETRY_AFTER);
        assert_eq!(
            reopened.due(&name, &backup, retry).await.unwrap(),
            backup.destinations
        );
        // Forgotten once it isn't declared.
        reopened.forget_others([]);
        assert!(
            Runner::open(dir.path(), None, 1)
                .unwrap()
                .last_runs()
                .is_empty()
        );
        let many = LastRun {
            failures: 40,
            ..run
        };
        assert_eq!(
            many.retry_at(),
            Some(many.at.saturating_add(MAX_RETRY_AFTER))
        );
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
        let run = runner
            .run(&name, &backup, &backup.destinations, &me, &tailnet, &[])
            .await;
        assert!(matches!(run.outcome, Outcome::Failed { .. }), "{run:?}");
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
