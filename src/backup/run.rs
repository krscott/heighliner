//! Taking this Node's Backups' snapshots on their schedules, with restic.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::process::Output;
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::process::Command;

use super::{Backup, BackupName, Destination, schedule, snapshot_tag};
use crate::hlc::Timestamp;
use crate::model::NodeId;
use crate::tailscale::Tailnet;

/// The exit code with which restic says a repository doesn't exist.
const NO_REPOSITORY: i32 = 10;

/// The exit code with which restic says it saved a snapshot without some
/// files it couldn't read.
const INCOMPLETE: i32 = 3;

/// How much of a command's output a failure keeps, from its end.
const KEPT_OUTPUT: usize = 2000;

/// How long after a run that failed somewhere it is first tried again, if
/// its schedule doesn't come due sooner; each further failure doubles it,
/// up to [`MAX_RETRY_AFTER`]. A Backup's first run often fails at a
/// receiver that hasn't pulled the Backup's record yet.
const RETRY_AFTER: Duration = Duration::from_secs(60);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60 * 60);

/// How a Backup's last run went.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRun {
    /// When it started.
    pub at: Timestamp,
    pub outcome: Outcome,
    /// How many runs in a row, this one included, failed somewhere.
    #[serde(default)]
    pub failures: u32,
}

impl LastRun {
    /// When it is tried again, if it failed somewhere.
    fn retry_at(&self) -> Option<Timestamp> {
        let doublings = self.failures.checked_sub(1)?.min(16);
        let delay = RETRY_AFTER
            .saturating_mul(1 << doublings)
            .min(MAX_RETRY_AFTER);
        Some(self.at.saturating_add(delay))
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
    pub fn open(
        state_dir: &std::path::Path,
        password_file: Option<PathBuf>,
        port: u16,
    ) -> io::Result<Self> {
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

    /// Whether `backup`, named `name`, is due at `now`: if it has never
    /// run, its schedule has elapsed since it last did, or its last run
    /// failed somewhere and is to be tried again.
    pub async fn due(
        &self,
        name: &BackupName,
        backup: &Backup,
        now: Timestamp,
    ) -> Result<bool, String> {
        let last = self.last.lock().unwrap().get(name).cloned();
        let Some(last) = last else {
            return Ok(true);
        };
        if last.retry_at().is_some_and(|at| at <= now) {
            return Ok(true);
        }
        Ok(schedule::next_after(&backup.schedule, last.at).await? <= now)
    }

    /// Runs `backup`, named `name`, from this Node, `me`, and keeps how it
    /// went.
    pub async fn run(
        &self,
        name: &BackupName,
        backup: &Backup,
        me: &NodeId,
        tailnet: &Tailnet,
    ) -> LastRun {
        let at = Timestamp::now();
        tracing::info!(backup = %name, "taking a backup's snapshots");
        let outcome = self.snapshot(name, backup, me, tailnet).await;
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
        let (run, saved) = {
            let mut last = self.last.lock().unwrap();
            let failures = match outcome.succeeded() {
                true => 0,
                false => last
                    .get(name)
                    .map_or(0, |run| run.failures)
                    .saturating_add(1),
            };
            let run = LastRun {
                at,
                outcome,
                failures,
            };
            last.insert(name.clone(), run.clone());
            (run, serde_json::to_vec(&*last).expect("runs serialize"))
        };
        if let Err(error) = crate::atomic::write(&self.state_file, &saved, 0o600) {
            tracing::warn!(%error, path = %self.state_file.display(), "can't save when backups last ran");
        }
        run
    }

    async fn snapshot(
        &self,
        name: &BackupName,
        backup: &Backup,
        me: &NodeId,
        tailnet: &Tailnet,
    ) -> Outcome {
        if self.password_file.is_none() {
            return Outcome::Failed {
                error: "this Node has no restic password file, so it can't take snapshots".into(),
            };
        }
        if let Some(hook) = &backup.hook {
            match Command::new(hook).kill_on_drop(true).output().await {
                Ok(output) if output.status.success() => {}
                Ok(output) => {
                    return Outcome::Failed {
                        error: format!(
                            "its hook {hook} failed ({}): {}",
                            output.status,
                            tail(&output)
                        ),
                    };
                }
                Err(error) => {
                    return Outcome::Failed {
                        error: format!("can't run its hook {hook}: {error}"),
                    };
                }
            }
        }
        let mut destinations = Vec::new();
        for destination in &backup.destinations {
            let taken = match repository_url(destination, me, tailnet, self.port) {
                Ok(repository) => self.snapshot_to(&repository, name, backup, me).await,
                Err(error) => Err(error),
            };
            let (error, missing) = match taken {
                Ok(missing) => (None, missing),
                Err(error) => (Some(error), None),
            };
            destinations.push(DestinationRun {
                destination: destination.clone(),
                error,
                missing,
            });
        }
        Outcome::Ran { destinations }
    }

    /// Takes a snapshot in `repository`, made first if it doesn't exist,
    /// and says what it is missing, if anything.
    async fn snapshot_to(
        &self,
        repository: &str,
        name: &BackupName,
        backup: &Backup,
        me: &NodeId,
    ) -> Result<Option<String>, String> {
        let exists = self.restic(repository, &["cat", "config"]).await?;
        if exists.status.code() == Some(NO_REPOSITORY) {
            let init = self.restic(repository, &["init"]).await?;
            if !init.status.success() {
                return Err(format!("can't make the repository: {}", tail(&init)));
            }
        } else if !exists.status.success() {
            return Err(format!("can't open the repository: {}", tail(&exists)));
        }
        let tag = snapshot_tag(name);
        let mut args = vec!["backup", "--host", me.as_str(), "--tag", &tag];
        for exclude in &backup.excludes {
            args.extend(["--exclude", exclude]);
        }
        args.push("--");
        args.extend(backup.paths.iter().map(|path| path.as_str()));
        let output = self.restic(repository, &args).await?;
        match output.status.code() {
            Some(0) => Ok(None),
            Some(INCOMPLETE) => Ok(Some(tail(&output))),
            _ => Err(tail(&output)),
        }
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

/// The URL of `me`'s repository at `destination`: a path when it is on
/// this Node, else on its receiver's port. As at a receiver, a destination
/// on this Node must exist, since it may be a disk that isn't mounted.
pub fn repository_url(
    destination: &Destination,
    me: &NodeId,
    tailnet: &Tailnet,
    port: u16,
) -> Result<String, String> {
    let repository = destination.repository(me);
    if destination.node == tailnet.me().name {
        if !std::path::Path::new(destination.path.as_str()).is_dir() {
            return Err(format!(
                "{} isn't a directory on this Node; make it to keep backups there",
                destination.path
            ));
        }
        return Ok(repository);
    }
    let device = tailnet
        .owned_devices()
        .find(|device| device.name == destination.node)
        .ok_or_else(|| format!("no Node named {} is on the tailnet", destination.node))?;
    let ip = device
        .ips
        .first()
        .ok_or_else(|| format!("{} has no Tailscale address", destination.node))?;
    let host = match ip {
        std::net::IpAddr::V4(ip) => ip.to_string(),
        std::net::IpAddr::V6(ip) => format!("[{ip}]"),
    };
    Ok(format!("rest:http://{host}:{port}{repository}/"))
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
    use std::collections::{BTreeMap, BTreeSet};
    use std::net::SocketAddr;
    use std::path::Path;
    use std::sync::Arc;

    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::backup::receiver::{self, Receiver};
    use crate::model::AbsPath;
    use crate::tailscale::{Identity, UserId};

    /// Serves `receiver` as if every caller were `node`.
    async fn serve_as(receiver: &Arc<Receiver>, node: &NodeId) -> SocketAddr {
        let identity = Identity {
            node: node.clone(),
            name: node.as_str().to_lowercase(),
            user: UserId::new(1),
            tagged: false,
        };
        let router = receiver::router(receiver.clone()).layer(axum::Extension(identity));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await });
        addr
    }

    fn tailnet() -> Tailnet {
        let me = crate::tailscale::fake::device("alpha", UserId::new(1), "100.64.0.1");
        Tailnet::new(me, Vec::new()).unwrap()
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

    #[tokio::test]
    async fn snapshots_go_through_the_receiver_append_only() {
        let dir = tempfile::tempdir().unwrap();
        let (state, dest, data) = (
            dir.path().join("s"),
            dir.path().join("dest"),
            dir.path().join("data"),
        );
        for dir in [&state, &dest, &data] {
            fs::create_dir(dir).unwrap();
        }
        fs::write(data.join("notes"), "hello").unwrap();
        let password = dir.path().join("password");
        fs::write(&password, "secret").unwrap();
        let dest = AbsPath::new(dest.to_str().unwrap()).unwrap();
        let (alpha, beta) = (
            NodeId::new("nALPHA1CNTRL").unwrap(),
            NodeId::new("nBETA1CNTRL").unwrap(),
        );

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
            vec![AbsPath::new(data.to_str().unwrap()).unwrap()],
            vec![format!("nas:{dest}").parse().unwrap()],
        );
        let repository = format!(
            "rest:http://{as_alpha}{}/",
            crate::backup::repository(&dest, &alpha)
        );
        // The first makes the repository; the second finds it.
        assert_eq!(
            runner
                .snapshot_to(&repository, &name, &backup, &alpha)
                .await,
            Ok(None)
        );
        assert_eq!(
            runner
                .snapshot_to(&repository, &name, &backup, &alpha)
                .await,
            Ok(None)
        );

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

        // The source can't delete what it sent.
        let id = snapshots[0]["id"].as_str().unwrap();
        let forget = runner.restic(&repository, &["forget", id]).await.unwrap();
        assert!(!forget.status.success(), "{}", tail(&forget));

        // Nor can another Node reach it, or a path out of it.
        let config = format!("{on_disk}/config");
        assert_eq!(status(as_alpha, &config).await, 200);
        assert_eq!(status(as_beta, &config).await, 404);
        let beyond = format!("{on_disk}/../{beta}/config");
        assert_eq!(status(as_alpha, &beyond).await, 400);
        let unserved = format!("/elsewhere/{alpha}/config");
        assert_eq!(status(as_alpha, &unserved).await, 404);

        // A directory no Backup sends to any more is no longer served.
        receiver.serve(BTreeMap::new());
        assert_eq!(status(as_alpha, &config).await, 404);
    }

    #[tokio::test]
    async fn a_missing_directory_is_reported_not_made() {
        let dir = tempfile::tempdir().unwrap();
        let alpha = NodeId::new("nALPHA1CNTRL").unwrap();
        let missing = AbsPath::new(dir.path().join("missing").to_str().unwrap()).unwrap();
        let receiver = Arc::new(Receiver::new(dir.path().to_owned()));
        receiver.serve(BTreeMap::from([(
            missing.clone(),
            BTreeSet::from([alpha.clone()]),
        )]));
        let as_alpha = serve_as(&receiver, &alpha).await;
        let config = format!("{}/config", crate::backup::repository(&missing, &alpha));
        assert_eq!(status(as_alpha, &config).await, 503);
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
        let run = runner.run(&name, &backup, &me, &tailnet).await;
        let Outcome::Failed { error } = &run.outcome else {
            panic!("{run:?}");
        };
        assert!(error.contains("hook false failed"), "{error}");
        // Kept, and read back by the next Runner.
        let reopened = Runner::open(dir.path(), None, 1).unwrap();
        assert_eq!(reopened.last_runs()[&name], run);
        // Tried again RETRY_AFTER later, whatever the schedule says.
        assert_eq!(run.failures, 1);
        assert!(
            reopened
                .due(&name, &backup, run.at.saturating_add(RETRY_AFTER))
                .await
                .unwrap()
        );
        // And twice as long after each further failure, up to an hour.
        let again = runner.run(&name, &backup, &me, &tailnet).await;
        assert_eq!(again.failures, 2);
        assert_eq!(
            again.retry_at(),
            Some(again.at.saturating_add(RETRY_AFTER * 2))
        );
        let many = LastRun {
            failures: 40,
            ..again
        };
        assert_eq!(
            many.retry_at(),
            Some(many.at.saturating_add(MAX_RETRY_AFTER))
        );
    }

    #[test]
    fn repositories_are_local_or_at_the_receiver() {
        let dir = tempfile::tempdir().unwrap();
        let me = crate::tailscale::fake::device("alpha", UserId::new(1), "100.64.0.1");
        let nas = crate::tailscale::fake::device("nas", UserId::new(1), "100.64.0.2");
        let tailnet = Tailnet::new(me.clone(), vec![nas]).unwrap();
        let url = |destination: &str| {
            repository_url(&destination.parse().unwrap(), &me.id, &tailnet, 7131)
        };
        assert_eq!(
            url("nas:/srv/backups"),
            Ok("rest:http://100.64.0.2:7131/srv/backups/n-alpha/".to_owned())
        );
        let here = format!("alpha:{}", dir.path().display());
        assert_eq!(url(&here), Ok(format!("{}/n-alpha", dir.path().display())));
        let missing = format!("alpha:{}/missing", dir.path().display());
        assert!(url(&missing).unwrap_err().contains("isn't a directory"));
        assert!(
            url("laptop:/b")
                .unwrap_err()
                .contains("no Node named laptop")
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
        let run = runner
            .run(&BackupName::new("docs").unwrap(), &backup, &me, &tailnet)
            .await;
        assert!(matches!(run.outcome, Outcome::Failed { .. }), "{run:?}");
    }
}
