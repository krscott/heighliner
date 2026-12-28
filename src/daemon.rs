//! The daemon: serves the Node protocol and the API the CLI uses on this
//! Node's Tailscale addresses, pulls the other Nodes' records on a timer,
//! and keeps its copy of all records in a state file. When it drives Syncthing, it configures it each
//! round and follows its Replicas' states.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::fmt;
use std::fs::{self, File};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::signal::unix::{self, SignalKind};
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;

use crate::app::{App, AppName};
use crate::auth::{self, Authorizer};
use crate::backup::Backups;
use crate::bluetooth::{Bluetooth, Bluez};
use crate::cloud::run::Clouds;
use crate::config::{BACKUP_KIND, Config, ConfigDb};
use crate::config_file::{self, ConfigFile, Declared};
use crate::couchdb;
use crate::database::DatabaseClient;
use crate::discovery;
use crate::hlc::{Hlc, Timestamp};
use crate::input::RemoteInput;
use crate::model::{AbsPath, ItemId, NodeId, ReplicaState};
use crate::protocol::{self, Hello};
use crate::record::{Content, Store};
use crate::syncthing::{self, Driver, Outcome};
use crate::tailscale::{self, Client, LocalApi, Owner, Tailnet};
use crate::tv::{Tv, TvName, Tvs};

/// The port heighliner listens on unless configured otherwise.
pub const DEFAULT_PORT: u16 = 7130;

/// How long superseded record versions, tombstones and Displaced Versions
/// are kept, unless the daemon is told otherwise.
pub const RETENTION_WINDOW: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// How long each of a device's addresses may take to answer hello. Devices
/// are asked concurrently, so a round waits this long for each address of
/// an offline device.
const HELLO_TIMEOUT: Duration = Duration::from_secs(3);

/// How long pulling another Node's records may take.
const PULL_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the config file is read for changes.
const RELOAD_EVERY: Duration = Duration::from_secs(2);

const STATE_FILE: &str = "state.json";

/// Locked for as long as a daemon uses the state directory.
const LOCK_FILE: &str = "lock";

/// The version of the state file's layout this build reads and writes.
const STATE_FORMAT: u32 = 1;

/// What the state file holds.
#[derive(Serialize, Deserialize)]
struct SavedState {
    format: u32,
    /// The user whose Fleet the records belong to.
    owner: Owner,
    /// The clock's latest reading, so it resumes after it on restart. Its
    /// node is the Node the state belongs to.
    clock: Hlc,
    records: Store,
    /// When each of this Node's Replicas was last confirmed current, as of
    /// when it last stopped being current or the daemon last stopped.
    #[serde(default)]
    last_current: BTreeMap<ItemId, Confirmed>,
}

/// When a Replica was confirmed current, and at which path, since one moved
/// elsewhere starts afresh.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Confirmed {
    path: AbsPath,
    at: Timestamp,
}

#[derive(Deserialize)]
struct StateFormat {
    format: u32,
}

/// Why the daemon stopped or a step of it failed.
#[derive(Debug)]
pub enum Error {
    Tailscale(tailscale::Error),
    State {
        path: PathBuf,
        source: io::Error,
    },
    StateDecode {
        path: PathBuf,
        source: serde_json::Error,
    },
    StateFormat {
        path: PathBuf,
        format: u32,
    },
    /// The state was saved by another Tailscale node, for example before
    /// this device logged in again with a new identity.
    StateNode {
        path: PathBuf,
        saved: NodeId,
        current: NodeId,
    },
    /// The state belongs to another user's Fleet.
    StateOwner {
        path: PathBuf,
    },
    /// Another daemon uses the state directory.
    StateLocked {
        path: PathBuf,
    },
    /// The file with Syncthing's API key can't be read or used.
    ApiKey {
        path: PathBuf,
        reason: String,
    },
    Listen {
        addr: SocketAddr,
        source: io::Error,
    },
    /// None of this device's Tailscale addresses could be listened on, for
    /// example because the tailnet interface isn't up yet.
    NoAddress,
    /// This device's Tailscale addresses or MagicDNS name changed since
    /// the daemon last listened.
    AddressesChanged,
    /// This device's Tailscale node ID or owner changed since the daemon
    /// started, so its records belong to another identity.
    IdentityChanged,
    Serve(tokio::task::JoinError),
    /// The handlers for stop signals couldn't be set up.
    Signals(io::Error),
    /// The local CouchDB's credential can't be used.
    Databases(couchdb::Error),
}

impl Error {
    /// Whether starting again later may succeed, as when tailscaled is
    /// still coming up.
    fn is_transient(&self) -> bool {
        match self {
            Self::Tailscale(tailscale::Error::Tagged) => false,
            Self::Tailscale(_) | Self::NoAddress => true,
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tailscale(error) => error.fmt(f),
            Self::State { path, source } => write!(f, "can't use {}: {source}", path.display()),
            Self::StateDecode { path, source } => {
                write!(f, "can't read {}: {source}", path.display())
            }
            Self::StateFormat { path, format } => write!(
                f,
                "{} has format {format}, but this heighliner reads format {STATE_FORMAT}; run a newer heighliner",
                path.display()
            ),
            Self::StateNode {
                path,
                saved,
                current,
            } => write!(
                f,
                "{} belongs to Tailscale node {saved}, but this device is now {current}; its Replicas would belong to a Node that no longer exists. Move the file aside to start this Node afresh, then add its Replicas again",
                path.display()
            ),
            Self::StateOwner { path } => write!(
                f,
                "{} belongs to another Tailscale user's Fleet; move it aside to start this Node afresh",
                path.display()
            ),
            Self::StateLocked { path } => {
                write!(f, "another heighliner daemon is using {}", path.display())
            }
            Self::ApiKey { path, reason } => write!(
                f,
                "can't use Syncthing's API key from {}: {reason}",
                path.display()
            ),
            Self::Listen { addr, source } => write!(f, "can't listen on {addr}: {source}"),
            Self::NoAddress => {
                f.write_str("can't listen on any of this device's Tailscale addresses")
            }
            Self::AddressesChanged => {
                f.write_str("this device's Tailscale addresses or name changed")
            }
            Self::IdentityChanged => f.write_str(
                "this device's Tailscale node ID or owner changed since heighliner started, so its records belong to the old identity",
            ),
            Self::Serve(error) => write!(f, "a server failed: {error}"),
            Self::Signals(error) => write!(f, "can't handle stop signals: {error}"),
            Self::Databases(error) => write!(f, "can't replicate Databases: {error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Tailscale(error) => Some(error),
            Self::State { source, .. } | Self::Listen { source, .. } | Self::Signals(source) => {
                Some(source)
            }
            Self::StateDecode { source, .. } => Some(source),
            Self::Serve(error) => Some(error),
            Self::Databases(error) => Some(error),
            Self::StateFormat { .. }
            | Self::StateNode { .. }
            | Self::StateOwner { .. }
            | Self::StateLocked { .. }
            | Self::ApiKey { .. }
            | Self::NoAddress
            | Self::AddressesChanged
            | Self::IdentityChanged => None,
        }
    }
}

impl From<tailscale::Error> for Error {
    fn from(error: tailscale::Error) -> Self {
        Self::Tailscale(error)
    }
}

/// The outcome of a pull from every Node that answered.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Round {
    /// The Nodes whose records were merged.
    pub pulled: Vec<NodeId>,
    /// The Nodes that speak another major version of the protocol.
    pub incompatible: Vec<(NodeId, Hello)>,
    /// The Nodes that answered but whose records couldn't be pulled.
    pub failed: Vec<NodeId>,
    /// What configuring Syncthing did, if the daemon drives Syncthing and
    /// could reach it.
    pub syncthing: Option<syncthing::Report>,
}

/// One Node's daemon.
pub struct Daemon<T> {
    api: T,
    port: u16,
    /// The status when the daemon last listened.
    tailnet: Tailnet,
    /// Held for the daemon's lifetime; see [`LOCK_FILE`].
    _lock: File,
    db: Arc<Mutex<ConfigDb>>,
    state: Arc<StateFile>,
    /// Locked before `db` where both are.
    declarations: Arc<Mutex<Declarations>>,
    driver: Option<Driver>,
    replicas: Arc<Mutex<Replicas>>,
    /// Notified after each edit through the API.
    edited: Arc<Notify>,
    remote: Arc<Mutex<Remote>>,
    changes: Changes,
    conflict_gates: conflicts::Gates,
    /// How long superseded record versions, tombstones and the Displaced
    /// Versions of Items without their own Retention Window are kept.
    retention: Duration,
    /// The daemon's user's home, which `~` in a path on this Node stands
    /// for, if `HOME` names a normalized absolute path.
    home: Option<AbsPath>,
    /// This Node's Bluetooth stack, if the daemon can reach one.
    bluetooth: Option<Bluetooth>,
    remote_input: RemoteInput,
    https: Option<(u16, PathBuf)>,
    /// This Node's part in Backups, if it takes part.
    backups: Option<Arc<Backups>>,
    /// This Node's Cloud Folders, if it takes part in them.
    clouds: Option<Arc<Clouds>>,
    tvs: Arc<Tvs>,
    /// What came of serving each of this Node's Apps.
    app_outcomes: apps::Outcomes,
    /// The local CouchDB, if this Node replicates Databases.
    couchdb: Option<couchdb::Client>,
    /// The local names that placement has verified, which alone are served.
    claimed: Arc<Mutex<placement::Claimed>>,
    /// What the local CouchDB last said of this Node's Databases, if it
    /// replicates them.
    database_health: Arc<Mutex<placement::health::Health>>,
}

/// The state file, which the daemon and its API's edits save to.
struct StateFile {
    path: PathBuf,
    owner: Owner,
    db: Arc<Mutex<ConfigDb>>,
    replicas: Arc<Mutex<Replicas>>,
    /// What was last written, to skip unchanged writes. Held while saving,
    /// so saves happen one at a time and in order.
    saved: Mutex<Vec<u8>>,
}

impl StateFile {
    /// Writes the records and clock, if they changed.
    fn save(&self) -> Result<(), Error> {
        let mut saved = self.saved.lock().unwrap();
        let bytes = snapshot(
            &self.db.lock().unwrap(),
            self.owner,
            &self.replicas.lock().unwrap().last_current,
        );
        if *saved == bytes {
            return Ok(());
        }
        crate::atomic::write(&self.path, &bytes, 0o600).map_err(|source| Error::State {
            path: self.path.clone(),
            source,
        })?;
        *saved = bytes;
        Ok(())
    }
}

/// This Node's config file and what it last declared, which the records
/// of this Node's Replicas, Databases, Backups, Apps, links and Cloud
/// Folders follow.
///
/// A daemon that starts without the file writes it after its first pull
/// round, from the records it saved and what the Nodes it reaches know of
/// its declarations, so that a Node whose state directory was lost
/// gets them back; until then, edits of the file are refused.
pub(crate) struct Declarations {
    file: ConfigFile,
    /// The text last applied, to notice changes, unless it couldn't be
    /// used.
    read: Option<String>,
    /// A change seen once, applied once read again the same, so that a
    /// file caught halfway through being saved isn't applied.
    pending: Option<String>,
    /// What the file last declared, unless it has never been usable.
    declared: Option<Declared>,
    /// Why the file can't be used, as last tried. Until it can, the
    /// Replicas stay as it last declared them.
    error: Option<String>,
    /// Whether the file, missing, waits for a pull round to be written.
    awaiting_pull: bool,
}

impl Declarations {
    /// Opens `file`, and makes `db` follow what it declares.
    fn open(file: ConfigFile, db: &mut ConfigDb) -> Self {
        let mut declarations = Self {
            file,
            read: None,
            pending: None,
            declared: None,
            error: None,
            awaiting_pull: true,
        };
        declarations.reload(db, true);
        declarations
    }

    pub(crate) fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// The TVs the file last declared.
    pub(crate) fn tvs(&self) -> BTreeMap<TvName, Tv> {
        self.declared
            .as_ref()
            .map(|declared| declared.tvs.clone())
            .unwrap_or_default()
    }

    /// The Apps the file last declared.
    pub(crate) fn apps(&self) -> BTreeMap<AppName, App> {
        self.declared
            .as_ref()
            .map(|declared| declared.menu.apps.clone())
            .unwrap_or_default()
    }

    /// Reads the file again and, if it changed, makes `db` follow it; one
    /// not `settled` only once two reads agree. Returns whether the records
    /// or the file's error changed.
    fn reload(&mut self, db: &mut ConfigDb, settled: bool) -> bool {
        let text = match self.file.read() {
            Ok(Some(text)) => text,
            Ok(None) if self.declared.is_some() => {
                return self.fail(format!(
                    "{} is missing; this Node keeps its last declarations until the file returns or heighliner restarts and restores it from records",
                    self.file.path().display()
                ));
            }
            Ok(None) if self.awaiting_pull => return self.error.take().is_some(),
            Ok(None) => {
                let own = match db.recover() {
                    Ok(own) => own,
                    Err(error) => {
                        return self.fail(format!(
                            "can't recover {}: {error}. Restore the config file manually or use a version that can read these settings",
                            self.file.path().display()
                        ));
                    }
                };
                return match self.file.create(&own) {
                    Ok(()) => {
                        tracing::info!(
                            path = %self.file.path().display(),
                            replicas = own.replicas.len(),
                            databases = own.databases.len(),
                            backups = own.backups.len(),
                            apps = own.menu.apps.len(),
                            links = own.menu.links.len(),
                            clouds = own.clouds.folders.len(),
                            "wrote this Node's declarations to its new config file"
                        );
                        self.reload(db, true)
                    }
                    Err(error) => self.fail(error.to_string()),
                };
            }
            Err(error) => return self.fail(error.to_string()),
        };
        if self.read.as_ref() == Some(&text) {
            self.pending = None;
            return false;
        }
        if !settled && self.pending.as_ref() != Some(&text) {
            self.pending = Some(text);
            return false;
        }
        self.pending = None;
        match self.file.parse(&text) {
            Ok(declared) => {
                self.read = Some(text);
                self.declared = Some(declared);
                self.awaiting_pull = false;
                let fixed = self.error.take().is_some();
                if fixed {
                    tracing::info!(path = %self.file.path().display(), "the config file can be used again");
                }
                self.declare(db) || fixed
            }
            Err(error) => self.fail(error.to_string()),
        }
    }

    /// Makes `db` follow what the file last declared, for example after a
    /// merge brought in another version of this Node's records.
    fn declare(&self, db: &mut ConfigDb) -> bool {
        self.declared
            .as_ref()
            .is_some_and(|declared| db.declare(Timestamp::now(), declared))
    }

    /// Notes that a pull round has merged what the other Nodes know, so a
    /// missing file can be written from the records.
    fn pulled(&mut self, db: &mut ConfigDb) -> bool {
        if !self.awaiting_pull {
            return false;
        }
        self.awaiting_pull = false;
        self.reload(db, false)
    }

    /// Makes `edit` to the file, given its text, then has `db` follow it.
    /// The file must be as last read, so that one caught halfway through
    /// being saved, or changed and not yet read, isn't overwritten.
    pub(crate) fn edit(
        &mut self,
        db: &mut ConfigDb,
        edit: impl FnOnce(&ConfigFile, &str) -> Result<Declared, config_file::Error>,
    ) -> Result<(), config_file::Error> {
        let text = self.file.read()?;
        let (Some(text), Some(read)) = (text, &self.read) else {
            return Err(config_file::Error::Changed(self.file.path().to_owned()));
        };
        if text != *read {
            return Err(config_file::Error::Changed(self.file.path().to_owned()));
        }
        edit(&self.file, &text)?;
        self.reload(db, true);
        Ok(())
    }

    /// Whether the file, missing, waits for a pull round to be written.
    pub(crate) fn awaiting_pull(&self) -> bool {
        self.awaiting_pull
    }

    /// Records why the file can't be used; returns whether that's news.
    fn fail(&mut self, error: String) -> bool {
        self.read = None;
        self.pending = None;
        if self.error.as_ref() == Some(&error) {
            return false;
        }
        tracing::warn!(%error, "this Node's config file can't be used");
        self.error = Some(error);
        true
    }
}

/// A reconcile: the configuration it applied, and its outcome for each
/// Replica or why it couldn't run. States are read against it, so that they
/// describe what Syncthing was told.
struct Reconciled {
    config: Config,
    outcomes: Result<BTreeMap<ItemId, Outcome>, String>,
}

/// What the rounds learned of the other Nodes.
#[derive(Clone, Debug, Default)]
struct Remote {
    /// Each Node's Replicas' states and Backups', as last read, and when.
    states: BTreeMap<NodeId, (Timestamp, protocol::NodeStates)>,
    /// The Nodes whose states the latest round read.
    live: BTreeSet<NodeId>,
    /// The Nodes that spoke another major version of the Node protocol in
    /// the latest round, and theirs.
    incompatible: BTreeMap<NodeId, u32>,
}

/// Signalled whenever what the API shows may have changed, so that the web
/// UI can show it.
type Changes = Arc<watch::Sender<()>>;

fn signal(changes: &Changes) {
    changes.send_replace(());
}

/// This Node's Replicas, as last seen in Syncthing.
struct Replicas {
    /// The last reconcile, if one has run.
    reconciled: Option<Arc<Reconciled>>,
    states: BTreeMap<ItemId, ReplicaState>,
    /// The path each state was read for, since a Replica added again
    /// elsewhere starts afresh.
    read_for: BTreeMap<ItemId, AbsPath>,
    /// How many refreshes have started, and which of them `states` are
    /// from, so that one overtaken by a later one is dropped.
    started: u64,
    applied: u64,
    /// When each Replica that is current was last read so.
    current: BTreeMap<ItemId, Confirmed>,
    /// When each Replica was last confirmed current, as of when it last
    /// stopped being current; see [`SavedState::last_current`].
    last_current: BTreeMap<ItemId, Confirmed>,
    /// The state last logged for each Replica, to log changes only.
    logged: BTreeMap<ItemId, ReplicaState>,
    /// The senders each Replica was connected to when its state was read.
    connected: BTreeMap<ItemId, BTreeSet<NodeId>>,
}

impl Replicas {
    /// When `item`'s Replica at `path` was last confirmed current, if ever.
    fn confirmed(&self, item: &ItemId, path: &AbsPath) -> Option<Timestamp> {
        self.current
            .get(item)
            .or_else(|| self.last_current.get(item))
            .filter(|confirmed| confirmed.path == *path)
            .map(|confirmed| confirmed.at)
    }
}

impl<T: LocalApi + Clone> Daemon<T> {
    /// Opens the state in `state_dir`, creating it if needed, for this
    /// device, with the config file at `config_file`. Fails if another
    /// daemon uses the state.
    pub async fn open_with(
        api: T,
        state_dir: &Path,
        config_file: PathBuf,
        port: u16,
    ) -> Result<Self, Error> {
        let tailnet = api.status().await?;
        let state_error = |path: &Path| {
            let path = path.to_owned();
            move |source| Error::State { path, source }
        };
        fs::create_dir_all(state_dir).map_err(state_error(state_dir))?;
        let lock_file = state_dir.join(LOCK_FILE);
        let lock = File::create(&lock_file).map_err(state_error(&lock_file))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(Error::StateLocked {
                    path: state_dir.to_owned(),
                });
            }
            Err(fs::TryLockError::Error(source)) => return Err(state_error(&lock_file)(source)),
        }
        let state_file = state_dir.join(STATE_FILE);
        let (mut db, last_current) = load(&state_file, tailnet.me().id.clone(), tailnet.owner())?;
        // Count the state as it was opened as saved, so nothing is written
        // until it changes; a daemon that changed nothing writes no file.
        let saved = Mutex::new(snapshot(&db, tailnet.owner(), &last_current));
        let home = home(std::env::var("HOME").ok());
        let declarations = Declarations::open(ConfigFile::new(config_file, home.clone()), &mut db);
        let db = Arc::new(Mutex::new(db));
        let replicas = Arc::new(Mutex::new(Replicas {
            reconciled: None,
            states: BTreeMap::new(),
            read_for: BTreeMap::new(),
            started: 0,
            applied: 0,
            current: BTreeMap::new(),
            last_current,
            logged: BTreeMap::new(),
            connected: BTreeMap::new(),
        }));
        let state = Arc::new(StateFile {
            path: state_file,
            owner: tailnet.owner(),
            db: db.clone(),
            replicas: replicas.clone(),
            saved,
        });
        Ok(Self {
            api,
            port,
            tailnet,
            _lock: lock,
            db,
            state,
            declarations: Arc::new(Mutex::new(declarations)),
            driver: None,
            replicas,
            edited: Arc::default(),
            remote: Arc::default(),
            changes: Arc::new(watch::Sender::new(())),
            conflict_gates: Arc::default(),
            retention: RETENTION_WINDOW,
            home,
            bluetooth: None,
            remote_input: RemoteInput::Off,
            https: None,
            backups: None,
            clouds: None,
            tvs: Arc::new(Tvs::open(state_dir)),
            app_outcomes: Arc::default(),
            couchdb: None,
            claimed: Arc::default(),
            database_health: Arc::default(),
        })
    }

    /// Makes the daemon keep what it keeps for `retention`, instead of
    /// [`RETENTION_WINDOW`].
    pub fn with_retention(mut self, retention: Duration) -> Self {
        self.retention = retention;
        self
    }

    /// Makes the daemon configure Syncthing through `driver` each round.
    pub fn with_driver(mut self, driver: Driver) -> Self {
        self.driver = Some(driver);
        self
    }

    /// Makes the daemon manage this Node's Peripherals through `bluetooth`.
    pub fn with_bluetooth(mut self, bluetooth: Bluetooth) -> Self {
        self.bluetooth = Some(bluetooth);
        self
    }

    /// Makes the daemon take Remote Input as `remote_input` allows.
    pub fn with_remote_input(mut self, remote_input: RemoteInput) -> Self {
        self.remote_input = remote_input;
        self
    }

    /// Makes the daemon take this Node's Backups and receive the other
    /// Nodes', with `backups`.
    pub fn with_backups(mut self, backups: Backups) -> Self {
        self.backups = Some(Arc::new(backups));
        self
    }

    /// Makes the daemon carry pulls between `couchdb` and other Nodes'.
    pub fn with_databases(mut self, couchdb: couchdb::Client) -> Self {
        self.couchdb = Some(couchdb);
        self
    }

    fn replication(&self) -> Option<Arc<replication::Transport<T>>> {
        Some(Arc::new(replication::Transport {
            tailscale: self.api.clone(),
            db: self.db.clone(),
            me: self.tailnet.me().id.clone(),
            owner: self.tailnet.owner(),
            port: self.port,
            replicator: self.couchdb.as_ref()?.replicator(),
            claimed: self.claimed.clone(),
        }))
    }

    /// Makes the daemon sync this Node's Cloud Folders through the rclone at
    /// `socket`, if any, keeping their state in `state_dir`.
    pub fn with_clouds(mut self, state_dir: &Path, socket: Option<PathBuf>) -> io::Result<Self> {
        let clouds = Clouds::open(state_dir, socket, self.retention, self.changes.clone())?;
        self.clouds = Some(Arc::new(clouds));
        Ok(self)
    }

    /// Makes the daemon control this Node's TVs through `tvs`.
    #[cfg(test)]
    pub(crate) fn with_tvs(mut self, tvs: Tvs) -> Self {
        self.tvs = Arc::new(tvs);
        self
    }

    pub fn db(&self) -> &Arc<Mutex<ConfigDb>> {
        &self.db
    }

    /// Reads this device's status again and starts serving on its current
    /// addresses, retrying while tailscaled isn't ready or none of them can
    /// be bound. Fails if this device's node ID or owner changed.
    pub async fn relisten(&mut self) -> Result<JoinSet<Infallible>, Error> {
        let mut delay = Duration::from_secs(1);
        loop {
            let attempt = async {
                let tailnet = self.api.status().await?;
                if (tailnet.me().id.clone(), tailnet.owner())
                    != (self.tailnet.me().id.clone(), self.tailnet.owner())
                {
                    return Err(Error::IdentityChanged);
                }
                self.tailnet = tailnet;
                self.listen().await
            };
            match attempt.await {
                Err(error) if error.is_transient() => {
                    tracing::warn!(%error, "can't listen yet; retrying in {}s", delay.as_secs());
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
                result => return result,
            }
        }
    }

    /// Whether the UI and Apps are served over HTTPS, for which this device
    /// needs a name.
    fn serves_https(&self) -> bool {
        self.https.is_some() && !self.tailnet.me().dns_name.is_empty()
    }

    /// What the API's and the web UI's handlers share.
    fn api(&self) -> api::Api<T> {
        api::Api {
            db: self.db.clone(),
            replicas: self.replicas.clone(),
            tailscale: self.api.clone(),
            edited: self.edited.clone(),
            remote: self.remote.clone(),
            conflicts: self.conflict_ops(),
            state: self.state.clone(),
            declarations: self.declarations.clone(),
            home: self.home.clone(),
            port: self.port,
            changes: self.changes.clone(),
            bluetooth: self.bluetooth.clone(),
            remote_input: self.remote_input.clone(),
            backups: self.backups.clone(),
            clouds: self.clouds.clone(),
            tvs: self.tvs.clone(),
            apps: apps::Here {
                https: self.serves_https(),
                outcomes: self.app_outcomes.clone(),
            },
            database_health: self.couchdb.as_ref().map(|_| self.database_health.clone()),
        }
    }

    /// Starts serving the Node protocol, and the repositories this Node
    /// receives Backups in, on each of this device's Tailscale addresses.
    /// An address that isn't configured on this machine is skipped, unless
    /// none can be used.
    pub async fn listen(&self) -> Result<JoinSet<Infallible>, Error> {
        let authorizer = Arc::new(Authorizer::for_tailnet(self.api.clone(), &self.tailnet));
        let mut servers = JoinSet::new();
        let me = self.tailnet.me();
        let tls = self.https.as_ref().map(|(port, path)| {
            (
                *port,
                ui::https::watch(path.clone(), me.dns_name.clone(), &mut servers),
            )
        });
        let mut ips = Vec::new();
        for ip in &me.ips {
            let addr = SocketAddr::new(*ip, self.port);
            let listener = match TcpListener::bind(addr).await {
                Ok(listener) => listener,
                Err(error) if error.kind() == io::ErrorKind::AddrNotAvailable => {
                    tracing::warn!(%addr, %error, "skipping an address this machine doesn't have");
                    continue;
                }
                Err(source) => return Err(Error::Listen { addr, source }),
            };
            tracing::info!(%addr, "serving the Node protocol and the API");
            ips.push(*ip);
            let api = self.api();
            let web = ui::router(api.clone()).merge(audio::router());
            let mut secure_port = None;
            if let Some((port, cert)) = &tls
                && !me.dns_name.is_empty()
            {
                let addr = SocketAddr::new(*ip, *port);
                match TcpListener::bind(addr).await {
                    Ok(listener) => {
                        let host = format!("{}:{port}", me.dns_name.to_ascii_lowercase());
                        let mut allowed = BTreeSet::from([host]);
                        if *port == 443 {
                            allowed.insert(me.dns_name.to_ascii_lowercase());
                        }
                        let router = auth::only_for_hosts(
                            ui::https::router(web.clone(), api.clone()),
                            allowed,
                        );
                        servers.spawn(auth::serve_with(
                            listener,
                            router,
                            authorizer.clone(),
                            auth::HEADER_TIMEOUT,
                            Some(cert.clone()),
                        ));
                        secure_port = Some((*port, cert.clone()));
                    }
                    Err(error) => tracing::error!(%addr, %error, "can't serve the HTTPS UI"),
                }
            }
            let mut router = protocol::router(self.db.clone())
                .merge(api::router(api.clone()))
                .merge(ui::https::http(web, me.clone(), addr, secure_port))
                .merge(peripherals::router(api.clone()))
                .merge(tvs::router(api.clone()))
                .merge(apps::router(api.clone()))
                .merge(clouds::router(api));
            if let Some(transport) = self.replication() {
                router = router.merge(replication::peer_router(transport));
            }
            let router = auth::only_for_hosts(router, hosts(self.tailnet.me(), self.port));
            servers.spawn(auth::serve(listener, router, authorizer.clone()));
            if let Some(backups) = &self.backups {
                let addr = SocketAddr::new(*ip, backups.port);
                let listener = TcpListener::bind(addr)
                    .await
                    .map_err(|source| Error::Listen { addr, source })?;
                tracing::info!(%addr, "serving the repositories this Node receives backups in");
                let router =
                    auth::only_for_hosts(backups.router(), hosts(self.tailnet.me(), backups.port));
                servers.spawn(auth::serve(listener, router, authorizer.clone()));
            }
        }
        if ips.is_empty() {
            return Err(Error::NoAddress);
        }
        let apps = apps::Server {
            declarations: self.declarations.clone(),
            changes: self.changes.clone(),
            authorizer,
            me: me.clone(),
            ips,
            certificate: tls
                .filter(|_| self.serves_https())
                .map(|(_, certificate)| certificate),
            outcomes: self.app_outcomes.clone(),
        };
        servers.spawn(apps.run());
        Ok(servers)
    }

    /// Pulls and merges the records of every Node that answers, drops
    /// versions older than the Retention Window, then saves.
    pub async fn pull_round(&self) -> Result<Round, Error> {
        let tailnet = match self.api.status().await {
            Ok(tailnet) => tailnet,
            Err(error) => {
                // No Node can be reached without Tailscale.
                self.remote.lock().unwrap().live.clear();
                signal(&self.changes);
                return Err(error.into());
            }
        };
        let identity = |tailnet: &Tailnet| (tailnet.me().id.clone(), tailnet.owner());
        if identity(&tailnet) != identity(&self.tailnet) {
            return Err(Error::IdentityChanged);
        }
        if hosts(tailnet.me(), self.port) != hosts(self.tailnet.me(), self.port) {
            return Err(Error::AddressesChanged);
        }
        let mut round = Round::default();
        let mut pulls = JoinSet::new();
        for discovery::Found {
            device,
            addr,
            hello,
        } in discovery::discover(&tailnet, self.port, HELLO_TIMEOUT).await
        {
            match hello {
                Ok(hello) if hello.protocol == protocol::MAJOR => {
                    pulls.spawn(async move {
                        let pulled = protocol::pull(addr, &hello, PULL_TIMEOUT).await;
                        let read = protocol::states(addr, PULL_TIMEOUT)
                            .await
                            .ok()
                            .map(|read| (Timestamp::now(), read));
                        (device, pulled, read)
                    });
                }
                Ok(hello) => {
                    let error = protocol::Error::Incompatible {
                        addr,
                        theirs: hello.clone(),
                    };
                    tracing::warn!(node = %device.name, %error, "not exchanging records");
                    round.incompatible.push((device.id, hello));
                }
                Err(error) => {
                    tracing::warn!(node = %device.name, %error, "a Node answered with an error");
                    round.failed.push(device.id);
                }
            }
        }
        // Merge each Node's records as they arrive, so a slow Node doesn't
        // hold up the rest.
        let mut read = BTreeMap::new();
        while let Some(joined) = pulls.join_next().await {
            let (device, pulled, states) = joined.expect("pull tasks don't panic");
            if let Some(states) = states {
                read.insert(device.id.clone(), states);
            }
            match pulled {
                Ok((store, skipped)) => {
                    if skipped > 0 {
                        tracing::warn!(
                            from = %device.name,
                            skipped,
                            "skipped records or versions that can't be read"
                        );
                    }
                    let rejected =
                        merge(&self.declarations, &self.db, self.backups.as_ref(), &store);
                    if rejected > 0 {
                        tracing::warn!(
                            from = %device.name,
                            rejected,
                            "left out versions written more than 5 minutes ahead of this Node's clock; check the clocks of the Nodes and of this machine"
                        );
                    }
                    round.pulled.push(device.id);
                }
                Err(error) => {
                    tracing::warn!(node = %device.name, %error, "can't pull records");
                    round.failed.push(device.id);
                }
            }
        }
        let (changed, backups_changed) = {
            let mut declarations = self.declarations.lock().unwrap();
            let mut db = self.db.lock().unwrap();
            let before = self.backups.as_ref().map(|_| backup_versions(&db));
            let changed = declarations.pulled(&mut db);
            let backups_changed = before.is_some_and(|before| backup_versions(&db) != before);
            (changed, backups_changed)
        };
        if changed {
            signal(&self.changes);
        }
        if backups_changed && let Some(backups) = &self.backups {
            backups.config_changed();
        }
        // Published together, so that what is live is all from this round.
        // States are only shown, so a Node that can't answer keeps its
        // last-known ones.
        {
            let mut remote = self.remote.lock().unwrap();
            remote.live = read.keys().cloned().collect();
            remote.states.extend(read);
            remote.incompatible = round
                .incompatible
                .iter()
                .map(|(node, hello)| (node.clone(), hello.protocol))
                .collect();
        }
        signal(&self.changes);
        // Keep what was merged even if configuring Syncthing, which can be
        // slow, is interrupted.
        self.save()?;
        round.syncthing = self.drive(&tailnet).await;
        self.refresh().await;
        self.db
            .lock()
            .unwrap()
            .prune(Timestamp::now(), self.retention);
        tracing::debug!(
            pulled = round.pulled.len(),
            incompatible = round.incompatible.len(),
            failed = round.failed.len(),
            "pull round done"
        );
        self.save()?;
        signal(&self.changes);
        Ok(round)
    }

    /// Publishes Syncthing's device ID and configures Syncthing to match the
    /// configuration, as this device's status `tailnet` describes it.
    async fn drive(&self, tailnet: &Tailnet) -> Option<syncthing::Report> {
        let driver = self.driver.as_ref()?;
        let record = |config: Config, outcomes| {
            let reconciled = Reconciled { config, outcomes };
            self.replicas.lock().unwrap().reconciled = Some(Arc::new(reconciled));
        };
        let device_id = match driver.client().device_id().await {
            Ok(device_id) => device_id,
            Err(error) => {
                let config = self.db.lock().unwrap().config().on_tailnet(tailnet);
                let reason = format!("can't be synced: Syncthing can't be reached: {error}");
                record(config, Err(reason));
                return None;
            }
        };
        if let Err(error) =
            self.db
                .lock()
                .unwrap()
                .publish(Timestamp::now(), device_id.clone(), self.home.clone())
        {
            tracing::warn!(%error, "can't publish this Node's record");
        }
        let config = self.db.lock().unwrap().config().on_tailnet(tailnet);
        match driver.reconcile(&config, tailnet, &device_id).await {
            Ok(report) => {
                record(config, Ok(report.replicas.clone()));
                Some(report)
            }
            Err(error) => {
                let reason = format!("can't be synced: configuring Syncthing failed: {error}");
                record(config, Err(reason));
                None
            }
        }
    }

    /// Reads this Node's Replicas' states from Syncthing again, and logs
    /// the ones that changed. Refreshes may overlap; one that finishes after
    /// a later one is dropped.
    pub async fn refresh(&self) {
        let Some(driver) = &self.driver else {
            return;
        };
        let me = self.db.lock().unwrap().node().clone();
        let (reconciled, number) = {
            let mut replicas = self.replicas.lock().unwrap();
            let Some(reconciled) = replicas.reconciled.clone() else {
                return;
            };
            replicas.started += 1;
            (reconciled, replicas.started)
        };
        let config = &reconciled.config;
        // Taken before reading, so that a confirmation is never dated later
        // than it happened.
        let read_at = Timestamp::now();
        let observed = match &reconciled.outcomes {
            Ok(outcomes) => driver.observe_all(config, &me, outcomes).await,
            Err(_) => BTreeMap::new(),
        };
        let connected: BTreeMap<ItemId, BTreeSet<NodeId>> = observed
            .iter()
            .map(|(item, observed)| (*item, observed.connected.clone()))
            .collect();
        let mut states: BTreeMap<ItemId, ReplicaState> = match &reconciled.outcomes {
            Ok(_) => observed
                .into_iter()
                .map(|(item, observed)| (item, observed.state))
                .collect(),
            Err(reason) => config
                .replicas_on(&me)
                .into_iter()
                .map(|local| {
                    let message = reason.clone();
                    (local.item_id, ReplicaState::Error { message })
                })
                .collect(),
        };
        let mut replicas = self.replicas.lock().unwrap();
        if number < replicas.applied {
            return;
        }
        replicas.connected = connected;
        replicas.applied = number;
        let Replicas {
            states: before,
            read_for,
            current,
            last_current,
            logged,
            ..
        } = &mut *replicas;
        // An unreadable Replica's Item and path aren't known.
        let path_of = |item: &ItemId| {
            config
                .items
                .get(item)
                .and_then(|entry| entry.replicas.get(&me))
                .map(|replica| replica.path())
        };
        for (item, state) in &mut states {
            let path = path_of(item);
            match (&*state, path) {
                (ReplicaState::Current, Some(path)) => {
                    let path = path.clone();
                    current.insert(*item, Confirmed { path, at: read_at });
                }
                _ => {
                    if let Some(confirmed) = current.remove(item) {
                        last_current.insert(*item, confirmed);
                    }
                }
            }
            if let ReplicaState::Behind {
                last_current: at, ..
            } = state
            {
                *at = last_current
                    .get(item)
                    .filter(|confirmed| Some(&confirmed.path) == path)
                    .map(|confirmed| confirmed.at);
            }
            // Syncing comes and goes with each change, so it isn't logged.
            if matches!(state, ReplicaState::Syncing { .. })
                || logged
                    .get(item)
                    .is_some_and(|logged| same_kind(logged, state))
            {
                continue;
            }
            let name = config
                .items
                .get(item)
                .and_then(|entry| entry.replicas.get(&me))
                .map_or("", |replica| replica.name.as_str());
            let path = path.map_or("", AbsPath::as_str);
            if matches!(state, ReplicaState::Error { .. }) {
                tracing::warn!(%item, %name, %path, "this Node's replica {state}");
            } else {
                tracing::info!(%item, %name, %path, "this Node's replica {state}");
            }
            logged.insert(*item, state.clone());
        }
        for (item, confirmed) in std::mem::take(current) {
            if states.contains_key(&item) {
                current.insert(item, confirmed);
            } else {
                last_current.insert(item, confirmed);
            }
        }
        // Forget the Replicas that are gone, or moved elsewhere; keep the
        // ones that can't be read.
        let unusable = config.unusable_on(&me);
        last_current.retain(|item, confirmed| {
            unusable.contains(item)
                || match path_of(item) {
                    Some(path) => *path == confirmed.path,
                    None => !config.was_removed(*item, &me) && !config.items.contains_key(item),
                }
        });
        logged.retain(|item, _| states.contains_key(item));
        *read_for = states
            .keys()
            .filter_map(|item| Some((*item, path_of(item)?.clone())))
            .collect();
        *before = states;
        drop(replicas);
        signal(&self.changes);
    }

    /// Reads the config file again, and makes the records follow it once
    /// two reads find the same change. Returns whether what the API shows
    /// changed.
    pub fn reload(&self) -> Result<bool, Error> {
        let (changed, backups_changed) = {
            let mut declarations = self.declarations.lock().unwrap();
            let mut db = self.db.lock().unwrap();
            let before = self.backups.as_ref().map(|_| backup_versions(&db));
            let changed = declarations.reload(&mut db, false);
            let backups_changed = before.is_some_and(|before| backup_versions(&db) != before);
            (changed, backups_changed)
        };
        if changed {
            self.save()?;
            signal(&self.changes);
        }
        if backups_changed && let Some(backups) = &self.backups {
            backups.config_changed();
        }
        Ok(changed)
    }

    /// This Node's Replicas' states, as last read.
    pub fn states(&self) -> BTreeMap<ItemId, ReplicaState> {
        self.replicas.lock().unwrap().states.clone()
    }

    /// Saves, also keeping when the Replicas that are current now were last
    /// confirmed so, for once the daemon runs again.
    pub fn save_on_stop(&self) -> Result<(), Error> {
        {
            let mut replicas = self.replicas.lock().unwrap();
            let current = replicas.current.clone();
            replicas.last_current.extend(current);
        }
        self.save()
    }

    /// Writes the records and clock to the state file, if they changed.
    pub fn save(&self) -> Result<(), Error> {
        self.state.save()
    }
}

/// The winning version of every Backup record in `db` — live, unreadable, or
/// tombstoned — for detecting changes without rebuilding the full [`Config`].
fn backup_versions(db: &ConfigDb) -> Vec<(String, Hlc, Content)> {
    db.store()
        .records()
        .filter(|(key, _)| key.kind == BACKUP_KIND)
        .map(|(key, record)| {
            let (hlc, content) = record.latest();
            (key.id.clone(), hlc.clone(), content.clone())
        })
        .collect()
}

/// Merges `store`, another Node's records, into `db`, and returns how many
/// versions were left out for being from too far ahead. What this Node's
/// config file declares wins over any other version of its records the
/// merge brought in. Signals `backups` if any Backup record's winning version
/// changed.
fn merge(
    declarations: &Mutex<Declarations>,
    db: &Mutex<ConfigDb>,
    backups: Option<&Arc<Backups>>,
    store: &Store,
) -> usize {
    let declarations = declarations.lock().unwrap();
    let mut db = db.lock().unwrap();
    let before = backups.map(|_| backup_versions(&db));
    let rejected = db.merge(store, Timestamp::now());
    declarations.declare(&mut db);
    let backups_changed = before.is_some_and(|before| backup_versions(&db) != before);
    drop(db);
    drop(declarations);
    if backups_changed && let Some(backups) = backups {
        backups.config_changed();
    }
    rejected
}

/// The `Host`s a request to `device`'s daemon on `port` may name: its
/// Tailscale addresses and its full MagicDNS name, if it has one. Not its
/// short name, which whatever network the browser is on may answer for.
/// The home `HOME` names, if it is absolute and has no `..`.
fn home(var: Option<String>) -> Option<AbsPath> {
    let var = var.filter(|home| home.starts_with('/'))?;
    AbsPath::new(crate::api::normalize(&var)).ok()
}

fn hosts(device: &tailscale::Device, port: u16) -> BTreeSet<String> {
    let addrs = device
        .ips
        .iter()
        .map(|ip| SocketAddr::new(*ip, port).to_string());
    let name = (!device.dns_name.is_empty())
        .then(|| format!("{}:{port}", device.dns_name.to_ascii_lowercase()));
    addrs.chain(name).collect()
}

/// The state file's contents for `db`, a copy of `owner`'s Fleet.
fn snapshot(db: &ConfigDb, owner: Owner, last_current: &BTreeMap<ItemId, Confirmed>) -> Vec<u8> {
    let state = SavedState {
        format: STATE_FORMAT,
        owner,
        clock: db.last_reading(),
        records: db.store().clone(),
        last_current: last_current.clone(),
    };
    serde_json::to_vec(&state).expect("the state serializes")
}

/// Reads the state file for `node` of `owner`'s Fleet, and when its
/// Replicas were last confirmed current, or starts empty if there is none.
fn load(
    path: &Path,
    node: NodeId,
    owner: Owner,
) -> Result<(ConfigDb, BTreeMap<ItemId, Confirmed>), Error> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok((ConfigDb::new(node, Store::default()), BTreeMap::new()));
        }
        Err(source) => {
            return Err(Error::State {
                path: path.to_owned(),
                source,
            });
        }
    };
    let decode_error = |source| Error::StateDecode {
        path: path.to_owned(),
        source,
    };
    let StateFormat { format } = serde_json::from_slice(&bytes).map_err(decode_error)?;
    if format != STATE_FORMAT {
        return Err(Error::StateFormat {
            path: path.to_owned(),
            format,
        });
    }
    let saved: SavedState = serde_json::from_slice(&bytes).map_err(decode_error)?;
    if saved.owner != owner {
        return Err(Error::StateOwner {
            path: path.to_owned(),
        });
    }
    if saved.clock.node != node {
        return Err(Error::StateNode {
            path: path.to_owned(),
            saved: saved.clock.node,
            current: node,
        });
    }
    let db = ConfigDb::resume(node, saved.records, &saved.clock);
    Ok((db, saved.last_current))
}

/// Whether two states are the same kind, for errors the same error, and
/// for being behind the same cause.
fn same_kind(a: &ReplicaState, b: &ReplicaState) -> bool {
    match (a, b) {
        (ReplicaState::Error { message: a }, ReplicaState::Error { message: b }) => a == b,
        (ReplicaState::Behind { cause: a, .. }, ReplicaState::Behind { cause: b, .. }) => a == b,
        _ => std::mem::discriminant(a) == std::mem::discriminant(b),
    }
}

/// How to run the daemon.
#[derive(Clone, Debug)]
pub struct Options {
    pub state_dir: PathBuf,
    /// This Node's config file.
    pub config_file: PathBuf,
    pub port: u16,
    pub tailscale_socket: PathBuf,
    pub pull_every: Duration,
    /// See [`Daemon::with_retention`].
    pub retention: Duration,
    /// How to reach Syncthing, if the daemon is to drive it.
    pub syncthing: Option<SyncthingOptions>,
    /// Whether to take Remote Input, through a virtual keyboard and pointer.
    pub remote_input: bool,
    pub https: Option<(u16, PathBuf)>,
    /// The port Nodes serve the repositories they receive Backups in on.
    pub backup_port: u16,
    /// A file holding the restic repositories' password, without which
    /// this Node takes no snapshots of its Backups.
    pub backup_password_file: Option<PathBuf>,
    /// The API socket of the rclone that syncs Cloud Folders, without which
    /// this Node syncs none.
    pub rclone_socket: Option<PathBuf>,
    /// Whether to replicate Databases through the local CouchDB, whose
    /// credential systemd supplies, and the Database Clients to give
    /// accounts there, whose credentials systemd supplies too.
    pub databases: Option<Vec<DatabaseClient>>,
}

/// How the daemon reaches the Syncthing instance it drives.
#[derive(Clone, Debug)]
pub struct SyncthingOptions {
    /// Syncthing's GUI and REST API socket.
    pub socket: PathBuf,
    /// A file holding Syncthing's API key.
    pub api_key_file: PathBuf,
}

/// Runs the daemon. It waits for tailscaled to be ready, then serves and
/// pulls, listening again when this device's Tailscale addresses change.
/// It stops when a server fails, or when this device's Tailscale identity
/// changes, since its records then belong to the old one.
pub async fn run(options: Options) -> Result<(), Error> {
    let api = Client::new(options.tailscale_socket);
    let mut daemon = open_when_ready(api, &options.state_dir, &options.config_file, options.port)
        .await?
        .with_retention(options.retention)
        .with_remote_input(if options.remote_input {
            RemoteInput::open()
        } else {
            RemoteInput::Off
        });
    daemon.https = options.https;
    let couchdb = options
        .databases
        .as_deref()
        .map(couchdb::Client::from_systemd)
        .transpose()
        .map_err(Error::Databases)?;
    let backups = Backups::open(
        &options.state_dir,
        options.backup_port,
        options.backup_password_file,
        couchdb.clone(),
    )
    .map_err(|source| Error::State {
        path: options.state_dir.clone(),
        source,
    })?;
    daemon = daemon.with_backups(backups);
    daemon = daemon
        .with_clouds(&options.state_dir, options.rclone_socket)
        .map_err(|source| Error::State {
            path: options.state_dir.clone(),
            source,
        })?;
    if let Some(couchdb) = couchdb {
        daemon = daemon.with_databases(couchdb);
    }
    if !daemon.tailnet.me().caches_network_maps {
        tracing::warn!(
            "this device doesn't cache Tailscale's network map, so if it restarts while Tailscale's control server is out of reach, it can't reach the other Nodes until it is back; give it the cache-network-maps node attribute"
        );
    }
    if let Some(syncthing) = &options.syncthing {
        let path = &syncthing.api_key_file;
        let api_key_error = |reason: String| Error::ApiKey {
            path: path.clone(),
            reason,
        };
        let api_key = fs::read_to_string(path).map_err(|error| api_key_error(error.to_string()))?;
        let client = syncthing::Client::new(&syncthing.socket, api_key.trim())
            .map_err(|error| api_key_error(error.to_string()))?;
        daemon = daemon.with_driver(Driver::new(client, options.retention));
    }
    match Bluez::open().await {
        Ok(bluez) => daemon = daemon.with_bluetooth(Bluetooth::Bluez(bluez)),
        Err(error) => tracing::warn!(%error, "can't manage this Node's Peripherals"),
    }
    let stopped = serve(&mut daemon, options.pull_every).await;
    // Whatever stopped the daemon, keep what it merged since the last save.
    if let Err(error) = daemon.save_on_stop() {
        tracing::error!(%error, "saving before stopping failed");
    }
    stopped
}

/// Serves and pulls until something stops the daemon, such as SIGTERM or
/// SIGINT, which stop it normally.
async fn serve(daemon: &mut Daemon<Client>, pull_every: Duration) -> Result<(), Error> {
    let signal = |kind| unix::signal(kind).map_err(Error::Signals);
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut servers = daemon.relisten().await?;
    let mut pulls = tokio::time::interval(pull_every);
    pulls.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut reloads = tokio::time::interval(RELOAD_EVERY);
    reloads.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Dropped, and so stopped, with the daemon's other tasks.
    let mut tasks = JoinSet::new();
    let changed = Arc::new(Notify::new());
    let queue = Arc::new(conflicts::Queue::default());
    // Records change in pull rounds and reloads; rounds also retry what
    // failed.
    let placing = Arc::new(Notify::new());
    {
        let (queue, replicas) = (queue.clone(), daemon.replicas.clone());
        let me = daemon.db.lock().unwrap().node().clone();
        let (retention, changes) = (daemon.retention, daemon.changes.clone());
        tasks.spawn(async move { queue.work(replicas, me, retention, changes).await });
    }
    if let Some(driver) = daemon.driver.clone() {
        let (changed, queue) = (changed.clone(), queue.clone());
        tasks.spawn(async move { driver.watch(&changed, |seen| queue.add(seen)).await });
    }
    if let Some(Bluetooth::Bluez(bluez)) = daemon.bluetooth.clone() {
        let changes = daemon.changes.clone();
        tasks.spawn(async move {
            match bluez.watch(|| self::signal(&changes)).await {
                Ok(()) => tracing::warn!(
                    "lost the system bus, so Peripherals can't be managed until heighliner restarts"
                ),
                Err(error) => tracing::warn!(%error, "can't follow BlueZ's changes; pages show them only on their next refresh, and the bar may not name the Peripherals connected"),
            }
        });
    }
    if let Some(backups) = daemon.backups.clone() {
        let (runner, api, db) = (backups.clone(), daemon.api.clone(), daemon.db.clone());
        tasks.spawn(async move { runner.run(&api, &db).await });
        let (receiver, api, db) = (backups.clone(), daemon.api.clone(), daemon.db.clone());
        tasks.spawn(async move { receiver.receive(&api, &db).await });
        let (api, db) = (daemon.api.clone(), daemon.db.clone());
        tasks.spawn(async move { backups.retain(&api, &db).await });
    }
    if let Some(clouds) = daemon.clouds.clone() {
        let db = daemon.db.clone();
        tasks.spawn(async move { clouds.run(&db).await });
    }
    if let (Some(couchdb), Some(transport)) = (daemon.couchdb.clone(), daemon.replication()) {
        let forwarder = replication::local_router(transport);
        tasks.spawn(async move {
            let addr = couchdb::FORWARDER;
            let mut delay = Duration::from_secs(1);
            let listener = loop {
                match TcpListener::bind(addr).await {
                    Ok(listener) => break listener,
                    Err(error) => tracing::error!(%addr, %error, "can't forward the local CouchDB's pulls; retrying in {}s", delay.as_secs()),
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(60));
            };
            tracing::info!(%addr, "forwarding the local CouchDB's pulls");
            if let Err(error) = axum::serve(listener, forwarder).await {
                tracing::error!(%error, "stopped forwarding the local CouchDB's pulls");
            }
        });
        let (db, claimed, placing) = (daemon.db.clone(), daemon.claimed.clone(), placing.clone());
        let me = daemon.tailnet.me().id.clone();
        // The latest round's view, checked apart from placement, so a slow
        // check never holds up the next round. Rounds it misses are skipped.
        let (placed, mut checking) = watch::channel(None);
        let (health, checker, check_as) =
            (daemon.database_health.clone(), couchdb.clone(), me.clone());
        let setup = daemon.database_health.clone();
        // Pages show what each check and setup attempt found.
        let (checked, set_up) = (daemon.changes.clone(), daemon.changes.clone());
        tasks.spawn(async move {
            while checking.changed().await.is_ok() {
                let round: Option<Arc<(Config, placement::Placed)>> =
                    checking.borrow_and_update().clone();
                if let Some(round) = round {
                    let (config, placed) = &*round;
                    placement::health::check(&checker, &check_as, config, placed, &health).await;
                    self::signal(&checked);
                }
            }
        });
        tasks.spawn(async move {
            let mut delay = Duration::from_secs(1);
            while let Err(error) = couchdb.ensure_replicator().await {
                setup.lock().unwrap().set_up(Err(&error));
                self::signal(&set_up);
                tracing::warn!(%error, "can't set up the replication account; retrying in {}s", delay.as_secs());
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(60));
            }
            setup.lock().unwrap().set_up(Ok(()));
            self::signal(&set_up);
            // Before the first pull round, so a removed client or an old
            // password stops working as soon as it can. It logs failures.
            let _ = clients::reconcile(&couchdb, &me, None, &claimed).await;
            loop {
                // First after a pull round, failed or not, so that one
                // that succeeds restores a lost state directory's records
                // before they could look removed.
                placing.notified().await;
                let config = db.lock().unwrap().config();
                let round = placement::reconcile(&couchdb, &me, &config, &claimed).await;
                let round = round.unwrap_or_else(|error| {
                    tracing::warn!(%error, "can't place Databases in the local CouchDB; retrying after the next pull round");
                    placement::Placed::new()
                });
                let round = Arc::new((config, round));
                placed.send_replace(Some(round.clone()));
                let _ = clients::reconcile(&couchdb, &me, Some(&round.0), &claimed).await;
            }
        });
    }
    let mut last_sweep: Option<Instant> = None;
    let edited = daemon.edited.clone();
    loop {
        tokio::select! {
            // An edit is applied by a round, now rather than at its time.
            _ = edited.notified() => pulls.reset_immediately(),
            _ = reloads.tick() => match daemon.reload() {
                Ok(true) => {
                    pulls.reset_immediately();
                    placing.notify_one();
                }
                Ok(false) => {}
                Err(error) => tracing::warn!(%error, "saving the records after the config file changed failed"),
            },
            _ = changed.notified() => {
                tokio::select! {
                    () = daemon.refresh() => {}
                    _ = terminate.recv() => return Ok(()),
                    _ = interrupt.recv() => return Ok(()),
                }
            }
            _ = pulls.tick() => {
                // A round can take a while, for example scanning a mirror
                // before it starts to send, so stop signals interrupt it,
                // and Syncthing's events still refresh the states meanwhile.
                let round = {
                    let daemon = &*daemon;
                    let round = daemon.pull_round();
                    tokio::pin!(round);
                    let refreshing = Cell::new(false);
                    let round = loop {
                        tokio::select! {
                            round = &mut round => break round,
                            () = async {
                                changed.notified().await;
                                refreshing.set(true);
                                daemon.refresh().await;
                                refreshing.set(false);
                            } => {}
                            _ = terminate.recv() => return Ok(()),
                            _ = interrupt.recv() => return Ok(()),
                        }
                    };
                    // The round's own refresh may have read a Replica before
                    // the change that started the one it cut short.
                    if refreshing.get() {
                        changed.notify_one();
                    }
                    round
                };
                match round {
                Err(Error::AddressesChanged) => {
                    tracing::info!("this device's Tailscale addresses or name changed; listening anew");
                    // Stop the servers and their connections first, so the
                    // port is free on addresses that stay.
                    servers.shutdown().await;
                    servers = daemon.relisten().await?;
                    // The round stopped before applying anything.
                    pulls.reset_immediately();
                }
                Err(error @ Error::IdentityChanged) => return Err(error),
                Err(error) => tracing::warn!(%error, "pulling records failed"),
                Ok(round) => {
                    if let Some(backups) = &daemon.backups
                        && !round.pulled.is_empty()
                    {
                        backups.pulled();
                    }
                }
                }
                placing.notify_one();
                if last_sweep.is_none_or(|at| at.elapsed() >= conflicts::SWEEP_EVERY) {
                    queue.sweep();
                    last_sweep = Some(Instant::now());
                } else {
                    queue.retry();
                }
            }
            Some(Err(error)) = servers.join_next() => return Err(Error::Serve(error)),
            _ = terminate.recv() => return Ok(()),
            _ = interrupt.recv() => return Ok(()),
        }
    }
}

/// Opens the daemon, retrying while tailscaled isn't ready.
async fn open_when_ready(
    api: Client,
    state_dir: &Path,
    config_file: &Path,
    port: u16,
) -> Result<Daemon<Client>, Error> {
    let mut delay = Duration::from_secs(1);
    loop {
        match Daemon::open_with(api.clone(), state_dir, config_file.to_owned(), port).await {
            Err(error) if error.is_transient() => {
                tracing::warn!(%error, "can't start yet; retrying in {}s", delay.as_secs());
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
            }
            result => return result,
        }
    }
}

mod api;
mod apps;
mod audio;
mod clients;
mod clouds;
pub use audio::serve_audio;
mod conflicts;
mod peripherals;
mod placement;
mod replication;
mod tvs;
mod ui;

pub use conflicts::ActionError;

#[cfg(test)]
mod tests;
