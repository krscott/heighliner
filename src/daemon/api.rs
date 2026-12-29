//! Serving the daemon's API (see [`crate::api`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use tokio::sync::Notify;

use super::conflicts::{ActionError, Conflicts};
use super::{Changes, Declarations, Remote, Replicas, StateFile, signal};
use crate::api::{
    self, AddDatabase, AddReplica, AppStatus, BackupStatus, Conflict, CreateDatabase,
    DeclaredDatabase, DestinationStatus, ItemStatus, MenuStatus, NodeStatus, Reach, Refused,
    RemovedDatabase, ReplicaStatus, Replication, Resolve, SetPaused, Status, Subject, Track,
    Tracked,
};
use crate::app::{AppState, NodeMenu};
use crate::backup::{BackupStates, Backups};
use crate::bluetooth::Bluetooth;
use crate::cloud::run::Clouds;
use crate::config::{
    BACKUP_KIND, CLOUDS_KIND, Change, Config, ConfigDb, DATABASES_KIND, Edit, EditError, Problem,
    REPLICA_KIND,
};
use crate::config_file::{self, ConfigFile, Declared, Edits};
use crate::daemon::placement::health::Health;
use crate::database::{DatabaseChange, DatabaseDeclaration, DatabaseId, DatabaseName};
use crate::hlc::Timestamp;
use crate::input::RemoteInput;
use crate::model::{AbsPath, ExcludePattern, ItemId, NodeId, Replica, ReplicaState, Role};
use crate::protocol::{self, DatabaseEdits, NodeApps, NodeState, NodeStates, ReplicaEdits};
use crate::syncthing::conflicts::DataConflict;
use crate::tailscale::{self, LocalApi, Tailnet};
use crate::tv::Tvs;

/// What the API's handlers share.
pub(super) struct Api<T> {
    pub(super) db: Arc<Mutex<ConfigDb>>,
    pub(super) replicas: Arc<Mutex<Replicas>>,
    pub(super) tailscale: T,
    /// Notified after each edit, so that it is applied without waiting
    /// for the next round.
    pub(super) edited: Arc<Notify>,
    pub(super) remote: Arc<Mutex<Remote>>,
    pub(super) conflicts: Conflicts,
    pub(super) state: Arc<StateFile>,
    /// Locked before `db` where both are.
    pub(super) declarations: Arc<Mutex<Declarations>>,
    /// The daemon's user's home, which `~` in a path on this Node stands
    /// for.
    pub(super) home: Option<AbsPath>,
    /// The port the daemons serve on.
    pub(super) port: u16,
    pub(super) changes: Changes,
    pub(super) bluetooth: Option<Bluetooth>,
    pub(super) remote_input: RemoteInput,
    /// This Node's part in Backups, if it takes part.
    pub(super) backups: Option<Arc<Backups>>,
    /// This Node's Cloud Folders, if it takes part in them.
    pub(super) clouds: Option<Arc<Clouds>>,
    pub(super) tvs: Arc<Tvs>,
    pub(super) apps: super::apps::Here,
    /// What the local CouchDB last said of this Node's Databases, if it
    /// replicates them.
    pub(super) database_health: Option<Arc<Mutex<Health>>>,
}

impl<T: Clone> Clone for Api<T> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            replicas: self.replicas.clone(),
            tailscale: self.tailscale.clone(),
            edited: self.edited.clone(),
            remote: self.remote.clone(),
            conflicts: self.conflicts.clone(),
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
            apps: self.apps.clone(),
            database_health: self.database_health.clone(),
        }
    }
}

/// How long another Node may take to edit its config file.
const EDIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

pub(super) fn router<T: LocalApi + Clone>(api: Api<T>) -> Router {
    Router::new()
        .route(api::STATUS, get(status::<T>))
        .route(api::ITEMS, post(track::<T>))
        .route(
            "/api/v1/items/{item}",
            patch(pause_item::<T>).delete(untrack::<T>),
        )
        .route("/api/v1/items/{item}/replicas", post(add_replica::<T>))
        .route(
            "/api/v1/items/{item}/replicas/{node}",
            patch(pause_replica::<T>).delete(remove_replica::<T>),
        )
        .route(api::DATABASES, post(create_database::<T>))
        .route(
            "/api/v1/databases/{database}",
            patch(pause_database_everywhere::<T>),
        )
        .route(
            "/api/v1/databases/{database}/nodes",
            post(add_database::<T>),
        )
        .route(
            "/api/v1/databases/{database}/nodes/{node}",
            patch(pause_database::<T>).delete(remove_database::<T>),
        )
        .route(api::CONFLICTS, get(conflicts::<T>))
        .route(api::KEEP, post(keep::<T>))
        .route(api::SWAP, post(swap::<T>))
        .route(api::FORGET, post(forget::<T>))
        .route(protocol::STATES_PATH, get(node_states::<T>))
        .route(protocol::REPLICAS_PATH, post(node_edit::<T>))
        .route(
            protocol::DATABASE_DECLARATIONS_PATH,
            post(node_database_edit::<T>),
        )
        .with_state(api)
}

/// How long after the snapshot following a Backup's latest one was due its
/// latest is no longer recent, so that a slow run isn't a problem.
const SNAPSHOT_GRACE: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

fn offline(device: &tailscale::Device, me: &NodeId) -> bool {
    device.id != *me && device.online == Some(false)
}

/// Every Node's Backups, as their Nodes and receivers last said, by their
/// Nodes' names on the tailnet, and the problems that shows. `mine` is
/// how this Node, `me`, takes part, at `now`; another Node's Backups are
/// judged as of when its states were read, so one that is off isn't a
/// problem for it.
pub(super) fn backup_status(
    config: &Config,
    me: &NodeId,
    mine: Option<&BackupStates>,
    remote: &Remote,
    devices: &BTreeMap<NodeId, &tailscale::Device>,
    now: Timestamp,
) -> (Vec<BackupStatus>, Vec<String>) {
    // Each Node's states, and when they were read: never for this Node's.
    let mut states: BTreeMap<&NodeId, (Option<Timestamp>, &BackupStates)> = remote
        .states
        .iter()
        .filter_map(|(node, (read_at, read))| {
            Some((node, (Some(*read_at), read.backups.as_ref()?)))
        })
        .collect();
    if let Some(mine) = mine {
        states.insert(me, (None, mine));
    }
    let by_name: BTreeMap<_, _> = devices
        .values()
        .map(|device| (device.name.as_str(), *device))
        .collect();
    let name_of = |node: &NodeId| devices.get(node).map(|device| device.name.clone());
    let shown = |node: &NodeId| name_of(node).unwrap_or_else(|| node.to_string());
    let mut backups = Vec::new();
    let mut problems = Vec::new();
    for (node, declared) in &config.backups {
        let departed = config.departed.contains(node);
        let read = states.get(node);
        let node_name = name_of(node);
        let source_offline = devices.get(node).is_some_and(|device| offline(device, me));
        for (name, backup) in declared {
            let runs = read.and_then(|(_, read)| read.runs.get(name));
            let unscheduled = read.and_then(|(_, read)| read.unscheduled.get(name).cloned());
            let destinations: Vec<DestinationStatus> = backup
                .destinations
                .iter()
                .map(|destination| {
                    let repository = AbsPath::new(destination.repository(node)).ok();
                    let receiver = by_name.get(destination.node.as_str());
                    let retention = receiver
                        .and_then(|receiver| states.get(&receiver.id))
                        .zip(repository)
                        .and_then(|((_, read), repository)| read.retention.get(&repository))
                        .cloned();
                    DestinationStatus {
                        destination: destination.to_string(),
                        receiver_offline: receiver
                            .is_some_and(|receiver| receiver.id != *node && offline(receiver, me)),
                        // Unless its name is known, a destination is taken
                        // to be elsewhere, so no problem is made up.
                        off_node: node_name.as_deref() != Some(destination.node.as_str()),
                        run: runs.and_then(|runs| runs.get(destination)).cloned(),
                        retention,
                    }
                })
                .collect();
            // Only what its Node said is a problem, as it last said it.
            if let Some((read_at, _)) = read.filter(|_| !departed) {
                let as_of = read_at.unwrap_or(now);
                let label = format!("backup {name} on {}", shown(node));
                if let Some(error) = &unscheduled {
                    problems.push(format!("{label} can't run: {error}"));
                }
                for shown in &destinations {
                    let Some(run) = &shown.run else { continue };
                    // A first try often comes before the receiver has heard
                    // of the Backup, and is tried again a minute later.
                    if let Some(error) = run
                        .error
                        .as_ref()
                        .filter(|_| !shown.waiting(source_offline) && run.failures > 1)
                    {
                        problems.push(format!(
                            "{label} couldn't take a snapshot at {} ({} tries in a row): {error}",
                            shown.destination, run.failures
                        ));
                    }
                    if let Some(missing) = &run.missing {
                        problems.push(format!(
                            "{label}'s latest snapshot at {} is missing files: {missing}",
                            shown.destination
                        ));
                    }
                }
                if !destinations.iter().any(|shown| shown.off_node) {
                    problems.push(format!(
                        "{label} keeps its snapshots only on {}, so they'd be lost with it; add a destination on another Node",
                        shown(node)
                    ));
                } else if !source_offline
                    && destinations.iter().any(|shown| {
                        shown.off_node && !shown.receiver_offline && !shown.waiting(source_offline)
                    })
                    && !destinations.iter().any(|shown| {
                        shown.off_node
                            && match &shown.run {
                                None => !shown.waiting(source_offline),
                                Some(run) => match run.snapshot_at {
                                    Some(_) => run.next_due.is_none_or(|due| {
                                        as_of <= due.saturating_add(SNAPSHOT_GRACE)
                                    }),
                                    None => !shown.waiting(source_offline) && run.failures < 2,
                                },
                            }
                    })
                {
                    problems.push(format!("{label} has no recent snapshot on another Node"));
                }
            }
            backups.push(BackupStatus {
                node: node.clone(),
                node_name: node_name.clone(),
                name: name.clone(),
                paths: backup
                    .paths
                    .iter()
                    .map(|path| path.as_str().to_owned())
                    .collect(),
                databases: backup.databases.iter().map(ToString::to_string).collect(),
                schedule: backup.schedule.clone(),
                keep: backup.keep.to_string(),
                departed,
                read_at: remote.states.get(node).map(|(read_at, _)| *read_at),
                reported: read.is_some(),
                unscheduled,
                destinations,
            });
        }
    }
    for (node, (_, read)) in &states {
        if config.departed.contains(*node) {
            continue;
        }
        for (repository, run) in &read.retention {
            if let Some(error) = &run.error {
                problems.push(format!(
                    "{} couldn't apply retention in {repository}{}: {error}",
                    shown(node),
                    match run.failures {
                        0 | 1 => String::new(),
                        failures => format!(" ({failures} tries in a row)"),
                    }
                ));
            }
        }
    }
    backups.sort_by(|a, b| (&a.node_name, &a.node, &a.name).cmp(&(&b.node_name, &b.node, &b.name)));
    (backups, problems)
}

/// What `node`, which is `device`, puts in the Apps menu, as its config
/// file declares it in `menu`, serving its Apps as `served` says, if known.
fn menu_status(
    node: &NodeStatus,
    menu: &NodeMenu,
    served: Option<&NodeApps>,
    device: Option<&tailscale::Device>,
) -> MenuStatus {
    let apps = menu.apps.iter().map(|(name, app)| {
        let state = served.and_then(|served| served.states.get(name).cloned());
        // Another program may answer at the address of one that isn't served.
        let url = served
            .zip(device)
            .filter(|_| matches!(state, Some(AppState::Running | AppState::NotRunning)))
            .and_then(|(served, device)| super::apps::url(served.https, device, app.port));
        AppStatus {
            name: name.clone(),
            url,
            local_port: app.local_port,
            state,
        }
    });
    MenuStatus {
        node: node.node.clone(),
        node_name: node.name.clone(),
        live: !node.offline && matches!(node.reach, Reach::Here | Reach::Live { .. }),
        apps: apps.collect(),
        links: menu.links.clone(),
    }
}

/// A refused request: its status, and why, as a sentence.
#[derive(Debug)]
pub(super) struct Refusal(pub(super) StatusCode, pub(super) String);

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        (self.0, Json(Refused { error: self.1 })).into_response()
    }
}

impl From<ActionError> for Refusal {
    fn from(error: ActionError) -> Self {
        let status = match &error {
            ActionError::NoReplica(_) => StatusCode::NOT_FOUND,
            ActionError::DoesntSend(_) => StatusCode::CONFLICT,
            ActionError::Syncthing(_) => StatusCode::SERVICE_UNAVAILABLE,
            ActionError::Conflict(crate::syncthing::conflicts::Error::NotFound(_)) => {
                StatusCode::NOT_FOUND
            }
            ActionError::Conflict(_) => StatusCode::CONFLICT,
            ActionError::Busy | ActionError::Hung => StatusCode::SERVICE_UNAVAILABLE,
        };
        Self(status, error.to_string())
    }
}

impl From<EditError> for Refusal {
    fn from(error: EditError) -> Self {
        Self(StatusCode::CONFLICT, error.to_string())
    }
}

pub(super) type Answer<T> = Result<Json<T>, Refusal>;

pub(super) fn invalid(error: impl ToString) -> Refusal {
    Refusal(StatusCode::BAD_REQUEST, error.to_string())
}

/// A request body that isn't the JSON a route takes.
pub(super) fn rejected(rejection: JsonRejection) -> Refusal {
    invalid(rejection.body_text())
}

impl<T: LocalApi + Clone> Api<T> {
    fn me(&self) -> NodeId {
        self.db.lock().unwrap().node().clone()
    }

    /// This Node's view of the Fleet.
    pub(super) async fn status(&self) -> Status {
        self.node_status(false).await
    }

    /// A Peripheral might still be connected to a previously reached Node
    /// even when that Node has no declarations.
    pub(super) async fn peripheral_status(&self) -> Status {
        self.node_status(true).await
    }

    async fn node_status(&self, include_unreachable: bool) -> Status {
        // Names are a convenience; without Tailscale, IDs do.
        // None if Tailscale can't be asked.
        let tailnet = self.current_tailnet().await.ok();
        let devices: BTreeMap<_, _> = tailnet
            .iter()
            .flat_map(|tailnet| std::iter::once(tailnet.me()).chain(tailnet.owned_devices()))
            .map(|device| (device.id.clone(), device))
            .collect();
        let name_of = |node: &NodeId| devices.get(node).map(|device| device.name.clone());
        let file_error = self
            .declarations
            .lock()
            .unwrap()
            .error()
            .map(|error| format!("this Node's config file can't be used: {error}"));
        let (mut config, me) = {
            let db = self.db.lock().unwrap();
            (db.config(), db.node().clone())
        };
        if let Some(net) = &tailnet {
            config = config.on_tailnet(net);
        }
        let remote = self.remote.lock().unwrap().clone();
        let replicas = self.replicas.lock().unwrap();
        let mut items: Vec<ItemStatus> = config
            .items
            .iter()
            .map(|(id, entry)| {
                let shown: Vec<(ReplicaStatus, bool)> = entry
                    .replicas
                    .iter()
                    .map(|(node, replica)| {
                        let path = replica.path();
                        // Only for the path it was read for: one added again
                        // elsewhere starts afresh.
                        // Against the senders it has now, which may have
                        // changed since it was read.
                        let senders = config.senders_to(entry, node);
                        let reaches_all =
                            |connected: &BTreeSet<NodeId>| senders.is_subset(connected);
                        let (state, state_read_at, confirmed_at, every_sender, live) =
                            if *node == me {
                                let read = replicas.read_for.get(id) == Some(path);
                                let state =
                                    read.then(|| replicas.states.get(id).cloned()).flatten();
                                let every_sender = read && replicas.connected.get(id).is_some_and(reaches_all);
                                (state, None, replicas.confirmed(id, path), every_sender, true)
                            } else {
                                match remote.states.get(node) {
                                    Some((read_at, states)) => {
                                        let read = states
                                            .states
                                            .get(id)
                                            .filter(|state| state.path == path.as_str());
                                        (
                                            read.map(|read| read.state.clone()),
                                            Some(*read_at),
                                            read.and_then(|read| read.confirmed_at),
                                            read.is_some_and(|read| reaches_all(&read.connected)),
                                            remote.live.contains(node),
                                        )
                                    }
                                    None => (None, None, None, false, false),
                                }
                            };
                        let current_now =
                            live && every_sender && state == Some(ReplicaState::Current);
                        let status = ReplicaStatus {
                            node: node.clone(),
                            node_name: name_of(node),
                            path: path.as_str().to_owned(),
                            role: replica.role,
                            paused: replica.paused,
                            departed: config.departed.contains(node),
                            state,
                            state_read_at,
                            confirmed_at,
                            every_sender,
                        };
                        (status, current_now)
                    })
                    .collect();
                let counted: Vec<&(ReplicaStatus, bool)> =
                    shown.iter().filter(|(replica, _)| !replica.departed).collect();
                let replication = if !counted.is_empty() && counted.iter().all(|(_, now)| *now) {
                    Replication::Full
                } else {
                    let confirmed: Option<Vec<Timestamp>> = counted
                        .iter()
                        .map(|(replica, _)| replica.confirmed_at)
                        .collect();
                    let oldest = confirmed.and_then(|times| times.into_iter().min());
                    Replication::Unconfirmed { oldest }
                };
                ItemStatus {
                    id: *id,
                    name: entry.name().to_owned(),
                    direction: entry.direction(),
                    excludes: entry
                        .excludes()
                        .iter()
                        .map(|pattern| pattern.as_str().to_owned())
                        .collect(),
                    paused: config.paused(*id),
                    retention_days: entry.retention_days(),
                    inconsistent: config.problems.iter().any(|problem| {
                        matches!(problem, Problem::Disagreement { item, .. } | Problem::MixedRoles { item } if item == id)
                    }),
                    duplicate_name: config.problems.iter().any(|problem| {
                        matches!(problem, Problem::DuplicateName { items, .. } if items.contains(id))
                    }),
                    replication,
                    replicas: shown.into_iter().map(|(replica, _)| replica).collect(),
                }
            })
            .collect();
        drop(replicas);
        items.sort_by(|a, b| (&a.name, a.id).cmp(&(&b.name, b.id)));
        let named: BTreeSet<&NodeId> = config
            .declaring_nodes()
            .chain(
                remote
                    .incompatible
                    .keys()
                    .chain(&remote.live)
                    .chain(remote.states.keys().filter(|_| include_unreachable))
                    .filter(|node| tailnet.is_none() || devices.contains_key(*node)),
            )
            .chain([&me])
            .collect();
        let mut nodes: Vec<NodeStatus> = named
            .into_iter()
            .map(|node| {
                let read_at = remote.states.get(node).map(|(read_at, _)| *read_at);
                let reach = if config.departed.contains(node) {
                    Reach::Unreachable { read_at }
                } else if *node == me {
                    Reach::Here
                } else if let Some(protocol) = remote.incompatible.get(node) {
                    Reach::Incompatible {
                        protocol: *protocol,
                    }
                } else if let (true, Some(read_at)) = (remote.live.contains(node), read_at) {
                    Reach::Live { read_at }
                } else {
                    Reach::Unreachable { read_at }
                };
                NodeStatus {
                    node: node.clone(),
                    name: name_of(node),
                    offline: devices.get(node).is_some_and(|device| offline(device, &me)),
                    ip: devices.get(node).and_then(|device| {
                        device
                            .ips
                            .iter()
                            .find(|ip| ip.is_ipv4())
                            .or(device.ips.first())
                            .copied()
                    }),
                    departed: config.departed.contains(node),
                    reach,
                }
            })
            .collect();
        nodes.sort_by(|a, b| {
            let key = |node: &NodeStatus| {
                (
                    node.reach != Reach::Here,
                    node.name.clone(),
                    node.node.clone(),
                )
            };
            key(a).cmp(&key(b))
        });
        let own_apps = self.own_apps();
        let menus = nodes
            .iter()
            .filter(|node| !node.departed)
            .filter_map(|node| {
                let menu = config.menus.get(&node.node)?;
                let here = node.node == me;
                let read = remote.states.get(&node.node);
                let served = if here {
                    Some(&own_apps)
                } else {
                    read.and_then(|(_, read)| read.apps.as_ref())
                };
                let device = devices.get(&node.node);
                Some(menu_status(node, menu, served, device.copied()))
            })
            .collect();
        let mine = self.backups.as_ref().map(|backups| backups.states());
        let (backups, backup_problems) = backup_status(
            &config,
            &me,
            mine.as_ref(),
            &remote,
            &devices,
            Timestamp::now(),
        );
        let mine = self.cloud_states(&config, &me);
        let (clouds, cloud_problems) =
            super::clouds::status(&config, &me, mine, &remote, name_of, Timestamp::now());
        let (databases, couchdb_problem) = match &self.database_health {
            Some(health) => {
                let health = health.lock().unwrap();
                let databases = health.status(&me, &config, name_of);
                let error = health.error().filter(|_| !databases.is_empty()).map(|error| {
                    format!("can't read this Node's local CouchDB, so its Databases' state is unknown: {error}")
                });
                (databases, error)
            }
            None => {
                let declares = config
                    .databases
                    .get(&me)
                    .is_some_and(|mine| !mine.is_empty());
                let text = format!(
                    "this Node declares Databases, but doesn't run its local CouchDB, so it neither holds nor serves them; {ENABLE_DATABASES}"
                );
                (Vec::new(), declares.then_some(text))
            }
        };
        Status {
            node: me,
            nodes,
            items,
            backups,
            databases,
            menus,
            clouds,
            problems: file_error
                .map(|text| api::Problem {
                    text,
                    about: Subject::Fleet,
                })
                .into_iter()
                .chain(couchdb_problem.map(|text| api::Problem {
                    text,
                    about: Subject::Database,
                }))
                .chain(config.problems.iter().map(|problem| api::Problem {
                    text: problem.to_string(),
                    about: match problem {
                        Problem::Unreadable { key, .. } => match key.kind.as_str() {
                            REPLICA_KIND => Subject::Item,
                            BACKUP_KIND => Subject::Backup,
                            CLOUDS_KIND => Subject::Cloud,
                            DATABASES_KIND => Subject::Database,
                            _ => Subject::Fleet,
                        },
                        Problem::DatabaseNameConflict { .. } => Subject::Database,
                        Problem::DuplicateName { .. }
                        | Problem::Disagreement { .. }
                        | Problem::MixedRoles { .. }
                        | Problem::NoSender { .. }
                        | Problem::Overlap { .. } => Subject::Item,
                    },
                }))
                .chain(backup_problems.into_iter().map(|text| api::Problem {
                    text,
                    about: Subject::Backup,
                }))
                .chain(cloud_problems.into_iter().map(|text| api::Problem {
                    text,
                    about: Subject::Cloud,
                }))
                .collect(),
        }
    }

    /// This Node's Data Conflicts.
    pub(super) async fn list_conflicts(&self) -> api::Conflicts {
        let (config, me) = {
            let db = self.db.lock().unwrap();
            (db.config(), db.node().clone())
        };
        let mut listed = api::Conflicts {
            conflicts: Vec::new(),
            errors: Vec::new(),
        };
        for (item, found) in self.conflicts.list().await {
            let replica = config
                .items
                .get(&item)
                .and_then(|entry| entry.replicas.get(&me));
            let item_name = replica.map_or_else(String::new, |replica| replica.name.clone());
            match found {
                Ok(found) => {
                    let default = self.conflicts.retention;
                    let retention = replica.map_or(default, |replica| replica.retention(default));
                    listed.conflicts.extend(found.into_iter().map(|conflict| {
                        let DataConflict {
                            path,
                            at,
                            winner,
                            version,
                            moved_at,
                        } = conflict;
                        Conflict {
                            item,
                            item_name: item_name.clone(),
                            path,
                            at,
                            winner,
                            version,
                            expires_at: moved_at.saturating_add(retention),
                        }
                    }));
                }
                Err(error) => listed.errors.push(format!("{item_name} ({item}): {error}")),
            }
        }
        listed
    }

    /// The Node `name` names, by node ID or machine name; this one if
    /// none. For a Replica that exists, node IDs the records know need no
    /// Tailscale, so one on a device that has left the tailnet can still be
    /// named; one being `placing` must be on one of the owner's devices on
    /// the tailnet now.
    pub(super) async fn node(&self, name: Option<&str>, placing: bool) -> Result<NodeId, Refusal> {
        let me = self.me();
        let Some(name) = name else {
            return Ok(me);
        };
        if let Ok(id) = NodeId::new(name) {
            let known = id == me || (!placing && self.db.lock().unwrap().knows_node(&id));
            if known {
                return Ok(id);
            }
        }
        let tailnet = self.tailscale.status().await.map_err(|error| {
            Refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("can't ask Tailscale for the Nodes' names: {error}"),
            )
        })?;
        let devices = std::iter::once(tailnet.me()).chain(tailnet.owned_devices());
        let matching: Vec<NodeId> = devices
            .filter(|device| device.name == name || device.id.as_str() == name)
            .map(|device| device.id.clone())
            .collect();
        match &matching[..] {
            [node] => Ok(node.clone()),
            [] => Err(Refusal(
                StatusCode::NOT_FOUND,
                format!("no Node of the owner's on the tailnet is named {name}"),
            )),
            _ => Err(Refusal(
                StatusCode::CONFLICT,
                format!("{} Nodes are named {name}; use a node ID", matching.len()),
            )),
        }
    }

    /// `path` on `node`, where `~` stands for the daemon's user's home on
    /// that Node, written as a Replica's path is.
    fn path(&self, node: &NodeId, path: &str) -> Result<AbsPath, Refusal> {
        let path = if let Some(rest) = path.strip_prefix('~')
            && (rest.is_empty() || rest.starts_with('/'))
        {
            let home = if *node == self.me() {
                self.home.clone().ok_or_else(|| {
                    invalid("this Node's daemon doesn't know its user's home, so ~ can't be used")
                })?
            } else {
                let nodes = self.db.lock().unwrap().config().nodes;
                nodes.get(node).and_then(|info| info.home.clone()).ok_or_else(|| {
                    invalid("that Node hasn't shared its user's home yet, so ~ can't be used there; give an absolute path")
                })?
            };
            format!("{}{rest}", home.as_str())
        } else if !path.starts_with('/') {
            return Err(invalid(format!(
                "{path} isn't absolute; give an absolute path, or one that starts with ~/"
            )));
        } else {
            path.to_owned()
        };
        api::replica_path(&path).map_err(invalid)
    }

    /// Makes the edits `edits` returns, each on the Node that owns its
    /// Replica: this Node's in its config file, another Node's by asking it
    /// to edit its own, and those of a Node that has left, which can only
    /// be removed, in the records. Names in them are resolved, and the edits
    /// checked against the Problems they'd add, under one lock. If some
    /// Nodes can't make theirs, the others' stay made.
    async fn edit(
        &self,
        edits: impl FnOnce(&ConfigDb) -> Result<Vec<Edit>, Refusal>,
    ) -> Result<(), Refusal> {
        let (me, by_node) = {
            let db = self.db.lock().unwrap();
            let edits = edits(&db)?;
            db.check(Timestamp::now(), &edits)?;
            let mut by_node: BTreeMap<NodeId, Vec<(ItemId, Change)>> = BTreeMap::new();
            for Edit { item, node, change } in edits {
                by_node.entry(node).or_default().push((item, change));
            }
            (db.node().clone(), by_node)
        };
        let tailnet = if by_node.keys().any(|node| *node != me) {
            Some(self.current_tailnet().await)
        } else {
            None
        };
        let left = |node: &NodeId| matches!(&tailnet, Some(Ok(net)) if net.has_departed(node));
        let (mut leaving, staying): (BTreeMap<_, _>, BTreeMap<_, _>) =
            by_node.into_iter().partition(|(node, _)| left(node));
        // A Node that has left syncs nothing, so it only matters that its
        // Replicas can be removed: other edits of them are left out of an
        // edit that changes other Nodes too, and refused otherwise.
        for (node, changes) in &mut leaving {
            if staying.is_empty()
                && let Some((item, _)) = changes
                    .iter()
                    .find(|(_, change)| !matches!(change, Change::Remove))
            {
                return Err(Refusal(
                    StatusCode::CONFLICT,
                    format!(
                        "{node} has left the Fleet, so its replica of {item} can only be removed"
                    ),
                ));
            }
            changes.retain(|(_, change)| matches!(change, Change::Remove));
        }
        let staying = staying
            .into_iter()
            .map(|(node, changes)| (node, Edits::Replicas(changes)))
            .collect();
        let (mut made, mut failed) = self.edit_files(&me, staying, tailnet.as_ref()).await;
        // Last, and together, since removing them may need the others'
        // removed first, so as not to leave a mirror with no sender.
        let removals: Vec<Edit> = leaving
            .into_iter()
            .flat_map(|(node, changes)| {
                changes.into_iter().map(move |(item, change)| Edit {
                    item,
                    node: node.clone(),
                    change,
                })
            })
            .collect();
        if !removals.is_empty() {
            match self.db.lock().unwrap().apply(Timestamp::now(), &removals) {
                Ok(()) => made += 1,
                Err(error) => failed.push(error.into()),
            }
        }
        self.made(made, failed)
    }

    /// Makes each Node's `edits` in its config file, all at once, so that
    /// Nodes that can't be reached don't add up; `tailnet` finds the other
    /// Nodes. Returns how many Nodes made theirs, and why the others
    /// couldn't.
    async fn edit_files(
        &self,
        me: &NodeId,
        by_node: BTreeMap<NodeId, Edits>,
        tailnet: Option<&Result<Tailnet, String>>,
    ) -> (usize, Vec<Refusal>) {
        let results =
            futures_util::future::join_all(by_node.into_iter().map(|(node, edits)| async move {
                if node == *me {
                    return self.edit_here(&edits);
                }
                let tailnet = tailnet.expect("asked for another Node's edits");
                self.edit_on(&node, tailnet, edits).await
            }))
            .await;
        let (mut made, mut failed) = (0, Vec::new());
        for result in results {
            match result {
                Ok(()) => made += 1,
                Err(refusal) => failed.push(refusal),
            }
        }
        (made, failed)
    }

    /// Has the edits `made` Nodes made applied, and answers with why the
    /// `failed` ones couldn't make theirs, if any couldn't.
    fn made(&self, made: usize, failed: Vec<Refusal>) -> Result<(), Refusal> {
        if made > 0 {
            self.applied()?;
        }
        if failed.is_empty() {
            return Ok(());
        }
        let status = failed[0].0;
        let mut message = failed
            .into_iter()
            .map(|refusal| refusal.1)
            .collect::<Vec<_>>()
            .join("; ");
        if made > 0 {
            message.push_str("; the edits on the other Nodes were made");
        }
        Err(Refusal(status, message))
    }

    /// Makes `edits` in this Node's config file.
    fn edit_here(&self, edits: &Edits) -> Result<(), Refusal> {
        self.edit_file(edits.what(), |file, text| file.edit(text, edits))
    }

    /// Makes `edit`, of this Node's `what`, in its config file, given its
    /// text.
    pub(super) fn edit_file(
        &self,
        what: &str,
        edit: impl FnOnce(&ConfigFile, &str) -> Result<Declared, config_file::Error>,
    ) -> Result<(), Refusal> {
        let conflict = |message: String| Refusal(StatusCode::CONFLICT, message);
        let mut declarations = self.declarations.lock().unwrap();
        if let Some(error) = declarations.error() {
            return Err(conflict(format!(
                "this Node's config file can't be edited until it can be used: {error}"
            )));
        }
        if declarations.awaiting_pull() {
            return Err(conflict(format!(
                "this Node started without its config file, so its {} can be edited once it has pulled the other Nodes' records and written the file",
                what
            )));
        }
        let mut db = self.db.lock().unwrap();
        declarations.edit(&mut db, edit).map_err(|error| {
            let status = match error {
                config_file::Error::Read { .. } | config_file::Error::Write { .. } => {
                    StatusCode::INTERNAL_SERVER_ERROR
                }
                config_file::Error::Changed(_)
                | config_file::Error::Unsupported
                | config_file::Error::Invalid { .. }
                | config_file::Error::Declared(_)
                | config_file::Error::Undeclared(_)
                | config_file::Error::NameTaken { .. }
                | config_file::Error::DatabaseDeclared { .. }
                | config_file::Error::DatabaseUndeclared(_)
                | config_file::Error::AppDeclared { .. }
                | config_file::Error::NoAppPort => StatusCode::CONFLICT,
                config_file::Error::AppUndeclared(_) => StatusCode::NOT_FOUND,
            };
            Refusal(status, error.to_string())
        })
    }

    /// Makes `edits` in this Node's config file for another Node, and has
    /// them applied.
    pub(super) fn edit_for_another(&self, edits: &Edits) -> Result<(), Refusal> {
        self.edit_here(edits)?;
        self.applied()
    }

    /// Has an edit applied by a round now, shown, and saved.
    pub(super) fn applied(&self) -> Result<(), Refusal> {
        self.edited.notify_one();
        signal(&self.changes);
        self.save()
    }

    /// Asks `node` to make `edits` in its config file, finding it in
    /// `tailnet`.
    async fn edit_on(
        &self,
        node: &NodeId,
        tailnet: &Result<Tailnet, String>,
        edits: Edits,
    ) -> Result<(), Refusal> {
        let what = edits.what();
        let unavailable = |message: String| Refusal(StatusCode::SERVICE_UNAVAILABLE, message);
        let tailnet = tailnet.as_ref().map_err(|error| {
            unavailable(format!(
                "can't ask Tailscale where {node} is, so its config file can't be edited from here; edit it on that Node directly: {error}"
            ))
        })?;
        let device = tailnet.owned_devices().find(|device| device.id == *node);
        let name = device.map_or(node.as_str(), |device| device.name.as_str());
        let ips = device.map(|device| device.ips.clone()).unwrap_or_default();
        for ip in ips {
            let addr = std::net::SocketAddr::new(ip, self.port);
            match protocol::edit(addr, &edits, EDIT_TIMEOUT).await {
                Ok(()) => {
                    // So that the edit shows here at once, rather than after
                    // the next round.
                    match protocol::pull(addr, &protocol::Hello::ours(), EDIT_TIMEOUT).await {
                        Ok((store, _)) => {
                            super::merge(
                                &self.declarations,
                                &self.db,
                                self.backups.as_ref(),
                                &store,
                            );
                        }
                        Err(error) => {
                            tracing::warn!(node = %name, %error, "can't pull the records of a Node just edited");
                        }
                    }
                    return Ok(());
                }
                // Not sent, so it can be sent to another address.
                Err(protocol::Error::Connect { .. }) => {}
                Err(protocol::Error::Timeout { .. }) => {
                    return Err(Refusal(
                        StatusCode::GATEWAY_TIMEOUT,
                        format!(
                            "{name} didn't answer in time, so its {what} may or may not have been edited; check its status"
                        ),
                    ));
                }
                Err(error) if error.is_not_found() => {
                    return Err(Refusal(
                        StatusCode::BAD_GATEWAY,
                        format!(
                            "{name} runs a heighliner too old to take edits of its {what} from other Nodes; upgrade it, or edit its {what} there"
                        ),
                    ));
                }
                Err(protocol::Error::Refused {
                    status, message, ..
                }) => return Err(Refusal(status, format!("{name}: {message}"))),
                Err(error) => {
                    return Err(Refusal(StatusCode::BAD_GATEWAY, format!("{name}: {error}")));
                }
            }
        }
        Err(unavailable(format!(
            "{name} can't be reached, so its {what} can't be edited from here; edit its config file on {name} directly"
        )))
    }

    /// Saves the records after an edit.
    fn save(&self) -> Result<(), Refusal> {
        self.state.save().map_err(|error| {
            Refusal(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("the edit was made, but saving it failed: {error}"),
            )
        })
    }
}

/// The Item `name` names, by ID or, when only one has it, by its name as
/// most of its Replicas give it. An ID is only ever an ID, so retrying an
/// edit by ID can't reach another Item named with it.
fn item(config: &Config, name: &str) -> Result<ItemId, Refusal> {
    if let Ok(id) = name.parse::<ItemId>() {
        return if config.items.contains_key(&id) {
            Ok(id)
        } else {
            Err(Refusal(StatusCode::NOT_FOUND, format!("no item {id}")))
        };
    }
    let matching: Vec<ItemId> = config
        .items
        .iter()
        .filter(|(_, entry)| entry.name() == name)
        .map(|(id, _)| *id)
        .collect();
    match &matching[..] {
        [id] => Ok(*id),
        [] => Err(Refusal(
            StatusCode::NOT_FOUND,
            format!("no item is named {name}"),
        )),
        _ => {
            let ids: Vec<String> = matching.iter().map(ItemId::to_string).collect();
            Err(Refusal(
                StatusCode::CONFLICT,
                format!(
                    "{} items are named {name}; use one of their IDs: {}",
                    ids.len(),
                    ids.join(", ")
                ),
            ))
        }
    }
}

async fn status<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Json<Status> {
    Json(api.status().await)
}

/// The edits the API and the web UI make. Each names its Item by ID or
/// name and its Node by node ID or machine name, as [`api`] describes.
impl<T: LocalApi + Clone> Api<T> {
    pub(super) async fn track(&self, track: Track) -> Result<ItemId, Refusal> {
        let node = self.node(track.node.as_deref(), true).await?;
        let path = self.path(&node, &track.path)?;
        let name = match track.name {
            Some(name) if name.trim().is_empty() => {
                return Err(invalid("an item's name can't be blank"));
            }
            Some(name) => name,
            None => path
                .as_str()
                .rsplit('/')
                .find(|part| !part.is_empty())
                .unwrap_or("/")
                .to_owned(),
        };
        let role = if track.one_way {
            Role::Source
        } else {
            Role::Peer
        };
        let mut replica = Replica::new(path, name, role);
        replica.excludes = track
            .excludes
            .into_iter()
            .map(ExcludePattern::new)
            .collect::<Result<_, _>>()
            .map_err(invalid)?;
        replica.retention_days = track.retention_days;
        // Tracking is how existing files become an Item.
        replica.adopt = true;
        let item = ItemId::generate();
        self.edit(|_| {
            Ok(vec![Edit {
                item,
                node,
                change: Change::Add(replica),
            }])
        })
        .await?;
        Ok(item)
    }

    /// Adds a Replica that gives the Item the settings most of its
    /// Replicas give it. On a one-way Item, it is a mirror.
    pub(super) async fn add_replica(&self, name: &str, add: AddReplica) -> Result<(), Refusal> {
        let node = self.node(add.node.as_deref(), true).await?;
        let path = self.path(&node, &add.path)?;
        let net = self.current_tailnet().await;
        self.edit(|db| {
            let mut config = db.config();
            if let Ok(net) = &net {
                config = config.on_tailnet(net);
            }
            let item = item(&config, name)?;
            let mut replica = config
                .new_replica(item, path, add.mirror)
                .expect("the item exists");
            replica.adopt = add.adopt;
            Ok(vec![Edit {
                item,
                node,
                change: Change::Add(replica),
            }])
        })
        .await
    }

    pub(super) async fn remove_replica(&self, name: &str, node: &str) -> Result<(), Refusal> {
        let node = self.node(Some(node), false).await?;
        self.edit(|db| {
            let item = item(&db.config(), name)?;
            Ok(vec![Edit {
                item,
                node,
                change: Change::Remove,
            }])
        })
        .await
    }

    /// Removes every Replica of the Item, including ones this version
    /// can't read.
    pub(super) async fn untrack(&self, name: &str) -> Result<(), Refusal> {
        self.edit(|db| {
            let item = item(&db.config(), name)?;
            Ok(db
                .replica_nodes(item)
                .into_iter()
                .map(|node| Edit {
                    item,
                    node,
                    change: Change::Remove,
                })
                .collect())
        })
        .await
    }

    /// Pauses or resumes every Replica of the Item that this version can
    /// read.
    pub(super) async fn pause_item(&self, name: &str, paused: bool) -> Result<(), Refusal> {
        self.edit(|db| {
            let config = db.config();
            let item = item(&config, name)?;
            Ok(config.items[&item]
                .replicas
                .keys()
                .map(|node| Edit {
                    item,
                    node: node.clone(),
                    change: Change::Pause(paused),
                })
                .collect())
        })
        .await
    }

    pub(super) async fn pause_replica(
        &self,
        name: &str,
        node: &str,
        paused: bool,
    ) -> Result<(), Refusal> {
        let node = self.node(Some(node), false).await?;
        self.edit(|db| {
            let item = item(&db.config(), name)?;
            Ok(vec![Edit {
                item,
                node,
                change: Change::Pause(paused),
            }])
        })
        .await
    }

    pub(super) async fn keep(&self, resolve: &Resolve) -> Result<(), Refusal> {
        let id = item(&self.db.lock().unwrap().config(), &resolve.item)?;
        self.conflicts.keep(id, &resolve.version).await?;
        Ok(())
    }

    pub(super) async fn swap(&self, resolve: &Resolve) -> Result<(), Refusal> {
        let id = item(&self.db.lock().unwrap().config(), &resolve.item)?;
        self.conflicts.swap(id, &resolve.version).await?;
        Ok(())
    }

    pub(super) async fn current_tailnet(&self) -> Result<Tailnet, String> {
        let tailnet = self.tailscale.status().await.map_err(|e| e.to_string())?;
        if tailnet.me().id != self.me() || tailnet.owner() != self.state.owner {
            return Err("Tailscale identity changed; restart heighliner".into());
        }
        Ok(tailnet)
    }

    pub(super) async fn forget(&self, request: &api::Forget) -> Result<(), Refusal> {
        if !request.confirm {
            return Err(invalid(
                "confirm removal of this Node's replicas, database declarations, backups, apps, links and cloud folders",
            ));
        }
        let node = &request.node;
        let net = self.current_tailnet().await.map_err(|error| {
            Refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("can't verify departure with Tailscale: {error}"),
            )
        })?;
        {
            let mut db = self.db.lock().unwrap();
            if !db.config().on_tailnet(&net).departed.contains(node) {
                return Err(Refusal(
                    StatusCode::CONFLICT,
                    format!("{node} must be a departed Node with declarations to forget"),
                ));
            }
            db.forget(Timestamp::now(), node)?;
        }
        self.applied()
    }
}

/// How to have a Node run its local CouchDB.
pub(super) const ENABLE_DATABASES: &str =
    "run the daemon with --databases (services.heighliner.databases.enable on NixOS)";

/// The Database `name` names: by UUID, or by a local name, on `on` if that
/// Node has it, or else that only one Database has on any Node. A UUID is
/// only ever a UUID, so retrying an edit by UUID can't reach another
/// Database with that local name.
fn database(config: &Config, name: &str, on: Option<&NodeId>) -> Result<DatabaseId, Refusal> {
    if let Ok(id) = name.parse::<DatabaseId>() {
        return if config.database_name(id).is_some() {
            Ok(id)
        } else {
            Err(Refusal(
                StatusCode::NOT_FOUND,
                format!("no Node declares database {id}"),
            ))
        };
    }
    let named = |declared: &BTreeMap<DatabaseName, DatabaseDeclaration>| {
        declared
            .iter()
            .find(|(local, _)| local.as_str() == name)
            .map(|(_, declaration)| declaration.id)
    };
    if let Some(id) = on
        .and_then(|node| config.databases.get(node))
        .and_then(named)
    {
        return Ok(id);
    }
    let mut matching: BTreeMap<DatabaseId, Vec<&str>> = BTreeMap::new();
    for (node, declared) in &config.databases {
        if let Some(id) = named(declared) {
            matching.entry(id).or_default().push(node.as_str());
        }
    }
    let mut ids = matching.keys();
    match (ids.next(), ids.next()) {
        (Some(id), None) => Ok(*id),
        (None, _) => Err(Refusal(
            StatusCode::NOT_FOUND,
            format!("no Node declares a database named {name}"),
        )),
        (Some(_), Some(_)) => {
            let ids: Vec<String> = matching
                .iter()
                .map(|(id, nodes)| format!("{id} on {}", nodes.join(", ")))
                .collect();
            Err(Refusal(
                StatusCode::CONFLICT,
                format!(
                    "{} databases are named {name}; use one of their UUIDs: {}",
                    ids.len(),
                    ids.join("; ")
                ),
            ))
        }
    }
}

/// `name` as a new local name. One that reads as a UUID is refused, since
/// a UUID that names a Database is only ever its UUID.
fn local_name(name: String) -> Result<DatabaseName, Refusal> {
    if name.parse::<DatabaseId>().is_ok() {
        return Err(invalid(format!(
            "{name} reads as a UUID, so it can't be a database's local name"
        )));
    }
    DatabaseName::new(name).map_err(invalid)
}

/// Refuses `name` as a local name for Database `id` if a Node uses it for
/// another Database, which would make it ambiguous.
fn name_free(config: &Config, name: &DatabaseName, id: DatabaseId) -> Result<(), Refusal> {
    for (node, declared) in &config.databases {
        if let Some(other) = declared.get(name).filter(|other| other.id != id) {
            return Err(Refusal(
                StatusCode::CONFLICT,
                format!(
                    "{node} already uses the name {name} for database {}; choose another local name",
                    other.id
                ),
            ));
        }
    }
    Ok(())
}

/// The edits of Database Declarations the API makes. Each names its
/// Database by UUID or local name and its Node by node ID or machine name,
/// as [`api`] describes. Each Node checks the edits of its own declarations
/// against its config file.
impl<T: LocalApi + Clone> Api<T> {
    /// Makes the edits `edits` returns, after resolving names in them
    /// against what the Nodes declare, each on the Node that declares the
    /// Database. A Node that has left the tailnet edits nothing, so its
    /// edits are left out of an edit that changes other Nodes too, and
    /// refused otherwise; forgetting it removes its declarations.
    async fn edit_databases<R>(
        &self,
        edits: impl FnOnce(&Config) -> Result<(Vec<(NodeId, DatabaseId, DatabaseChange)>, R), Refusal>,
    ) -> Result<R, Refusal> {
        let (me, edits, answer) = {
            let db = self.db.lock().unwrap();
            let (edits, answer) = edits(&db.config())?;
            (db.node().clone(), edits, answer)
        };
        let mut by_node: BTreeMap<NodeId, Vec<(DatabaseId, DatabaseChange)>> = BTreeMap::new();
        for (node, id, change) in edits {
            by_node.entry(node).or_default().push((id, change));
        }
        let tailnet = if by_node.keys().any(|node| *node != me) {
            Some(self.current_tailnet().await)
        } else {
            None
        };
        if let Some(Ok(net)) = &tailnet {
            let (left, staying): (BTreeMap<_, _>, BTreeMap<_, _>) = by_node
                .into_iter()
                .partition(|(node, _)| net.has_departed(node));
            if let Some(node) = left.keys().next()
                && staying.is_empty()
            {
                return Err(Refusal(
                    StatusCode::CONFLICT,
                    format!(
                        "{node} has left the Fleet, so its database declarations can only be removed, by forgetting it"
                    ),
                ));
            }
            by_node = staying;
        }
        let by_node = by_node
            .into_iter()
            .map(|(node, edits)| (node, Edits::Databases(edits)))
            .collect();
        let (made, failed) = self.edit_files(&me, by_node, tailnet.as_ref()).await;
        self.made(made, failed)?;
        Ok(answer)
    }

    /// Declares a new Database, under a local name no Node uses, with a
    /// fresh UUID, or one no Node declares.
    pub(super) async fn create_database(
        &self,
        create: CreateDatabase,
    ) -> Result<DeclaredDatabase, Refusal> {
        let name = local_name(create.name)?;
        let node = self.node(create.node.as_deref(), true).await?;
        let id = create.id.unwrap_or_else(DatabaseId::generate);
        self.edit_databases(|config| {
            if config.database_name(id).is_some() {
                return Err(Refusal(
                    StatusCode::CONFLICT,
                    format!("a Node already declares database {id}; add it instead"),
                ));
            }
            name_free(config, &name, id)?;
            let declared = DeclaredDatabase {
                id,
                name: name.clone(),
            };
            Ok((vec![(node, id, DatabaseChange::Add(name))], declared))
        })
        .await
    }

    /// Declares a Database other Nodes declare on a Node, joining it by
    /// UUID.
    pub(super) async fn add_database(
        &self,
        database: &str,
        add: AddDatabase,
    ) -> Result<DeclaredDatabase, Refusal> {
        let chosen = add.name.map(local_name).transpose()?;
        let node = self.node(add.node.as_deref(), true).await?;
        let by_id = database.parse::<DatabaseId>().is_ok();
        self.edit_databases(|config| {
            let id = self::database(config, database, None).map_err(|Refusal(status, error)| {
                let hint = if by_id {
                    "; check the UUID, or, if its last declaration was removed, create it with that UUID"
                } else {
                    ""
                };
                Refusal(status, format!("{error}{hint}"))
            })?;
            let name = match chosen {
                Some(name) => name,
                None if by_id => {
                    let most = config.database_name(id).expect("a Node declares it");
                    local_name(most.to_string()).map_err(|Refusal(status, error)| {
                        Refusal(status, format!("{error}; choose a local name"))
                    })?
                }
                None => local_name(database.to_owned())?,
            };
            name_free(config, &name, id)?;
            let declared = DeclaredDatabase {
                id,
                name: name.clone(),
            };
            Ok((vec![(node, id, DatabaseChange::Add(name))], declared))
        })
        .await
    }

    /// Pauses or resumes a Database's replication on every Node that
    /// declares it and whose declarations this version can read.
    pub(super) async fn pause_database_everywhere(
        &self,
        database: &str,
        paused: bool,
    ) -> Result<(), Refusal> {
        self.edit_databases(|config| {
            let id = self::database(config, database, None)?;
            let edits = config
                .databases
                .iter()
                .filter(|(_, declared)| declared.values().any(|declared| declared.id == id))
                .map(|(node, _)| (node.clone(), id, DatabaseChange::Pause(paused)))
                .collect();
            Ok((edits, ()))
        })
        .await
    }

    /// Pauses or resumes a Database's replication on one Node.
    pub(super) async fn pause_database(
        &self,
        database: &str,
        node: &str,
        paused: bool,
    ) -> Result<(), Refusal> {
        self.edit_declaration(database, node, DatabaseChange::Pause(paused))
            .await
            .map(drop)
    }

    /// Removes a Node's declaration of a Database. The local Database
    /// keeps its documents.
    pub(super) async fn remove_database(
        &self,
        database: &str,
        node: &str,
    ) -> Result<RemovedDatabase, Refusal> {
        let (id, name) = self
            .edit_declaration(database, node, DatabaseChange::Remove)
            .await?;
        Ok(RemovedDatabase { id, name })
    }

    /// Makes `change` to a Node's declaration of a Database, and answers
    /// with the Database's UUID and its local name there, if known.
    async fn edit_declaration(
        &self,
        database: &str,
        node: &str,
        change: DatabaseChange,
    ) -> Result<(DatabaseId, Option<DatabaseName>), Refusal> {
        let node = self.node(Some(node), false).await?;
        self.edit_databases(|config| {
            let id = self::database(config, database, Some(&node))?;
            let name = config.databases.get(&node).and_then(|declared| {
                declared
                    .iter()
                    .find(|(_, declaration)| declaration.id == id)
                    .map(|(name, _)| name.clone())
            });
            Ok((vec![(node, id, change)], (id, name)))
        })
        .await
    }
}

async fn create_database<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    create: Result<Json<CreateDatabase>, JsonRejection>,
) -> Answer<DeclaredDatabase> {
    let Json(create) = create.map_err(rejected)?;
    Ok(Json(api.create_database(create).await?))
}

async fn add_database<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(database): Path<String>,
    add: Result<Json<AddDatabase>, JsonRejection>,
) -> Answer<DeclaredDatabase> {
    let Json(add) = add.map_err(rejected)?;
    Ok(Json(api.add_database(&database, add).await?))
}

async fn pause_database_everywhere<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(database): Path<String>,
    set: Result<Json<SetPaused>, JsonRejection>,
) -> Answer<()> {
    let Json(set) = set.map_err(rejected)?;
    Ok(Json(
        api.pause_database_everywhere(&database, set.paused).await?,
    ))
}

async fn pause_database<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path((database, node)): Path<(String, String)>,
    set: Result<Json<SetPaused>, JsonRejection>,
) -> Answer<()> {
    let Json(set) = set.map_err(rejected)?;
    Ok(Json(
        api.pause_database(&database, &node, set.paused).await?,
    ))
}

async fn remove_database<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path((database, node)): Path<(String, String)>,
) -> Answer<RemovedDatabase> {
    Ok(Json(api.remove_database(&database, &node).await?))
}

async fn track<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    track: Result<Json<Track>, JsonRejection>,
) -> Answer<Tracked> {
    let Json(track) = track.map_err(rejected)?;
    let id = api.track(track).await?;
    Ok(Json(Tracked { id }))
}

async fn add_replica<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(name): Path<String>,
    add: Result<Json<AddReplica>, JsonRejection>,
) -> Answer<()> {
    let Json(add) = add.map_err(rejected)?;
    Ok(Json(api.add_replica(&name, add).await?))
}

async fn remove_replica<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path((name, node)): Path<(String, String)>,
) -> Answer<()> {
    Ok(Json(api.remove_replica(&name, &node).await?))
}

async fn untrack<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(name): Path<String>,
) -> Answer<()> {
    Ok(Json(api.untrack(&name).await?))
}

async fn pause_item<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path(name): Path<String>,
    set: Result<Json<SetPaused>, JsonRejection>,
) -> Answer<()> {
    let Json(set) = set.map_err(rejected)?;
    Ok(Json(api.pause_item(&name, set.paused).await?))
}

async fn pause_replica<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    Path((name, node)): Path<(String, String)>,
    set: Result<Json<SetPaused>, JsonRejection>,
) -> Answer<()> {
    let Json(set) = set.map_err(rejected)?;
    Ok(Json(api.pause_replica(&name, &node, set.paused).await?))
}

/// Edits this Node's Replicas for another Node (Node protocol).
async fn node_edit<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    edits: Result<Json<ReplicaEdits>, JsonRejection>,
) -> Answer<()> {
    let Json(ReplicaEdits { edits }) = edits.map_err(rejected)?;
    Ok(Json(api.edit_for_another(&Edits::Replicas(edits))?))
}

/// Edits this Node's Database Declarations for another Node (Node
/// protocol).
async fn node_database_edit<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    edits: Result<Json<DatabaseEdits>, JsonRejection>,
) -> Answer<()> {
    let Json(DatabaseEdits { edits }) = edits.map_err(rejected)?;
    Ok(Json(api.edit_for_another(&Edits::Databases(edits))?))
}

/// This Node's Replicas' states, and how its part in Backups, its Apps
/// and its Cloud Folders go, for the other Nodes (Node protocol).
async fn node_states<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Json<NodeStates> {
    let backups = api.backups.as_ref().map(|backups| backups.states());
    let apps = Some(api.own_apps());
    let clouds = {
        let db = api.db.lock().unwrap();
        api.cloud_states(&db.config(), db.node())
    };
    let replicas = api.replicas.lock().unwrap();
    let states = replicas
        .states
        .iter()
        .filter_map(|(item, state)| {
            let path = replicas.read_for.get(item)?;
            let read = NodeState {
                path: path.as_str().to_owned(),
                state: state.clone(),
                confirmed_at: replicas.confirmed(item, path),
                connected: replicas.connected.get(item).cloned().unwrap_or_default(),
            };
            Some((*item, read))
        })
        .collect();
    Json(NodeStates {
        states,
        backups,
        apps,
        clouds,
    })
}

async fn conflicts<T: LocalApi + Clone>(State(api): State<Api<T>>) -> Json<api::Conflicts> {
    Json(api.list_conflicts().await)
}

async fn keep<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    resolve: Result<Json<Resolve>, JsonRejection>,
) -> Answer<()> {
    let Json(resolve) = resolve.map_err(rejected)?;
    Ok(Json(api.keep(&resolve).await?))
}

async fn swap<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    resolve: Result<Json<Resolve>, JsonRejection>,
) -> Answer<()> {
    let Json(resolve) = resolve.map_err(rejected)?;
    Ok(Json(api.swap(&resolve).await?))
}

async fn forget<T: LocalApi + Clone>(
    State(api): State<Api<T>>,
    request: Result<Json<api::Forget>, JsonRejection>,
) -> Answer<()> {
    let Json(request) = request.map_err(rejected)?;
    Ok(Json(api.forget(&request).await?))
}
