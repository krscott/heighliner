use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use std::num::{NonZeroU16, NonZeroU32};

use heighliner::app::AppName;
use heighliner::backup::dump::restore;
use heighliner::cloud::{self, CloudName, TroubleKind};
use heighliner::daemon::{self, DEFAULT_PORT};
use heighliner::database::{ClientName, DatabaseClient};
use heighliner::tailscale::{self, DEFAULT_SOCKET};
use heighliner::tv::{Action, Button, TvName};
use heighliner::{api, cli, config_file, couchdb};

/// A control plane for a Tailscale fleet: keeps directories replicated with
/// Syncthing, moves Bluetooth Peripherals between Nodes, and takes Remote
/// Input from the web UI.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// The port heighliner serves on, on each of this device's Tailscale
    /// addresses. Every Node must use the same port.
    #[arg(long, global = true, default_value_t = DEFAULT_PORT)]
    port: u16,
    /// tailscaled's local API socket.
    #[arg(long, global = true, default_value = DEFAULT_SOCKET)]
    tailscale_socket: PathBuf,
    /// Ask another Node's daemon, by machine name or node ID, rather than
    /// this one's. Paths without a Node are then that Node's, and must be
    /// absolute or start with ~.
    #[arg(long, global = true, value_name = "NODE")]
    on: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(hide = true)]
    AudioService,
    /// Run this Node's daemon.
    Daemon {
        /// Where the daemon keeps its state.
        #[arg(long, default_value = "/var/lib/heighliner")]
        state_dir: PathBuf,
        /// The TOML file declaring what this Node owns, which
        /// the daemon writes edits to and follows when it changes. If not
        /// given, $XDG_CONFIG_HOME/heighliner/config.toml, or
        /// ~/.config/heighliner/config.toml if XDG_CONFIG_HOME isn't an
        /// absolute path, whose directory the daemon makes. Written
        /// from the Node's records after the first pull round if it
        /// doesn't exist. Daemons run as the same user each need their
        /// own.
        #[arg(long)]
        config_file: Option<PathBuf>,
        /// Seconds between pulls of the other Nodes' records.
        #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..))]
        pull_every: u64,
        /// Days to keep superseded configuration, and the displaced versions
        /// of items without their own retention.
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=36_500))]
        retention_days: u64,
        /// Syncthing's GUI and REST API socket. Without it, the daemon
        /// doesn't drive Syncthing.
        #[arg(long, requires = "syncthing_api_key_file")]
        syncthing_socket: Option<PathBuf>,
        /// A file holding Syncthing's API key.
        #[arg(long, requires = "syncthing_socket")]
        syncthing_api_key_file: Option<PathBuf>,
        /// Take Remote Input from the web UI, through a virtual keyboard and
        /// pointer made with /dev/uinput, which needs write access to it.
        #[arg(long)]
        remote_input: bool,
        /// Carry CouchDB's pulls of this Node's Databases between Nodes.
        /// Needs the local CouchDB's systemd credential, couchdb-password,
        /// and 127.0.0.1:15985 free.
        #[arg(long)]
        databases: bool,
        /// Give Database Client CLIENT an account in the local CouchDB
        /// that reads and writes the Database this Node declares as
        /// DATABASE. Needs the systemd credential couchdb-client-CLIENT.
        #[arg(long, value_name = "CLIENT=DATABASE", requires = "databases")]
        database_client: Vec<DatabaseClient>,
        /// Combined PEM key and certificate chain for the HTTPS UI.
        #[arg(long)]
        https_pem: Option<PathBuf>,
        /// HTTPS UI port.
        #[arg(long, default_value_t = 7132)]
        https_port: u16,
        /// The port this Node serves the repositories it receives Backups
        /// in on, on each of its Tailscale addresses. Every Node must use
        /// the same port.
        #[arg(long, default_value_t = heighliner::backup::DEFAULT_PORT)]
        backup_port: u16,
        /// A file holding the restic repositories' password. Without it,
        /// this Node takes no snapshots of its Backups, though it still
        /// receives other Nodes'.
        #[arg(long)]
        backup_password_file: Option<PathBuf>,
        /// The API socket of an rclone, run with `rclone rcd
        /// --use-json-log`, that syncs this Node's Cloud Folders. Without
        /// it, none are synced.
        #[arg(long)]
        rclone_socket: Option<PathBuf>,
    },
    /// Track a directory as a new item, adopting the files already in it.
    Track {
        /// `[node:]path`; on another Node, absolute or under `~`, its user's home.
        path: String,
        /// The item's name; the directory's name if none.
        #[arg(long)]
        name: Option<String>,
        /// Make it one-way, from this replica.
        #[arg(long)]
        one_way: bool,
        /// A Syncthing ignore pattern for files not to sync; repeatable.
        #[arg(long = "exclude", value_name = "PATTERN")]
        excludes: Vec<String>,
        /// Keep displaced versions this many days instead of 30.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        retention_days: Option<u32>,
    },
    /// Add a replica of an item.
    Sync {
        /// The item's name or ID.
        item: String,
        /// `[node:]path`; on another Node, absolute or under `~`, its user's home.
        path: String,
        /// Only receive changes.
        #[arg(long)]
        mirror: bool,
        /// Start even if the path already holds files, merging them.
        #[arg(long)]
        adopt: bool,
    },
    /// Remove a replica of an item. Its files stay.
    RemoveReplica {
        item: String,
        /// Its Node; this one if none.
        node: Option<String>,
    },
    /// Stop tracking an item. Its files stay.
    Untrack { item: String },
    /// Pause an item, or one of its replicas.
    Pause {
        item: String,
        /// A replica's Node, to pause only it.
        node: Option<String>,
    },
    /// Resume an item, or one of its replicas.
    Resume {
        item: String,
        /// A replica's Node, to resume only it.
        node: Option<String>,
    },
    /// Declare, pause, resume or remove the Databases Nodes replicate
    /// through their local CouchDB, or restore a Backup's dump of one.
    Db {
        #[command(subcommand)]
        action: DbCommand,
    },
    /// Show the items and their replicas, with this Node's replicas'
    /// states and the other Nodes' as last read, and the Databases this
    /// Node declares, as its local CouchDB last showed them.
    Status,
    /// List this Node's data conflicts, or keep or swap one.
    Conflicts {
        #[command(subcommand)]
        action: Option<ConflictAction>,
    },
    /// List or change this Node's audio outputs and inputs.
    Audio {
        #[command(subcommand)]
        action: Option<api::AudioAction>,
    },
    /// List the Bluetooth Peripherals paired with the Fleet's Nodes, or act
    /// on one, named by address or by a name one of its Nodes gives it.
    Peripherals {
        #[command(subcommand)]
        action: Option<PeripheralCommand>,
    },
    /// List the Fleet's TVs, or control one this Node's config file
    /// declares, or another Node's with --on; a TV named alone lists its
    /// inputs. The first use of a TV has it ask to be paired.
    Tv {
        /// The TV, by its name in its Node's config file.
        name: Option<String>,
        #[command(subcommand)]
        action: Option<TvCommand>,
    },
    /// List the Fleet's Apps, web applications their Nodes serve to the
    /// owner's devices and show in the Apps menu, or add or remove one of
    /// this Node's, or another's with --on.
    App {
        #[command(subcommand)]
        action: AppCommand,
    },
    /// List the Fleet's Cloud Folders, folders in cloud storage accounts
    /// kept in sync with local directories, or act on one of this Node's.
    Cloud {
        #[command(subcommand)]
        action: Option<CloudCommand>,
    },
    /// Open this Node's web UI, or another's with --on, in a browser.
    Ui,
    /// Forget a departed Node's declarations. Local data and snapshots stay.
    Forget {
        /// Node ID shown by status.
        #[arg(value_parser = |s: &str| heighliner::model::NodeId::new(s))]
        node: heighliner::model::NodeId,
        /// Confirm removal of all its declarations.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Subcommand)]
enum DbCommand {
    /// Declare a new Database, with a fresh UUID or one no Node declares.
    Create {
        /// Its local CouchDB name, which no Node may use for another
        /// Database.
        name: String,
        /// Its Node; this one if none.
        node: Option<String>,
        /// Its UUID, one no Node declares any more, to bring back a
        /// Database whose last declaration was removed; a fresh one if
        /// none.
        #[arg(long)]
        id: Option<heighliner::database::DatabaseId>,
    },
    /// Declare a Database other Nodes declare on a Node too, joining it by
    /// its UUID.
    Add {
        /// Its UUID, or a local name only one Database has.
        database: String,
        /// The Node; this one if none.
        node: Option<String>,
        /// Its local name there; the name given, or else the one most
        /// Nodes give it, if none.
        #[arg(long)]
        name: Option<String>,
    },
    /// Pause a Database's replication, everywhere or on one Node. Local
    /// writes go on.
    Pause {
        /// Its UUID, or a local name: the Node's own, or else one only one
        /// Database has.
        database: String,
        /// A Node, to pause only there.
        node: Option<String>,
    },
    /// Resume a Database's replication, everywhere or on one Node.
    Resume {
        /// Its UUID, or a local name: the Node's own, or else one only one
        /// Database has.
        database: String,
        /// A Node, to resume only there.
        node: Option<String>,
    },
    /// Remove a Node's declaration of a Database. Its documents stay.
    Remove {
        /// Its UUID, or a local name: the Node's own, or else one only one
        /// Database has.
        database: String,
        /// The Node; this one if none.
        node: Option<String>,
    },
    /// Load a Backup's dump of a Database into a new database of this
    /// Node's CouchDB, which only its administrators can read and which is
    /// never replicated. Needs the systemd credential couchdb-password; the
    /// README's Restoring a Database says how to run it.
    Restore {
        /// The dump, as `restic dump` writes it.
        dump: PathBuf,
    },
}

#[derive(Subcommand)]
enum AppCommand {
    /// Serve what listens on the Node's localhost as an App, and print its
    /// address. Adding one again alike changes nothing.
    Add {
        /// Its name in the Apps menu, which also decides its address.
        name: AppName,
        /// The port it listens on, on the Node's localhost, over HTTP.
        local_port: NonZeroU16,
    },
    /// Stop serving an App. What it runs as keeps running.
    Remove { name: AppName },
    /// List every Node's Apps and web links.
    List,
}

#[derive(Subcommand)]
enum CloudCommand {
    /// Log this Node in to a Cloud Folder's storage service, usually in
    /// the browser.
    Login {
        /// Its name in this Node's config file.
        name: CloudName,
        /// Ask for every option rclone has for the service, as one
        /// without a browser login needs.
        #[arg(long)]
        all: bool,
    },
    /// Sync a Cloud Folder now rather than when it is next due.
    Sync {
        name: CloudName,
        /// Go on with a sync that stopped since it would delete many files.
        #[arg(long)]
        approve: bool,
    },
}

#[derive(Subcommand)]
enum ConflictAction {
    /// Keep the change that won; the other is kept until it expires.
    Keep {
        /// The conflict's item, by name or ID.
        item: String,
        /// The conflict's version, as listed.
        version: String,
    },
    /// Make the change that lost the file's content again; the other is
    /// kept until it expires.
    Swap { item: String, version: String },
}

#[derive(Subcommand)]
enum PeripheralCommand {
    /// Connect a Peripheral on a Node, disconnecting it from the others.
    Handoff {
        peripheral: String,
        /// The Node; this one if none.
        node: Option<String>,
    },
    /// Pair a Peripheral another Node has paired with a Node, then connect
    /// it there. Put it in pairing mode first.
    Pair {
        peripheral: String,
        /// The Node; this one if none.
        node: Option<String>,
    },
    /// Disconnect a Peripheral from a Node.
    Disconnect {
        peripheral: String,
        /// The Node; this one if none.
        node: Option<String>,
    },
    /// Unpair a Peripheral from a Node.
    Forget {
        peripheral: String,
        /// The Node; this one if none.
        node: Option<String>,
    },
    /// Give a Peripheral one of the names its Nodes give it, on all of them.
    Name { peripheral: String, alias: String },
}

#[derive(Subcommand)]
enum TvCommand {
    /// Turn it on with Wake-on-LAN, and wait for it to answer.
    On,
    /// Turn it off.
    Off,
    /// Press buttons on its remote, in order.
    Press {
        #[arg(required = true)]
        buttons: Vec<Button>,
    },
    /// List its apps, or wake the TV and launch one by its ID.
    App { id: Option<String> },
    /// List its inputs, or wake the TV and switch to one by its ID.
    Input { id: Option<String> },
    /// Type into the text field its on-screen keyboard is open for.
    Type {
        text: String,
        /// Press Enter after.
        #[arg(long)]
        enter: bool,
    },
}

fn main() -> ExitCode {
    let terminal = std::io::stderr().is_terminal();
    let logs = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(terminal)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        );
    // Elsewhere, such as under systemd, the log adds its own timestamps.
    if terminal {
        logs.init();
    } else {
        logs.without_time().init();
    }
    let cli = Cli::parse();
    let (port, tailscale_socket, on) = (cli.port, cli.tailscale_socket, cli.on);
    let daemon = matches!(cli.command, Command::Daemon { .. });
    let result = match cli.command {
        Command::AudioService => runtime()
            .block_on(daemon::serve_audio())
            .map_err(|e| e.to_string()),
        Command::Daemon {
            state_dir,
            config_file,
            pull_every,
            retention_days,
            syncthing_socket,
            syncthing_api_key_file,
            remote_input,
            databases,
            database_client,
            https_pem,
            https_port,
            backup_port,
            backup_password_file,
            rclone_socket,
        } => daemon_config_file(config_file).and_then(|config_file| {
            if let Some(name) = repeated_client(&database_client) {
                return Err(format!("--database-client names {name} more than once"));
            }
            run_daemon(daemon::Options {
                config_file,
                state_dir,
                port,
                tailscale_socket,
                pull_every: Duration::from_secs(pull_every),
                retention: Duration::from_secs(retention_days * 24 * 60 * 60),
                syncthing: syncthing_socket.zip(syncthing_api_key_file).map(
                    |(socket, api_key_file)| daemon::SyncthingOptions {
                        socket,
                        api_key_file,
                    },
                ),
                remote_input,
                https: https_pem.map(|path| (https_port, path)),
                backup_port,
                backup_password_file,
                rclone_socket,
                databases: databases.then_some(database_client),
            })
            .map_err(|error| error.to_string())
        }),
        Command::Db {
            action: DbCommand::Restore { dump },
        } => match on {
            Some(_) => Err("db restore loads a dump into this Node's CouchDB only; run it on that Node, without --on".into()),
            None => runtime().block_on(restore_dump(&dump)),
        },
        command => runtime().block_on(run_command(command, port, tailscale_socket, on)),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) if daemon => {
            tracing::error!("{error}");
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("heighliner: {error}");
            ExitCode::FAILURE
        }
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime starts")
}

/// Logs this Node in to the service of its Cloud Folder `name`.
async fn log_in_to_cloud(
    client: &cli::Client,
    name: &CloudName,
    ask_all: bool,
) -> Result<(), String> {
    if !client.is_here() {
        return Err(
            "cloud login keeps the login on this machine; run it on that Node, such as over SSH, without --on".into(),
        );
    }
    let status = client.status().await.map_err(|error| error.to_string())?;
    let shown = status
        .clouds
        .into_iter()
        .find(|shown| shown.node == status.node && shown.name == *name)
        .ok_or_else(|| {
            format!("this Node's config file declares no Cloud Folder named {name}; add a [clouds.{name}] section to it first")
        })?;
    if let Some(trouble) = shown.state.and_then(|state| state.trouble)
        && trouble.kind == TroubleKind::Disabled
    {
        return Err(trouble.message);
    }
    println!("Logging in to {} with rclone.", shown.cloud.service);
    let login = cloud::login::login(name, &shown.cloud, ask_all).await?;
    client
        .log_in_to_cloud(name, &login)
        .await
        .map_err(|error| error.to_string())?;
    println!("Logged in. Syncing {name}; `heighliner cloud` says how it goes.");
    Ok(())
}

/// Loads `dump` into a new database of the local CouchDB.
async fn restore_dump(dump: &Path) -> Result<(), String> {
    let couchdb = couchdb::Client::from_systemd(&[]).map_err(|error| {
        format!(
            "{error}; run db restore through systemd-run, as the README's Restoring a Database says"
        )
    })?;
    let restored = restore::restore(&couchdb, dump)
        .await
        .map_err(|error| format!("can't restore {}: {error}", dump.display()))?;
    let (header, target) = (restored.header, restored.target);
    println!(
        "Restored {} revisions of Database {}, dumped from {}, into the new local CouchDB database {target}, at {}. Only the local CouchDB's administrators can read it, and it isn't replicated or backed up.",
        restored.revisions,
        header.database,
        header.name,
        restore::url(&target),
    );
    Ok(())
}

/// Runs a command against this Node's daemon.
async fn run_command(
    command: Command,
    port: u16,
    tailscale_socket: PathBuf,
    on: Option<String>,
) -> Result<(), String> {
    let on = on.as_deref();
    let tailscale = tailscale::Client::new(tailscale_socket);
    let client = cli::Client::connect(&tailscale, port, on)
        .await
        .map_err(|error| error.to_string())?;
    // A relative path is this machine's only when asking its own daemon.
    let cwd = if client.is_here() {
        Some(
            std::env::current_dir()
                .map_err(|error| format!("can't tell the current directory: {error}"))?,
        )
    } else {
        None
    };
    let me = client.me().as_str().to_owned();
    let local = [me.as_str(), client.name()];
    let done = match command {
        Command::AudioService | Command::Daemon { .. } => unreachable!("run apart"),
        Command::Track {
            path,
            name,
            one_way,
            excludes,
            retention_days,
        } => {
            let (node, path) = cli::node_path(&path, cwd.as_deref(), &local);
            let track = api::Track {
                node,
                path,
                name,
                one_way,
                excludes,
                retention_days: retention_days.and_then(NonZeroU32::new),
            };
            client.track(&track).await.map(|tracked| {
                println!("Tracking it as item {}.", tracked.id);
            })
        }
        Command::Sync {
            item,
            path,
            mirror,
            adopt,
        } => {
            let (node, path) = cli::node_path(&path, cwd.as_deref(), &local);
            let add = api::AddReplica {
                node,
                path,
                mirror,
                adopt,
            };
            client.add_replica(&item, &add).await
        }
        Command::RemoveReplica { item, node } => {
            client
                .remove_replica(&item, node.as_deref().unwrap_or(&me))
                .await
        }
        Command::Untrack { item } => client.untrack(&item).await,
        Command::Pause { item, node: None } => client.pause_item(&item, true).await,
        Command::Pause {
            item,
            node: Some(node),
        } => client.pause_replica(&item, &node, true).await,
        Command::Resume { item, node: None } => client.pause_item(&item, false).await,
        Command::Resume {
            item,
            node: Some(node),
        } => client.pause_replica(&item, &node, false).await,
        Command::Db { action } => match action {
            DbCommand::Create { name, node, id } => client
                .create_database(&api::CreateDatabase { name, node, id })
                .await
                .map(|declared| {
                    println!("Declared database {} as {}.", declared.id, declared.name);
                }),
            DbCommand::Add {
                database,
                node,
                name,
            } => client
                .add_database(&database, &api::AddDatabase { node, name })
                .await
                .map(|declared| {
                    println!("Declared database {} as {}.", declared.id, declared.name);
                }),
            DbCommand::Pause { database, node } => {
                client
                    .pause_database(&database, node.as_deref(), true)
                    .await
            }
            DbCommand::Resume { database, node } => {
                client
                    .pause_database(&database, node.as_deref(), false)
                    .await
            }
            DbCommand::Restore { .. } => unreachable!("run apart"),
            DbCommand::Remove { database, node } => {
                let shown = node.as_deref().unwrap_or(client.name());
                client
                    .remove_database(&database, node.as_deref().unwrap_or(&me))
                    .await
                    .map(|removed| {
                        let id = removed.id;
                        let (under, name) = match removed.name {
                            Some(name) => (format!(" under {name}"), name.to_string()),
                            None => (String::new(), "<name>".to_owned()),
                        };
                        println!(
                            "Removed database {id} from {shown}; its documents stay{under}. Once no Node declares it, `heighliner db create {name} {shown} --id {id}` declares it again."
                        );
                    })
            }
        },
        Command::Status => client.status().await.map(|status| {
            print!("{}", cli::format_status(&status));
        }),
        Command::Conflicts { action: None } => client.conflicts().await.map(|listed| {
            print!("{}", cli::format_conflicts(&listed));
        }),
        Command::Conflicts {
            action: Some(ConflictAction::Keep { item, version }),
        } => client.keep(&api::Resolve { item, version }).await,
        Command::Conflicts {
            action: Some(ConflictAction::Swap { item, version }),
        } => client.swap(&api::Resolve { item, version }).await,
        Command::Audio {
            action: Some(action),
        } => client.change_audio(&action).await,
        Command::Audio { action: None } => client.audio().await.map(|devices| {
            for d in devices {
                let selected = if d.selected { "*" } else { " " };
                let level = d.volume.map_or_else(String::new, |v| format!(" {v}%"));
                let mute = if d.muted == Some(true) { " muted" } else { "" };
                println!(
                    "{selected} {:?} {} ({}){level}{mute}",
                    d.kind, d.description, d.name
                );
            }
        }),
        Command::Peripherals { action: None } => client.peripherals().await.map(|view| {
            print!("{}", cli::format_peripherals(&view));
        }),
        Command::Peripherals {
            action: Some(command),
        } => {
            let (peripheral, action) = match command {
                PeripheralCommand::Handoff { peripheral, node } => {
                    (peripheral, api::PeripheralAction::Handoff { node })
                }
                PeripheralCommand::Pair { peripheral, node } => {
                    (peripheral, api::PeripheralAction::Pair { node })
                }
                PeripheralCommand::Disconnect { peripheral, node } => {
                    (peripheral, api::PeripheralAction::Disconnect { node })
                }
                PeripheralCommand::Forget { peripheral, node } => {
                    (peripheral, api::PeripheralAction::Forget { node })
                }
                PeripheralCommand::Name { peripheral, alias } => {
                    (peripheral, api::PeripheralAction::Name { alias })
                }
            };
            client
                .act_on_peripheral(&peripheral, &action)
                .await
                .map(|done| {
                    for note in done.notes {
                        eprintln!("heighliner: {note}");
                    }
                })
        }
        Command::Tv {
            name: None,
            action: None,
        } => client.tvs().await.map(|view| {
            print!("{}", cli::format_tvs(&view));
        }),
        Command::Tv { name: None, .. } => {
            return Err("name the TV: heighliner tv <name> <command>".into());
        }
        Command::Tv {
            name: Some(name),
            action,
        } => {
            let name = TvName::new(name)?;
            let action = match action {
                None | Some(TvCommand::Input { id: None }) => {
                    let inputs = waiting_for_tv(client.tv_inputs(&name)).await;
                    return inputs
                        .map(|inputs| print!("{}", cli::format_inputs(&inputs)))
                        .map_err(|error| error.to_string());
                }
                Some(TvCommand::App { id: None }) => {
                    return waiting_for_tv(client.tv_apps(&name))
                        .await
                        .map(|apps| {
                            for app in apps {
                                println!("{}: {}", app.id, app.title);
                            }
                        })
                        .map_err(|error| error.to_string());
                }
                Some(TvCommand::App { id: Some(id) }) => Action::App { id },
                Some(TvCommand::On) => Action::On,
                Some(TvCommand::Off) => Action::Off,
                Some(TvCommand::Press { buttons }) => Action::Press { buttons },
                Some(TvCommand::Input { id: Some(id) }) => Action::Input { id },
                Some(TvCommand::Type { text, enter }) => Action::Text {
                    delete: 0,
                    text,
                    enter,
                },
            };
            waiting_for_tv(client.act_on_tv(&name, &action)).await
        }
        Command::App { action } => match action {
            AppCommand::Add { name, local_port } => {
                client.add_app(name, local_port).await.map(|app| {
                    // The address alone, for scripts to use.
                    match &app.url {
                        Some(url) => println!("{url}"),
                        None => eprintln!("{} was added, but has no address yet", app.name),
                    }
                    if let Some(trouble) = cli::app_trouble(&app) {
                        eprintln!("{trouble}");
                    }
                })
            }
            AppCommand::Remove { name } => client.remove_app(&name).await,
            AppCommand::List => client.status().await.map(|status| {
                print!("{}", cli::format_apps(&status));
            }),
        },
        Command::Cloud { action: None } => client.status().await.map(|status| {
            if status.clouds.is_empty() {
                println!("No Node has any Cloud Folders.");
            }
            print!("{}", cli::format_clouds(&status));
        }),
        Command::Cloud {
            action: Some(CloudCommand::Login { name, all }),
        } => return log_in_to_cloud(&client, &name, all).await,
        Command::Cloud {
            action: Some(CloudCommand::Sync { name, approve }),
        } => client.sync_cloud(&name, approve).await.map(|()| {
            println!("Syncing {name}; `heighliner cloud` says how it goes.");
        }),
        Command::Ui => match client.status().await {
            Ok(_) => {
                let url = client.url().await;
                if !open_browser(&url) {
                    println!("Open {url} in a browser.");
                }
                Ok(())
            }
            Err(error) => Err(error),
        },
        Command::Forget { node, yes: false } => {
            return Err(format!(
                "forgetting {node} removes all its replicas, database declarations, backups, apps, links and cloud folders; run it again with --yes to confirm"
            ));
        }
        Command::Forget { node, yes: true } => client.forget(node.clone()).await.map(|()| {
            println!("Forgot {node}.");
        }),
    };
    done.map_err(|error| error.to_string())
}

/// Waits for `request` to a TV, saying, if it takes a while, that the TV
/// may be waiting for its pairing prompt to be accepted.
async fn waiting_for_tv<R>(request: impl Future<Output = R>) -> R {
    tokio::pin!(request);
    tokio::select! {
        done = &mut request => return done,
        () = tokio::time::sleep(Duration::from_secs(3)) => {}
    }
    eprintln!("heighliner: waiting for the TV; if it shows a prompt to pair, accept it");
    request.await
}

/// Opens `url` in the desktop's browser, and says whether that worked.
fn open_browser(url: &str) -> bool {
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    std::process::Command::new(opener)
        .arg(url)
        .status()
        .is_ok_and(|status| status.success())
}

/// A Database Client named more than once, which would get one account.
fn repeated_client(clients: &[DatabaseClient]) -> Option<&ClientName> {
    let mut seen = std::collections::BTreeSet::new();
    clients
        .iter()
        .map(|c| &c.name)
        .find(|name| !seen.insert(*name))
}

/// The config file the daemon was given, or else the default one, whose
/// directory it makes if it's missing.
fn daemon_config_file(given: Option<PathBuf>) -> Result<PathBuf, String> {
    if let Some(path) = given {
        return Ok(path);
    }
    let path = config_file::default_path(
        std::env::var_os("XDG_CONFIG_HOME"),
        std::env::var_os("HOME"),
    )
    .ok_or("can't place the config file: neither XDG_CONFIG_HOME nor HOME is an absolute path; give --config-file")?;
    let dir = path.parent().expect("the default path is in a directory");
    config_file::make_default_dir(dir).map_err(|error| {
        format!(
            "can't make {}, the default config file's directory: {error}; give --config-file (services.heighliner.configFile on NixOS) to keep it elsewhere",
            dir.display()
        )
    })?;
    Ok(path)
}

fn run_daemon(options: daemon::Options) -> Result<(), daemon::Error> {
    let runtime = runtime();
    let result = runtime.block_on(daemon::run(options));
    // The daemon has saved its state by now. A path check stuck on a hung
    // filesystem would otherwise keep the process from exiting.
    runtime.shutdown_background();
    result
}
