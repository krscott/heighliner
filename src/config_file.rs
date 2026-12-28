//! A Node's config file: the TOML file declaring what the Node owns, which
//! is the source of truth for it (ADR-0008).
//!
//! It holds this Node's Replicas, each keyed by its Item's ID, with the
//! settings it gives the Item:
//!
//! ```toml
//! [replicas.0f8fad5b-d9cb-469f-a165-70867728950e]
//! name = "docs"
//! path = "~/docs"          # absolute, or under this Node's user's home
//! role = "peer"            # source, peer or mirror
//! excludes = ["*.tmp"]     # optional
//! paused = false           # optional
//! retention_days = 90      # optional; the Retention Window otherwise
//! adopt = true             # optional; may start where files already are
//! ```
//!
//! its Database Declarations, keyed by local CouchDB name (ADR-0012):
//!
//! ```toml
//! [databases.brain]
//! id = "dd7d9254-577f-44a8-a71c-2b25ec016a71"
//! paused = false           # optional
//! ```
//!
//! its Backups, each keyed by its name:
//!
//! ```toml
//! [backups.photos]
//! paths = ["~/photos"]               # absolute, or under the home
//! destinations = ["nas:/srv/backups"] # node:path, a restic repository each
//! excludes = ["*.tmp"]               # optional; restic exclude patterns
//! hook = "/run/current-system/sw/bin/dump-db" # optional; run before snapshots
//! sqlite = ["~/.local/share/app/*.db"] # optional; databases copied whole
//! databases = ["brain"]              # optional; this Node's Databases, dumped;
//!                                    # with one, paths is optional
//! schedule = "daily"                 # optional; a systemd calendar event
//! keep = { daily = 30, monthly = 12 } # optional; "forever" keeps a level
//! ```
//!
//! and the TVs it controls, each keyed by its name (ADR-0009), which are
//! only declared by hand:
//!
//! ```toml
//! [tvs.living-room]
//! address = "192.168.1.50"  # on this Node's LAN; reserve it for the TV
//! ```
//!
//! and what it puts in the Apps menu: its Apps, each keyed by its name
//! (ADR-0014), and links to other web apps, which are only declared by
//! hand:
//!
//! ```toml
//! [apps.gallery]
//! port = 7241         # where the owner's devices open it, 7200 to 7299
//! local_port = 8000   # where it listens on this Node's localhost
//!
//! [links]
//! Jellyfin = "http://media:8096"
//! ```
//!
//! and its Cloud Folders, each keyed by its name (ADR-0015), which are only
//! declared by hand:
//!
//! ```toml
//! [clouds.gdrive]
//! service = "drive"          # rclone's name for the storage service
//! path = "~/gdrive"          # absolute, or under the home
//! folder = "work"            # optional; all of the account otherwise
//! excludes = ["*.tmp"]       # optional; rclone filter patterns
//! every_minutes = 5          # optional; how often it syncs
//! paused = false             # optional
//! client_id_file = "/run/secrets/id"         # optional, with the next:
//! client_secret_file = "/run/secrets/secret" # an app of your own to log in with
//! ```
//!
//! Edits keep the file's comments and ordering. A write resolves symlinks
//! first, then writes a temporary file next to the target and renames it
//! over the target, so the write is atomic and a symlinked file stays a
//! symlink.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io;
use std::num::{NonZeroU16, NonZeroU32};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use toml_edit::{Array, DocumentMut, Item, Table, value};

use crate::app::{App, AppName, AppPort, LinkUrl, NodeMenu};
use crate::backup::{Backup, BackupName, Count, Destination, Keep};
use crate::cloud::{ClientFiles, CloudFolder, CloudName, NodeClouds, Service};
use crate::config::Change;
use crate::database::{self, DatabaseChange, DatabaseDeclaration, DatabaseId, DatabaseName};
use crate::model::{AbsPath, ExcludePattern, ItemId, Replica, Role};
use crate::tv::{Tv, TvName};

/// The file's name in its default directory, heighliner's XDG config
/// directory.
pub(crate) const DEFAULT_NAME: &str = "config.toml";

/// Where the daemon's user's config file is unless another is given:
/// heighliner/config.toml in `xdg_config_home`, or in `home`'s .config if
/// that isn't absolute, as the XDG Base Directory spec says. None if
/// neither is absolute.
pub fn default_path(xdg_config_home: Option<OsString>, home: Option<OsString>) -> Option<PathBuf> {
    let absolute = |var: Option<OsString>| var.map(PathBuf::from).filter(|path| path.is_absolute());
    let dir = absolute(xdg_config_home).or_else(|| Some(absolute(home)?.join(".config")))?;
    Some(dir.join("heighliner").join(DEFAULT_NAME))
}

/// Makes `dir`, the default config file's directory, if it's missing,
/// private to the user as the XDG Base Directory spec asks.
pub fn make_default_dir(dir: &Path) -> io::Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

/// What a file the daemon writes anew starts with.
const HEADER: &str = "\
# This Node's heighliner config: the replicas it holds, each keyed by its
# item's ID, and its databases and backups, keyed by name. heighliner
# edits it too, keeping comments and order.
";

/// How many symlinks resolving the file's path follows.
const MAX_LINKS: usize = 40;

/// What a config file declares.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Declared {
    pub replicas: BTreeMap<ItemId, Replica>,
    pub databases: BTreeMap<DatabaseName, DatabaseDeclaration>,
    pub backups: BTreeMap<BackupName, Backup>,
    pub tvs: BTreeMap<TvName, Tv>,
    pub menu: NodeMenu,
    pub clouds: NodeClouds,
}

/// Edits of what one Node's config file declares, made all or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edits {
    Replicas(Vec<(ItemId, Change)>),
    Databases(Vec<(DatabaseId, DatabaseChange)>),
}

impl Edits {
    /// What they edit, as messages say it.
    pub fn what(&self) -> &'static str {
        match self {
            Self::Replicas(_) => "replicas",
            Self::Databases(_) => "database declarations",
        }
    }
}

/// Why a config file couldn't be read, written or edited.
#[derive(Debug)]
pub enum Error {
    Read {
        path: PathBuf,
        source: io::Error,
    },
    /// An edit found the file changed since it was last read.
    Changed(PathBuf),
    /// An edit sets something this version can't write.
    Unsupported,
    Write {
        path: PathBuf,
        source: io::Error,
    },
    /// It isn't valid, saying where.
    Invalid {
        path: PathBuf,
        error: String,
    },
    /// An edit adds a Replica the file already declares.
    Declared(ItemId),
    /// An edit changes a Replica the file doesn't declare.
    Undeclared(ItemId),
    /// An edit declares a Database under a name the file already uses.
    NameTaken {
        name: DatabaseName,
        id: DatabaseId,
    },
    /// An edit declares a Database the file already declares.
    DatabaseDeclared {
        id: DatabaseId,
        name: DatabaseName,
    },
    /// An edit changes a Database the file doesn't declare.
    DatabaseUndeclared(DatabaseId),
    /// An edit adds an App under a name the file uses for another.
    AppDeclared {
        name: AppName,
        app: App,
    },
    /// An edit removes an App the file doesn't declare.
    AppUndeclared(AppName),
    /// Every port Apps are served on is taken.
    NoAppPort,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { path, source } => write!(f, "can't read {}: {source}", path.display()),
            Self::Changed(path) => write!(
                f,
                "{} changed since heighliner last read it; try again in a few seconds",
                path.display()
            ),
            Self::Unsupported => f.write_str(
                "the edit sets something this Node's heighliner can't write to its config file; upgrade heighliner there",
            ),
            Self::Write { path, source } => write!(f, "can't write {}: {source}", path.display()),
            Self::Invalid { path, error } => write!(f, "{} is invalid: {error}", path.display()),
            Self::Declared(item) => write!(
                f,
                "this Node's config file already declares a replica of item {item}"
            ),
            Self::Undeclared(item) => write!(
                f,
                "this Node's config file declares no replica of item {item}"
            ),
            Self::NameTaken { name, id } => write!(
                f,
                "this Node's config file already declares database {id} as {name}; choose another local name"
            ),
            Self::DatabaseDeclared { id, name } => write!(
                f,
                "this Node's config file already declares database {id}, as {name}"
            ),
            Self::DatabaseUndeclared(id) => write!(
                f,
                "this Node's config file doesn't declare database {id}"
            ),
            Self::AppDeclared { name, app } => write!(
                f,
                "this Node already has an app named {name}, on localhost port {}; choose another name, or remove that one first with `heighliner app remove {:?}`",
                app.local_port,
                name.as_str()
            ),
            Self::AppUndeclared(name) => write!(f, "this Node has no app named {name}"),
            Self::NoAppPort => f.write_str(
                "all of this Node's app ports are taken; remove an app it no longer needs",
            ),
        }
    }
}

impl std::error::Error for Error {}

/// A Replica as the file declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    name: String,
    path: String,
    role: Role,
    #[serde(default)]
    excludes: Vec<ExcludePattern>,
    #[serde(default)]
    paused: bool,
    retention_days: Option<NonZeroU32>,
    #[serde(default)]
    adopt: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Database {
    id: String,
    #[serde(default)]
    paused: bool,
}

/// A Backup as the file declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupDeclaration {
    #[serde(default)]
    paths: Vec<String>,
    destinations: Vec<String>,
    #[serde(default)]
    excludes: Vec<String>,
    hook: Option<String>,
    #[serde(default)]
    sqlite: Vec<String>,
    #[serde(default)]
    databases: Vec<String>,
    schedule: Option<String>,
    keep: Option<Keep>,
}

/// A TV as the file declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TvDeclaration {
    address: String,
}

/// An App as the file declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppDeclaration {
    port: AppPort,
    local_port: NonZeroU16,
}

/// A Cloud Folder as the file declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CloudDeclaration {
    service: String,
    path: String,
    #[serde(default)]
    folder: String,
    #[serde(default)]
    excludes: Vec<String>,
    every_minutes: Option<NonZeroU32>,
    #[serde(default)]
    paused: bool,
    client_id_file: Option<String>,
    client_secret_file: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Contents {
    #[serde(default)]
    replicas: BTreeMap<String, Declaration>,
    #[serde(default)]
    databases: BTreeMap<String, Database>,
    #[serde(default)]
    backups: BTreeMap<String, BackupDeclaration>,
    #[serde(default)]
    tvs: BTreeMap<String, TvDeclaration>,
    #[serde(default)]
    apps: BTreeMap<String, AppDeclaration>,
    #[serde(default)]
    links: BTreeMap<String, String>,
    #[serde(default)]
    clouds: BTreeMap<String, CloudDeclaration>,
}

/// A Node's config file at `path`, where `~` in a path on this Node stands
/// for `home`.
#[derive(Clone, Debug)]
pub struct ConfigFile {
    path: PathBuf,
    home: Option<AbsPath>,
}

impl ConfigFile {
    pub fn new(path: PathBuf, home: Option<AbsPath>) -> Self {
        Self { path, home }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The file's text, or none if it doesn't exist.
    pub fn read(&self) -> Result<Option<String>, Error> {
        match fs::read_to_string(&self.path) {
            Ok(text) => Ok(Some(text)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(Error::Read {
                path: self.path.clone(),
                source,
            }),
        }
    }

    /// What `text`, the file's contents, declares.
    pub fn parse(&self, text: &str) -> Result<Declared, Error> {
        let invalid = |error: String| Error::Invalid {
            path: self.path.clone(),
            error,
        };
        let doc = toml_edit::Document::parse(text)
            .map_err(|e| invalid(e.to_string().trim_end().to_owned()))?;
        // Serde also accepts positional arrays for structs and can silently
        // ignore extra elements. Require named fields where edits need them.
        for (section, needs) in [("databases", "an id"), ("apps", "a port and a local_port")] {
            let Some(entries) = doc.get(section).and_then(Item::as_table_like) else {
                continue;
            };
            for (name, entry) in entries.iter() {
                if !entry.is_table_like() {
                    return Err(invalid(format!(
                        "{section}.{name:?}: expected a table with {needs}"
                    )));
                }
            }
        }
        let contents = Contents::deserialize(toml_edit::de::Deserializer::from(doc))
            .map_err(|e| invalid(e.to_string().trim_end().to_owned()))?;
        let mut declared = Declared::default();
        for (key, declaration) in contents.replicas {
            let item: ItemId = key
                .parse()
                .ok()
                .filter(|item: &ItemId| item.to_string() == key)
                .ok_or_else(|| {
                    invalid(format!(
                        "replicas.{key}: the key must be an item ID, a lowercase UUID"
                    ))
                })?;
            if declaration.name.trim().is_empty() {
                return Err(invalid(format!("replicas.{key}.name: it can't be blank")));
            }
            let path = self
                .expand(&declaration.path)
                .map_err(|error| invalid(format!("replicas.{key}.path: {error}")))?;
            let mut replica = Replica::new(path, declaration.name, declaration.role);
            replica.excludes = declaration.excludes;
            replica.paused = declaration.paused;
            replica.retention_days = declaration.retention_days;
            replica.adopt = declaration.adopt;
            declared.replicas.insert(item, replica);
        }
        declared.databases = database::declarations(
            contents
                .databases
                .into_iter()
                .map(|(name, db)| (name, db.id, db.paused)),
        )
        .map_err(invalid)?;
        for (key, declaration) in contents.backups {
            let name = BackupName::new(key.clone())
                .map_err(|error| invalid(format!("backups.{key}: {error}")))?;
            let paths = declaration
                .paths
                .iter()
                .map(|path| self.expand(path))
                .collect::<Result<_, _>>()
                .map_err(|error| invalid(format!("backups.{key}.paths: {error}")))?;
            let destinations = declaration
                .destinations
                .iter()
                .map(|destination| destination.parse::<Destination>())
                .collect::<Result<_, _>>()
                .map_err(|error| invalid(format!("backups.{key}.destinations: {error}")))?;
            let mut backup = Backup::new(paths, destinations);
            backup.excludes = declaration.excludes;
            backup.hook = declaration.hook;
            backup.sqlite = declaration
                .sqlite
                .iter()
                .map(|pattern| self.expand(pattern))
                .collect::<Result<_, _>>()
                .map_err(|error| invalid(format!("backups.{key}.sqlite: {error}")))?;
            backup.databases = declaration
                .databases
                .into_iter()
                .map(DatabaseName::new)
                .collect::<Result<_, _>>()
                .map_err(|error| invalid(format!("backups.{key}.databases: {error}")))?;
            if let Some(schedule) = declaration.schedule {
                backup.schedule = schedule;
            }
            if let Some(keep) = declaration.keep {
                backup.keep = keep;
            }
            backup
                .check()
                .map_err(|error| invalid(format!("backups.{key}.{error}")))?;
            declared.backups.insert(name, backup);
        }
        for (key, declaration) in contents.tvs {
            let name =
                TvName::new(key.clone()).map_err(|error| invalid(format!("tvs.{key}: {error}")))?;
            let address = declaration.address.parse().map_err(|_| {
                invalid(format!(
                    "tvs.{key}.address: {:?} isn't an IPv4 address",
                    declaration.address
                ))
            })?;
            declared.tvs.insert(name, Tv { address });
        }
        for (key, AppDeclaration { port, local_port }) in contents.apps {
            let name = AppName::new(key.clone())
                .map_err(|error| invalid(format!("apps.{key}: {error}")))?;
            declared.menu.apps.insert(name, App { port, local_port });
        }
        for (name, url) in contents.links {
            if name.trim().is_empty() {
                return Err(invalid("links: a link needs a name".into()));
            }
            let url = LinkUrl::new(url)
                .map_err(|error| invalid(format!("links.{name}: {}", error.reason)))?;
            declared.menu.links.insert(name, url);
        }
        declared.menu.check().map_err(invalid)?;
        for (key, declaration) in contents.clouds {
            let name = CloudName::new(key.clone())
                .map_err(|error| invalid(format!("clouds.{key}: {error}")))?;
            let cloud = self
                .cloud(declaration)
                .map_err(|error| invalid(format!("clouds.{key}.{error}")))?;
            // Each would sync the other's changes, and its unfinished files.
            if let Some(replica) = declared
                .replicas
                .values()
                .find(|replica| replica.path().overlaps(&cloud.path))
            {
                return Err(invalid(format!(
                    "clouds.{key}.path: overlaps the replica of {} at {}",
                    replica.name,
                    replica.path()
                )));
            }
            declared.clouds.folders.insert(name, cloud);
        }
        declared.clouds.check().map_err(invalid)?;
        Ok(declared)
    }

    fn cloud(&self, declaration: CloudDeclaration) -> Result<CloudFolder, String> {
        let expand = |what: &str, path: &str| {
            self.expand(path)
                .map_err(|error| format!("{what}: {error}"))
        };
        let service =
            Service::new(declaration.service).map_err(|error| format!("service: {error}"))?;
        let mut cloud = CloudFolder::new(service, expand("path", &declaration.path)?);
        cloud.folder = declaration.folder;
        cloud.excludes = declaration.excludes;
        cloud.paused = declaration.paused;
        if let Some(every) = declaration.every_minutes {
            cloud.every_minutes = every;
        }
        cloud.client = match (declaration.client_id_file, declaration.client_secret_file) {
            (None, None) => None,
            (Some(id), Some(secret)) => Some(ClientFiles {
                id: expand("client_id_file", &id)?,
                secret: expand("client_secret_file", &secret)?,
            }),
            _ => return Err("client_id_file: it needs client_secret_file, and that it".into()),
        };
        Ok(cloud)
    }

    /// `path`, a path on this Node, with a leading `~` standing for the
    /// home.
    fn expand(&self, path: &str) -> Result<AbsPath, String> {
        let expanded = match path.strip_prefix('~') {
            Some(rest) if rest.is_empty() || rest.starts_with('/') => {
                let home = self
                    .home
                    .as_ref()
                    .ok_or("the daemon doesn't know its user's home, so ~ can't be used")?;
                format!("{}{rest}", home.as_str())
            }
            _ => path.to_owned(),
        };
        crate::api::replica_path(&expanded)
    }

    /// Writes the declarations recovered from records as a new file.
    pub fn create(&self, declared: &Declared) -> Result<(), Error> {
        let (text, _) = self.edited(HEADER, |doc, written| recover(doc, written, declared))?;
        self.write(&text)
    }

    /// Writes the file as `text`, its contents as read, with `edits` made
    /// to it, all or none, and returns what it then declares.
    pub fn edit(&self, text: &str, edits: &Edits) -> Result<Declared, Error> {
        self.rewrite(text, |doc, declared| match edits {
            Edits::Replicas(edits) => edits
                .iter()
                .try_for_each(|(item, change)| edit_replica(doc, declared, *item, change)),
            Edits::Databases(edits) => edits
                .iter()
                .try_for_each(|(id, change)| edit_database(doc, declared, *id, change)),
        })
    }

    /// Adds an App to the file, whose contents as read are `text`, on a port
    /// of its own. Adding one it already declares alike changes nothing.
    pub fn add_app(
        &self,
        text: &str,
        name: &AppName,
        local_port: NonZeroU16,
    ) -> Result<Declared, Error> {
        let declared = self.parse(text)?;
        if let Some(app) = declared.menu.apps.get(name) {
            // The file isn't written, so this works where it is read-only.
            if app.local_port == local_port {
                return Ok(declared);
            }
            return Err(Error::AppDeclared {
                name: name.clone(),
                app: *app,
            });
        }
        self.rewrite(text, |doc, declared| {
            let menu = &mut declared.menu;
            let port = menu.free_port(name).ok_or(Error::NoAppPort)?;
            let app = App { port, local_port };
            append(doc, "apps", name.as_str(), app_declaration(&app));
            menu.apps.insert(name.clone(), app);
            Ok(())
        })
    }

    /// Removes an App from the file, whose contents as read are `text`.
    pub fn remove_app(&self, text: &str, name: &AppName) -> Result<Declared, Error> {
        self.rewrite(text, |doc, declared| {
            let removed = declared.menu.apps.remove(name);
            removed.ok_or_else(|| Error::AppUndeclared(name.clone()))?;
            remove(doc, "apps", name.as_str());
            Ok(())
        })
    }

    fn rewrite(
        &self,
        text: &str,
        edit: impl FnOnce(&mut DocumentMut, &mut Declared) -> Result<(), Error>,
    ) -> Result<Declared, Error> {
        let (text, declared) = self.edited(text, edit)?;
        self.write(&text)?;
        Ok(declared)
    }

    /// `text` with `edit` made to it and to what it declares, and what it
    /// then declares.
    fn edited(
        &self,
        text: &str,
        edit: impl FnOnce(&mut DocumentMut, &mut Declared) -> Result<(), Error>,
    ) -> Result<(String, Declared), Error> {
        let mut declared = self.parse(text)?;
        let mut doc: DocumentMut =
            text.parse()
                .map_err(|e: toml_edit::TomlError| Error::Invalid {
                    path: self.path.clone(),
                    error: e.to_string().trim_end().to_owned(),
                })?;
        edit(&mut doc, &mut declared)?;
        let text = doc.to_string();
        // What is written must read back as what was meant, which a Replica
        // or Backup with settings this version doesn't know wouldn't.
        let written = self.parse(&text)?;
        if written != declared {
            return Err(Error::Unsupported);
        }
        Ok((text, written))
    }

    /// Replaces the file's target with `text`, atomically, keeping the
    /// target's permissions.
    fn write(&self, text: &str) -> Result<(), Error> {
        let target = resolve(&self.path).map_err(|source| Error::Write {
            path: self.path.clone(),
            source,
        })?;
        let write = || {
            // The target's permissions, or readable by all for a new file.
            let mode = match fs::metadata(&target) {
                Ok(metadata) => metadata.permissions().mode() & 0o7777,
                Err(error) if error.kind() == io::ErrorKind::NotFound => 0o644,
                Err(error) => return Err(error),
            };
            crate::atomic::write(&target, text.as_bytes(), mode)
        };
        write().map_err(|source| Error::Write {
            path: target.clone(),
            source,
        })
    }
}

/// Adds what `recovered` declares to `doc`, a new file, and to `declared`,
/// what it declares.
fn recover(
    doc: &mut DocumentMut,
    declared: &mut Declared,
    recovered: &Declared,
) -> Result<(), Error> {
    for (item, replica) in &recovered.replicas {
        edit_replica(doc, declared, *item, &Change::Add(replica.clone()))?;
    }
    for (name, database) in &recovered.databases {
        declared.databases.insert(name.clone(), database.clone());
        let mut table = Table::new();
        table["id"] = value(database.id.to_string());
        if database.paused {
            table["paused"] = value(true);
        }
        section(doc, "databases").insert(name.as_str(), Item::Table(table));
    }
    for (name, backup) in &recovered.backups {
        declared.backups.insert(name.clone(), backup.clone());
        section(doc, "backups").insert(name.as_str(), Item::Table(backup_declaration(backup)));
    }
    for (name, app) in &recovered.menu.apps {
        section(doc, "apps").insert(name.as_str(), Item::Table(app_declaration(app)));
    }
    if !recovered.menu.links.is_empty() {
        let mut links = Table::new();
        for (name, url) in &recovered.menu.links {
            links.insert(name, value(url.as_str()));
        }
        doc.insert("links", Item::Table(links));
    }
    declared.menu = recovered.menu.clone();
    for (name, cloud) in &recovered.clouds.folders {
        section(doc, "clouds").insert(name.as_str(), Item::Table(cloud_declaration(cloud)));
    }
    declared.clouds = recovered.clouds.clone();
    Ok(())
}

/// Makes `change` to the Replica of `item` in `doc`, and to `declared`,
/// what it declares.
fn edit_replica(
    doc: &mut DocumentMut,
    declared: &mut Declared,
    item: ItemId,
    change: &Change,
) -> Result<(), Error> {
    let key = item.to_string();
    match change {
        Change::Add(replica) => {
            if declared.replicas.contains_key(&item) {
                return Err(Error::Declared(item));
            }
            append(doc, "replicas", &key, declaration(replica));
            declared.replicas.insert(item, replica.clone());
        }
        Change::Pause(paused) => {
            let replica = declared
                .replicas
                .get_mut(&item)
                .ok_or(Error::Undeclared(item))?;
            replica.paused = *paused;
            let entry = section(doc, "replicas")
                .get_mut(&key)
                .and_then(Item::as_table_like_mut)
                .ok_or(Error::Undeclared(item))?;
            set_paused(entry, *paused);
        }
        Change::Remove => {
            declared
                .replicas
                .remove(&item)
                .ok_or(Error::Undeclared(item))?;
            remove(doc, "replicas", &key);
        }
    }
    Ok(())
}

/// Makes `change` to the declaration of Database `id` in `doc`, and to
/// `declared`, what it declares.
fn edit_database(
    doc: &mut DocumentMut,
    declared: &mut Declared,
    id: DatabaseId,
    change: &DatabaseChange,
) -> Result<(), Error> {
    let declared_as = declared
        .databases
        .iter_mut()
        .find(|(_, declaration)| declaration.id == id);
    match (change, declared_as) {
        (DatabaseChange::Add(_), Some((name, _))) => Err(Error::DatabaseDeclared {
            id,
            name: name.clone(),
        }),
        (DatabaseChange::Add(name), None) => {
            if let Some(other) = declared.databases.get(name) {
                return Err(Error::NameTaken {
                    name: name.clone(),
                    id: other.id,
                });
            }
            let mut table = Table::new();
            table.insert("id", value(id.to_string()));
            append(doc, "databases", name.as_str(), table);
            let paused = false;
            declared
                .databases
                .insert(name.clone(), DatabaseDeclaration { id, paused });
            Ok(())
        }
        (_, None) => Err(Error::DatabaseUndeclared(id)),
        (DatabaseChange::Pause(paused), Some((name, declaration))) => {
            declaration.paused = *paused;
            let entry = section(doc, "databases")
                .get_mut(name.as_str())
                .and_then(Item::as_table_like_mut)
                .ok_or(Error::DatabaseUndeclared(id))?;
            set_paused(entry, *paused);
            Ok(())
        }
        (DatabaseChange::Remove, Some((name, _))) => {
            let name = name.clone();
            declared.databases.remove(&name);
            remove(doc, "databases", name.as_str());
            Ok(())
        }
    }
}

/// Adds `table` to `section` as `key`. In a file whose section shows only
/// through its tables and has none yet, comments at the file's end stay
/// above the new table, a blank line apart.
fn append(doc: &mut DocumentMut, name: &str, key: &str, mut table: Table) {
    let fresh = doc.get(name).is_none_or(|section| {
        section
            .as_table()
            .is_some_and(|section| section.is_implicit() && section.is_empty())
    });
    if fresh {
        let trailing = doc.trailing().as_str().unwrap_or_default().to_owned();
        if !trailing.trim().is_empty() {
            table
                .decor_mut()
                .set_prefix(format!("{}\n\n", trailing.trim_end()));
            doc.set_trailing("");
        }
    }
    section(doc, name).insert(key, Item::Table(table));
}

/// Sets `paused` in `entry` in place, keeping any comment on it, and
/// leaves it out when false and absent.
fn set_paused(entry: &mut dyn toml_edit::TableLike, paused: bool) {
    match entry.get_mut("paused").and_then(Item::as_value_mut) {
        Some(existing) => {
            let decor = existing.decor().clone();
            *existing = paused.into();
            *existing.decor_mut() = decor;
        }
        None if paused => {
            entry.insert("paused", value(true));
        }
        None => {}
    }
}

/// Removes `key` from `section`, keeping the comments above it that are
/// about the file.
fn remove(doc: &mut DocumentMut, name: &str, key: &str) {
    if let Some(Item::Table(removed)) = section(doc, name).remove(key) {
        keep_file_comments(doc, name, &removed);
    }
}

/// A section of the file, made if missing.
fn section<'a>(doc: &'a mut DocumentMut, name: &str) -> &'a mut dyn toml_edit::TableLike {
    let section = doc.entry(name).or_insert_with(|| {
        let mut table = Table::new();
        // Shown only through its entries' headers.
        table.set_implicit(true);
        Item::Table(table)
    });
    section
        .as_table_like_mut()
        .expect("the file was read, so the section is a table")
}

/// Keeps the comments above `removed`, a table just removed from
/// `section`, that are about the file rather than that table: those before
/// its last blank line. They go above the section's next table, or to the
/// file's end.
fn keep_file_comments(doc: &mut DocumentMut, name: &str, removed: &Table) {
    let prefix = removed
        .decor()
        .prefix()
        .and_then(|prefix| prefix.as_str())
        .unwrap_or_default();
    let Some(end) = prefix.rfind("\n\n") else {
        return;
    };
    let kept = &prefix[..end + 2];
    if kept.trim().is_empty() {
        return;
    }
    let after = removed.position().unwrap_or(isize::MIN);
    let next = section(doc, name)
        .iter_mut()
        .filter_map(|(_, item)| item.as_table_mut())
        .filter(|table| table.position().is_none_or(|position| position > after))
        .min_by_key(|table| (table.position().is_none(), table.position()));
    match next {
        Some(next) => {
            let rest = next
                .decor()
                .prefix()
                .and_then(|prefix| prefix.as_str())
                .unwrap_or_default()
                .trim_start_matches('\n')
                .to_owned();
            next.decor_mut().set_prefix(format!("{kept}{rest}"));
        }
        None => {
            let trailing = doc.trailing().as_str().unwrap_or_default().to_owned();
            doc.set_trailing(format!("{}\n{trailing}", kept.trim_end()));
        }
    }
}

/// How `replica` is written to the file: its settings, leaving out the ones
/// at their defaults.
fn declaration(replica: &Replica) -> Table {
    let mut table = Table::new();
    table.insert("name", value(replica.name.as_str()));
    table.insert("path", value(replica.path().as_str()));
    table.insert("role", value(replica.role.to_string()));
    if !replica.excludes.is_empty() {
        let excludes: Array = replica
            .excludes
            .iter()
            .map(ExcludePattern::as_str)
            .collect();
        table.insert("excludes", value(excludes));
    }
    if replica.paused {
        table.insert("paused", value(true));
    }
    if let Some(days) = replica.retention_days {
        table.insert("retention_days", value(i64::from(days.get())));
    }
    if replica.adopt {
        table.insert("adopt", value(true));
    }
    table
}

/// How `app` is written to the file.
fn app_declaration(app: &App) -> Table {
    let mut table = Table::new();
    table.insert("port", value(i64::from(u16::from(app.port))));
    table.insert("local_port", value(i64::from(app.local_port.get())));
    table
}

/// How `cloud` is written to the file, leaving out the settings at their
/// defaults.
fn cloud_declaration(cloud: &CloudFolder) -> Table {
    let mut table = Table::new();
    table.insert("service", value(cloud.service.as_str()));
    table.insert("path", value(cloud.path.as_str()));
    if !cloud.folder.is_empty() {
        table.insert("folder", value(cloud.folder.as_str()));
    }
    if !cloud.excludes.is_empty() {
        let excludes: Array = cloud.excludes.iter().map(String::as_str).collect();
        table.insert("excludes", value(excludes));
    }
    if cloud.every_minutes != crate::cloud::DEFAULT_EVERY_MINUTES {
        table.insert("every_minutes", value(i64::from(cloud.every_minutes.get())));
    }
    if cloud.paused {
        table.insert("paused", value(true));
    }
    if let Some(client) = &cloud.client {
        table.insert("client_id_file", value(client.id.as_str()));
        table.insert("client_secret_file", value(client.secret.as_str()));
    }
    table
}

/// How `backup` is written to the file, leaving out the settings at their
/// defaults.
fn backup_declaration(backup: &Backup) -> Table {
    let strings = |strings: Vec<&str>| value(strings.into_iter().collect::<Array>());
    let mut table = Table::new();
    if !backup.paths.is_empty() {
        table.insert(
            "paths",
            strings(backup.paths.iter().map(AbsPath::as_str).collect()),
        );
    }
    let destinations: Vec<String> = backup
        .destinations
        .iter()
        .map(ToString::to_string)
        .collect();
    table.insert(
        "destinations",
        strings(destinations.iter().map(String::as_str).collect()),
    );
    if !backup.excludes.is_empty() {
        table.insert(
            "excludes",
            strings(backup.excludes.iter().map(String::as_str).collect()),
        );
    }
    if let Some(hook) = &backup.hook {
        table.insert("hook", value(hook.as_str()));
    }
    if !backup.sqlite.is_empty() {
        table.insert(
            "sqlite",
            strings(backup.sqlite.iter().map(AbsPath::as_str).collect()),
        );
    }
    if !backup.databases.is_empty() {
        table.insert(
            "databases",
            strings(backup.databases.iter().map(DatabaseName::as_str).collect()),
        );
    }
    if backup.schedule != crate::backup::DEFAULT_SCHEDULE {
        table.insert("schedule", value(backup.schedule.as_str()));
    }
    if backup.keep != Keep::default() {
        let mut keep = toml_edit::InlineTable::new();
        for (level, count) in backup.keep.levels() {
            let count: toml_edit::Value = match count {
                Count::Last(n) => i64::from(n.get()).into(),
                Count::Forever => "forever".into(),
            };
            keep.insert(level, count);
        }
        table.insert("keep", value(keep));
    }
    table
}

/// `path` with its symlinks followed, so that writing replaces what it
/// points to rather than the link. A dangling link resolves to where it
/// points.
fn resolve(path: &Path) -> io::Result<PathBuf> {
    let mut path = path.to_owned();
    for _ in 0..MAX_LINKS {
        match fs::read_link(&path) {
            Ok(target) => {
                path = match path.parent() {
                    Some(dir) => dir.join(target),
                    None => target,
                };
            }
            // Not a symlink, or nothing there yet.
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::InvalidInput | io::ErrorKind::NotFound
                ) =>
            {
                return Ok(path);
            }
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other(format!(
        "more than {MAX_LINKS} symlinks to follow"
    )))
}

#[cfg(test)]
mod tests;
