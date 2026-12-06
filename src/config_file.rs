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
//! and its Backups, each keyed by its name:
//!
//! ```toml
//! [backups.photos]
//! paths = ["~/photos"]               # absolute, or under the home
//! destinations = ["nas:/srv/backups"] # node:path, a restic repository each
//! excludes = ["*.tmp"]               # optional; restic exclude patterns
//! hook = "/run/current-system/sw/bin/dump-db" # optional; run before each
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
//! Edits keep the file's comments and ordering. A write resolves symlinks
//! first, then writes a temporary file next to the target and renames it
//! over the target, so the write is atomic and a symlinked file stays a
//! symlink.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io;
use std::num::NonZeroU32;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use toml_edit::{Array, DocumentMut, Item, Table, value};

use crate::backup::{Backup, BackupName, Count, Destination, Keep};
use crate::config::Change;
use crate::model::{AbsPath, ExcludePattern, ItemId, Replica, Role};
use crate::tv::{Tv, TvName};

/// The file's name in its default directory, heighliner's XDG config
/// directory.
pub(crate) const DEFAULT_NAME: &str = "config.toml";

/// Where a daemon's config file is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    /// A path given for it.
    Given(PathBuf),
    /// The default path, from [`default_path`], which the daemon prepares
    /// with [`prepare_default`].
    Default(PathBuf),
}

impl Location {
    pub fn path(&self) -> &Path {
        match self {
            Self::Given(path) | Self::Default(path) => path,
        }
    }
}

/// Where the daemon's user's config file is unless another is given:
/// heighliner/config.toml in `xdg_config_home`, or in `home`'s .config if
/// that isn't absolute, as the XDG Base Directory spec says. None if
/// neither is absolute.
pub fn default_path(xdg_config_home: Option<OsString>, home: Option<OsString>) -> Option<PathBuf> {
    let absolute = |var: Option<OsString>| var.map(PathBuf::from).filter(|path| path.is_absolute());
    let dir = absolute(xdg_config_home).or_else(|| Some(absolute(home)?.join(".config")))?;
    Some(dir.join("heighliner").join(DEFAULT_NAME))
}

/// Where earlier versions kept the config file by default: config.toml in
/// the state directory.
// TODO: remove, with the move in `prepare_default`, once every Node has
// started with a version that moves it, so that only the symlink the move
// leaves, if any, is there.
pub fn old_default(state_dir: &Path) -> PathBuf {
    state_dir.join("config.toml")
}

/// Makes the directory of `path`, the default config file, private to the
/// user as the XDG Base Directory spec asks, if it's missing. Then, unless
/// something is already there, moves the file at `old`, the earlier
/// default, to `path`, or to what `path` links to, leaving a symlink to
/// `path` at `old` so that an earlier version run again still finds it.
/// A symlink at `old` counts as already moved if it leads to `path`; any
/// other symlink there is an error unless something is at `path`. Errors
/// name the path they're about.
pub fn prepare_default(path: &Path, old: &Path) -> io::Result<()> {
    let at = |path: &Path| {
        let path = path.to_owned();
        move |error: io::Error| io::Error::new(error.kind(), format!("{}: {error}", path.display()))
    };
    if let Some(dir) = path.parent() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(at(dir))?;
    }
    let metadata = match fs::symlink_metadata(old) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(at(old)(error)),
    };
    let target = resolve(path).map_err(at(path))?;
    match fs::metadata(&target) {
        Ok(current) => {
            let same = fs::metadata(old)
                .is_ok_and(|old| (old.dev(), old.ino()) == (current.dev(), current.ino()));
            if !same {
                tracing::warn!(
                    old = %old.display(),
                    path = %path.display(),
                    "heighliner no longer reads its config file's earlier default place, which still has something at it; move anything it declares that the config file lacks, such as TVs, then replace it with a symlink to the config file, which earlier versions then use"
                );
            }
            return Ok(());
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(at(&target)(error)),
    }
    if metadata.is_symlink() {
        // The one an earlier move left, now that the file it led to is gone.
        if fs::read_link(old).map_err(at(old))? == path {
            return Ok(());
        }
        return Err(io::Error::other(format!(
            "{} is a symlink; move what it links to to {} by hand",
            old.display(),
            path.display()
        )));
    }
    let mode = metadata.permissions().mode() & 0o7777;
    let text = fs::read(old).map_err(at(old))?;
    match crate::atomic::create(&target, &text, mode) {
        Ok(()) => {}
        // Made since it was looked for.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
        Err(error) => return Err(at(&target)(error)),
    }
    crate::atomic::symlink(path, old).map_err(at(old))?;
    tracing::info!(
        old = %old.display(),
        path = %path.display(),
        "moved the config file from its earlier default place, leaving a symlink to it"
    );
    Ok(())
}

/// What a file the daemon writes anew starts with.
const HEADER: &str = "\
# This Node's heighliner config: the replicas it holds, each keyed by its
# item's ID, and its backups, each keyed by its name. heighliner edits it
# too, keeping comments and order.
";

/// How many symlinks resolving the file's path follows.
const MAX_LINKS: usize = 40;

/// What a config file declares.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Declared {
    pub replicas: BTreeMap<ItemId, Replica>,
    pub backups: BTreeMap<BackupName, Backup>,
    pub tvs: BTreeMap<TvName, Tv>,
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

/// A Backup as the file declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupDeclaration {
    paths: Vec<String>,
    destinations: Vec<String>,
    #[serde(default)]
    excludes: Vec<String>,
    hook: Option<String>,
    schedule: Option<String>,
    keep: Option<Keep>,
}

/// A TV as the file declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TvDeclaration {
    address: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Contents {
    #[serde(default)]
    replicas: BTreeMap<String, Declaration>,
    #[serde(default)]
    backups: BTreeMap<String, BackupDeclaration>,
    #[serde(default)]
    tvs: BTreeMap<String, TvDeclaration>,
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
        let contents: Contents = toml_edit::de::from_str(text)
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
        Ok(declared)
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

    /// Writes `declared` as a new file.
    pub fn create(&self, declared: &Declared) -> Result<(), Error> {
        let edits: Vec<(ItemId, Change)> = declared
            .replicas
            .iter()
            .map(|(item, replica)| (*item, Change::Add(replica.clone())))
            .collect();
        let (text, _) = self.edited(HEADER, &edits, &declared.backups)?;
        self.write(&text)
    }

    /// Writes the file as `text`, its contents as read, with `edits` made
    /// to it, all or none, and returns what it then declares.
    pub fn edit(&self, text: &str, edits: &[(ItemId, Change)]) -> Result<Declared, Error> {
        let (text, declared) = self.edited(text, edits, &BTreeMap::new())?;
        self.write(&text)?;
        Ok(declared)
    }

    /// `text` with `edits` made to it and `backups` added, and what it then
    /// declares.
    fn edited(
        &self,
        text: &str,
        edits: &[(ItemId, Change)],
        backups: &BTreeMap<BackupName, Backup>,
    ) -> Result<(String, Declared), Error> {
        let mut declared = self.parse(text)?;
        let mut doc: DocumentMut =
            text.parse()
                .map_err(|e: toml_edit::TomlError| Error::Invalid {
                    path: self.path.clone(),
                    error: e.to_string().trim_end().to_owned(),
                })?;
        for (item, change) in edits {
            let key = item.to_string();
            match change {
                Change::Add(replica) => {
                    if declared.replicas.contains_key(item) {
                        return Err(Error::Declared(*item));
                    }
                    let mut table = declaration(replica);
                    // In a file with no Replicas yet, comments are at its
                    // end, and stay above the first one, a blank line apart.
                    if replicas(&mut doc).is_empty() {
                        let trailing = doc.trailing().as_str().unwrap_or_default().to_owned();
                        if !trailing.trim().is_empty() {
                            table
                                .decor_mut()
                                .set_prefix(format!("{}\n\n", trailing.trim_end()));
                            doc.set_trailing("");
                        }
                    }
                    replicas(&mut doc).insert(&key, Item::Table(table));
                    declared.replicas.insert(*item, replica.clone());
                }
                Change::Pause(paused) => {
                    let replica = declared
                        .replicas
                        .get_mut(item)
                        .ok_or(Error::Undeclared(*item))?;
                    replica.paused = *paused;
                    let entry = replicas(&mut doc)
                        .get_mut(&key)
                        .and_then(Item::as_table_like_mut)
                        .ok_or(Error::Undeclared(*item))?;
                    // Set in place, keeping any comment on it.
                    match entry.get_mut("paused").and_then(Item::as_value_mut) {
                        Some(existing) => {
                            let decor = existing.decor().clone();
                            *existing = (*paused).into();
                            *existing.decor_mut() = decor;
                        }
                        None if *paused => {
                            entry.insert("paused", value(true));
                        }
                        None => {}
                    }
                }
                Change::Remove => {
                    declared
                        .replicas
                        .remove(item)
                        .ok_or(Error::Undeclared(*item))?;
                    let removed = replicas(&mut doc).remove(&key);
                    if let Some(Item::Table(removed)) = removed {
                        keep_file_comments(&mut doc, &removed);
                    }
                }
            }
        }
        for (name, backup) in backups {
            declared.backups.insert(name.clone(), backup.clone());
            let table = doc.entry("backups").or_insert_with(|| {
                let mut table = Table::new();
                table.set_implicit(true);
                Item::Table(table)
            });
            table
                .as_table_like_mut()
                .expect("the file was read, so backups is a table")
                .insert(name.as_str(), Item::Table(backup_declaration(backup)));
        }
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

/// The `replicas` table, made if missing.
fn replicas(doc: &mut DocumentMut) -> &mut dyn toml_edit::TableLike {
    let replicas = doc.entry("replicas").or_insert_with(|| {
        let mut table = Table::new();
        // Shown only through its entries' headers.
        table.set_implicit(true);
        Item::Table(table)
    });
    replicas
        .as_table_like_mut()
        .expect("the file was read, so replicas is a table")
}

/// Keeps the comments above `removed`, a Replica's table just removed,
/// that are about the file rather than that Replica: those before its last
/// blank line. They go above the next table, or to the file's end.
fn keep_file_comments(doc: &mut DocumentMut, removed: &Table) {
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
    let next = replicas(doc)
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

/// How `backup` is written to the file, leaving out the settings at their
/// defaults.
fn backup_declaration(backup: &Backup) -> Table {
    let strings = |strings: Vec<&str>| value(strings.into_iter().collect::<Array>());
    let mut table = Table::new();
    table.insert(
        "paths",
        strings(backup.paths.iter().map(AbsPath::as_str).collect()),
    );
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
