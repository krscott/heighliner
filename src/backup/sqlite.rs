//! Consistent copies of a Backup's SQLite databases, which its snapshots
//! take in place of the live files: those may be caught halfway through a
//! write, with the database and its write-ahead log out of step.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rusqlite::backup::{Backup, StepResult};
use rusqlite::{Connection, OpenFlags};

use crate::model::AbsPath;

/// How long a copy waits for a database that another connection has locked
/// to write.
const BUSY_TIMEOUT: Duration = Duration::from_secs(60);

/// How many pages a copy takes between checks for being stopped.
const PAGES_PER_STEP: i32 = 4096;

/// The files SQLite keeps beside a database, by the suffix on its name.
const SIDE_FILES: [&str; 3] = ["-wal", "-shm", "-journal"];

/// A Backup's databases, copied into a directory of their own, each at its
/// database's real path under it. The directory is removed, and a copy
/// still being made stopped, when this is dropped.
#[derive(Debug)]
pub struct Staged {
    /// Where the copies are.
    pub dir: PathBuf,
    /// Each copy made, by its path.
    pub copies: Vec<PathBuf>,
    /// The paths where a snapshot may meet the databases: each real path,
    /// and each other path a pattern found one at that isn't a symlink
    /// (which a snapshot takes as a link), whether or not each database was
    /// still there to copy.
    live: BTreeSet<PathBuf>,
    /// Where it couldn't look for databases, and why, which a snapshot may
    /// be missing.
    pub unsearched: Vec<String>,
    stop: Arc<AtomicBool>,
}

impl Staged {
    /// The databases' live files: each database, by each path a snapshot
    /// may meet it at, and its side files.
    fn live_files(&self) -> impl Iterator<Item = String> + '_ {
        self.live.iter().flat_map(|database| {
            let database = database.to_string_lossy();
            std::iter::once(database.to_string()).chain(
                SIDE_FILES
                    .iter()
                    .map(move |side| format!("{database}{side}")),
            )
        })
    }

    /// restic exclude patterns leaving out the databases' live files.
    pub fn excludes(&self) -> Vec<String> {
        // A name that isn't UTF-8 goes unmatched, so its live files are
        // taken too, beside its copy.
        self.live_files().map(|live| escape(&live)).collect()
    }

    /// Whether `path` is one of the databases' live files, which a snapshot
    /// would take, despite [`Self::excludes`], if named as one of its paths.
    pub fn is_live_file(&self, path: &str) -> bool {
        self.live_files().any(|live| live == path)
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Err(error) = remove(&self.dir) {
            tracing::warn!(%error, path = %self.dir.display(), "can't remove a backup's database copies");
        }
    }
}

/// Copies each SQLite database matching `patterns`, with SQLite's online
/// backup, into `dir`, emptied first. A pattern matching nothing, or a
/// database gone by the time it's copied, is passed over; a database is
/// never made where there is none. Where it can't look, it notes in
/// [`Staged::unsearched`].
pub async fn stage(patterns: &[AbsPath], dir: PathBuf) -> Result<Staged, String> {
    let mut staged = Staged {
        dir,
        copies: Vec::new(),
        live: BTreeSet::new(),
        unsearched: Vec::new(),
        stop: Arc::default(),
    };
    let dir = staged.dir.clone();
    let made = remove(&dir).and_then(|()| fs::create_dir_all(&dir));
    made.map_err(|error| format!("can't make {} for database copies: {error}", dir.display()))?;
    let (patterns, stop) = (patterns.to_vec(), staged.stop.clone());
    (staged.copies, staged.live, staged.unsearched) =
        tokio::task::spawn_blocking(move || copy_all(&patterns, &dir, &stop))
            .await
            .map_err(|error| format!("can't copy its databases: {error}"))??;
    Ok(staged)
}

/// What [`copy_all`] gives, for [`Staged`]'s `copies`, `live` and
/// `unsearched`.
type Copied = (Vec<PathBuf>, BTreeSet<PathBuf>, Vec<String>);

/// The copies made into `dir` of the databases matching `patterns`, the
/// paths where a snapshot may meet the databases, and where it couldn't
/// look for them.
fn copy_all(patterns: &[AbsPath], dir: &Path, stop: &AtomicBool) -> Result<Copied, String> {
    let mut unsearched = Vec::new();
    let (databases, live) = find(patterns, &mut unsearched)?;
    let mut copies = Vec::new();
    for database in &databases {
        let relative = database.strip_prefix("/").expect("real paths are absolute");
        let to = dir.join(relative);
        if copy(database, &to, stop)? {
            copies.push(to);
        }
    }
    Ok((copies, live, unsearched))
}

/// The files matching `patterns`, each once, by its real path, leaving out
/// SQLite's side files, which go with their database; and the paths where
/// a snapshot may meet them, as [`Staged`] keeps them. Where it can't
/// look, it notes in `unsearched`.
fn find(
    patterns: &[AbsPath],
    unsearched: &mut Vec<String>,
) -> Result<(Vec<PathBuf>, BTreeSet<PathBuf>), String> {
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    let mut live = BTreeSet::new();
    for pattern in patterns {
        for path in matching(pattern, unsearched)? {
            let looked_up =
                fs::canonicalize(&path).and_then(|real| Ok((real, fs::metadata(&path)?)));
            let (real, metadata) = match looked_up {
                Ok(found) => found,
                // Gone since it was listed, or a dangling link.
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    unsearched.push(format!("can't look at {}: {error}", path.display()));
                    continue;
                }
            };
            let is_side_file = real.file_name().is_some_and(|name| {
                let name = name.to_string_lossy();
                SIDE_FILES.iter().any(|side| name.ends_with(side))
            });
            if !metadata.is_file() || is_side_file {
                continue;
            }
            if seen.insert((metadata.dev(), metadata.ino())) {
                found.push(real.clone());
            }
            // A link a pattern matched is taken as a link, not the database.
            if !fs::symlink_metadata(&path).is_ok_and(|meta| meta.file_type().is_symlink()) {
                live.insert(path);
            }
            live.insert(real);
        }
    }
    Ok((found, live))
}

/// The paths matching `pattern`, a name at a time, so that a directory
/// on the way that can't be looked in is noted in `unsearched`, rather
/// than hiding what may be in it.
fn matching(pattern: &AbsPath, unsearched: &mut Vec<String>) -> Result<Vec<PathBuf>, String> {
    let mut cant = |path: &Path, error: io::Error| {
        unsearched.push(format!(
            "can't look for databases matching {pattern}: {}: {error}",
            path.display()
        ));
    };
    // A symlink loop leads nowhere either.
    let absent = |error: &io::Error| {
        matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
        ) || error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error())
    };
    let mut paths = vec![PathBuf::from("/")];
    for part in pattern.as_str().split('/').filter(|part| !part.is_empty()) {
        let mut next = Vec::new();
        for dir in &paths {
            // As the glob crate reads it: a `]` alone is literal.
            if !part.contains(['*', '?', '[']) {
                let path = dir.join(part);
                match fs::symlink_metadata(&path) {
                    Ok(_) => next.push(path),
                    Err(error) if absent(&error) => {}
                    Err(error) => cant(&path, error),
                }
                continue;
            }
            let names = glob::Pattern::new(part)
                .map_err(|error| format!("{pattern} isn't a pattern: {error}"))?;
            let entries = match fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(error) if absent(&error) => continue,
                Err(error) => {
                    cant(dir, error);
                    continue;
                }
            };
            let mut matched = Vec::new();
            for entry in entries {
                match entry {
                    Ok(entry) => {
                        let name = entry.file_name();
                        if names.matches(&name.to_string_lossy()) {
                            matched.push(dir.join(name));
                        }
                    }
                    Err(error) => {
                        cant(dir, error);
                        break;
                    }
                }
            }
            matched.sort();
            next.extend(matched);
        }
        paths = next;
    }
    Ok(paths)
}

/// Copies the database at `database` to `to`, as it was at one moment,
/// and says whether it did: it doesn't if the database is gone. One read
/// transaction is held for the whole copy, so the copy doesn't start over
/// each time the database's app writes to it.
fn copy(database: &Path, to: &Path, stop: &AtomicBool) -> Result<bool, String> {
    let shown = database.display();
    let gone = || {
        tracing::info!(database = %shown, "a backup's database is gone, so it isn't copied");
        Ok(false)
    };
    // Read-only, so a database deleted since it was found isn't made anew.
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let source = match Connection::open_with_flags(database, flags) {
        Ok(source) => source,
        Err(_)
            if fs::symlink_metadata(database)
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound) =>
        {
            return gone();
        }
        Err(error) => return Err(format!("can't open the database {shown}: {error}")),
    };
    let read = |error: rusqlite::Error| {
        // As when a database in WAL mode, closed, has no -wal and -shm.
        let hint = match error.sqlite_error_code() {
            Some(rusqlite::ErrorCode::ReadOnly | rusqlite::ErrorCode::CannotOpen) => {
                "; heighliner's user needs to be able to write its directory, for its -wal and -shm"
            }
            _ => "",
        };
        format!("can't read the database {shown}: {error}{hint}")
    };
    source.busy_timeout(BUSY_TIMEOUT).map_err(read)?;
    source.execute_batch("BEGIN").map_err(read)?;
    source
        .query_row("SELECT count(*) FROM sqlite_schema", [], |row| {
            row.get::<_, i64>(0)
        })
        .map_err(read)?;
    let write = |error: &dyn std::fmt::Display| format!("can't copy the database {shown}: {error}");
    // A run stopped while this waited for the database writes nothing into
    // the next run's copies.
    if stop.load(Ordering::Relaxed) {
        return Err(write(&"the run was stopped"));
    }
    if let Some(parent) = to.parent() {
        fs::create_dir_all(parent).map_err(|error| write(&error))?;
    }
    let mut copy = Connection::open(to).map_err(|error| write(&error))?;
    {
        let backup = Backup::new(&source, &mut copy).map_err(|error| write(&error))?;
        loop {
            if stop.load(Ordering::Relaxed) {
                return Err(write(&"the run was stopped"));
            }
            match backup.step(PAGES_PER_STEP).map_err(|error| write(&error))? {
                StepResult::Done => break,
                StepResult::More => {}
                _ => return Err(write(&"it is locked")),
            }
        }
    }
    copy.close().map_err(|(_, error)| write(&error))?;
    Ok(true)
}

/// `path` as a restic pattern matching only it.
fn escape(path: &str) -> String {
    let mut escaped = String::with_capacity(path.len());
    for c in path.chars() {
        if matches!(c, '\\' | '*' | '?' | '[' | ']') {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

/// Removes the directory at `dir`, if there is one.
pub(super) fn remove(dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(dir) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

#[cfg(test)]
mod tests;
