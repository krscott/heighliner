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
/// to write: well under how often runs are checked, so that a stopped run's
/// wait ends before the next run of its Backup can start.
const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

/// How many pages a copy takes between checks for being stopped.
const PAGES_PER_STEP: i32 = 4096;

/// The files SQLite keeps beside a database, by the suffix on its name.
const SIDE_FILES: [&str; 3] = ["-wal", "-shm", "-journal"];

/// A Backup's databases, copied into a directory of their own, each at its
/// database's real path under it. The directory is removed when this is
/// dropped.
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
    /// The databases it couldn't read, and where it couldn't look for
    /// them, each with why: what the snapshots are missing.
    pub unread: Vec<String>,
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
        if let Err(error) = remove(&self.dir) {
            tracing::warn!(%error, path = %self.dir.display(), "can't remove a backup's database copies");
        }
    }
}

/// Copies each SQLite database matching `patterns`, with SQLite's online
/// backup, into `dir`, removed first and made again only by a copy. A
/// pattern matching nothing, or a database gone by the time it's copied,
/// is passed over; a database is never made where there is none. A
/// database it can't read, or where it can't look, it notes in
/// [`Staged::unread`].
pub async fn stage(patterns: &[AbsPath], dir: PathBuf) -> Result<Staged, String> {
    /// Stops the copying when dropped, as when its run is.
    struct Stop(Arc<AtomicBool>);
    impl Drop for Stop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let stop = Stop(Arc::default());
    let (patterns, stopped) = (patterns.to_vec(), stop.0.clone());
    // All on one thread, so the copies are removed, if they are, only once
    // they're no longer being made.
    tokio::task::spawn_blocking(move || {
        let mut staged = Staged {
            dir,
            copies: Vec::new(),
            live: BTreeSet::new(),
            unread: Vec::new(),
        };
        let dir = &staged.dir;
        remove(dir).map_err(|error| format!("can't clear {}: {error}", dir.display()))?;
        copy_all(&patterns, &mut staged, &stopped)?;
        Ok(staged)
    })
    .await
    .map_err(|error| format!("can't copy its databases: {error}"))?
}

/// Copies the databases matching `patterns` into `staged`.
fn copy_all(patterns: &[AbsPath], staged: &mut Staged, stop: &AtomicBool) -> Result<(), String> {
    for database in find(patterns, staged)? {
        let relative = database.strip_prefix("/").expect("real paths are absolute");
        let to = staged.dir.join(relative);
        match copy(&database, &to, stop)? {
            Copied::Made => staged.copies.push(to),
            Copied::Gone => {}
            Copied::Unread(why) => staged.unread.push(why),
        }
    }
    Ok(())
}

/// The files matching `patterns`, each once, by its real path, leaving out
/// SQLite's side files, which go with their database; and the paths where
/// a snapshot may meet them, kept in `staged`'s `live`. Where it can't
/// look, it notes in `staged`'s `unread`.
fn find(patterns: &[AbsPath], staged: &mut Staged) -> Result<Vec<PathBuf>, String> {
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    let (live, unread) = (&mut staged.live, &mut staged.unread);
    for pattern in patterns {
        for path in matching(pattern, unread)? {
            let looked_up =
                fs::canonicalize(&path).and_then(|real| Ok((fs::metadata(&real)?, real)));
            let (metadata, real) = match looked_up {
                Ok(found) => found,
                // Gone since it was listed, or a dangling link.
                Err(error) if absent(&error) => continue,
                Err(error) => {
                    unread.push(format!("can't look at {}: {error}", path.display()));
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
    Ok(found)
}

/// The paths matching `pattern`, a name at a time, so that a directory
/// on the way that can't be looked in is noted in `unread`, rather than
/// hiding what may be in it.
fn matching(pattern: &AbsPath, unread: &mut Vec<String>) -> Result<Vec<PathBuf>, String> {
    let names = names(pattern.as_str()).map_err(|why| format!("{pattern} {why}"))?;
    let mut cant = |path: &Path, error: io::Error| {
        unread.push(format!(
            "can't look for databases matching {pattern}: {}: {error}",
            path.display()
        ));
    };
    let mut paths = vec![PathBuf::from("/")];
    for name in &names {
        let mut next = Vec::new();
        for dir in &paths {
            let names = match name {
                Name::Literal(name) => {
                    let path = dir.join(name);
                    match fs::symlink_metadata(&path) {
                        Ok(_) => next.push(path),
                        Err(error) if absent(&error) => {}
                        Err(error) => cant(&path, error),
                    }
                    continue;
                }
                Name::Matching(names) => names,
            };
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

/// A name in a `sqlite` pattern.
pub(super) enum Name<'a> {
    Literal(&'a str),
    Matching(glob::Pattern),
}

/// The names in `pattern`, which is matched a name at a time.
pub(super) fn names(pattern: &str) -> Result<Vec<Name<'_>>, String> {
    fn name(name: &str) -> Result<Name<'_>, String> {
        if name.contains("**") {
            return Err(
                "has **, which isn't supported; give a pattern for each level of directories"
                    .to_owned(),
            );
        }
        // As the glob crate reads it: a `]` alone is literal.
        if !name.contains(['*', '?', '[']) {
            return Ok(Name::Literal(name));
        }
        glob::Pattern::new(name)
            .map(Name::Matching)
            .map_err(|error| format!("isn't a pattern: {error}"))
    }
    pattern
        .split('/')
        .filter(|part| !part.is_empty())
        .map(name)
        .collect()
}

/// Whether `error` says there's nothing at a path: a symlink loop leads
/// nowhere either.
fn absent(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    ) || error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error())
}

/// What [`copy`] did with a database.
#[derive(Debug, PartialEq)]
enum Copied {
    Made,
    /// It's gone, as since it was found.
    Gone,
    /// It can't be read, as restic lists a file it can't read: why.
    Unread(String),
}

/// Copies the database at `database` to `to`, as it was at one moment.
/// One read transaction is held for the whole copy, so the copy doesn't
/// start over each time the database's app writes to it.
fn copy(database: &Path, to: &Path, stop: &AtomicBool) -> Result<Copied, String> {
    let shown = database.display();
    let write = |error: &dyn std::fmt::Display| format!("can't copy the database {shown}: {error}");
    // A stopped run starts no wait for a database, which might outlast the
    // start of the next run.
    if stop.load(Ordering::Relaxed) {
        return Err(write(&"the run was stopped"));
    }
    // Read-only, so a database deleted since it was found isn't made anew.
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let source = match Connection::open_with_flags(database, flags) {
        Ok(source) => source,
        Err(_) if fs::symlink_metadata(database).is_err_and(|error| absent(&error)) => {
            tracing::info!(database = %shown, "a backup's database is gone, so it isn't copied");
            return Ok(Copied::Gone);
        }
        Err(error) => {
            // Asked without opening the file: closing it would release
            // the locks SQLite holds on it, as for another Backup's copy.
            let readable = rustix::fs::access(database, rustix::fs::Access::READ_OK);
            if let Err(denied @ rustix::io::Errno::ACCESS) = readable {
                let why = io::Error::from(denied);
                return Ok(Copied::Unread(format!(
                    "can't read the database {shown}: {why}"
                )));
            }
            return Err(format!("can't open the database {shown}: {error}"));
        }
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
    Ok(Copied::Made)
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
