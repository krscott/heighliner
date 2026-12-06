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
/// database's path under it. The directory is removed, and a copy still
/// being made stopped, when this is dropped.
#[derive(Debug)]
pub struct Staged {
    /// Where the copies are.
    pub dir: PathBuf,
    /// The databases matched, whether or not each was still there to copy.
    pub databases: Vec<PathBuf>,
    stop: Arc<AtomicBool>,
}

impl Staged {
    /// restic exclude patterns leaving out the databases' live files.
    pub fn excludes(&self) -> Vec<String> {
        self.databases
            .iter()
            .flat_map(|database| {
                // A name that isn't UTF-8 goes unmatched, so its live files
                // are taken too, beside its copy.
                let database = escape(&database.to_string_lossy());
                std::iter::once(database.clone()).chain(
                    SIDE_FILES
                        .iter()
                        .map(move |side| format!("{database}{side}")),
                )
            })
            .collect()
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
/// never made where there is none.
pub async fn stage(patterns: &[AbsPath], dir: PathBuf) -> Result<Staged, String> {
    let mut staged = Staged {
        dir,
        databases: Vec::new(),
        stop: Arc::default(),
    };
    let dir = staged.dir.clone();
    let made = remove(&dir).and_then(|()| fs::create_dir_all(&dir));
    made.map_err(|error| format!("can't make {} for database copies: {error}", dir.display()))?;
    let (patterns, stop) = (patterns.to_vec(), staged.stop.clone());
    staged.databases = tokio::task::spawn_blocking(move || copy_all(&patterns, &dir, &stop))
        .await
        .map_err(|error| format!("can't copy its databases: {error}"))??;
    Ok(staged)
}

fn copy_all(patterns: &[AbsPath], dir: &Path, stop: &AtomicBool) -> Result<Vec<PathBuf>, String> {
    let databases = find(patterns)?;
    for database in &databases {
        let relative = database.strip_prefix("/").expect("patterns are absolute");
        copy(database, &dir.join(relative), stop)?;
    }
    Ok(databases)
}

/// The files matching `patterns`, each once, leaving out symlinks, which
/// would copy a database twice or one from elsewhere, and SQLite's side
/// files, which go with their database.
fn find(patterns: &[AbsPath]) -> Result<Vec<PathBuf>, String> {
    let options = glob::MatchOptions {
        require_literal_separator: true,
        ..glob::MatchOptions::new()
    };
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    for pattern in patterns {
        let paths = glob::glob_with(pattern.as_str(), options)
            .map_err(|error| format!("{pattern} isn't a pattern: {error}"))?;
        for path in paths {
            let path = path
                .map_err(|error| format!("can't look for databases matching {pattern}: {error}"))?;
            let is_side_file = path.file_name().is_some_and(|name| {
                let name = name.to_string_lossy();
                SIDE_FILES.iter().any(|side| name.ends_with(side))
            });
            // Gone since it was listed, it is passed over.
            let Ok(metadata) = fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.is_file() && !is_side_file && seen.insert((metadata.dev(), metadata.ino()))
            {
                found.push(path);
            }
        }
    }
    Ok(found)
}

/// Copies the database at `database` to `to`, as it was at one moment,
/// unless it's gone. One read transaction is held for the whole copy, so
/// the copy doesn't start over each time the database's app writes to it.
fn copy(database: &Path, to: &Path, stop: &AtomicBool) -> Result<(), String> {
    let shown = database.display();
    let gone = || {
        tracing::info!(database = %shown, "a backup's database is gone, so it isn't copied");
        Ok(())
    };
    let source_metadata = match fs::metadata(database) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return gone(),
        Err(error) => return Err(format!("can't open the database {shown}: {error}")),
    };
    // Read-only, so a database deleted since it was found isn't made anew.
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let source = match Connection::open_with_flags(database, flags) {
        Ok(source) => source,
        Err(_) if !database.exists() => return gone(),
        Err(error) => return Err(format!("can't open the database {shown}: {error}")),
    };
    let read = |error: rusqlite::Error| format!("can't read the database {shown}: {error}");
    source.busy_timeout(BUSY_TIMEOUT).map_err(read)?;
    source.execute_batch("BEGIN").map_err(read)?;
    source
        .query_row("SELECT count(*) FROM sqlite_schema", [], |row| {
            row.get::<_, i64>(0)
        })
        .map_err(read)?;
    let write = |error: &dyn std::fmt::Display| format!("can't copy the database {shown}: {error}");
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
    // Restored, it is as private as the database was.
    let mode = source_metadata.permissions();
    fs::set_permissions(to, mode).map_err(|error| write(&error))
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
fn remove(dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(dir) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

#[cfg(test)]
mod tests;
