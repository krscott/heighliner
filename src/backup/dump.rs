//! Dumps of a Backup's Databases from the local CouchDB, which its
//! snapshots take: CouchDB's own files are private to it, and hold every
//! Database, its replication jobs and its accounts. The README's Backups
//! section gives the dump format and what a dump holds.

use std::collections::HashSet;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use tokio::io::{AsyncWriteExt, BufWriter};

use crate::couchdb::{Client, Error};
use crate::database::{DatabaseId, DatabaseName};

/// What the first line of each dump names its format.
pub const FORMAT: &str = "heighliner-couchdb-dump/1";

/// How many document IDs a page of a Database's changes gives.
const PAGE: usize = 1000;

/// How many documents are read at once, unless their leaves together are
/// more than one response holds.
const BATCH: usize = 100;

/// A Backup's Database dumps, in a directory of their own, which is
/// removed when this is dropped.
#[derive(Debug)]
pub struct Dumps {
    pub dir: PathBuf,
    /// Each dump, by its path, and the Database it holds.
    pub files: Vec<(PathBuf, DatabaseName)>,
}

impl Drop for Dumps {
    fn drop(&mut self) {
        if let Err(error) = super::remove_dir(&self.dir) {
            tracing::warn!(%error, path = %self.dir.display(), "can't remove a backup's database dumps");
        }
    }
}

/// Dumps each of `databases`, by its local name and the Database it must
/// hold, from `couchdb` into `dir`, removed first. It fails if any can't
/// be dumped whole, or its name doesn't hold that Database, in one instance
/// of it, from before its dump to after.
pub async fn stage(
    couchdb: &Client,
    databases: &[(DatabaseName, DatabaseId)],
    dir: PathBuf,
) -> Result<Dumps, String> {
    super::remove_dir(&dir).map_err(|error| format!("can't clear {}: {error}", dir.display()))?;
    let mut dumps = Dumps {
        dir,
        files: Vec::new(),
    };
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dumps.dir)
        .map_err(|error| format!("can't make {}: {error}", dumps.dir.display()))?;
    for (name, id) in databases {
        let path = dumps.dir.join(format!("{name}.ndjson"));
        dump(couchdb, name, *id, &path)
            .await
            .map_err(|error| format!("can't dump the database {name}: {error}"))?;
        dumps.files.push((path, name.clone()));
    }
    Ok(dumps)
}

/// Dumps Database `id`, held by local name `name`, to `path`.
async fn dump(
    couchdb: &Client,
    name: &DatabaseName,
    id: DatabaseId,
    path: &Path,
) -> Result<(), String> {
    let error = |error: Error| error.to_string();
    let holds = || async {
        match couchdb.holds(name, id).await.map_err(error)? {
            true => Ok(()),
            false => Err(format!(
                "the local CouchDB has no database {name} marked as holding Database {id}; the daemon's log says why it couldn't place it"
            )),
        }
    };
    // Read first, so that if it holds the Database when that's checked,
    // and the instance is the same after, it held it all along.
    let instance = couchdb.instance(name).await.map_err(error)?;
    holds().await?;
    let made_again = || {
        format!("the local CouchDB database {name} was deleted or made again while it was dumped")
    };
    let instance = instance.ok_or_else(made_again)?;
    let revs_limit = couchdb.revs_limit(name).await.map_err(error)?;
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .await
        .map_err(|error| format!("can't write {}: {error}", path.display()))?;
    let mut out = Out {
        file: BufWriter::new(file),
        path,
    };
    let header = serde_json::json!({
        "format": FORMAT,
        "database": id.to_string(),
        "name": name.as_str(),
        "revs_limit": revs_limit,
    });
    out.line(header.to_string().as_bytes()).await?;
    let mut revisions: u64 = 0;
    let mut seen = HashSet::new();
    let mut since = None;
    loop {
        let page = couchdb
            .changes(name, since.as_ref(), PAGE)
            .await
            .map_err(error)?;
        // One changed again since it was read keeps the state it was read in.
        let ids: Vec<String> = page
            .ids
            .into_iter()
            .filter(|id| seen.insert(id.clone()))
            .collect();
        let mut batches: Vec<&[String]> = ids.chunks(BATCH).rev().collect();
        while let Some(batch) = batches.pop() {
            let leaves = match couchdb.leaves(name, batch).await {
                Ok(leaves) => leaves,
                Err(Error::TooLarge) if batch.len() > 1 => {
                    let (first, rest) = batch.split_at(batch.len() / 2);
                    batches.extend([rest, first]);
                    continue;
                }
                Err(Error::TooLarge) => {
                    return Err(format!(
                        "the document {:?}, with its attachments, is too large to read: {}",
                        batch[0],
                        Error::TooLarge
                    ));
                }
                Err(e) => return Err(error(e)),
            };
            for leaf in leaves {
                let leaf = leaf.get();
                // JSON has line breaks only between tokens, where a space does.
                if leaf.contains(['\n', '\r']) {
                    out.line(leaf.replace(['\n', '\r'], " ").as_bytes()).await?;
                } else {
                    out.line(leaf.as_bytes()).await?;
                }
                revisions += 1;
            }
        }
        match page.next {
            Some(next) => since = Some(next),
            None => break,
        }
    }
    let end = serde_json::json!({"end": true, "revisions": revisions});
    out.line(end.to_string().as_bytes()).await?;
    out.file
        .flush()
        .await
        .map_err(|error| format!("can't write {}: {error}", path.display()))?;
    holds().await?;
    // Made again meanwhile, it may hold other documents, though its mark
    // is the same, and a read of the documents may have missed them.
    if couchdb.instance(name).await.map_err(error)? != Some(instance) {
        return Err(made_again());
    }
    Ok(())
}

/// A dump being written.
struct Out<'a> {
    file: BufWriter<tokio::fs::File>,
    path: &'a Path,
}

impl Out<'_> {
    async fn line(&mut self, line: &[u8]) -> Result<(), String> {
        let write = async {
            self.file.write_all(line).await?;
            self.file.write_all(b"\n").await
        };
        write
            .await
            .map_err(|error| format!("can't write {}: {error}", self.path.display()))
    }
}

#[cfg(test)]
mod tests;
