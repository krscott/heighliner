//! Dumps of a Backup's Databases from the local CouchDB, which its
//! snapshots take: CouchDB's own files are private to it, and hold every
//! Database, its replication jobs and its accounts. A [`Reader`] checks a
//! dump as it reads it back. The README's Backups section gives the dump
//! format and what a dump holds.

use std::collections::HashSet;
use std::io::{BufRead, Read};
use std::num::NonZeroU64;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::value::RawValue;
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

/// The longest line a dump has. The writer's are no longer than one
/// response from CouchDB, and dumps already taken have to stay readable, so
/// this is never made shorter.
const LINE: usize = 64 * 1024 * 1024;
const _: () = assert!(crate::http::MAX_BODY <= LINE);

/// What a dump's first line says, after its format.
#[derive(Debug, PartialEq, Deserialize)]
pub struct Header {
    /// The Database dumped.
    pub database: DatabaseId,
    /// The local name it was dumped from.
    pub name: DatabaseName,
    /// The Database's `_revs_limit`.
    pub revs_limit: NonZeroU64,
}

/// What every revision in a dump has, as `_bulk_get?revs=true` gives it.
#[derive(Deserialize)]
struct Revision<'a> {
    _id: String,
    _rev: String,
    /// Its history, which must end in it.
    #[serde(borrow, rename = "_revisions")]
    history: &'a RawValue,
}

/// A revision's history, newest first. CouchDB's generations have no
/// upper bound, so `start` is compared as written.
#[derive(Deserialize)]
struct History<'a> {
    #[serde(borrow)]
    start: &'a RawValue,
    ids: Newest,
}

/// The newest of a history's IDs. The others are checked one at a time,
/// and not kept: a history may hold many.
struct Newest(String);

impl<'de> Deserialize<'de> for Newest {
    fn deserialize<D: serde::Deserializer<'de>>(ids: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Newest;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a list of revision IDs")
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut ids: A,
            ) -> Result<Newest, A::Error> {
                let newest = (ids.next_element()?)
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                while ids.next_element::<String>()?.is_some() {}
                Ok(Newest(newest))
            }
        }
        ids.deserialize_seq(Visitor)
    }
}

impl Revision<'_> {
    /// Whether its history ends in it. Given one that ends in another
    /// revision, CouchDB saves that one instead, and says nothing.
    fn whole(&self) -> bool {
        object::<History>(self.history.get())
            .is_some_and(|History { start, ids }| self._rev == format!("{}-{}", start.get(), ids.0))
    }
}

/// A dump's last line. A revision always has an `_id`, so isn't one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct End {
    end: bool,
    revisions: u64,
}

/// Reads a dump's revisions, each as the raw JSON it holds, after its
/// header. It fails at the first line that isn't as the format says, or if
/// the dump was cut short, its end doesn't count the revisions before it,
/// or anything follows its end. Its errors name lines, never what one
/// holds. A line at a time is held, at most 64 MiB long.
pub struct Reader<R> {
    pub header: Header,
    input: R,
    revisions: u64,
    done: bool,
}

impl<R: BufRead> Reader<R> {
    /// Reads `input`'s header.
    pub fn new(mut input: R) -> Result<Self, String> {
        let line = read_line(&mut input, 1)?.ok_or("it's empty")?;
        let header = header(&line).map_err(|error| format!("line 1 {error}"))?;
        Ok(Self {
            header,
            input,
            revisions: 0,
            done: false,
        })
    }

    /// The next revision, or none once the end is read.
    fn revision(&mut self) -> Result<Option<Box<RawValue>>, String> {
        // After the header and each revision so far.
        let number = self.revisions + 2;
        let line = read_line(&mut self.input, number)?.ok_or_else(|| {
            format!("it was cut short: line {number} should be a revision or its end")
        })?;
        if let Some(End {
            end: true,
            revisions,
        }) = object(&line)
        {
            if revisions != self.revisions {
                return Err(format!(
                    "its end counts {revisions} revisions, but {} come before it",
                    self.revisions
                ));
            }
            let rest = (self.input.fill_buf())
                .map_err(|error| format!("can't read line {}: {error}", number + 1))?;
            if !rest.is_empty() {
                return Err(format!("line {} follows its end", number + 1));
            }
            return Ok(None);
        }
        let revision =
            RawValue::from_string(line).map_err(|_| format!("line {number} isn't JSON"))?;
        if !object::<Revision>(revision.get()).is_some_and(|r| r.whole()) {
            return Err(format!("line {number} isn't a document revision"));
        }
        self.revisions += 1;
        Ok(Some(revision))
    }
}

impl<R: BufRead> Iterator for Reader<R> {
    type Item = Result<Box<RawValue>, String>;

    /// The next revision, or after the end or an error, none.
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let revision = self.revision().transpose();
        self.done = !matches!(revision, Some(Ok(_)));
        revision
    }
}

/// Line `number` of `input`, without its line break, or none at its end.
fn read_line(input: &mut impl BufRead, number: u64) -> Result<Option<String>, String> {
    let mut line = Vec::new();
    // As much as a line holds, and its line break.
    (input.by_ref().take(LINE as u64 + 1))
        .read_until(b'\n', &mut line)
        .map_err(|error| format!("can't read line {number}: {error}"))?;
    match line.pop() {
        None => Ok(None),
        Some(b'\n') => String::from_utf8(line)
            .map(Some)
            .map_err(|_| format!("line {number} isn't JSON")),
        Some(_) if line.len() == LINE => Err(format!(
            "line {number} is over {} MiB, longer than a dump's lines",
            LINE / 1024 / 1024
        )),
        Some(_) => Err(format!("it was cut short in line {number}")),
    }
}

/// `T`, if `json` is an object that holds one: serde would also take an
/// array of its fields' values.
fn object<'a, T: Deserialize<'a>>(json: &'a str) -> Option<T> {
    match json.trim_start().starts_with('{') {
        true => serde_json::from_str(json).ok(),
        false => None,
    }
}

/// The header a dump's first line, `line`, holds. Its errors don't say
/// what the line holds, which may be anything.
fn header(line: &str) -> Result<Header, String> {
    #[derive(Deserialize)]
    struct Format {
        format: String,
    }
    match object(line) {
        Some(Format { format }) if format == FORMAT => {}
        Some(_) => {
            return Err(format!(
                "is in a format other than {FORMAT}, which this version can't read"
            ));
        }
        None => return Err(format!("isn't a {FORMAT} header")),
    }
    object(line).ok_or_else(|| {
        "doesn't give the Database's UUID, a valid local name and a positive revs_limit".to_owned()
    })
}

pub mod restore;
#[cfg(test)]
mod tests;
