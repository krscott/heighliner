//! Loads a dump into a new database of the local CouchDB, for inspection.
//! Its name is one no Database can be declared under, so the daemon never
//! places, replicates or backs it up, and only CouchDB's administrators
//! can read it.

use std::collections::BTreeMap;
use std::io::{BufReader, Seek};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use hyper::Method;
use serde::Deserialize;
use serde_json::json;

use super::{Header, Reader, Revision, object};
use crate::couchdb::Client;
use crate::hlc::Timestamp;
use crate::http::percent_encode;

/// The most a request to load revisions holds, unless one revision is more.
const BATCH_BYTES: usize = 16 * 1024 * 1024;
const BATCH: usize = 1000;

/// What [`restore`] loaded, and the new database it loaded it into.
pub struct Restored {
    pub header: Header,
    pub revisions: u64,
    pub target: String,
}

/// A new database name, which `$` keeps from being a Database's local name.
fn target() -> String {
    let at = Timestamp::now().to_string().to_lowercase().replace(':', "");
    let mut random = [0; 4];
    openssl::rand::rand_bytes(&mut random).expect("OpenSSL has randomness");
    let random: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("heighliner-restore${at}-{random}")
}

/// Database `target`'s URL in the local CouchDB.
pub fn url(target: &str) -> String {
    format!(
        "http://{}/{}",
        crate::couchdb::LOCAL,
        percent_encode(target)
    )
}

/// Loads the dump at `path` into a new database, with a name no Database
/// can be declared under. It reads the whole dump before making it. Its
/// errors say whether the database was made, holding only part of the dump.
pub async fn restore(couchdb: &Client, path: &Path) -> Result<Restored, String> {
    restore_into(couchdb, path, target()).await
}

/// [`restore`] into the new database `target`, failing if it exists.
pub(super) async fn restore_into(
    couchdb: &Client,
    path: &Path,
    target: String,
) -> Result<Restored, String> {
    // Without a writer, opening a FIFO would wait for one.
    let nonblocking = rustix::fs::OFlags::NONBLOCK.bits() as i32;
    let mut file = (std::fs::OpenOptions::new().read(true))
        .custom_flags(nonblocking)
        .open(path)
        .map_err(|error| format!("can't read it: {error}"))?;
    let metadata = file
        .metadata()
        .map_err(|error| format!("can't read it: {error}"))?;
    if !metadata.is_file() {
        return Err("it must be a regular file, which is read more than once".into());
    }
    let mut reader = Reader::new(BufReader::new(&file))?;
    let revisions = reader.by_ref().try_fold(0, |n, r| r.map(|_| n + 1))?;
    let header = reader.header;
    let target = target.as_str();
    let db = format!("/{}", percent_encode(target));
    let error = |error: crate::couchdb::Error| error.to_string();
    match couchdb.create_database(target).await.map_err(error)? {
        true => {}
        false => return Err(format!("the local CouchDB already has a database {target}")),
    }
    let partial = |error: String| {
        format!(
            "{error}. The new database {} holds only part of the dump, if any: read what it holds or delete it, as the README's Restoring a Database says",
            url(target)
        )
    };
    let admins = json!({"names": [], "roles": ["_admin"]});
    let security = json!({"admins": admins, "members": admins}).to_string();
    let limit = header.revs_limit.to_string();
    for (path, body) in [("_security", security), ("_revs_limit", limit)] {
        let path = format!("{db}/{path}");
        couchdb
            .send(Method::PUT, &path, body)
            .await
            .map_err(|e| partial(error(e)))?;
    }
    // Design documents go last, so their validation can't refuse the others.
    let mut refused = Refused::default();
    let mut loaded = 0;
    for design in [false, true] {
        file.rewind()
            .map_err(|error| partial(format!("can't read it: {error}")))?;
        let mut again = Reader::new(BufReader::new(&file)).map_err(partial)?;
        if again.header != header {
            return Err(partial("it changed while it was restored".into()));
        }
        let mut batch = Batch::default();
        for (line, revision) in (2..).zip(again.by_ref()) {
            let revision = revision.map_err(partial)?;
            let Some(Revision { _id, _rev, .. }) = object(revision.get()) else {
                return Err(partial(format!("line {line} isn't a document revision")));
            };
            if _id.starts_with("_design/") != design {
                continue;
            }
            let full = batch.body.len() + revision.get().len() > BATCH_BYTES;
            if batch.count > 0 && (full || batch.count == BATCH) {
                let batch = std::mem::take(&mut batch);
                load(couchdb, &db, batch, &mut refused)
                    .await
                    .map_err(partial)?;
            }
            let start = match batch.count {
                0 => r#"{"new_edits":false,"docs":["#,
                _ => ",",
            };
            batch.body.push_str(start);
            batch.body.push_str(revision.get());
            batch.lines.entry((_id, _rev)).or_insert(line);
            batch.count += 1;
            loaded += 1;
        }
        load(couchdb, &db, batch, &mut refused)
            .await
            .map_err(partial)?;
    }
    if loaded != revisions {
        return Err(partial("it changed while it was restored".into()));
    }
    if let Some((line, why)) = refused.first {
        return Err(partial(format!(
            "the local CouchDB didn't take {} of its {revisions} revisions, the first on line {line}: {why}",
            refused.count
        )));
    }
    Ok(Restored {
        header,
        revisions,
        target: target.to_owned(),
    })
}

/// Revisions to load at once: the request so far, and each revision's
/// first line, by document ID and revision.
#[derive(Default)]
struct Batch {
    body: String,
    lines: BTreeMap<(String, String), u64>,
    count: usize,
}

/// The revisions the local CouchDB didn't take, and the first's line and why.
#[derive(Default)]
struct Refused {
    count: usize,
    first: Option<(u64, String)>,
}

/// Loads `batch` into database `db`, and adds to `refused` each revision
/// that CouchDB refused or that it doesn't have after.
async fn load(
    couchdb: &Client,
    db: &str,
    batch: Batch,
    refused: &mut Refused,
) -> Result<(), String> {
    #[derive(Deserialize)]
    struct Saved {
        id: String,
        rev: String,
        error: Option<String>,
    }
    #[derive(Deserialize)]
    struct Missing {
        missing: Vec<String>,
    }
    let Batch {
        mut body, lines, ..
    } = batch;
    let (Some(first), Some(last)) = (lines.values().min(), lines.values().max()) else {
        return Ok(());
    };
    let error =
        |error: crate::couchdb::Error| format!("can't load lines {first} to {last}: {error}");
    let invalid = || error(crate::couchdb::Error::InvalidResponse);
    body.push_str("]}");
    let path = format!("{db}/_bulk_docs");
    let saved = couchdb
        .send(Method::POST, &path, body)
        .await
        .map_err(error)?;
    // With new_edits false, CouchDB lists only what it refused.
    let saved: Vec<Saved> = serde_json::from_slice(&saved).map_err(|_| invalid())?;
    let mut failed = BTreeMap::new();
    for Saved { id, rev, error } in saved {
        // Its reason may quote the documents, and isn't shown.
        let code =
            |e: &String| !e.is_empty() && e.bytes().all(|b| b.is_ascii_lowercase() || b == b'_');
        failed.insert(
            (id, rev),
            error.filter(code).unwrap_or_else(|| "refused".into()),
        );
    }
    // So that success means it holds every revision, whatever it listed.
    let mut revs: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (id, rev) in lines.keys() {
        revs.entry(id).or_default().push(rev);
    }
    let path = format!("{db}/_revs_diff");
    let diff = couchdb
        .send(Method::POST, &path, json!(revs).to_string())
        .await
        .map_err(error)?;
    let diff: BTreeMap<String, Missing> = serde_json::from_slice(&diff).map_err(|_| invalid())?;
    for (id, missing) in diff {
        for rev in missing.missing {
            let missing = || "it's missing after loading".to_owned();
            failed.entry((id.clone(), rev)).or_insert_with(missing);
        }
    }
    for (key, why) in failed {
        let line = *lines.get(&key).ok_or_else(invalid)?;
        refused.count += 1;
        if refused
            .first
            .as_ref()
            .is_none_or(|(first, _)| line < *first)
        {
            refused.first = Some((line, why));
        }
    }
    Ok(())
}
