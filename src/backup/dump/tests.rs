use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use hyper::Method;
use serde_json::{Value, json};

use super::*;
use crate::couchdb::test_instance::CouchDb;

const NOTES: &str = "dd7d9254-577f-44a8-a71c-2b25ec016a71";
const OTHER: &str = "0f8fad5b-d9cb-469f-a165-70867728950e";

fn name(name: &str) -> DatabaseName {
    DatabaseName::new(name).unwrap()
}

fn id(id: &str) -> DatabaseId {
    id.parse().unwrap()
}

/// Places Database `id` under `local`, as the daemon does.
async fn place(couch: &CouchDb, local: &str, id: DatabaseId) {
    couch.client.claim(&name(local), id).await.unwrap().unwrap();
}

/// A dump's header, its leaves, and its end.
fn read(path: &Path) -> (Value, Vec<String>, Value) {
    let text = std::fs::read_to_string(path).unwrap();
    let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
    assert!(text.ends_with('\n'));
    let end = serde_json::from_str(&lines.pop().unwrap()).unwrap();
    let header = serde_json::from_str(&lines.remove(0)).unwrap();
    (header, lines, end)
}

/// Every leaf of each of `ids` in `db`, as CouchDB gives them.
async fn leaves(couch: &CouchDb, db: &str, ids: &[&str]) -> Vec<Value> {
    let docs: Vec<Value> = ids.iter().map(|id| json!({"id": id})).collect();
    let path = format!("/{db}/_bulk_get?revs=true&attachments=true");
    let got = couch
        .send(Method::POST, &path, &json!({"docs": docs}).to_string())
        .await;
    let mut leaves: Vec<Value> = got["results"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|result| result["docs"].as_array().unwrap())
        .map(|doc| doc["ok"].clone())
        .collect();
    leaves.sort_by_key(|leaf| (leaf["_id"].to_string(), leaf["_rev"].to_string()));
    leaves
}

/// Loads dumped `lines` into a new database `db`, as a restore would.
async fn restore(couch: &CouchDb, header: &Value, lines: &[String], db: &str) {
    couch.send(Method::PUT, &format!("/{db}"), "").await;
    let limit = header["revs_limit"].to_string();
    couch
        .send(Method::PUT, &format!("/{db}/_revs_limit"), &limit)
        .await;
    // Joined as text, so that numbers aren't rounded on the way.
    let body = format!(r#"{{"new_edits":false,"docs":[{}]}}"#, lines.join(","));
    let saved = couch
        .send(Method::POST, &format!("/{db}/_bulk_docs"), &body)
        .await;
    assert_eq!(saved, json!([]), "every leaf is taken back");
}

fn ids(lines: &[String]) -> Vec<String> {
    let mut ids: Vec<String> = lines
        .iter()
        .map(|line| {
            let leaf: Value = serde_json::from_str(line).unwrap();
            leaf["_id"].as_str().unwrap().to_owned()
        })
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn dumps_every_leaf_as_bulk_docs_takes_it_back() {
    let couch = CouchDb::start().await;
    place(&couch, "notes", id(NOTES)).await;
    let send = |method, path: &str, body: Value| {
        let (couch, path) = (&couch, format!("/notes/{path}"));
        let body = match body {
            Value::Null => String::new(),
            body => body.to_string(),
        };
        async move { couch.send(method, &path, &body).await }
    };
    // Two conflicting leaves, then one of them deleted.
    let conflict = json!({"new_edits": false, "docs": [
        {"_id": "c", "_rev": "1-aaa", "v": 1},
        {"_id": "c", "_rev": "1-bbb", "v": 2},
    ]});
    send(Method::POST, "_bulk_docs", conflict).await;
    send(Method::DELETE, "c?rev=1-aaa", Value::Null).await;
    let gone = send(Method::PUT, "gone", json!({"x": 1})).await;
    let rev = gone["rev"].as_str().unwrap();
    send(Method::DELETE, &format!("gone?rev={rev}"), Value::Null).await;
    let view = json!({"views": {"all": {"map": "function (doc) { emit(doc._id); }"}}});
    send(Method::PUT, "_design/app", view).await;
    let bytes: Vec<u8> = (0..=255).collect();
    // CouchDB keeps text compressed, and binary as it is.
    let text = "compressible ".repeat(100);
    let attached = json!({"_attachments": {
        "f.bin": {
            "content_type": "application/octet-stream",
            "data": openssl::base64::encode_block(&bytes),
        },
        "f.txt": {
            "content_type": "text/plain",
            "data": openssl::base64::encode_block(text.as_bytes()),
        },
    }});
    send(Method::PUT, "att", attached).await;
    send(Method::PUT, "lines", json!({"text": "a\nb\r\n"})).await;
    send(Method::PUT, "_local/checkpoint", json!({"seq": 1})).await;
    // A number JSON can carry but a double can't.
    let big = r#"{"n":12345678901234567890123}"#;
    couch.send(Method::PUT, "/notes/big", big).await;

    let dir = tempfile::tempdir().unwrap();
    let dumps = stage(
        &couch.client,
        &[(name("notes"), id(NOTES))],
        dir.path().join("dumps"),
    )
    .await
    .unwrap();
    let path = dir.path().join("dumps/notes.ndjson");
    assert_eq!(dumps.files, [(path.clone(), name("notes"))]);
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!((mode(&dumps.dir), mode(&path)), (0o700, 0o600));

    let (header, lines, end) = read(&path);
    assert_eq!(
        header,
        json!({"format": FORMAT, "database": NOTES, "name": "notes", "revs_limit": 1000})
    );
    assert_eq!(end, json!({"end": true, "revisions": lines.len()}));
    // Local documents aren't replicated, and aren't dumped.
    assert_eq!(
        ids(&lines),
        ["_design/app", "att", "big", "c", "c", "gone", "lines"]
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains("12345678901234567890123"))
    );

    restore(&couch, &header, &lines, "restored").await;
    let all = ["_design/app", "att", "big", "c", "gone", "lines"];
    let (original, restored) = (
        leaves(&couch, "notes", &all).await,
        leaves(&couch, "restored", &all).await,
    );
    assert_eq!(original.len(), 7, "{original:#?}");
    assert_eq!(restored, original);
    let deleted: Vec<&Value> = restored
        .iter()
        .filter(|leaf| leaf["_deleted"] == true)
        .collect();
    assert_eq!(deleted.len(), 2, "the tombstone and the deleted conflict");
    assert!(
        couch
            .text("/restored/big")
            .await
            .contains("12345678901234567890123")
    );

    drop(dumps);
    assert!(!dir.path().join("dumps").exists());
}

#[tokio::test]
async fn refuses_a_name_that_doesnt_hold_the_database() {
    let couch = CouchDb::start().await;
    place(&couch, "other", id(OTHER)).await;
    couch.send(Method::PUT, "/plain", "").await;
    couch.send(Method::PUT, "/plain/doc", "{}").await;
    let dir = tempfile::tempdir().unwrap();
    for local in ["absent", "other", "plain"] {
        let dumps = dir.path().join(local);
        let error = stage(&couch.client, &[(name(local), id(NOTES))], dumps.clone())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            format!(
                "can't dump the database {local}: the local CouchDB has no database {local} marked as holding Database {NOTES}; the daemon's log says why it couldn't place it"
            )
        );
        assert!(!dumps.exists(), "nothing is left of {local}'s dump");
    }
    // A failure is the run's: the dumps already made go too.
    place(&couch, "notes", id(NOTES)).await;
    let dumps = dir.path().join("both");
    let both = [(name("notes"), id(NOTES)), (name("plain"), id(OTHER))];
    stage(&couch.client, &both, dumps.clone())
        .await
        .unwrap_err();
    assert!(!dumps.exists());
}

#[tokio::test]
async fn an_instance_is_told_from_one_made_again_in_its_place() {
    let couch = CouchDb::start().await;
    let notes = name("notes");
    assert_eq!(couch.client.instance(&notes).await.unwrap(), None);
    place(&couch, "notes", id(NOTES)).await;
    let first = couch.client.instance(&notes).await.unwrap();
    assert!(first.is_some());
    // At once, so within the same second, with the same mark.
    couch.send(Method::DELETE, "/notes", "").await;
    place(&couch, "notes", id(NOTES)).await;
    assert_ne!(couch.client.instance(&notes).await.unwrap(), first);
}

#[tokio::test]
async fn dumps_each_document_whole_while_it_is_written() {
    let couch = Arc::new(CouchDb::start().await);
    place(&couch, "notes", id(NOTES)).await;
    // Enough for several pages of changes and many reads.
    let count = 2 * PAGE + PAGE / 2;
    let docs: Vec<Value> = (0..count)
        .map(|n| json!({"_id": format!("d{n:05}"), "n": 0}))
        .collect();
    let saved = couch
        .send(
            Method::POST,
            "/notes/_bulk_docs",
            &json!({"docs": docs}).to_string(),
        )
        .await;
    let mut revs: BTreeMap<String, String> = saved
        .as_array()
        .unwrap()
        .iter()
        .map(|saved| {
            (
                saved["id"].as_str().unwrap().to_owned(),
                saved["rev"].as_str().unwrap().to_owned(),
            )
        })
        .collect();

    let (stop, writes) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let writer = {
        let (couch, stop, writes) = (couch.clone(), stop.clone(), writes.clone());
        tokio::spawn(async move {
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
                // Edits documents across the feed, and adds new ones.
                let doc = format!("d{:05}", (n * 7919) % count);
                let edit = json!({"_rev": revs[&doc], "n": n});
                let saved = couch
                    .send(Method::PUT, &format!("/notes/{doc}"), &edit.to_string())
                    .await;
                revs.insert(doc, saved["rev"].as_str().unwrap().to_owned());
                couch
                    .send(Method::PUT, &format!("/notes/new{n}"), "{}")
                    .await;
                writes.fetch_add(1, Ordering::Relaxed);
                n += 1;
            }
        })
    };
    while writes.load(Ordering::Relaxed) == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let before = writes.load(Ordering::Relaxed);
    let dir = tempfile::tempdir().unwrap();
    let dumped = stage(
        &couch.client,
        &[(name("notes"), id(NOTES))],
        dir.path().join("dumps"),
    )
    .await;
    let during = writes.load(Ordering::Relaxed) - before;
    stop.store(true, Ordering::Relaxed);
    writer.await.unwrap();
    let _dumps = dumped.unwrap();
    assert!(during > 0, "the database was written during the dump");

    let (header, lines, end) = read(&dir.path().join("dumps/notes.ndjson"));
    assert_eq!(end["revisions"], lines.len());
    // Each document once, as one read found it; those there before, all.
    let ids = ids(&lines);
    let mut once = ids.clone();
    once.dedup();
    assert_eq!(ids, once);
    let originals = ids.iter().filter(|id| id.starts_with('d')).count();
    assert_eq!(originals, count);
    restore(&couch, &header, &lines, "restored").await;
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let mut dumped: Vec<Value> = lines
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    dumped.sort_by_key(|leaf: &Value| (leaf["_id"].to_string(), leaf["_rev"].to_string()));
    for (ids, dumped) in ids.chunks(500).zip(dumped.chunks(500)) {
        assert_eq!(leaves(&couch, "restored", ids).await, dumped);
    }
}

#[tokio::test]
async fn splits_reads_too_large_for_one_response() {
    let couch = CouchDb::start().await;
    place(&couch, "notes", id(NOTES)).await;
    // Each about 34 MiB inline, so two are more than one response holds.
    let attachment = |mib: usize| {
        let data = openssl::base64::encode_block(&vec![7; mib * 1024 * 1024]);
        json!({"_attachments": {"a": {"content_type": "application/octet-stream", "data": data}}})
    };
    let large = attachment(25).to_string();
    for doc in ["a", "b", "c"] {
        couch
            .send(Method::PUT, &format!("/notes/{doc}"), &large)
            .await;
    }
    let dir = tempfile::tempdir().unwrap();
    let notes = [(name("notes"), id(NOTES))];
    let _dumps = stage(&couch.client, &notes, dir.path().join("dumps"))
        .await
        .unwrap();
    let (_, lines, _) = read(&dir.path().join("dumps/notes.ndjson"));
    assert_eq!(ids(&lines), ["a", "b", "c"]);

    // One alone too large fails, naming it.
    couch
        .send(Method::PUT, "/notes/huge", &attachment(49).to_string())
        .await;
    let error = stage(&couch.client, &notes, dir.path().join("dumps"))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        "can't dump the database notes: the document \"huge\", with its attachments, is too large to read: local CouchDB response is over 64 MiB"
    );
}
