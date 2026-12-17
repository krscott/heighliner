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

/// A dump's header and its leaves, read whole.
fn read(path: &Path) -> (Header, Vec<Box<RawValue>>) {
    let file = std::io::BufReader::new(std::fs::File::open(path).unwrap());
    let mut reader = Reader::new(file).unwrap();
    let leaves = reader.by_ref().collect::<Result<_, _>>().unwrap();
    (reader.header, leaves)
}

/// How many revisions `dump` holds, read whole.
fn check(dump: &[u8]) -> Result<usize, String> {
    Reader::new(dump)?.try_fold(0, |n, leaf| leaf.map(|_| n + 1))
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
async fn restore(couch: &CouchDb, header: &Header, leaves: &[Box<RawValue>], db: &str) {
    couch.send(Method::PUT, &format!("/{db}"), "").await;
    let limit = header.revs_limit.to_string();
    couch
        .send(Method::PUT, &format!("/{db}/_revs_limit"), &limit)
        .await;
    // Joined as text, so that numbers aren't rounded on the way.
    let leaves: Vec<&str> = leaves.iter().map(|leaf| leaf.get()).collect();
    let body = format!(r#"{{"new_edits":false,"docs":[{}]}}"#, leaves.join(","));
    let saved = couch
        .send(Method::POST, &format!("/{db}/_bulk_docs"), &body)
        .await;
    assert_eq!(saved, json!([]), "every leaf is taken back");
}

fn ids(leaves: &[Box<RawValue>]) -> Vec<String> {
    let mut ids: Vec<String> = leaves
        .iter()
        .map(|leaf| {
            let leaf: Value = serde_json::from_str(leaf.get()).unwrap();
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
    // A document's own fields may be those of a dump's end.
    send(Method::PUT, "end", json!({"end": true, "revisions": 1})).await;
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

    let text = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert!(text.ends_with('\n'));
    let first: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(
        first,
        json!({"format": FORMAT, "database": NOTES, "name": "notes", "revs_limit": 1000})
    );
    assert_eq!(lines.last(), Some(&r#"{"end":true,"revisions":8}"#));
    let (header, dumped) = read(&path);
    let header_read = Header {
        database: id(NOTES),
        name: name("notes"),
        revs_limit: 1000.try_into().unwrap(),
    };
    assert_eq!(header, header_read);
    // Each leaf is read as the text it was written as.
    let raw: Vec<&str> = dumped.iter().map(|leaf| leaf.get()).collect();
    assert_eq!(raw, lines[1..lines.len() - 1]);
    // Local documents aren't replicated, and aren't dumped.
    assert_eq!(
        ids(&dumped),
        [
            "_design/app",
            "att",
            "big",
            "c",
            "c",
            "end",
            "gone",
            "lines"
        ]
    );
    assert!(
        dumped
            .iter()
            .any(|leaf| leaf.get().contains("12345678901234567890123"))
    );

    restore(&couch, &header, &dumped, "restored").await;
    let all = ["_design/app", "att", "big", "c", "end", "gone", "lines"];
    let (original, restored) = (
        leaves(&couch, "notes", &all).await,
        leaves(&couch, "restored", &all).await,
    );
    assert_eq!(original.len(), 8, "{original:#?}");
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

    let (header, lines) = read(&dir.path().join("dumps/notes.ndjson"));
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
        .map(|leaf| serde_json::from_str(leaf.get()).unwrap())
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
    let (_, lines) = read(&dir.path().join("dumps/notes.ndjson"));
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

#[tokio::test]
async fn reads_only_a_whole_dump() {
    let couch = CouchDb::start().await;
    place(&couch, "notes", id(NOTES)).await;
    for (doc, body) in [("a", r#"{"secret":"hunter2"}"#), ("b", "{}")] {
        couch
            .send(Method::PUT, &format!("/notes/{doc}"), body)
            .await;
    }
    let dir = tempfile::tempdir().unwrap();
    let notes = [(name("notes"), id(NOTES))];
    let _dumps = stage(&couch.client, &notes, dir.path().join("dumps"))
        .await
        .unwrap();
    let dump = std::fs::read(dir.path().join("dumps/notes.ndjson")).unwrap();
    assert_eq!(check(&dump), Ok(2));
    let text = String::from_utf8(dump.clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let joined = |lines: &[&str]| {
        lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>()
    };

    // No dump cut short reads as whole, and none says what it holds.
    for cut in 0..dump.len() {
        let error = check(&dump[..cut]).unwrap_err();
        assert!(!error.contains("hunter2"), "cut at byte {cut}: {error}");
    }
    let cut_short = [
        (0, "it's empty"),
        (
            lines[0].len() + 1,
            "it was cut short: line 2 should be a revision or its end",
        ),
        (dump.len() - 1, "it was cut short in line 4"),
    ];
    for (cut, error) in cut_short {
        assert_eq!(check(&dump[..cut]), Err(error.into()));
    }

    // The dump with line `n` replaced by `line`, or left out for none.
    let with = |n: usize, line: Option<&str>| {
        let mut lines = lines.clone();
        match line {
            Some(line) => lines[n] = line,
            None => drop(lines.remove(n)),
        }
        joined(&lines)
    };
    let leaf = |edit: fn(&mut Value)| {
        let mut leaf: Value = serde_json::from_str(lines[1]).unwrap();
        edit(&mut leaf);
        leaf.to_string()
    };
    let garbled = lines[1].replacen(':', "", 1);
    let historyless = leaf(|leaf| drop(leaf.as_object_mut().unwrap().remove("_revisions")));
    let null_history = leaf(|leaf| leaf["_revisions"] = Value::Null);
    let listed_history = leaf(|leaf| leaf["_revisions"] = json!([1, ["a"]]));
    let not_revision = "line 2 isn't a document revision";
    let corrupt = [
        (
            with(1, None),
            "its end counts 2 revisions, but 1 come before it",
        ),
        (
            with(3, Some(r#"{"end":true,"revisions":3}"#)),
            "its end counts 3 revisions, but 2 come before it",
        ),
        (with(1, Some(&garbled)), "line 2 isn't JSON"),
        (with(1, Some(&historyless)), not_revision),
        (with(1, Some(&null_history)), not_revision),
        (with(1, Some(&listed_history)), not_revision),
        // serde would take an array of a struct's values for the struct.
        (
            with(1, Some(r#"["a","1-a",{"start":1,"ids":["a"]}]"#)),
            not_revision,
        ),
        (
            with(3, Some(r#"{"end":false,"revisions":2}"#)),
            "line 4 isn't a document revision",
        ),
        (
            with(3, Some("[true,2]")),
            "line 4 isn't a document revision",
        ),
    ];
    for (dump, error) in corrupt {
        assert_eq!(check(dump.as_bytes()), Err(error.into()));
    }
    let followed = [format!("{text}{}\n", lines[1]), format!("{text}\n")];
    for followed in followed {
        assert_eq!(
            check(followed.as_bytes()),
            Err("line 5 follows its end".into())
        );
    }

    // A header's errors don't say what it holds either.
    let invalid =
        "line 1 doesn't give the Database's UUID, a valid local name and a positive revs_limit";
    let headers = [
        (lines[1], "line 1 isn't a heighliner-couchdb-dump/1 header"),
        ("[]", "line 1 isn't a heighliner-couchdb-dump/1 header"),
        (
            r#"{"format":1}"#,
            "line 1 isn't a heighliner-couchdb-dump/1 header",
        ),
        (
            r#"{"format":"heighliner-couchdb-dump/hunter2"}"#,
            "line 1 is in a format other than heighliner-couchdb-dump/1, which this version can't read",
        ),
        (&lines[0].replace("1000", "0"), invalid),
        (&lines[0].replace(NOTES, "hunter2"), invalid),
        (&lines[0].replace(r#""notes""#, r#""Hunter2""#), invalid),
        (&lines[0].replace(r#","revs_limit":1000"#, ""), invalid),
    ];
    for (header, error) in headers {
        assert_eq!(check(with(0, Some(header)).as_bytes()), Err(error.into()));
    }
}

#[test]
fn reads_lines_as_long_as_a_response_and_no_longer() {
    let header =
        format!(r#"{{"format":"{FORMAT}","database":"{NOTES}","name":"notes","revs_limit":1}}"#);
    let start = r#"{"_id":"a","_rev":"1-a","_revisions":{"start":1,"ids":["a"]},"pad":""#;
    let mut longest = format!("{header}\n{start}");
    longest.extend(std::iter::repeat_n('x', LINE - start.len() - 2));
    longest.push_str("\"}\n{\"end\":true,\"revisions\":1}\n");
    assert_eq!(check(longest.as_bytes()), Ok(1));

    // Read no further than a line can go.
    let longer = std::io::Cursor::new(format!("{header}\n{{")).chain(std::io::repeat(b' '));
    let error = Reader::new(std::io::BufReader::new(longer))
        .unwrap()
        .next()
        .unwrap()
        .unwrap_err();
    assert_eq!(error, "line 2 is over 64 MiB, longer than a dump's lines");
}
