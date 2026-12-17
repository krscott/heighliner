use std::collections::BTreeSet;

use super::*;

fn path(path: &str) -> AbsPath {
    AbsPath::new(path).unwrap()
}

#[test]
fn names_fit_tags_and_record_ids() {
    for name in ["docs", "db-1", "a.b_c", "0"] {
        assert_eq!(BackupName::new(name).unwrap().as_str(), name);
    }
    for name in ["", "Docs", "-docs", ".docs", "a/b", "a b", "a=b"] {
        assert!(BackupName::new(name).is_err(), "{name:?}");
    }
    assert_eq!(
        snapshot_tag(&BackupName::new("docs").unwrap()),
        "heighliner-backup=docs"
    );
}

#[test]
fn destinations_are_node_and_path() {
    let destination: Destination = "nas:/srv/backups/".parse().unwrap();
    assert_eq!(destination.node, "nas");
    assert_eq!(destination.path, path("/srv/backups"));
    assert_eq!(destination.to_string(), "nas:/srv/backups");
    let source = NodeId::new("nALPHA").unwrap();
    assert_eq!(destination.repository(&source), "/srv/backups/nALPHA");
    assert_eq!(repository(&path("/"), &source), "/nALPHA");
    for wrong in [
        "/srv",
        ":/srv",
        "nas:srv",
        "nas:/a/../b",
        "nas:/my backups",
        "nas:/b#1",
        "n as:/srv",
        "a.b:/srv",
    ] {
        assert!(wrong.parse::<Destination>().is_err(), "{wrong:?}");
    }
}

#[test]
fn a_backup_needs_paths_and_destinations() {
    let destination: Destination = "nas:/b".parse().unwrap();
    let backup = Backup::new(vec![path("/a")], vec![destination.clone()]);
    assert_eq!(backup.check(), Ok(()));
    assert_eq!(
        Backup::new(vec![], vec![destination.clone()]).check(),
        Err("paths: it needs at least one, or a database".into())
    );
    // Databases alone are enough, each named once.
    let notes = crate::database::DatabaseName::new("notes").unwrap();
    let mut databases = Backup::new(vec![], vec![destination.clone()]);
    databases.databases = vec![notes.clone()];
    assert_eq!(databases.check(), Ok(()));
    databases.databases.push(notes);
    assert_eq!(
        databases.check(),
        Err("databases: notes is named twice".into())
    );
    assert!(Backup::new(vec![path("/a")], vec![]).check().is_err());
    let twice = Backup::new(
        vec![path("/a")],
        vec![destination.clone(), destination.clone()],
    );
    assert_eq!(
        twice.check(),
        Err("destinations: nas:/b is named twice".into())
    );
    let mut blank = backup.clone();
    blank.excludes = vec![" ".into()];
    assert!(blank.check().is_err());
    let mut blank = backup.clone();
    blank.hook = Some(String::new());
    assert!(blank.check().is_err());
    let mut unclosed = backup.clone();
    unclosed.sqlite = vec![path("/a/[x.db")];
    assert!(
        unclosed
            .check()
            .unwrap_err()
            .starts_with("sqlite: /a/[x.db")
    );
    let mut split = backup.clone();
    split.sqlite = vec![path("/a/[/]x.db")];
    assert!(split.check().unwrap_err().contains("isn't a pattern"));
    let mut deep = backup.clone();
    deep.sqlite = vec![path("/a/**/x.db")];
    assert!(
        deep.check()
            .unwrap_err()
            .contains("has **, which isn't supported")
    );
    let mut blank = backup;
    blank.schedule = String::new();
    assert!(blank.check().is_err());
}

#[test]
fn a_backup_keeps_fields_it_doesnt_know() {
    let json = serde_json::json!({
        "paths": ["/a"],
        "destinations": ["nas:/b"],
        "schedule": "daily",
        "keep": {"daily": 7},
        "encrypt": {"with": "x"},
    });
    let backup: Backup = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&backup).unwrap(), json);
}

#[test]
fn a_backup_records_databases_only_when_it_has_them() {
    // So a Backup without them is recorded as before.
    let backup = Backup::new(vec![path("/a")], vec!["nas:/b".parse().unwrap()]);
    let json = serde_json::to_value(&backup).unwrap();
    assert_eq!(json.get("databases"), None);
    let mut only = Backup::new(vec![], vec!["nas:/b".parse().unwrap()]);
    only.databases = vec![crate::database::DatabaseName::new("notes").unwrap()];
    let json = serde_json::to_value(&only).unwrap();
    assert_eq!(json["databases"], serde_json::json!(["notes"]));
    assert_eq!(json["paths"], serde_json::json!([]));
    assert_eq!(serde_json::from_value::<Backup>(json).unwrap(), only);
    let bad = serde_json::json!({"paths": [], "destinations": ["nas:/b"], "databases": ["Notes"]});
    assert!(serde_json::from_value::<Backup>(bad).is_err());
}

#[test]
fn a_node_receives_for_the_other_nodes_that_name_it() {
    let node = |id: &str| NodeId::new(id).unwrap();
    let backup = |destinations: &[&str]| {
        let destinations = destinations.iter().map(|d| d.parse().unwrap()).collect();
        Backup::new(vec![path("/a")], destinations)
    };
    let name = |name: &str| BackupName::new(name).unwrap();
    let mut config = crate::config::Config::default();
    config.backups.insert(
        node("n-alpha"),
        BTreeMap::from([
            (name("docs"), backup(&["nas:/srv/b", "laptop:/b"])),
            (name("photos"), backup(&["nas:/srv/b", "nas:/srv/c"])),
        ]),
    );
    config.backups.insert(
        node("n-beta"),
        BTreeMap::from([(name("docs"), backup(&["nas:/srv/b"]))]),
    );
    // Its own go through its receiver too, append-only.
    config.backups.insert(
        node("n-nas"),
        BTreeMap::from([(name("docs"), backup(&["nas:/srv/d"]))]),
    );
    config.backups.insert(
        node("n-gone"),
        BTreeMap::from([(name("docs"), backup(&["nas:/srv/e"]))]),
    );
    config.departed.insert(node("n-gone"));

    let served = receiver::served(&config, &node("n-nas"), "nas");
    assert_eq!(
        served,
        BTreeMap::from([
            (
                path("/srv/b"),
                BTreeSet::from([node("n-alpha"), node("n-beta")])
            ),
            (path("/srv/c"), BTreeSet::from([node("n-alpha")])),
            (path("/srv/d"), BTreeSet::from([node("n-nas")])),
        ])
    );
    assert_eq!(
        receiver::served(&config, &node("n-laptop"), "laptop")
            .keys()
            .collect::<Vec<_>>(),
        [&path("/b")]
    );
    // Each repository with each Backup's retention.
    let kept = receiver::kept(&config, &node("n-nas"), "nas");
    let keep = Keep::default;
    assert_eq!(
        kept,
        BTreeMap::from([
            (
                path("/srv/b/n-alpha"),
                BTreeMap::from([(name("docs"), keep()), (name("photos"), keep())])
            ),
            (
                path("/srv/b/n-beta"),
                BTreeMap::from([(name("docs"), keep())])
            ),
            (
                path("/srv/c/n-alpha"),
                BTreeMap::from([(name("photos"), keep())])
            ),
            (
                path("/srv/d/n-nas"),
                BTreeMap::from([(name("docs"), keep())])
            ),
        ])
    );
    // A departed receiver serves nothing.
    config.departed.insert(node("n-nas"));
    assert!(receiver::served(&config, &node("n-nas"), "nas").is_empty());
    assert!(receiver::kept(&config, &node("n-nas"), "nas").is_empty());
}

#[test]
fn retention_is_restics_keep_options() {
    let keep = Keep::default();
    assert_eq!(
        keep.options(),
        ["--keep-daily", "30", "--keep-monthly", "12"]
    );
    let forever: Keep = serde_json::from_value(serde_json::json!({
        "last": 5,
        "yearly": "forever",
    }))
    .unwrap();
    assert_eq!(
        forever.options(),
        ["--keep-last", "5", "--keep-yearly", "unlimited"]
    );
    assert_eq!(forever.to_string(), "the last 5, all yearly");
    assert_eq!(
        serde_json::to_value(&forever).unwrap(),
        serde_json::json!({"last": 5, "yearly": "forever"})
    );
    // A Backup without one keeps the default.
    let backup: Backup = serde_json::from_value(serde_json::json!({
        "paths": ["/a"],
        "destinations": ["nas:/b"],
    }))
    .unwrap();
    assert_eq!(backup.keep, keep);
    let mut none = backup;
    none.keep.daily = None;
    none.keep.monthly = None;
    assert!(none.check().unwrap_err().starts_with("keep: "));
}

#[tokio::test]
async fn config_changed_wakes_receiver_and_retention() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::record::Store;
    use crate::tailscale::{Device, Error, Identity, Tailnet, UserId, fake};

    struct CountingApi {
        inner: fake::Fake,
        calls: Arc<AtomicUsize>,
        woke: Arc<tokio::sync::Notify>,
    }

    impl LocalApi for CountingApi {
        async fn this_device(&self) -> Result<Device, Error> {
            self.inner.this_device().await
        }

        async fn status(&self) -> Result<Tailnet, Error> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.woke.notify_waiters();
            self.inner.status().await
        }

        async fn whois(&self, remote: std::net::SocketAddr) -> Result<Option<Identity>, Error> {
            self.inner.whois(remote).await
        }
    }

    async fn wait_for_calls(calls: &AtomicUsize, woke: &tokio::sync::Notify, target: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = woke.notified();
                if calls.load(Ordering::SeqCst) >= target {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("task should wake promptly");
    }

    let state = tempfile::tempdir().unwrap();
    let backups = Arc::new(Backups::open(state.path(), DEFAULT_PORT, None, None).unwrap());
    let me = fake::device("nas", UserId::new(1), "100.64.0.1");
    let db = Arc::new(Mutex::new(ConfigDb::new(me.id.clone(), Store::default())));

    let receive_calls = Arc::new(AtomicUsize::new(0));
    let receive_woke = Arc::new(tokio::sync::Notify::new());
    let receive_api = CountingApi {
        inner: fake::Fake::new(me.clone()),
        calls: receive_calls.clone(),
        woke: receive_woke.clone(),
    };
    let receive_task = {
        let (backups, db) = (backups.clone(), db.clone());
        tokio::spawn(async move { backups.receive(&receive_api, &db).await })
    };

    let retain_calls = Arc::new(AtomicUsize::new(0));
    let retain_woke = Arc::new(tokio::sync::Notify::new());
    let retain_api = CountingApi {
        inner: fake::Fake::new(me),
        calls: retain_calls.clone(),
        woke: retain_woke.clone(),
    };
    let retain_task = {
        let (backups, db) = (backups.clone(), db.clone());
        tokio::spawn(async move { backups.retain(&retain_api, &db).await })
    };

    // Wait for both tasks' initial tick.
    backups.pulled();
    wait_for_calls(&receive_calls, &receive_woke, 1).await;
    wait_for_calls(&retain_calls, &retain_woke, 1).await;

    // A config change wakes both immediately, well before the 15s / 60s intervals.
    backups.config_changed();
    wait_for_calls(&receive_calls, &receive_woke, 2).await;
    wait_for_calls(&retain_calls, &retain_woke, 2).await;

    receive_task.abort();
    retain_task.abort();
}
