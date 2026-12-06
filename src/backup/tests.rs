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
    assert!(
        Backup::new(vec![], vec![destination.clone()])
            .check()
            .is_err()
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
