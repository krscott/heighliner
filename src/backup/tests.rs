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
    let mut blank = backup.clone();
    blank.excludes = vec![" ".into()];
    assert!(blank.check().is_err());
    let mut blank = backup.clone();
    blank.hook = Some(String::new());
    assert!(blank.check().is_err());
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
        "retention": {"daily": 7},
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
    // A departed receiver serves nothing.
    config.departed.insert(node("n-nas"));
    assert!(receiver::served(&config, &node("n-nas"), "nas").is_empty());
}

#[test]
fn snapshots_leave_out_the_repositories_on_their_node() {
    let node = |id: &str| NodeId::new(id).unwrap();
    let backup =
        |destination: &str| Backup::new(vec![path("/a")], vec![destination.parse().unwrap()]);
    let docs = BackupName::new("docs").unwrap();
    let mut config = crate::config::Config::default();
    config.backups.insert(
        node("n-alpha"),
        BTreeMap::from([(docs.clone(), backup("nas:/srv/b"))]),
    );
    config.backups.insert(
        node("n-gone"),
        BTreeMap::from([(docs.clone(), backup("nas:/srv/b"))]),
    );
    config.backups.insert(
        node("n-beta"),
        BTreeMap::from([(docs, backup("laptop:/b"))]),
    );
    // A departed Node's repository stays, so it is left out too.
    config.departed.insert(node("n-gone"));
    assert_eq!(
        repositories_on(&config, "nas"),
        [path("/srv/b/n-alpha"), path("/srv/b/n-gone")]
    );
}
