use std::collections::BTreeMap;

use std::path::PathBuf;

use super::*;
use crate::api::{AddReplica, Track};
use crate::daemon::Daemon;
use crate::syncthing::test_instance::free_port;
use crate::tailscale::UserId;
use crate::tailscale::fake::{Fake, device};

const OWNER: UserId = UserId::new(1);

#[test]
fn node_paths_split() {
    let cwd = PathBuf::from("/home/me/work");
    let split = |argument| node_path(argument, Some(&cwd), &["laptop"]);
    assert_eq!(
        split("nas:/srv/docs"),
        (Some("nas".into()), "/srv/docs".into())
    );
    assert_eq!(split("nas:docs"), (Some("nas".into()), "docs".into()));
    assert_eq!(split("/srv/a:b"), (None, "/srv/a:b".into()));
    assert_eq!(split("~/docs"), (None, "~/docs".into()));
    assert_eq!(split("docs"), (None, "/home/me/work/docs".into()));
    assert_eq!(split("sub/a:b"), (None, "/home/me/work/sub/a:b".into()));
    // Written as a Replica's path is.
    assert_eq!(split("."), (None, "/home/me/work".into()));
    assert_eq!(split("./a:b"), (None, "/home/me/work/a:b".into()));
    assert_eq!(split("docs/"), (None, "/home/me/work/docs".into()));
    assert_eq!(split("../x"), (None, "/home/me/x".into()));
    assert_eq!(split("/srv/a/../b"), (None, "/srv/b".into()));
    assert_eq!(split("docs//sub"), (None, "/home/me/work/docs/sub".into()));
    // This Node, named.
    assert_eq!(split("laptop:docs"), (None, "/home/me/work/docs".into()));
    // Another Node's daemon, asked with --on, gets relative paths as they
    // are, to refuse.
    assert_eq!(node_path("docs", None, &["nas"]), (None, "docs".into()));
    assert_eq!(
        node_path("nas:/srv/x/", None, &["nas"]),
        (None, "/srv/x".into())
    );
}

/// The nas Node's daemon, on `port`, which laptop sends nas's edits to.
async fn nas(port: u16) -> (Daemon<Fake>, impl Sized, tempfile::TempDir) {
    let fake = Fake::new(device("nas", OWNER, "127.0.0.2"));
    fake.add_device(device("laptop", OWNER, "127.0.0.1"));
    let state = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(fake, state.path(), port).await.unwrap();
    let servers = daemon.listen().await.unwrap();
    (daemon, servers, state)
}

fn track(path: &str) -> Track {
    Track {
        node: None,
        path: path.into(),
        name: None,
        one_way: false,
        excludes: vec!["*.tmp".into()],
        retention_days: None,
    }
}

#[tokio::test]
async fn the_cli_edits_through_the_daemon() {
    let port = free_port();
    let fake = Fake::new(device("laptop", OWNER, "127.0.0.1"));
    fake.add_device(device("nas", OWNER, "127.0.0.2"));
    let state = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(fake.clone(), state.path(), port)
        .await
        .unwrap();
    let _servers = daemon.listen().await.unwrap();
    let client = Client::connect(&fake, port, None).await.unwrap();
    let _nas = nas(port).await;

    let docs = tempfile::tempdir().unwrap();
    let docs = docs.path().join("docs");
    let tracked = client.track(&track(docs.to_str().unwrap())).await.unwrap();
    let status = client.status().await.unwrap();
    let [item] = &status.items[..] else {
        panic!("{status:?}");
    };
    assert_eq!((item.id, item.name.as_str()), (tracked.id, "docs"));
    assert_eq!(item.excludes, ["*.tmp"]);
    assert_eq!(item.replicas[0].node_name.as_deref(), Some("laptop"));

    // A path on another Node must be absolute.
    let add = |node: &str, path: &str| AddReplica {
        node: Some(node.into()),
        path: path.into(),
        mirror: true,
        adopt: false,
    };
    let refused = client.add_replica("docs", &add("nas", "docs")).await;
    assert!(
        matches!(&refused, Err(Error::Refused { message, .. }) if message.contains("absolute")),
        "{refused:?}"
    );
    // Only at this device's address: not a rebound name.
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let (status, _) = crate::http::get(stream, "evil.example", crate::api::STATUS)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
    let refused = client.add_replica("docs", &add("attic", "/srv/docs")).await;
    assert!(
        matches!(&refused, Err(Error::Refused { status, .. }) if *status == StatusCode::NOT_FOUND)
    );
    client
        .add_replica("docs", &add("nas", "/srv//docs/"))
        .await
        .unwrap();
    client.pause_replica("docs", "nas", true).await.unwrap();
    let status = client.status().await.unwrap();
    let nas = status.items[0]
        .replicas
        .iter()
        .find(|replica| replica.node_name.as_deref() == Some("nas"))
        .unwrap();
    assert_eq!(
        (nas.path.as_str(), nas.role, nas.paused),
        ("/srv/docs", crate::model::Role::Mirror, true)
    );
    assert!(format_status(&status).contains("  nas:/srv/docs mirror, paused"));

    // A name two Items share is refused.
    let other = tempfile::tempdir().unwrap();
    client
        .track(&track(other.path().join("docs").to_str().unwrap()))
        .await
        .unwrap();
    let refused = client.untrack("docs").await;
    assert!(
        matches!(&refused, Err(Error::Refused { message, .. }) if message.contains("IDs")),
        "{refused:?}"
    );
    client
        .remove_replica(&tracked.id.to_string(), "nas")
        .await
        .unwrap();
    client.untrack(&tracked.id.to_string()).await.unwrap();
    assert_eq!(client.status().await.unwrap().items.len(), 1);
}

#[tokio::test]
async fn a_tilde_is_the_daemons_users_home() {
    let Some(home) = std::env::var_os("HOME") else {
        return;
    };
    let port = free_port();
    let fake = Fake::new(device("laptop", OWNER, "127.0.0.1"));
    let state = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(fake.clone(), state.path(), port)
        .await
        .unwrap();
    let _servers = daemon.listen().await.unwrap();
    let client = Client::connect(&fake, port, None).await.unwrap();
    client.track(&track("~/notes")).await.unwrap();
    let status = client.status().await.unwrap();
    let expected = format!("{}/notes", home.to_str().unwrap());
    assert_eq!(status.items[0].replicas[0].path, expected);
}

#[tokio::test]
async fn a_tilde_on_another_node_is_its_users_home() {
    let port = free_port();
    let fake = Fake::new(device("laptop", OWNER, "127.0.0.1"));
    fake.add_device(device("nas", OWNER, "127.0.0.2"));
    let state = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(fake.clone(), state.path(), port)
        .await
        .unwrap();
    let _servers = daemon.listen().await.unwrap();
    let client = Client::connect(&fake, port, None).await.unwrap();
    let _nas = nas(port).await;
    let docs = tempfile::tempdir().unwrap();
    client
        .track(&track(docs.path().to_str().unwrap()))
        .await
        .unwrap();
    let id = client.status().await.unwrap().items[0].id.to_string();
    let add = AddReplica {
        node: Some("nas".into()),
        path: "~/docs".into(),
        mirror: false,
        adopt: false,
    };

    // Until it shares its home, ~ can't be used there.
    let refused = client.add_replica(&id, &add).await;
    assert!(
        matches!(&refused, Err(Error::Refused { message, .. }) if message.contains("home")),
        "{refused:?}"
    );

    let mut nas = crate::config::ConfigDb::new(
        crate::model::NodeId::new("n-nas").unwrap(),
        crate::record::Store::default(),
    );
    nas.publish(
        crate::hlc::Timestamp::now(),
        crate::model::DeviceId::new(
            "MFZWI3D-BONSGYC-YLTMRWG-C43ENR5-QXGZDMM-FZWI3DP-BONSGYY-LTMRWAD",
        )
        .unwrap(),
        Some(crate::model::AbsPath::new("/home/alice").unwrap()),
    )
    .unwrap();
    daemon
        .db()
        .lock()
        .unwrap()
        .merge(nas.store(), crate::hlc::Timestamp::now());
    client.add_replica(&id, &add).await.unwrap();
    let status = client.status().await.unwrap();
    let paths: Vec<&str> = status.items[0]
        .replicas
        .iter()
        .map(|replica| replica.path.as_str())
        .collect();
    assert!(paths.contains(&"/home/alice/docs"), "{paths:?}");
}

#[tokio::test]
async fn edits_are_saved_and_ids_are_only_ids() {
    let port = free_port();
    // The first address isn't this machine's, so the daemon skips it.
    let mut me = device("laptop", OWNER, "192.0.2.1");
    me.ips.push("127.0.0.1".parse().unwrap());
    let fake = Fake::new(me);
    let state = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(fake.clone(), state.path(), port)
        .await
        .unwrap();
    let _servers = daemon.listen().await.unwrap();
    let client = Client::connect(&fake, port, None).await.unwrap();

    let docs = tempfile::tempdir().unwrap();
    let first = client
        .track(&track(docs.path().to_str().unwrap()))
        .await
        .unwrap();
    // Saved before it was acknowledged.
    let saved = std::fs::read_to_string(state.path().join("state.json")).unwrap();
    assert!(saved.contains(&first.id.to_string()));

    // An Item named with another's ID isn't reached by that ID.
    let other = tempfile::tempdir().unwrap();
    let mut named = track(other.path().to_str().unwrap());
    named.name = Some(first.id.to_string());
    client.track(&named).await.unwrap();
    client.untrack(&first.id.to_string()).await.unwrap();
    let again = client.untrack(&first.id.to_string()).await;
    assert!(
        matches!(&again, Err(Error::Refused { status, .. }) if *status == StatusCode::NOT_FOUND),
        "{again:?}"
    );
    assert_eq!(client.status().await.unwrap().items.len(), 1);

    // A body that isn't the JSON a route takes is refused as JSON.
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let request = hyper::Request::post(crate::api::ITEMS)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .body(http_body_util::Full::new(hyper::body::Bytes::from(
            "{\"path\": 1}",
        )))
        .unwrap();
    let (status, body) = crate::http::send(stream, &format!("127.0.0.1:{port}"), request)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let refused: crate::api::Refused = serde_json::from_slice(&body).unwrap();
    assert!(!refused.error.is_empty());
}

#[test]
fn parents_are_resolved_through_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    std::fs::create_dir_all(root.join("disk/work")).unwrap();
    std::fs::create_dir_all(root.join("project")).unwrap();
    std::os::unix::fs::symlink(root.join("disk/work"), root.join("project/link")).unwrap();
    let (_, path) = node_path("link/../docs", Some(&root.join("project")), &[]);
    assert_eq!(path, root.join("disk/docs").to_str().unwrap());
}

#[test]
fn status_names_flags_replication_and_nodes() {
    use crate::api::{ItemStatus, NodeStatus, ReplicaStatus};
    use crate::model::{ItemId, ReplicaState, Role};

    let node = |id: &str, name: &str, reach| NodeStatus {
        node: NodeId::new(id).unwrap(),
        name: Some(name.to_owned()),
        ip: None,
        departed: false,
        offline: false,
        reach,
    };
    let at = crate::hlc::Timestamp::from_millis(0);
    let status = Status {
        node: NodeId::new("n-a").unwrap(),
        nodes: vec![
            node("n-a", "laptop", Reach::Here),
            node("n-b", "nas", Reach::Unreachable { read_at: Some(at) }),
            node(
                "n-c",
                "old",
                Reach::Incompatible {
                    protocol: crate::protocol::MAJOR - 1,
                },
            ),
        ],
        items: vec![ItemStatus {
            id: ItemId::from_u128(1),
            name: "docs".into(),
            direction: Some(crate::model::Direction::TwoWay),
            excludes: Vec::new(),
            paused: false,
            retention_days: None,
            inconsistent: true,
            duplicate_name: true,
            replication: Replication::Unconfirmed { oldest: Some(at) },
            replicas: vec![ReplicaStatus {
                node: NodeId::new("n-b").unwrap(),
                node_name: Some("nas".into()),
                path: "/srv/docs".into(),
                role: Role::Peer,
                paused: false,
                departed: false,
                state: Some(ReplicaState::Current),
                state_read_at: Some(at),
                confirmed_at: Some(at),
                every_sender: false,
            }],
        }],
        backups: vec![crate::api::BackupStatus {
            databases: vec!["notes".into()],
            node: NodeId::new("n-b").unwrap(),
            node_name: Some("nas".into()),
            name: crate::backup::BackupName::new("db").unwrap(),
            paths: vec!["/srv/db".into(), "/srv/dumps".into()],
            schedule: "hourly".into(),
            keep: "the last 3".into(),
            departed: false,
            read_at: Some(at),
            reported: true,
            unscheduled: None,
            destinations: vec![
                crate::api::DestinationStatus {
                    receiver_offline: false,
                    destination: "laptop:/b".into(),
                    off_node: true,
                    run: Some(crate::backup::run::DestinationRun {
                        miss: Some(crate::backup::run::Miss::Other),
                        at,
                        error: Some("refused".into()),
                        missing: None,
                        failures: 2,
                        snapshot_at: Some(at),
                        next_due: None,
                    }),
                    retention: Some(crate::backup::retention::RetentionRun {
                        at,
                        error: Some("locked".into()),
                        failures: 1,
                    }),
                },
                crate::api::DestinationStatus {
                    receiver_offline: false,
                    destination: "nas:/b".into(),
                    off_node: false,
                    run: None,
                    retention: None,
                },
            ],
        }],
        databases: Vec::new(),
        menus: Vec::new(),
        clouds: Vec::new(),
        problems: vec![crate::api::Problem {
            text: "config file can't be used: line 2\n  | x\n  ^".into(),
            about: crate::api::Subject::Fleet,
        }],
    };
    let text = format_status(&status);
    let expected = format!(
        "docs ({}, two-way, replicas disagree, name shared)
  not confirmed fully replicated; the oldest confirmation is from 1970-01-01T00:00:00Z
  nas:/srv/docs peer, is current with only the senders it reaches (as of 1970-01-01T00:00:00Z)
Backups:
  db on nas (hourly; keeps the last 3, as of 1970-01-01T00:00:00Z)
    /srv/db /srv/dumps; databases: notes
    laptop:/b: failed at 1970-01-01T00:00:00Z, 2 tries in a row; last snapshot at 1970-01-01T00:00:00Z; retention failed
    nas:/b: not tried yet
Nodes:
  laptop: this Node
  nas: unreachable; last read at 1970-01-01T00:00:00Z
  old: speaks protocol {}, not {}; upgrade it
Problems:
  config file can't be used: line 2
      | x
      ^
",
        ItemId::from_u128(1),
        crate::protocol::MAJOR - 1,
        crate::protocol::MAJOR
    );
    assert_eq!(text, expected);
    let mut offline = status;
    offline.nodes[1].offline = true;
    let text = format_status(&offline);
    assert!(text.contains("nas: offline"));
    assert!(text.contains("nas:/b: waiting for source to come online"));
    assert!(text.contains("laptop:/b: failed"));
    offline.backups[0].destinations[0]
        .run
        .as_mut()
        .unwrap()
        .miss = Some(crate::backup::run::Miss::Unreachable);
    let text = format_status(&offline);
    assert!(text.contains(
        "waiting for source to come online; last snapshot at 1970-01-01T00:00:00Z; retention failed"
    ));
}

#[test]
fn status_shows_each_database_its_pulls_and_conflicts() {
    use crate::api::{
        ConflictedDocument, DatabaseCheck, DatabaseStatus, DocumentConflicts, NodeStatus,
        Placement, PullState, PullStatus,
    };

    let at = crate::hlc::Timestamp::from_millis(0);
    let id = "dd7d9254-577f-44a8-a71c-2b25ec016a71";
    let other = "0b9c4f43-2a0e-4c4f-9a39-5d2b4bd3c2a1";
    let pull = |source: &str, state| PullStatus {
        source: NodeId::new(source).unwrap(),
        source_name: Some(source.trim_start_matches("n-").into()),
        state,
    };
    let check = |placement| DatabaseCheck {
        at,
        placement,
        pulls: Vec::new(),
        conflicts: Some(DocumentConflicts {
            count: 0,
            documents: Vec::new(),
        }),
    };
    let database = |name: &str, checked| DatabaseStatus {
        name: crate::database::DatabaseName::new(name).unwrap(),
        id: id.parse().unwrap(),
        paused: false,
        checked,
    };
    let document = |id: &str| ConflictedDocument {
        id: id.into(),
        revisions: 2,
        first_seen: at,
    };
    let running = |pending, write_failures| PullState::Running {
        pending,
        write_failures,
    };
    let node = |id: &str, offline, departed| NodeStatus {
        node: NodeId::new(id).unwrap(),
        name: Some(id.trim_start_matches("n-").into()),
        ip: None,
        departed,
        offline,
        reach: Reach::Unreachable { read_at: None },
    };
    let mut documents = vec![
        document("a"),
        document("b\n\u{1b}[2J"),
        document("c\u{202e}d"),
    ];
    documents.extend((0..9).map(|i| document(&format!("more-{i}"))));
    let status = Status {
        node: NodeId::new("n-a").unwrap(),
        nodes: vec![node("n-b", true, false), node("n-k", false, true)],
        items: Vec::new(),
        backups: Vec::new(),
        menus: Vec::new(),
        clouds: Vec::new(),
        databases: vec![
            database(
                "notes",
                Some(DatabaseCheck {
                    pulls: vec![
                        pull("n-b", PullState::Retrying { errors: 4 }),
                        pull("n-c", running(Some(0), 0)),
                        pull("n-d", running(Some(7), 2)),
                        pull("n-e", running(None, 0)),
                        pull("n-f", PullState::Paused),
                        pull("n-g", PullState::Missing),
                        pull("n-h", PullState::Starting),
                        pull("n-i", PullState::Stopped),
                        pull("n-j", PullState::Unknown),
                        pull("n-k", PullState::Retrying { errors: 1 }),
                        pull("n-l", running(Some(1), 1)),
                        pull("n-m", running(Some(0), 1)),
                        pull("n-n", PullState::Retrying { errors: 0 }),
                    ],
                    conflicts: Some(DocumentConflicts {
                        count: 140,
                        documents,
                    }),
                    ..check(Placement::Placed)
                }),
            ),
            DatabaseStatus {
                paused: true,
                ..database(
                    "taken",
                    Some(DatabaseCheck {
                        conflicts: None,
                        ..check(Placement::HoldsOther {
                            id: other.parse().unwrap(),
                        })
                    }),
                )
            },
            database("foreign", Some(check(Placement::Unmarked))),
            database("lost", Some(check(Placement::Unknown))),
            database("new", None),
        ],
        problems: Vec::new(),
    };
    let expected = format!(
        r#"No items are tracked.
Databases:
  notes ({id}, as of 1970-01-01T00:00:00Z)
    from b: failing, 4 errors in a row, source offline
    from c: caught up
    from d: running, 7 changes to read; 2 documents couldn't be written since the pull began
    from e: running, progress unknown
    from f: paused
    from g: no job
    from h: starting
    from i: stopped by CouchDB
    from j: unknown
    from k: failing, 1 error in a row, source departed
    from l: running, 1 change to read; 1 document couldn't be written since the pull began
    from m: read every change; 1 document couldn't be written since the pull began
    from n: failing
    140 documents with conflicts:
      a (2 revisions, since 1970-01-01T00:00:00Z)
      "b\n\u{{1b}}[2J" (2 revisions, since 1970-01-01T00:00:00Z)
      "c\u{{202e}}d" (2 revisions, since 1970-01-01T00:00:00Z)
      more-0 (2 revisions, since 1970-01-01T00:00:00Z)
      more-1 (2 revisions, since 1970-01-01T00:00:00Z)
      more-2 (2 revisions, since 1970-01-01T00:00:00Z)
      more-3 (2 revisions, since 1970-01-01T00:00:00Z)
      more-4 (2 revisions, since 1970-01-01T00:00:00Z)
      more-5 (2 revisions, since 1970-01-01T00:00:00Z)
      more-6 (2 revisions, since 1970-01-01T00:00:00Z)
      and 130 more
  taken ({id}, paused, as of 1970-01-01T00:00:00Z)
    not placed: taken holds Database {other}
    conflicts unknown
  foreign ({id}, as of 1970-01-01T00:00:00Z)
    not placed: foreign holds documents heighliner didn't place there
  lost ({id}, as of 1970-01-01T00:00:00Z)
    placement unknown
  new ({id}, not checked yet)
Nodes:
  b: offline
  k: never reached, departed
"#
    );
    assert_eq!(format_status(&status), expected);

    // A count below what is listed, as from a faulty daemon, isn't trusted.
    let mut odd = status;
    let notes = odd.databases[0].checked.as_mut().unwrap();
    notes.conflicts.as_mut().unwrap().count = 1;
    let text = format_status(&odd);
    assert!(text.contains("    1 document with conflicts:\n"), "{text}");
    assert!(!text.contains("more\n"), "{text}");
}

#[test]
fn status_from_other_versions_still_reads() {
    use crate::api::{Placement, PullState, PullStatus};

    // From a daemon without Databases.
    let old: Status = serde_json::from_str(r#"{"node":"n-a","items":[],"problems":[]}"#).unwrap();
    assert!(old.databases.is_empty());
    // States a newer daemon may add read as unknown.
    let newer: PullStatus =
        serde_json::from_str(r#"{"source":"n-b","source_name":null,"state":"reshaped","x":1}"#)
            .unwrap();
    assert_eq!(newer.state, PullState::Unknown);
    let placement: Placement = serde_json::from_str(r#"{"state":"moved"}"#).unwrap();
    assert_eq!(placement, Placement::Unknown);
    let problem: crate::api::Problem =
        serde_json::from_str(r#"{"text":"it broke","about":"gadget"}"#).unwrap();
    assert_eq!(problem.about, crate::api::Subject::Fleet);
    let running = PullStatus {
        source: NodeId::new("n-b").unwrap(),
        source_name: None,
        state: PullState::Running {
            pending: Some(1),
            write_failures: 0,
        },
    };
    let json = serde_json::to_value(&running).unwrap();
    assert_eq!(
        json,
        serde_json::json!({"source":"n-b","source_name":null,"state":"running","pending":1,"write_failures":0})
    );
    assert_eq!(serde_json::from_value::<PullStatus>(json).unwrap(), running);
}

#[tokio::test]
async fn the_cli_declares_databases_through_the_daemon() {
    use crate::api::{AddDatabase, CreateDatabase};
    let port = free_port();
    let fake = Fake::new(device("laptop", OWNER, "127.0.0.1"));
    fake.add_device(device("nas", OWNER, "127.0.0.2"));
    let state = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(fake.clone(), state.path(), port)
        .await
        .unwrap();
    let _servers = daemon.listen().await.unwrap();
    let (nas, _nas_servers, nas_state) = nas(port).await;
    let nas_file = nas_state.path().join(crate::config_file::DEFAULT_NAME);
    let (laptop_id, nas_id) = (
        daemon.db().lock().unwrap().node().clone(),
        nas.db().lock().unwrap().node().clone(),
    );
    // Whether `node` declares brain, as `daemon` last heard, and paused.
    let paused = |daemon: &Daemon<Fake>, node: &crate::model::NodeId| {
        let config = daemon.db().lock().unwrap().config();
        let brain = crate::database::DatabaseName::new("brain").unwrap();
        config
            .databases
            .get(node)
            .and_then(|declared| Some(declared.get(&brain)?.paused))
    };

    // With --on, the Node asked is the one a Database is declared on.
    let on_nas = Client::connect(&fake, port, Some("nas")).await.unwrap();
    let create = CreateDatabase {
        name: "brain".into(),
        node: None,
        id: None,
    };
    let brain = on_nas.create_database(&create).await.unwrap();
    let text = std::fs::read_to_string(&nas_file).unwrap();
    assert!(
        text.contains(&format!("[databases.brain]\nid = \"{}\"", brain.id)),
        "{text}"
    );

    // This Node joins it by UUID, under the name most Nodes give it.
    let client = Client::connect(&fake, port, None).await.unwrap();
    daemon.pull_round().await.unwrap();
    let id = brain.id.to_string();
    let add = AddDatabase {
        node: None,
        name: None,
    };
    let added = client.add_database(&id, &add).await.unwrap();
    assert_eq!((added.id, added.name.as_str()), (brain.id, "brain"));
    let refused = client.add_database("attic", &add).await;
    assert!(
        matches!(&refused, Err(Error::Refused { status, .. }) if *status == StatusCode::NOT_FOUND),
        "{refused:?}"
    );

    // Paused everywhere, resumed on nas, then removed here, keeping nas's.
    client.pause_database("brain", None, true).await.unwrap();
    client
        .pause_database("brain", Some("nas"), false)
        .await
        .unwrap();
    assert_eq!(paused(&daemon, &laptop_id), Some(true));
    assert_eq!(paused(&daemon, &nas_id), Some(false));
    let removed = client.remove_database("brain", "laptop").await.unwrap();
    assert_eq!(removed.id, brain.id);
    assert_eq!(
        removed.name.as_ref().map(|name| name.as_str()),
        Some("brain")
    );
    assert_eq!(paused(&daemon, &laptop_id), None);
    assert_eq!(paused(&nas, &nas_id), Some(false));
}

#[test]
fn apps_are_listed_under_their_nodes() {
    let app = |name: &str, url: Option<&str>, state| crate::api::AppStatus {
        name: name.parse().unwrap(),
        url: url.map(str::to_owned),
        local_port: 8000.try_into().unwrap(),
        state,
    };
    let url = Some("https://desk.example:7241/");
    let error = AppState::Error {
        message: "port taken".into(),
    };
    let menu = |node: &str, live, apps, links| crate::api::MenuStatus {
        node: NodeId::new(format!("n-{node}")).unwrap(),
        node_name: Some(node.to_owned()),
        live,
        apps,
        links,
    };
    let mut status = Status {
        node: NodeId::new("n-desk").unwrap(),
        nodes: Vec::new(),
        items: Vec::new(),
        backups: Vec::new(),
        databases: Vec::new(),
        menus: Vec::new(),
        clouds: Vec::new(),
        problems: Vec::new(),
    };
    assert_eq!(format_apps(&status), "No Node has any Apps.\n");
    status.menus = vec![
        menu(
            "desk",
            true,
            vec![
                app("gallery", url, Some(AppState::Running)),
                app("notes", url, Some(AppState::NotRunning)),
                app("stuck", None, Some(error)),
            ],
            BTreeMap::from([(
                "Wiki".to_owned(),
                crate::app::LinkUrl::new("https://wiki.example/").unwrap(),
            )]),
        ),
        menu(
            "nas",
            false,
            vec![app("scans", None, Some(AppState::NotRunning))],
            BTreeMap::new(),
        ),
    ];
    assert_eq!(
        format_apps(&status),
        "\
desk
  gallery: https://desk.example:7241/ (localhost:8000)
  notes: https://desk.example:7241/ (localhost:8000)
    Not running: nothing is listening on localhost:8000
  stuck: no address (localhost:8000)
    Error: port taken
  Wiki: https://wiki.example/ (link)
nas (offline)
  scans: no address (localhost:8000)
"
    );
}

#[test]
fn cloud_folders_say_how_they_go() {
    let cloud = crate::cloud::CloudFolder::new(
        crate::cloud::Service::new("drive").unwrap(),
        crate::model::AbsPath::new("/home/alice/gdrive").unwrap(),
    );
    let shown = |node: &str, state| crate::api::CloudStatus {
        node: NodeId::new(format!("n-{node}")).unwrap(),
        node_name: Some(node.to_owned()),
        name: "gdrive".parse().unwrap(),
        cloud: cloud.clone(),
        departed: false,
        read_at: None,
        state,
    };
    let at = crate::hlc::Timestamp::from_millis(1_795_247_999_000);
    let synced = crate::cloud::CloudState {
        synced_at: Some(at),
        conflicts: 1,
        conflicting: vec!["a.conflict1.txt".into()],
        documents: Some(32),
        displaced: Some("/var/lib/heighliner/cloud/gdrive/displaced".into()),
        ..Default::default()
    };
    let unlogged = crate::cloud::CloudState {
        trouble: Some(crate::cloud::Trouble {
            kind: crate::cloud::TroubleKind::Login,
            message: "nobody has logged in to Google Drive on this Node".into(),
            since: at,
        }),
        ..Default::default()
    };
    let status = Status {
        node: NodeId::new("n-desk").unwrap(),
        nodes: Vec::new(),
        items: Vec::new(),
        backups: Vec::new(),
        databases: Vec::new(),
        menus: Vec::new(),
        clouds: vec![shown("desk", Some(synced)), shown("nas", Some(unlogged))],
        problems: Vec::new(),
    };
    assert_eq!(
        format_clouds(&status),
        "  \
  gdrive on desk: synced at 2026-11-21T07:59:59Z
    Google Drive and /home/alice/gdrive
    Conflicting files, to delete or rename: 1
      a.conflict1.txt
    Google documents not synced: 32
    Replaced and deleted files: /var/lib/heighliner/cloud/gdrive/displaced
  gdrive on nas: never synced
    Google Drive and /home/alice/gdrive
    Not syncing: nobody has logged in to Google Drive on this Node
      run on nas: heighliner cloud login gdrive
"
    );
    assert!(format_status(&status).contains("Cloud Folders:\n  gdrive on desk"));
}
