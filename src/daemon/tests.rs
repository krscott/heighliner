use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;

use super::*;
use crate::config::Change;
use crate::config_file::Edits;
use crate::model::{AbsPath, BehindCause, ItemId, Replica, ReplicaState, Role};
use crate::tailscale::UserId;
use crate::tailscale::fake::{Fake, device};

const OWNER: UserId = UserId::new(1);
const ITEM: ItemId = ItemId::from_u128(1);

impl<T: LocalApi + Clone> Daemon<T> {
    /// Opens the state in `state_dir`, as [`Daemon::open_with`] does, with
    /// the config file in it, written empty if missing, as one set up by
    /// hand would be, so that it can be edited at once.
    pub async fn open(api: T, state_dir: &std::path::Path, port: u16) -> Result<Self, Error> {
        let config_file = config_file(state_dir);
        if !config_file.exists() {
            fs::create_dir_all(state_dir).unwrap();
            fs::write(&config_file, "").unwrap();
        }
        Self::open_with(api, state_dir, config_file, port).await
    }
}

/// A free port, shared by every test daemon on its own loopback address.
async fn free_port() -> u16 {
    crate::syncthing::test_instance::free_port()
}

/// A Fake for the device at `me` that sees the devices at `others`.
fn tailnet(me: &str, others: &[&str]) -> Fake {
    let fake = Fake::new(device(me, OWNER, me));
    for other in others {
        fake.add_device(device(other, OWNER, other));
    }
    fake
}

/// The key and certificate, each as PEM, of a server named `dns` that vouches
/// for itself.
pub(super) fn self_signed(dns: &str) -> (Vec<u8>, Vec<u8>) {
    use openssl::{asn1::Asn1Time, hash::MessageDigest, pkey::PKey, rsa::Rsa, x509::X509};
    let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut cert = X509::builder().unwrap();
    cert.set_pubkey(&key).unwrap();
    cert.set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    cert.set_not_after(&Asn1Time::days_from_now(1).unwrap())
        .unwrap();
    cert.set_version(2).unwrap();
    let san = openssl::x509::extension::SubjectAlternativeName::new()
        .dns(dns)
        .build(&cert.x509v3_context(None, None))
        .unwrap();
    cert.append_extension(san).unwrap();
    cert.sign(&key, MessageDigest::sha256()).unwrap();
    let key = key.private_key_to_pem_pkcs8().unwrap();
    (key, cert.build().to_pem().unwrap())
}

/// Reopens a dropped daemon's state without creating a missing config file.
/// Retry briefly because a child forked by another test can hold the
/// directory's lock until it execs.
async fn reopen(api: Fake, dir: &std::path::Path) -> Result<Daemon<Fake>, Error> {
    let open = || Daemon::open_with(api.clone(), dir, config_file(dir), 1);
    for _ in 0..50 {
        match open().await {
            Err(Error::StateLocked { .. }) => tokio::time::sleep(Duration::from_millis(20)).await,
            opened => return opened,
        }
    }
    open().await
}

/// A peer of `ITEM` named as every test's Replicas name it.
fn replica(at: AbsPath) -> Replica {
    Replica::new(at, "docs", Role::Peer)
}

fn track(daemon: &Daemon<Fake>, name: &str) {
    let replica = Replica::new(AbsPath::new("/srv/x").unwrap(), name, Role::Peer);
    track_here(daemon, ITEM, replica);
}

/// Changes this Node's Replicas as the API does: in its config file.
fn edit_own(daemon: &Daemon<Fake>, changes: Vec<(ItemId, Change)>) {
    daemon
        .api()
        .edit_for_another(&Edits::Replicas(changes))
        .unwrap();
}

/// Starts `item` with `replica` on this Node, adopting its files.
fn track_here(daemon: &Daemon<Fake>, item: ItemId, mut replica: Replica) {
    replica.adopt = true;
    edit_own(daemon, vec![(item, Change::Add(replica))]);
}

#[tokio::test]
async fn daemons_pull_each_others_records() {
    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Daemon::open(tailnet("127.0.0.1", &["127.0.0.2"]), a_dir.path(), port)
        .await
        .unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let _b_servers = b.listen().await.unwrap();

    track(&a, "docs");
    let round = b.pull_round().await.unwrap();
    assert_eq!(round.pulled, [NodeId::new("n-127.0.0.1").unwrap()]);
    assert!(b.db().lock().unwrap().config().items.contains_key(&ITEM));

    // b's records reach a too.
    edit_own(
        &b,
        vec![(ITEM, Change::Add(replica(AbsPath::new("/srv/b").unwrap())))],
    );
    a.pull_round().await.unwrap();
    let b_node = b.db().lock().unwrap().node().clone();
    assert!(
        a.db().lock().unwrap().config().items[&ITEM]
            .replicas
            .contains_key(&b_node)
    );
}

#[tokio::test]
async fn nodes_with_another_major_version_are_left_out() {
    let port = free_port().await;
    let newer = Router::new().route(
        protocol::HELLO_PATH,
        get(|| async {
            axum::Json(Hello {
                protocol: protocol::MAJOR + 1,
                heighliner: "9.0.0".into(),
            })
        }),
    );
    let listener = TcpListener::bind(("127.0.0.3", port)).await.unwrap();
    tokio::spawn(async move { axum::serve(listener, newer).await });

    let dir = tempfile::tempdir().unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.3"]), dir.path(), port)
        .await
        .unwrap();
    let round = b.pull_round().await.unwrap();
    assert_eq!(round.pulled, []);
    assert_eq!(round.incompatible.len(), 1);
    let (node, theirs) = &round.incompatible[0];
    assert_eq!(node.as_str(), "n-127.0.0.3");
    assert_eq!(theirs.protocol, protocol::MAJOR + 1);
}

#[tokio::test]
async fn state_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &[]);
    let daemon = Daemon::open(fake.clone(), dir.path(), 1).await.unwrap();
    track(&daemon, "docs");
    let reading = daemon.db().lock().unwrap().last_reading();
    daemon.save().unwrap();
    drop(daemon);

    let reopened = reopen(fake, dir.path()).await.unwrap();
    let db = reopened.db().lock().unwrap();
    assert!(db.config().items.contains_key(&ITEM));
    assert_eq!(db.last_reading(), reading);
}

#[tokio::test]
async fn unknown_state_formats_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join(STATE_FILE),
        r#"{"format": 2, "future": true}"#,
    )
    .unwrap();
    let error = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::StateFormat { format: 2, .. }));
    assert!(
        error.to_string().contains("run a newer heighliner"),
        "{error}"
    );
}

#[tokio::test]
async fn state_from_another_node_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let before = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    track(&before, "docs");
    before.save().unwrap();
    drop(before);

    let error = reopen(tailnet("127.0.0.9", &[]), dir.path())
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::StateNode { .. }), "{error:?}");
    assert!(error.to_string().contains("Move the file aside"), "{error}");
}

#[tokio::test]
async fn addresses_this_machine_lacks_are_skipped() {
    let port = free_port().await;
    let dir = tempfile::tempdir().unwrap();
    let mut me = device("127.0.0.1", OWNER, "127.0.0.1");
    // TEST-NET-1: never configured on a machine.
    me.ips.push("192.0.2.1".parse().unwrap());
    let daemon = Daemon::open(Fake::new(me), dir.path(), port).await.unwrap();
    let _servers = daemon.listen().await.unwrap();
    tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let nowhere = Daemon::open(Fake::new(device("x", OWNER, "192.0.2.1")), dir.path(), port)
        .await
        .unwrap();
    assert!(matches!(nowhere.listen().await, Err(Error::NoAddress)));
}

#[tokio::test]
async fn a_changed_tailnet_stops_the_round() {
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &[]);
    let daemon = Daemon::open(fake.clone(), dir.path(), 1).await.unwrap();
    let mut moved = device("127.0.0.1", OWNER, "127.0.0.1");
    moved.ips = vec!["127.0.0.8".parse().unwrap()];
    fake.set_me(moved);
    assert!(matches!(
        daemon.pull_round().await,
        Err(Error::AddressesChanged)
    ));

    // A new identity.
    fake.set_me(device("someone-new", OWNER, "127.0.0.1"));
    assert!(matches!(
        daemon.pull_round().await,
        Err(Error::IdentityChanged)
    ));
}

#[tokio::test]
async fn nodes_that_refuse_are_reported() {
    let port = free_port().await;
    let refusing = Router::new().route(
        protocol::HELLO_PATH,
        get(|| async { (axum::http::StatusCode::SERVICE_UNAVAILABLE, "busy") }),
    );
    let listener = TcpListener::bind(("127.0.0.3", port)).await.unwrap();
    tokio::spawn(async move { axum::serve(listener, refusing).await });

    let dir = tempfile::tempdir().unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.3"]), dir.path(), port)
        .await
        .unwrap();
    let round = b.pull_round().await.unwrap();
    assert_eq!(round.failed, [NodeId::new("n-127.0.0.3").unwrap()]);
}

#[tokio::test]
async fn state_from_another_owner_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let before = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    track(&before, "docs");
    before.save().unwrap();
    drop(before);

    let other = Fake::new(device("127.0.0.1", UserId::new(2), "127.0.0.1"));
    let error = reopen(other, dir.path()).await.err().unwrap();
    assert!(matches!(error, Error::StateOwner { .. }));
}

#[tokio::test]
async fn one_daemon_per_state_directory() {
    let dir = tempfile::tempdir().unwrap();
    let _first = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    let second = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1).await;
    assert!(matches!(second, Err(Error::StateLocked { .. })));
}

#[tokio::test]
async fn rebinding_keeps_the_records() {
    let port = free_port().await;
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &[]);
    let mut daemon = Daemon::open(fake.clone(), dir.path(), port).await.unwrap();
    let servers = daemon.listen().await.unwrap();
    track(&daemon, "docs");

    let mut moved = device("127.0.0.1", OWNER, "127.0.0.1");
    moved.ips = vec!["127.0.0.7".parse().unwrap()];
    fake.set_me(moved.clone());
    // WhoIs from the new address must still identify this device.
    fake.add_device(moved);
    assert!(matches!(
        daemon.pull_round().await,
        Err(Error::AddressesChanged)
    ));
    drop(servers);
    let _servers = daemon.relisten().await.unwrap();

    let addr = SocketAddr::new("127.0.0.7".parse().unwrap(), port);
    let hello = protocol::hello(addr, Duration::from_secs(2)).await.unwrap();
    let (store, _) = protocol::pull(addr, &hello, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(crate::config::Config::new(&store).items.contains_key(&ITEM));
}

#[tokio::test]
async fn relistening_refuses_a_new_identity() {
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &[]);
    let mut daemon = Daemon::open(fake.clone(), dir.path(), 1).await.unwrap();
    fake.set_me(device("someone-new", OWNER, "127.0.0.1"));
    assert!(matches!(
        daemon.relisten().await,
        Err(Error::IdentityChanged)
    ));
}

#[tokio::test]
async fn an_unchanged_daemon_writes_no_state() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    daemon.save().unwrap();
    assert!(!dir.path().join(STATE_FILE).exists());
    track(&daemon, "docs");
    daemon.save().unwrap();
    assert!(dir.path().join(STATE_FILE).exists());
}

#[tokio::test]
async fn the_daemon_drives_syncthing() {
    let port = crate::syncthing::test_instance::free_port();
    let syncthing = crate::syncthing::test_instance::Syncthing::start("127.0.0.1", port).await;
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap()
        .with_driver(syncthing.driver.clone());
    track_here(
        &daemon,
        ITEM,
        Replica::new(syncthing.dir("docs"), "docs", Role::Peer),
    );

    let round = daemon.pull_round().await.unwrap();
    let report = round.syncthing.unwrap();
    assert_eq!(
        report.replicas[&ITEM],
        crate::syncthing::Outcome::Configured
    );
    assert!(syncthing.folder(ITEM).await.is_some());
    // The Node published its Syncthing device ID.
    let device_id = syncthing.driver.client().device_id().await.unwrap();
    {
        let db = daemon.db().lock().unwrap();
        assert_eq!(db.config().nodes[db.node()].device_id, device_id);
    }
    // With no other Replicas to receive from, it's current.
    assert_eq!(daemon.states()[&ITEM], ReplicaState::Current);
}

#[tokio::test]
async fn the_daemon_remembers_when_replicas_were_current() {
    let port = crate::syncthing::test_instance::free_port();
    let syncthing = crate::syncthing::test_instance::Syncthing::start("127.0.0.1", port).await;
    let dir = tempfile::tempdir().unwrap();
    let api = tailnet("127.0.0.1", &[]);
    api.add_device(device("elsewhere", OWNER, "127.0.0.2"));
    let elsewhere = NodeId::new("n-elsewhere").unwrap();
    let sender = || replica(AbsPath::new("/srv/docs").unwrap());
    let daemon = Daemon::open(api.clone(), dir.path(), 1)
        .await
        .unwrap()
        .with_driver(syncthing.driver.clone());
    track_here(
        &daemon,
        ITEM,
        Replica::new(syncthing.dir("docs"), "docs", Role::Peer),
    );
    let before = Timestamp::now();
    daemon.pull_round().await.unwrap();
    let after = Timestamp::now();
    assert_eq!(daemon.states()[&ITEM], ReplicaState::Current);
    // Stopped while current.
    daemon.save_on_stop().unwrap();
    drop(daemon);

    // Running again, it gains a sender that it can't reach.
    let daemon = reopen(api, dir.path())
        .await
        .unwrap()
        .with_driver(syncthing.driver.clone());
    daemon
        .db()
        .lock()
        .unwrap()
        .add_replica(Timestamp::now(), ITEM, &elsewhere, sender())
        .unwrap();
    daemon.pull_round().await.unwrap();
    let ReplicaState::Behind {
        last_current: Some(at),
        ..
    } = daemon.states()[&ITEM]
    else {
        panic!("{:?}", daemon.states()[&ITEM]);
    };
    assert!(before <= at && at <= after);

    // Current again, then behind again: confirmed at its last read.
    daemon
        .db()
        .lock()
        .unwrap()
        .remove_replica(Timestamp::now(), ITEM, &elsewhere)
        .unwrap();
    let before = Timestamp::now();
    daemon.pull_round().await.unwrap();
    let after = Timestamp::now();
    assert_eq!(daemon.states()[&ITEM], ReplicaState::Current);
    daemon
        .db()
        .lock()
        .unwrap()
        .add_replica(Timestamp::now(), ITEM, &elsewhere, sender())
        .unwrap();
    daemon.pull_round().await.unwrap();
    let ReplicaState::Behind {
        last_current: Some(at),
        ..
    } = daemon.states()[&ITEM]
    else {
        panic!("{:?}", daemon.states()[&ITEM]);
    };
    assert!(before <= at && at <= after);

    // Moved to a new path, it hasn't been current there, even when its
    // state is read before Syncthing is told of the move.
    daemon
        .db()
        .lock()
        .unwrap()
        .remove_replica(Timestamp::now(), ITEM, &elsewhere)
        .unwrap();
    daemon.pull_round().await.unwrap();
    assert_eq!(daemon.states()[&ITEM], ReplicaState::Current);
    edit_own(
        &daemon,
        vec![
            (ITEM, Change::Remove),
            (ITEM, Change::Add(replica(syncthing.dir("moved")))),
        ],
    );
    daemon.refresh().await;
    daemon
        .db()
        .lock()
        .unwrap()
        .add_replica(Timestamp::now(), ITEM, &elsewhere, sender())
        .unwrap();
    daemon.pull_round().await.unwrap();
    daemon.pull_round().await.unwrap();
    assert_eq!(
        daemon.states()[&ITEM],
        ReplicaState::Behind {
            last_current: None,
            cause: BehindCause::Unreachable,
        }
    );
}

#[tokio::test]
async fn a_replica_added_again_is_checked_afresh() {
    let port = crate::syncthing::test_instance::free_port();
    let syncthing = crate::syncthing::test_instance::Syncthing::start("127.0.0.1", port).await;
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap()
        .with_driver(syncthing.driver.clone());
    let at = syncthing.dir("docs");
    let elsewhere = NodeId::new("n-elsewhere").unwrap();
    {
        let mut db = daemon.db().lock().unwrap();
        db.track(
            Timestamp::now(),
            ITEM,
            &elsewhere,
            Replica::new(AbsPath::new("/srv/docs").unwrap(), "docs", Role::Peer),
        )
        .unwrap();
    }
    edit_own(&daemon, vec![(ITEM, Change::Add(replica(at.clone())))]);
    daemon.pull_round().await.unwrap();

    // Removed, then unrelated files arrive, then added again.
    edit_own(&daemon, vec![(ITEM, Change::Remove)]);
    daemon.pull_round().await.unwrap();
    fs::write(std::path::Path::new(at.as_str()).join("unrelated"), "x").unwrap();
    edit_own(&daemon, vec![(ITEM, Change::Add(replica(at.clone())))]);
    let round = daemon.pull_round().await.unwrap();
    assert_eq!(
        round.syncthing.unwrap().replicas[&ITEM],
        crate::syncthing::Outcome::NotEmpty
    );
}

#[tokio::test]
async fn the_daemon_collects_keeps_and_swaps_data_conflicts() {
    let port = crate::syncthing::test_instance::free_port();
    let syncthing = crate::syncthing::test_instance::Syncthing::start("127.0.0.1", port).await;
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap()
        .with_driver(syncthing.driver.clone());
    let at = syncthing.dir("docs");
    track_here(&daemon, ITEM, Replica::new(at.clone(), "docs", Role::Peer));
    daemon.pull_round().await.unwrap();
    let root = std::path::Path::new(at.as_str());
    let write = |path: &str, content: &str| {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    };
    write("sub/a.txt", "won");
    // Named as Syncthing would now, so that they're newer than the set-up.
    let now = Timestamp::now().to_string();
    let at: String = now[..19].chars().filter(char::is_ascii_digit).collect();
    let at = format!("{}-{}", &at[..8], &at[8..]);
    write(&format!("sub/a.sync-conflict-{at}-ABCDEFG.txt"), "lost");
    write("b.txt", "won");
    write(&format!("b.sync-conflict-{at}-ABCDEFH.txt"), "lost");

    // Where Syncthing finished an item, its directory is looked in.
    let finished = crate::syncthing::Finished {
        item: ITEM,
        path: "sub/a.txt".into(),
    };
    let queue = super::conflicts::Queue::default();
    queue.add(crate::syncthing::Seen::Finished(finished));
    let me = daemon.db().lock().unwrap().node().clone();
    queue.run_now(&daemon.replicas, &me);
    async fn found(daemon: &Daemon<Fake>) -> Vec<crate::syncthing::conflicts::DataConflict> {
        daemon.conflicts().await.remove(&ITEM).unwrap().unwrap()
    }
    let listed = found(&daemon).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].path, "sub/a.txt");
    // A sweep finds the rest.
    daemon.sweep_conflicts().await;
    let listed = found(&daemon).await;
    assert_eq!(listed.len(), 2);

    let kept = daemon
        .keep_conflict(ITEM, &listed[0].version)
        .await
        .unwrap();
    assert_eq!(kept.path, "b.txt");
    assert_eq!(fs::read_to_string(root.join("b.txt")).unwrap(), "won");
    let swapped = daemon
        .swap_conflict(ITEM, &listed[1].version)
        .await
        .unwrap();
    assert_eq!(swapped.path, "sub/a.txt");
    assert_eq!(fs::read_to_string(root.join("sub/a.txt")).unwrap(), "lost");
    assert!(found(&daemon).await.is_empty());
    assert!(matches!(
        daemon.keep_conflict(ItemId::from_u128(9), "x").await,
        Err(ActionError::NoReplica(_))
    ));
}

#[tokio::test]
async fn status_shows_the_other_nodes_states_as_last_read() {
    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a_tailnet = tailnet("127.0.0.1", &["127.0.0.2"]);
    let a = Daemon::open(a_tailnet.clone(), a_dir.path(), port)
        .await
        .unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let _b_servers = b.listen().await.unwrap();
    track(&a, "docs");
    b.pull_round().await.unwrap();
    {
        edit_own(
            &b,
            vec![(ITEM, Change::Add(replica(AbsPath::new("/srv/b").unwrap())))],
        );
        let mut replicas = b.replicas.lock().unwrap();
        replicas.states.insert(ITEM, ReplicaState::Current);
        replicas
            .read_for
            .insert(ITEM, AbsPath::new("/srv/b").unwrap());
    }
    let before = Timestamp::now();
    a.pull_round().await.unwrap();
    let client = crate::cli::Client::connect(&a_tailnet, port, None)
        .await
        .unwrap();
    let status = client.status().await.unwrap();
    let theirs = status.items[0]
        .replicas
        .iter()
        .find(|replica| replica.path == "/srv/b")
        .unwrap();
    assert_eq!(theirs.state, Some(ReplicaState::Current));
    assert!(theirs.state_read_at.is_some_and(|at| at >= before));

    // B, asked through A's tailnet, says its own state is live.
    let on_b = crate::cli::Client::connect(&a_tailnet, port, Some("127.0.0.2"))
        .await
        .unwrap();
    let status = on_b.status().await.unwrap();
    let own = status.items[0]
        .replicas
        .iter()
        .find(|replica| replica.path == "/srv/b")
        .unwrap();
    assert_eq!(
        (own.state.clone(), own.state_read_at),
        (Some(ReplicaState::Current), None)
    );
}

#[tokio::test]
async fn forgetting_requires_current_departure_and_preserves_the_owners_config() {
    use crate::backup::{Backup, BackupName};
    let port = free_port().await;
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &["127.0.0.2"]);
    let daemon = Daemon::open(fake.clone(), dir.path(), port).await.unwrap();
    let _servers = daemon.listen().await.unwrap();
    let client = crate::cli::Client::connect(&fake, port, None)
        .await
        .unwrap();
    let other = device("127.0.0.2", OWNER, "127.0.0.2");
    let node = other.id.clone();
    let mut db = crate::config::ConfigDb::new(node.clone(), Store::default());
    let mut declared = crate::config_file::Declared::default();
    declared.replicas.insert(
        ITEM,
        Replica::new(AbsPath::new("/a").unwrap(), "docs", Role::Peer),
    );
    declared.backups.insert(
        BackupName::new("docs").unwrap(),
        Backup::new(
            vec![AbsPath::new("/a").unwrap()],
            vec!["nas:/b".parse().unwrap()],
        ),
    );
    db.declare(Timestamp::now(), &declared);
    db.publish(
        Timestamp::now(),
        crate::model::DeviceId::new(
            "MFZWI3D-BONSGYC-YLTMRWG-C43ENR5-QXGZDMM-FZWI3DP-BONSGYY-LTMRWAD",
        )
        .unwrap(),
        None,
    )
    .unwrap();
    let merge = |db: &crate::config::ConfigDb| {
        daemon
            .db()
            .lock()
            .unwrap()
            .merge(db.store(), Timestamp::now());
    };
    merge(&db);
    assert!(client.forget(node.clone()).await.is_err());
    fake.remove_device(&node);
    let status = client.status().await.unwrap();
    assert!(status.backups[0].departed && status.items[0].replicas[0].departed);
    fake.add_device(other.clone());
    assert!(client.forget(node.clone()).await.is_err());
    fake.remove_device(&node);
    let me = device("127.0.0.1", OWNER, "127.0.0.1");
    let mut tagged = me.clone();
    tagged.tagged = true;
    fake.set_me(tagged);
    assert!(!daemon.api().status().await.backups[0].departed);
    let request = crate::api::Forget {
        node: node.clone(),
        confirm: true,
    };
    assert_eq!(
        daemon.api().forget(&request).await.unwrap_err().0,
        hyper::StatusCode::SERVICE_UNAVAILABLE
    );
    fake.set_me(me);
    client.forget(node.clone()).await.unwrap();
    let status = client.status().await.unwrap();
    assert!(status.items.is_empty() && status.backups.is_empty());
    assert_eq!(status.nodes.len(), 1);
    fake.add_device(other);
    db.merge(daemon.db().lock().unwrap().store(), Timestamp::now());
    assert!(db.declare(Timestamp::now(), &declared));
    merge(&db);
    let status = client.status().await.unwrap();
    assert!(!status.backups[0].departed && !status.items[0].replicas[0].departed);
}

#[tokio::test]
async fn conflicts_are_listed_and_kept_through_the_api() {
    let port = crate::syncthing::test_instance::free_port();
    let syncthing = crate::syncthing::test_instance::Syncthing::start("127.0.0.1", port).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &[]);
    let api_port = free_port().await;
    let daemon = Daemon::open(fake.clone(), dir.path(), api_port)
        .await
        .unwrap()
        .with_driver(syncthing.driver.clone());
    let _servers = daemon.listen().await.unwrap();
    let at = syncthing.dir("docs");
    track_here(&daemon, ITEM, Replica::new(at.clone(), "docs", Role::Peer));
    daemon.pull_round().await.unwrap();
    let now = Timestamp::now().to_string();
    let stamp: String = now[..19].chars().filter(char::is_ascii_digit).collect();
    let copy = format!(
        "notes.sync-conflict-{}-{}-ABCDEFG.txt",
        &stamp[..8],
        &stamp[8..]
    );
    let root = std::path::Path::new(at.as_str());
    fs::write(root.join("notes.txt"), "won").unwrap();
    fs::write(root.join(&copy), "lost").unwrap();
    daemon.sweep_conflicts().await;

    let client = crate::cli::Client::connect(&fake, api_port, None)
        .await
        .unwrap();
    let listed = client.conflicts().await.unwrap();
    let [conflict] = &listed.conflicts[..] else {
        panic!("{listed:?}");
    };
    assert_eq!(
        (conflict.item_name.as_str(), conflict.path.as_str()),
        ("docs", "notes.txt")
    );
    assert!(crate::cli::format_conflicts(&listed).contains("docs notes.txt"));
    let resolve = crate::api::Resolve {
        item: "docs".into(),
        version: conflict.version.clone(),
    };
    client.keep(&resolve).await.unwrap();
    assert!(client.conflicts().await.unwrap().conflicts.is_empty());
    let again = client.keep(&resolve).await;
    assert!(
        matches!(&again, Err(crate::cli::Error::Refused { status, .. }) if *status == hyper::StatusCode::NOT_FOUND),
        "{again:?}"
    );
}

/// Marks `daemon`'s Replica of [`ITEM`] at `path` current, confirmed so at
/// `at` and connected to every sender it has, as a refresh would.
fn confirm_current(daemon: &Daemon<Fake>, path: &str, at: Timestamp) {
    let path = AbsPath::new(path).unwrap();
    let senders = {
        let db = daemon.db().lock().unwrap();
        let config = db.config();
        config.senders_to(&config.items[&ITEM], db.node())
    };
    let mut replicas = daemon.replicas.lock().unwrap();
    replicas.states.insert(ITEM, ReplicaState::Current);
    replicas.read_for.insert(ITEM, path.clone());
    replicas.current.insert(ITEM, Confirmed { path, at });
    replicas.connected.insert(ITEM, senders);
}

#[tokio::test]
async fn an_item_is_fully_replicated_only_while_every_replica_is_seen_current() {
    use crate::api::{Reach, Replication};

    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Daemon::open(tailnet("127.0.0.1", &["127.0.0.2"]), a_dir.path(), port)
        .await
        .unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let b_servers = b.listen().await.unwrap();
    track(&a, "docs");
    b.pull_round().await.unwrap();
    edit_own(
        &b,
        vec![(ITEM, Change::Add(replica(AbsPath::new("/srv/b").unwrap())))],
    );
    a.pull_round().await.unwrap();

    // B's Replica was never read current.
    let status = a.api().status().await;
    assert_eq!(
        status.items[0].replication,
        Replication::Unconfirmed { oldest: None }
    );

    let (a_at, b_at) = (Timestamp::from_millis(2_000), Timestamp::from_millis(1_000));
    confirm_current(&a, "/srv/x", a_at);
    confirm_current(&b, "/srv/b", b_at);
    a.pull_round().await.unwrap();
    let status = a.api().status().await;
    assert_eq!(status.items[0].replication, Replication::Full);

    // Current, but not connected to every sender, isn't enough.
    let a_senders = a.replicas.lock().unwrap().connected[&ITEM].clone();
    a.replicas
        .lock()
        .unwrap()
        .connected
        .insert(ITEM, BTreeSet::new());
    let status = a.api().status().await;
    assert_eq!(
        status.items[0].replication,
        Replication::Unconfirmed { oldest: Some(b_at) }
    );
    a.replicas
        .lock()
        .unwrap()
        .connected
        .insert(ITEM, a_senders.clone());

    // Nor is having been connected to every sender before another was
    // added: B was read before C was.
    let c_node = NodeId::new("n-127.0.0.9").unwrap();
    a.db()
        .lock()
        .unwrap()
        .add_replica(
            Timestamp::now(),
            ITEM,
            &c_node,
            replica(AbsPath::new("/srv/c").unwrap()),
        )
        .unwrap();
    // C is absent from Tailscale. Its retained Replica does not count.
    let status = a.api().status().await;
    assert_eq!(status.items[0].replication, Replication::Full);
    assert!(status.nodes.iter().any(|n| n.node == c_node && n.departed));
    a.api.add_device(device("127.0.0.9", OWNER, "127.0.0.9"));
    let mut with_c = a_senders;
    with_c.insert(c_node.clone());
    a.replicas.lock().unwrap().connected.insert(ITEM, with_c);
    let status = a.api().status().await;
    let ours = status.items[0]
        .replicas
        .iter()
        .find(|replica| replica.path == "/srv/x")
        .unwrap();
    let theirs = status.items[0]
        .replicas
        .iter()
        .find(|replica| replica.path == "/srv/b")
        .unwrap();
    assert!(ours.every_sender && !theirs.every_sender);
    assert!(matches!(
        status.items[0].replication,
        Replication::Unconfirmed { .. }
    ));
    a.db()
        .lock()
        .unwrap()
        .remove_replica(Timestamp::now(), ITEM, &c_node)
        .unwrap();
    let status = a.api().status().await;
    assert_eq!(status.items[0].replication, Replication::Full);
    let reaches: Vec<_> = status
        .nodes
        .iter()
        .map(|node| (node.node.as_str(), &node.reach))
        .collect();
    assert!(matches!(
        &reaches[..],
        [
            ("n-127.0.0.1", Reach::Here),
            ("n-127.0.0.2", Reach::Live { .. })
        ]
    ));

    // Once B can't be reached, its state is only as last read.
    drop(b_servers);
    a.pull_round().await.unwrap();
    let status = a.api().status().await;
    assert_eq!(
        status.items[0].replication,
        Replication::Unconfirmed { oldest: Some(b_at) }
    );
    assert!(matches!(
        status.nodes[1].reach,
        Reach::Unreachable { read_at: Some(_) }
    ));
    let theirs = &status.items[0].replicas[1];
    assert_eq!(
        (theirs.state.clone(), theirs.confirmed_at),
        (Some(ReplicaState::Current), Some(b_at))
    );
}

#[tokio::test]
async fn status_flags_shared_names_and_names_nodes_to_upgrade() {
    use crate::api::Reach;

    let port = free_port().await;
    let newer = Router::new().route(
        protocol::HELLO_PATH,
        get(|| async {
            axum::Json(Hello {
                protocol: protocol::MAJOR + 1,
                heighliner: "9.0.0".into(),
            })
        }),
    );
    let listener = TcpListener::bind(("127.0.0.3", port)).await.unwrap();
    tokio::spawn(async move { axum::serve(listener, newer).await });
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.2", &["127.0.0.3"]), dir.path(), port)
        .await
        .unwrap();
    track(&daemon, "docs");
    track_here(
        &daemon,
        ItemId::from_u128(2),
        Replica::new(AbsPath::new("/srv/y").unwrap(), "docs", Role::Peer),
    );
    daemon.pull_round().await.unwrap();
    let status = daemon.api().status().await;
    assert!(status.items.iter().all(|item| item.duplicate_name));
    let newer = status
        .nodes
        .iter()
        .find(|node| node.node.as_str() == "n-127.0.0.3")
        .unwrap();
    assert_eq!(
        newer.reach,
        Reach::Incompatible {
            protocol: protocol::MAJOR + 1
        }
    );
}

#[test]
fn requests_may_name_the_daemon_by_address_or_magicdns_name() {
    let mut me = device("laptop", OWNER, "100.64.0.1");
    me.ips.push("fd7a:115c:a1e0::1".parse().unwrap());
    me.dns_name = "Laptop.tail.ts.net".into();
    let expected: BTreeSet<String> = [
        "100.64.0.1:7130",
        "[fd7a:115c:a1e0::1]:7130",
        "laptop.tail.ts.net:7130",
    ]
    .map(String::from)
    .into();
    assert_eq!(hosts(&me, 7130), expected);

    // Without MagicDNS, only by address.
    me.dns_name.clear();
    assert_eq!(hosts(&me, 7130).len(), 2);
}

#[tokio::test]
async fn a_hung_replica_doesnt_hold_up_listing_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    track(&daemon, "docs");
    let config = daemon.db().lock().unwrap().config();
    let outcomes = BTreeMap::from([(ITEM, Outcome::Configured)]);
    daemon.replicas.lock().unwrap().reconciled = Some(Arc::new(Reconciled {
        config,
        outcomes: Ok(outcomes),
    }));
    // As if an earlier listing were stuck on the Replica's filesystem.
    let gate: Arc<tokio::sync::Mutex<()>> = daemon
        .conflict_gates
        .lock()
        .unwrap()
        .entry(PathBuf::from("/srv/x"))
        .or_default()
        .clone();
    let stuck = gate.lock().await;
    let listed = daemon.conflicts().await.remove(&ITEM).unwrap();
    assert!(matches!(listed, Err(ActionError::Busy)), "{listed:?}");

    drop(stuck);
    let listed = daemon.conflicts().await.remove(&ITEM).unwrap();
    assert!(
        !matches!(listed, Err(ActionError::Busy | ActionError::Hung)),
        "{listed:?}"
    );
}

#[test]
fn only_an_absolute_home_is_shared() {
    let home = |var: &str| super::home(Some(var.to_owned())).map(|home| home.as_str().to_owned());
    assert_eq!(home("/home/alice/"), Some("/home/alice".into()));
    assert_eq!(home("/"), Some("/".into()));
    assert_eq!(home(""), None);
    assert_eq!(home("relative/home"), None);
    assert_eq!(home("/home/../root"), None);
    assert_eq!(super::home(None), None);
}

/// This Node's config file in `dir`.
fn config_file(dir: &std::path::Path) -> PathBuf {
    dir.join(config_file::DEFAULT_NAME)
}

/// Rereads `daemon`'s config file as two polls do, which a change takes;
/// returns whether that changed anything.
fn settle(daemon: &Daemon<Fake>) -> bool {
    let first = daemon.reload().unwrap();
    daemon.reload().unwrap() || first
}

#[tokio::test]
async fn a_missing_config_file_starts_with_the_replicas_held() {
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &[]);
    // Not until the first pull round, before which edits are refused.
    let daemon = Daemon::open_with(fake.clone(), dir.path(), config_file(dir.path()), 1)
        .await
        .unwrap();
    assert!(!config_file(dir.path()).exists());
    let replica = Replica::new(AbsPath::new("/srv/x").unwrap(), "docs", Role::Peer);
    let refused = daemon
        .api()
        .edit_for_another(&Edits::Replicas(vec![(ITEM, Change::Add(replica))]))
        .unwrap_err();
    assert!(refused.1.contains("once it has pulled"), "{}", refused.1);
    daemon.pull_round().await.unwrap();
    let text = fs::read_to_string(config_file(dir.path())).unwrap();
    assert!(!text.contains("[replicas"), "{text}");
    track(&daemon, "docs");
    daemon.save().unwrap();
    drop(daemon);

    // With saved state, from it, still after the first pull round.
    fs::remove_file(config_file(dir.path())).unwrap();
    let reopened = reopen(fake, dir.path()).await.unwrap();
    assert!(!config_file(dir.path()).exists());
    reopened.pull_round().await.unwrap();
    let text = fs::read_to_string(config_file(dir.path())).unwrap();
    assert!(text.contains(&format!("[replicas.{ITEM}]")), "{text}");
    assert!(text.contains("path = \"/srv/x\""), "{text}");
    assert!(
        reopened
            .db()
            .lock()
            .unwrap()
            .config()
            .items
            .contains_key(&ITEM)
    );
}

#[test]
fn database_changes_settle_locally_and_a_mistake_keeps_the_last_declaration() {
    let dir = tempfile::tempdir().unwrap();
    let path = config_file(dir.path());
    let file = ConfigFile::new(path.clone(), None);
    let mut db = ConfigDb::new(NodeId::new("a").unwrap(), Store::default());
    let text = "[databases.brain]\nid = 'dd7d9254-577f-44a8-a71c-2b25ec016a71'\n";
    fs::write(&path, text).unwrap();
    let mut declarations = Declarations::open(file, &mut db);
    let paused = |db: &ConfigDb| db.own().databases.values().next().map(|db| db.paused);
    assert_eq!(paused(&db), Some(false));
    fs::write(&path, format!("{text}paused = true\n")).unwrap();
    declarations.reload(&mut db, false);
    assert_eq!(paused(&db), Some(false));
    declarations.reload(&mut db, false);
    assert_eq!(paused(&db), Some(true));

    fs::write(&path, "[databases.brain]\nid = 'bad'").unwrap();
    declarations.reload(&mut db, true);
    assert!(declarations.error().unwrap().contains("databases.brain.id"));
    assert_eq!(paused(&db), Some(true));
    fs::write(&path, "").unwrap();
    declarations.reload(&mut db, true);
    assert_eq!(declarations.error(), None);
    assert_eq!(paused(&db), None);
}

#[tokio::test]
async fn status_lists_declared_databases_only_with_the_local_couchdb() {
    let dir = tempfile::tempdir().unwrap();
    let text = "[databases.notes]\nid = 'dd7d9254-577f-44a8-a71c-2b25ec016a71'\n";
    fs::write(config_file(dir.path()), text).unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    let status = daemon.api().status().await;
    assert!(status.databases.is_empty());
    let [problem] = &status.problems[..] else {
        panic!("{:?}", status.problems)
    };
    assert!(
        problem.text.contains("doesn't run its local CouchDB"),
        "{}",
        problem.text
    );

    // Not yet checked, so nothing about it is known.
    let couchdb = crate::couchdb::Client::at(
        std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
        crate::couchdb::test_instance::PASSWORD,
    );
    let daemon = daemon.with_databases(couchdb);
    let status = daemon.api().status().await;
    assert!(status.problems.is_empty(), "{:?}", status.problems);
    let [database] = &status.databases[..] else {
        panic!("{:?}", status.databases)
    };
    assert_eq!(database.name.as_str(), "notes");
    assert_eq!(database.checked, None);

    // A CouchDB that can't be set up is a problem only while a Database is
    // declared, and stops being one once it is set up.
    let failed = crate::couchdb::Error::Timeout;
    daemon.database_health.lock().unwrap().set_up(Err(&failed));
    let status = daemon.api().status().await;
    let [problem] = &status.problems[..] else {
        panic!("{:?}", status.problems)
    };
    assert!(
        problem
            .text
            .starts_with("can't read this Node's local CouchDB"),
        "{}",
        problem.text
    );
    fs::write(config_file(dir.path()), "").unwrap();
    assert!(settle(&daemon));
    let status = daemon.api().status().await;
    assert!(status.databases.is_empty());
    assert!(status.problems.is_empty(), "{:?}", status.problems);
    fs::write(config_file(dir.path()), text).unwrap();
    assert!(settle(&daemon));
    daemon.database_health.lock().unwrap().set_up(Ok(()));
    let status = daemon.api().status().await;
    assert!(status.problems.is_empty(), "{:?}", status.problems);
}

#[tokio::test]
async fn the_config_file_is_followed_as_it_changes() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    let path = config_file(dir.path());
    let held = |daemon: &Daemon<Fake>| {
        let config = daemon.db().lock().unwrap().config();
        config.items.get(&ITEM).map(|entry| entry.name().to_owned())
    };
    assert!(!settle(&daemon));

    // A change is followed once read the same twice, so that a file caught
    // halfway through being saved isn't.
    fs::write(
        &path,
        format!("[replicas.{ITEM}]\nname = \"docs\"\npath = \"/srv/docs\"\nrole = \"peer\"\n"),
    )
    .unwrap();
    assert!(!daemon.reload().unwrap());
    assert_eq!(held(&daemon), None);
    // Nor is it edited until then.
    let replica = Replica::new(AbsPath::new("/srv/x").unwrap(), "x", Role::Peer);
    let refused = daemon
        .api()
        .edit_for_another(&Edits::Replicas(vec![(
            ItemId::from_u128(2),
            Change::Add(replica),
        )]))
        .unwrap_err();
    assert!(refused.1.contains("changed since"), "{}", refused.1);
    assert!(daemon.reload().unwrap());
    assert_eq!(held(&daemon).as_deref(), Some("docs"));
    assert!(!settle(&daemon));

    // A mistake keeps the Replicas as they were, says why, and holds off
    // edits that would overwrite it.
    fs::write(&path, format!("[replicas.{ITEM}]\nname = \"notes\"\n")).unwrap();
    assert!(settle(&daemon));
    assert!(!settle(&daemon));
    assert_eq!(held(&daemon).as_deref(), Some("docs"));
    let status = daemon.api().status().await;
    assert!(
        status.problems[0]
            .text
            .starts_with("this Node's config file can't be used: ")
            && status.problems[0].text.contains("missing field `path`")
            && status.problems[0].about == crate::api::Subject::Fleet,
        "{:?}",
        status.problems
    );
    let refused = daemon.api().pause_item("docs", true).await.unwrap_err();
    assert_eq!(refused.0, StatusCode::CONFLICT, "{}", refused.1);
    assert!(fs::read_to_string(&path).unwrap().contains("notes"));

    // So does a missing file.
    fs::remove_file(&path).unwrap();
    assert!(settle(&daemon));
    assert_eq!(held(&daemon).as_deref(), Some("docs"));
    assert!(
        daemon.api().status().await.problems[0]
            .text
            .contains("is missing")
    );

    // Once the file is back, it is followed again.
    fs::write(&path, "").unwrap();
    assert!(settle(&daemon));
    assert_eq!(held(&daemon), None);
    assert!(daemon.api().status().await.problems.is_empty());
}

#[tokio::test]
async fn edits_go_to_the_node_that_owns_the_replica() {
    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Daemon::open(tailnet("127.0.0.1", &["127.0.0.2"]), a_dir.path(), port)
        .await
        .unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let b_servers = b.listen().await.unwrap();
    track(&a, "docs");
    b.pull_round().await.unwrap();
    edit_own(
        &b,
        vec![(ITEM, Change::Add(replica(AbsPath::new("/srv/b").unwrap())))],
    );
    a.pull_round().await.unwrap();

    a.api()
        .pause_replica("docs", "127.0.0.2", true)
        .await
        .unwrap();
    // In b's config file, and seen by a at once.
    let text = fs::read_to_string(config_file(b_dir.path())).unwrap();
    assert!(text.contains("paused = true"), "{text}");
    let b_node = NodeId::new("n-127.0.0.2").unwrap();
    assert!(a.db().lock().unwrap().config().items[&ITEM].replicas[&b_node].paused);

    // Its own Node checks the edit too.
    fs::write(config_file(b_dir.path()), "").unwrap();
    settle(&b);
    let refused = a.api().pause_replica("docs", "127.0.0.2", false).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.0, StatusCode::CONFLICT, "{}", refused.1);
    assert!(refused.1.starts_with("127.0.0.2: "), "{}", refused.1);

    // A Node that can't be reached can't have its Replicas edited.
    fs::write(config_file(b_dir.path()), text).unwrap();
    settle(&b);
    drop(b_servers);
    // Until its listener has closed, a connection would still be taken,
    // and then dropped.
    while tokio::net::TcpStream::connect(("127.0.0.2", port))
        .await
        .is_ok()
    {
        tokio::task::yield_now().await;
    }
    let refused = a
        .api()
        .pause_replica("docs", "127.0.0.2", false)
        .await
        .unwrap_err();
    assert_eq!(refused.0, StatusCode::SERVICE_UNAVAILABLE, "{}", refused.1);
    assert!(
        refused.1.contains("127.0.0.2 can't be reached")
            && refused
                .1
                .contains("edit its config file on 127.0.0.2 directly"),
        "{}",
        refused.1
    );
}

#[tokio::test]
async fn a_config_file_unusable_from_the_start_keeps_the_replicas_held() {
    let dir = tempfile::tempdir().unwrap();
    let fake = tailnet("127.0.0.1", &[]);
    let daemon = Daemon::open(fake.clone(), dir.path(), 1).await.unwrap();
    track(&daemon, "docs");
    daemon.save().unwrap();
    drop(daemon);

    fs::write(config_file(dir.path()), "[replicas.docs]\n").unwrap();
    let reopened = reopen(fake, dir.path()).await.unwrap();
    let store = reopened.db().lock().unwrap().store().clone();
    merge(
        &reopened.declarations,
        &reopened.db,
        reopened.backups.as_ref(),
        &store,
    );
    assert!(
        reopened
            .db()
            .lock()
            .unwrap()
            .config()
            .items
            .contains_key(&ITEM)
    );
    assert!(
        reopened.api().status().await.problems[0]
            .text
            .contains("config file can't be used")
    );
}

/// Gives `daemon` the records of a Replica of `ITEM` at `path` on `node`,
/// as if pulled from it.
fn replica_elsewhere(daemon: &Daemon<Fake>, node: &str, path: &str) {
    let node = NodeId::new(node).unwrap();
    let mut db = crate::config::ConfigDb::new(node.clone(), Store::default());
    db.merge(daemon.db().lock().unwrap().store(), Timestamp::now());
    let replica = db
        .config()
        .new_replica(ITEM, AbsPath::new(path).unwrap(), true)
        .unwrap();
    db.add_replica(Timestamp::now(), ITEM, &node, replica)
        .unwrap();
    daemon
        .db()
        .lock()
        .unwrap()
        .merge(db.store(), Timestamp::now());
}

#[tokio::test]
async fn a_node_gone_from_the_tailnet_has_its_replicas_removed_here() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    track(&daemon, "docs");
    replica_elsewhere(&daemon, "n-gone", "/srv/gone");

    let refused = daemon
        .api()
        .pause_replica("docs", "n-gone", true)
        .await
        .unwrap_err();
    assert!(refused.1.contains("can only be removed"), "{}", refused.1);
    // Pausing the Item leaves it out.
    daemon.api().pause_item("docs", true).await.unwrap();
    let status = daemon.api().status().await;
    let paused = |path: &str| {
        status.items[0]
            .replicas
            .iter()
            .find(|replica| replica.path == path)
            .unwrap()
            .paused
    };
    assert!(paused("/srv/x") && !paused("/srv/gone"));
    daemon.api().untrack("docs").await.unwrap();
    assert!(daemon.db().lock().unwrap().config().items.is_empty());
}

#[tokio::test]
async fn an_item_held_only_by_nodes_that_have_left_is_untracked_in_one_go() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::open(tailnet("127.0.0.1", &[]), dir.path(), 1)
        .await
        .unwrap();
    // A source on n-a and a mirror on n-b, neither on the tailnet: removing
    // the source alone would leave the mirror with no sender.
    let (a, b) = (NodeId::new("n-a").unwrap(), NodeId::new("n-b").unwrap());
    let mut db = crate::config::ConfigDb::new(a.clone(), Store::default());
    let source = Replica::new(AbsPath::new("/srv/a").unwrap(), "docs", Role::Source);
    db.track(Timestamp::now(), ITEM, &a, source).unwrap();
    let mirror = Replica::new(AbsPath::new("/srv/b").unwrap(), "docs", Role::Mirror);
    db.add_replica(Timestamp::now(), ITEM, &b, mirror).unwrap();
    daemon
        .db()
        .lock()
        .unwrap()
        .merge(db.store(), Timestamp::now());

    daemon.api().untrack("docs").await.unwrap();
    assert!(daemon.db().lock().unwrap().config().items.is_empty());
}

#[tokio::test]
async fn an_edit_some_nodes_cant_make_says_which_were_made() {
    let port = free_port().await;
    let dir = tempfile::tempdir().unwrap();
    // Nothing answers at 127.0.0.2 or 127.0.0.3.
    let daemon = Daemon::open(
        tailnet("127.0.0.1", &["127.0.0.2", "127.0.0.3"]),
        dir.path(),
        port,
    )
    .await
    .unwrap();
    track(&daemon, "docs");
    replica_elsewhere(&daemon, "n-127.0.0.2", "/srv/b");
    replica_elsewhere(&daemon, "n-127.0.0.3", "/srv/c");

    let refused = daemon.api().pause_item("docs", true).await.unwrap_err();
    assert_eq!(refused.0, StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        refused.1.contains("127.0.0.2 can't be reached")
            && refused.1.contains("127.0.0.3 can't be reached")
            && refused
                .1
                .ends_with("; the edits on the other Nodes were made"),
        "{}",
        refused.1
    );
    let refused = daemon
        .api()
        .pause_replica("docs", "127.0.0.2", true)
        .await
        .unwrap_err();
    assert!(!refused.1.contains("were made"), "{}", refused.1);
}

#[tokio::test]
async fn a_node_whose_state_was_lost_gets_its_replicas_back_from_the_others() {
    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Daemon::open(tailnet("127.0.0.1", &["127.0.0.2"]), a_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap();
    let b_servers = b.listen().await.unwrap();
    track(&a, "docs");
    b.pull_round().await.unwrap();
    edit_own(
        &b,
        vec![(ITEM, Change::Add(replica(AbsPath::new("/srv/b").unwrap())))],
    );
    a.pull_round().await.unwrap();
    drop((b_servers, b));
    let b_node = NodeId::new("n-127.0.0.2").unwrap();

    // b starts again with nothing: no state, no config file.
    let lost = tempfile::tempdir().unwrap();
    let b = Daemon::open_with(
        tailnet("127.0.0.2", &["127.0.0.1"]),
        lost.path(),
        config_file(lost.path()),
        port,
    )
    .await
    .unwrap();
    assert!(!config_file(lost.path()).exists());
    b.pull_round().await.unwrap();
    let text = fs::read_to_string(config_file(lost.path())).unwrap();
    assert!(text.contains("path = \"/srv/b\""), "{text}");
    assert!(
        b.db().lock().unwrap().config().items[&ITEM]
            .replicas
            .contains_key(&b_node)
    );
}

#[test]
fn backups_show_how_they_went_and_their_problems() {
    use crate::backup::retention::RetentionRun;
    use crate::backup::run::DestinationRun;
    use crate::backup::{Backup, BackupName, BackupStates};

    let node = |id: &str| NodeId::new(id).unwrap();
    let (alpha, nas, gone, old, away) = (
        node("n-alpha"),
        node("n-nas"),
        node("n-gone"),
        node("n-old"),
        node("n-away"),
    );
    let peers = ["alpha", "nas", "old", "away"].map(|name| device(name, OWNER, "127.0.0.1"));
    let mut devices: BTreeMap<_, _> = peers.iter().map(|peer| (peer.id.clone(), peer)).collect();
    let name = |name: &str| BackupName::new(name).unwrap();
    let backup = |destinations: &[&str]| {
        let destinations = destinations.iter().map(|d| d.parse().unwrap()).collect();
        Backup::new(vec![AbsPath::new("/a").unwrap()], destinations)
    };
    let mut config = Config::default();
    config.backups.insert(
        alpha.clone(),
        BTreeMap::from([
            (name("docs"), backup(&["nas:/b", "alpha:/local"])),
            (name("first"), backup(&["nas:/b"])),
            (name("local"), backup(&["alpha:/local"])),
            (name("new"), backup(&["nas:/b"])),
            (name("slow"), backup(&["nas:/b"])),
            (name("stale"), backup(&["nas:/b", "old:/b"])),
        ]),
    );
    for node in [&old, &away] {
        config.backups.insert(
            node.clone(),
            BTreeMap::from([(name("docs"), backup(&["nas:/b"]))]),
        );
    }
    config.backups.insert(
        gone.clone(),
        BTreeMap::from([(name("docs"), backup(&["nas:/b"]))]),
    );
    config.departed.insert(gone.clone());

    let hour = std::time::Duration::from_secs(60 * 60);
    let at = Timestamp::from_millis(1_000_000_000);
    let now = at.saturating_add(48 * hour);
    let ok = DestinationRun {
        miss: None,
        at,
        error: None,
        missing: None,
        failures: 0,
        snapshot_at: Some(at),
        next_due: Some(at.saturating_add(hour)),
    };
    let failed = DestinationRun {
        error: Some("the receiver refused".into()),
        failures: 2,
        ..ok.clone()
    };
    // Its next snapshot was due 23 hours ago, but it is tried again.
    let slow = DestinationRun {
        at: now,
        failures: 1,
        next_due: Some(at.saturating_add(25 * hour)),
        ..failed.clone()
    };
    // Its first try failed, as often before the receiver has heard of it.
    let first = DestinationRun {
        at: now,
        failures: 1,
        snapshot_at: None,
        next_due: None,
        ..failed.clone()
    };
    let mine = BackupStates {
        runs: BTreeMap::from([
            (
                name("docs"),
                BTreeMap::from([
                    ("nas:/b".parse().unwrap(), failed.clone()),
                    ("alpha:/local".parse().unwrap(), ok.clone()),
                ]),
            ),
            (
                name("first"),
                BTreeMap::from([("nas:/b".parse().unwrap(), first)]),
            ),
            (
                name("local"),
                BTreeMap::from([("alpha:/local".parse().unwrap(), ok.clone())]),
            ),
            (
                name("slow"),
                BTreeMap::from([("nas:/b".parse().unwrap(), slow)]),
            ),
            (
                name("stale"),
                BTreeMap::from([
                    ("nas:/b".parse().unwrap(), ok.clone()),
                    ("old:/b".parse().unwrap(), ok.clone()),
                ]),
            ),
        ]),
        unscheduled: BTreeMap::from([(name("new"), "schedule \"x\" isn't one".into())]),
        retention: BTreeMap::new(),
    };
    let mut remote = Remote::default();
    let nas_states = protocol::NodeStates {
        apps: None,
        clouds: None,
        states: BTreeMap::new(),
        backups: Some(BackupStates {
            retention: BTreeMap::from([(
                AbsPath::new("/b/n-alpha").unwrap(),
                RetentionRun {
                    at,
                    error: Some("permission denied".into()),
                    failures: 1,
                },
            )]),
            ..BackupStates::default()
        }),
    };
    remote.states.insert(nas.clone(), (at, nas_states));
    // A Node of a version that doesn't say how its Backups go.
    remote
        .states
        .insert(old.clone(), (at, protocol::NodeStates::default()));
    // A Node that is off, whose snapshot was recent when it was last read.
    let away_states = protocol::NodeStates {
        apps: None,
        clouds: None,
        states: BTreeMap::new(),
        backups: Some(BackupStates {
            runs: BTreeMap::from([(
                name("docs"),
                BTreeMap::from([("nas:/b".parse().unwrap(), ok.clone())]),
            )]),
            ..BackupStates::default()
        }),
    };
    remote.states.insert(away.clone(), (at, away_states));

    let (backups, problems) =
        api::backup_status(&config, &alpha, Some(&mine), &remote, &devices, now);
    assert_eq!(
        problems,
        [
            "backup docs on alpha couldn't take a snapshot at nas:/b (2 tries in a row): the receiver refused",
            "backup docs on alpha has no recent snapshot on another Node",
            "backup local on alpha keeps its snapshots only on alpha, so they'd be lost with it; add a destination on another Node",
            "backup new on alpha can't run: schedule \"x\" isn't one",
            "backup stale on alpha has no recent snapshot on another Node",
            "nas couldn't apply retention in /b/n-alpha: permission denied",
        ]
    );
    // An offline receiver still shows its runs and retention problems.
    let mut offline = peers[1].clone();
    offline.online = Some(false);
    devices.insert(nas.clone(), &offline);
    let (offline_backups, offline_problems) =
        api::backup_status(&config, &alpha, Some(&mine), &remote, &devices, now);
    assert!(offline_backups[1].destinations[0].receiver_offline);
    assert_eq!(offline_backups[1].destinations[0].run, Some(failed.clone()));
    assert_eq!(
        offline_problems,
        [
            "backup docs on alpha couldn't take a snapshot at nas:/b (2 tries in a row): the receiver refused",
            "backup local on alpha keeps its snapshots only on alpha, so they'd be lost with it; add a destination on another Node",
            "backup new on alpha can't run: schedule \"x\" isn't one",
            "backup stale on alpha has no recent snapshot on another Node",
            "nas couldn't apply retention in /b/n-alpha: permission denied",
        ]
    );
    let mut unanswered = mine.clone();
    let run = unanswered
        .runs
        .get_mut(&name("docs"))
        .unwrap()
        .get_mut(&"nas:/b".parse().unwrap())
        .unwrap();
    run.error = Some("the receiver at 127.0.0.1:7131 isn't answering".into());
    let (_, waiting) =
        api::backup_status(&config, &alpha, Some(&unanswered), &remote, &devices, now);
    assert_eq!(waiting, offline_problems[1..]);
    let mut unknown = peers[1].clone();
    unknown.online = None;
    devices.insert(nas.clone(), &unknown);
    assert_eq!(
        api::backup_status(&config, &alpha, Some(&mine), &remote, &devices, now).1,
        problems
    );
    let (_, resumed) =
        api::backup_status(&config, &alpha, Some(&unanswered), &remote, &devices, now);
    assert!(resumed[0].contains("isn't answering"));
    devices.insert(nas.clone(), &peers[1]);
    let run = unanswered
        .runs
        .get_mut(&name("docs"))
        .unwrap()
        .get_mut(&"nas:/b".parse().unwrap())
        .unwrap();
    run.miss = Some(crate::backup::run::Miss::Offline { tries: 2 });
    run.failures = 0;
    let (_, rejoined) =
        api::backup_status(&config, &alpha, Some(&unanswered), &remote, &devices, now);
    assert_eq!(rejoined, waiting);
    // A waiting receiver with no snapshot cannot cover for a stale one.
    let stale = unanswered.runs.get_mut(&name("stale")).unwrap();
    let nas_run = stale.get_mut(&"nas:/b".parse().unwrap()).unwrap();
    nas_run.error = Some("timeout".into());
    nas_run.miss = Some(crate::backup::run::Miss::Offline { tries: 2 });
    nas_run.snapshot_at = None;
    nas_run.next_due = None;
    let (_, mixed) = api::backup_status(&config, &alpha, Some(&unanswered), &remote, &devices, now);
    assert_eq!(mixed, waiting);
    // Every Backup is shown, a departed Node's too, with no problem.
    let shown: Vec<(&str, &str)> = backups
        .iter()
        .map(|backup| (backup.node.as_str(), backup.name.as_str()))
        .collect();
    assert_eq!(
        shown,
        [
            ("n-gone", "docs"),
            ("n-alpha", "docs"),
            ("n-alpha", "first"),
            ("n-alpha", "local"),
            ("n-alpha", "new"),
            ("n-alpha", "slow"),
            ("n-alpha", "stale"),
            ("n-away", "docs"),
            ("n-old", "docs"),
        ]
    );
    let docs = &backups[1];
    assert_eq!(docs.read_at, None);
    assert!(docs.reported);
    assert_eq!(docs.destinations[0].run, Some(failed));
    assert!(docs.destinations[0].off_node);
    assert!(!docs.destinations[1].off_node);
    assert_eq!(
        docs.destinations[0]
            .retention
            .as_ref()
            .unwrap()
            .error
            .as_deref(),
        Some("permission denied")
    );
    assert!(backups[0].departed);
    let unsaid = &backups[8];
    assert_eq!((unsaid.read_at, unsaid.reported), (Some(at), false));

    // Another Node's Backups are shown as last read, and a Node never read
    // makes no problem.
    let (backups, problems) = api::backup_status(&config, &nas, None, &remote, &devices, now);
    assert_eq!(
        problems,
        ["nas couldn't apply retention in /b/n-alpha: permission denied"]
    );
    assert_eq!(backups[1].read_at, None);
    assert!(!backups[1].reported);
    assert_eq!(backups[1].destinations[0].run, None);
}

#[tokio::test]
async fn backup_config_changes_signal_backups_on_reload_and_pull() {
    use crate::record::{Content, RecordKey, Store};

    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Daemon::open(tailnet("127.0.0.1", &["127.0.0.2"]), a_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let backups = Backups::open(b_dir.path(), crate::backup::DEFAULT_PORT, None, None).unwrap();
    let mut woke = backups.subscribe_config_changed();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap()
        .with_backups(backups);

    // Reloading a config file that only changes replicas doesn't wake Backups.
    fs::write(
        config_file(b_dir.path()),
        format!("[replicas.{ITEM}]\nname = \"docs\"\npath = \"/srv/docs\"\nrole = \"peer\"\n"),
    )
    .unwrap();
    assert!(settle(&b));
    assert!(!woke.has_changed().unwrap());

    // Reloading a Backup change wakes Backups.
    fs::write(
        config_file(b_dir.path()),
        format!(
            "[replicas.{ITEM}]\nname = \"docs\"\npath = \"/srv/docs\"\nrole = \"peer\"\n\n[backups.local]\npaths = [\"/srv/docs\"]\ndestinations = [\"nas:/srv/bak\"]\n"
        ),
    )
    .unwrap();
    assert!(settle(&b));
    assert!(woke.has_changed().unwrap());
    woke.borrow_and_update();

    // Pulling when the peer has no Backup changes doesn't wake Backups.
    track(&a, "docs");
    b.pull_round().await.unwrap();
    assert!(!woke.has_changed().unwrap());

    // Pulling a peer's new Backup wakes Backups.
    fs::write(
        config_file(a_dir.path()),
        "[backups.docs]\npaths = [\"/srv/a\"]\ndestinations = [\"nas:/srv/bak\"]\n",
    )
    .unwrap();
    assert!(settle(&a));
    b.pull_round().await.unwrap();
    assert!(woke.has_changed().unwrap());
    woke.borrow_and_update();

    // Pulling again with no change stays quiet.
    b.pull_round().await.unwrap();
    assert!(!woke.has_changed().unwrap());

    // Merging an unreadable Backup record and later tombstoning it both wake Backups.
    let key = RecordKey {
        kind: BACKUP_KIND.to_owned(),
        id: "n-127.0.0.1/future".to_owned(),
    };
    let mut store = Store::default();
    let t1 = Timestamp::now().saturating_add(Duration::from_secs(1));
    let t2 = Timestamp::now().saturating_add(Duration::from_secs(2));
    store.insert(
        key.clone(),
        Hlc {
            wall: t1,
            counter: 0,
            node: NodeId::new("n-127.0.0.1").unwrap(),
        },
        Content::Live {
            schema: crate::config::SCHEMA + 1,
            fields: serde_json::Map::new(),
        },
    );
    merge(&b.declarations, &b.db, b.backups.as_ref(), &store);
    assert!(b.db.lock().unwrap().config().has_unreadable_backups());
    assert!(woke.has_changed().unwrap());
    woke.borrow_and_update();

    store.insert(
        key,
        Hlc {
            wall: t2,
            counter: 0,
            node: NodeId::new("n-127.0.0.1").unwrap(),
        },
        Content::Deleted,
    );
    merge(&b.declarations, &b.db, b.backups.as_ref(), &store);
    assert!(!b.db.lock().unwrap().config().has_unreadable_backups());
    assert!(woke.has_changed().unwrap());
}

#[tokio::test]
async fn database_declarations_survive_disconnection_and_restore_a_missing_config() {
    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a_net = tailnet("127.0.0.1", &["127.0.0.2"]);
    let b_net = tailnet("127.0.0.2", &["127.0.0.1"]);
    let text = "[databases.notes]\nid = 'dd7d9254-577f-44a8-a71c-2b25ec016a71'\npaused = true\n";
    fs::write(config_file(a_dir.path()), text).unwrap();
    let a = Daemon::open(a_net.clone(), a_dir.path(), port)
        .await
        .unwrap();
    let a_node = a.db().lock().unwrap().node().clone();
    let own = a.db().lock().unwrap().own();
    let mut servers = a.listen().await.unwrap();
    let b = Daemon::open(b_net.clone(), b_dir.path(), port)
        .await
        .unwrap();
    let _b_servers = b.listen().await.unwrap();
    b.pull_round().await.unwrap();
    servers.shutdown().await;
    drop(a);
    assert!(b.pull_round().await.unwrap().pulled.is_empty());
    assert_eq!(
        b.db().lock().unwrap().config().databases[&a_node],
        own.databases
    );

    // The same Node starts without either its config file or saved state.
    let fresh = tempfile::tempdir().unwrap();
    let path = config_file(fresh.path());
    let restored = Daemon::open_with(a_net, fresh.path(), path.clone(), port)
        .await
        .unwrap();
    restored.pull_round().await.unwrap();
    let file = ConfigFile::new(path, None);
    assert_eq!(file.parse(&file.read().unwrap().unwrap()).unwrap(), own);

    let request = crate::api::Forget {
        node: a_node.clone(),
        confirm: true,
    };
    assert!(b.api().forget(&request).await.is_err());
    b_net.remove_device(&a_node);
    assert!(
        b.api()
            .status()
            .await
            .nodes
            .iter()
            .any(|n| n.node == a_node && n.departed)
    );
    b.api().forget(&request).await.unwrap();
    assert!(b.db().lock().unwrap().config().databases.is_empty());
    restored.pull_round().await.unwrap();
    assert_eq!(restored.db().lock().unwrap().own(), own);
}

/// What `daemon`'s records say `node` declares: each local name's UUID and
/// whether it is paused.
fn databases_of(daemon: &Daemon<Fake>, node: &str) -> Vec<(String, String, bool)> {
    let config = daemon.db().lock().unwrap().config();
    let node = NodeId::new(node).unwrap();
    config
        .databases
        .get(&node)
        .into_iter()
        .flatten()
        .map(|(name, db)| (name.to_string(), db.id.to_string(), db.paused))
        .collect()
}

#[tokio::test]
async fn database_declarations_are_edited_on_the_node_that_declares_them() {
    use crate::api::{AddDatabase, CreateDatabase};
    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Daemon::open(tailnet("127.0.0.1", &["127.0.0.2"]), a_dir.path(), port)
        .await
        .unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let _b_servers = b.listen().await.unwrap();
    let create = |name: &str, node: Option<&str>| CreateDatabase {
        name: name.to_owned(),
        node: node.map(str::to_owned),
        id: None,
    };
    let add = |node: Option<&str>, name: Option<&str>| AddDatabase {
        node: node.map(str::to_owned),
        name: name.map(str::to_owned),
    };
    let comment = "# Kept through edits.\n";
    fs::write(config_file(a_dir.path()), comment).unwrap();
    settle(&a);

    // A new Database gets a fresh UUID, in the file of the Node it's on.
    let brain = a
        .api()
        .create_database(create("brain", None))
        .await
        .unwrap();
    let other = a
        .api()
        .create_database(create("other", None))
        .await
        .unwrap();
    assert_ne!(brain.id, other.id);
    let text = fs::read_to_string(config_file(a_dir.path())).unwrap();
    assert!(
        text.starts_with(comment)
            && text.contains(&format!("[databases.brain]\nid = \"{}\"\n", brain.id)),
        "{text}"
    );
    let id = brain.id.to_string();
    assert_eq!(
        databases_of(&a, "n-127.0.0.1"),
        [
            ("brain".into(), id.clone(), false),
            ("other".into(), other.id.to_string(), false)
        ]
    );
    // An edit leaves nothing for a reload to change.
    assert!(!settle(&a));

    // Names are checked: a valid one, not used for another Database.
    let refused = a.api().create_database(create("Brain", None)).await;
    assert_eq!(refused.unwrap_err().0, StatusCode::BAD_REQUEST);
    b.pull_round().await.unwrap();
    let refused = b.api().create_database(create("brain", None)).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.0, StatusCode::CONFLICT, "{}", refused.1);
    assert!(
        refused.1.contains(&format!(
            "n-127.0.0.1 already uses the name brain for database {id}"
        )),
        "{}",
        refused.1
    );

    // Added to another Node by its UUID, under the name it was asked by,
    // in that Node's file, and seen here at once.
    let added = a
        .api()
        .add_database("brain", add(Some("127.0.0.2"), None))
        .await
        .unwrap();
    assert_eq!((added.id, added.name.as_str()), (brain.id, "brain"));
    let b_text = fs::read_to_string(config_file(b_dir.path())).unwrap();
    assert!(b_text.contains(&format!("id = \"{id}\"")), "{b_text}");
    assert_eq!(
        databases_of(&a, "n-127.0.0.2"),
        [("brain".into(), id.clone(), false)]
    );
    // The Node declaring it refuses it twice, under any name.
    let refused = a
        .api()
        .add_database(&id, add(Some("127.0.0.2"), Some("again")))
        .await
        .unwrap_err();
    assert_eq!(refused.0, StatusCode::CONFLICT, "{}", refused.1);
    assert!(
        refused.1.starts_with("127.0.0.2: ") && refused.1.contains("already declares database"),
        "{}",
        refused.1
    );
    // Nor is another Database's name taken.
    let refused = b
        .api()
        .add_database(&other.id.to_string(), add(None, Some("brain")))
        .await
        .unwrap_err();
    assert_eq!(refused.0, StatusCode::CONFLICT, "{}", refused.1);
    // Only Databases a Node declares can be added.
    for unknown in ["nope", "c174f5fb-bb79-4b9e-aece-f37ab5b866ba"] {
        let refused = b.api().add_database(unknown, add(None, None)).await;
        assert_eq!(refused.unwrap_err().0, StatusCode::NOT_FOUND, "{unknown}");
    }

    // Paused everywhere, then resumed on one Node.
    a.api()
        .pause_database_everywhere("brain", true)
        .await
        .unwrap();
    for (daemon, node) in [(&a, "n-127.0.0.1"), (&a, "n-127.0.0.2")] {
        assert_eq!(
            databases_of(daemon, node)[0],
            ("brain".into(), id.clone(), true)
        );
    }
    a.api()
        .pause_database(&id, "127.0.0.2", false)
        .await
        .unwrap();
    assert_eq!(
        databases_of(&a, "n-127.0.0.2"),
        [("brain".into(), id.clone(), false)]
    );
    assert!(databases_of(&a, "n-127.0.0.1")[0].2);

    // An edit waits for a change to the file to be read.
    let a_text = fs::read_to_string(config_file(a_dir.path())).unwrap();
    fs::write(config_file(a_dir.path()), format!("{a_text}# Changed.\n")).unwrap();
    let refused = a.api().pause_database("brain", "127.0.0.1", false).await;
    assert!(refused.unwrap_err().1.contains("changed since"));
    settle(&a);

    // A name two Databases have is ambiguous; their UUIDs aren't.
    let b_text = fs::read_to_string(config_file(b_dir.path())).unwrap();
    let twin = "c174f5fb-bb79-4b9e-aece-f37ab5b866ba";
    fs::write(
        config_file(b_dir.path()),
        format!("{b_text}\n[databases.other]\nid = \"{twin}\"\n"),
    )
    .unwrap();
    settle(&b);
    a.pull_round().await.unwrap();
    let refused = a.api().pause_database_everywhere("other", true).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.0, StatusCode::CONFLICT, "{}", refused.1);
    assert!(
        refused
            .1
            .contains("2 databases are named other; use one of their UUIDs: ")
            && refused.1.contains(&format!("{twin} on n-127.0.0.2"))
            && refused.1.contains(&format!("{} on n-127.0.0.1", other.id)),
        "{}",
        refused.1
    );
    // On a named Node, its own local name is unambiguous.
    a.api()
        .pause_database("other", "127.0.0.2", true)
        .await
        .unwrap();
    assert!(databases_of(&a, "n-127.0.0.2")[1].2);
    assert!(!databases_of(&a, "n-127.0.0.1")[1].2);
    a.api()
        .pause_database_everywhere(twin, false)
        .await
        .unwrap();
    a.api().pause_database_everywhere(twin, true).await.unwrap();
    assert!(databases_of(&a, "n-127.0.0.2")[1].2);

    // Removing a declaration takes it out of only that Node's file, and
    // only one that Node has.
    a.api().remove_database("brain", "127.0.0.2").await.unwrap();
    let b_text = fs::read_to_string(config_file(b_dir.path())).unwrap();
    assert!(!b_text.contains(&id), "{b_text}");
    assert_eq!(databases_of(&a, "n-127.0.0.2")[0].0, "other");
    assert_eq!(databases_of(&a, "n-127.0.0.1")[0].0, "brain");
    let refused = a.api().remove_database(&id, "127.0.0.2").await;
    let refused = refused.unwrap_err();
    assert!(
        refused.1.contains("doesn't declare database"),
        "{}",
        refused.1
    );
    a.api().remove_database("brain", "127.0.0.1").await.unwrap();
    let a_text = fs::read_to_string(config_file(a_dir.path())).unwrap();
    assert!(
        a_text.starts_with(comment) && !a_text.contains(&id),
        "{a_text}"
    );
}

#[tokio::test]
async fn databases_join_by_uuid_under_any_name_and_survive_their_last_declaration() {
    use crate::api::{AddDatabase, CreateDatabase};
    let port = free_port().await;
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a_net = tailnet("127.0.0.1", &["127.0.0.2"]);
    let a = Daemon::open(a_net.clone(), a_dir.path(), port)
        .await
        .unwrap();
    let b = Daemon::open(tailnet("127.0.0.2", &["127.0.0.1"]), b_dir.path(), port)
        .await
        .unwrap();
    let _a_servers = a.listen().await.unwrap();
    let _b_servers = b.listen().await.unwrap();
    let add = |node: Option<&str>, name: Option<&str>| AddDatabase {
        node: node.map(str::to_owned),
        name: name.map(str::to_owned),
    };

    // A name that reads as a UUID would only ever be taken for one.
    let uuid_like = CreateDatabase {
        name: "dd7d9254-577f-44a8-a71c-2b25ec016a71".into(),
        node: None,
        id: None,
    };
    let refused = a.api().create_database(uuid_like).await.unwrap_err();
    assert_eq!(refused.0, StatusCode::BAD_REQUEST, "{}", refused.1);
    let create = CreateDatabase {
        name: "brain".into(),
        node: None,
        id: None,
    };
    let brain = a.api().create_database(create).await.unwrap();
    let id = brain.id.to_string();

    // Local names differ; edits reach each Node's own by UUID.
    a.api()
        .add_database("brain", add(Some("127.0.0.2"), Some("notes")))
        .await
        .unwrap();
    assert_eq!(
        databases_of(&a, "n-127.0.0.2"),
        [("notes".into(), id.clone(), false)]
    );
    a.api()
        .pause_database_everywhere("brain", true)
        .await
        .unwrap();
    assert!(databases_of(&a, "n-127.0.0.1")[0].2 && databases_of(&a, "n-127.0.0.2")[0].2);
    a.api().remove_database("notes", "127.0.0.2").await.unwrap();
    assert!(databases_of(&a, "n-127.0.0.2").is_empty());

    // Once no Node declares it, its UUID brings it back, as a new
    // Database, which a UUID still declared can't be.
    let again = |id: Option<crate::database::DatabaseId>| CreateDatabase {
        name: "brain".into(),
        node: None,
        id,
    };
    let refused = a.api().create_database(again(Some(brain.id))).await;
    assert_eq!(refused.unwrap_err().0, StatusCode::CONFLICT);
    a.api().remove_database(&id, "127.0.0.1").await.unwrap();
    // Joining needs a Node that declares it, so a mistyped UUID is refused,
    // saying how to declare it again.
    for name in [None, Some("brain")] {
        let refused = a.api().add_database(&id, add(None, name)).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.0, StatusCode::NOT_FOUND, "{}", refused.1);
        assert!(
            refused.1.contains("create it with that UUID"),
            "{}",
            refused.1
        );
    }
    let restored = a
        .api()
        .create_database(again(Some(brain.id)))
        .await
        .unwrap();
    assert_eq!(restored.id, brain.id);
    assert_eq!(
        databases_of(&a, "n-127.0.0.1"),
        [("brain".into(), id.clone(), false)]
    );

    // A Node that has left is left out of edits of the others, and its
    // declarations are removed only by forgetting it.
    b.pull_round().await.unwrap();
    b.api().add_database(&id, add(None, None)).await.unwrap();
    a.pull_round().await.unwrap();
    let b_node = NodeId::new("n-127.0.0.2").unwrap();
    a_net.remove_device(&b_node);
    a.api().pause_database_everywhere(&id, true).await.unwrap();
    assert!(databases_of(&a, "n-127.0.0.1")[0].2);
    assert!(!databases_of(&a, "n-127.0.0.2")[0].2);
    let refused = a
        .api()
        .remove_database(&id, "n-127.0.0.2")
        .await
        .unwrap_err();
    assert_eq!(refused.0, StatusCode::CONFLICT, "{}", refused.1);
    assert!(refused.1.contains("by forgetting it"), "{}", refused.1);
}
