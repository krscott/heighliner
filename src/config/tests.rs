use proptest::prelude::*;
use serde_json::json;

use super::*;
use crate::hlc::Hlc;
use crate::model::{DeviceId, Direction, ExcludePattern};

const ITEM: ItemId = ItemId::from_u128(1);
const OTHER: ItemId = ItemId::from_u128(2);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

fn node(id: &str) -> NodeId {
    NodeId::new(id).unwrap()
}

fn with_role(p: &str, role: Role) -> Replica {
    Replica::new(AbsPath::new(p).unwrap(), "x", role)
}

fn peer(p: &str) -> Replica {
    with_role(p, Role::Peer)
}

fn mirror(p: &str) -> Replica {
    with_role(p, Role::Mirror)
}

fn source(p: &str) -> Replica {
    with_role(p, Role::Source)
}

fn t(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn assert_nothing_tracked(config: &Config) {
    assert!(config.items.is_empty(), "{config:?}");
    assert_eq!(config.problems, []);
}

fn db(id: &str) -> ConfigDb {
    ConfigDb::new(node(id), Store::default())
}

fn sync(a: &mut ConfigDb, b: &mut ConfigDb, now: Timestamp) {
    let a_store = a.store().clone();
    assert_eq!(b.merge(&a_store, now), 0);
    let b_store = b.store().clone();
    assert_eq!(a.merge(&b_store, now), 0);
}

fn would_cause(problem: Problem) -> Result<(), EditError> {
    Err(EditError::WouldCause(problem))
}

/// Adds a Replica of `item` on `on`, as the API does.
fn add(
    db: &mut ConfigDb,
    now: Timestamp,
    item: ItemId,
    on: &str,
    p: &str,
    mirror: bool,
) -> Result<(), EditError> {
    let replica = db
        .config()
        .new_replica(item, AbsPath::new(p).unwrap(), mirror)
        .expect("the item exists");
    db.add_replica(now, item, &node(on), replica)
}

#[test]
fn direction_follows_from_the_roles() {
    let mut a = db("a");
    a.track(t(1), ITEM, &node("a"), source("/srv")).unwrap();
    add(&mut a, t(2), ITEM, "b", "/srv", false).unwrap();

    let config = a.config();
    let entry = &config.items[&ITEM];
    assert_eq!(entry.role(&node("a")), Some(Role::Source));
    // A new Replica of a one-way Item is a mirror.
    assert_eq!(entry.role(&node("b")), Some(Role::Mirror));
    assert_eq!(entry.role(&node("c")), None);
    assert_eq!(
        entry.direction(),
        Some(Direction::OneWay { source: node("a") })
    );
    assert_eq!(config.problems, []);

    // The mirror stays a mirror when the source becomes a peer.
    a.update_replica(t(3), ITEM, &node("a"), |r| r.role = Role::Peer)
        .unwrap();
    let entry = &a.config().items[&ITEM];
    assert_eq!(entry.direction(), Some(Direction::TwoWay));
    assert_eq!(entry.role(&node("b")), Some(Role::Mirror));
}

#[test]
fn mixed_roles_are_refused_and_reported() {
    let mut a = db("a");
    a.track(t(1), ITEM, &node("a"), source("/x")).unwrap();
    let mixed = || would_cause(Problem::MixedRoles { item: ITEM });
    assert_eq!(a.add_replica(t(2), ITEM, &node("b"), peer("/x")), mixed());
    assert_eq!(a.add_replica(t(2), ITEM, &node("b"), source("/x")), mixed());

    // Merged from Nodes that didn't see each other's Replicas, it's kept.
    let mut b = db("b");
    b.add_replica(t(2), ITEM, &node("b"), peer("/x")).unwrap();
    sync(&mut a, &mut b, t(3));
    let config = a.config();
    assert_eq!(config.problems, [Problem::MixedRoles { item: ITEM }]);
    assert_eq!(config.items[&ITEM].direction(), None);
    a.update_replica(t(4), ITEM, &node("a"), |r| r.role = Role::Peer)
        .unwrap();
    assert_eq!(a.config().problems, []);
}

#[test]
fn edits_that_leave_no_sender_are_refused() {
    let mut a = db("a");
    let no_sender = || would_cause(Problem::NoSender { item: ITEM });
    assert_eq!(a.track(t(1), ITEM, &node("a"), mirror("/x")), no_sender());

    a.track(t(1), ITEM, &node("a"), peer("/x")).unwrap();
    add(&mut a, t(2), ITEM, "b", "/x", true).unwrap();
    assert_eq!(
        a.update_replica(t(3), ITEM, &node("a"), |r| r.role = Role::Mirror),
        no_sender()
    );
    assert_eq!(a.remove_replica(t(3), ITEM, &node("a")), no_sender());

    let mut declared = a.own();
    declared.backups.insert(
        BackupName::new("docs").unwrap(),
        Backup::new(
            vec![AbsPath::new("/x").unwrap()],
            vec!["b:/srv/backups".parse().unwrap()],
        ),
    );
    a.declare(t(3), &declared);
    let mut b = db("b");
    sync(&mut a, &mut b, t(3));
    assert_eq!(b.forget(t(3), &node("a")), no_sender());
    assert_eq!(b.config().backups, a.config().backups);
    assert_eq!(b.config().items, a.config().items);

    // Removing every Replica untracks the Item instead.
    a.untrack(t(4), ITEM).unwrap();
    assert_nothing_tracked(&a.config());
}

#[test]
fn edits_that_overlap_are_refused() {
    let mut a = db("a");
    a.track(t(1), ITEM, &node("a"), peer("/srv")).unwrap();
    let overlap = || {
        would_cause(Problem::Overlap {
            node: node("a"),
            items: [ITEM, OTHER],
        })
    };
    assert_eq!(
        a.track(t(2), OTHER, &node("a"), peer("/srv/sub")),
        overlap()
    );
    a.track(t(2), OTHER, &node("b"), peer("/srv/sub")).unwrap();
    assert_eq!(add(&mut a, t(3), OTHER, "a", "/", false), overlap());
    add(&mut a, t(3), OTHER, "a", "/other", false).unwrap();
}

#[test]
fn merged_overlap_is_reported_and_editable() {
    let (mut a, mut b) = (db("a"), db("b"));
    a.track(t(1), ITEM, &node("a"), peer("/srv")).unwrap();
    b.track(t(1), OTHER, &node("a"), peer("/srv/sub")).unwrap();
    sync(&mut a, &mut b, t(2));
    assert_eq!(
        a.config().problems,
        [
            Problem::DuplicateName {
                name: "x".into(),
                items: vec![ITEM, OTHER]
            },
            Problem::Overlap {
                node: node("a"),
                items: [ITEM, OTHER],
            }
        ]
    );
    // Edits that don't add a Problem are still allowed.
    a.apply(
        t(3),
        &[Edit {
            item: OTHER,
            node: node("a"),
            change: Change::Pause(true),
        }],
    )
    .unwrap();
}

#[test]
fn replicas_that_disagree_are_reported() {
    let (mut a, mut c) = (db("a"), db("c"));
    a.track(t(1), ITEM, &node("a"), peer("/x")).unwrap();
    add(&mut a, t(2), ITEM, "b", "/x", false).unwrap();
    // c adds its Replica without having seen the others.
    let mut other = peer("/x");
    other.name = "y".into();
    other.excludes = vec![ExcludePattern::new("*.tmp").unwrap()];
    other.retention_days = NonZeroU32::new(7);
    c.add_replica(t(3), ITEM, &node("c"), other).unwrap();
    let disagreement = |setting| Problem::Disagreement {
        item: ITEM,
        setting,
    };
    // Renaming one Replica alone is refused.
    assert_eq!(
        a.update_replica(t(3), ITEM, &node("a"), |r| r.name = "z".into()),
        would_cause(disagreement(Setting::Name))
    );
    sync(&mut a, &mut c, t(4));
    let config = c.config();
    assert_eq!(
        config.problems,
        [
            disagreement(Setting::Name),
            disagreement(Setting::Excludes),
            disagreement(Setting::Retention),
        ]
    );
    // The Item is shown with the settings most of its Replicas give it.
    let entry = &config.items[&ITEM];
    assert_eq!(entry.name(), "x");
    assert_eq!(entry.excludes(), []);
    assert_eq!(entry.retention_days(), None);
}

#[test]
fn concurrent_edits_last_write_wins() {
    let (mut a, mut b) = (db("a"), db("b"));
    a.track(t(1), ITEM, &node("a"), peer("/x")).unwrap();
    sync(&mut a, &mut b, t(2));
    b.update_item(t(20), ITEM, |r| r.name = "from b".into())
        .unwrap();
    a.update_item(t(10), ITEM, |r| r.name = "from a".into())
        .unwrap();
    sync(&mut a, &mut b, t(21));
    assert_eq!(a.config(), b.config());
    assert_eq!(a.config().items[&ITEM].name(), "from b");
}

#[test]
fn concurrent_removals_untrack_the_item() {
    let (mut a, mut b) = (db("a"), db("b"));
    a.track(t(1), ITEM, &node("a"), peer("/x")).unwrap();
    add(&mut a, t(2), ITEM, "b", "/x", false).unwrap();
    sync(&mut a, &mut b, t(3));
    a.remove_replica(t(4), ITEM, &node("a")).unwrap();
    b.remove_replica(t(4), ITEM, &node("b")).unwrap();
    sync(&mut a, &mut b, t(5));
    assert_nothing_tracked(&a.config());
}

#[test]
fn pausing_keeps_fixed_and_unknown_fields() {
    let future = foreign_store(vec![(
        replica_key(ITEM, &node("a")),
        live(
            SCHEMA,
            json!({"path": "/x", "name": "x", "role": "peer", "future": 2}),
        ),
    )]);
    let mut a = db("a");
    a.merge(&future, t(2));
    a.apply(
        t(3),
        &[Edit {
            item: ITEM,
            node: node("a"),
            change: Change::Pause(true),
        }],
    )
    .unwrap();

    let Content::Live { fields, .. } = a
        .store()
        .get(&replica_key(ITEM, &node("a")))
        .unwrap()
        .latest()
        .1
    else {
        panic!("deleted");
    };
    assert_eq!(fields["path"], "/x");
    assert_eq!(fields["paused"], true);
    assert_eq!(fields["future"], 2);
}

#[test]
fn edits_after_a_merge_supersede_what_was_merged() {
    let (mut a, mut b) = (db("a"), db("b"));
    // a's wall clock is a minute ahead of b's.
    a.track(t(60_000), ITEM, &node("a"), peer("/x")).unwrap();
    sync(&mut a, &mut b, t(5));
    b.update_item(t(5), ITEM, |r| r.name = "renamed".into())
        .unwrap();
    sync(&mut a, &mut b, t(6));
    assert_eq!(a.config().items[&ITEM].name(), "renamed");
}

#[test]
fn merge_leaves_out_versions_from_far_ahead() {
    let mut ahead = db("ahead");
    let far = MAX_CLOCK_DRIFT.as_millis() as u64 + 1;
    ahead.track(t(far), ITEM, &node("a"), peer("/x")).unwrap();
    let mut a = db("a");
    assert_eq!(a.merge(ahead.store(), t(0)), 1);
    assert_nothing_tracked(&a.config());
    assert_eq!(a.merge(ahead.store(), t(1)), 0);
    assert!(a.config().items.contains_key(&ITEM));
}

#[test]
fn reopening_resumes_after_the_saved_clock_reading() {
    let mut a = db("a");
    a.track(t(1_000), ITEM, &node("a"), peer("/x")).unwrap();
    a.untrack(t(1_001), ITEM).unwrap();
    let reading = a.last_reading();
    // Pruning drops every version, so only the saved reading remains.
    a.prune(t(1_001).saturating_add(DAY * 31), DAY * 30);
    assert_eq!(a.store(), &Store::default());

    let mut reopened = ConfigDb::resume(node("a"), a.store().clone(), &reading);
    reopened.track(t(5), OTHER, &node("a"), peer("/y")).unwrap();
    let key = replica_key(OTHER, &node("a"));
    let (hlc, _) = reopened.store().get(&key).unwrap().latest();
    assert!(*hlc > reading);
}

#[test]
fn nodes_publish_their_records() {
    let id = |s: &str| DeviceId::new(s).unwrap();
    let first = id("MFZWI3D-BONSGYC-YLTMRWG-C43ENR5-QXGZDMM-FZWI3DP-BONSGYY-LTMRWAD");
    let second = id("AAAAAAA-BBBBBBX-BCCCCCC-CDDDDDU-DDEEEEE-EEFFFFR-FFFGGGG-2222223");
    let (mut a, mut b) = (db("a"), db("b"));
    a.publish(t(1), first.clone(), None).unwrap();
    b.publish(t(1), second, None).unwrap();
    sync(&mut a, &mut b, t(2));
    let config = b.config();
    assert_eq!(config.nodes.len(), 2);
    assert_eq!(config.nodes[&node("a")].device_id, first);
    assert_eq!(config.problems, []);

    // Publishing the same record again writes nothing.
    let before = a.store().clone();
    a.publish(t(3), first.clone(), None).unwrap();
    assert_eq!(a.store(), &before);

    // A changed home is published.
    let home = AbsPath::new("/home/alice").unwrap();
    a.publish(t(4), first, Some(home.clone())).unwrap();
    sync(&mut a, &mut b, t(5));
    assert_eq!(b.config().nodes[&node("a")].home, Some(home));
}

#[test]
fn an_unreadable_node_record_is_not_overwritten() {
    let future = foreign_store(vec![(
        node_key(&node("a")),
        live(SCHEMA + 1, json!({"device_id": "x", "future": true})),
    )]);
    let mut a = db("a");
    a.merge(&future, t(2));
    let id =
        DeviceId::new("MFZWI3D-BONSGYC-YLTMRWG-C43ENR5-QXGZDMM-FZWI3DP-BONSGYY-LTMRWAD").unwrap();
    assert_eq!(
        a.publish(t(3), id, None),
        Err(EditError::Unreadable(node_key(&node("a"))))
    );
}

#[test]
fn reopening_a_store_continues_its_clock() {
    let mut a = db("a");
    a.track(t(1_000), ITEM, &node("a"), peer("/x")).unwrap();
    let mut reopened = ConfigDb::new(node("a"), a.store().clone());
    reopened
        .update_item(t(5), ITEM, |r| r.name = "renamed".into())
        .unwrap();
    assert_eq!(reopened.config().items[&ITEM].name(), "renamed");
}

#[test]
fn untrack_removes_every_replica() {
    let mut a = db("a");
    a.track(t(1), ITEM, &node("a"), peer("/x")).unwrap();
    add(&mut a, t(2), ITEM, "b", "/x", false).unwrap();
    a.untrack(t(3), ITEM).unwrap();
    assert_nothing_tracked(&a.config());
    assert!(a.replica_nodes(ITEM).is_empty());
    a.prune(t(4).saturating_add(DAY * 31), DAY * 30);
    assert_eq!(a.store(), &Store::default());
}

fn foreign_hlc() -> Hlc {
    Hlc {
        wall: t(1),
        counter: 0,
        node: node("z"),
    }
}

fn live(schema: u32, fields: Value) -> Content {
    let Value::Object(fields) = fields else {
        panic!("fields must be an object");
    };
    Content::Live { schema, fields }
}

fn foreign_store(records: Vec<(RecordKey, Content)>) -> Store {
    let mut store = Store::default();
    for (key, content) in records {
        store.insert(key, foreign_hlc(), content);
    }
    store
}

#[test]
fn unknown_fields_and_kinds_are_preserved() {
    let gadget = RecordKey {
        kind: "gadget".into(),
        id: "g".into(),
    };
    // An older heighliner's Item record is a kind this one doesn't use.
    let item = RecordKey {
        kind: "item".into(),
        id: ITEM.to_string(),
    };
    let future = foreign_store(vec![
        (
            item.clone(),
            live(1, json!({"name": "x", "direction": "two-way"})),
        ),
        (
            replica_key(ITEM, &node("a")),
            live(
                SCHEMA,
                json!({"path": "/x", "name": "x", "role": "peer", "future": true}),
            ),
        ),
        (gadget.clone(), live(7, json!({"a": 1}))),
    ]);

    let mut a = db("a");
    a.merge(&future, t(2));
    a.update_item(t(2), ITEM, |r| r.name = "renamed".into())
        .unwrap();

    let (_, content) = a
        .store()
        .get(&replica_key(ITEM, &node("a")))
        .unwrap()
        .latest();
    assert_eq!(
        content,
        &live(
            SCHEMA,
            json!({
                "path": "/x",
                "name": "renamed",
                "role": "peer",
                "excludes": [],
                "paused": false,
                "adopt": false,
                "future": true,
            })
        )
    );
    assert_eq!(a.store().get(&gadget), future.get(&gadget));
    assert_eq!(a.store().get(&item), future.get(&item));
}

#[test]
fn unreadable_records_are_kept_but_not_used() {
    for replica in [
        live(
            SCHEMA + 1,
            json!({"path": "/x", "name": "x", "role": "peer"}),
        ),
        // Written before Replicas held their Item's settings.
        live(1, json!({"path": "/x"})),
        live(SCHEMA, json!({"path": "/x", "name": "x", "role": "n-way"})),
        live(
            SCHEMA,
            json!({"path": "/x", "name": "x", "role": "peer", "excludes": ["(?d)x"]}),
        ),
    ] {
        let future = foreign_store(vec![(replica_key(ITEM, &node("a")), replica)]);
        let mut a = db("a");
        a.merge(&future, t(2));
        let config = a.config();
        assert!(config.items.is_empty());
        assert!(matches!(
            config.problems.as_slice(),
            [Problem::Unreadable { .. }]
        ));
        assert_eq!(config.unusable_on(&node("a")), BTreeSet::from([ITEM]));
        let pause = Edit {
            item: ITEM,
            node: node("a"),
            change: Change::Pause(true),
        };
        assert_eq!(
            a.apply(t(2), &[pause]),
            Err(EditError::Unreadable(replica_key(ITEM, &node("a"))))
        );
        a.untrack(t(2), ITEM).unwrap();
        assert_nothing_tracked(&a.config());
    }
}

#[test]
fn a_node_declares_its_own_replicas_only() {
    let mut a = db("a");
    let mut b = db("b");
    a.track(t(1), ITEM, &node("a"), peer("/a")).unwrap();
    sync(&mut a, &mut b, t(1));
    add(&mut b, t(2), ITEM, "b", "/b", false).unwrap();
    // A record of a's that this version can't read.
    let future = foreign_store(vec![(
        replica_key(OTHER, &node("a")),
        live(
            SCHEMA + 1,
            json!({"path": "/o", "name": "o", "role": "peer"}),
        ),
    )]);
    a.merge(&future, t(2));
    sync(&mut a, &mut b, t(2));

    let mut declared = a.own();
    assert_eq!(declared.replicas.keys().collect::<Vec<_>>(), [&ITEM]);
    // Undeclared, the unreadable record is deleted.
    assert!(a.declare(t(3), &declared));
    assert_eq!(a.config().problems, []);
    assert!(!a.declare(t(3), &declared));
    declared.replicas.get_mut(&ITEM).unwrap().paused = true;
    assert!(a.declare(t(3), &declared));
    assert!(a.config().items[&ITEM].replicas[&node("a")].paused);
    assert!(!a.declare(t(3), &declared));

    // Undeclared, a's Replica goes; b's stays.
    assert!(a.declare(t(4), &Declared::default()));
    let config = a.config();
    assert_eq!(
        config.items[&ITEM].replicas.keys().collect::<Vec<_>>(),
        [&node("b")]
    );
    assert!(!a.declare(t(4), &Declared::default()));

    // A legacy departure record cannot suppress the owner's declarations.
    a.write(
        t(6),
        RecordKey {
            kind: "departure".into(),
            id: "a".into(),
        },
        &serde_json::Map::new(),
    );
    assert!(a.declare(t(7), &declared));
    assert!(a.config().items[&ITEM].replicas.contains_key(&node("a")));
}

#[test]
fn non_canonical_keys_are_unreadable() {
    let upper = ItemId::from_u128(0xabcdef).to_string().to_uppercase();
    let future = foreign_store(vec![(
        RecordKey {
            kind: REPLICA_KIND.into(),
            id: format!("{upper}/a"),
        },
        live(SCHEMA, json!({"path": "/x", "name": "x", "role": "peer"})),
    )]);
    let config = Config::new(&future);
    assert!(config.items.is_empty());
    assert!(matches!(
        config.problems.as_slice(),
        [Problem::Unreadable { .. }]
    ));
}

#[test]
fn excludes_are_validated_when_set() {
    assert!(ExcludePattern::new("(?d)*").is_err());
    let mut replica = peer("/x");
    replica.excludes = vec![ExcludePattern::new("*.tmp").unwrap()];
    db("a").track(t(1), ITEM, &node("a"), replica).unwrap();
}

#[test]
fn most_common_prefers_the_least_of_equals() {
    assert_eq!(most_common([2, 1, 2, 1].iter()), Some(&1));
    assert_eq!(most_common([3, 1, 3].iter()), Some(&3));
    assert_eq!(most_common(std::iter::empty::<&u8>()), None);
}

// Simulation: random edits on random Nodes with skewed clocks, interleaved
// with partial syncs, pruning and restarts.

const NODES: [&str; 3] = ["a", "b", "c"];
const PATHS: [&str; 4] = ["/a", "/a/b", "/c", "/d"];
const ROLES: [Role; 3] = [Role::Source, Role::Mirror, Role::Peer];

#[derive(Clone, Debug)]
enum Op {
    Track {
        item: u8,
        node: usize,
        path: usize,
        role: usize,
    },
    Rename {
        item: u8,
        name: u8,
    },
    PauseItem {
        item: u8,
        paused: bool,
    },
    Untrack {
        item: u8,
    },
    AddReplica {
        item: u8,
        node: usize,
        path: usize,
        mirror: bool,
    },
    UpdateReplica {
        item: u8,
        node: usize,
        role: usize,
        paused: bool,
    },
    RemoveReplica {
        item: u8,
        node: usize,
    },
    Sync {
        to: usize,
    },
    Prune {
        window: u64,
    },
    Restart,
}

/// An Op, the Node it runs on, and how far time advances before it.
type Step = (usize, u64, Op);

fn arb_op() -> impl Strategy<Value = Op> {
    let item = 0..3u8;
    let node = 0..NODES.len();
    let path = 0..PATHS.len();
    let role = 0..ROLES.len();
    prop_oneof![
        (item.clone(), node.clone(), path.clone(), role.clone()).prop_map(
            |(item, node, path, role)| Op::Track {
                item,
                node,
                path,
                role
            }
        ),
        (item.clone(), 0..2u8).prop_map(|(item, name)| Op::Rename { item, name }),
        (item.clone(), any::<bool>()).prop_map(|(item, paused)| Op::PauseItem { item, paused }),
        item.clone().prop_map(|item| Op::Untrack { item }),
        (item.clone(), node.clone(), path, any::<bool>()).prop_map(|(item, node, path, mirror)| {
            Op::AddReplica {
                item,
                node,
                path,
                mirror,
            }
        }),
        (item.clone(), node.clone(), role, any::<bool>()).prop_map(|(item, node, role, paused)| {
            Op::UpdateReplica {
                item,
                node,
                role,
                paused,
            }
        }),
        (item, node.clone()).prop_map(|(item, node)| Op::RemoveReplica { item, node }),
        node.prop_map(|to| Op::Sync { to }),
        (0..20u64).prop_map(|window| Op::Prune { window }),
        Just(Op::Restart),
    ]
}

fn arb_steps(nodes: usize) -> impl Strategy<Value = Vec<Step>> {
    prop::collection::vec((0..nodes, 0..3u64, arb_op()), 0..60)
}

fn item_id(item: u8) -> ItemId {
    ItemId::from_u128(u128::from(item) + 1)
}

/// Applies `op` on `dbs[on]`. Edits that validation refuses are skipped.
fn apply(dbs: &mut [ConfigDb], on: usize, now: impl Fn(usize) -> Timestamp, op: &Op) {
    let nodes = NODES.map(node);
    let at = now(on);
    let db = &mut dbs[on];
    let _ = match *op {
        Op::Track {
            item,
            node,
            path,
            role,
        } => {
            let new = Replica::new(
                AbsPath::new(PATHS[path]).unwrap(),
                format!("item {item}"),
                ROLES[role],
            );
            if db.replica_nodes(item_id(item)).is_empty() {
                db.track(at, item_id(item), &nodes[node], new)
            } else {
                Ok(())
            }
        }
        Op::Rename { item, name } => {
            db.update_item(at, item_id(item), |r| r.name = format!("name {name}"))
        }
        Op::PauseItem { item, paused } => db.update_item(at, item_id(item), |r| r.paused = paused),
        Op::Untrack { item } => db.untrack(at, item_id(item)),
        Op::AddReplica {
            item,
            node,
            path,
            mirror,
        } => {
            let path = AbsPath::new(PATHS[path]).unwrap();
            match db.config().new_replica(item_id(item), path, mirror) {
                Some(new) => db.add_replica(at, item_id(item), &nodes[node], new),
                None => Ok(()),
            }
        }
        Op::UpdateReplica {
            item,
            node,
            role,
            paused,
        } => db.update_replica(at, item_id(item), &nodes[node], |r| {
            r.role = ROLES[role];
            r.paused = paused;
        }),
        Op::RemoveReplica { item, node } => db.remove_replica(at, item_id(item), &nodes[node]),
        Op::Sync { to } => {
            if to < dbs.len() {
                let store = dbs[on].store().clone();
                assert_eq!(dbs[to].merge(&store, now(to)), 0);
            }
            Ok(())
        }
        Op::Prune { window } => {
            db.prune(at, Duration::from_millis(window));
            Ok(())
        }
        Op::Restart => {
            *db = ConfigDb::new(nodes[on].clone(), db.store().clone());
            Ok(())
        }
    };
}

/// Checks that pruning left no version superseded more than `window` before
/// `now`, other than a record's latest live version and latest tombstone.
fn check_pruned(store: &Store, now: Timestamp, window: Duration) -> Result<(), TestCaseError> {
    for (key, record) in store.records() {
        let versions: Vec<_> = record.versions().collect();
        let latest = |deleted: bool| {
            versions
                .iter()
                .rev()
                .find(|(_, content)| matches!(content, Content::Deleted) == deleted)
                .map(|(hlc, _)| *hlc)
        };
        let kept = [latest(false), latest(true)];
        for pair in versions.windows(2) {
            let ((old, _), (successor, _)) = (pair[0], pair[1]);
            if !kept.contains(&Some(old)) {
                prop_assert!(successor.wall.saturating_add(window) >= now, "{key:?}");
            }
        }
    }
    Ok(())
}

/// Runs `steps`, checking every Node's configuration after each one. Each
/// Node's wall clock is offset by its index times `skew` milliseconds.
fn run(nodes: usize, skew: u64, steps: &[Step]) -> Result<Vec<ConfigDb>, TestCaseError> {
    let mut dbs: Vec<ConfigDb> = NODES[..nodes].iter().map(|id| db(id)).collect();
    let mut now = 0;
    for (on, advance, op) in steps {
        now += advance;
        let wall = |node: usize| t(now + u64::try_from(node).unwrap() * skew);
        apply(&mut dbs, *on, wall, op);
        if let Op::Prune { window } = op {
            check_pruned(dbs[*on].store(), wall(*on), Duration::from_millis(*window))?;
        }
        for db in &dbs {
            check_valid(db.store())?;
        }
    }
    Ok(dbs)
}

/// Checks the invariants every configuration must meet, however its store
/// was merged.
fn check_valid(store: &Store) -> Result<Config, TestCaseError> {
    let config = Config::new(store);

    // Every live Replica record is in the configuration.
    for (key, record) in store.records() {
        if key.kind != REPLICA_KIND || !is_live(Some(record)) {
            continue;
        }
        let (item, node) = parse_replica_id(&key.id).unwrap();
        let listed = config
            .items
            .get(&item)
            .is_some_and(|entry| entry.replicas.contains_key(&node));
        prop_assert!(listed, "{key:?}");
    }

    for (id, entry) in &config.items {
        prop_assert!(!entry.replicas.is_empty());
        let count = |role| {
            entry
                .replicas
                .values()
                .filter(|replica| replica.role == role)
                .count()
        };
        let has = |problem: Problem| config.problems.contains(&problem);
        let (sources, peers) = (count(Role::Source), count(Role::Peer));
        let mixed = sources > 1 || (sources == 1 && peers > 0);
        prop_assert_eq!(has(Problem::MixedRoles { item: *id }), mixed);
        prop_assert_eq!(entry.direction().is_none(), mixed || sources + peers == 0);
        prop_assert_eq!(has(Problem::NoSender { item: *id }), sources + peers == 0);
        let names: BTreeSet<&str> = entry.replicas.values().map(|r| r.name.as_str()).collect();
        let disagreement = Problem::Disagreement {
            item: *id,
            setting: Setting::Name,
        };
        prop_assert_eq!(has(disagreement), names.len() > 1);
    }

    for (a, a_entry) in &config.items {
        for (b, b_entry) in config.items.range(a..).skip(1) {
            for (node, a_replica) in &a_entry.replicas {
                let Some(b_replica) = b_entry.replicas.get(node) else {
                    continue;
                };
                let (a_path, b_path) = (a_replica.path().as_str(), b_replica.path().as_str());
                let nested = |outer: &str, inner: &str| {
                    outer == "/" || inner == outer || inner.starts_with(&format!("{outer}/"))
                };
                if nested(a_path, b_path) || nested(b_path, a_path) {
                    let overlap = Problem::Overlap {
                        node: node.clone(),
                        items: [*a, *b],
                    };
                    prop_assert!(config.problems.contains(&overlap));
                }
            }
        }
    }
    Ok(config)
}

proptest! {
    #[test]
    fn merged_configurations_are_valid_and_converge(
        skew in 0..20u64,
        steps in arb_steps(NODES.len()),
    ) {
        let mut dbs = run(NODES.len(), skew, &steps)?;

        let mut all = Store::default();
        for db in &dbs {
            all.merge(db.store(), |_| true);
        }
        let config = check_valid(&all)?;
        for db in &mut dbs {
            db.merge(&all, t(u64::MAX / 2));
            prop_assert_eq!(&db.config(), &config);
        }
    }

    #[test]
    fn a_single_nodes_edits_cause_no_problems(steps in arb_steps(1)) {
        let dbs = run(1, 0, &steps)?;
        let problems = dbs[0].config().problems;
        prop_assert!(
            problems.iter().all(|p| matches!(p, Problem::DuplicateName { .. })),
            "{:?}",
            problems
        );
    }
}

#[test]
fn a_nodes_backups_are_what_it_declares() {
    let mut a = db("a");
    let mut b = db("b");
    let name = BackupName::new("docs").unwrap();
    let backup = Backup::new(
        vec![AbsPath::new("/home/alice/docs").unwrap()],
        vec!["b:/srv/backups".parse().unwrap()],
    );
    let mut declared = Declared::default();
    declared.backups.insert(name.clone(), backup.clone());
    assert!(a.declare(t(1), &declared));
    assert!(!a.declare(t(1), &declared));
    assert!(a.knows_node(&node("a")));
    sync(&mut a, &mut b, t(1));
    assert_eq!(b.config().backups[&node("a")][&name], backup);
    assert_eq!(a.own(), declared);

    declared.backups.get_mut(&name).unwrap().schedule = "hourly".into();
    assert!(a.declare(t(2), &declared));
    sync(&mut a, &mut b, t(2));
    assert_eq!(b.config().backups[&node("a")][&name].schedule, "hourly");

    // Undeclared, it goes everywhere.
    assert!(a.declare(t(3), &Declared::default()));
    sync(&mut a, &mut b, t(3));
    assert!(b.config().backups.is_empty());
    assert_eq!(b.config().problems, []);
}

#[test]
fn an_unusable_backup_record_is_a_problem() {
    let a = db("a");
    let store = foreign_store(vec![(
        backup_key(&node("b"), &BackupName::new("docs").unwrap()),
        live(SCHEMA, json!({"paths": [], "destinations": ["a:/b"]})),
    )]);
    let mut a = a;
    a.merge(&store, t(1));
    let config = a.config();
    assert!(config.backups.is_empty());
    assert!(config.has_unreadable_backups());
    let mut config = config;
    config.departed.insert(node("b"));
    assert!(config.has_unreadable_backups());
    assert_eq!(config.problems.len(), 1, "{:?}", config.problems);
}

fn database(name: &str, id: &str, paused: bool) -> Declared {
    Declared {
        databases: database::declarations([(name.into(), id.into(), paused)]).unwrap(),
        ..Default::default()
    }
}

const NOTES: &str = "dd7d9254-577f-44a8-a71c-2b25ec016a71";
const TASKS: &str = "8dcdf001-89c4-4cc9-8631-3dabbe7c44da";

#[test]
fn database_names_are_local_and_collisions_do_not_combine_databases() {
    let (mut a, mut b, mut c) = (db("a"), db("b"), db("c"));
    let notes = database("notes", NOTES, false);
    a.declare(t(1), &notes);
    b.declare(t(1), &database("work", NOTES, true));
    sync(&mut a, &mut b, t(2));
    assert!(a.config().problems.is_empty());
    assert_eq!(a.own(), notes);
    assert_eq!(b.own(), database("work", NOTES, true));

    c.declare(t(3), &database("notes", TASKS, true));
    b.declare(t(3), &notes);
    sync(&mut a, &mut b, t(4));
    sync(&mut a, &mut c, t(4));
    let config = a.config();
    assert_eq!(config.databases[&node("a")], notes.databases);
    assert_eq!(config.databases[&node("c")], c.own().databases);
    assert_eq!(
        config.problems,
        [Problem::DatabaseNameConflict {
            name: DatabaseName::new("notes").unwrap(),
            nodes: BTreeMap::from([
                (node("a"), NOTES.parse().unwrap()),
                (node("b"), NOTES.parse().unwrap()),
                (node("c"), TASKS.parse().unwrap()),
            ])
        }]
    );
    // The conflict shrinks but doesn't disappear until c leaves too.
    a.forget(t(5), &node("b")).unwrap();
    assert_eq!(a.config().problems.len(), 1);
    a.forget(t(6), &node("c")).unwrap();
    assert!(a.config().problems.is_empty());
}

#[test]
fn older_nodes_can_forward_database_records_alongside_replicas() {
    let mut a = db("a");
    let mut declared = database("notes", NOTES, false);
    declared.replicas.insert(ITEM, peer("/a"));
    assert!(a.declare(t(1), &declared));
    assert!(!a.declare(t(2), &declared));
    // A peer that only recognizes Replicas can relay opaque versions via
    // the v1 records endpoint, even across a restart.
    let records = serde_json::from_value(serde_json::to_value(a.store()).unwrap()).unwrap();
    let (received, skipped) = Store::decode_lenient(records);
    assert_eq!(skipped, 0);
    let mut relay = Store::default();
    relay.merge(&received, |_| true);
    let saved = serde_json::to_string(&relay).unwrap();
    let mut b = db("b");
    b.merge(&serde_json::from_str(&saved).unwrap(), t(2));
    assert_eq!(b.config().databases[&node("a")], declared.databases);
    assert!(b.config().items.contains_key(&ITEM));

    // Changes made while b is offline supersede its stale copy on return.
    a.declare(t(3), &database("renamed", NOTES, true));
    sync(&mut a, &mut b, t(4));
    assert_eq!(
        b.config().databases[&node("a")],
        database("renamed", NOTES, true).databases
    );
    a.declare(t(5), &Declared::default());
    sync(&mut a, &mut b, t(6));
    b.merge(&relay, t(7));
    assert!(b.config().databases.is_empty());
    assert_eq!(a.store(), b.store());
}

#[test]
fn unreadable_database_records_are_kept_but_not_used() {
    let valid = json!({"id":NOTES,"paused":false});
    let key = databases_key(&node("a"));
    for content in [
        live(SCHEMA + 1, json!({"declarations":{"notes":valid}})),
        live(SCHEMA, json!({"declarations":{"bad/name":valid}})),
        live(SCHEMA, json!({"declarations":{"notes":valid,"also":valid}})),
        live(
            SCHEMA,
            json!({"declarations":{"notes":{"id":"bad","paused":true}}}),
        ),
        live(
            SCHEMA,
            json!({"declarations":{"notes":{"id":NOTES,"paused":"no"}}}),
        ),
        live(SCHEMA, json!({"declarations":{"notes":[NOTES,true]}})),
        live(SCHEMA, json!({"declarations":{}})),
    ] {
        let future = foreign_store(vec![(key.clone(), content)]);
        let mut a = db("a");
        a.merge(&future, t(2));
        assert!(a.config().databases.is_empty());
        let mut b = db("b");
        b.merge(a.store(), t(3));
        assert!(!b.declare(t(3), &Declared::default()));
        assert_eq!(b.store(), &future);
        let config = a.config();
        let [Problem::Unreadable { error, .. }] = config.problems.as_slice() else {
            panic!("expected an unreadable database record, got {config:?}");
        };
        assert_eq!(a.recover().unwrap_err(), *error);
        assert_eq!(
            a.forget(t(4), &node("a")),
            Err(EditError::Unreadable(key.clone()))
        );
        assert_eq!(a.store(), &future);

        // An existing file is authoritative even after a downgrade.
        let mut removed = a.clone();
        assert!(removed.declare(t(5), &Declared::default()));
        assert!(!is_live(removed.store().get(&key)));
        let local = database("work", TASKS, true);
        assert!(a.declare(t(5), &local));
        assert_eq!(a.own(), local);
        assert!(a.config().problems.is_empty());
    }
}

#[test]
fn missing_files_are_not_restored_with_only_some_database_settings() {
    for fields in [
        json!({"future":true,"declarations":{"notes":{"id":NOTES,"paused":false}}}),
        json!({"declarations":{"notes":{"id":NOTES,"paused":false,"extra":1}}}),
    ] {
        let mut a = db("a");
        let store = foreign_store(vec![(databases_key(a.node()), live(SCHEMA, fields))]);
        a.merge(&store, t(2));
        assert_eq!(a.own(), database("notes", NOTES, false));
        assert!(
            a.recover()
                .unwrap_err()
                .contains("unknown database settings")
        );
        assert_eq!(a.store(), &store);
        let mut b = db("b");
        b.merge(&store, t(2));
        assert_eq!(b.recover().unwrap(), Declared::default());
    }
}

#[test]
fn unknown_database_fields_follow_the_uuid_across_a_rename() {
    let key = databases_key(&node("a"));
    let future = foreign_store(vec![(
        key.clone(),
        live(
            SCHEMA,
            json!({
                "future":true,
                "declarations":{"notes":{"id":NOTES,"paused":false,"extra":1}}
            }),
        ),
    )]);
    let mut a = db("a");
    a.merge(&future, t(2));
    assert!(!a.declare(t(3), &database("notes", NOTES, false)));
    let mut declared = database("new", NOTES, true);
    declared
        .databases
        .extend(database("notes", TASKS, false).databases);
    assert!(a.declare(t(4), &declared));
    assert_eq!(
        a.store().get(&key).unwrap().latest().1,
        &live(
            SCHEMA,
            json!({
                "future":true,
                "declarations":{
                    "new":{"id":NOTES,"paused":true,"extra":1},
                    "notes":{"id":TASKS,"paused":false}
                }
            })
        )
    );
}

#[test]
fn the_owner_removes_stale_databases_even_after_a_tombstone_expires() {
    let (mut a, mut b) = (db("a"), db("b"));
    a.declare(t(1), &database("notes", NOTES, false));
    sync(&mut a, &mut b, t(1));
    let empty = Declared::default();
    a.declare(t(2), &empty);
    let later = t(2).saturating_add(DAY * 2);
    a.prune(later, DAY);
    assert!(a.store().get(&databases_key(&node("a"))).is_none());
    a.merge(b.store(), later);
    assert!(a.declare(later, &empty));
    b.merge(a.store(), later);
    assert!(b.config().databases.is_empty());
}

#[test]
fn a_nodes_menu_reaches_the_others_until_it_is_forgotten() {
    let (mut a, mut b) = (db("a"), db("b"));
    let declared: Declared = Declared {
        menu: serde_json::from_value(json!({
            "apps": {"gallery": {"port": 7241, "local_port": 8000}},
            "links": {"Wiki": "https://wiki.example/"},
        }))
        .unwrap(),
        ..Declared::default()
    };
    assert!(a.declare(t(1), &declared));
    assert!(!a.declare(t(2), &declared));
    assert_eq!(a.own(), declared);
    sync(&mut a, &mut b, t(3));
    assert_eq!(
        b.config().menus,
        BTreeMap::from([(node("a"), declared.menu.clone())])
    );
    assert!(b.knows_node(&node("a")));

    b.forget(t(4), &node("a")).unwrap();
    assert!(b.config().menus.is_empty());

    // One this version can't read isn't lost by recovering the rest.
    assert_eq!(a.recover().unwrap(), declared);
    a.write(t(5), menu_key(&node("a")), &json!({"apps": {"gallery": 1}}));
    assert!(a.config().menus.is_empty());
    assert!(a.recover().is_err());
    let newer = json!({
        "apps": {"gallery": {"port": 7241, "local_port": 8000, "icon": "x"}},
        "links": {},
    });
    a.write(t(5), menu_key(&node("a")), &newer);
    assert_eq!(a.config().menus.len(), 1);
    assert!(a.recover().is_err());

    // A Node that declares nothing has no record.
    a.declare(t(6), &Declared::default());
    assert!(a.config().menus.is_empty());
    assert!(a.recover().is_ok());
}

#[test]
fn a_nodes_cloud_folders_reach_the_others_until_it_is_forgotten() {
    let (mut a, mut b) = (db("a"), db("b"));
    let folder =
        json!({"service": "drive", "path": "/home/a/gdrive", "every_minutes": 5, "paused": false});
    let declared = Declared {
        clouds: serde_json::from_value(json!({"folders": {"gdrive": folder}})).unwrap(),
        ..Declared::default()
    };
    assert!(a.declare(t(1), &declared));
    assert!(!a.declare(t(2), &declared));
    assert_eq!(a.own(), declared);
    sync(&mut a, &mut b, t(3));
    assert_eq!(b.config().clouds[&node("a")], declared.clouds);
    assert!(b.knows_node(&node("a")));
    b.forget(t(4), &node("a")).unwrap();
    assert!(b.config().clouds.is_empty());

    assert_eq!(a.recover().unwrap(), declared);
    let mut newer = folder.clone();
    newer["bandwidth"] = json!(1);
    let newer = json!({"folders": {"gdrive": newer}});
    a.write(t(5), clouds_key(&node("a")), &newer);
    assert_eq!(a.config().clouds.len(), 1);
    assert!(a.recover().is_err());
    // One that would reach outside the account isn't followed.
    let mut outside = folder;
    outside["folder"] = json!("../b");
    a.write(
        t(6),
        clouds_key(&node("a")),
        &json!({"folders": {"gdrive": outside}}),
    );
    assert!(a.config().clouds.is_empty());
    assert_eq!(a.config().problems.len(), 1);

    a.declare(t(7), &Declared::default());
    assert!(a.recover().is_ok());
    assert!(a.config().problems.is_empty());
}
