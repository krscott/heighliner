use serde_json::{Value, json};

use super::*;
use crate::daemon::placement::tests::{
    PASSWORD, Placement, U, V, config, name, node, unreadable, uuid,
};

const APP: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const IDLE: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const HELD: &str = "3333333333333333333333333333333333333333333333333333333333333333";

async fn placement(clients: &[(&str, &str)]) -> Placement {
    let mut placement = Placement::new().await;
    for (client, password) in clients {
        placement.client = placement.client.clone().with_account(client, password);
    }
    placement
}

/// A round with `config`, or one before the first pull round with None.
async fn round(placement: &Placement, config: Option<&Config>) -> Result<(), Error> {
    reconcile(&placement.client, &node("a"), config, &placement.claimed).await
}

fn set_password(placement: &Placement, client: &str, password: &str) {
    let id = format!("org.couchdb.user:heighliner-client-{client}");
    let mut couch = placement.couch.lock().unwrap();
    let (_, user) = couch.users.get_mut(&id).unwrap();
    user["derived_key"] = json!(format!("hash:{password}"));
}

fn user(placement: &Placement, client: &str) -> Option<Value> {
    let users = &placement.couch.lock().unwrap().users;
    let id = format!("org.couchdb.user:heighliner-client-{client}");
    users.get(&id).map(|(_, doc)| doc.clone())
}

fn roles(placement: &Placement, client: &str) -> Value {
    user(placement, client).unwrap()["roles"].clone()
}

fn admitted_roles(placement: &Placement, db: &str) -> Value {
    placement.security(db)["members"]["roles"].clone()
}

#[tokio::test]
async fn clients_reach_only_the_database_declared_and_verified_under_their_name() {
    let placement = placement(&[
        ("app=notes", APP),
        ("idle=missing", IDLE),
        ("held=taken", HELD),
    ])
    .await;
    // Documents heighliner didn't place: a collision.
    let admin_only = json!({"members":{"roles":["_admin"]},"admins":{"roles":["_admin"]}});
    placement.add_database("taken", admin_only.clone(), 1);
    let declared = config(&[("a", &[("notes", U, false), ("taken", V, true)])]);

    // Before any Database is verified, each account gets its password and
    // the role its declaration names.
    round(&placement, Some(&declared)).await.unwrap();
    let app = user(&placement, "app").unwrap();
    assert_eq!(app["derived_key"], json!(format!("hash:{APP}")));
    assert_eq!(app["type"], json!("user"));
    assert!(app.get("password").is_none());
    assert_eq!(
        roles(&placement, "app"),
        json!([format!("heighliner-database:notes:{U}")])
    );
    assert_eq!(roles(&placement, "idle"), json!([]));
    assert_eq!(
        roles(&placement, "held"),
        json!([format!("heighliner-database:taken:{V}")])
    );

    placement.reconcile(&declared).await.unwrap();
    placement.take_writes();
    round(&placement, Some(&declared)).await.unwrap();
    let path = |db| format!("PUT /{db}/_security");
    assert_eq!(placement.take_writes(), [path("notes")]);
    assert_eq!(
        admitted_roles(&placement, "notes"),
        json!(["_admin", format!("heighliner-database:notes:{U}")])
    );
    // The collision admits no one.
    assert_eq!(placement.security("taken"), admin_only);

    // Converged: later rounds, and restarts, only read, so sessions last.
    for config in [Some(&declared), None, Some(&declared)] {
        placement.reconcile(&declared).await.unwrap();
        round(&placement, config).await.unwrap();
        assert_eq!(placement.take_writes(), Vec::<String>::new());
    }
    // A password that stopped working, as a new one would, is set again.
    set_password(&placement, "app", "changed");
    round(&placement, None).await.unwrap();
    let account = "PUT /_users/org.couchdb.user:heighliner-client-app";
    assert_eq!(placement.take_writes(), [account]);
    assert_eq!(
        user(&placement, "app").unwrap()["derived_key"],
        json!(format!("hash:{APP}"))
    );
}

#[tokio::test]
async fn changed_declarations_and_clients_revoke_access_but_keep_documents() {
    let placement = placement(&[("app=notes", APP)]).await;
    let role = |id| json!([format!("heighliner-database:notes:{id}")]);
    let declared = config(&[("a", &[("notes", U, false)])]);
    placement.reconcile(&declared).await.unwrap();
    round(&placement, Some(&declared)).await.unwrap();
    assert_eq!(roles(&placement, "app"), role(U));
    let admitted = placement.security("notes");

    // Unknown declarations, or none yet at startup, as after losing the
    // state directory, keep the account as it is.
    let mut unknown = config(&[]);
    unreadable(&mut unknown, "a");
    for config in [Some(&unknown), None] {
        round(&placement, config).await.unwrap();
        assert_eq!(roles(&placement, "app"), role(U));
    }

    // Paused: still writable locally.
    let paused = config(&[("a", &[("notes", U, true)])]);
    round(&placement, Some(&paused)).await.unwrap();
    assert_eq!(roles(&placement, "app"), role(U));

    // Renamed or removed: the account reaches nothing.
    for undeclared in [config(&[("a", &[("renamed", U, false)])]), config(&[])] {
        placement.reconcile(&undeclared).await.unwrap();
        round(&placement, Some(&undeclared)).await.unwrap();
        assert_eq!(roles(&placement, "app"), json!([]));
    }

    // Another UUID under the name: the role names it, and the Database
    // holding the first never admits it.
    let other = config(&[("a", &[("notes", V, false)])]);
    placement.reconcile(&other).await.unwrap();
    round(&placement, Some(&other)).await.unwrap();
    assert_eq!(roles(&placement, "app"), role(V));
    assert_eq!(placement.security("notes"), admitted);
    assert!(
        !placement
            .claimed
            .lock()
            .unwrap()
            .contains_key(&name("notes"))
    );

    // A removed client's account is deleted; others are left alone.
    for other in [
        "org.couchdb.user:alice",
        "org.couchdb.user:heighliner-replicator",
    ] {
        let doc = json!({"name": other, "roles": []});
        placement
            .couch
            .lock()
            .unwrap()
            .users
            .insert(other.into(), (1, doc));
    }
    let mut removed = placement;
    removed.client = Client::at(removed.client.replicator().couchdb(), PASSWORD);
    round(&removed, None).await.unwrap();
    assert!(user(&removed, "app").is_none());
    let users = removed
        .couch
        .lock()
        .unwrap()
        .users
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(
        users,
        [
            "org.couchdb.user:alice",
            "org.couchdb.user:heighliner-replicator"
        ]
    );
}

#[tokio::test]
async fn deleted_accounts_are_recreated_and_open_databases_stay_open() {
    let placement = placement(&[("app=notes", APP)]).await;
    let declared = config(&[("a", &[("notes", U, false)])]);
    placement.add_database("notes", json!({"heighliner": {"database": U}}), 0);
    placement.reconcile(&declared).await.unwrap();
    round(&placement, Some(&declared)).await.unwrap();
    // It lists no members, so every account reaches it already.
    assert_eq!(placement.security("notes")["members"], Value::Null);
    let id = "org.couchdb.user:heighliner-client-app";
    placement.couch.lock().unwrap().users.remove(id);
    round(&placement, Some(&declared)).await.unwrap();
    assert_eq!(
        user(&placement, "app").unwrap()["derived_key"],
        json!(format!("hash:{APP}"))
    );
    assert_eq!(
        placement.claimed.lock().unwrap().get(&name("notes")),
        Some(&uuid(U))
    );
}

#[tokio::test]
async fn a_failed_admission_does_not_hold_up_accounts() {
    let placement = placement(&[("app=notes", APP), ("other=broken", IDLE)]).await;
    let declared = config(&[("a", &[("notes", U, false), ("broken", V, false)])]);
    placement.reconcile(&declared).await.unwrap();
    placement.couch.lock().unwrap().broken = Some("broken".into());
    placement
        .claimed
        .lock()
        .unwrap()
        .insert(name("broken"), uuid(V));
    assert!(round(&placement, Some(&declared)).await.is_err());
    assert_eq!(
        roles(&placement, "app"),
        json!([format!("heighliner-database:notes:{U}")])
    );
    assert_eq!(
        roles(&placement, "other"),
        json!([format!("heighliner-database:broken:{V}")])
    );
}

#[tokio::test]
async fn unknown_declarations_keep_only_roles_for_the_clients_database() {
    let placement = placement(&[
        ("app=notes", APP),
        ("new=notes", IDLE),
        ("moved=notes", HELD),
    ])
    .await;
    let declared = config(&[("a", &[("notes", U, false), ("todo", V, false)])]);
    round(&placement, Some(&declared)).await.unwrap();
    // Another Unix user got a new password for this client.
    set_password(&placement, "moved", "the previous user's");
    let id = "org.couchdb.user:heighliner-client-new";
    placement.couch.lock().unwrap().users.remove(id);
    // The client moved from todo to notes while the daemon was stopped.
    let held = json!([
        format!("heighliner-database:todo:{V}"),
        format!("heighliner-database:notes:{U}"),
    ]);
    let id = "org.couchdb.user:heighliner-client-app";
    placement.couch.lock().unwrap().users.get_mut(id).unwrap().1["roles"] = held;

    // A new client waits for its role rather than being made without one.
    round(&placement, None).await.unwrap();
    assert_eq!(
        roles(&placement, "app"),
        json!([format!("heighliner-database:notes:{U}")])
    );
    assert!(user(&placement, "new").is_none());
    // A new holder doesn't inherit the old one's roles.
    let moved = user(&placement, "moved").unwrap();
    assert_eq!(moved["derived_key"], json!(format!("hash:{HELD}")));
    assert_eq!(moved["roles"], json!([]));
    round(&placement, Some(&declared)).await.unwrap();
    for client in ["new", "moved"] {
        assert_eq!(
            roles(&placement, client),
            json!([format!("heighliner-database:notes:{U}")])
        );
    }
}
