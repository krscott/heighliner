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

async fn round(placement: &Placement, config: &Config, reset: bool) -> Result<(), Error> {
    reconcile(
        &placement.client,
        &node("a"),
        config,
        &placement.claimed,
        reset,
    )
    .await
}

fn user(placement: &Placement, client: &str) -> Option<Value> {
    let users = &placement.couch.lock().unwrap().users;
    let id = format!("org.couchdb.user:heighliner-client-{client}");
    users.get(&id).map(|(_, doc)| doc.clone())
}

fn roles(placement: &Placement, client: &str) -> Value {
    user(placement, client).unwrap()["roles"].clone()
}

fn member_roles(placement: &Placement, db: &str) -> Value {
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

    // At startup, before any Database is verified, each account gets its
    // password and the role its declaration names.
    round(&placement, &declared, true).await.unwrap();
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
    round(&placement, &declared, false).await.unwrap();
    let path = |db| format!("PUT /{db}/_security");
    assert_eq!(placement.take_writes(), [path("notes")]);
    assert_eq!(
        member_roles(&placement, "notes"),
        json!(["_admin", format!("heighliner-database:notes:{U}")])
    );
    // The collision admits no one.
    assert_eq!(placement.security("taken"), admin_only);

    // Converged: later rounds only read, and leave passwords alone.
    for _ in 0..2 {
        placement.reconcile(&declared).await.unwrap();
        round(&placement, &declared, false).await.unwrap();
        assert_eq!(placement.take_writes(), Vec::<String>::new());
    }
    // A restart sets them again.
    round(&placement, &declared, true).await.unwrap();
    assert_eq!(placement.take_writes().len(), 3);
}

#[tokio::test]
async fn changed_declarations_and_clients_revoke_access_but_keep_documents() {
    let placement = placement(&[("app=notes", APP)]).await;
    let role = |id| json!([format!("heighliner-database:notes:{id}")]);
    let declared = config(&[("a", &[("notes", U, false)])]);
    placement.reconcile(&declared).await.unwrap();
    round(&placement, &declared, true).await.unwrap();
    round(&placement, &declared, false).await.unwrap();
    assert_eq!(roles(&placement, "app"), role(U));
    let admitted = placement.security("notes");

    // Unknown declarations keep the account as it is.
    let mut unknown = declared.clone();
    unreadable(&mut unknown, "a");
    round(&placement, &unknown, true).await.unwrap();
    assert_eq!(roles(&placement, "app"), role(U));

    // Paused: still writable locally.
    let paused = config(&[("a", &[("notes", U, true)])]);
    round(&placement, &paused, false).await.unwrap();
    assert_eq!(roles(&placement, "app"), role(U));

    // Renamed or removed: the account reaches nothing.
    for undeclared in [config(&[("a", &[("renamed", U, false)])]), config(&[])] {
        placement.reconcile(&undeclared).await.unwrap();
        round(&placement, &undeclared, false).await.unwrap();
        assert_eq!(roles(&placement, "app"), json!([]));
    }

    // Another UUID under the name: the role names it, and the Database
    // holding the first never admits it.
    let other = config(&[("a", &[("notes", V, false)])]);
    placement.reconcile(&other).await.unwrap();
    round(&placement, &other, false).await.unwrap();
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
    round(&removed, &declared, false).await.unwrap();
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
    round(&placement, &declared, false).await.unwrap();
    // It lists no members, so every account reaches it already.
    assert_eq!(placement.security("notes")["members"], Value::Null);
    let id = "org.couchdb.user:heighliner-client-app";
    placement.couch.lock().unwrap().users.remove(id);
    round(&placement, &declared, false).await.unwrap();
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
async fn a_failed_account_does_not_hold_up_the_others() {
    let placement = placement(&[("app=notes", APP), ("other=broken", IDLE)]).await;
    let declared = config(&[("a", &[("notes", U, false), ("broken", V, false)])]);
    placement.reconcile(&declared).await.unwrap();
    placement.couch.lock().unwrap().broken = Some("broken".into());
    placement
        .claimed
        .lock()
        .unwrap()
        .insert(name("broken"), uuid(V));
    assert!(round(&placement, &declared, true).await.is_err());
    assert_eq!(
        roles(&placement, "app"),
        json!([format!("heighliner-database:notes:{U}")])
    );
    assert!(user(&placement, "other").is_none());
}
