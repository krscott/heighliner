//! Replica State, read from Syncthing.
//!
//! The states come from Syncthing's folder status and connections; its
//! event stream (see `events`) only says when to look again, so a missed
//! event delays a state but never makes it wrong.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{Client, Driver, Error, Outcome};
use crate::config::{Config, LocalReplica};
use crate::model::{BehindCause, ItemId, NodeId, ReplicaState, Role};

impl Client {
    /// Whether `device` is connected and shares `folder`, as far as
    /// Syncthing has heard from it.
    async fn shares_now(&self, folder: ItemId, device: &str) -> Result<bool, Error> {
        let path = format!("/rest/db/completion?folder={folder}&device={device}");
        let completion: Value = self.get(&path).await?;
        Ok(completion["remoteState"] == "valid")
    }
}

/// Whether a Replica is connected to its senders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Senders {
    /// It has none: it is a source, or the only Replica that sends. (A
    /// mirror with none is an error.)
    None,
    /// It is connected to none of them, for this cause.
    Unconnected(BehindCause),
    Connected,
}

/// A Replica's state, and the senders it was connected to, so that being
/// current can be told to mean it has what all of a set of senders have.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observed {
    pub state: ReplicaState,
    pub connected: BTreeSet<NodeId>,
}

impl Driver {
    /// The states of the Replicas in `outcomes`, the last reconcile's, as
    /// Syncthing has them now, for the Node `me`. A Replica that is behind
    /// has no `last_current` here; the caller knows when it last was.
    pub async fn states(
        &self,
        config: &Config,
        me: &NodeId,
        outcomes: &BTreeMap<ItemId, Outcome>,
    ) -> BTreeMap<ItemId, ReplicaState> {
        self.observe_all(config, me, outcomes)
            .await
            .into_iter()
            .map(|(item, observed)| (item, observed.state))
            .collect()
    }

    /// [`Self::states`], with the senders each Replica was connected to.
    pub async fn observe_all(
        &self,
        config: &Config,
        me: &NodeId,
        outcomes: &BTreeMap<ItemId, Outcome>,
    ) -> BTreeMap<ItemId, Observed> {
        let locals: BTreeMap<ItemId, LocalReplica<'_>> = config
            .replicas_on(me)
            .into_iter()
            .map(|local| (local.item_id, local))
            .collect();
        let mut states = BTreeMap::new();
        let unseen = |state| Observed {
            state,
            connected: BTreeSet::new(),
        };
        for (item, outcome) in outcomes {
            let observed = match locals.get(item) {
                // Removed since the reconcile.
                None if outcome.is_configured() => continue,
                None => unseen(ReplicaState::Error {
                    message: outcome.to_string(),
                }),
                Some(local) if local.replica.paused => unseen(ReplicaState::Paused),
                Some(_) if *outcome != Outcome::Configured => unseen(ReplicaState::Error {
                    message: outcome.to_string(),
                }),
                Some(local) => self
                    .observe(config, me, local)
                    .await
                    .unwrap_or_else(|error| {
                        unseen(ReplicaState::Error {
                            message: format!("can't be read from Syncthing: {error}"),
                        })
                    }),
            };
            states.insert(*item, observed);
        }
        states
    }

    async fn observe(
        &self,
        config: &Config,
        me: &NodeId,
        local: &LocalReplica<'_>,
    ) -> Result<Observed, Error> {
        let client = &self.client;
        let item = local.item_id;
        // A Departed Node no longer sends to anyone.
        let sending = config.senders_to(local.entry, me);
        let mut connected = BTreeSet::new();
        for node in &sending {
            if let Some(info) = config.nodes.get(node)
                && client.shares_now(item, info.device_id.as_str()).await?
            {
                connected.insert(node.clone());
            }
        }
        let senders = match (sending.is_empty(), connected.is_empty()) {
            (true, _) => Senders::None,
            (false, true) => Senders::Unconnected(behind_cause(
                config.departed.contains(me),
                sending.iter().map(|node| local.entry.replicas[node].paused),
            )),
            (false, false) => Senders::Connected,
        };
        if senders == Senders::None && local.replica.role == Role::Mirror {
            return Ok(Observed {
                state: ReplicaState::Error {
                    message:
                        "can't be synced: it's a mirror, and no other replica of its item sends"
                            .into(),
                },
                connected,
            });
        }
        // Read after the senders, so that it includes what Syncthing knows
        // of a sender that has just connected.
        let status: Value = client
            .get(&format!("/rest/db/status?folder={item}"))
            .await?;
        Ok(Observed {
            state: state_of(&status, senders),
            connected,
        })
    }
}

/// Why a Replica is connected to none of its senders, given whether its
/// Node has departed and whether each sender's Replica is paused.
fn behind_cause(departed: bool, mut senders_paused: impl Iterator<Item = bool>) -> BehindCause {
    if departed {
        BehindCause::Departed
    } else if senders_paused.all(|paused| paused) {
        BehindCause::SendersPaused
    } else {
        BehindCause::Unreachable
    }
}

/// A configured, running folder's state, from its Syncthing status.
fn state_of(status: &Value, senders: Senders) -> ReplicaState {
    let count = |key: &str| status[key].as_u64().unwrap_or(0);
    let error = status["error"].as_str().unwrap_or_default();
    if status["state"] == "error" || !error.is_empty() {
        return ReplicaState::Error {
            message: format!("can't be synced: Syncthing reports: {error}"),
        };
    }
    let failed = count("pullErrors");
    if failed > 0 {
        return ReplicaState::Error {
            message: format!("can't sync {failed} items; Syncthing lists them as failed items"),
        };
    }
    let changed = count("receiveOnlyTotalItems");
    if changed > 0 {
        return ReplicaState::Error {
            message: format!(
                "has {changed} items changed locally, which a mirror doesn't send and Syncthing doesn't overwrite; undo the changes (Syncthing lists them as locally changed items)"
            ),
        };
    }
    match senders {
        Senders::None => ReplicaState::Current,
        Senders::Unconnected(cause) => ReplicaState::Behind {
            last_current: None,
            cause,
        },
        Senders::Connected if status["state"] == "idle" && count("needTotalItems") == 0 => {
            ReplicaState::Current
        }
        Senders::Connected => ReplicaState::Syncing {
            files_left: count("needTotalItems"),
            bytes_left: count("needBytes"),
        },
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn idle() -> Value {
        json!({ "state": "idle", "error": "", "needTotalItems": 0, "needBytes": 0 })
    }

    #[test]
    fn a_folder_with_nothing_to_receive_is_current() {
        assert_eq!(state_of(&idle(), Senders::None), ReplicaState::Current);
        assert_eq!(state_of(&idle(), Senders::Connected), ReplicaState::Current);
    }

    #[test]
    fn a_folder_connected_to_no_senders_is_behind() {
        assert_eq!(
            state_of(&idle(), Senders::Unconnected(BehindCause::SendersPaused)),
            ReplicaState::Behind {
                last_current: None,
                cause: BehindCause::SendersPaused
            }
        );
    }

    #[test]
    fn being_behind_is_put_down_to_its_cause() {
        let cause = |departed, paused: &[bool]| behind_cause(departed, paused.iter().copied());
        assert_eq!(cause(false, &[false, false]), BehindCause::Unreachable);
        // Some paused, the others unreachable.
        assert_eq!(cause(false, &[true, false]), BehindCause::Unreachable);
        assert_eq!(cause(false, &[true, true]), BehindCause::SendersPaused);
        // Its Node's departure comes first.
        assert_eq!(cause(true, &[true]), BehindCause::Departed);
        assert_eq!(cause(true, &[false]), BehindCause::Departed);
    }

    #[test]
    fn a_folder_with_items_to_receive_is_syncing() {
        let mut status = idle();
        status["needTotalItems"] = json!(3);
        status["needBytes"] = json!(1024);
        assert_eq!(
            state_of(&status, Senders::Connected),
            ReplicaState::Syncing {
                files_left: 3,
                bytes_left: 1024
            }
        );
        // Still working through what it was told about.
        let mut status = idle();
        status["state"] = json!("syncing");
        assert!(matches!(
            state_of(&status, Senders::Connected),
            ReplicaState::Syncing { .. }
        ));
    }

    #[test]
    fn errors_come_first() {
        let mut status = idle();
        status["state"] = json!("error");
        status["error"] = json!("folder marker missing");
        assert!(matches!(
            state_of(&status, Senders::Connected),
            ReplicaState::Error { message } if message.contains("folder marker missing")
        ));
        let mut status = idle();
        status["pullErrors"] = json!(2);
        assert!(matches!(
            state_of(&status, Senders::None),
            ReplicaState::Error { .. }
        ));
        let mut status = idle();
        status["receiveOnlyTotalItems"] = json!(1);
        assert!(matches!(
            state_of(&status, Senders::Connected),
            ReplicaState::Error { .. }
        ));
    }
}
