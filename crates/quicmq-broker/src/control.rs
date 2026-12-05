//! Embedder control over live network connections: closing them and ending
//! their subscriptions from outside their command loops.

use std::collections::HashSet;
use std::sync::Arc;

use dashmap::DashMap;
use quicmq_core::{ErrorCode, TopicName};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use uuid::Uuid;

use crate::auth::ConnectionInfo;
use crate::lifecycle::{CloseReason, SubscriptionEnd};

/// Capacity of each connection's command queue.
pub(crate) const COMMAND_CAPACITY: usize = 64;

/// A command for one connection's command loop.
pub(crate) enum ConnCommand {
    /// Send `GOAWAY` (to clients that understand it) and close.
    Close(CloseReason),
    /// End the connection's subscription to `topic` with `end`.
    DropSubscription {
        topic: TopicName,
        end: SubscriptionEnd,
    },
}

/// One registered connection.
struct ConnEntry {
    principal: Arc<str>,
    info: ConnectionInfo,
    commands: mpsc::Sender<ConnCommand>,
    /// The connection handler's token: cancelling it tears the connection
    /// down without a `GOAWAY`, the fallback for a connection too stuck to
    /// take a command.
    cancel: CancellationToken,
}

/// Every authenticated network connection, by connection id and principal.
#[derive(Default)]
pub(crate) struct ConnectionRegistry {
    by_id: DashMap<Uuid, ConnEntry>,
    by_principal: DashMap<Arc<str>, HashSet<Uuid>>,
}

impl ConnectionRegistry {
    /// Registers a connection bound to `principal_id`.
    pub(crate) fn register(
        &self,
        info: &ConnectionInfo,
        principal_id: &str,
        commands: mpsc::Sender<ConnCommand>,
        cancel: CancellationToken,
    ) {
        let principal: Arc<str> = Arc::from(principal_id);
        self.by_principal
            .entry(Arc::clone(&principal))
            .or_default()
            .insert(info.id);
        self.by_id.insert(
            info.id,
            ConnEntry {
                principal,
                info: info.clone(),
                commands,
                cancel,
            },
        );
    }

    /// Forgets a connection.
    pub(crate) fn deregister(&self, id: Uuid) {
        let Some((_, entry)) = self.by_id.remove(&id) else {
            return;
        };
        if let Some(mut ids) = self.by_principal.get_mut(&entry.principal) {
            ids.remove(&id);
        }
        self.by_principal
            .remove_if(&entry.principal, |_, ids| ids.is_empty());
    }

    /// Ids of `principal_id`'s connections.
    fn ids_of(&self, principal_id: &str) -> Vec<Uuid> {
        self.by_principal
            .get(principal_id)
            .map(|ids| ids.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Closes connection `id`. Returns `false` if it is not connected.
    pub(crate) fn close(&self, id: Uuid, reason: CloseReason) -> bool {
        let Some(entry) = self.by_id.get(&id) else {
            return false;
        };
        match entry.commands.try_send(ConnCommand::Close(reason)) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                // The connection is not processing its commands; tear it
                // down rather than leave it open.
                warn!(connection_id = %id, "connection command queue full; closing without GOAWAY");
                entry.cancel.cancel();
                true
            }
            Err(TrySendError::Closed(_)) => false,
        }
    }

    /// Closes every connection of `principal_id`; returns how many.
    pub(crate) fn close_principal(&self, principal_id: &str, reason: CloseReason) -> usize {
        self.ids_of(principal_id)
            .into_iter()
            .filter(|id| self.close(*id, reason.clone()))
            .count()
    }

    /// Asks connection `id` to end its subscription to `topic`. Returns
    /// `false` if it is not connected or cannot take the command now.
    pub(crate) fn drop_subscription(&self, id: Uuid, topic: &TopicName, reason: &str) -> bool {
        let Some(entry) = self.by_id.get(&id) else {
            return false;
        };
        let command = ConnCommand::DropSubscription {
            topic: topic.clone(),
            end: SubscriptionEnd::new(ErrorCode::SubscriptionRevoked, reason),
        };
        match entry.commands.try_send(command) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                warn!(connection_id = %id, %topic, "connection command queue full; subscription not dropped");
                false
            }
            Err(TrySendError::Closed(_)) => false,
        }
    }

    /// Asks every connection of `principal_id` to end its subscription to
    /// `topic`; returns how many took the command.
    pub(crate) fn drop_principal_subscription(
        &self,
        principal_id: &str,
        topic: &TopicName,
        reason: &str,
    ) -> usize {
        self.ids_of(principal_id)
            .into_iter()
            .filter(|id| self.drop_subscription(*id, topic, reason))
            .count()
    }

    /// The connections of `principal_id`.
    pub(crate) fn connections_of(&self, principal_id: &str) -> Vec<ConnectionInfo> {
        self.ids_of(principal_id)
            .into_iter()
            .filter_map(|id| self.by_id.get(&id).map(|entry| entry.info.clone()))
            .collect()
    }

    /// How many connections are registered.
    pub(crate) fn count(&self) -> usize {
        self.by_id.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::TransportKind;

    fn info(id: u128) -> ConnectionInfo {
        ConnectionInfo::new(
            Uuid::from_u128(id),
            TransportKind::Quic,
            "127.0.0.1:1".parse().expect("addr"),
        )
    }

    #[test]
    fn registers_by_id_and_principal_and_forgets() {
        let registry = ConnectionRegistry::default();
        let (tx, _rx) = mpsc::channel(4);
        registry.register(&info(1), "alice", tx.clone(), CancellationToken::new());
        registry.register(&info(2), "alice", tx.clone(), CancellationToken::new());
        registry.register(&info(3), "bob", tx, CancellationToken::new());
        assert_eq!(registry.count(), 3);
        assert_eq!(registry.connections_of("alice").len(), 2);
        registry.deregister(Uuid::from_u128(1));
        registry.deregister(Uuid::from_u128(2));
        assert!(registry.connections_of("alice").is_empty());
        assert!(registry.by_principal.get("alice").is_none());
        assert_eq!(registry.count(), 1);
        registry.deregister(Uuid::from_u128(2));
    }

    #[test]
    fn close_sends_a_command_or_cancels_a_stuck_connection() {
        let registry = ConnectionRegistry::default();
        let (tx, mut rx) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        registry.register(&info(1), "alice", tx, cancel.clone());
        assert_eq!(
            registry.close_principal("alice", CloseReason::new("one")),
            1
        );
        assert!(matches!(rx.try_recv(), Ok(ConnCommand::Close(_))));

        // Fill the queue: the next close cancels instead.
        assert!(registry.drop_subscription(
            Uuid::from_u128(1),
            &TopicName::new("t").expect("topic"),
            "left"
        ));
        assert!(!registry.drop_subscription(
            Uuid::from_u128(1),
            &TopicName::new("t").expect("topic"),
            "queue full"
        ));
        assert!(registry.close(Uuid::from_u128(1), CloseReason::new("two")));
        assert!(cancel.is_cancelled());

        assert!(!registry.close(Uuid::from_u128(9), CloseReason::new("nobody")));
        assert_eq!(registry.close_principal("nobody", CloseReason::new("x")), 0);
    }
}
