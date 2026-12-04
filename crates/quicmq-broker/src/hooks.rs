//! Embedder hooks: connection lifecycle callbacks and per-topic authorization.
//!
//! Install an implementation with
//! [`Broker::with_hooks`](crate::Broker::with_hooks). The broker calls it for
//! every network connection, on both transports:
//!
//! - [`Hooks::on_connect`] once the connection is bound to its principal
//!   (after authentication, if configured), before the client is told it is
//!   connected and before any of its commands are processed;
//! - [`Hooks::authorize_subscribe`] for every `SUBSCRIBE` **and** every
//!   `REPLAY` (replay reads the same data a subscription would);
//! - [`Hooks::authorize_publish`] for every `PUBLISH` that passed the rate
//!   limit and size checks;
//! - [`Hooks::on_disconnect`] exactly once for every connection that received
//!   `on_connect`, however the connection ends — client close, network loss,
//!   idle timeout, or broker shutdown.
//!
//! A denial sends the client an `ERROR` with code `NOT_AUTHORIZED` and leaves
//! the connection open. In-process operations through a
//! [`BrokerHandle`](crate::BrokerHandle) are trusted and never consult hooks;
//! a hook may itself hold a handle (see [`Broker::handle`](crate::Broker::handle)).
//!
//! Hooks run inline on the connection's command loop, so a slow hook delays
//! that connection (and only that connection). Keep them fast, or hand slow
//! work to a task of your own.

use async_trait::async_trait;
use quicmq_core::TopicName;

use crate::auth::{ConnectionInfo, Principal};

/// Why a hook refused an operation.
///
/// The reason is sent to the client in the `ERROR` frame, so it must not
/// contain secrets or internal details.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct Denied {
    reason: String,
}

impl Denied {
    /// Creates a denial with a client-visible `reason`.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    /// The client-visible reason.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

/// Lifecycle and authorization callbacks for network connections.
///
/// Every method has a default — allow everything, do nothing — so implement
/// only what you need, with [`async_trait`](crate::async_trait):
///
/// ```
/// use quicmq_broker::{async_trait, Denied, Hooks, Principal, PrincipalKind};
/// use quicmq_core::TopicName;
///
/// /// Only services may publish to `announcements.*`; anyone may read it.
/// struct Policy;
///
/// #[async_trait]
/// impl Hooks for Policy {
///     async fn authorize_publish(
///         &self,
///         principal: &Principal,
///         topic: &TopicName,
///     ) -> Result<(), Denied> {
///         let restricted = topic.as_str().starts_with("announcements.");
///         if restricted && principal.kind() != &PrincipalKind::Service {
///             return Err(Denied::new("read-only topic"));
///         }
///         Ok(())
///     }
/// }
/// ```
#[async_trait]
pub trait Hooks: Send + Sync + 'static {
    /// Called once a connection is bound to `principal`, before the client is
    /// acknowledged and before any of its frames are processed.
    async fn on_connect(&self, principal: &Principal, connection: &ConnectionInfo) {
        let _ = (principal, connection);
    }

    /// Called exactly once when a connection that received
    /// [`on_connect`](Self::on_connect) ends, whatever the cause.
    async fn on_disconnect(&self, principal: &Principal, connection: &ConnectionInfo) {
        let _ = (principal, connection);
    }

    /// Decides whether `principal` may subscribe to — or replay — `topic`.
    async fn authorize_subscribe(
        &self,
        principal: &Principal,
        topic: &TopicName,
    ) -> Result<(), Denied> {
        let _ = (principal, topic);
        Ok(())
    }

    /// Decides whether `principal` may publish to `topic`.
    async fn authorize_publish(
        &self,
        principal: &Principal,
        topic: &TopicName,
    ) -> Result<(), Denied> {
        let _ = (principal, topic);
        Ok(())
    }
}

/// The default hooks: allow every operation, ignore lifecycle events.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAll;

#[async_trait]
impl Hooks for AllowAll {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::TransportKind;

    #[tokio::test]
    async fn allow_all_allows_everything() {
        let principal = Principal::user("u");
        let topic = TopicName::new("any.topic").expect("topic");
        let info = ConnectionInfo::new(
            uuid::Uuid::nil(),
            TransportKind::Quic,
            "127.0.0.1:1".parse().expect("addr"),
        );
        AllowAll.on_connect(&principal, &info).await;
        assert_eq!(
            AllowAll.authorize_subscribe(&principal, &topic).await,
            Ok(())
        );
        assert_eq!(AllowAll.authorize_publish(&principal, &topic).await, Ok(()));
        AllowAll.on_disconnect(&principal, &info).await;
    }

    #[test]
    fn denied_carries_its_reason() {
        let denied = Denied::new("nope");
        assert_eq!(denied.reason(), "nope");
        assert_eq!(denied.to_string(), "nope");
    }
}
