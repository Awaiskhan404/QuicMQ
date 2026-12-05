#![deny(clippy::all)]
//! QUIC pub/sub broker for quicmq.
//!
//! The [`Broker`] listens on a QUIC endpoint (and optionally a WebSocket
//! listener carrying the same frame protocol), accepts connections, and routes
//! `PUBLISH` frames to every subscriber of the matching topic. Each connection
//! is handled in its own task; each subscriber has bounded per-priority queues,
//! so a publish fans out without ever waiting on a slow consumer.
//!
//! Embedders extend it without forking:
//!
//! - [`Authenticator`] — verify a token on connect and bind a [`Principal`];
//! - [`Hooks`] — connection lifecycle callbacks and per-topic authorization;
//! - [`DeliveryClassResolver`] / [`DeliveryClassRules`] — choose which topics
//!   are durable (logged, replayable) and which ephemeral (memory only);
//! - [`BrokerHandle`] — publish and subscribe in-process, with no network
//!   connection; manage topic lifecycles (create, close, delete with WAL
//!   cleanup); close connections and end subscriptions from outside.
/// Re-exported: connection ids ([`ConnectionInfo::id`]) are UUIDs.
pub use uuid::Uuid;

mod auth;
mod config;
mod connection;
mod control;
mod cursor;
mod delivery;
mod error;
mod fanout;
mod handle;
mod hooks;
mod lifecycle;
mod metrics;
mod rate_limit;
mod registry;
mod server;
mod tls;
mod transport;
mod websocket;

pub use auth::{AuthError, Authenticator, ConnectionInfo, Principal, PrincipalKind};
pub use config::{
    BrokerConfig, CertificateConfig, LimitScope, MetricLabels, PublishLimit, RateLimitConfig,
    TokenBucket, TopicLabels, WebSocketConfig, WebSocketTls, DEFAULT_EPHEMERAL_QUEUE_CAPACITY,
};
pub use delivery::{
    DeliveryClass, DeliveryClassResolver, DeliveryClassRules, UnknownDeliveryClass,
};

/// Re-exported so embedders can implement the broker's async traits
/// ([`Authenticator`], [`Hooks`]) without depending on `async-trait`
/// themselves.
pub use async_trait::async_trait;
pub use error::BrokerError;
pub use handle::{BrokerHandle, LocalSubscription, PublishReceipt};
pub use hooks::{AllowAll, Denied, Hooks};
pub use lifecycle::{CloseReason, InvalidCloseCode, SubscribeOptions, SubscriptionEnd, TopicInfo};
pub use server::Broker;
pub use transport::TransportKind;
