#![deny(clippy::all)]
//! QUIC pub/sub broker for quicmq.
//!
//! The [`Broker`] listens on a QUIC endpoint, accepts connections, and routes
//! `PUBLISH` frames to every subscriber of the matching topic. Each connection
//! is handled in its own task by a [`ConnectionHandler`]; each topic owns a
//! [`tokio::sync::broadcast`] channel so a publish fans out to all subscribers
//! without per-subscriber bookkeeping in the hot path.

mod auth;
mod config;
mod connection;
mod delivery;
mod error;
mod handle;
mod hooks;
mod metrics;
mod rate_limit;
mod registry;
mod server;
mod tls;
mod transport;
mod websocket;

pub use auth::{AuthError, Authenticator, ConnectionInfo, Principal, PrincipalKind};
pub use config::{
    BrokerConfig, CertificateConfig, RateLimitConfig, WebSocketConfig, WebSocketTls,
    DEFAULT_EPHEMERAL_QUEUE_CAPACITY,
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
pub use server::Broker;
pub use transport::TransportKind;
