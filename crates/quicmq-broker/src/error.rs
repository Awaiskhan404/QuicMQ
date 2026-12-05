//! The [`BrokerError`] type covering startup, TLS, and connection failures.

use std::net::SocketAddr;

use thiserror::Error;

/// Errors produced by the broker during startup and operation.
#[derive(Debug, Error)]
pub enum BrokerError {
    /// Binding the QUIC endpoint to the listen address failed.
    #[error("failed to bind QUIC endpoint to {addr}: {source}")]
    Bind {
        /// The address the broker tried to bind.
        addr: SocketAddr,
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// Binding the WebSocket listener to its address failed.
    #[error("failed to bind WebSocket listener to {addr}: {source}")]
    WebSocketBind {
        /// The address the broker tried to bind.
        addr: SocketAddr,
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// Generating or loading the TLS certificate failed.
    #[error("TLS configuration error: {0}")]
    Tls(String),

    /// Reading a certificate or key file from disk failed.
    #[error("failed to read {path}: {source}")]
    CertIo {
        /// The path that could not be read.
        path: String,
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// A QUIC connection-level error occurred while serving a client.
    #[error("connection error: {0}")]
    Connection(#[from] quinn::ConnectionError),

    /// An error occurred while reading or writing protocol frames.
    #[error("protocol error: {0}")]
    Protocol(#[from] quicmq_core::ProtocolError),

    /// An error occurred in the write-ahead log.
    #[error("write-ahead log error: {0}")]
    Wal(#[from] quicmq_wal::WalError),

    /// The Prometheus metrics recorder or scrape endpoint failed to start.
    #[error("metrics error: {0}")]
    Metrics(String),

    /// An in-process publish carried a payload over
    /// [`BrokerConfig::max_payload_bytes`](crate::BrokerConfig).
    #[error("payload of {size} bytes exceeds limit of {limit}")]
    PayloadTooLarge {
        /// The rejected payload's size.
        size: usize,
        /// The configured limit.
        limit: usize,
    },

    /// The broker has been shut down; in-process operations are refused.
    #[error("broker has shut down")]
    ShutDown,

    /// The topic is closed (or was deleted while the operation waited for
    /// it) and accepts no publishes.
    #[error("topic {topic} is closed: {reason}")]
    TopicClosed {
        /// The topic.
        topic: String,
        /// The reason given when it was closed.
        reason: String,
    },
}
