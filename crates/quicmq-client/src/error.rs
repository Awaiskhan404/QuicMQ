//! The [`ClientError`] type.

use thiserror::Error;

/// Errors produced by the quicmq client.
#[derive(Debug, Error)]
pub enum ClientError {
    /// Building or configuring the QUIC endpoint failed.
    #[error("failed to configure client endpoint: {0}")]
    Endpoint(String),

    /// The TLS client configuration could not be built.
    #[error("TLS configuration error: {0}")]
    Tls(String),

    /// Initiating the connection failed before the handshake.
    #[error("failed to start connection: {0}")]
    Connect(String),

    /// The QUIC connection or handshake failed.
    #[error("connection error: {0}")]
    Connection(#[from] quinn::ConnectionError),

    /// The broker rejected the connection's authentication token (or the
    /// token did not arrive in time). The message is the broker's reason.
    #[error("authentication failed: {0}")]
    AuthenticationFailed(String),

    /// The broker answered the connection handshake with an error other than
    /// an authentication failure — for example a broker that does not support
    /// authentication at all.
    #[error("broker rejected the connection ({code:?}): {message}")]
    Rejected {
        /// The error code the broker sent.
        code: quicmq_core::ErrorCode,
        /// The broker's description.
        message: String,
    },

    /// The WebSocket handshake or connection failed.
    #[error("websocket error: {0}")]
    WebSocket(String),

    /// The operation did not complete within its configured timeout.
    #[error("timed out: {0}")]
    Timeout(&'static str),

    /// Opening or accepting a stream failed.
    #[error("stream error: {0}")]
    Stream(String),

    /// The connection has closed and no further operations can complete.
    #[error("connection closed")]
    ConnectionClosed,

    /// An error occurred while reading or writing protocol frames.
    #[error("protocol error: {0}")]
    Protocol(#[from] quicmq_core::ProtocolError),

    /// A value passed to a convenience publisher (such as
    /// [`crate::QuicMQClient::publish_json`]) could not be serialized.
    #[error("failed to serialize message payload: {0}")]
    Serialize(String),
}
