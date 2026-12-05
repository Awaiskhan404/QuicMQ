//! The [`ClientError`] type, and why subscriptions and connections end.

use thiserror::Error;

/// Why a subscription made with
/// [`subscribe_with`](crate::QuicMQClient::subscribe_with) ended while the
/// connection stayed open.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscriptionEndReason {
    /// The broker ended it (`SUBSCRIPTION_END`): the topic was closed
    /// (`TOPIC_CLOSED`, 1010) or deleted (`TOPIC_DELETED`, 1011), the
    /// application behind the broker removed it (`SUBSCRIPTION_REVOKED`,
    /// 1012), or a resumed subscription's history could not be read
    /// (`REPLAY_UNAVAILABLE`, 1009).
    Broker {
        /// The code (see [`quicmq_core::ErrorCode::from_u16`]).
        code: u16,
        /// The broker's reason.
        reason: String,
    },
    /// The application unsubscribed.
    Unsubscribed,
    /// A newer subscription to the same topic on this connection replaced it.
    Replaced,
    /// The application did not keep up: the subscription's queue filled, so
    /// it was ended rather than silently skipping messages. Subscribe again
    /// resuming after [`Subscriber::last_msg_id`](crate::Subscriber::last_msg_id)
    /// to continue without a gap.
    Lagged,
}

impl std::fmt::Display for SubscriptionEndReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Broker { code, reason } => write!(f, "ended by the broker ({code}): {reason}"),
            Self::Unsubscribed => f.write_str("unsubscribed"),
            Self::Replaced => f.write_str("replaced by a newer subscription"),
            Self::Lagged => f.write_str("the subscriber fell behind"),
        }
    }
}

/// Why a connection ended.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseReason {
    /// The broker closed it and said why: a `GOAWAY` (for example code 1013
    /// `SHUTTING_DOWN`, 1014 `CONNECTION_CLOSED`, or an application code in
    /// 4000-4999), or the code and reason of the QUIC application close or
    /// WebSocket close frame.
    Broker {
        /// The close code.
        code: u16,
        /// The broker's reason.
        reason: String,
    },
    /// The application closed the connection (or dropped the client).
    Local,
    /// The connection was lost without a reason from the broker: network
    /// failure, idle timeout, or a broker that went away.
    Lost(String),
}

impl CloseReason {
    /// The broker's code, when the broker gave one.
    pub fn code(&self) -> Option<u16> {
        match self {
            Self::Broker { code, .. } => Some(*code),
            _ => None,
        }
    }
}

impl std::fmt::Display for CloseReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Broker { code, reason } => write!(f, "closed by the broker ({code}): {reason}"),
            Self::Local => f.write_str("closed by the application"),
            Self::Lost(detail) => write!(f, "connection lost: {detail}"),
        }
    }
}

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

    /// The broker refused a request — a request-scoped subscribe,
    /// unsubscribe or publish answered with an `ERROR` carrying its request
    /// id — or answered the connection handshake with an error other than an
    /// authentication failure.
    #[error("broker rejected the request ({code:?}): {message}")]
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

    /// The subscription ended while the connection stayed open.
    #[error("subscription ended: {0}")]
    SubscriptionEnded(SubscriptionEndReason),

    /// A value passed to a convenience publisher (such as
    /// [`crate::QuicMQClient::publish_json`]) could not be serialized.
    #[error("failed to serialize message payload: {0}")]
    Serialize(String),
}
