//! Error types for the quicmq wire protocol and core domain types.

use thiserror::Error;

/// Protocol-level error codes as defined by the wire protocol.
///
/// These map directly to the `code` field of an `ERROR` frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum ErrorCode {
    /// The topic name violated the character or structural rules.
    TopicNameInvalid = 1001,
    /// The topic name exceeded the 255-byte maximum.
    TopicNameTooLong = 1002,
    /// The payload exceeded the broker's configured maximum.
    PayloadTooLarge = 1003,
    /// The frame type byte did not match any known frame.
    UnknownFrameType = 1004,
    /// The frame could not be parsed from its bytes.
    MalformedFrame = 1005,
    /// The connection exceeded its configured publish rate limit.
    RateLimited = 1006,
    /// Authentication failed: the first frame was not `AUTH`, the token was
    /// rejected, or it did not arrive in time. The broker closes the
    /// connection after sending this code.
    AuthenticationFailed = 1007,
    /// The connection's principal is not permitted to perform the requested
    /// operation on the topic. The connection stays open.
    NotAuthorized = 1008,
    /// `REPLAY` was requested for a topic that keeps no history (an ephemeral
    /// topic), or a resumed subscription's history could not be read. The
    /// connection stays open.
    ReplayUnavailable = 1009,
    /// The topic has been closed: it accepts no more publishes. Also the code
    /// of the `SUBSCRIPTION_END` sent to its subscribers.
    TopicClosed = 1010,
    /// The topic has been deleted. The code of the `SUBSCRIPTION_END` sent to
    /// its subscribers.
    TopicDeleted = 1011,
    /// The embedding application removed this subscription. The code of the
    /// `SUBSCRIPTION_END` sent to the subscriber.
    SubscriptionRevoked = 1012,
    /// The broker is shutting down. Sent in `GOAWAY`.
    ShuttingDown = 1013,
    /// The embedding application closed the connection. Sent in `GOAWAY`
    /// when it gave no application code of its own.
    ConnectionClosed = 1014,
}

impl ErrorCode {
    /// Returns the numeric wire value for this error code.
    pub fn as_u16(self) -> u16 {
        self as u16
    }

    /// Parses an error code from its numeric wire value.
    ///
    /// Returns `None` if the value does not correspond to a known code.
    pub fn from_u16(value: u16) -> Option<Self> {
        match value {
            1001 => Some(Self::TopicNameInvalid),
            1002 => Some(Self::TopicNameTooLong),
            1003 => Some(Self::PayloadTooLarge),
            1004 => Some(Self::UnknownFrameType),
            1005 => Some(Self::MalformedFrame),
            1006 => Some(Self::RateLimited),
            1007 => Some(Self::AuthenticationFailed),
            1008 => Some(Self::NotAuthorized),
            1009 => Some(Self::ReplayUnavailable),
            1010 => Some(Self::TopicClosed),
            1011 => Some(Self::TopicDeleted),
            1012 => Some(Self::SubscriptionRevoked),
            1013 => Some(Self::ShuttingDown),
            1014 => Some(Self::ConnectionClosed),
            _ => None,
        }
    }

    /// The code to put in an `ERROR` answering a frame from a client that
    /// does not use request-scoped frames.
    ///
    /// Clients predating codes 1010 and up cannot decode them (an unknown
    /// code makes the whole `ERROR` malformed to them), so those codes are
    /// mapped onto the closest older one: a refusal because a topic is closed
    /// or gone becomes `NOT_AUTHORIZED`, anything else `MALFORMED_FRAME`.
    pub fn for_legacy_client(self) -> Self {
        match self {
            Self::TopicClosed | Self::TopicDeleted | Self::SubscriptionRevoked => {
                Self::NotAuthorized
            }
            Self::ShuttingDown | Self::ConnectionClosed => Self::MalformedFrame,
            other => other,
        }
    }
}

/// The lowest application-defined close code an embedder may put in a
/// `GOAWAY`.
pub const APPLICATION_CODE_MIN: u16 = 4000;
/// The highest application-defined close code an embedder may put in a
/// `GOAWAY`.
pub const APPLICATION_CODE_MAX: u16 = 4999;

/// Errors produced when validating a [`crate::topic::TopicName`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TopicError {
    /// The topic name was the empty string.
    #[error("topic name must not be empty")]
    Empty,
    /// The topic name exceeded 255 bytes when UTF-8 encoded.
    #[error("topic name must not exceed 255 bytes (was {0} bytes)")]
    TooLong(usize),
    /// The topic name contained a character outside `[a-zA-Z0-9._-]`.
    #[error("topic name contains invalid character {0:?}")]
    InvalidCharacter(char),
    /// The topic name began with a `.`.
    #[error("topic name must not begin with '.'")]
    LeadingDot,
    /// The topic name ended with a `.`.
    #[error("topic name must not end with '.'")]
    TrailingDot,
}

impl TopicError {
    /// Maps this validation error to its protocol [`ErrorCode`].
    pub fn code(&self) -> ErrorCode {
        match self {
            TopicError::TooLong(_) => ErrorCode::TopicNameTooLong,
            _ => ErrorCode::TopicNameInvalid,
        }
    }
}

/// Errors produced while encoding or decoding frames.
#[derive(Debug, Error)]
pub enum ProtocolError {
    /// An I/O error occurred while reading from or writing to the stream.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    /// The peer closed the stream before a full frame could be read.
    #[error("unexpected end of stream while reading frame")]
    UnexpectedEof,
    /// The frame type byte was not a recognised type.
    #[error("unknown frame type: {0:#04x}")]
    UnknownFrameType(u8),
    /// The frame payload could not be parsed.
    #[error("malformed frame: {0}")]
    Malformed(&'static str),
    /// The advertised frame length exceeded the maximum we will buffer.
    #[error("frame length {0} exceeds maximum {1}")]
    FrameTooLarge(u32, u32),
    /// A topic name embedded in a frame failed validation.
    #[error("invalid topic in frame: {0}")]
    Topic(#[from] TopicError),
}

impl ProtocolError {
    /// Maps this error to a protocol [`ErrorCode`] where one applies.
    pub fn code(&self) -> ErrorCode {
        match self {
            ProtocolError::UnknownFrameType(_) => ErrorCode::UnknownFrameType,
            ProtocolError::Topic(e) => e.code(),
            _ => ErrorCode::MalformedFrame,
        }
    }
}
