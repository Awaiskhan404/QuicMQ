//! The [`Frame`] enum: the in-memory representation of every wire frame.

use bytes::Bytes;

use crate::error::ErrorCode;
use crate::message::MessageId;
use crate::topic::TopicName;

/// Frame type byte for `SUBSCRIBE`.
pub const TYPE_SUBSCRIBE: u8 = 0x01;
/// Frame type byte for `PUBLISH`.
pub const TYPE_PUBLISH: u8 = 0x02;
/// Frame type byte for `DELIVER`.
pub const TYPE_DELIVER: u8 = 0x03;
/// Frame type byte for `ERROR`.
pub const TYPE_ERROR: u8 = 0x04;
/// Frame type byte for `PING`.
pub const TYPE_PING: u8 = 0x05;
/// Frame type byte for `PONG`.
pub const TYPE_PONG: u8 = 0x06;

/// A single protocol frame, decoded from or ready to encode to the wire.
///
/// Each variant corresponds to one frame type in the wire protocol. The byte
/// layout of each is documented in `CLAUDE.md`; the codec in
/// [`crate::codec`] is the single source of truth for serialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// A client's request to subscribe to a topic.
    Subscribe {
        /// The topic to subscribe to.
        topic: TopicName,
    },
    /// A client's request to publish a payload to a topic.
    Publish {
        /// The destination topic.
        topic: TopicName,
        /// The message payload.
        payload: Bytes,
    },
    /// A message delivered from the broker to a subscriber.
    Deliver {
        /// The broker-assigned message id.
        id: MessageId,
        /// The topic the message was published to.
        topic: TopicName,
        /// The message payload.
        payload: Bytes,
    },
    /// An error reported by the broker to the client.
    Error {
        /// The protocol error code.
        code: ErrorCode,
        /// A human-readable description of the error.
        message: String,
    },
    /// A keepalive request.
    Ping,
    /// A keepalive response.
    Pong,
}

impl Frame {
    /// Returns the wire type byte for this frame.
    pub fn type_byte(&self) -> u8 {
        match self {
            Frame::Subscribe { .. } => TYPE_SUBSCRIBE,
            Frame::Publish { .. } => TYPE_PUBLISH,
            Frame::Deliver { .. } => TYPE_DELIVER,
            Frame::Error { .. } => TYPE_ERROR,
            Frame::Ping => TYPE_PING,
            Frame::Pong => TYPE_PONG,
        }
    }
}
