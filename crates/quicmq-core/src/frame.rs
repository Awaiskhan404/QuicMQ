//! The [`Frame`] enum: the in-memory representation of every wire frame.
//!
//! # Protocol version 2 (Phase 5)
//!
//! Phase 5 is a breaking wire-protocol change. Every frame that carries a
//! payload — `PUBLISH` and `DELIVER` — now embeds a one-byte content type and
//! a one-byte priority immediately before the payload bytes:
//!
//! ```text
//! PUBLISH  [u16 topic_len][topic][u8 content_type][u8 priority][payload]
//! DELIVER  [u64 msg_id][u16 topic_len][topic][u8 content_type][u8 priority][payload]
//! ```
//!
//! All other frames (`SUBSCRIBE`, `ERROR`, `PING`, `PONG`, `ACK`, `REPLAY`) are
//! unchanged from protocol version 1. There is no explicit version byte on the
//! wire yet — an explicit version negotiation is Phase 6 scope.
//!
//! # Authentication frames
//!
//! `AUTH` and `AUTH_OK` are additive: a client that never sends `AUTH` and a
//! broker with no authenticator configured interoperate exactly as before.
//!
//! ```text
//! AUTH     [token: bytes]                       (client -> broker)
//! AUTH_OK  [u16 id_len][principal_id: utf8]     (broker -> client)
//! ```
//!
//! The `AUTH` payload is the opaque token, verbatim. Bytes after the principal
//! id in `AUTH_OK` are reserved for future use and ignored by decoders.

use bytes::Bytes;

use crate::content_type::ContentType;
use crate::error::ErrorCode;
use crate::message::MessageId;
use crate::priority::Priority;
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
/// Frame type byte for `ACK`.
pub const TYPE_ACK: u8 = 0x07;
/// Frame type byte for `REPLAY`.
pub const TYPE_REPLAY: u8 = 0x08;
/// Frame type byte for `AUTH`.
pub const TYPE_AUTH: u8 = 0x09;
/// Frame type byte for `AUTH_OK`.
pub const TYPE_AUTH_OK: u8 = 0x0A;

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
        /// The publisher-declared content type of the payload.
        content_type: ContentType,
        /// The delivery priority of this message.
        priority: Priority,
        /// The message payload.
        payload: Bytes,
    },
    /// A message delivered from the broker to a subscriber.
    Deliver {
        /// The broker-assigned message id.
        msg_id: MessageId,
        /// The topic the message was published to.
        topic: TopicName,
        /// The publisher-declared content type of the payload.
        content_type: ContentType,
        /// The delivery priority of this message.
        priority: Priority,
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
    /// A client's acknowledgement that it has durably processed a message.
    ///
    /// The broker records this as the subscriber's last-acked id so a replay
    /// after reconnect can resume from the right point.
    Ack {
        /// The id of the message being acknowledged.
        msg_id: MessageId,
    },
    /// A client's request to replay a topic's messages from a given offset.
    ///
    /// The broker streams every message on `topic` with id `>= from` from the
    /// write-ahead log, on the topic's dedicated delivery stream.
    Replay {
        /// The topic to replay.
        topic: TopicName,
        /// The lowest message id to replay, inclusive.
        from: MessageId,
    },
    /// A client's credentials, sent as the first frame on a connection to a
    /// broker that requires authentication.
    ///
    /// The token is opaque to the protocol: the broker hands it unchanged to
    /// its configured authenticator.
    Auth {
        /// The opaque authentication token.
        token: Bytes,
    },
    /// The broker's confirmation that an `AUTH` frame was accepted.
    ///
    /// Carries the stable id of the principal the connection is now bound to.
    AuthOk {
        /// The id of the authenticated principal.
        principal_id: String,
    },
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
            Frame::Ack { .. } => TYPE_ACK,
            Frame::Replay { .. } => TYPE_REPLAY,
            Frame::Auth { .. } => TYPE_AUTH,
            Frame::AuthOk { .. } => TYPE_AUTH_OK,
        }
    }
}
