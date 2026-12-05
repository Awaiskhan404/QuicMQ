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
//!
//! # Request-scoped frames
//!
//! `SUBSCRIBE`, `PUBLISH` and `ERROR` carry no correlation, so a client that
//! pipelines requests cannot tell which one the broker refused, and it never
//! learns when a subscription is live. The request-scoped frames close that
//! gap. Each request carries a client-chosen `request_id` (non-zero, unique
//! among the connection's requests in flight); the broker answers it with
//! exactly one reply that echoes the id: the matching `*_OK` frame, or an
//! `ERROR` whose trailing `request_id` names the request.
//!
//! ```text
//! SUBSCRIBE_REQ     [u32 request_id][u8 flags][u64 after_id][u16 topic_len][topic]   (client -> broker)
//! SUBSCRIBE_OK      [u32 request_id][u8 flags][u16 topic_len][topic]                 (broker -> client)
//! UNSUBSCRIBE       [u32 request_id][u16 topic_len][topic]                           (client -> broker)
//! UNSUBSCRIBE_OK    [u32 request_id][u16 topic_len][topic]                           (broker -> client)
//! PUBLISH_REQ       [u32 request_id][u16 topic_len][topic][u8 content_type][u8 priority][payload]
//! PUBLISH_OK        [u32 request_id][u64 msg_id]                                     (broker -> client)
//! SUBSCRIPTION_END  [u16 code][u16 topic_len][topic][u16 reason_len][reason]          (broker -> client)
//! GOAWAY            [u16 code][u16 reason_len][reason]                               (broker -> client)
//! ERROR             [u16 code][u16 msg_len][message][u32 request_id]?
//! ```
//!
//! `SUBSCRIBE_REQ` flag bit 0 (`RESUME`) asks the broker to deliver the topic's
//! retained messages with ids greater than `after_id` before live ones, with no
//! gap and no duplicate between the two. `SUBSCRIBE_OK` flag bit 0
//! (`EPHEMERAL`) tells the client the topic keeps no history, so a resume
//! request was served live-only. All other flag bits are reserved: senders set
//! them to zero and receivers ignore them.
//!
//! The broker sends these frames only to clients that use them: a connection
//! that never sends a request-scoped frame sees exactly the protocol it saw
//! before, so existing clients keep working unchanged.
//!
//! # Slow consumers
//!
//! ```text
//! RESYNC            [u16 topic_len][topic][u64 dropped]                              (broker -> client)
//! ```
//!
//! A subscriber of an ephemeral topic that cannot keep up loses messages
//! rather than slowing the topic down. A request-scoped subscription is told
//! where: `RESYNC` travels on the subscription's delivery stream in place of
//! the `dropped` messages it lost, so the application knows to fetch the
//! current state from wherever it keeps it. The subscription stays live.
//! Bytes after `dropped` are reserved and ignored by decoders.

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
/// Frame type byte for `SUBSCRIBE_REQ`.
pub const TYPE_SUBSCRIBE_REQ: u8 = 0x0B;
/// Frame type byte for `SUBSCRIBE_OK`.
pub const TYPE_SUBSCRIBE_OK: u8 = 0x0C;
/// Frame type byte for `UNSUBSCRIBE`.
pub const TYPE_UNSUBSCRIBE: u8 = 0x0D;
/// Frame type byte for `UNSUBSCRIBE_OK`.
pub const TYPE_UNSUBSCRIBE_OK: u8 = 0x0E;
/// Frame type byte for `PUBLISH_REQ`.
pub const TYPE_PUBLISH_REQ: u8 = 0x0F;
/// Frame type byte for `PUBLISH_OK`.
pub const TYPE_PUBLISH_OK: u8 = 0x10;
/// Frame type byte for `SUBSCRIPTION_END`.
pub const TYPE_SUBSCRIPTION_END: u8 = 0x11;
/// Frame type byte for `GOAWAY`.
pub const TYPE_GOAWAY: u8 = 0x12;
/// Frame type byte for `RESYNC`.
pub const TYPE_RESYNC: u8 = 0x13;

/// `SUBSCRIBE_REQ` flag: resume after `after_id` instead of starting live.
pub const SUBSCRIBE_FLAG_RESUME: u8 = 0x01;
/// `SUBSCRIBE_OK` flag: the topic is ephemeral and keeps no history.
pub const SUBSCRIBE_OK_FLAG_EPHEMERAL: u8 = 0x01;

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
        /// The request this error answers, when it answers a request-scoped
        /// frame (`SUBSCRIBE_REQ`, `UNSUBSCRIBE`, `PUBLISH_REQ`). Encoded as a
        /// trailing `u32` that decoders predating it ignore.
        request_id: Option<u32>,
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
    /// A client's request to subscribe to a topic, answered with
    /// `SUBSCRIBE_OK` or an `ERROR` carrying the same `request_id`.
    ///
    /// With `resume_after`, the broker first delivers the topic's retained
    /// messages with ids greater than it, then live messages, with no gap and
    /// no duplicate at the seam. A request for a topic the connection already
    /// subscribes to replaces that subscription.
    SubscribeReq {
        /// Client-chosen correlation id, echoed in the reply.
        request_id: u32,
        /// The topic to subscribe to.
        topic: TopicName,
        /// The last message id the client already has, if resuming.
        resume_after: Option<MessageId>,
    },
    /// The broker's confirmation that a `SUBSCRIBE_REQ` is live.
    ///
    /// Sent as the first frame of the subscription's delivery stream (over
    /// QUIC, its dedicated unidirectional stream), so it also tells the client
    /// which subscription that stream carries.
    SubscribeOk {
        /// The `request_id` of the `SUBSCRIBE_REQ` this confirms.
        request_id: u32,
        /// The subscribed topic.
        topic: TopicName,
        /// `true` when the topic keeps no history: a resume request was
        /// served live-only.
        ephemeral: bool,
    },
    /// A client's request to end its subscription to a topic, answered with
    /// `UNSUBSCRIBE_OK` (also when it was not subscribed).
    Unsubscribe {
        /// Client-chosen correlation id, echoed in the reply.
        request_id: u32,
        /// The topic to unsubscribe from.
        topic: TopicName,
    },
    /// The broker's confirmation that a subscription has ended. No delivery
    /// for the topic follows it on the control channel; over QUIC, frames
    /// already in flight on the topic's own stream may still arrive.
    UnsubscribeOk {
        /// The `request_id` of the `UNSUBSCRIBE` this confirms.
        request_id: u32,
        /// The topic.
        topic: TopicName,
    },
    /// A client's request to publish, answered with `PUBLISH_OK` or an
    /// `ERROR` carrying the same `request_id`, so a client can pipeline
    /// publishes and still learn which one was refused.
    PublishReq {
        /// Client-chosen correlation id, echoed in the reply.
        request_id: u32,
        /// The destination topic.
        topic: TopicName,
        /// The publisher-declared content type of the payload.
        content_type: ContentType,
        /// The delivery priority of this message.
        priority: Priority,
        /// The message payload.
        payload: Bytes,
    },
    /// The broker's acknowledgement of a `PUBLISH_REQ`: the message is
    /// logged (durable topics) and queued for every subscriber.
    PublishOk {
        /// The `request_id` of the `PUBLISH_REQ` this acknowledges.
        request_id: u32,
        /// The id the broker assigned to the message.
        msg_id: MessageId,
    },
    /// The broker ended a subscription created with `SUBSCRIBE_REQ`: the
    /// topic was closed or deleted, or the embedding application removed the
    /// subscription. It is the last frame of that subscription's delivery
    /// stream, after every message queued before the end.
    SubscriptionEnd {
        /// The topic whose subscription ended.
        topic: TopicName,
        /// Why: an [`ErrorCode`] value such as `TOPIC_CLOSED` (1010),
        /// `TOPIC_DELETED` (1011) or `SUBSCRIPTION_REVOKED` (1012).
        code: u16,
        /// A human-readable reason.
        reason: String,
    },
    /// The broker is about to close the connection. Sent on the control
    /// channel, to connections that use request-scoped frames, before the
    /// transport closes.
    GoAway {
        /// Why: an [`ErrorCode`] value (for example `SHUTTING_DOWN`, 1013) or
        /// an application-defined code in `4000..=4999`.
        code: u16,
        /// A human-readable reason.
        reason: String,
    },
    /// The subscriber of an ephemeral topic fell behind and `dropped`
    /// messages were discarded at this point of its subscription (created
    /// with `SUBSCRIBE_REQ`). Sent on the subscription's delivery stream in
    /// place of the lost messages; the subscription stays live. The
    /// application should refresh whatever state the topic carries.
    Resync {
        /// The topic whose subscriber lost messages.
        topic: TopicName,
        /// How many messages were dropped since the previous delivery.
        dropped: u64,
    },
}

impl Frame {
    /// Returns the `request_id` of a request-scoped frame or reply, or `None`
    /// for frames that carry none.
    pub fn request_id(&self) -> Option<u32> {
        match self {
            Frame::SubscribeReq { request_id, .. }
            | Frame::SubscribeOk { request_id, .. }
            | Frame::Unsubscribe { request_id, .. }
            | Frame::UnsubscribeOk { request_id, .. }
            | Frame::PublishReq { request_id, .. }
            | Frame::PublishOk { request_id, .. } => Some(*request_id),
            Frame::Error { request_id, .. } => *request_id,
            _ => None,
        }
    }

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
            Frame::SubscribeReq { .. } => TYPE_SUBSCRIBE_REQ,
            Frame::SubscribeOk { .. } => TYPE_SUBSCRIBE_OK,
            Frame::Unsubscribe { .. } => TYPE_UNSUBSCRIBE,
            Frame::UnsubscribeOk { .. } => TYPE_UNSUBSCRIBE_OK,
            Frame::PublishReq { .. } => TYPE_PUBLISH_REQ,
            Frame::PublishOk { .. } => TYPE_PUBLISH_OK,
            Frame::SubscriptionEnd { .. } => TYPE_SUBSCRIPTION_END,
            Frame::GoAway { .. } => TYPE_GOAWAY,
            Frame::Resync { .. } => TYPE_RESYNC,
        }
    }

    /// Returns a static upper-case name for the frame type, as used in the
    /// protocol documentation (for logs and error messages).
    pub fn name(&self) -> &'static str {
        match self {
            Frame::Subscribe { .. } => "SUBSCRIBE",
            Frame::Publish { .. } => "PUBLISH",
            Frame::Deliver { .. } => "DELIVER",
            Frame::Error { .. } => "ERROR",
            Frame::Ping => "PING",
            Frame::Pong => "PONG",
            Frame::Ack { .. } => "ACK",
            Frame::Replay { .. } => "REPLAY",
            Frame::Auth { .. } => "AUTH",
            Frame::AuthOk { .. } => "AUTH_OK",
            Frame::SubscribeReq { .. } => "SUBSCRIBE_REQ",
            Frame::SubscribeOk { .. } => "SUBSCRIBE_OK",
            Frame::Unsubscribe { .. } => "UNSUBSCRIBE",
            Frame::UnsubscribeOk { .. } => "UNSUBSCRIBE_OK",
            Frame::PublishReq { .. } => "PUBLISH_REQ",
            Frame::PublishOk { .. } => "PUBLISH_OK",
            Frame::SubscriptionEnd { .. } => "SUBSCRIPTION_END",
            Frame::GoAway { .. } => "GOAWAY",
            Frame::Resync { .. } => "RESYNC",
        }
    }
}
