//! Encoding and decoding of [`Frame`]s over async byte streams.
//!
//! The wire format is a length-prefixed frame:
//!
//! ```text
//! +-------------+--------+----------------------+
//! | length: u32 | type:u8| payload: [u8; length]|
//! +-------------+--------+----------------------+
//! ```
//!
//! `length` counts the payload bytes only — it excludes itself and the type
//! byte. All integers are big-endian.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::content_type::ContentType;
use crate::error::{ErrorCode, ProtocolError};
use crate::frame::{
    Frame, SUBSCRIBE_FLAG_RESUME, SUBSCRIBE_OK_FLAG_EPHEMERAL, TYPE_ACK, TYPE_AUTH, TYPE_AUTH_OK,
    TYPE_DELIVER, TYPE_ERROR, TYPE_GOAWAY, TYPE_PING, TYPE_PONG, TYPE_PUBLISH, TYPE_PUBLISH_OK,
    TYPE_PUBLISH_REQ, TYPE_REPLAY, TYPE_RESYNC, TYPE_SUBSCRIBE, TYPE_SUBSCRIBE_OK,
    TYPE_SUBSCRIBE_REQ, TYPE_SUBSCRIPTION_END, TYPE_UNSUBSCRIBE, TYPE_UNSUBSCRIBE_OK,
};
use crate::message::{Message, MessageId};
use crate::priority::Priority;
use crate::topic::TopicName;

/// The largest frame payload the decoder will buffer, in bytes.
///
/// This is a hard ceiling that protects the decoder from a malicious or
/// corrupt length prefix. It is deliberately larger than the broker's
/// configurable payload limit (1 MiB in Phase 1) so the broker can reject
/// oversized publishes with a clean `ERROR` frame rather than the decoder
/// tearing the connection down first.
pub const MAX_FRAME_PAYLOAD: u32 = 8 * 1024 * 1024;

/// The size of a frame header on the wire: a `u32` length and a `u8` type.
pub const FRAME_HEADER_LEN: usize = 5;

/// Serializes a [`Frame`] into a length-prefixed byte buffer.
///
/// The returned buffer is the complete on-wire representation, ready to write.
pub fn encode_frame(frame: &Frame) -> Bytes {
    // First build the type-specific payload, then prefix length + type byte.
    let mut payload = BytesMut::new();
    match frame {
        Frame::Subscribe { topic } => {
            put_topic(&mut payload, topic);
        }
        Frame::Publish {
            topic,
            content_type,
            priority,
            payload: body,
        } => {
            put_topic(&mut payload, topic);
            payload.put_u8(content_type.as_u8());
            payload.put_u8(priority.as_u8());
            payload.put_slice(body);
        }
        Frame::Deliver {
            msg_id,
            topic,
            content_type,
            priority,
            payload: body,
        } => {
            payload.put_u64(msg_id.as_u64());
            put_topic(&mut payload, topic);
            payload.put_u8(content_type.as_u8());
            payload.put_u8(priority.as_u8());
            payload.put_slice(body);
        }
        Frame::Error {
            code,
            message,
            request_id,
        } => {
            payload.put_u16(code.as_u16());
            // Message length is a u16; messages are short and broker-generated.
            put_short_string(&mut payload, message);
            // Trailing and optional, so decoders predating it ignore it.
            if let Some(request_id) = request_id {
                payload.put_u32(*request_id);
            }
        }
        Frame::SubscribeReq {
            request_id,
            topic,
            resume_after,
        } => {
            payload.put_u32(*request_id);
            match resume_after {
                Some(after) => {
                    payload.put_u8(SUBSCRIBE_FLAG_RESUME);
                    payload.put_u64(after.as_u64());
                }
                None => {
                    payload.put_u8(0);
                    payload.put_u64(0);
                }
            }
            put_topic(&mut payload, topic);
        }
        Frame::SubscribeOk {
            request_id,
            topic,
            ephemeral,
        } => {
            payload.put_u32(*request_id);
            payload.put_u8(if *ephemeral {
                SUBSCRIBE_OK_FLAG_EPHEMERAL
            } else {
                0
            });
            put_topic(&mut payload, topic);
        }
        Frame::Unsubscribe { request_id, topic } | Frame::UnsubscribeOk { request_id, topic } => {
            payload.put_u32(*request_id);
            put_topic(&mut payload, topic);
        }
        Frame::PublishReq {
            request_id,
            topic,
            content_type,
            priority,
            payload: body,
        } => {
            payload.put_u32(*request_id);
            put_topic(&mut payload, topic);
            payload.put_u8(content_type.as_u8());
            payload.put_u8(priority.as_u8());
            payload.put_slice(body);
        }
        Frame::PublishOk { request_id, msg_id } => {
            payload.put_u32(*request_id);
            payload.put_u64(msg_id.as_u64());
        }
        Frame::SubscriptionEnd {
            topic,
            code,
            reason,
        } => {
            payload.put_u16(*code);
            put_topic(&mut payload, topic);
            put_short_string(&mut payload, reason);
        }
        Frame::GoAway { code, reason } => {
            payload.put_u16(*code);
            put_short_string(&mut payload, reason);
        }
        Frame::Resync { topic, dropped } => {
            put_topic(&mut payload, topic);
            payload.put_u64(*dropped);
        }
        Frame::Ack { msg_id } => {
            payload.put_u64(msg_id.as_u64());
        }
        Frame::Replay { topic, from } => {
            payload.put_u64(from.as_u64());
            put_topic(&mut payload, topic);
        }
        Frame::Ping | Frame::Pong => {}
        Frame::Auth { token } => {
            payload.put_slice(token);
        }
        Frame::AuthOk { principal_id } => {
            let id = truncate_utf8(principal_id, u16::MAX as usize);
            // `truncate_utf8` guarantees the length fits in a u16.
            payload.put_u16(id.len() as u16);
            payload.put_slice(id.as_bytes());
        }
    }

    let mut out = BytesMut::with_capacity(5 + payload.len());
    out.put_u32(payload.len() as u32);
    out.put_u8(frame.type_byte());
    out.put_slice(&payload);
    out.freeze()
}

/// Encodes the `DELIVER` frame for `message` in a single allocation.
///
/// The result is byte-for-byte what [`encode_frame`] produces for the
/// equivalent [`Frame::Deliver`], but built straight into one exactly sized
/// buffer (no intermediate payload buffer, one copy of the payload). A broker
/// fanning a message out to many subscribers encodes it once with this and
/// writes the same [`Bytes`] to every subscriber: cloning `Bytes` only bumps
/// a reference count.
pub fn encode_deliver(message: &Message) -> Bytes {
    let topic = message.topic.as_str().as_bytes();
    // msg_id + topic length prefix + topic + content type + priority + payload.
    let body_len = 8 + 2 + topic.len() + 2 + message.payload.len();
    let mut out = BytesMut::with_capacity(FRAME_HEADER_LEN + body_len);
    // A frame body longer than u32::MAX cannot be framed at all; payloads are
    // capped far below that by the broker, so this never saturates in practice.
    out.put_u32(u32::try_from(body_len).unwrap_or(u32::MAX));
    out.put_u8(TYPE_DELIVER);
    out.put_u64(message.id.as_u64());
    // A `TopicName` is at most 255 bytes, so this cast never truncates.
    out.put_u16(topic.len() as u16);
    out.put_slice(topic);
    out.put_u8(message.content_type.as_u8());
    out.put_u8(message.priority.as_u8());
    out.put_slice(&message.payload);
    out.freeze()
}

/// Writes a [`Frame`] to an async writer.
///
/// # Errors
///
/// Returns [`ProtocolError::Io`] if the underlying write fails.
pub async fn write_frame<W>(writer: &mut W, frame: &Frame) -> Result<(), ProtocolError>
where
    W: AsyncWrite + Unpin,
{
    let bytes = encode_frame(frame);
    writer.write_all(&bytes).await?;
    Ok(())
}

/// Reads a single [`Frame`] from an async reader.
///
/// # Errors
///
/// - [`ProtocolError::UnexpectedEof`] if the stream ends mid-frame.
/// - [`ProtocolError::FrameTooLarge`] if the length prefix exceeds
///   [`MAX_FRAME_PAYLOAD`].
/// - [`ProtocolError::UnknownFrameType`] if the type byte is unrecognised.
/// - [`ProtocolError::Malformed`] if the payload cannot be parsed.
pub async fn read_frame<R>(reader: &mut R) -> Result<Frame, ProtocolError>
where
    R: AsyncRead + Unpin,
{
    read_frame_with_limit(reader, MAX_FRAME_PAYLOAD).await
}

/// Reads a single [`Frame`] whose payload may be at most `max_payload` bytes.
///
/// Identical to [`read_frame`] except for the size ceiling, which is checked
/// against the length prefix *before* any payload is buffered. A receiver uses
/// a tighter limit while it does not yet trust the peer — for example while
/// waiting for an `AUTH` frame — so an unauthenticated peer cannot make it
/// allocate a full [`MAX_FRAME_PAYLOAD`] buffer. A `max_payload` above
/// [`MAX_FRAME_PAYLOAD`] is clamped to it.
///
/// # Errors
///
/// As [`read_frame`], with [`ProtocolError::FrameTooLarge`] reported against
/// `max_payload`.
pub async fn read_frame_with_limit<R>(
    reader: &mut R,
    max_payload: u32,
) -> Result<Frame, ProtocolError>
where
    R: AsyncRead + Unpin,
{
    let max_payload = max_payload.min(MAX_FRAME_PAYLOAD);
    let mut header = [0u8; FRAME_HEADER_LEN];
    read_exact_or_eof(reader, &mut header).await?;

    let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let type_byte = header[4];

    if length > max_payload {
        return Err(ProtocolError::FrameTooLarge(length, max_payload));
    }

    let mut payload = vec![0u8; length as usize];
    if length > 0 {
        read_exact_or_eof(reader, &mut payload).await?;
    }

    decode_frame(type_byte, Bytes::from(payload))
}

/// Decodes the frame at the front of `buf`, advancing `buf` past it.
///
/// This is the synchronous counterpart of [`read_frame_with_limit`] for
/// transports that deliver data in discrete messages (such as WebSocket),
/// where one message carries one or more complete frames. Call it repeatedly
/// until `buf` is empty to decode every frame in a message.
///
/// # Errors
///
/// - [`ProtocolError::Malformed`] if `buf` ends partway through a frame. A
///   message-framed transport never splits a frame across messages, so a
///   short buffer is a malformed message rather than "wait for more bytes".
///   `buf` is left empty in that case so the caller does not retry it.
/// - [`ProtocolError::FrameTooLarge`] if the length prefix exceeds
///   `max_payload` (clamped to [`MAX_FRAME_PAYLOAD`]); `buf` is left empty.
/// - Any payload-parsing error from [`decode_frame`]; `buf` has already been
///   advanced past the offending frame, so decoding may continue.
pub fn decode_frame_from(buf: &mut Bytes, max_payload: u32) -> Result<Frame, ProtocolError> {
    let max_payload = max_payload.min(MAX_FRAME_PAYLOAD);
    if buf.len() < FRAME_HEADER_LEN {
        buf.clear();
        return Err(ProtocolError::Malformed("frame header truncated"));
    }
    let length = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let type_byte = buf[4];
    if length > max_payload {
        buf.clear();
        return Err(ProtocolError::FrameTooLarge(length, max_payload));
    }
    let total = FRAME_HEADER_LEN + length as usize;
    if buf.len() < total {
        buf.clear();
        return Err(ProtocolError::Malformed("frame payload truncated"));
    }
    let mut frame = buf.split_to(total);
    frame.advance(FRAME_HEADER_LEN);
    decode_frame(type_byte, frame)
}

/// Decodes a frame from its already-read type byte and payload bytes.
///
/// Exposed for tests and for callers that frame the stream themselves.
///
/// # Errors
///
/// Same payload-parsing errors as [`read_frame`].
pub fn decode_frame(type_byte: u8, mut payload: Bytes) -> Result<Frame, ProtocolError> {
    match type_byte {
        TYPE_SUBSCRIBE => {
            let topic = get_topic(&mut payload)?;
            Ok(Frame::Subscribe { topic })
        }
        TYPE_PUBLISH => {
            let topic = get_topic(&mut payload)?;
            let (content_type, priority) = get_content_type_and_priority(&mut payload)?;
            Ok(Frame::Publish {
                topic,
                content_type,
                priority,
                payload,
            })
        }
        TYPE_DELIVER => {
            if payload.remaining() < 8 {
                return Err(ProtocolError::Malformed("DELIVER missing message id"));
            }
            let msg_id = MessageId(payload.get_u64());
            let topic = get_topic(&mut payload)?;
            let (content_type, priority) = get_content_type_and_priority(&mut payload)?;
            Ok(Frame::Deliver {
                msg_id,
                topic,
                content_type,
                priority,
                payload,
            })
        }
        TYPE_ERROR => {
            if payload.remaining() < 4 {
                return Err(ProtocolError::Malformed("ERROR header truncated"));
            }
            let code_raw = payload.get_u16();
            let code = ErrorCode::from_u16(code_raw)
                .ok_or(ProtocolError::Malformed("ERROR has unknown code"))?;
            let message = get_short_string(&mut payload)?;
            // An optional trailing request id; anything after it is reserved.
            let request_id = if payload.remaining() >= 4 {
                Some(payload.get_u32())
            } else {
                None
            };
            Ok(Frame::Error {
                code,
                message,
                request_id,
            })
        }
        TYPE_SUBSCRIBE_REQ => {
            if payload.remaining() < 13 {
                return Err(ProtocolError::Malformed("SUBSCRIBE_REQ header truncated"));
            }
            let request_id = payload.get_u32();
            let flags = payload.get_u8();
            let after = MessageId(payload.get_u64());
            let topic = get_topic(&mut payload)?;
            Ok(Frame::SubscribeReq {
                request_id,
                topic,
                resume_after: (flags & SUBSCRIBE_FLAG_RESUME != 0).then_some(after),
            })
        }
        TYPE_SUBSCRIBE_OK => {
            if payload.remaining() < 5 {
                return Err(ProtocolError::Malformed("SUBSCRIBE_OK header truncated"));
            }
            let request_id = payload.get_u32();
            let flags = payload.get_u8();
            let topic = get_topic(&mut payload)?;
            Ok(Frame::SubscribeOk {
                request_id,
                topic,
                ephemeral: flags & SUBSCRIBE_OK_FLAG_EPHEMERAL != 0,
            })
        }
        TYPE_UNSUBSCRIBE | TYPE_UNSUBSCRIBE_OK => {
            if payload.remaining() < 4 {
                return Err(ProtocolError::Malformed("UNSUBSCRIBE request id truncated"));
            }
            let request_id = payload.get_u32();
            let topic = get_topic(&mut payload)?;
            Ok(if type_byte == TYPE_UNSUBSCRIBE {
                Frame::Unsubscribe { request_id, topic }
            } else {
                Frame::UnsubscribeOk { request_id, topic }
            })
        }
        TYPE_PUBLISH_REQ => {
            if payload.remaining() < 4 {
                return Err(ProtocolError::Malformed("PUBLISH_REQ request id truncated"));
            }
            let request_id = payload.get_u32();
            let topic = get_topic(&mut payload)?;
            let (content_type, priority) = get_content_type_and_priority(&mut payload)?;
            Ok(Frame::PublishReq {
                request_id,
                topic,
                content_type,
                priority,
                payload,
            })
        }
        TYPE_PUBLISH_OK => {
            if payload.remaining() < 12 {
                return Err(ProtocolError::Malformed("PUBLISH_OK truncated"));
            }
            let request_id = payload.get_u32();
            let msg_id = MessageId(payload.get_u64());
            Ok(Frame::PublishOk { request_id, msg_id })
        }
        TYPE_SUBSCRIPTION_END => {
            if payload.remaining() < 2 {
                return Err(ProtocolError::Malformed("SUBSCRIPTION_END code truncated"));
            }
            let code = payload.get_u16();
            let topic = get_topic(&mut payload)?;
            let reason = get_short_string(&mut payload)?;
            Ok(Frame::SubscriptionEnd {
                topic,
                code,
                reason,
            })
        }
        TYPE_GOAWAY => {
            if payload.remaining() < 2 {
                return Err(ProtocolError::Malformed("GOAWAY code truncated"));
            }
            let code = payload.get_u16();
            let reason = get_short_string(&mut payload)?;
            Ok(Frame::GoAway { code, reason })
        }
        TYPE_RESYNC => {
            let topic = get_topic(&mut payload)?;
            if payload.remaining() < 8 {
                return Err(ProtocolError::Malformed("RESYNC dropped count truncated"));
            }
            let dropped = payload.get_u64();
            // Any remaining bytes are reserved for future extensions.
            Ok(Frame::Resync { topic, dropped })
        }
        TYPE_PING => {
            if payload.has_remaining() {
                return Err(ProtocolError::Malformed("PING must have empty payload"));
            }
            Ok(Frame::Ping)
        }
        TYPE_PONG => {
            if payload.has_remaining() {
                return Err(ProtocolError::Malformed("PONG must have empty payload"));
            }
            Ok(Frame::Pong)
        }
        TYPE_ACK => {
            if payload.remaining() < 8 {
                return Err(ProtocolError::Malformed("ACK missing message id"));
            }
            let msg_id = MessageId(payload.get_u64());
            Ok(Frame::Ack { msg_id })
        }
        TYPE_REPLAY => {
            if payload.remaining() < 8 {
                return Err(ProtocolError::Malformed("REPLAY missing from id"));
            }
            let from = MessageId(payload.get_u64());
            let topic = get_topic(&mut payload)?;
            Ok(Frame::Replay { topic, from })
        }
        TYPE_AUTH => Ok(Frame::Auth { token: payload }),
        TYPE_AUTH_OK => {
            if payload.remaining() < 2 {
                return Err(ProtocolError::Malformed("AUTH_OK missing id length"));
            }
            let id_len = payload.get_u16() as usize;
            if payload.remaining() < id_len {
                return Err(ProtocolError::Malformed("AUTH_OK id truncated"));
            }
            let id_bytes = payload.split_to(id_len);
            let principal_id = String::from_utf8(id_bytes.to_vec())
                .map_err(|_| ProtocolError::Malformed("AUTH_OK id is not valid UTF-8"))?;
            // Any remaining bytes are reserved for future extensions.
            Ok(Frame::AuthOk { principal_id })
        }
        other => Err(ProtocolError::UnknownFrameType(other)),
    }
}

/// Returns the longest prefix of `s` that is at most `max` bytes and ends on a
/// UTF-8 character boundary.
fn truncate_utf8(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Writes `s` as a `u16`-length-prefixed UTF-8 string, truncated on a
/// character boundary to fit.
fn put_short_string(buf: &mut BytesMut, s: &str) {
    let s = truncate_utf8(s, u16::MAX as usize);
    // `truncate_utf8` guarantees the length fits in a u16.
    buf.put_u16(s.len() as u16);
    buf.put_slice(s.as_bytes());
}

/// Reads a `u16`-length-prefixed UTF-8 string.
fn get_short_string(payload: &mut Bytes) -> Result<String, ProtocolError> {
    if payload.remaining() < 2 {
        return Err(ProtocolError::Malformed("string length prefix truncated"));
    }
    let len = payload.get_u16() as usize;
    if payload.remaining() < len {
        return Err(ProtocolError::Malformed("string bytes truncated"));
    }
    let bytes = payload.split_to(len);
    String::from_utf8(bytes.to_vec())
        .map_err(|_| ProtocolError::Malformed("string is not valid UTF-8"))
}

/// Writes a `u16`-prefixed topic name into `buf`.
fn put_topic(buf: &mut BytesMut, topic: &TopicName) {
    let bytes = topic.as_str().as_bytes();
    // A `TopicName` is at most 255 bytes, so this cast never truncates.
    buf.put_u16(bytes.len() as u16);
    buf.put_slice(bytes);
}

/// Reads the one-byte content type and one-byte priority that precede a
/// payload in `PUBLISH` and `DELIVER` frames (protocol version 2).
///
/// An unrecognised content type or priority byte is reported as a malformed
/// frame, since the decoder cannot meaningfully forward a value it cannot name.
fn get_content_type_and_priority(
    payload: &mut Bytes,
) -> Result<(ContentType, Priority), ProtocolError> {
    if payload.remaining() < 2 {
        return Err(ProtocolError::Malformed(
            "frame missing content type / priority bytes",
        ));
    }
    let content_type = ContentType::try_from(payload.get_u8())
        .map_err(|_| ProtocolError::Malformed("frame has unknown content type"))?;
    let priority = Priority::try_from(payload.get_u8())
        .map_err(|_| ProtocolError::Malformed("frame has unknown priority"))?;
    Ok((content_type, priority))
}

/// Reads a `u16`-prefixed topic name from `payload`, validating it.
fn get_topic(payload: &mut Bytes) -> Result<TopicName, ProtocolError> {
    if payload.remaining() < 2 {
        return Err(ProtocolError::Malformed("topic length prefix truncated"));
    }
    let topic_len = payload.get_u16() as usize;
    if payload.remaining() < topic_len {
        return Err(ProtocolError::Malformed("topic bytes truncated"));
    }
    let topic_bytes = payload.split_to(topic_len);
    let topic_str = std::str::from_utf8(&topic_bytes)
        .map_err(|_| ProtocolError::Malformed("topic is not valid UTF-8"))?;
    Ok(TopicName::new(topic_str)?)
}

/// Reads exactly `buf.len()` bytes, mapping a clean EOF to a protocol error.
async fn read_exact_or_eof<R>(reader: &mut R, buf: &mut [u8]) -> Result<(), ProtocolError>
where
    R: AsyncRead + Unpin,
{
    match reader.read_exact(buf).await {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
            Err(ProtocolError::UnexpectedEof)
        }
        Err(e) => Err(ProtocolError::Io(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(name: &str) -> TopicName {
        TopicName::new(name).expect("test topic must be valid")
    }

    async fn roundtrip(frame: Frame) -> Frame {
        let encoded = encode_frame(&frame);
        let mut reader = std::io::Cursor::new(encoded.to_vec());
        read_frame(&mut reader).await.expect("decode must succeed")
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_subscribe() {
        let frame = Frame::Subscribe {
            topic: topic("orders"),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_publish() {
        let frame = Frame::Publish {
            topic: topic("orders.eu"),
            content_type: ContentType::Raw,
            priority: Priority::Normal,
            payload: Bytes::from_static(b"hello world"),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_deliver() {
        let frame = Frame::Deliver {
            msg_id: MessageId(42),
            topic: topic("events"),
            content_type: ContentType::Raw,
            priority: Priority::Normal,
            payload: Bytes::from_static(b"payload"),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_publish_carries_content_type_json() {
        let frame = Frame::Publish {
            topic: topic("orders"),
            content_type: ContentType::Json,
            priority: Priority::Normal,
            payload: Bytes::from_static(br#"{"ok":true}"#),
        };
        match roundtrip(frame).await {
            Frame::Publish { content_type, .. } => assert_eq!(content_type, ContentType::Json),
            other => panic!("expected Publish, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn frame_publish_carries_content_type_can_frame() {
        let frame = Frame::Publish {
            topic: topic("vehicle.brake"),
            content_type: ContentType::CanFrame,
            priority: Priority::Critical,
            payload: Bytes::from_static(&[0xDE, 0xAD]),
        };
        match roundtrip(frame).await {
            Frame::Publish { content_type, .. } => assert_eq!(content_type, ContentType::CanFrame),
            other => panic!("expected Publish, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn frame_publish_carries_priority_critical() {
        let frame = Frame::Publish {
            topic: topic("vehicle.brake"),
            content_type: ContentType::Raw,
            priority: Priority::Critical,
            payload: Bytes::from_static(b"stop"),
        };
        match roundtrip(frame).await {
            Frame::Publish { priority, .. } => assert_eq!(priority, Priority::Critical),
            other => panic!("expected Publish, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn frame_publish_carries_priority_low() {
        let frame = Frame::Publish {
            topic: topic("logs"),
            content_type: ContentType::Text,
            priority: Priority::Low,
            payload: Bytes::from_static(b"log line"),
        };
        match roundtrip(frame).await {
            Frame::Publish { priority, .. } => assert_eq!(priority, Priority::Low),
            other => panic!("expected Publish, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn frame_deliver_carries_content_type_and_priority() {
        let frame = Frame::Deliver {
            msg_id: MessageId(7),
            topic: topic("sensors.temp"),
            content_type: ContentType::Cbor,
            priority: Priority::High,
            payload: Bytes::from_static(b"\x01\x02"),
        };
        match roundtrip(frame).await {
            Frame::Deliver {
                content_type,
                priority,
                ..
            } => {
                assert_eq!(content_type, ContentType::Cbor);
                assert_eq!(priority, Priority::High);
            }
            other => panic!("expected Deliver, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn frame_decoder_rejects_unknown_content_type() {
        // PUBLISH "ab" with content_type 0x08 (a gap), priority 0x02.
        let mut body = BytesMut::new();
        put_topic(&mut body, &topic("ab"));
        body.put_u8(0x08);
        body.put_u8(0x02);
        let err = decode_frame(TYPE_PUBLISH, body.freeze()).expect_err("must error");
        assert!(matches!(err, ProtocolError::Malformed(_)));
    }

    #[tokio::test]
    async fn frame_decoder_rejects_unknown_priority() {
        // PUBLISH "ab" with content_type 0x00, priority 0x09 (unknown).
        let mut body = BytesMut::new();
        put_topic(&mut body, &topic("ab"));
        body.put_u8(0x00);
        body.put_u8(0x09);
        let err = decode_frame(TYPE_PUBLISH, body.freeze()).expect_err("must error");
        assert!(matches!(err, ProtocolError::Malformed(_)));
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_error() {
        let frame = Frame::Error {
            code: ErrorCode::PayloadTooLarge,
            message: "payload exceeds 1 MiB".to_string(),
            request_id: None,
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn error_with_request_id_roundtrips() {
        let frame = Frame::Error {
            code: ErrorCode::TopicClosed,
            message: "closed".to_string(),
            request_id: Some(0xDEAD_BEEF),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[test]
    fn error_request_id_is_a_trailing_field_older_decoders_skip() {
        // Without a request id the encoding is exactly the old one.
        let plain = encode_frame(&Frame::Error {
            code: ErrorCode::NotAuthorized,
            message: "no".to_string(),
            request_id: None,
        });
        assert_eq!(
            &plain[..],
            &[0, 0, 0, 6, TYPE_ERROR, 0x03, 0xF0, 0, 2, b'n', b'o']
        );
        // With one, the old bytes are a prefix and the id follows them.
        let with_id = encode_frame(&Frame::Error {
            code: ErrorCode::NotAuthorized,
            message: "no".to_string(),
            request_id: Some(7),
        });
        assert_eq!(&with_id[5..11], &plain[5..]);
        assert_eq!(&with_id[11..], &[0, 0, 0, 7]);
    }

    #[tokio::test]
    async fn request_scoped_frames_roundtrip() {
        let frames = [
            Frame::SubscribeReq {
                request_id: 1,
                topic: topic("orders.eu"),
                resume_after: None,
            },
            Frame::SubscribeReq {
                request_id: 2,
                topic: topic("orders.eu"),
                resume_after: Some(MessageId(0)),
            },
            Frame::SubscribeReq {
                request_id: u32::MAX,
                topic: topic("a"),
                resume_after: Some(MessageId(u64::MAX)),
            },
            Frame::SubscribeOk {
                request_id: 3,
                topic: topic("orders.eu"),
                ephemeral: false,
            },
            Frame::SubscribeOk {
                request_id: 4,
                topic: topic("chat"),
                ephemeral: true,
            },
            Frame::Unsubscribe {
                request_id: 5,
                topic: topic("orders.eu"),
            },
            Frame::UnsubscribeOk {
                request_id: 6,
                topic: topic("orders.eu"),
            },
            Frame::PublishReq {
                request_id: 7,
                topic: topic("orders.eu"),
                content_type: ContentType::Protobuf,
                priority: Priority::High,
                payload: Bytes::from_static(b"body"),
            },
            Frame::PublishReq {
                request_id: 8,
                topic: topic("orders.eu"),
                content_type: ContentType::Raw,
                priority: Priority::Normal,
                payload: Bytes::new(),
            },
            Frame::PublishOk {
                request_id: 9,
                msg_id: MessageId(42),
            },
            Frame::SubscriptionEnd {
                topic: topic("match.1.events"),
                code: ErrorCode::TopicClosed.as_u16(),
                reason: "match over".to_string(),
            },
            Frame::GoAway {
                code: 4001,
                reason: "signed out".to_string(),
            },
            Frame::GoAway {
                code: ErrorCode::ShuttingDown.as_u16(),
                reason: String::new(),
            },
            Frame::Resync {
                topic: topic("room.1.chat"),
                dropped: 37,
            },
            Frame::Resync {
                topic: topic("a"),
                dropped: u64::MAX,
            },
        ];
        for frame in frames {
            assert_eq!(roundtrip(frame.clone()).await, frame, "{}", frame.name());
        }
    }

    #[test]
    fn resync_wire_layout_and_reserved_tail() {
        let encoded = encode_frame(&Frame::Resync {
            topic: topic("ab"),
            dropped: 5,
        });
        let mut expected = vec![0, 0, 0, 12, TYPE_RESYNC];
        expected.extend_from_slice(&[0, 2, b'a', b'b']);
        expected.extend_from_slice(&5u64.to_be_bytes());
        assert_eq!(&encoded[..], &expected[..]);
        // Trailing bytes are reserved and ignored.
        let mut body = BytesMut::from(&encoded[FRAME_HEADER_LEN..]);
        body.put_u32(0xFFFF_FFFF);
        assert_eq!(
            decode_frame(TYPE_RESYNC, body.freeze()).expect("decodes"),
            Frame::Resync {
                topic: topic("ab"),
                dropped: 5,
            }
        );
        let err = decode_frame(
            TYPE_RESYNC,
            Bytes::from_static(&[0, 2, b'a', b'b', 0, 0, 1]),
        )
        .expect_err("a truncated count must not decode");
        assert!(matches!(err, ProtocolError::Malformed(_)), "{err:?}");
    }

    #[test]
    fn encode_deliver_matches_encode_frame() {
        let long_topic = "t".repeat(crate::topic::MAX_TOPIC_BYTES);
        let cases = [
            (0u64, "a", ContentType::Raw, Priority::Low, Bytes::new()),
            (
                42,
                "room.0193a6d2.chat",
                ContentType::Protobuf,
                Priority::Normal,
                Bytes::from_static(b"hello"),
            ),
            (
                u64::MAX,
                long_topic.as_str(),
                ContentType::Json,
                Priority::Critical,
                Bytes::from(vec![7u8; 16 * 1024]),
            ),
        ];
        for (id, name, content_type, priority, payload) in cases {
            let message = Message::new(
                MessageId(id),
                topic(name),
                content_type,
                priority,
                payload.clone(),
                123,
            );
            let expected = encode_frame(&Frame::Deliver {
                msg_id: MessageId(id),
                topic: topic(name),
                content_type,
                priority,
                payload,
            });
            assert_eq!(encode_deliver(&message), expected, "message {id}");
        }
    }

    #[test]
    fn subscribe_req_wire_layout() {
        let encoded = encode_frame(&Frame::SubscribeReq {
            request_id: 1,
            topic: topic("ab"),
            resume_after: Some(MessageId(5)),
        });
        assert_eq!(
            &encoded[..],
            &[
                0,
                0,
                0,
                17,
                TYPE_SUBSCRIBE_REQ, // header
                0,
                0,
                0,
                1, // request id
                SUBSCRIBE_FLAG_RESUME,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                5, // after id
                0,
                2,
                b'a',
                b'b',
            ]
        );
        // Without a resume point the flag is clear and the id is ignored.
        let mut body = BytesMut::new();
        body.put_u32(1);
        body.put_u8(0);
        body.put_u64(99);
        put_topic(&mut body, &topic("ab"));
        assert_eq!(
            decode_frame(TYPE_SUBSCRIBE_REQ, body.freeze()).expect("decodes"),
            Frame::SubscribeReq {
                request_id: 1,
                topic: topic("ab"),
                resume_after: None,
            }
        );
    }

    #[test]
    fn reserved_flag_bits_are_ignored() {
        let mut body = BytesMut::new();
        body.put_u32(9);
        body.put_u8(0xFE);
        put_topic(&mut body, &topic("ab"));
        assert_eq!(
            decode_frame(TYPE_SUBSCRIBE_OK, body.freeze()).expect("decodes"),
            Frame::SubscribeOk {
                request_id: 9,
                topic: topic("ab"),
                ephemeral: false,
            }
        );
    }

    #[test]
    fn truncated_request_scoped_frames_are_malformed() {
        for (type_byte, bytes) in [
            (TYPE_SUBSCRIBE_REQ, &[0u8, 0, 0, 1, 0][..]),
            (TYPE_SUBSCRIBE_OK, &[0, 0, 0][..]),
            (TYPE_UNSUBSCRIBE, &[0, 0][..]),
            (TYPE_UNSUBSCRIBE_OK, &[0, 0, 0, 1][..]),
            (TYPE_PUBLISH_REQ, &[0, 0, 0, 1, 0, 1, b'a'][..]),
            (TYPE_PUBLISH_OK, &[0, 0, 0, 1, 0, 0][..]),
            (
                TYPE_SUBSCRIPTION_END,
                &[0x03, 0xF2, 0, 1, b'a', 0, 5, b'x'][..],
            ),
            (TYPE_GOAWAY, &[0x0F][..]),
        ] {
            let err = decode_frame(type_byte, Bytes::copy_from_slice(bytes))
                .expect_err("truncated frame must not decode");
            assert!(
                matches!(err, ProtocolError::Malformed(_) | ProtocolError::Topic(_)),
                "type {type_byte:#04x}: {err:?}"
            );
        }
    }

    #[test]
    fn frame_names_and_request_ids() {
        let req = Frame::PublishReq {
            request_id: 11,
            topic: topic("t"),
            content_type: ContentType::Raw,
            priority: Priority::Normal,
            payload: Bytes::new(),
        };
        assert_eq!(req.name(), "PUBLISH_REQ");
        assert_eq!(req.request_id(), Some(11));
        assert_eq!(Frame::Ping.request_id(), None);
        assert_eq!(
            Frame::Error {
                code: ErrorCode::NotAuthorized,
                message: String::new(),
                request_id: Some(3)
            }
            .request_id(),
            Some(3)
        );
    }

    #[test]
    fn newer_codes_map_to_older_ones_for_legacy_clients() {
        assert_eq!(
            ErrorCode::TopicClosed.for_legacy_client(),
            ErrorCode::NotAuthorized
        );
        assert_eq!(
            ErrorCode::ShuttingDown.for_legacy_client(),
            ErrorCode::MalformedFrame
        );
        assert_eq!(
            ErrorCode::PayloadTooLarge.for_legacy_client(),
            ErrorCode::PayloadTooLarge
        );
        for code in 1010..=1014u16 {
            let parsed = ErrorCode::from_u16(code).expect("known code");
            assert_eq!(parsed.as_u16(), code);
            assert!(parsed.for_legacy_client().as_u16() < 1010);
        }
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_ack() {
        let frame = Frame::Ack {
            msg_id: MessageId(123),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_replay() {
        let frame = Frame::Replay {
            topic: topic("orders.eu"),
            from: MessageId(42),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_ping() {
        assert_eq!(roundtrip(Frame::Ping).await, Frame::Ping);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_pong() {
        assert_eq!(roundtrip(Frame::Pong).await, Frame::Pong);
    }

    #[tokio::test]
    async fn frame_decoder_returns_error_on_unknown_type() {
        // length 0, type 0x99
        let bytes = [0u8, 0, 0, 0, 0x99];
        let mut reader = std::io::Cursor::new(bytes.to_vec());
        let err = read_frame(&mut reader).await.expect_err("must error");
        assert!(matches!(err, ProtocolError::UnknownFrameType(0x99)));
    }

    #[tokio::test]
    async fn frame_decoder_returns_error_on_truncated_payload() {
        // Claims 10 payload bytes but provides only 3.
        let mut bytes = vec![0u8, 0, 0, 10, TYPE_PUBLISH];
        bytes.extend_from_slice(&[1, 2, 3]);
        let mut reader = std::io::Cursor::new(bytes);
        let err = read_frame(&mut reader).await.expect_err("must error");
        assert!(matches!(err, ProtocolError::UnexpectedEof));
    }

    #[tokio::test]
    async fn frame_decoder_handles_max_size_payload() {
        // A 1 MiB payload publish roundtrips intact.
        let body = Bytes::from(vec![7u8; 1024 * 1024]);
        let frame = Frame::Publish {
            topic: topic("big"),
            content_type: ContentType::Raw,
            priority: Priority::Normal,
            payload: body.clone(),
        };
        let decoded = roundtrip(frame).await;
        match decoded {
            Frame::Publish { payload, .. } => assert_eq!(payload, body),
            other => panic!("expected Publish, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn frame_encoder_writes_correct_length_prefix() {
        let frame = Frame::Subscribe { topic: topic("ab") };
        let encoded = encode_frame(&frame);
        // payload = 2 (topic len prefix) + 2 (topic bytes) = 4
        let len = u32::from_be_bytes([encoded[0], encoded[1], encoded[2], encoded[3]]);
        assert_eq!(len, 4);
        assert_eq!(encoded[4], TYPE_SUBSCRIBE);
        // total wire bytes = 5 header + 4 payload
        assert_eq!(encoded.len(), 9);
    }

    #[tokio::test]
    async fn frame_decoder_rejects_oversized_length_prefix() {
        let huge = MAX_FRAME_PAYLOAD + 1;
        let mut bytes = huge.to_be_bytes().to_vec();
        bytes.push(TYPE_PUBLISH);
        let mut reader = std::io::Cursor::new(bytes);
        let err = read_frame(&mut reader).await.expect_err("must error");
        assert!(matches!(err, ProtocolError::FrameTooLarge(_, _)));
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_auth() {
        let frame = Frame::Auth {
            token: Bytes::from_static(b"opaque\x00token\xff"),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_auth_with_empty_token() {
        let frame = Frame::Auth {
            token: Bytes::new(),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_auth_ok() {
        let frame = Frame::AuthOk {
            principal_id: "user-42".to_string(),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[test]
    fn auth_wire_layout_is_the_raw_token() {
        let encoded = encode_frame(&Frame::Auth {
            token: Bytes::from_static(b"abc"),
        });
        assert_eq!(&encoded[..], &[0, 0, 0, 3, TYPE_AUTH, b'a', b'b', b'c']);
    }

    #[test]
    fn auth_ok_wire_layout_is_length_prefixed_id() {
        let encoded = encode_frame(&Frame::AuthOk {
            principal_id: "id".to_string(),
        });
        assert_eq!(&encoded[..], &[0, 0, 0, 4, TYPE_AUTH_OK, 0, 2, b'i', b'd']);
    }

    #[test]
    fn auth_ok_decoder_ignores_reserved_trailing_bytes() {
        let payload = Bytes::from_static(&[0, 1, b'x', 0xAA, 0xBB]);
        let frame = decode_frame(TYPE_AUTH_OK, payload).expect("decodes");
        assert_eq!(
            frame,
            Frame::AuthOk {
                principal_id: "x".to_string()
            }
        );
    }

    #[test]
    fn auth_ok_decoder_rejects_truncated_id() {
        let payload = Bytes::from_static(&[0, 5, b'x']);
        let err = decode_frame(TYPE_AUTH_OK, payload).expect_err("must error");
        assert!(matches!(err, ProtocolError::Malformed(_)));
    }

    #[test]
    fn auth_ok_encoder_truncates_on_char_boundary() {
        // 'é' is two bytes; a limit landing inside it must back off to 0.
        assert_eq!(truncate_utf8("é", 1), "");
        assert_eq!(truncate_utf8("aé", 2), "a");
        assert_eq!(truncate_utf8("abc", 10), "abc");
    }

    #[test]
    fn new_error_codes_roundtrip_through_u16() {
        for code in [
            ErrorCode::AuthenticationFailed,
            ErrorCode::NotAuthorized,
            ErrorCode::ReplayUnavailable,
        ] {
            assert_eq!(ErrorCode::from_u16(code.as_u16()), Some(code));
        }
        assert_eq!(ErrorCode::AuthenticationFailed.as_u16(), 1007);
        assert_eq!(ErrorCode::NotAuthorized.as_u16(), 1008);
        assert_eq!(ErrorCode::ReplayUnavailable.as_u16(), 1009);
    }

    #[tokio::test]
    async fn read_frame_with_limit_rejects_payload_over_limit_before_buffering() {
        // Claims 100 payload bytes against a 16-byte limit; no payload follows,
        // so a reader that tried to buffer it would see EOF instead.
        let mut bytes = 100u32.to_be_bytes().to_vec();
        bytes.push(TYPE_AUTH);
        let mut reader = std::io::Cursor::new(bytes);
        let err = read_frame_with_limit(&mut reader, 16)
            .await
            .expect_err("must error");
        assert!(matches!(err, ProtocolError::FrameTooLarge(100, 16)));
    }

    #[tokio::test]
    async fn read_frame_with_limit_accepts_payload_at_limit() {
        let frame = Frame::Auth {
            token: Bytes::from_static(&[1u8; 16]),
        };
        let mut reader = std::io::Cursor::new(encode_frame(&frame).to_vec());
        let decoded = read_frame_with_limit(&mut reader, 16)
            .await
            .expect("decodes");
        assert_eq!(decoded, frame);
    }

    #[test]
    fn decode_frame_from_decodes_consecutive_frames() {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&encode_frame(&Frame::Ping));
        buf.extend_from_slice(&encode_frame(&Frame::Subscribe {
            topic: topic("a.b"),
        }));
        let mut buf = buf.freeze();

        assert_eq!(
            decode_frame_from(&mut buf, MAX_FRAME_PAYLOAD).expect("first"),
            Frame::Ping
        );
        assert_eq!(
            decode_frame_from(&mut buf, MAX_FRAME_PAYLOAD).expect("second"),
            Frame::Subscribe {
                topic: topic("a.b")
            }
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn decode_frame_from_rejects_truncated_frame_and_drains_buffer() {
        let encoded = encode_frame(&Frame::Subscribe {
            topic: topic("abc"),
        });
        let mut buf = encoded.slice(..encoded.len() - 1);
        let err = decode_frame_from(&mut buf, MAX_FRAME_PAYLOAD).expect_err("must error");
        assert!(matches!(err, ProtocolError::Malformed(_)));
        assert!(buf.is_empty(), "a truncated message must not be retried");

        let mut short = Bytes::from_static(&[0, 0, 0]);
        let err = decode_frame_from(&mut short, MAX_FRAME_PAYLOAD).expect_err("must error");
        assert!(matches!(err, ProtocolError::Malformed(_)));
    }

    #[test]
    fn decode_frame_from_skips_past_a_frame_with_a_bad_payload() {
        // A PING with a non-empty payload is malformed, but its length prefix
        // is intact, so decoding can resume at the following frame.
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0, 0, 0, 1, TYPE_PING, 0xFF]);
        buf.extend_from_slice(&encode_frame(&Frame::Pong));
        let mut buf = buf.freeze();
        assert!(decode_frame_from(&mut buf, MAX_FRAME_PAYLOAD).is_err());
        assert_eq!(
            decode_frame_from(&mut buf, MAX_FRAME_PAYLOAD).expect("resumes"),
            Frame::Pong
        );
    }

    #[test]
    fn decode_frame_from_enforces_limit() {
        let encoded = encode_frame(&Frame::Auth {
            token: Bytes::from_static(&[0u8; 32]),
        });
        let mut buf = encoded.clone();
        let err = decode_frame_from(&mut buf, 8).expect_err("must error");
        assert!(matches!(err, ProtocolError::FrameTooLarge(32, 8)));
        assert!(buf.is_empty());
    }
}
