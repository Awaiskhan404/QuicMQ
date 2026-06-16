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

use crate::error::{ErrorCode, ProtocolError};
use crate::frame::{
    Frame, TYPE_ACK, TYPE_DELIVER, TYPE_ERROR, TYPE_PING, TYPE_PONG, TYPE_PUBLISH, TYPE_REPLAY,
    TYPE_SUBSCRIBE,
};
use crate::message::MessageId;
use crate::topic::TopicName;

/// The largest frame payload the decoder will buffer, in bytes.
///
/// This is a hard ceiling that protects the decoder from a malicious or
/// corrupt length prefix. It is deliberately larger than the broker's
/// configurable payload limit (1 MiB in Phase 1) so the broker can reject
/// oversized publishes with a clean `ERROR` frame rather than the decoder
/// tearing the connection down first.
pub const MAX_FRAME_PAYLOAD: u32 = 8 * 1024 * 1024;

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
            payload: body,
        } => {
            put_topic(&mut payload, topic);
            payload.put_slice(body);
        }
        Frame::Deliver {
            id,
            topic,
            payload: body,
        } => {
            payload.put_u64(id.as_u64());
            put_topic(&mut payload, topic);
            payload.put_slice(body);
        }
        Frame::Error { code, message } => {
            payload.put_u16(code.as_u16());
            let bytes = message.as_bytes();
            // Message length is a u16; messages are short and broker-generated.
            let len = bytes.len().min(u16::MAX as usize);
            payload.put_u16(len as u16);
            payload.put_slice(&bytes[..len]);
        }
        Frame::Ack { msg_id } => {
            payload.put_u64(msg_id.as_u64());
        }
        Frame::Replay { topic, from } => {
            payload.put_u64(from.as_u64());
            put_topic(&mut payload, topic);
        }
        Frame::Ping | Frame::Pong => {}
    }

    let mut out = BytesMut::with_capacity(5 + payload.len());
    out.put_u32(payload.len() as u32);
    out.put_u8(frame.type_byte());
    out.put_slice(&payload);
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
    let mut header = [0u8; 5];
    read_exact_or_eof(reader, &mut header).await?;

    let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let type_byte = header[4];

    if length > MAX_FRAME_PAYLOAD {
        return Err(ProtocolError::FrameTooLarge(length, MAX_FRAME_PAYLOAD));
    }

    let mut payload = vec![0u8; length as usize];
    if length > 0 {
        read_exact_or_eof(reader, &mut payload).await?;
    }

    decode_frame(type_byte, Bytes::from(payload))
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
            Ok(Frame::Publish { topic, payload })
        }
        TYPE_DELIVER => {
            if payload.remaining() < 8 {
                return Err(ProtocolError::Malformed("DELIVER missing message id"));
            }
            let id = MessageId(payload.get_u64());
            let topic = get_topic(&mut payload)?;
            Ok(Frame::Deliver { id, topic, payload })
        }
        TYPE_ERROR => {
            if payload.remaining() < 4 {
                return Err(ProtocolError::Malformed("ERROR header truncated"));
            }
            let code_raw = payload.get_u16();
            let code = ErrorCode::from_u16(code_raw)
                .ok_or(ProtocolError::Malformed("ERROR has unknown code"))?;
            let msg_len = payload.get_u16() as usize;
            if payload.remaining() < msg_len {
                return Err(ProtocolError::Malformed("ERROR message truncated"));
            }
            let msg_bytes = payload.split_to(msg_len);
            let message = String::from_utf8(msg_bytes.to_vec())
                .map_err(|_| ProtocolError::Malformed("ERROR message is not valid UTF-8"))?;
            Ok(Frame::Error { code, message })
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
        other => Err(ProtocolError::UnknownFrameType(other)),
    }
}

/// Writes a `u16`-prefixed topic name into `buf`.
fn put_topic(buf: &mut BytesMut, topic: &TopicName) {
    let bytes = topic.as_str().as_bytes();
    // A `TopicName` is at most 255 bytes, so this cast never truncates.
    buf.put_u16(bytes.len() as u16);
    buf.put_slice(bytes);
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
            payload: Bytes::from_static(b"hello world"),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_deliver() {
        let frame = Frame::Deliver {
            id: MessageId(42),
            topic: topic("events"),
            payload: Bytes::from_static(b"payload"),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
    }

    #[tokio::test]
    async fn frame_encode_decode_roundtrip_error() {
        let frame = Frame::Error {
            code: ErrorCode::PayloadTooLarge,
            message: "payload exceeds 1 MiB".to_string(),
        };
        assert_eq!(roundtrip(frame.clone()).await, frame);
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
}
