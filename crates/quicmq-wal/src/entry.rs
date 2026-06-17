//! Binary encoding of a single WAL entry.
//!
//! # Format version 2 (Phase 5)
//!
//! Each entry is laid out as (all integers big-endian):
//!
//! ```text
//! [u32 crc32]        checksum of everything that follows
//! [u64 msg_id]
//! [u64 timestamp_ms]
//! [u8  content_type] ContentType::as_u8()
//! [u8  priority]     Priority::as_u8()
//! [u16 topic_len]
//! [u8 * topic_len]   UTF-8 topic name
//! [u32 payload_len]
//! [u8 * payload_len] raw payload bytes
//! ```
//!
//! # Format version 1 (Phase 2–4, no longer written)
//!
//! ```text
//! [u32 crc32][u64 msg_id][u64 timestamp_ms][u16 topic_len][topic][u32 payload_len][payload]
//! ```
//!
//! Version 1 lacked the `content_type` and `priority` bytes. A segment file's
//! leading version byte (see [`crate::segment`]) distinguishes the two; this
//! module only ever decodes version-2 entry bodies.
//!
//! The CRC covers the body — every byte after the CRC field itself — so a
//! truncated or bit-flipped entry is detected on read-back.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use quicmq_core::{ContentType, Message, MessageId, Priority, TopicName};

use crate::error::WalError;

/// The size of the fixed-position fields that always precede variable data:
/// `crc(4) + msg_id(8) + timestamp(8) + content_type(1) + priority(1) +
/// topic_len(2)`. Used to validate that a buffer holds at least an entry's
/// fixed prefix before parsing.
const FIXED_PREFIX: usize = 4 + 8 + 8 + 1 + 1 + 2;

/// Encodes `msg` into a complete WAL entry, CRC included.
///
/// The returned buffer is the exact on-disk representation of one entry.
pub fn encode_entry(msg: &Message) -> Bytes {
    let topic = msg.topic.as_str().as_bytes();
    let payload = &msg.payload;

    // Body = everything the CRC covers. Build it first, checksum it, then
    // prepend the CRC.
    let body_len = 8 + 8 + 1 + 1 + 2 + topic.len() + 4 + payload.len();
    let mut body = BytesMut::with_capacity(body_len);
    body.put_u64(msg.id.as_u64());
    body.put_u64(msg.timestamp);
    body.put_u8(msg.content_type.as_u8());
    body.put_u8(msg.priority.as_u8());
    // A `TopicName` is at most 255 bytes, so this cast never truncates.
    body.put_u16(topic.len() as u16);
    body.put_slice(topic);
    // Payload length is bounded by the broker's max-payload limit, well within
    // a u32.
    body.put_u32(payload.len() as u32);
    body.put_slice(payload);

    let crc = crc32fast::hash(&body);

    let mut out = BytesMut::with_capacity(4 + body.len());
    out.put_u32(crc);
    out.put_slice(&body);
    out.freeze()
}

/// The outcome of attempting to decode an entry from a buffer.
pub enum Decoded {
    /// A complete, CRC-valid entry and the number of bytes it consumed.
    Entry {
        /// The decoded message.
        message: Message,
        /// Total bytes the entry occupied, including the CRC field.
        consumed: usize,
    },
    /// The buffer does not yet hold a complete entry; more bytes are needed.
    ///
    /// This is the clean end-of-segment signal: a reader that hits `Incomplete`
    /// at the tail has consumed every whole entry the segment contains.
    Incomplete,
}

/// Attempts to decode one entry from the front of `buf`.
///
/// `segment_offset` is the byte position of `buf`'s start within its segment
/// file, used only to make a [`WalError::CorruptEntry`] point at the bad entry.
///
/// # Errors
///
/// - [`WalError::CorruptEntry`] if a complete entry's CRC does not match.
/// - [`WalError::Topic`] / [`WalError::TopicNotUtf8`] if the topic is invalid.
pub fn decode_entry(buf: &[u8], segment_offset: u64) -> Result<Decoded, WalError> {
    if buf.len() < FIXED_PREFIX {
        return Ok(Decoded::Incomplete);
    }

    // Peek the topic length to learn the total fixed size, without consuming.
    // It sits right after crc(4) + msg_id(8) + timestamp(8) + content_type(1) +
    // priority(1) = 22 bytes.
    let topic_len = u16::from_be_bytes([buf[22], buf[23]]) as usize;
    let header_len = FIXED_PREFIX + topic_len + 4; // + payload_len field
    if buf.len() < header_len {
        return Ok(Decoded::Incomplete);
    }

    let payload_len_offset = FIXED_PREFIX + topic_len;
    let payload_len = u32::from_be_bytes([
        buf[payload_len_offset],
        buf[payload_len_offset + 1],
        buf[payload_len_offset + 2],
        buf[payload_len_offset + 3],
    ]) as usize;
    let total = header_len + payload_len;
    if buf.len() < total {
        return Ok(Decoded::Incomplete);
    }

    // We have a full entry. Verify the CRC over the body (everything after the
    // 4-byte CRC field).
    let stored_crc = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let body = &buf[4..total];
    let computed_crc = crc32fast::hash(body);
    if stored_crc != computed_crc {
        return Err(WalError::CorruptEntry {
            offset: segment_offset,
            stored: stored_crc,
            computed: computed_crc,
        });
    }

    // CRC is good; parse the body. A `Bytes` over the payload slice keeps the
    // payload ref-counted rather than copying it twice.
    let mut cursor = &buf[4..total];
    let msg_id = MessageId(cursor.get_u64());
    let timestamp = cursor.get_u64();
    let content_type = ContentType::try_from(cursor.get_u8())?;
    let priority = Priority::try_from(cursor.get_u8())?;
    let _topic_len = cursor.get_u16(); // already known
    let topic_bytes = &cursor[..topic_len];
    cursor.advance(topic_len);
    let _payload_len = cursor.get_u32(); // already known
    let payload = Bytes::copy_from_slice(&cursor[..payload_len]);

    let topic_str = std::str::from_utf8(topic_bytes).map_err(|_| WalError::TopicNotUtf8)?;
    let topic = TopicName::new(topic_str)?;

    Ok(Decoded::Entry {
        message: Message::new(msg_id, topic, content_type, priority, payload, timestamp),
        consumed: total,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(id: u64, topic: &str, payload: &[u8]) -> Message {
        Message::new(
            MessageId(id),
            TopicName::new(topic).expect("valid topic"),
            ContentType::default(),
            Priority::default(),
            Bytes::copy_from_slice(payload),
            1234,
        )
    }

    #[test]
    fn entry_roundtrips_through_encode_decode() {
        let msg = message(7, "orders.eu", b"hello world");
        let bytes = encode_entry(&msg);
        match decode_entry(&bytes, 0).expect("decode ok") {
            Decoded::Entry { message, consumed } => {
                assert_eq!(message, msg);
                assert_eq!(consumed, bytes.len());
            }
            Decoded::Incomplete => panic!("expected a complete entry"),
        }
    }

    #[test]
    fn partial_buffer_is_incomplete_not_error() {
        let msg = message(1, "t", b"payload");
        let bytes = encode_entry(&msg);
        // One byte short of the full entry.
        let partial = &bytes[..bytes.len() - 1];
        assert!(matches!(
            decode_entry(partial, 0).expect("no error"),
            Decoded::Incomplete
        ));
    }

    #[test]
    fn flipped_byte_fails_crc() {
        let msg = message(1, "t", b"payload");
        let mut bytes = encode_entry(&msg).to_vec();
        // Corrupt a payload byte (after the CRC field).
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        assert!(matches!(
            decode_entry(&bytes, 0),
            Err(WalError::CorruptEntry { .. })
        ));
    }

    #[test]
    fn empty_payload_roundtrips() {
        let msg = message(99, "empty", b"");
        let bytes = encode_entry(&msg);
        match decode_entry(&bytes, 0).expect("decode ok") {
            Decoded::Entry { message, .. } => assert_eq!(message, msg),
            Decoded::Incomplete => panic!("expected a complete entry"),
        }
    }
}
