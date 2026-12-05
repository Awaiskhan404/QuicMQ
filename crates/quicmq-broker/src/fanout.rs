//! Encode once, share the bytes: the unit a publish fans out to subscribers.
//!
//! A publish creates one [`SharedMessage`] and hands an `Arc` of it to every
//! subscriber's queue. The `DELIVER` frame for a network subscriber is the
//! same bytes for every subscriber of the message (it carries no
//! per-subscriber field), so it is encoded at most once — by whichever
//! subscriber's forwarder gets to it first — and every other subscriber
//! writes the same reference-counted [`Bytes`]: no per-subscriber encoding,
//! allocation or payload copy. Over QUIC the bytes go into the stream's send
//! buffer without being copied ([`quinn::SendStream::write_chunk`]); over
//! WebSocket they become the binary message as they are.
//!
//! In-process subscribers never ask for the frame, so a topic with only
//! in-process subscribers never encodes anything.

use std::ops::Deref;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use quicmq_core::codec::encode_deliver;
use quicmq_core::Message;

/// One message on its way to subscribers, with its `DELIVER` frame encoded
/// lazily and at most once.
#[derive(Debug)]
pub(crate) struct SharedMessage {
    message: Message,
    frame: OnceLock<Bytes>,
}

impl SharedMessage {
    /// Wraps `message` for fan-out.
    pub(crate) fn new(message: Message) -> Arc<Self> {
        Arc::new(Self {
            message,
            frame: OnceLock::new(),
        })
    }

    /// The message.
    pub(crate) fn message(&self) -> &Message {
        &self.message
    }

    /// The encoded `DELIVER` frame. The first call encodes it; every later
    /// call (from any subscriber) returns the same buffer.
    pub(crate) fn frame(&self) -> Bytes {
        self.frame
            .get_or_init(|| encode_deliver(&self.message))
            .clone()
    }

    /// The message itself, without copying when this was the last reference.
    pub(crate) fn into_message(shared: Arc<Self>) -> Message {
        match Arc::try_unwrap(shared) {
            Ok(owned) => owned.message,
            Err(shared) => shared.message.clone(),
        }
    }
}

impl Deref for SharedMessage {
    type Target = Message;

    fn deref(&self) -> &Message {
        &self.message
    }
}

#[cfg(test)]
mod tests {
    use quicmq_core::codec::{decode_frame_from, MAX_FRAME_PAYLOAD};
    use quicmq_core::{ContentType, Frame, MessageId, Priority, TopicName};

    use super::*;

    fn message(payload: &'static [u8]) -> Message {
        Message::new(
            MessageId(9),
            TopicName::new("room.r1.chat").expect("topic"),
            ContentType::Protobuf,
            Priority::High,
            Bytes::from_static(payload),
            0,
        )
    }

    #[test]
    fn the_frame_is_encoded_once_and_shared() {
        let shared = SharedMessage::new(message(b"hello"));
        let first = shared.frame();
        let second = Arc::clone(&shared).frame();
        // The same buffer, not an equal copy.
        assert_eq!(first.as_ptr(), second.as_ptr());
        assert_eq!(first.len(), second.len());

        let mut wire = first.clone();
        match decode_frame_from(&mut wire, MAX_FRAME_PAYLOAD).expect("decodes") {
            Frame::Deliver {
                msg_id,
                topic,
                content_type,
                priority,
                payload,
            } => {
                assert_eq!(msg_id, MessageId(9));
                assert_eq!(topic.as_str(), "room.r1.chat");
                assert_eq!(content_type, ContentType::Protobuf);
                assert_eq!(priority, Priority::High);
                assert_eq!(&payload[..], b"hello");
            }
            other => panic!("expected DELIVER, got {other:?}"),
        }
    }

    #[test]
    fn concurrent_subscribers_share_one_encoding() {
        let shared = SharedMessage::new(message(b"x"));
        let pointers: Vec<usize> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let shared = Arc::clone(&shared);
                    scope.spawn(move || shared.frame().as_ptr() as usize)
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("thread"))
                .collect()
        });
        assert!(pointers.windows(2).all(|w| w[0] == w[1]), "{pointers:?}");
    }

    #[test]
    fn into_message_moves_or_clones() {
        let shared = SharedMessage::new(message(b"m"));
        let other = Arc::clone(&shared);
        let cloned = SharedMessage::into_message(shared);
        assert_eq!(cloned, *other.message());
        let moved = SharedMessage::into_message(other);
        assert_eq!(moved.payload, Bytes::from_static(b"m"));
    }
}
