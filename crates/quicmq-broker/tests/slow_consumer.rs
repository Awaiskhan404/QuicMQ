//! RT-7: a subscriber of an ephemeral topic that stops reading loses
//! messages instead of slowing the topic, and a request-scoped subscriber is
//! told where with `RESYNC`.
//!
//! The stalled subscriber is a raw connection that does not read until every
//! message has been published, so its transport buffers fill, its delivery
//! path blocks and its broker-side queue (four messages here) evicts the
//! oldest ones.

mod common;

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::{topic, RawConn, TestBroker, Wire};
use quicmq_broker::{BrokerHandle, DeliveryClass, DeliveryClassRules};
use quicmq_client::{SubscribeOptions, SubscriptionEvent};
use quicmq_core::{Frame, TopicPattern};

/// Messages published while the subscriber is not reading. Large enough to
/// overflow QUIC flow control, the WebSocket writer's queue and the socket
/// buffers by a wide margin.
const MESSAGES: u64 = 600;
const PAYLOAD_BYTES: usize = 64 * 1024;

async fn broker() -> (TestBroker, BrokerHandle) {
    let mut handle = None;
    let broker = TestBroker::start_with(
        |mut config| {
            config.delivery_classes = DeliveryClassRules::new(DeliveryClass::Durable).with_rule(
                TopicPattern::new("eph.*").expect("pattern"),
                DeliveryClass::Ephemeral,
            );
            config.ephemeral_queue_capacity = 4;
            config
        },
        |broker| {
            handle = Some(broker.handle());
            broker
        },
    )
    .await;
    (broker, handle.expect("handle captured"))
}

/// A payload that starts with its sequence number.
fn payload(sequence: u64) -> Bytes {
    let mut body = BytesMut::with_capacity(PAYLOAD_BYTES);
    body.put_u64(sequence);
    body.resize(PAYLOAD_BYTES, 0xA5);
    body.freeze()
}

/// Publishes every message in-process. Publishing never waits for a
/// subscriber, so this finishes promptly however stuck the subscriber is.
async fn publish_all(handle: &BrokerHandle) {
    let published = tokio::time::timeout(Duration::from_secs(20), async {
        for sequence in 0..MESSAGES {
            handle
                .publish(topic("eph.chat"), payload(sequence))
                .await
                .expect("publish");
        }
    })
    .await;
    assert!(
        published.is_ok(),
        "publishing must not wait for a stalled subscriber"
    );
}

async fn request_scoped_subscriber_is_told_what_it_lost(wire: Wire) {
    let (broker, handle) = broker().await;
    let mut slow = RawConn::connect(&broker, wire).await;
    slow.send(&Frame::SubscribeReq {
        request_id: 1,
        topic: topic("eph.chat"),
        resume_after: None,
    })
    .await;
    assert!(matches!(
        slow.next_stream_frame().await,
        Some(Frame::SubscribeOk {
            request_id: 1,
            ephemeral: true,
            ..
        })
    ));

    publish_all(&handle).await;

    // Every message is either delivered, in order, or counted in a RESYNC
    // that takes its place.
    let (mut delivered, mut dropped, mut resyncs) = (0u64, 0u64, 0u64);
    let mut last: Option<u64> = None;
    while delivered + dropped < MESSAGES {
        match slow.next_stream_frame().await {
            Some(Frame::Deliver { payload, .. }) => {
                let sequence = u64::from_be_bytes(payload[..8].try_into().expect("8 bytes"));
                assert!(last.is_none_or(|l| sequence > l), "in order");
                last = Some(sequence);
                delivered += 1;
            }
            Some(Frame::Resync {
                topic: t,
                dropped: n,
            }) => {
                assert_eq!(t, topic("eph.chat"));
                assert!(n > 0, "a resync reports at least one lost message");
                dropped += n;
                resyncs += 1;
            }
            other => panic!("unexpected frame {other:?} after {delivered} + {dropped}"),
        }
    }
    assert_eq!(delivered + dropped, MESSAGES);
    assert!(
        resyncs > 0 && dropped > 0,
        "the stalled subscriber lost messages"
    );
    assert_eq!(last, Some(MESSAGES - 1), "the newest message survives");

    // The subscription is still live.
    handle
        .publish(topic("eph.chat"), payload(MESSAGES))
        .await
        .expect("publish");
    match slow.next_stream_frame().await {
        Some(Frame::Deliver { payload: body, .. }) => assert_eq!(body, payload(MESSAGES)),
        other => panic!("expected a delivery, got {other:?}"),
    }
    broker.shutdown().await;
}

/// A plain `SUBSCRIBE` client predates `RESYNC`: it loses messages the same
/// way but is never sent a frame it cannot decode.
async fn plain_subscriber_gets_no_resync(wire: Wire) {
    let (broker, handle) = broker().await;
    let mut slow = RawConn::connect(&broker, wire).await;
    slow.send(&Frame::Subscribe {
        topic: topic("eph.chat"),
    })
    .await;
    // The plain SUBSCRIBE has no acknowledgement; give it a moment.
    tokio::time::sleep(Duration::from_millis(200)).await;

    publish_all(&handle).await;

    let mut delivered = 0u64;
    loop {
        match slow.next_stream_frame_within(Duration::from_secs(2)).await {
            Ok(Some(Frame::Deliver { .. })) => delivered += 1,
            Ok(Some(Frame::Resync { .. })) => panic!("a plain subscriber must not get RESYNC"),
            Ok(Some(other)) => panic!("unexpected frame {other:?}"),
            // Silence or the end: everything that survived has arrived.
            Ok(None) | Err(_) => break,
        }
    }
    assert!(delivered > 0, "the surviving messages arrive");
    assert!(delivered < MESSAGES, "the stalled subscriber lost messages");
    broker.shutdown().await;
}

/// Through the client library: whether the broker or the client's own
/// queue (eight items here) dropped them, every lost message is reported as
/// a `SubscriptionEvent::Resync` in its place.
async fn client_reports_every_lost_message(wire: Wire) {
    let (broker, handle) = broker().await;
    let client = broker.connect(wire).await;
    let mut subscriber = client
        .subscribe_with(topic("eph.chat"), SubscribeOptions::new().with_capacity(8))
        .await
        .expect("subscribed");
    assert!(subscriber.is_ephemeral());

    publish_all(&handle).await;

    let (mut delivered, mut dropped) = (0u64, 0u64);
    let mut last: Option<u64> = None;
    while delivered + dropped < MESSAGES {
        let event = tokio::time::timeout(Duration::from_secs(5), subscriber.next_event())
            .await
            .expect("an event before the deadline")
            .expect("subscription live");
        match event {
            SubscriptionEvent::Message(message) => {
                let sequence =
                    u64::from_be_bytes(message.payload[..8].try_into().expect("8 bytes"));
                assert!(last.is_none_or(|l| sequence > l), "in order");
                last = Some(sequence);
                delivered += 1;
            }
            SubscriptionEvent::Resync { dropped: n } => {
                assert!(n > 0);
                dropped += n;
            }
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert_eq!(delivered + dropped, MESSAGES);
    assert!(dropped > 0, "an unread subscription lost messages");
    assert_eq!(subscriber.dropped_messages(), dropped);

    // Still live: the next message arrives through `next`.
    handle
        .publish(topic("eph.chat"), payload(MESSAGES))
        .await
        .expect("publish");
    let next = tokio::time::timeout(Duration::from_secs(5), subscriber.next())
        .await
        .expect("message before the deadline")
        .expect("message");
    assert_eq!(next.payload, payload(MESSAGES));
    broker.shutdown().await;
}

both_transports! {
    request_scoped_resync => request_scoped_subscriber_is_told_what_it_lost;
    plain_no_resync => plain_subscriber_gets_no_resync;
    client_resync => client_reports_every_lost_message;
}
