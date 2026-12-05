//! Token-bucket publish limits (per principal, per topic, per principal and
//! topic) and the inbound frame size limit, over both transports.

mod common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{topic, RawConn, TestBroker, Wire};
use quicmq_broker::{
    async_trait, AuthError, Authenticator, ConnectionInfo, Denied, Hooks, LimitScope, Principal,
    PublishLimit, TokenBucket,
};
use quicmq_client::{ClientError, MessageContentType, MessagePriority, QuicMQClient};
use quicmq_core::{ErrorCode, Frame, TopicName, TopicPattern};

/// The token is the principal id; `svc-*` tokens are services.
struct TokenIsId;

#[async_trait]
impl Authenticator for TokenIsId {
    async fn authenticate(&self, token: &[u8], _: &ConnectionInfo) -> Result<Principal, AuthError> {
        let id = std::str::from_utf8(token).map_err(|_| AuthError::new("token is not UTF-8"))?;
        Ok(if id.starts_with("svc-") {
            Principal::service(id)
        } else {
            Principal::user(id)
        })
    }
}

/// `mallory` may not publish anything.
struct NoMallory;

#[async_trait]
impl Hooks for NoMallory {
    async fn authorize_publish(&self, principal: &Principal, _: &TopicName) -> Result<(), Denied> {
        if principal.id() == "mallory" {
            Err(Denied::new("not you"))
        } else {
            Ok(())
        }
    }
}

/// A slow refill, so a spent bucket stays empty for the whole test.
fn slow(burst: u32) -> TokenBucket {
    TokenBucket {
        burst,
        refill: 1,
        per: Duration::from_secs(60),
    }
}

async fn broker(limits: Vec<PublishLimit>) -> TestBroker {
    TestBroker::start_with(
        move |mut config| {
            config.publish_limits = limits;
            config
        },
        |broker| {
            broker
                .with_authenticator(Arc::new(TokenIsId))
                .with_hooks(Arc::new(NoMallory))
        },
    )
    .await
}

async fn connect(broker: &TestBroker, wire: Wire, token: &str) -> QuicMQClient {
    QuicMQClient::connect(
        broker
            .client_config(wire)
            .with_auth_token(token.as_bytes().to_vec()),
    )
    .await
    .expect("client connects")
}

async fn publish(client: &QuicMQClient, name: &str) -> Result<(), ClientError> {
    client
        .publish_acked(
            topic(name),
            Bytes::from_static(b"intent"),
            MessageContentType::Raw,
            MessagePriority::Normal,
        )
        .await
        .map(|_| ())
}

fn rate_limited(result: Result<(), ClientError>, scope: &str) {
    match result {
        Err(ClientError::Rejected {
            code: ErrorCode::RateLimited,
            message,
        }) => {
            assert!(message.contains(scope), "{message}");
            assert!(message.contains("retry in"), "{message}");
        }
        other => panic!("expected RATE_LIMITED ({scope}), got {other:?}"),
    }
}

/// A principal's budget is shared by all its connections and topics.
async fn principal_limit_spans_connections(wire: Wire) {
    let broker = broker(vec![PublishLimit::new(LimitScope::Principal, slow(3))
        .for_principal_kind(quicmq_broker::PrincipalKind::User)])
    .await;
    let first = connect(&broker, wire, "alice").await;
    let second = connect(&broker, wire, "alice").await;
    publish(&first, "a.one").await.expect("1");
    publish(&second, "a.two").await.expect("2");
    publish(&first, "a.three").await.expect("3");
    rate_limited(publish(&second, "a.four").await, "principal");
    // The connection stays open, and other principals are unaffected.
    rate_limited(publish(&first, "a.five").await, "principal");
    let bob = connect(&broker, wire, "bob").await;
    publish(&bob, "a.one")
        .await
        .expect("bob has his own budget");
    // Services are not covered by a user limit.
    let service = connect(&broker, wire, "svc-room").await;
    for _ in 0..5 {
        publish(&service, "a.one")
            .await
            .expect("services are not limited");
    }
    broker.shutdown().await;
}

/// A topic's budget is shared by its publishers, and publishes the hooks
/// refuse do not use it up.
async fn topic_limit_counts_only_authorized_publishes(wire: Wire) {
    let intents = TopicPattern::new("room.*.intents").expect("pattern");
    let broker = broker(vec![
        PublishLimit::new(LimitScope::Topic, slow(2)).for_topics(intents.clone()),
        PublishLimit::new(LimitScope::PrincipalAndTopic, slow(5)).for_topics(intents),
    ])
    .await;
    let mallory = connect(&broker, wire, "mallory").await;
    for _ in 0..5 {
        match publish(&mallory, "room.r1.intents").await {
            Err(ClientError::Rejected {
                code: ErrorCode::NotAuthorized,
                ..
            }) => {}
            other => panic!("expected NOT_AUTHORIZED, got {other:?}"),
        }
    }
    let alice = connect(&broker, wire, "alice").await;
    let bob = connect(&broker, wire, "bob").await;
    publish(&alice, "room.r1.intents").await.expect("1 of 2");
    publish(&bob, "room.r1.intents").await.expect("2 of 2");
    rate_limited(publish(&alice, "room.r1.intents").await, "topic");
    // Another room, and topics outside the pattern, have their own budget.
    publish(&alice, "room.r2.intents")
        .await
        .expect("another room");
    for _ in 0..5 {
        publish(&alice, "room.r1.chat").await.expect("not covered");
    }
    broker.shutdown().await;
}

/// A publish over `max_payload_bytes` but within the frame limit is refused
/// and correlated; a frame over the frame limit is not read and closes the
/// connection.
async fn oversized_publishes_and_frames(wire: Wire) {
    let broker = TestBroker::start_with(
        |mut config| {
            config.max_payload_bytes = 1024;
            config.max_frame_bytes = 4096;
            config
        },
        |broker| broker,
    )
    .await;
    let client = broker.connect(wire).await;
    match client
        .publish_acked(
            topic("t"),
            Bytes::from(vec![0u8; 2000]),
            MessageContentType::Raw,
            MessagePriority::Normal,
        )
        .await
    {
        Err(ClientError::Rejected {
            code: ErrorCode::PayloadTooLarge,
            ..
        }) => {}
        other => panic!("expected PAYLOAD_TOO_LARGE, got {other:?}"),
    }
    client
        .publish_acked(
            topic("t"),
            Bytes::from(vec![0u8; 1024]),
            MessageContentType::Raw,
            MessagePriority::Normal,
        )
        .await
        .expect("the connection stays open; a publish at the limit is fine");

    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::PublishReq {
        request_id: 1,
        topic: topic("t"),
        content_type: quicmq_core::ContentType::Raw,
        priority: quicmq_core::Priority::Normal,
        payload: Bytes::from(vec![0u8; 10_000]),
    })
    .await;
    if wire == Wire::Quic {
        // Over QUIC the broker reads the header, explains and closes.
        match raw.next_frame().await {
            Some(Frame::Error {
                code: ErrorCode::PayloadTooLarge,
                message,
                ..
            }) => assert!(message.contains("exceeds"), "{message}"),
            other => panic!("expected PAYLOAD_TOO_LARGE, got {other:?}"),
        }
    }
    // Over WebSocket the oversized message itself is refused.
    raw.expect_closed().await;
    if wire == Wire::Quic {
        assert_eq!(
            raw.quic_close_code(),
            Some(u64::from(ErrorCode::PayloadTooLarge.as_u16()))
        );
    }
    broker.shutdown().await;
}

both_transports! {
    principal_limit => principal_limit_spans_connections;
    topic_limit => topic_limit_counts_only_authorized_publishes;
    frame_limit => oversized_publishes_and_frames;
}
