//! Token authentication on connect, over both transports.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::{next_within, topic, RawConn, TestBroker, Wire};
use quicmq_broker::{
    async_trait, AuthError, Authenticator, ConnectionInfo, Principal, PrincipalKind, TransportKind,
};
use quicmq_client::{ClientError, QuicMQClient};
use quicmq_core::{ErrorCode, Frame};

/// Accepts a fixed set of tokens and records every connection it sees.
struct TestAuthenticator {
    seen: Mutex<Vec<ConnectionInfo>>,
    delay: Duration,
}

impl TestAuthenticator {
    fn new() -> Arc<Self> {
        Self::slow(Duration::ZERO)
    }

    fn slow(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            delay,
        })
    }

    fn seen(&self) -> Vec<ConnectionInfo> {
        self.seen.lock().expect("lock").clone()
    }
}

#[async_trait]
impl Authenticator for TestAuthenticator {
    async fn authenticate(
        &self,
        token: &[u8],
        connection: &ConnectionInfo,
    ) -> Result<Principal, AuthError> {
        self.seen.lock().expect("lock").push(connection.clone());
        tokio::time::sleep(self.delay).await;
        match token {
            b"alice-token" => Ok(Principal::user("alice").with_attribute("tier", "gold")),
            b"service-token" => Ok(Principal::service("backend")),
            _ => Err(AuthError::new("unknown token")),
        }
    }
}

/// Starts a broker that requires authentication with `auth`, and a short
/// authentication timeout so timeout tests stay fast.
async fn broker_with(auth: Arc<TestAuthenticator>) -> TestBroker {
    TestBroker::start_with(
        |mut c| {
            c.auth_timeout = Duration::from_millis(500);
            c.max_auth_token_bytes = 64;
            c
        },
        move |b| b.with_authenticator(auth),
    )
    .await
}

both_transports! {
    valid_token_is_accepted_and_bound => valid_token_is_accepted_and_bound;
    invalid_token_fails_connect => invalid_token_fails_connect;
    first_frame_other_than_auth_is_rejected_and_closed => first_frame_other_than_auth_is_rejected_and_closed;
    client_without_token_cannot_use_an_authenticating_broker => client_without_token_cannot_use_an_authenticating_broker;
    silent_client_is_rejected_after_the_auth_timeout => silent_client_is_rejected_after_the_auth_timeout;
    slow_authenticator_times_out => slow_authenticator_times_out;
    oversized_token_is_rejected => oversized_token_is_rejected;
    second_auth_frame_is_an_error_but_keeps_the_connection => second_auth_frame_is_an_error_but_keeps_the_connection;
    token_sent_to_broker_without_authenticator_is_acknowledged_as_anonymous => token_sent_to_broker_without_authenticator_is_acknowledged_as_anonymous;
    authenticator_receives_connection_info => authenticator_receives_connection_info;
}

async fn valid_token_is_accepted_and_bound(wire: Wire) {
    let broker = broker_with(TestAuthenticator::new()).await;
    let client = QuicMQClient::connect(broker.client_config(wire).with_auth_token("alice-token"))
        .await
        .expect("valid token connects");
    assert_eq!(client.principal_id(), Some("alice"));

    let mut sub = client.subscribe(topic("t")).await.expect("subscribe");
    client
        .publish(topic("t"), Bytes::from_static(b"authed"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"authed")
    );
    broker.shutdown().await;
}

async fn invalid_token_fails_connect(wire: Wire) {
    let broker = broker_with(TestAuthenticator::new()).await;
    let err = QuicMQClient::connect(broker.client_config(wire).with_auth_token("wrong"))
        .await
        .err()
        .expect("invalid token must fail connect");
    match err {
        ClientError::AuthenticationFailed(reason) => assert_eq!(reason, "unknown token"),
        other => panic!("expected AuthenticationFailed, got {other:?}"),
    }
    broker.shutdown().await;
}

async fn first_frame_other_than_auth_is_rejected_and_closed(wire: Wire) {
    let broker = broker_with(TestAuthenticator::new()).await;
    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::Subscribe { topic: topic("t") }).await;

    match raw.next_frame().await {
        Some(Frame::Error {
            code,
            message,
            request_id: None,
        }) => {
            assert_eq!(code, ErrorCode::AuthenticationFailed);
            assert!(message.contains("expected AUTH"), "message: {message}");
        }
        other => panic!("expected AUTHENTICATION_FAILED, got {other:?}"),
    }
    raw.expect_closed().await;
    if wire == Wire::Quic {
        assert_eq!(
            raw.quic_close_code(),
            Some(u64::from(ErrorCode::AuthenticationFailed.as_u16()))
        );
    }
    broker.shutdown().await;
}

async fn client_without_token_cannot_use_an_authenticating_broker(wire: Wire) {
    let broker = broker_with(TestAuthenticator::new()).await;
    // Without a token the client does not wait for AUTH_OK, so connect itself
    // succeeds; its first command is then refused and the connection closed.
    let client = broker.connect(wire).await;
    let mut sub = client.subscribe(topic("t")).await.expect("queues");
    let report = tokio::time::timeout(Duration::from_secs(5), client.next_error())
        .await
        .expect("error before deadline")
        .expect("an error report");
    assert_eq!(report.code, ErrorCode::AuthenticationFailed);
    let next = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("subscription ends rather than hangs");
    assert!(next.is_err());
    broker.shutdown().await;
}

async fn silent_client_is_rejected_after_the_auth_timeout(wire: Wire) {
    let broker = broker_with(TestAuthenticator::new()).await;
    let mut raw = RawConn::connect(&broker, wire).await;
    // Over QUIC the control stream only becomes visible to the broker once
    // bytes arrive, so send part of a frame header and then go silent. Over
    // WebSocket, send nothing at all.
    if wire == Wire::Quic {
        raw.send_bytes(Bytes::from_static(&[0, 0])).await;
    }
    let started = tokio::time::Instant::now();
    match raw.next_frame().await {
        Some(Frame::Error {
            code,
            message,
            request_id: None,
        }) => {
            assert_eq!(code, ErrorCode::AuthenticationFailed);
            assert!(message.contains("timed out"), "message: {message}");
        }
        other => panic!("expected AUTHENTICATION_FAILED, got {other:?}"),
    }
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "rejected only after the timeout"
    );
    raw.expect_closed().await;
    broker.shutdown().await;
}

async fn slow_authenticator_times_out(wire: Wire) {
    let broker = broker_with(TestAuthenticator::slow(Duration::from_secs(30))).await;
    let err = QuicMQClient::connect(broker.client_config(wire).with_auth_token("alice-token"))
        .await
        .err()
        .expect("a slow authenticator must not hold the connection open");
    match err {
        ClientError::AuthenticationFailed(reason) => assert!(reason.contains("timed out")),
        other => panic!("expected AuthenticationFailed, got {other:?}"),
    }
    broker.shutdown().await;
}

async fn oversized_token_is_rejected(wire: Wire) {
    let auth = TestAuthenticator::new();
    let broker = broker_with(Arc::clone(&auth)).await;
    let err = QuicMQClient::connect(
        broker
            .client_config(wire)
            .with_auth_token(Bytes::from(vec![b'x'; 65])),
    )
    .await
    .err()
    .expect("oversized token must fail");
    assert!(
        matches!(err, ClientError::AuthenticationFailed(_)),
        "got {err:?}"
    );
    assert!(auth.seen().is_empty(), "never reaches the authenticator");
    broker.shutdown().await;
}

async fn second_auth_frame_is_an_error_but_keeps_the_connection(wire: Wire) {
    let broker = broker_with(TestAuthenticator::new()).await;
    let mut raw = RawConn::connect(&broker, wire).await;
    raw.send(&Frame::Auth {
        token: Bytes::from_static(b"alice-token"),
    })
    .await;
    assert_eq!(
        raw.next_frame().await,
        Some(Frame::AuthOk {
            principal_id: "alice".to_string()
        })
    );

    raw.send(&Frame::Auth {
        token: Bytes::from_static(b"service-token"),
    })
    .await;
    match raw.next_frame().await {
        Some(Frame::Error { code, .. }) => assert_eq!(code, ErrorCode::MalformedFrame),
        other => panic!("expected ERROR, got {other:?}"),
    }
    raw.send(&Frame::Ping).await;
    assert_eq!(raw.next_frame().await, Some(Frame::Pong));
    broker.shutdown().await;
}

async fn token_sent_to_broker_without_authenticator_is_acknowledged_as_anonymous(wire: Wire) {
    let broker = TestBroker::start().await;
    let client = QuicMQClient::connect(broker.client_config(wire).with_auth_token("anything"))
        .await
        .expect("connects");
    assert_eq!(client.principal_id(), Some(Principal::ANONYMOUS_ID));
    client.flush().await.expect("still serving");
    broker.shutdown().await;
}

async fn authenticator_receives_connection_info(wire: Wire) {
    let auth = TestAuthenticator::new();
    let broker = broker_with(Arc::clone(&auth)).await;
    let _client =
        QuicMQClient::connect(broker.client_config(wire).with_auth_token("service-token"))
            .await
            .expect("connects");
    let seen = auth.seen();
    assert_eq!(seen.len(), 1);
    let expected = match wire {
        Wire::Quic => TransportKind::Quic,
        Wire::WebSocket => TransportKind::WebSocket,
    };
    assert_eq!(seen[0].transport, expected);
    assert!(seen[0].remote_addr.ip().is_loopback());
    broker.shutdown().await;
}

#[tokio::test]
async fn quic_client_that_never_opens_a_stream_is_closed_after_the_auth_timeout() {
    let broker = broker_with(TestAuthenticator::new()).await;
    let connection = common::raw_quic_endpoint()
        .connect(broker.quic_addr, "localhost")
        .expect("connect starts")
        .await
        .expect("handshake");
    let reason = tokio::time::timeout(Duration::from_secs(5), connection.closed())
        .await
        .expect("closed before the deadline");
    match reason {
        quinn::ConnectionError::ApplicationClosed(close) => {
            assert_eq!(
                close.error_code.into_inner(),
                u64::from(ErrorCode::AuthenticationFailed.as_u16())
            );
            assert_eq!(&close.reason[..], b"authentication timed out");
        }
        other => panic!("expected an application close, got {other:?}"),
    }
    broker.shutdown().await;
}

#[test]
fn principal_kinds_are_distinguishable_for_policy() {
    assert_eq!(Principal::user("u").kind(), &PrincipalKind::User);
    assert_eq!(Principal::service("s").kind(), &PrincipalKind::Service);
    assert!(Principal::anonymous().is_anonymous());
}
