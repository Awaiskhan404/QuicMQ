//! End-to-end tests: a real broker on a random port and a real client.
//!
//! These exercise the full path — QUIC handshake, framing, fan-out — rather
//! than internal implementation details. Synchronization relies on the ordered
//! single stream and on consuming a priming message, never on sleeps.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quicmq_broker::{Broker, BrokerConfig};
use quicmq_client::{ClientConfig, QuicMQClient};
use quicmq_core::TopicName;
use tokio::task::JoinHandle;

/// A broker running on a random port, with a handle to drive shutdown.
struct TestBroker {
    addr: SocketAddr,
    shutdown: tokio_util::sync::CancellationToken,
    handle: JoinHandle<()>,
}

impl TestBroker {
    /// Starts a broker on `127.0.0.1:0` with default Phase 1 limits.
    fn start() -> Self {
        Self::start_with(|c| c)
    }

    /// Starts a broker, letting the caller adjust the config first.
    fn start_with(adjust: impl FnOnce(BrokerConfig) -> BrokerConfig) -> Self {
        let addr: SocketAddr = "127.0.0.1:0".parse().expect("valid addr");
        let config = adjust(BrokerConfig::new(addr));
        let broker = Broker::bind(config).expect("broker binds");
        let addr = broker.local_addr().expect("local addr");
        let shutdown = broker.shutdown_token();
        let handle = tokio::spawn(async move {
            broker.run().await.expect("broker runs");
        });
        Self {
            addr,
            shutdown,
            handle,
        }
    }

    /// Connects a development client that accepts the self-signed cert.
    async fn connect(&self) -> QuicMQClient {
        let config = ClientConfig::new(self.addr).danger_accept_any_certificate();
        QuicMQClient::connect(config)
            .await
            .expect("client connects")
    }

    /// Signals shutdown and waits for the broker task to finish.
    async fn shutdown(self) {
        self.shutdown.cancel();
        self.handle.await.expect("broker task joins");
    }
}

fn topic(name: &str) -> TopicName {
    TopicName::new(name).expect("valid topic")
}

/// Waits up to a generous deadline for `next()` so a hung test fails fast
/// rather than hanging the suite. The deadline is a safety net, not timing.
async fn next_within(sub: &mut quicmq_client::Subscriber) -> quicmq_core::Message {
    tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("message arrives before deadline")
        .expect("message, not error")
}

#[tokio::test]
async fn client_can_connect_to_broker() {
    let broker = TestBroker::start();
    let _client = broker.connect().await;
    broker.shutdown().await;
}

#[tokio::test]
async fn client_can_publish_message() {
    let broker = TestBroker::start();
    let client = broker.connect().await;
    client
        .publish(topic("orders"), Bytes::from_static(b"hi"))
        .await
        .expect("publish queues");
    broker.shutdown().await;
}

#[tokio::test]
async fn client_receives_message_after_subscribing() {
    let broker = TestBroker::start();
    // Subscribe and publish over the *same* connection. The Phase 1 single
    // ordered stream guarantees the broker processes SUBSCRIBE before the
    // PUBLISH that follows it, so the first published message is delivered with
    // no priming step and no race.
    let client = broker.connect().await;
    let mut sub = client.subscribe(topic("orders")).await.expect("subscribe");

    client
        .publish(topic("orders"), Bytes::from_static(b"payload"))
        .await
        .expect("publish");

    let message = next_within(&mut sub).await;
    assert_eq!(message.payload, Bytes::from_static(b"payload"));
    assert_eq!(message.topic, topic("orders"));
    broker.shutdown().await;
}

#[tokio::test]
async fn subscriber_receives_all_published_messages_in_order() {
    let broker = TestBroker::start();
    let publisher = broker.connect().await;
    let subscriber_client = broker.connect().await;
    let mut sub = subscriber_client
        .subscribe(topic("orders"))
        .await
        .expect("subscribe");

    // Establish the subscription before publishing the batch.
    publisher
        .publish(topic("orders"), Bytes::from_static(b"sync"))
        .await
        .expect("publish");
    let first = next_within(&mut sub).await;
    assert_eq!(first.payload, Bytes::from_static(b"sync"));

    for i in 0..10u32 {
        publisher
            .publish(topic("orders"), Bytes::copy_from_slice(&i.to_be_bytes()))
            .await
            .expect("publish");
    }
    for i in 0..10u32 {
        let message = next_within(&mut sub).await;
        assert_eq!(message.payload, Bytes::copy_from_slice(&i.to_be_bytes()));
    }
    broker.shutdown().await;
}

#[tokio::test]
async fn multiple_subscribers_all_receive_same_message() {
    let broker = TestBroker::start();
    let publisher = broker.connect().await;
    let client_a = broker.connect().await;
    let client_b = broker.connect().await;

    let mut sub_a = client_a.subscribe(topic("orders")).await.expect("sub a");
    let mut sub_b = client_b.subscribe(topic("orders")).await.expect("sub b");

    // Sync both subscriptions with a priming message each consumes.
    publisher
        .publish(topic("orders"), Bytes::from_static(b"prime"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub_a).await.payload,
        Bytes::from_static(b"prime")
    );
    assert_eq!(
        next_within(&mut sub_b).await.payload,
        Bytes::from_static(b"prime")
    );

    publisher
        .publish(topic("orders"), Bytes::from_static(b"broadcast"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub_a).await.payload,
        Bytes::from_static(b"broadcast")
    );
    assert_eq!(
        next_within(&mut sub_b).await.payload,
        Bytes::from_static(b"broadcast")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn publish_to_topic_a_does_not_deliver_to_subscriber_on_topic_b() {
    let broker = TestBroker::start();
    let publisher = broker.connect().await;
    let subscriber_client = broker.connect().await;
    let mut sub_b = subscriber_client
        .subscribe(topic("topic_b"))
        .await
        .expect("subscribe b");

    // Prime topic_b so we know the subscription is live.
    publisher
        .publish(topic("topic_b"), Bytes::from_static(b"prime"))
        .await
        .expect("publish b");
    assert_eq!(
        next_within(&mut sub_b).await.payload,
        Bytes::from_static(b"prime")
    );

    // Publish to topic_a; sub_b must not receive it. Then publish to topic_b
    // again — the next message sub_b sees must be the topic_b one, proving the
    // topic_a message was never delivered to it.
    publisher
        .publish(topic("topic_a"), Bytes::from_static(b"for-a"))
        .await
        .expect("publish a");
    publisher
        .publish(topic("topic_b"), Bytes::from_static(b"for-b"))
        .await
        .expect("publish b again");

    let received = next_within(&mut sub_b).await;
    assert_eq!(received.payload, Bytes::from_static(b"for-b"));
    assert_eq!(received.topic, topic("topic_b"));
    broker.shutdown().await;
}

#[tokio::test]
async fn subscriber_on_two_topics_receives_from_both() {
    let broker = TestBroker::start();
    let publisher = broker.connect().await;
    let client = broker.connect().await;

    let mut sub_orders = client.subscribe(topic("orders")).await.expect("sub orders");
    let mut sub_events = client.subscribe(topic("events")).await.expect("sub events");

    // Prime each to establish both subscriptions.
    publisher
        .publish(topic("orders"), Bytes::from_static(b"o-prime"))
        .await
        .expect("publish");
    publisher
        .publish(topic("events"), Bytes::from_static(b"e-prime"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub_orders).await.payload,
        Bytes::from_static(b"o-prime")
    );
    assert_eq!(
        next_within(&mut sub_events).await.payload,
        Bytes::from_static(b"e-prime")
    );

    publisher
        .publish(topic("orders"), Bytes::from_static(b"o1"))
        .await
        .expect("publish");
    publisher
        .publish(topic("events"), Bytes::from_static(b"e1"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub_orders).await.payload,
        Bytes::from_static(b"o1")
    );
    assert_eq!(
        next_within(&mut sub_events).await.payload,
        Bytes::from_static(b"e1")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn broker_handles_client_disconnect_without_panic() {
    let broker = TestBroker::start();
    {
        let client = broker.connect().await;
        client
            .publish(topic("orders"), Bytes::from_static(b"x"))
            .await
            .expect("publish");
        // Drop closes the connection.
    }

    // The broker remains healthy: a fresh client can still connect and use it.
    let client = broker.connect().await;
    let mut sub = client.subscribe(topic("orders")).await.expect("subscribe");
    client
        .publish(topic("orders"), Bytes::from_static(b"still-alive"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"still-alive")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn broker_handles_publish_to_topic_with_no_subscribers() {
    let broker = TestBroker::start();
    let client = broker.connect().await;
    // No subscribers: this must succeed and not error or panic.
    client
        .publish(topic("lonely"), Bytes::from_static(b"nobody-home"))
        .await
        .expect("publish");

    // Broker still works afterwards.
    let mut sub = client.subscribe(topic("lonely")).await.expect("subscribe");
    client
        .publish(topic("lonely"), Bytes::from_static(b"now-listening"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"now-listening")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn client_reconnect_after_disconnect() {
    let broker = TestBroker::start();
    {
        let client = broker.connect().await;
        client
            .publish(topic("orders"), Bytes::from_static(b"first"))
            .await
            .expect("publish");
    }
    // Reconnect with a new client to the same broker.
    let client = broker.connect().await;
    let mut sub = client.subscribe(topic("orders")).await.expect("subscribe");
    client
        .publish(topic("orders"), Bytes::from_static(b"second"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"second")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn broker_shutdown_signals_clients_cleanly() {
    let broker = TestBroker::start();
    let client = broker.connect().await;
    let mut sub = client.subscribe(topic("orders")).await.expect("subscribe");

    broker.shutdown().await;

    // After shutdown the subscriber's next() resolves to an error (connection
    // closed) rather than hanging forever.
    let result = tokio::time::timeout(Duration::from_secs(5), sub.next()).await;
    assert!(result.is_ok(), "next() resolved rather than hanging");
    assert!(result.expect("not timed out").is_err(), "connection ended");
}

#[tokio::test]
async fn large_payload_at_limit_is_accepted() {
    let broker = TestBroker::start();
    let publisher = broker.connect().await;
    let subscriber_client = broker.connect().await;
    let mut sub = subscriber_client
        .subscribe(topic("big"))
        .await
        .expect("subscribe");

    // Prime to establish the subscription.
    publisher
        .publish(topic("big"), Bytes::from_static(b"prime"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"prime")
    );

    // Exactly the 1 MiB default limit.
    let payload = Bytes::from(vec![0xABu8; 1024 * 1024]);
    publisher
        .publish(topic("big"), payload.clone())
        .await
        .expect("publish");
    let received = next_within(&mut sub).await;
    assert_eq!(received.payload.len(), 1024 * 1024);
    assert_eq!(received.payload, payload);
    broker.shutdown().await;
}

#[tokio::test]
async fn payload_exceeding_limit_returns_error_frame() {
    // Use a small limit to keep the test cheap.
    let broker = TestBroker::start_with(|mut c| {
        c.max_payload_bytes = 1024;
        c
    });
    let client = broker.connect().await;

    let oversized = Bytes::from(vec![0u8; 2048]);
    client
        .publish(topic("orders"), oversized)
        .await
        .expect("publish queues");

    let report = tokio::time::timeout(Duration::from_secs(5), client.next_error())
        .await
        .expect("error arrives")
        .expect("an error report");
    assert_eq!(report.code, quicmq_core::ErrorCode::PayloadTooLarge);
    broker.shutdown().await;
}

#[tokio::test]
async fn invalid_topic_name_returns_error_frame() {
    // The client validates topic names too, so we drive the broker directly
    // with a raw frame carrying an invalid topic. We hand-encode a SUBSCRIBE
    // frame with a topic the decoder will reject.
    let broker = TestBroker::start();

    // A valid client connection; then we send malformed bytes over a fresh
    // stream by constructing the frame at the wire level.
    let raw = raw_subscribe_with_invalid_topic();
    let error = send_raw_and_read_error(broker.addr, raw).await;
    assert_eq!(error.code, quicmq_core::ErrorCode::TopicNameInvalid);
    broker.shutdown().await;
}

#[tokio::test]
async fn unknown_frame_type_returns_error_frame() {
    let broker = TestBroker::start();
    // length 0, an unknown type byte 0x7F.
    let raw = vec![0, 0, 0, 0, 0x7F];
    let error = send_raw_and_read_error(broker.addr, raw).await;
    assert_eq!(error.code, quicmq_core::ErrorCode::UnknownFrameType);
    broker.shutdown().await;
}

/// Builds a SUBSCRIBE frame whose topic field contains an invalid character.
fn raw_subscribe_with_invalid_topic() -> Vec<u8> {
    // payload = [u16 topic_len][topic bytes]; "bad/topic" has a '/'.
    let topic = b"bad/topic";
    let mut payload = Vec::new();
    payload.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    payload.extend_from_slice(topic);

    let mut frame = Vec::new();
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.push(0x01); // SUBSCRIBE
    frame.extend_from_slice(&payload);
    frame
}

/// Opens a raw QUIC connection that accepts any cert, opens a bidi stream,
/// writes `raw` bytes, and decodes the single `ERROR` frame the broker returns.
///
/// The high-level client validates topic names and frame types before they hit
/// the wire, so to test the broker's *server-side* rejection of malformed input
/// we bypass it and speak the protocol directly here.
async fn send_raw_and_read_error(
    addr: SocketAddr,
    raw: Vec<u8>,
) -> quicmq_client::ProtocolErrorReport {
    let endpoint = raw_endpoint();
    let conn = endpoint
        .connect(addr, "localhost")
        .expect("connect starts")
        .await
        .expect("handshake");
    let (mut send, mut recv) = conn.open_bi().await.expect("open bi");
    send.write_all(&raw).await.expect("write raw");

    // Read the ERROR frame: 5-byte header then payload.
    let mut header = [0u8; 5];
    recv.read_exact(&mut header).await.expect("read header");
    let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    assert_eq!(header[4], 0x04, "expected ERROR frame");
    let mut payload = vec![0u8; len];
    recv.read_exact(&mut payload).await.expect("read payload");

    let code_raw = u16::from_be_bytes([payload[0], payload[1]]);
    let code = quicmq_core::ErrorCode::from_u16(code_raw).expect("known code");
    let msg_len = u16::from_be_bytes([payload[2], payload[3]]) as usize;
    let message = String::from_utf8(payload[4..4 + msg_len].to_vec()).expect("utf8");
    quicmq_client::ProtocolErrorReport { code, message }
}

/// Builds a quinn client endpoint that accepts any server certificate, for
/// the raw-bytes tests.
fn raw_endpoint() -> quinn::Endpoint {
    use quinn::crypto::rustls::QuicClientConfig;

    #[derive(Debug)]
    struct AcceptAny;
    impl rustls::client::danger::ServerCertVerifier for AcceptAny {
        fn verify_server_cert(
            &self,
            _: &rustls::pki_types::CertificateDer<'_>,
            _: &[rustls::pki_types::CertificateDer<'_>],
            _: &rustls::pki_types::ServerName<'_>,
            _: &[u8],
            _: rustls::pki_types::UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }
        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &rustls::pki_types::CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &rustls::pki_types::CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            vec![
                rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                rustls::SignatureScheme::ED25519,
                rustls::SignatureScheme::RSA_PKCS1_SHA256,
            ]
        }
    }

    let mut crypto = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAny))
        .with_no_client_auth();
    crypto.alpn_protocols = vec![b"quicmq/1".to_vec()];
    let quic = QuicClientConfig::try_from(crypto).expect("quic crypto");
    let bind: SocketAddr = "0.0.0.0:0".parse().expect("bind addr");
    let mut endpoint = quinn::Endpoint::client(bind).expect("client endpoint");
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(quic)));
    endpoint
}
