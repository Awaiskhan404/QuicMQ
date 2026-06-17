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
    /// Owns the temporary WAL directory so it is cleaned up when the broker is
    /// dropped. An `Arc` so a restart can keep the same directory alive across
    /// the old broker's teardown and the new one's startup.
    wal_dir: Arc<tempfile::TempDir>,
}

impl TestBroker {
    /// Starts a broker on `127.0.0.1:0` with default Phase 1 limits and a
    /// throwaway WAL directory.
    async fn start() -> Self {
        Self::start_with(|c| c).await
    }

    /// Starts a broker, letting the caller adjust the config first.
    ///
    /// The WAL directory defaults to a fresh temp dir; an adjuster may override
    /// it (for example to share a directory across a restart).
    async fn start_with(adjust: impl FnOnce(BrokerConfig) -> BrokerConfig) -> Self {
        let wal_dir = Arc::new(tempfile::tempdir().expect("temp wal dir"));
        Self::start_in(wal_dir, adjust).await
    }

    /// Starts a broker writing to an existing (shared) WAL directory.
    async fn start_in(
        wal_dir: Arc<tempfile::TempDir>,
        adjust: impl FnOnce(BrokerConfig) -> BrokerConfig,
    ) -> Self {
        let addr: SocketAddr = "127.0.0.1:0".parse().expect("valid addr");
        let mut config = BrokerConfig::new(addr);
        config.wal_dir = wal_dir.path().to_path_buf();
        let config = adjust(config);
        let broker = Broker::bind(config).await.expect("broker binds");
        let addr = broker.local_addr().expect("local addr");
        let shutdown = broker.shutdown_token();
        let handle = tokio::spawn(async move {
            broker.run().await.expect("broker runs");
        });
        Self {
            addr,
            shutdown,
            handle,
            wal_dir,
        }
    }

    /// The root WAL directory this broker writes to.
    fn wal_path(&self) -> std::path::PathBuf {
        self.wal_dir.path().to_path_buf()
    }

    /// Connects a development client that accepts the self-signed cert.
    async fn connect(&self) -> QuicMQClient {
        let config = ClientConfig::new(self.addr).danger_accept_any_certificate();
        QuicMQClient::connect(config)
            .await
            .expect("client connects")
    }

    /// Shuts this broker down and starts a fresh one over the same WAL
    /// directory, simulating a process restart. Returns the new broker.
    async fn restart(self) -> Self {
        let wal_dir = Arc::clone(&self.wal_dir);
        self.shutdown().await;
        Self::start_in(wal_dir, |c| c).await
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
    let broker = TestBroker::start().await;
    let _client = broker.connect().await;
    broker.shutdown().await;
}

#[tokio::test]
async fn client_can_publish_message() {
    let broker = TestBroker::start().await;
    let client = broker.connect().await;
    client
        .publish(topic("orders"), Bytes::from_static(b"hi"))
        .await
        .expect("publish queues");
    broker.shutdown().await;
}

#[tokio::test]
async fn client_receives_message_after_subscribing() {
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    let broker = TestBroker::start().await;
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
    })
    .await;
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
    let broker = TestBroker::start().await;

    // A valid client connection; then we send malformed bytes over a fresh
    // stream by constructing the frame at the wire level.
    let raw = raw_subscribe_with_invalid_topic();
    let error = send_raw_and_read_error(broker.addr, raw).await;
    assert_eq!(error.code, quicmq_core::ErrorCode::TopicNameInvalid);
    broker.shutdown().await;
}

#[tokio::test]
async fn unknown_frame_type_returns_error_frame() {
    let broker = TestBroker::start().await;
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

// ──────────────────────────────────────────────────────────────────────────
// Phase 2: durability, replay, ACK, and per-topic streams.
// ──────────────────────────────────────────────────────────────────────────

use futures::StreamExt;
use quicmq_core::MessageId;

/// Reads every message persisted for `topic` under `wal_root`, in order.
async fn read_wal(wal_root: &std::path::Path, topic: &str) -> Vec<quicmq_core::Message> {
    let dir = wal_root.join(topic);
    let mut reader = quicmq_wal::WalReader::open(&dir)
        .await
        .expect("wal reader opens");
    let stream = reader
        .read_from(MessageId(0))
        .await
        .expect("wal stream constructed");
    futures::pin_mut!(stream);
    let mut out = Vec::new();
    while let Some(item) = stream.next().await {
        out.push(item.expect("wal entry reads cleanly"));
    }
    out
}

#[tokio::test]
async fn messages_are_written_to_wal_on_publish() {
    let broker = TestBroker::start().await;
    let client = broker.connect().await;

    client
        .publish(topic("orders"), Bytes::from_static(b"durable"))
        .await
        .expect("publish");
    // A flush round-trips a PING/PONG, proving the broker processed the publish
    // (and therefore its WAL append, which precedes fan-out) before we read.
    client.flush().await.expect("flush");

    let wal = read_wal(&broker.wal_path(), "orders").await;
    assert_eq!(wal.len(), 1);
    assert_eq!(wal[0].payload, Bytes::from_static(b"durable"));
    assert_eq!(wal[0].topic, topic("orders"));
    broker.shutdown().await;
}

#[tokio::test]
async fn subscriber_receives_message_on_dedicated_topic_stream() {
    // The high-level client transparently reads the dedicated uni stream, so a
    // successful delivery here exercises that path. The independence of those
    // streams is asserted separately in the next test at the raw QUIC level.
    let broker = TestBroker::start().await;
    let client = broker.connect().await;
    let mut sub = client.subscribe(topic("orders")).await.expect("subscribe");

    client
        .publish(topic("orders"), Bytes::from_static(b"on-its-own-stream"))
        .await
        .expect("publish");

    let message = next_within(&mut sub).await;
    assert_eq!(message.payload, Bytes::from_static(b"on-its-own-stream"));
    broker.shutdown().await;
}

#[tokio::test]
async fn two_topics_use_two_independent_streams() {
    // Drive the broker at the raw QUIC level so we can observe stream creation
    // directly: subscribing to two topics must cause the broker to open two
    // separate unidirectional streams, each carrying that topic's deliveries.
    let broker = TestBroker::start().await;
    let endpoint = raw_endpoint();
    let conn = endpoint
        .connect(broker.addr, "localhost")
        .expect("connect starts")
        .await
        .expect("handshake");
    let (mut control, _control_recv) = conn.open_bi().await.expect("open control");

    // Subscribe to two topics over the control stream.
    control
        .write_all(&encode_subscribe("alpha"))
        .await
        .expect("sub alpha");
    control
        .write_all(&encode_subscribe("beta"))
        .await
        .expect("sub beta");

    // A quinn uni stream is not observable to the peer until the opener writes
    // data, so publish to both topics first to make the broker write a DELIVER
    // on each dedicated stream.
    let publisher = broker.connect().await;
    publisher
        .publish(topic("alpha"), Bytes::from_static(b"a1"))
        .await
        .expect("publish alpha");
    publisher
        .publish(topic("beta"), Bytes::from_static(b"b1"))
        .await
        .expect("publish beta");

    // Accept the two dedicated delivery streams the broker opened.
    let stream_a = conn.accept_uni();
    let stream_b = conn.accept_uni();
    let (first, second) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(5), stream_a),
        tokio::time::timeout(Duration::from_secs(5), stream_b),
    );
    let mut recv_a = first.expect("first uni stream").expect("uni a");
    let mut recv_b = second.expect("second uni stream").expect("uni b");

    // They are distinct quinn streams with distinct ids.
    assert_ne!(
        recv_a.id(),
        recv_b.id(),
        "topics must use different streams"
    );

    // Each stream carries exactly one topic's deliveries; the topic field in the
    // DELIVER frame tells us which. The two must be different topics.
    let d_a = read_one_deliver(&mut recv_a).await;
    let d_b = read_one_deliver(&mut recv_b).await;
    let topics = [d_a.0.as_str().to_string(), d_b.0.as_str().to_string()];
    assert!(topics.contains(&"alpha".to_string()));
    assert!(topics.contains(&"beta".to_string()));
    assert_ne!(d_a.0, d_b.0, "each stream carries a single distinct topic");
    broker.shutdown().await;
}

#[tokio::test]
async fn client_can_request_replay_from_offset() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;

    // Publish three messages; ids 0,1,2 on this fresh broker.
    for body in [b"r0".as_slice(), b"r1", b"r2"] {
        publisher
            .publish(topic("orders"), Bytes::copy_from_slice(body))
            .await
            .expect("publish");
    }
    publisher.flush().await.expect("flush");

    // A later subscriber sees nothing live, then replays from the start.
    let consumer = broker.connect().await;
    let mut sub = consumer
        .subscribe(topic("orders"))
        .await
        .expect("subscribe");
    consumer
        .replay(topic("orders"), MessageId(0))
        .await
        .expect("replay");

    let mut bodies = Vec::new();
    for _ in 0..3 {
        bodies.push(next_within(&mut sub).await.payload);
    }
    assert_eq!(
        bodies,
        vec![
            Bytes::from_static(b"r0"),
            Bytes::from_static(b"r1"),
            Bytes::from_static(b"r2"),
        ]
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn replay_delivers_only_messages_at_or_after_offset() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    for body in [b"m0".as_slice(), b"m1", b"m2", b"m3"] {
        publisher
            .publish(topic("orders"), Bytes::copy_from_slice(body))
            .await
            .expect("publish");
    }
    publisher.flush().await.expect("flush");

    let consumer = broker.connect().await;
    let mut sub = consumer
        .subscribe(topic("orders"))
        .await
        .expect("subscribe");
    // Replay from id 2: only m2 and m3 should arrive.
    consumer
        .replay(topic("orders"), MessageId(2))
        .await
        .expect("replay");

    let first = next_within(&mut sub).await;
    let second = next_within(&mut sub).await;
    assert_eq!(first.id, MessageId(2));
    assert_eq!(first.payload, Bytes::from_static(b"m2"));
    assert_eq!(second.id, MessageId(3));
    assert_eq!(second.payload, Bytes::from_static(b"m3"));
    broker.shutdown().await;
}

#[tokio::test]
async fn ack_is_accepted_without_error() {
    let broker = TestBroker::start().await;
    let client = broker.connect().await;
    let mut sub = client.subscribe(topic("orders")).await.expect("subscribe");

    client
        .publish(topic("orders"), Bytes::from_static(b"ack-me"))
        .await
        .expect("publish");
    let message = next_within(&mut sub).await;

    // Acking a received message must not produce an error frame, and the broker
    // must keep serving (proven by a subsequent successful publish/deliver).
    client.ack(message.id).await.expect("ack queues");
    client
        .publish(topic("orders"), Bytes::from_static(b"after-ack"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"after-ack")
    );

    // No error should be pending.
    let err = tokio::time::timeout(Duration::from_millis(300), client.next_error()).await;
    assert!(err.is_err(), "ack must not produce an error frame");
    broker.shutdown().await;
}

#[tokio::test]
async fn broker_restarts_and_wal_data_survives() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    for body in [b"p0".as_slice(), b"p1", b"p2"] {
        publisher
            .publish(topic("orders"), Bytes::copy_from_slice(body))
            .await
            .expect("publish");
    }
    publisher.flush().await.expect("flush");
    drop(publisher);

    // Restart the broker over the same WAL directory.
    let broker = broker.restart().await;

    // A fresh client subscribes and replays from the start; the pre-restart
    // messages must come back.
    let consumer = broker.connect().await;
    let mut sub = consumer
        .subscribe(topic("orders"))
        .await
        .expect("subscribe");
    consumer
        .replay(topic("orders"), MessageId(0))
        .await
        .expect("replay");

    let mut bodies = Vec::new();
    for _ in 0..3 {
        bodies.push(next_within(&mut sub).await.payload);
    }
    assert_eq!(
        bodies,
        vec![
            Bytes::from_static(b"p0"),
            Bytes::from_static(b"p1"),
            Bytes::from_static(b"p2"),
        ]
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn broker_message_ids_continue_from_wal_after_restart() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;

    // Three messages get ids 0, 1, 2 on a fresh broker.
    for body in [b"a".as_slice(), b"b", b"c"] {
        publisher
            .publish(topic("orders"), Bytes::copy_from_slice(body))
            .await
            .expect("publish");
    }
    publisher.flush().await.expect("flush");
    drop(publisher);

    // Restart over the same WAL; the id sequence must resume past the highest
    // persisted id rather than resetting to 0.
    let broker = broker.restart().await;

    let consumer = broker.connect().await;
    let mut sub = consumer
        .subscribe(topic("orders"))
        .await
        .expect("subscribe");
    let publisher = broker.connect().await;
    publisher
        .publish(topic("orders"), Bytes::from_static(b"after-restart"))
        .await
        .expect("publish");

    let message = next_within(&mut sub).await;
    assert_eq!(
        message.id,
        quicmq_core::MessageId(3),
        "id must continue from the WAL, not reset to 0"
    );
    assert_eq!(message.payload, Bytes::from_static(b"after-restart"));
    broker.shutdown().await;
}

#[tokio::test]
async fn slow_subscriber_on_topic_a_does_not_delay_subscriber_on_topic_b() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;

    // A consumer subscribed to A but which never reads it (slow/stalled), and a
    // separate consumer on B which must still receive promptly.
    let slow = broker.connect().await;
    let _slow_sub_a = slow.subscribe(topic("a")).await.expect("sub a");

    let fast = broker.connect().await;
    let mut fast_sub_b = fast.subscribe(topic("b")).await.expect("sub b");

    // Flood topic A; the slow consumer never calls next(), so A's stream backs
    // up. Because each topic has its own stream, B is unaffected.
    for i in 0..50u32 {
        publisher
            .publish(topic("a"), Bytes::copy_from_slice(&i.to_be_bytes()))
            .await
            .expect("publish a");
    }
    publisher
        .publish(topic("b"), Bytes::from_static(b"b-message"))
        .await
        .expect("publish b");

    // The B subscriber receives without waiting on A to drain.
    let received = next_within(&mut fast_sub_b).await;
    assert_eq!(received.payload, Bytes::from_static(b"b-message"));
    assert_eq!(received.topic, topic("b"));
    broker.shutdown().await;
}

// ──────────────────────────────────────────────────────────────────────────
// Phase 5: content types and message priority.
// ──────────────────────────────────────────────────────────────────────────

use quicmq_client::{MessageContentType, MessagePriority};

// Strict cross-priority ordering (Critical before High before Normal before Low
// when several are simultaneously queued) is a property of the per-subscriber
// forwarder's biased drain. It is tested deterministically as a unit test of
// that forwarder in `connection.rs`, where the four channels can be pre-loaded
// before the drain runs — an end-to-end test cannot force that simultaneity
// without racing the eager forwarder. These integration tests cover the
// observable end-to-end properties: same-priority FIFO order, and that priority
// and content type survive the broker, the WAL, and a restart.

#[tokio::test]
async fn same_priority_messages_delivered_in_arrival_order() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    let consumer = broker.connect().await;
    let mut sub = consumer.subscribe(topic("t")).await.expect("subscribe");

    publisher
        .publish_typed(
            topic("t"),
            Bytes::from_static(b"prime"),
            MessageContentType::Raw,
            MessagePriority::Normal,
        )
        .await
        .expect("prime");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"prime")
    );

    // Ten Normal messages: same priority means strict arrival (FIFO) order.
    for i in 0..10u32 {
        publisher
            .publish_typed(
                topic("t"),
                Bytes::copy_from_slice(&i.to_be_bytes()),
                MessageContentType::Raw,
                MessagePriority::Normal,
            )
            .await
            .expect("publish");
    }
    for i in 0..10u32 {
        let msg = next_within(&mut sub).await;
        assert_eq!(msg.payload, Bytes::copy_from_slice(&i.to_be_bytes()));
    }
    broker.shutdown().await;
}

#[tokio::test]
async fn priority_survives_wal_and_replay() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    publisher
        .publish_typed(
            topic("orders"),
            Bytes::from_static(b"crit"),
            MessageContentType::Raw,
            MessagePriority::Critical,
        )
        .await
        .expect("publish");
    publisher.flush().await.expect("flush");

    let consumer = broker.connect().await;
    let mut sub = consumer
        .subscribe(topic("orders"))
        .await
        .expect("subscribe");
    consumer
        .replay(topic("orders"), MessageId(0))
        .await
        .expect("replay");

    let msg = next_within(&mut sub).await;
    assert_eq!(msg.payload, Bytes::from_static(b"crit"));
    assert_eq!(msg.priority, MessagePriority::Critical);
    broker.shutdown().await;
}

#[tokio::test]
async fn content_type_preserved_through_broker() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    let consumer = broker.connect().await;
    let mut sub = consumer.subscribe(topic("t")).await.expect("subscribe");

    publisher
        .publish_typed(
            topic("t"),
            Bytes::from_static(b"\x01\x02"),
            MessageContentType::Cbor,
            MessagePriority::Normal,
        )
        .await
        .expect("publish");

    let msg = next_within(&mut sub).await;
    assert_eq!(msg.content_type, MessageContentType::Cbor);
    assert_eq!(msg.payload, Bytes::from_static(b"\x01\x02"));
    broker.shutdown().await;
}

#[tokio::test]
async fn content_type_in_wal_survives_restart() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    publisher
        .publish_typed(
            topic("orders"),
            Bytes::from_static(b"avro-bytes"),
            MessageContentType::Avro,
            MessagePriority::High,
        )
        .await
        .expect("publish");
    publisher.flush().await.expect("flush");
    drop(publisher);

    let broker = broker.restart().await;
    let consumer = broker.connect().await;
    let mut sub = consumer
        .subscribe(topic("orders"))
        .await
        .expect("subscribe");
    consumer
        .replay(topic("orders"), MessageId(0))
        .await
        .expect("replay");

    let msg = next_within(&mut sub).await;
    assert_eq!(msg.content_type, MessageContentType::Avro);
    assert_eq!(msg.priority, MessagePriority::High);
    assert_eq!(msg.payload, Bytes::from_static(b"avro-bytes"));
    broker.shutdown().await;
}

// ── Step 7: client API ────────────────────────────────────────────────────

#[tokio::test]
async fn client_publish_typed_sends_correct_content_type() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    let consumer = broker.connect().await;
    let mut sub = consumer.subscribe(topic("t")).await.expect("subscribe");

    publisher
        .publish_typed(
            topic("t"),
            Bytes::from_static(b"x"),
            MessageContentType::Protobuf,
            MessagePriority::Normal,
        )
        .await
        .expect("publish");
    let msg = next_within(&mut sub).await;
    assert_eq!(msg.content_type, MessageContentType::Protobuf);
    broker.shutdown().await;
}

#[tokio::test]
async fn client_publish_json_sets_json_content_type() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    let consumer = broker.connect().await;
    let mut sub = consumer.subscribe(topic("t")).await.expect("subscribe");

    let value = serde_json::json!({ "temp": 23.4 });
    publisher
        .publish_json(topic("t"), &value, MessagePriority::Normal)
        .await
        .expect("publish json");
    let msg = next_within(&mut sub).await;
    assert_eq!(msg.content_type, MessageContentType::Json);
    let decoded: serde_json::Value = serde_json::from_slice(&msg.payload).expect("valid json");
    assert_eq!(decoded, value);
    broker.shutdown().await;
}

#[tokio::test]
async fn client_subscriber_receives_content_type() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    let consumer = broker.connect().await;
    let mut sub = consumer.subscribe(topic("t")).await.expect("subscribe");

    publisher
        .publish_typed(
            topic("t"),
            Bytes::from_static(b"can"),
            MessageContentType::CanFrame,
            MessagePriority::Normal,
        )
        .await
        .expect("publish");
    let msg = next_within(&mut sub).await;
    assert_eq!(msg.content_type, MessageContentType::CanFrame);
    broker.shutdown().await;
}

#[tokio::test]
async fn client_subscriber_receives_priority() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    let consumer = broker.connect().await;
    let mut sub = consumer.subscribe(topic("t")).await.expect("subscribe");

    publisher
        .publish_typed(
            topic("t"),
            Bytes::from_static(b"hi"),
            MessageContentType::Raw,
            MessagePriority::High,
        )
        .await
        .expect("publish");
    let msg = next_within(&mut sub).await;
    assert_eq!(msg.priority, MessagePriority::High);
    broker.shutdown().await;
}

#[tokio::test]
async fn client_publish_default_is_raw_normal() {
    let broker = TestBroker::start().await;
    let publisher = broker.connect().await;
    let consumer = broker.connect().await;
    let mut sub = consumer.subscribe(topic("t")).await.expect("subscribe");

    // The plain `publish` must default to Raw content and Normal priority.
    publisher
        .publish(topic("t"), Bytes::from_static(b"x"))
        .await
        .expect("publish");
    let msg = next_within(&mut sub).await;
    assert_eq!(msg.content_type, MessageContentType::Raw);
    assert_eq!(msg.priority, MessagePriority::Normal);
    broker.shutdown().await;
}

/// Encodes a SUBSCRIBE frame for `topic` at the wire level.
fn encode_subscribe(topic: &str) -> Vec<u8> {
    let bytes = topic.as_bytes();
    let mut payload = Vec::new();
    payload.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    payload.extend_from_slice(bytes);

    let mut frame = Vec::new();
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.push(0x01); // SUBSCRIBE
    frame.extend_from_slice(&payload);
    frame
}

/// Reads one DELIVER frame from a raw recv stream, returning its topic and
/// payload.
async fn read_one_deliver(recv: &mut quinn::RecvStream) -> (TopicName, Bytes) {
    let mut header = [0u8; 5];
    tokio::time::timeout(Duration::from_secs(5), recv.read_exact(&mut header))
        .await
        .expect("header arrives")
        .expect("read header");
    let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    assert_eq!(header[4], 0x03, "expected DELIVER frame");
    let mut payload = vec![0u8; len];
    recv.read_exact(&mut payload).await.expect("read payload");

    // DELIVER payload (protocol v2):
    // [u64 msg_id][u16 topic_len][topic][u8 content_type][u8 priority][body]
    let topic_len = u16::from_be_bytes([payload[8], payload[9]]) as usize;
    let topic_str = std::str::from_utf8(&payload[10..10 + topic_len]).expect("utf8 topic");
    let topic = TopicName::new(topic_str).expect("valid topic");
    // Skip the content_type and priority bytes that precede the body.
    let body = Bytes::copy_from_slice(&payload[10 + topic_len + 2..]);
    (topic, body)
}
