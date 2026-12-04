//! The broker's WebSocket listener, driven at the wire level.
//!
//! These tests speak the frame protocol over a raw WebSocket (no quicmq
//! client), to pin down the transport contract: binary messages carry whole
//! frames, several frames may share one message, text messages are rejected
//! without dropping the connection, and the broker multiplexes control replies
//! and deliveries onto the one socket.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::{SinkExt, StreamExt};
use quicmq_broker::{Broker, BrokerConfig, WebSocketConfig};
use quicmq_client::{ClientConfig, QuicMQClient};
use quicmq_core::codec::{decode_frame_from, encode_frame, MAX_FRAME_PAYLOAD};
use quicmq_core::{ContentType, ErrorCode, Frame, Priority, TopicName};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tokio_util::sync::CancellationToken;

type RawIo = tokio_util::either::Either<tokio_rustls::client::TlsStream<TcpStream>, TcpStream>;

struct TestBroker {
    quic_addr: SocketAddr,
    ws_addr: SocketAddr,
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
    _wal_dir: tempfile::TempDir,
}

impl TestBroker {
    async fn start(ws: fn(SocketAddr) -> WebSocketConfig) -> Self {
        let wal_dir = tempfile::tempdir().expect("temp wal dir");
        let any: SocketAddr = "127.0.0.1:0".parse().expect("addr");
        let mut config = BrokerConfig::new(any);
        config.wal_dir = wal_dir.path().to_path_buf();
        config.websocket = Some(ws(any));
        let broker = Broker::bind(config).await.expect("broker binds");
        let quic_addr = broker.local_addr().expect("quic addr");
        let ws_addr = broker
            .local_websocket_addr()
            .expect("ws addr")
            .expect("ws listener configured");
        let shutdown = broker.shutdown_token();
        let handle = tokio::spawn(async move { broker.run().await.expect("broker runs") });
        Self {
            quic_addr,
            ws_addr,
            shutdown,
            handle,
            _wal_dir: wal_dir,
        }
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        self.handle.await.expect("broker task joins");
    }
}

fn topic(name: &str) -> TopicName {
    TopicName::new(name).expect("valid topic")
}

/// Opens a raw `ws://` connection.
async fn connect_plain(addr: SocketAddr) -> WebSocketStream<RawIo> {
    let tcp = TcpStream::connect(addr).await.expect("tcp connect");
    let (ws, _) = tokio_tungstenite::client_async(
        format!("ws://{addr}/"),
        tokio_util::either::Either::Right(tcp),
    )
    .await
    .expect("ws handshake");
    ws
}

/// Opens a raw `wss://` connection that accepts the broker's self-signed cert.
async fn connect_tls(addr: SocketAddr) -> WebSocketStream<RawIo> {
    let mut crypto = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAny))
        .with_no_client_auth();
    crypto.alpn_protocols = vec![b"http/1.1".to_vec()];
    let connector = tokio_rustls::TlsConnector::from(Arc::new(crypto));
    let tcp = TcpStream::connect(addr).await.expect("tcp connect");
    let name = rustls::pki_types::ServerName::try_from("localhost").expect("server name");
    let tls = connector.connect(name, tcp).await.expect("tls handshake");
    let (ws, _) = tokio_tungstenite::client_async(
        format!("wss://localhost:{}/", addr.port()),
        tokio_util::either::Either::Left(tls),
    )
    .await
    .expect("ws handshake");
    ws
}

async fn send(ws: &mut WebSocketStream<RawIo>, frames: &[Frame]) {
    let mut buf = BytesMut::new();
    for frame in frames {
        buf.extend_from_slice(&encode_frame(frame));
    }
    ws.send(Message::Binary(buf.freeze())).await.expect("send");
}

/// Reads the next protocol frame, skipping WebSocket control messages.
async fn next_frame(ws: &mut WebSocketStream<RawIo>) -> Frame {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("message before deadline")
            .expect("stream open")
            .expect("message ok");
        match msg {
            Message::Binary(mut data) => {
                let frame = decode_frame_from(&mut data, MAX_FRAME_PAYLOAD).expect("frame decodes");
                assert!(
                    data.is_empty(),
                    "broker sends exactly one frame per message"
                );
                return frame;
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("unexpected message: {other:?}"),
        }
    }
}

fn publish(t: &str, body: &'static [u8]) -> Frame {
    Frame::Publish {
        topic: topic(t),
        content_type: ContentType::Raw,
        priority: Priority::Normal,
        payload: Bytes::from_static(body),
    }
}

#[tokio::test]
async fn plain_ws_subscribe_then_publish_delivers_on_the_same_socket() {
    let broker = TestBroker::start(WebSocketConfig::plain).await;
    let mut ws = connect_plain(broker.ws_addr).await;

    send(&mut ws, &[Frame::Subscribe { topic: topic("t") }]).await;
    send(&mut ws, &[publish("t", b"hello")]).await;

    match next_frame(&mut ws).await {
        Frame::Deliver {
            topic: t, payload, ..
        } => {
            assert_eq!(t, topic("t"));
            assert_eq!(payload, Bytes::from_static(b"hello"));
        }
        other => panic!("expected DELIVER, got {other:?}"),
    }
    broker.shutdown().await;
}

#[tokio::test]
async fn several_frames_in_one_message_are_all_processed() {
    let broker = TestBroker::start(WebSocketConfig::plain).await;
    let mut ws = connect_plain(broker.ws_addr).await;

    send(
        &mut ws,
        &[
            Frame::Subscribe {
                topic: topic("multi"),
            },
            publish("multi", b"one"),
            publish("multi", b"two"),
        ],
    )
    .await;

    for expected in [b"one".as_slice(), b"two"] {
        match next_frame(&mut ws).await {
            Frame::Deliver { payload, .. } => assert_eq!(payload, Bytes::copy_from_slice(expected)),
            other => panic!("expected DELIVER, got {other:?}"),
        }
    }
    broker.shutdown().await;
}

#[tokio::test]
async fn wss_uses_the_broker_certificate_and_answers_ping() {
    let broker = TestBroker::start(WebSocketConfig::new).await;
    let mut ws = connect_tls(broker.ws_addr).await;
    send(&mut ws, &[Frame::Ping]).await;
    assert_eq!(next_frame(&mut ws).await, Frame::Pong);
    broker.shutdown().await;
}

#[tokio::test]
async fn plain_tcp_against_a_wss_listener_never_upgrades() {
    let broker = TestBroker::start(WebSocketConfig::new).await;
    let tcp = TcpStream::connect(broker.ws_addr)
        .await
        .expect("tcp connect");
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        tokio_tungstenite::client_async(
            format!("ws://{}/", broker.ws_addr),
            tokio_util::either::Either::<tokio_rustls::client::TlsStream<TcpStream>, _>::Right(tcp),
        ),
    )
    .await
    .expect("handshake resolves");
    assert!(
        result.is_err(),
        "a TLS listener must not accept plain WebSocket"
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn text_message_is_rejected_without_closing_the_connection() {
    let broker = TestBroker::start(WebSocketConfig::plain).await;
    let mut ws = connect_plain(broker.ws_addr).await;

    ws.send(Message::text("SUBSCRIBE t"))
        .await
        .expect("send text");
    match next_frame(&mut ws).await {
        Frame::Error { code, .. } => assert_eq!(code, ErrorCode::MalformedFrame),
        other => panic!("expected ERROR, got {other:?}"),
    }

    // Still serving.
    send(&mut ws, &[Frame::Ping]).await;
    assert_eq!(next_frame(&mut ws).await, Frame::Pong);
    broker.shutdown().await;
}

#[tokio::test]
async fn truncated_frame_in_a_message_is_rejected_and_the_next_message_still_works() {
    let broker = TestBroker::start(WebSocketConfig::plain).await;
    let mut ws = connect_plain(broker.ws_addr).await;

    let encoded = encode_frame(&Frame::Subscribe {
        topic: topic("abc"),
    });
    ws.send(Message::Binary(encoded.slice(..encoded.len() - 1)))
        .await
        .expect("send");
    match next_frame(&mut ws).await {
        Frame::Error { code, .. } => assert_eq!(code, ErrorCode::MalformedFrame),
        other => panic!("expected ERROR, got {other:?}"),
    }

    send(&mut ws, &[Frame::Ping]).await;
    assert_eq!(next_frame(&mut ws).await, Frame::Pong);
    broker.shutdown().await;
}

#[tokio::test]
async fn quic_publish_reaches_websocket_subscriber() {
    let broker = TestBroker::start(WebSocketConfig::plain).await;
    let mut ws = connect_plain(broker.ws_addr).await;
    send(&mut ws, &[Frame::Subscribe { topic: topic("x") }]).await;
    // A PING/PONG proves the SUBSCRIBE was processed before the publish below.
    send(&mut ws, &[Frame::Ping]).await;
    assert_eq!(next_frame(&mut ws).await, Frame::Pong);

    let quic =
        QuicMQClient::connect(ClientConfig::new(broker.quic_addr).danger_accept_any_certificate())
            .await
            .expect("quic client connects");
    quic.publish(topic("x"), Bytes::from_static(b"over-quic"))
        .await
        .expect("publish");

    match next_frame(&mut ws).await {
        Frame::Deliver { payload, .. } => assert_eq!(payload, Bytes::from_static(b"over-quic")),
        other => panic!("expected DELIVER, got {other:?}"),
    }
    broker.shutdown().await;
}

#[tokio::test]
async fn broker_shutdown_closes_websocket_connections() {
    let broker = TestBroker::start(WebSocketConfig::plain).await;
    let mut ws = connect_plain(broker.ws_addr).await;
    send(&mut ws, &[Frame::Ping]).await;
    assert_eq!(next_frame(&mut ws).await, Frame::Pong);

    broker.shutdown().await;

    // Whatever arrives (an ERROR frame, a close message), the stream must end
    // promptly rather than hang.
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "websocket must close on broker shutdown");
}

#[tokio::test]
async fn idle_client_is_disconnected_after_the_idle_timeout() {
    fn short_idle(addr: SocketAddr) -> WebSocketConfig {
        let mut config = WebSocketConfig::plain(addr);
        // Ping far less often than the idle timeout, so no ping/pong exchange
        // happens in time; the raw client sends nothing, so the broker sees
        // no inbound traffic at all and must give up on it.
        config.ping_interval = Duration::from_secs(60);
        config.idle_timeout = Duration::from_millis(300);
        config
    }
    let broker = TestBroker::start(short_idle).await;
    let mut ws = connect_plain(broker.ws_addr).await;

    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    })
    .await;
    assert!(
        ended.is_ok(),
        "an idle websocket must be closed by the broker"
    );
    broker.shutdown().await;
}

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
            rustls::SignatureScheme::RSA_PSS_SHA256,
        ]
    }
}
