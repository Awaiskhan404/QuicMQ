//! Shared harness for the integration tests that exercise both transports.
//!
//! Every broker started here serves QUIC *and* a `wss://` WebSocket listener,
//! and [`Wire`] picks which one a client uses, so a test body written once runs
//! over both via [`both_transports!`].

// Each test binary uses a different subset of these helpers.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use quicmq_broker::{Broker, BrokerConfig, WebSocketConfig};
use quicmq_client::{ClientConfig, QuicMQClient, Subscriber, Transport};
use quicmq_core::{Message, TopicName};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Which broker listener a client connects to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wire {
    Quic,
    WebSocket,
}

/// A broker on random ports with both listeners, plus shutdown control.
pub struct TestBroker {
    pub quic_addr: SocketAddr,
    pub ws_addr: SocketAddr,
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
    wal_dir: Arc<tempfile::TempDir>,
}

impl TestBroker {
    /// Starts a broker with default settings.
    pub async fn start() -> Self {
        Self::start_with(|c| c, |b| b).await
    }

    /// Starts a broker, letting the caller adjust the config before binding
    /// and the bound broker (for example to install extensions) before it
    /// runs.
    pub async fn start_with(
        adjust_config: impl FnOnce(BrokerConfig) -> BrokerConfig,
        adjust_broker: impl FnOnce(Broker) -> Broker,
    ) -> Self {
        let wal_dir = Arc::new(tempfile::tempdir().expect("temp wal dir"));
        let any: SocketAddr = "127.0.0.1:0".parse().expect("addr");
        let mut config = BrokerConfig::new(any);
        config.wal_dir = wal_dir.path().to_path_buf();
        config.websocket = Some(WebSocketConfig::new(any));
        let config = adjust_config(config);

        let broker = Broker::bind(config).await.expect("broker binds");
        let quic_addr = broker.local_addr().expect("quic addr");
        let ws_addr = broker
            .local_websocket_addr()
            .expect("ws addr")
            .expect("ws listener configured");
        let shutdown = broker.shutdown_token();
        let broker = adjust_broker(broker);
        let handle = tokio::spawn(async move { broker.run().await.expect("broker runs") });
        Self {
            quic_addr,
            ws_addr,
            shutdown,
            handle,
            wal_dir,
        }
    }

    /// The root WAL directory this broker writes to.
    pub fn wal_path(&self) -> std::path::PathBuf {
        self.wal_dir.path().to_path_buf()
    }

    /// A development client config for `wire` that accepts the self-signed
    /// certificate.
    pub fn client_config(&self, wire: Wire) -> ClientConfig {
        match wire {
            Wire::Quic => ClientConfig::new(self.quic_addr).danger_accept_any_certificate(),
            Wire::WebSocket => ClientConfig::new(self.ws_addr)
                .with_transport(Transport::websocket())
                .danger_accept_any_certificate(),
        }
    }

    /// Connects a development client over `wire`.
    pub async fn connect(&self, wire: Wire) -> QuicMQClient {
        QuicMQClient::connect(self.client_config(wire))
            .await
            .expect("client connects")
    }

    /// Signals shutdown and waits for `run` to return.
    pub async fn shutdown(self) {
        self.shutdown.cancel();
        self.handle.await.expect("broker task joins");
    }
}

pub fn topic(name: &str) -> TopicName {
    TopicName::new(name).expect("valid topic")
}

/// Waits up to a generous deadline for the next message, so a hung test fails
/// fast rather than hanging the suite. The deadline is a safety net, not timing.
pub async fn next_within(sub: &mut Subscriber) -> Message {
    tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("message arrives before deadline")
        .expect("message, not error")
}

/// Returns the next error code the broker reports within `within`, if any.
pub async fn error_within(
    client: &QuicMQClient,
    within: Duration,
) -> Option<quicmq_core::ErrorCode> {
    tokio::time::timeout(within, client.next_error())
        .await
        .ok()
        .flatten()
        .map(|report| report.code)
}

/// Polls `condition` until it holds or five seconds pass.
pub async fn eventually(mut condition: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if condition() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    condition()
}

/// Generates a `quic` and a `websocket` test that each run `$body(Wire)`.
#[macro_export]
macro_rules! both_transports {
    ($($name:ident => $body:ident;)+) => {
        $(
            mod $name {
                #[tokio::test]
                async fn quic() {
                    super::$body(super::common::Wire::Quic).await
                }

                #[tokio::test]
                async fn websocket() {
                    super::$body(super::common::Wire::WebSocket).await
                }
            }
        )+
    };
}

// ──────────────────────────────────────────────────────────────────────────
// Raw protocol connections, for driving the broker in ways the real client
// never would (wrong first frame, silence, duplicate AUTH, ...).
// ──────────────────────────────────────────────────────────────────────────

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use quicmq_core::codec::{decode_frame_from, encode_frame, read_frame, MAX_FRAME_PAYLOAD};
use quicmq_core::Frame;
use tokio_tungstenite::tungstenite::Message as WsMessage;

type RawWs = tokio_tungstenite::WebSocketStream<
    tokio_util::either::Either<
        tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
        tokio::net::TcpStream,
    >,
>;

/// A connection that speaks raw frames over either transport.
pub enum RawConn {
    Quic {
        connection: quinn::Connection,
        send: quinn::SendStream,
        recv: quinn::RecvStream,
        /// The first subscription's delivery stream, once accepted.
        delivery: Option<quinn::RecvStream>,
    },
    WebSocket(Box<RawWs>),
}

impl RawConn {
    /// Opens a raw connection to `broker` over `wire`. For QUIC the control
    /// stream is opened locally but is invisible to the broker until the
    /// first bytes are written.
    pub async fn connect(broker: &TestBroker, wire: Wire) -> Self {
        match wire {
            Wire::Quic => {
                let connection = raw_quic_endpoint()
                    .connect(broker.quic_addr, "localhost")
                    .expect("connect starts")
                    .await
                    .expect("quic handshake");
                let (send, recv) = connection.open_bi().await.expect("open control stream");
                RawConn::Quic {
                    connection,
                    send,
                    recv,
                    delivery: None,
                }
            }
            Wire::WebSocket => {
                let mut crypto = rustls::ClientConfig::builder()
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(AcceptAny))
                    .with_no_client_auth();
                crypto.alpn_protocols = vec![b"http/1.1".to_vec()];
                let connector = tokio_rustls::TlsConnector::from(Arc::new(crypto));
                let tcp = tokio::net::TcpStream::connect(broker.ws_addr)
                    .await
                    .expect("tcp connect");
                let name =
                    rustls::pki_types::ServerName::try_from("localhost").expect("server name");
                let tls = connector.connect(name, tcp).await.expect("tls handshake");
                let (ws, _) = tokio_tungstenite::client_async(
                    format!("wss://localhost:{}/", broker.ws_addr.port()),
                    tokio_util::either::Either::Left(tls),
                )
                .await
                .expect("ws handshake");
                RawConn::WebSocket(Box::new(ws))
            }
        }
    }

    /// Sends one frame.
    pub async fn send(&mut self, frame: &Frame) {
        self.send_bytes(encode_frame(frame)).await;
    }

    /// Sends raw bytes: on QUIC appended to the control stream, on WebSocket
    /// as one binary message.
    pub async fn send_bytes(&mut self, bytes: Bytes) {
        match self {
            RawConn::Quic { send, .. } => send.write_all(&bytes).await.expect("write"),
            RawConn::WebSocket(ws) => ws
                .send(WsMessage::Binary(bytes))
                .await
                .expect("send message"),
        }
    }

    /// Returns the next control frame from the broker, or `None` once the
    /// connection has ended. Fails the test if nothing happens for 5 seconds.
    pub async fn next_frame(&mut self) -> Option<Frame> {
        tokio::time::timeout(Duration::from_secs(5), self.next_frame_inner())
            .await
            .expect("broker responds before the deadline")
    }

    async fn next_frame_inner(&mut self) -> Option<Frame> {
        match self {
            RawConn::Quic { recv, .. } => read_frame(recv).await.ok(),
            RawConn::WebSocket(ws) => loop {
                match ws.next().await {
                    Some(Ok(WsMessage::Binary(mut data))) => {
                        return decode_frame_from(&mut data, MAX_FRAME_PAYLOAD).ok()
                    }
                    Some(Ok(WsMessage::Ping(_) | WsMessage::Pong(_))) => continue,
                    _ => return None,
                }
            },
        }
    }

    /// Returns the next `DELIVER` frame for this connection's (single)
    /// subscription: over QUIC from the subscription's own stream, over
    /// WebSocket from the shared socket (skipping other frames). `None` once
    /// the connection has ended.
    pub async fn next_delivery(&mut self) -> Option<Frame> {
        tokio::time::timeout(Duration::from_secs(5), async {
            match self {
                RawConn::Quic {
                    connection,
                    delivery,
                    ..
                } => {
                    if delivery.is_none() {
                        *delivery = Some(connection.accept_uni().await.ok()?);
                    }
                    let stream = delivery.as_mut()?;
                    read_frame(stream).await.ok()
                }
                RawConn::WebSocket(_) => loop {
                    match self.next_frame_inner().await {
                        Some(frame @ Frame::Deliver { .. }) => return Some(frame),
                        Some(_) => continue,
                        None => return None,
                    }
                },
            }
        })
        .await
        .expect("delivery before the deadline")
    }

    /// Returns the next frame of this connection's (single) subscription's
    /// delivery path, whatever its type: over QUIC from the subscription's own
    /// stream (`None` once that stream ends), over WebSocket the next frame on
    /// the shared socket.
    pub async fn next_stream_frame(&mut self) -> Option<Frame> {
        self.next_stream_frame_within(Duration::from_secs(5))
            .await
            .expect("frame before the deadline")
    }

    /// Like [`next_stream_frame`](Self::next_stream_frame), but `Err` (not a
    /// test failure) when nothing arrives within `within`.
    pub async fn next_stream_frame_within(
        &mut self,
        within: Duration,
    ) -> Result<Option<Frame>, tokio::time::error::Elapsed> {
        tokio::time::timeout(within, async {
            match self {
                RawConn::Quic {
                    connection,
                    delivery,
                    ..
                } => {
                    if delivery.is_none() {
                        *delivery = Some(connection.accept_uni().await.ok()?);
                    }
                    let stream = delivery.as_mut()?;
                    read_frame(stream).await.ok()
                }
                RawConn::WebSocket(_) => self.next_frame_inner().await,
            }
        })
        .await
    }

    /// Waits until the broker has closed the connection, skipping any frames.
    /// Fails the test if it is still open after 5 seconds.
    pub async fn expect_closed(&mut self) {
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            match self {
                RawConn::Quic { connection, .. } => {
                    connection.closed().await;
                }
                RawConn::WebSocket(_) => while self.next_frame_inner().await.is_some() {},
            }
        })
        .await;
        assert!(closed.is_ok(), "broker must close the connection");
    }

    /// For QUIC, the application close code the broker closed with, if any.
    pub fn quic_close_code(&self) -> Option<u64> {
        match self {
            RawConn::Quic { connection, .. } => match connection.close_reason() {
                Some(quinn::ConnectionError::ApplicationClosed(close)) => {
                    Some(close.error_code.into_inner())
                }
                _ => None,
            },
            RawConn::WebSocket(_) => None,
        }
    }
}

/// Builds a quinn client endpoint that accepts any server certificate.
pub fn raw_quic_endpoint() -> quinn::Endpoint {
    use quinn::crypto::rustls::QuicClientConfig;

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

/// A certificate verifier that accepts anything (test-only).
#[derive(Debug)]
pub struct AcceptAny;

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

/// Reads every message persisted for `topic` under `wal_root`, in order;
/// empty when the topic has no WAL directory at all.
pub async fn wal_entries(wal_root: &std::path::Path, topic: &str) -> Vec<Message> {
    let dir = wal_root.join(topic);
    if !dir.exists() {
        return Vec::new();
    }
    let mut reader = quicmq_wal::WalReader::open(&dir)
        .await
        .expect("wal reader opens");
    let stream = reader
        .read_from(quicmq_core::MessageId(0))
        .await
        .expect("wal stream");
    futures::pin_mut!(stream);
    let mut out = Vec::new();
    while let Some(item) = stream.next().await {
        out.push(item.expect("wal entry reads cleanly"));
    }
    out
}
