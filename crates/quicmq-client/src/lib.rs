#![deny(clippy::all)]
//! Async Rust client for quicmq.
//!
//! Connect with [`QuicMQClient::connect`], then [`publish`](QuicMQClient::publish)
//! payloads and [`subscribe`](QuicMQClient::subscribe) to topics.
//!
//! Traffic is split across streams. A single **control** bidirectional stream
//! carries everything the client sends — `SUBSCRIBE`, `PUBLISH`, `ACK`,
//! `REPLAY`, `PING` — plus the broker's `ERROR` and `PONG` replies. Message
//! `DELIVER` frames arrive on **per-topic unidirectional streams** the broker
//! opens, one per subscription, so a slow consumer on one topic never blocks
//! delivery on another. Internal tasks own each stream: a writer for the
//! control send half, a reader for the control recv half, and an accept loop
//! that spawns a reader per incoming delivery stream. All readers demultiplex
//! `DELIVER` frames to the matching [`Subscriber`] by topic.
//!
//! Liveness on an otherwise idle connection is handled at the QUIC transport
//! layer (the broker enables keepalives well within its idle timeout), and the
//! client answers any application-level `PING` from the broker with a `PONG`.
//! A proactive client-side `PING` timer is not needed for this and is Phase 3
//! scope.
//!
//! ## Transports
//!
//! The same API runs over QUIC (the default) or WebSocket, selected with
//! [`ClientConfig::with_transport`]. Over WebSocket every frame shares the one
//! socket: a single reader task demultiplexes control replies and `DELIVER`s,
//! and the broker's WebSocket pings keep the connection alive. An application
//! that cannot reach the broker over QUIC (for example on a network that blocks
//! UDP) can fall back with [`QuicMQClient::connect_with_fallback`].

mod config;
mod error;
mod websocket;

pub use config::{
    ClientConfig, Transport, WebSocketOptions, DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_WEBSOCKET_IDLE_TIMEOUT,
};
pub use error::ClientError;

// Re-export the protocol enums so callers can set content type and priority
// without depending on quicmq-core directly.
pub use quicmq_core::{ContentType as MessageContentType, Priority as MessagePriority};

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt;
use quicmq_core::codec::{read_frame, write_frame};
use quicmq_core::{ContentType, Frame, Message, MessageId, Priority, ProtocolError, TopicName};
use tokio::sync::{mpsc, Mutex, Notify};
use tracing::{debug, warn};

/// Capacity of each subscriber's delivery channel.
const SUBSCRIBER_CAPACITY: usize = 256;

/// Capacity of the outbound frame channel feeding the writer task.
const OUTBOUND_CAPACITY: usize = 256;

/// Routing table from topic to the sender half of each active subscription.
///
/// Shared between the public client (which inserts on `subscribe`) and the
/// reader task (which looks up the topic of each incoming `DELIVER`). A
/// `tokio::sync::Mutex` is adequate: contention is low and held only for the
/// brief insert/lookup, never across an await that matters.
type Routes = Arc<Mutex<HashMap<TopicName, mpsc::Sender<Message>>>>;

/// The live transport under a client.
enum Link {
    /// A QUIC connection; closing it ends every stream and task.
    Quic(quinn::Connection),
    /// A WebSocket; notifying `close` makes the writer send a close frame.
    WebSocket { close: Arc<Notify> },
}

/// A connected quicmq client.
///
/// Cheaply describes one live QUIC or WebSocket connection. Dropping the
/// client closes the connection and ends the background reader and writer
/// tasks.
pub struct QuicMQClient {
    link: Link,
    outbound: mpsc::Sender<Frame>,
    routes: Routes,
    /// Receives `ERROR` frames the broker sends. Behind a `Mutex` because
    /// `next_error` takes `&self` but a receiver requires `&mut` to poll.
    error_rx: Mutex<mpsc::Receiver<ProtocolErrorReport>>,
    /// Notified by the reader task each time a `PONG` arrives, so [`flush`]
    /// (Self::flush) can await the broker's acknowledgement of a `PING`.
    pong: Arc<Notify>,
    /// Becomes `true` once the reader task sees the connection end, so a
    /// pending [`flush`](Self::flush) fails instead of waiting forever.
    closed: tokio::sync::watch::Receiver<bool>,
    /// Held so the background tasks are aborted when the client is dropped.
    /// The writer is kept separately so a WebSocket close can still be sent.
    tasks: Vec<tokio::task::JoinHandle<()>>,
    writer: tokio::task::JoinHandle<()>,
    /// The principal the broker bound this connection to, when the client
    /// authenticated.
    principal_id: Option<String>,
}

/// The shared channels every transport's reader and writer tasks are wired to.
struct Plumbing {
    routes: Routes,
    out_tx: mpsc::Sender<Frame>,
    out_rx: mpsc::Receiver<Frame>,
    err_tx: mpsc::Sender<ProtocolErrorReport>,
    err_rx: mpsc::Receiver<ProtocolErrorReport>,
    pong: Arc<Notify>,
    closed_tx: Arc<tokio::sync::watch::Sender<bool>>,
    closed_rx: tokio::sync::watch::Receiver<bool>,
}

impl Plumbing {
    fn new() -> Self {
        let (out_tx, out_rx) = mpsc::channel::<Frame>(OUTBOUND_CAPACITY);
        let (err_tx, err_rx) = mpsc::channel::<ProtocolErrorReport>(OUTBOUND_CAPACITY);
        let (closed_tx, closed_rx) = tokio::sync::watch::channel(false);
        Self {
            routes: Arc::new(Mutex::new(HashMap::new())),
            out_tx,
            out_rx,
            err_tx,
            err_rx,
            pong: Arc::new(Notify::new()),
            closed_tx: Arc::new(closed_tx),
            closed_rx,
        }
    }

    /// The handles a reader task needs to dispatch inbound frames.
    fn inbound(&self) -> Inbound {
        Inbound {
            routes: Arc::clone(&self.routes),
            err_tx: self.err_tx.clone(),
            pong: Arc::clone(&self.pong),
            out_tx: self.out_tx.clone(),
            closed: Arc::clone(&self.closed_tx),
        }
    }
}

impl QuicMQClient {
    /// Connects to the broker described by `config`.
    ///
    /// Opens the connection over the configured transport, establishes the
    /// control channel, and starts the background reader and writer tasks.
    /// When the config carries an auth token
    /// ([`ClientConfig::with_auth_token`]), the token is sent first and this
    /// returns only after the broker accepts it. The whole operation is bounded
    /// by the config's connect timeout.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the endpoint cannot be built, the connection
    /// or handshake fails, or the stream cannot be opened;
    /// [`ClientError::AuthenticationFailed`] if the broker rejects the token;
    /// [`ClientError::Timeout`] if the connect timeout elapses.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn run() -> Result<(), quicmq_client::ClientError> {
    /// use quicmq_client::{ClientConfig, QuicMQClient};
    ///
    /// let addr = "127.0.0.1:4242".parse().expect("valid addr");
    /// let config = ClientConfig::new(addr).danger_accept_any_certificate();
    /// let client = QuicMQClient::connect(config).await?;
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        let timeout = config.connect_timeout();
        tokio::time::timeout(timeout, Self::connect_inner(config))
            .await
            .map_err(|_| ClientError::Timeout("connect"))?
    }

    /// Tries each configuration in order and returns the first client that
    /// connects.
    ///
    /// Intended for transport fallback: list a QUIC configuration first and a
    /// WebSocket one after it, so networks that block UDP still connect. Every
    /// configuration gets its own connect timeout. A
    /// [`ClientError::AuthenticationFailed`] stops the search immediately —
    /// the broker rejected the credentials, which another transport would not
    /// change.
    ///
    /// # Errors
    ///
    /// Returns the last configuration's error if none connects, or
    /// [`ClientError::Connect`] if `configs` is empty.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn run() -> Result<(), quicmq_client::ClientError> {
    /// use quicmq_client::{ClientConfig, QuicMQClient, Transport};
    ///
    /// let quic = ClientConfig::new("203.0.113.7:4242".parse().expect("addr"));
    /// let ws = ClientConfig::new("203.0.113.7:443".parse().expect("addr"))
    ///     .with_transport(Transport::websocket());
    /// let client = QuicMQClient::connect_with_fallback([quic, ws]).await?;
    /// # let _ = client;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect_with_fallback(
        configs: impl IntoIterator<Item = ClientConfig>,
    ) -> Result<Self, ClientError> {
        let mut last = ClientError::Connect("no client configurations given".to_string());
        for config in configs {
            match Self::connect(config).await {
                Ok(client) => return Ok(client),
                Err(e @ ClientError::AuthenticationFailed(_)) => return Err(e),
                Err(e) => {
                    debug!(error = %e, "connect attempt failed; trying next configuration");
                    last = e;
                }
            }
        }
        Err(last)
    }

    async fn connect_inner(config: ClientConfig) -> Result<Self, ClientError> {
        match config.transport().clone() {
            Transport::Quic => Self::connect_quic(config).await,
            Transport::WebSocket(options) => Self::connect_websocket(config, options).await,
        }
    }

    /// Connects over QUIC: one control stream, one stream per subscription.
    async fn connect_quic(config: ClientConfig) -> Result<Self, ClientError> {
        let endpoint = config.build_endpoint()?;
        let connecting = endpoint
            .connect(config.server_addr, config.server_name())
            .map_err(|e| ClientError::Connect(e.to_string()))?;
        let connection = connecting.await?;

        // A single bidi control stream carries every frame the client sends.
        let (mut send, mut recv) = connection.open_bi().await?;

        let principal_id = match config.auth_token() {
            Some(token) => {
                Some(quic_authenticate(&connection, &mut send, &mut recv, token.clone()).await?)
            }
            None => None,
        };

        let plumbing = Plumbing::new();
        let reader = tokio::spawn(control_reader_task(recv, plumbing.inbound()));
        // The broker opens one unidirectional stream per topic subscription and
        // sends that topic's DELIVER frames on it. Accept those streams and read
        // each in its own task so a slow consumer on one topic never blocks
        // delivery on another.
        let acceptor = tokio::spawn(acceptor_task(
            connection.clone(),
            Arc::clone(&plumbing.routes),
        ));
        let Plumbing {
            routes,
            out_tx,
            out_rx,
            err_rx,
            pong,
            closed_rx,
            ..
        } = plumbing;
        let writer = tokio::spawn(writer_task(send, out_rx));

        Ok(Self {
            link: Link::Quic(connection),
            outbound: out_tx,
            routes,
            error_rx: Mutex::new(err_rx),
            pong,
            closed: closed_rx,
            tasks: vec![reader, acceptor],
            writer,
            principal_id,
        })
    }

    /// Connects over WebSocket: every frame shares the one socket.
    async fn connect_websocket(
        config: ClientConfig,
        options: WebSocketOptions,
    ) -> Result<Self, ClientError> {
        let mut ws = websocket::connect(&config, &options).await?;
        let principal_id = match config.auth_token() {
            Some(token) => {
                Some(websocket::authenticate(&mut ws, token.clone(), options.idle_timeout).await?)
            }
            None => None,
        };
        let (sink, stream) = ws.split();

        let plumbing = Plumbing::new();
        let reader = tokio::spawn(websocket_reader_task(
            websocket::FrameReader::new(stream, options.idle_timeout),
            plumbing.inbound(),
        ));
        let Plumbing {
            routes,
            out_tx,
            out_rx,
            err_rx,
            pong,
            closed_rx,
            ..
        } = plumbing;
        let close = Arc::new(Notify::new());
        let writer = tokio::spawn(websocket::writer_task(sink, out_rx, Arc::clone(&close)));

        Ok(Self {
            link: Link::WebSocket { close },
            outbound: out_tx,
            routes,
            error_rx: Mutex::new(err_rx),
            pong,
            closed: closed_rx,
            tasks: vec![reader],
            writer,
            principal_id,
        })
    }

    /// Returns the id of the principal the broker bound this connection to,
    /// or `None` when the client connected without an auth token.
    pub fn principal_id(&self) -> Option<&str> {
        self.principal_id.as_deref()
    }

    /// Publishes `payload` to `topic` with the default content type
    /// ([`ContentType::Raw`]) and priority ([`Priority::Normal`]).
    ///
    /// Delivery is fire-and-forget from the client's perspective: this returns
    /// once the frame is queued for the writer task. If the broker rejects the
    /// publish (for example, an oversized payload) it replies with an `ERROR`
    /// frame, surfaced via [`next_error`](Self::next_error).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn run(client: quicmq_client::QuicMQClient) -> Result<(), quicmq_client::ClientError> {
    /// use bytes::Bytes;
    /// use quicmq_core::TopicName;
    ///
    /// let topic = TopicName::new("sensors.temp").expect("valid topic");
    /// client.publish(topic, Bytes::from_static(b"23.4")).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(
        name = "QuicMQClient::publish",
        skip(self, payload),
        fields(topic = %topic, payload_len = payload.len())
    )]
    pub async fn publish(&self, topic: TopicName, payload: Bytes) -> Result<(), ClientError> {
        self.publish_typed(topic, payload, ContentType::default(), Priority::default())
            .await
    }

    /// Publishes `payload` to `topic` with an explicit content type and priority.
    ///
    /// The broker stores and forwards `content_type` unchanged; subscribers
    /// inspect it to choose a deserializer. `priority` controls delivery order:
    /// within a topic, higher-priority messages are delivered first, and
    /// [`Priority::Critical`] is fsynced immediately rather than batched.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn run(client: quicmq_client::QuicMQClient) -> Result<(), quicmq_client::ClientError> {
    /// use bytes::Bytes;
    /// use quicmq_client::{MessageContentType, MessagePriority};
    /// use quicmq_core::TopicName;
    ///
    /// let topic = TopicName::new("vehicle.brake").expect("valid topic");
    /// client
    ///     .publish_typed(
    ///         topic,
    ///         Bytes::from_static(&[0xDE]),
    ///         MessageContentType::CanFrame,
    ///         MessagePriority::Critical,
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(
        name = "QuicMQClient::publish_typed",
        skip(self, payload),
        fields(topic = %topic, payload_len = payload.len(), %content_type, ?priority)
    )]
    pub async fn publish_typed(
        &self,
        topic: TopicName,
        payload: Bytes,
        content_type: ContentType,
        priority: Priority,
    ) -> Result<(), ClientError> {
        self.outbound
            .send(Frame::Publish {
                topic,
                content_type,
                priority,
                payload,
            })
            .await
            .map_err(|_| ClientError::ConnectionClosed)
    }

    /// Convenience: serializes `value` to JSON and publishes it with
    /// [`ContentType::Json`] and the given `priority`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Serialize`] if `value` cannot be serialized, or
    /// [`ClientError::ConnectionClosed`] if the connection has ended.
    pub async fn publish_json<T: serde::Serialize>(
        &self,
        topic: TopicName,
        value: &T,
        priority: Priority,
    ) -> Result<(), ClientError> {
        let bytes = serde_json::to_vec(value).map_err(|e| ClientError::Serialize(e.to_string()))?;
        self.publish_typed(topic, Bytes::from(bytes), ContentType::Json, priority)
            .await
    }

    /// Convenience: publishes already-encoded Protobuf `payload` with
    /// [`ContentType::Protobuf`] and the given `priority`.
    ///
    /// The client does not encode Protobuf itself — the caller supplies the
    /// serialized bytes — it only tags the content type for subscribers.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    pub async fn publish_protobuf(
        &self,
        topic: TopicName,
        payload: Bytes,
        priority: Priority,
    ) -> Result<(), ClientError> {
        self.publish_typed(topic, payload, ContentType::Protobuf, priority)
            .await
    }

    /// Subscribes to `topic` and returns a [`Subscriber`] that yields its
    /// messages.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    #[tracing::instrument(name = "QuicMQClient::subscribe", skip(self), fields(topic = %topic))]
    pub async fn subscribe(&self, topic: TopicName) -> Result<Subscriber, ClientError> {
        let (tx, rx) = mpsc::channel::<Message>(SUBSCRIBER_CAPACITY);
        self.routes.lock().await.insert(topic.clone(), tx);

        self.outbound
            .send(Frame::Subscribe {
                topic: topic.clone(),
            })
            .await
            .map_err(|_| ClientError::ConnectionClosed)?;

        Ok(Subscriber { topic, rx })
    }

    /// Acknowledges that the client has durably processed message `msg_id`.
    ///
    /// The broker records this as the subscriber's last-acked id. After a
    /// reconnect the client re-subscribes and calls [`replay`](Self::replay)
    /// with the id after its last ack to resume the stream.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    pub async fn ack(&self, msg_id: MessageId) -> Result<(), ClientError> {
        self.outbound
            .send(Frame::Ack { msg_id })
            .await
            .map_err(|_| ClientError::ConnectionClosed)
    }

    /// Requests replay of `topic`'s history from message id `from`, inclusive.
    ///
    /// The broker streams every persisted message on `topic` with id `>= from`
    /// on that topic's delivery stream; replayed messages reach the topic's
    /// [`Subscriber`] exactly like live ones. The client must already be
    /// subscribed to `topic` so the delivery stream exists.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    pub async fn replay(&self, topic: TopicName, from: MessageId) -> Result<(), ClientError> {
        self.outbound
            .send(Frame::Replay { topic, from })
            .await
            .map_err(|_| ClientError::ConnectionClosed)
    }

    /// Round-trips a `PING`/`PONG` with the broker.
    ///
    /// Because all frames travel over a single ordered stream in Phase 1, a
    /// returned `PONG` proves the broker has received and processed every frame
    /// sent before the `PING` — including any pending publishes. Short-lived
    /// tools (such as `quicmq pub`) call this before exiting to guarantee their
    /// message reached the broker rather than racing process teardown.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection ends before
    /// the `PONG` arrives.
    pub async fn flush(&self) -> Result<(), ClientError> {
        self.outbound
            .send(Frame::Ping)
            .await
            .map_err(|_| ClientError::ConnectionClosed)?;
        let mut closed = self.closed.clone();
        // `notify_one` in the reader stores a permit even if the PONG beats us
        // here, so this await resolves rather than hanging. If the connection
        // ends first, the reader flips `closed` and the flush fails instead.
        tokio::select! {
            biased;
            _ = self.pong.notified() => Ok(()),
            _ = closed.wait_for(|closed| *closed) => Err(ClientError::ConnectionClosed),
        }
    }

    /// Returns the next protocol-level `ERROR` reported by the broker, if any.
    ///
    /// Resolves to `None` when the connection closes and no further errors will
    /// arrive. Useful for tests and tooling that need to observe a rejected
    /// publish; ordinary applications may ignore it.
    pub async fn next_error(&self) -> Option<ProtocolErrorReport> {
        self.error_rx.lock().await.recv().await
    }

    /// Closes the connection cleanly.
    ///
    /// Sends a QUIC CONNECTION_CLOSE, or a WebSocket close frame; the
    /// background tasks then end on their own. Dropping the client without
    /// calling this also closes it.
    pub fn close(&self) {
        match &self.link {
            Link::Quic(connection) => connection.close(0u32.into(), b"client closing"),
            Link::WebSocket { close } => close.notify_one(),
        }
    }
}

impl Drop for QuicMQClient {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        match &self.link {
            Link::Quic(connection) => {
                connection.close(0u32.into(), b"client dropped");
                self.writer.abort();
            }
            // Leave the writer running just long enough to send the close
            // frame; it ends itself, bounded by a short timeout.
            Link::WebSocket { close } => close.notify_one(),
        }
    }
}

/// A handle to one topic subscription.
///
/// Call [`next`](Subscriber::next) to await the next message on the topic.
pub struct Subscriber {
    topic: TopicName,
    rx: mpsc::Receiver<Message>,
}

impl Subscriber {
    /// Returns the topic this subscriber is subscribed to.
    pub fn topic(&self) -> &TopicName {
        &self.topic
    }

    /// Awaits the next message delivered to this subscription.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection ends before
    /// another message arrives.
    pub async fn next(&mut self) -> Result<Message, ClientError> {
        self.rx.recv().await.ok_or(ClientError::ConnectionClosed)
    }
}

/// A protocol error reported by the broker.
#[derive(Debug, Clone)]
pub struct ProtocolErrorReport {
    /// The protocol error code.
    pub code: quicmq_core::ErrorCode,
    /// The human-readable description from the broker.
    pub message: String,
}

/// Owns the send stream and writes every queued outbound frame in order.
async fn writer_task(mut send: quinn::SendStream, mut out_rx: mpsc::Receiver<Frame>) {
    while let Some(frame) = out_rx.recv().await {
        if let Err(e) = write_frame(&mut send, &frame).await {
            debug!(error = %e, "client writer failed");
            break;
        }
    }
    let _ = send.finish();
}

/// Sends `AUTH` on a fresh QUIC control stream and waits for the broker's
/// verdict.
async fn quic_authenticate(
    connection: &quinn::Connection,
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
    token: Bytes,
) -> Result<String, ClientError> {
    write_frame(send, &Frame::Auth { token }).await?;
    loop {
        match read_frame(recv).await {
            Ok(frame) => {
                if let Some(verdict) = auth_verdict(frame) {
                    return verdict;
                }
            }
            // The broker may close the connection right behind its ERROR; if
            // the close overtook the frame, recover the reason from it.
            Err(e) => {
                if let Some(quinn::ConnectionError::ApplicationClosed(close)) =
                    connection.close_reason()
                {
                    if close.error_code
                        == quinn::VarInt::from_u32(u32::from(
                            quicmq_core::ErrorCode::AuthenticationFailed.as_u16(),
                        ))
                    {
                        return Err(ClientError::AuthenticationFailed(
                            String::from_utf8_lossy(&close.reason).into_owned(),
                        ));
                    }
                }
                return Err(match e {
                    ProtocolError::UnexpectedEof => ClientError::ConnectionClosed,
                    other => ClientError::Protocol(other),
                });
            }
        }
    }
}

/// Interprets a frame received while waiting for the authentication verdict.
///
/// Returns `None` for frames that are not a verdict, which the caller skips.
pub(crate) fn auth_verdict(frame: Frame) -> Option<Result<String, ClientError>> {
    match frame {
        Frame::AuthOk { principal_id } => Some(Ok(principal_id)),
        Frame::Error {
            code: quicmq_core::ErrorCode::AuthenticationFailed,
            message,
            ..
        } => Some(Err(ClientError::AuthenticationFailed(message))),
        Frame::Error { code, message, .. } => Some(Err(ClientError::Rejected { code, message })),
        _ => None,
    }
}

/// The handles a reader task uses to act on inbound frames.
struct Inbound {
    routes: Routes,
    err_tx: mpsc::Sender<ProtocolErrorReport>,
    pong: Arc<Notify>,
    out_tx: mpsc::Sender<Frame>,
    closed: Arc<tokio::sync::watch::Sender<bool>>,
}

impl Inbound {
    /// Acts on one frame received on the control channel (or, over
    /// WebSocket, on the only channel).
    async fn dispatch(&self, frame: Frame) {
        match frame {
            Frame::Deliver {
                msg_id,
                topic,
                content_type,
                priority,
                payload,
            } => {
                route_delivery(&self.routes, msg_id, topic, content_type, priority, payload).await;
            }
            Frame::Error { code, message, .. } => {
                warn!(?code, %message, "broker reported error");
                // Best-effort surface to `next_error`; if no one is listening
                // and the channel is full, dropping the report is acceptable.
                let _ = self.err_tx.try_send(ProtocolErrorReport { code, message });
            }
            // A PING from the broker is an application-level keepalive; reply
            // with a PONG over the control stream so the broker sees liveness.
            Frame::Ping => {
                let _ = self.out_tx.send(Frame::Pong).await;
            }
            // A PONG acknowledges a flush. `notify_one` stores a permit if no
            // waiter is parked yet, so a PONG that arrives before `flush` reaches
            // its `.await` is not lost — the subsequent await consumes the permit.
            Frame::Pong => self.pong.notify_one(),
            // Broker-only-inbound frame types arriving here are protocol noise.
            other => debug!(?other, "ignoring unexpected frame from broker"),
        }
    }

    /// Called when the connection has ended. Clears the routing table so every
    /// subscriber's delivery channel is dropped; this wakes any task awaiting
    /// `next()` with a `ConnectionClosed` rather than letting it hang. The
    /// client itself also holds a clone of `routes`, so without this the
    /// senders would survive.
    async fn connection_ended(&self) {
        self.routes.lock().await.clear();
        self.closed.send_replace(true);
    }
}

/// Reads the QUIC control stream: `ERROR` and `PONG` replies, `PING`
/// keepalives, plus any `DELIVER` frames that arrive on it (the broker delivers
/// on per-topic uni streams, but routing a stray control-stream `DELIVER` is
/// harmless and future-proof).
async fn control_reader_task(mut recv: quinn::RecvStream, inbound: Inbound) {
    loop {
        match read_frame(&mut recv).await {
            Ok(frame) => inbound.dispatch(frame).await,
            Err(ProtocolError::UnexpectedEof) => {
                debug!("broker closed the control stream");
                break;
            }
            Err(e) => {
                debug!(error = %e, "client control reader stopping");
                break;
            }
        }
    }
    inbound.connection_ended().await;
}

/// Reads every inbound frame of a WebSocket connection.
async fn websocket_reader_task(
    mut reader: websocket::FrameReader<websocket::ClientWsStream>,
    inbound: Inbound,
) {
    loop {
        match reader.next_frame().await {
            Ok(frame) => inbound.dispatch(frame).await,
            Err(ProtocolError::UnexpectedEof) => {
                debug!("broker closed the websocket");
                break;
            }
            Err(ProtocolError::Io(e)) => {
                debug!(error = %e, "client websocket reader stopping");
                break;
            }
            // A single malformed frame does not end the connection.
            Err(e) => debug!(error = %e, "ignoring malformed frame from broker"),
        }
    }
    inbound.connection_ended().await;
}

/// Accepts the broker's per-topic delivery streams, reading each in its own
/// task so topics never block one another.
async fn acceptor_task(connection: quinn::Connection, routes: Routes) {
    loop {
        match connection.accept_uni().await {
            Ok(recv) => {
                // Each delivery stream is independent; read it in its own task.
                // Fire-and-forget: the task ends when the stream finishes or the
                // connection closes, so we do not retain its handle.
                tokio::spawn(delivery_reader_task(recv, Arc::clone(&routes)));
            }
            Err(e) => {
                // The connection closed: no more delivery streams will arrive.
                debug!(error = %e, "client acceptor stopping");
                break;
            }
        }
    }
}

/// Reads `DELIVER` frames from one per-topic delivery stream until it ends.
async fn delivery_reader_task(mut recv: quinn::RecvStream, routes: Routes) {
    loop {
        match read_frame(&mut recv).await {
            Ok(Frame::Deliver {
                msg_id,
                topic,
                content_type,
                priority,
                payload,
            }) => {
                route_delivery(&routes, msg_id, topic, content_type, priority, payload).await;
            }
            // The delivery stream carries only DELIVER frames; anything else is
            // protocol noise we ignore without tearing the stream down.
            Ok(other) => debug!(?other, "ignoring non-DELIVER frame on delivery stream"),
            Err(ProtocolError::UnexpectedEof) => {
                debug!("delivery stream finished");
                break;
            }
            Err(e) => {
                debug!(error = %e, "delivery reader stopping");
                break;
            }
        }
    }
}

/// Routes one delivered message to its topic's subscriber channel.
async fn route_delivery(
    routes: &Routes,
    id: MessageId,
    topic: TopicName,
    content_type: ContentType,
    priority: Priority,
    payload: Bytes,
) {
    let message = Message::new(id, topic.clone(), content_type, priority, payload, 0);
    let sender = routes.lock().await.get(&topic).cloned();
    if let Some(sender) = sender {
        // A full subscriber channel means the application is not consuming fast
        // enough; drop rather than stall the reader, which would block delivery
        // for this topic.
        if sender.try_send(message).is_err() {
            warn!(%topic, "subscriber channel full; dropping message");
        }
    }
}

#[cfg(test)]
mod tests {
    use quicmq_core::ErrorCode;

    use super::*;

    #[test]
    fn auth_ok_is_an_accepting_verdict() {
        let verdict = auth_verdict(Frame::AuthOk {
            principal_id: "p1".to_string(),
        });
        assert!(matches!(verdict, Some(Ok(ref id)) if id == "p1"));
    }

    #[test]
    fn authentication_failed_error_is_a_rejecting_verdict() {
        let verdict = auth_verdict(Frame::Error {
            code: ErrorCode::AuthenticationFailed,
            message: "bad token".to_string(),
            request_id: None,
        });
        assert!(
            matches!(verdict, Some(Err(ClientError::AuthenticationFailed(ref m))) if m == "bad token")
        );
    }

    #[test]
    fn other_errors_are_reported_as_rejections_with_their_code() {
        let verdict = auth_verdict(Frame::Error {
            code: ErrorCode::UnknownFrameType,
            message: "unknown".to_string(),
            request_id: None,
        });
        assert!(matches!(
            verdict,
            Some(Err(ClientError::Rejected {
                code: ErrorCode::UnknownFrameType,
                ..
            }))
        ));
    }

    #[test]
    fn non_verdict_frames_are_skipped() {
        assert!(auth_verdict(Frame::Pong).is_none());
        assert!(auth_verdict(Frame::Ping).is_none());
    }
}
