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

mod config;
mod error;

pub use config::ClientConfig;
pub use error::ClientError;

// Re-export the protocol enums so callers can set content type and priority
// without depending on quicmq-core directly.
pub use quicmq_core::{ContentType as MessageContentType, Priority as MessagePriority};

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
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

/// A connected quicmq client.
///
/// Cheaply describes one live QUIC connection. Dropping the client closes the
/// connection and ends the background reader and writer tasks.
pub struct QuicMQClient {
    connection: quinn::Connection,
    outbound: mpsc::Sender<Frame>,
    routes: Routes,
    /// Receives `ERROR` frames the broker sends. Behind a `Mutex` because
    /// `next_error` takes `&self` but a receiver requires `&mut` to poll.
    error_rx: Mutex<mpsc::Receiver<ProtocolErrorReport>>,
    /// Notified by the reader task each time a `PONG` arrives, so [`flush`]
    /// (Self::flush) can await the broker's acknowledgement of a `PING`.
    pong: Arc<Notify>,
    // Held so the tasks are aborted when the client is dropped.
    reader: tokio::task::JoinHandle<()>,
    writer: tokio::task::JoinHandle<()>,
    /// Accepts the broker's per-topic delivery streams and reads each one.
    acceptor: tokio::task::JoinHandle<()>,
}

impl QuicMQClient {
    /// Connects to the broker described by `config`.
    ///
    /// Opens the QUIC connection, establishes the bidirectional stream, and
    /// starts the background reader and writer tasks.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the endpoint cannot be built, the connection
    /// or handshake fails, or the stream cannot be opened.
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
        let endpoint = config.build_endpoint()?;
        let connecting = endpoint
            .connect(config.server_addr, config.server_name())
            .map_err(|e| ClientError::Connect(e.to_string()))?;
        let connection = connecting.await?;

        // Phase 1: a single bidi stream carries every frame in both directions.
        let (send, recv) = connection.open_bi().await?;

        let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
        let (out_tx, out_rx) = mpsc::channel::<Frame>(OUTBOUND_CAPACITY);
        let (err_tx, err_rx) = mpsc::channel::<ProtocolErrorReport>(OUTBOUND_CAPACITY);
        let pong = Arc::new(Notify::new());

        let writer = tokio::spawn(writer_task(send, out_rx));
        let reader = tokio::spawn(control_reader_task(
            recv,
            Arc::clone(&routes),
            err_tx,
            Arc::clone(&pong),
            // The reader replies to a broker PING with a PONG by queueing it for
            // the writer task, which owns the control send stream.
            out_tx.clone(),
        ));
        // The broker opens one unidirectional stream per topic subscription and
        // sends that topic's DELIVER frames on it. Accept those streams and read
        // each in its own task so a slow consumer on one topic never blocks
        // delivery on another.
        let acceptor = tokio::spawn(acceptor_task(connection.clone(), Arc::clone(&routes)));

        Ok(Self {
            connection,
            outbound: out_tx,
            routes,
            error_rx: Mutex::new(err_rx),
            pong,
            reader,
            writer,
            acceptor,
        })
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
        // `notify_one` in the reader stores a permit even if the PONG beats us
        // here, so this await resolves rather than hanging.
        self.pong.notified().await;
        Ok(())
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
    /// Sends a QUIC CONNECTION_CLOSE; the background tasks then end on their
    /// own. Dropping the client without calling this also closes it.
    pub fn close(&self) {
        self.connection.close(0u32.into(), b"client closing");
    }
}

impl Drop for QuicMQClient {
    fn drop(&mut self) {
        self.connection.close(0u32.into(), b"client dropped");
        self.reader.abort();
        self.writer.abort();
        self.acceptor.abort();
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

/// Reads the control stream: `ERROR` and `PONG` replies, `PING` keepalives, plus
/// any `DELIVER` frames that arrive on it (the broker delivers on per-topic uni
/// streams, but routing a stray control-stream `DELIVER` is harmless and
/// future-proof).
async fn control_reader_task(
    mut recv: quinn::RecvStream,
    routes: Routes,
    err_tx: mpsc::Sender<ProtocolErrorReport>,
    pong: Arc<Notify>,
    out_tx: mpsc::Sender<Frame>,
) {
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
            Ok(Frame::Error { code, message }) => {
                warn!(?code, %message, "broker reported error");
                // Best-effort surface to `next_error`; if no one is listening
                // and the channel is full, dropping the report is acceptable.
                let _ = err_tx.try_send(ProtocolErrorReport { code, message });
            }
            // A PING from the broker is an application-level keepalive; reply
            // with a PONG over the control stream so the broker sees liveness.
            Ok(Frame::Ping) => {
                let _ = out_tx.send(Frame::Pong).await;
            }
            // A PONG acknowledges a flush. `notify_one` stores a permit if no
            // waiter is parked yet, so a PONG that arrives before `flush` reaches
            // its `.await` is not lost — the subsequent await consumes the permit.
            Ok(Frame::Pong) => pong.notify_one(),
            // Broker-only-inbound frame types arriving here are protocol noise.
            Ok(other) => debug!(?other, "ignoring unexpected frame from broker"),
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

    // The control stream has ended, which means the connection is closing. Clear
    // the routing table so every subscriber's delivery channel is dropped; this
    // wakes any task awaiting `next()` with a `ConnectionClosed` rather than
    // letting it hang. The client itself also holds a clone of `routes`, so
    // without this the senders would survive.
    routes.lock().await.clear();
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
