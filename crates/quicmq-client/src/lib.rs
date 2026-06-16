#![deny(clippy::all)]
//! Async Rust client for quicmq.
//!
//! Connect with [`QuicMQClient::connect`], then [`publish`](QuicMQClient::publish)
//! payloads and [`subscribe`](QuicMQClient::subscribe) to topics. The client
//! multiplexes all traffic over a single QUIC bidirectional stream in Phase 1:
//! an internal writer task owns the send half and a reader task demultiplexes
//! incoming `DELIVER` frames to the matching [`Subscriber`].

mod config;
mod error;

pub use config::ClientConfig;
pub use error::ClientError;

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use quicmq_core::codec::{read_frame, write_frame};
use quicmq_core::{Frame, Message, ProtocolError, TopicName};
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
        let reader = tokio::spawn(reader_task(
            recv,
            Arc::clone(&routes),
            err_tx,
            Arc::clone(&pong),
        ));

        Ok(Self {
            connection,
            outbound: out_tx,
            routes,
            error_rx: Mutex::new(err_rx),
            pong,
            reader,
            writer,
        })
    }

    /// Publishes `payload` to `topic`.
    ///
    /// Delivery is fire-and-forget from the client's perspective in Phase 1:
    /// this returns once the frame is queued for the writer task. If the broker
    /// rejects the publish (for example, an oversized payload) it replies with
    /// an `ERROR` frame, surfaced via [`next_error`](Self::next_error).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    pub async fn publish(&self, topic: TopicName, payload: Bytes) -> Result<(), ClientError> {
        self.outbound
            .send(Frame::Publish { topic, payload })
            .await
            .map_err(|_| ClientError::ConnectionClosed)
    }

    /// Subscribes to `topic` and returns a [`Subscriber`] that yields its
    /// messages.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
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

/// Reads frames from the broker and routes them to subscribers.
async fn reader_task(
    mut recv: quinn::RecvStream,
    routes: Routes,
    err_tx: mpsc::Sender<ProtocolErrorReport>,
    pong: Arc<Notify>,
) {
    loop {
        match read_frame(&mut recv).await {
            Ok(Frame::Deliver { id, topic, payload }) => {
                let message = Message::new(id, topic.clone(), payload, 0);
                let sender = routes.lock().await.get(&topic).cloned();
                if let Some(sender) = sender {
                    // A full subscriber channel means the application is not
                    // consuming fast enough; drop rather than stall the reader,
                    // which would block every other subscription.
                    if sender.try_send(message).is_err() {
                        warn!(%topic, "subscriber channel full; dropping message");
                    }
                }
            }
            Ok(Frame::Error { code, message }) => {
                warn!(?code, %message, "broker reported error");
                // Best-effort surface to `next_error`; if no one is listening
                // and the channel is full, dropping the report is acceptable.
                let _ = err_tx.try_send(ProtocolErrorReport { code, message });
            }
            // A PONG acknowledges a flush. `notify_one` stores a permit if no
            // waiter is parked yet, so a PONG that arrives before `flush` reaches
            // its `.await` is not lost — the subsequent await consumes the permit.
            Ok(Frame::Pong) => pong.notify_one(),
            // Broker-only-inbound frame types arriving here are protocol noise.
            Ok(other) => debug!(?other, "ignoring unexpected frame from broker"),
            Err(ProtocolError::UnexpectedEof) => {
                debug!("broker closed the stream");
                break;
            }
            Err(e) => {
                debug!(error = %e, "client reader stopping");
                break;
            }
        }
    }

    // The stream has ended. Clear the routing table so every subscriber's
    // delivery channel is dropped; this wakes any task awaiting `next()` with a
    // `ConnectionClosed` rather than letting it hang. The client itself also
    // holds a clone of `routes`, so without this the senders would survive.
    routes.lock().await.clear();
}
