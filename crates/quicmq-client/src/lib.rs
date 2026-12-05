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
//!
//! ## Request-scoped operations
//!
//! [`subscribe`](QuicMQClient::subscribe) and [`publish`](QuicMQClient::publish)
//! are fire-and-forget: the broker reports a refusal only as an uncorrelated
//! `ERROR` ([`next_error`](QuicMQClient::next_error)). The request-scoped
//! operations wait for the broker's answer instead:
//!
//! - [`subscribe_with`](QuicMQClient::subscribe_with) returns once the
//!   subscription is live (`SUBSCRIBE_OK`), or the broker's refusal. On a
//!   durable topic it is gap-free and in message-id order, can resume after a
//!   message id ([`SubscribeOptions::resume_after`]), and can record what it
//!   delivered in [`ResumePoints`] so a subscription on a later connection
//!   resumes automatically. Its [`Subscriber`] reports why it ended.
//! - [`unsubscribe`](QuicMQClient::unsubscribe) stops delivery at the broker.
//! - [`publish_acked`](QuicMQClient::publish_acked) returns the message id the
//!   broker assigned, or why it refused; [`start_publish`](QuicMQClient::start_publish)
//!   queues a publish and returns its pending acknowledgement, so many
//!   publishes can be in flight at once.
//! - [`closed`](QuicMQClient::closed) resolves with why the connection ended
//!   ([`CloseReason`]), including the broker's `GOAWAY` code and reason.
//!
//! They need a broker that supports request-scoped frames.
//!
//! ## Slow consumers on ephemeral topics
//!
//! A subscriber of an ephemeral topic that falls behind loses messages rather
//! than slowing the topic: the broker drops the oldest it has queued for it,
//! and this client drops new ones when the subscription's own queue is full.
//! A [`subscribe_with`](QuicMQClient::subscribe_with) subscription is told
//! where: [`Subscriber::next_event`] returns [`SubscriptionEvent::Resync`] with
//! the number of messages lost at that point (the broker's `RESYNC` frames
//! plus the client's own drops), so the application can refresh its state.
//! [`Subscriber::next`] skips these events.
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
mod resume;
mod websocket;

pub use config::{
    ClientConfig, Transport, WebSocketOptions, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_WEBSOCKET_IDLE_TIMEOUT,
};
pub use error::{ClientError, CloseReason, SubscriptionEndReason};
pub use resume::{ResumePoints, SubscribeOptions, DEFAULT_SUBSCRIPTION_CAPACITY};

// Re-export the protocol enums so callers can set content type and priority
// without depending on quicmq-core directly.
pub use quicmq_core::{ContentType as MessageContentType, Priority as MessagePriority};

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use quicmq_core::codec::{read_frame, write_frame};
use quicmq_core::{ContentType, Frame, Message, MessageId, Priority, ProtocolError, TopicName};
use tokio::sync::{mpsc, oneshot, Notify};
use tracing::{debug, warn};

/// Capacity of each plain subscriber's delivery channel.
const SUBSCRIBER_CAPACITY: usize = 256;

/// Capacity of the outbound frame channel feeding the writer task.
const OUTBOUND_CAPACITY: usize = 256;

/// How long a QUIC client whose control stream ended waits for the
/// connection's close, to learn its reason.
const CLOSE_REASON_GRACE: Duration = Duration::from_secs(1);

/// Locks `mutex`, recovering the data if a previous holder panicked (every
/// critical section here leaves the data consistent).
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a [`Subscriber`] reads from its queue.
enum Item {
    Message(Message),
    /// Messages lost at this point (ephemeral topics).
    Resync(u64),
}

/// What [`Subscriber::next_event`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscriptionEvent {
    /// The next message.
    Message(Message),
    /// The subscriber of an ephemeral topic fell behind: `dropped` messages
    /// were lost at this point (dropped by the broker, which then sent
    /// `RESYNC`, or by this client because the subscription's queue was
    /// full). The subscription continues; refresh whatever state the topic
    /// carries. Never reported on durable topics.
    Resync {
        /// How many messages were lost.
        dropped: u64,
    },
}

/// Where a topic's deliveries go.
enum Route {
    /// A plain [`subscribe`](QuicMQClient::subscribe).
    Plain(mpsc::Sender<Item>),
    /// A [`subscribe_with`](QuicMQClient::subscribe_with) subscription.
    Tracked(Arc<SubShared>),
}

/// The state of one request-scoped subscription, shared between its
/// [`Subscriber`] and the reader tasks.
struct SubShared {
    topic: TopicName,
    /// Taken (dropped) when the subscription ends, which ends the
    /// subscriber's channel after what is queued.
    tx: Mutex<Option<mpsc::Sender<Item>>>,
    /// Messages lost (on an ephemeral topic) that could not yet be reported
    /// in the queue because it was full; reported before the next item, or
    /// when the subscriber finds its queue empty.
    pending_drops: AtomicU64,
    /// Why it ended, set before `tx` is dropped. Unset when the connection
    /// ended instead.
    end: OnceLock<SubscriptionEndReason>,
    /// From `SUBSCRIBE_OK`: the topic keeps no history.
    ephemeral: AtomicBool,
}

impl SubShared {
    /// Ends the subscription with `reason` (first reason wins).
    fn end_with(&self, reason: SubscriptionEndReason) {
        let _ = self.end.set(reason);
        lock(&self.tx).take();
    }

    fn is_active(&self) -> bool {
        lock(&self.tx).is_some()
    }

    /// Takes the losses not yet reported.
    fn take_pending_drops(&self) -> u64 {
        self.pending_drops.swap(0, Ordering::AcqRel)
    }

    fn add_pending_drops(&self, dropped: u64) {
        let _ = self
            .pending_drops
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some(n.saturating_add(dropped))
            });
    }
}

/// A request waiting for its reply.
enum Pending {
    Subscribe {
        shared: Arc<SubShared>,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    Unsubscribe(oneshot::Sender<Result<(), ClientError>>),
    Publish(oneshot::Sender<Result<MessageId, ClientError>>),
}

impl Pending {
    fn fail(self, error: ClientError) {
        match self {
            Pending::Subscribe { reply, .. } | Pending::Unsubscribe(reply) => {
                let _ = reply.send(Err(error));
            }
            Pending::Publish(reply) => {
                let _ = reply.send(Err(error));
            }
        }
    }
}

/// State shared by the client and its reader tasks.
struct Shared {
    routes: Mutex<HashMap<TopicName, Route>>,
    pending: Mutex<HashMap<u32, Pending>>,
    next_request: AtomicU32,
    out_tx: mpsc::Sender<Frame>,
    err_tx: mpsc::Sender<ProtocolErrorReport>,
    /// Notified by the reader task each time a `PONG` arrives, so
    /// [`QuicMQClient::flush`] can await the broker's acknowledgement.
    pong: Notify,
    /// Why the connection ended; the first reason recorded wins.
    close_reason: OnceLock<CloseReason>,
    /// Becomes `true` once the connection has ended.
    closed_tx: tokio::sync::watch::Sender<bool>,
}

impl Shared {
    fn new(out_tx: mpsc::Sender<Frame>, err_tx: mpsc::Sender<ProtocolErrorReport>) -> Arc<Self> {
        Arc::new(Self {
            routes: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            next_request: AtomicU32::new(1),
            out_tx,
            err_tx,
            pong: Notify::new(),
            close_reason: OnceLock::new(),
            closed_tx: tokio::sync::watch::channel(false).0,
        })
    }

    /// A fresh, non-zero request id.
    fn request_id(&self) -> u32 {
        loop {
            let id = self.next_request.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    fn is_closed(&self) -> bool {
        *self.closed_tx.borrow()
    }

    /// Registers `pending` under a fresh request id and queues the frame
    /// `make` builds with it. On failure the registration is removed.
    async fn send_request(
        &self,
        pending: Pending,
        make: impl FnOnce(u32) -> Frame,
    ) -> Result<u32, ClientError> {
        let id = self.request_id();
        lock(&self.pending).insert(id, pending);
        // A request registered after the connection ended would never be
        // answered.
        if self.is_closed() {
            lock(&self.pending).remove(&id);
            return Err(ClientError::ConnectionClosed);
        }
        if self.out_tx.send(make(id)).await.is_err() {
            lock(&self.pending).remove(&id);
            return Err(ClientError::ConnectionClosed);
        }
        Ok(id)
    }

    /// Answers request `id`, if it is still waiting.
    fn take_pending(&self, id: u32) -> Option<Pending> {
        lock(&self.pending).remove(&id)
    }

    /// Installs `shared` as `topic`'s route, ending whatever it replaces.
    fn install(&self, shared: &Arc<SubShared>) {
        let previous =
            lock(&self.routes).insert(shared.topic.clone(), Route::Tracked(Arc::clone(shared)));
        if let Some(Route::Tracked(previous)) = previous {
            if !Arc::ptr_eq(&previous, shared) {
                previous.end_with(SubscriptionEndReason::Replaced);
            }
        }
    }

    /// Removes `topic`'s route if it is still `shared`.
    fn uninstall(&self, shared: &Arc<SubShared>) {
        let mut routes = lock(&self.routes);
        if matches!(routes.get(&shared.topic), Some(Route::Tracked(current)) if Arc::ptr_eq(current, shared))
        {
            routes.remove(&shared.topic);
        }
    }

    /// Handles `SUBSCRIBE_OK` for request `request_id`: the subscription is
    /// live. Returns it, so a QUIC delivery stream can bind to it.
    fn subscribed(&self, request_id: u32, ephemeral: bool) -> Option<Arc<SubShared>> {
        let Some(Pending::Subscribe { shared, reply }) = self.take_pending(request_id) else {
            // Answered too late (the caller timed out): nobody will read it.
            debug!(request_id, "SUBSCRIBE_OK for no pending request");
            return None;
        };
        shared.ephemeral.store(ephemeral, Ordering::Relaxed);
        self.install(&shared);
        let _ = reply.send(Ok(()));
        Some(shared)
    }

    /// Hands `message` to `shared`'s subscriber. A full queue drops the
    /// message on an ephemeral topic (counted, and reported to the subscriber
    /// as a resync); on a durable one it ends the subscription as lagged
    /// (asking the broker to stop), so the application can resume without a
    /// gap instead of silently missing it.
    fn deliver(&self, shared: &Arc<SubShared>, message: Message) {
        use tokio::sync::mpsc::error::TrySendError;

        let full = {
            let guard = lock(&shared.tx);
            let Some(tx) = guard.as_ref() else {
                return;
            };
            // Earlier losses come first, in their place before this message.
            let pending = shared.take_pending_drops();
            if pending > 0 {
                if let Err(e) = tx.try_send(Item::Resync(pending)) {
                    shared.add_pending_drops(pending);
                    if matches!(e, TrySendError::Full(_)) {
                        shared.add_pending_drops(1);
                    }
                    return;
                }
            }
            matches!(
                tx.try_send(Item::Message(message)),
                Err(TrySendError::Full(_))
            )
        };
        if !full {
            return;
        }
        if shared.ephemeral.load(Ordering::Relaxed) {
            debug!(topic = %shared.topic, "subscriber queue full; dropping an ephemeral message");
            shared.add_pending_drops(1);
            return;
        }
        warn!(topic = %shared.topic, "subscriber queue full; ending the subscription as lagged");
        // Queued before the subscriber can learn of the end, so a
        // resubscribe it sends afterwards reaches the broker after this.
        let _ = self.out_tx.try_send(Frame::Unsubscribe {
            request_id: self.request_id(),
            topic: shared.topic.clone(),
        });
        self.uninstall(shared);
        shared.end_with(SubscriptionEndReason::Lagged);
    }

    /// Reports `dropped` messages the broker discarded for `shared`'s
    /// subscriber (`RESYNC`), in their place in the queue.
    fn resync(&self, shared: &Arc<SubShared>, dropped: u64) {
        let guard = lock(&shared.tx);
        let Some(tx) = guard.as_ref() else {
            return;
        };
        let total = shared.take_pending_drops().saturating_add(dropped);
        if tx.try_send(Item::Resync(total)).is_err() {
            shared.add_pending_drops(total);
        }
    }

    /// Routes a `RESYNC` by topic (WebSocket, where every subscription shares
    /// the socket).
    fn route_resync(&self, topic: &TopicName, dropped: u64) {
        let shared = match lock(&self.routes).get(topic) {
            Some(Route::Tracked(shared)) => Arc::clone(shared),
            _ => return,
        };
        self.resync(&shared, dropped);
    }

    /// Routes a `DELIVER` from a QUIC delivery stream that carries a plain
    /// subscription: only to a plain route, never into a request-scoped
    /// subscription (whose frames come on its own stream).
    fn route_plain(&self, message: Message) {
        let tx = match lock(&self.routes).get(&message.topic) {
            Some(Route::Plain(tx)) => tx.clone(),
            _ => return,
        };
        if tx.try_send(Item::Message(message)).is_err() {
            warn!("subscriber channel full; dropping message");
        }
    }

    /// Routes one `DELIVER` by topic.
    fn route_delivery(&self, message: Message) {
        let route = match lock(&self.routes).get(&message.topic) {
            Some(Route::Plain(tx)) => Route::Plain(tx.clone()),
            Some(Route::Tracked(shared)) => Route::Tracked(Arc::clone(shared)),
            None => return,
        };
        match route {
            Route::Plain(tx) => {
                // A full subscriber channel means the application is not
                // consuming fast enough; drop rather than stall the reader,
                // which would block delivery for this topic.
                if tx.try_send(Item::Message(message)).is_err() {
                    warn!("subscriber channel full; dropping message");
                }
            }
            Route::Tracked(shared) => self.deliver(&shared, message),
        }
    }

    /// Handles `SUBSCRIPTION_END` for the subscription currently routed for
    /// `topic` (WebSocket, where every subscription shares the socket).
    fn subscription_ended(&self, topic: &TopicName, code: u16, reason: String) {
        let shared = match lock(&self.routes).get(topic) {
            Some(Route::Tracked(shared)) => Arc::clone(shared),
            _ => return,
        };
        self.uninstall(&shared);
        shared.end_with(SubscriptionEndReason::Broker { code, reason });
    }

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
                self.route_delivery(Message::new(
                    msg_id,
                    topic,
                    content_type,
                    priority,
                    payload,
                    0,
                ));
            }
            Frame::SubscribeOk {
                request_id,
                ephemeral,
                ..
            } => {
                self.subscribed(request_id, ephemeral);
            }
            Frame::SubscriptionEnd {
                topic,
                code,
                reason,
            } => self.subscription_ended(&topic, code, reason),
            Frame::Resync { topic, dropped } => self.route_resync(&topic, dropped),
            Frame::UnsubscribeOk { request_id, .. } => {
                if let Some(Pending::Unsubscribe(reply)) = self.take_pending(request_id) {
                    let _ = reply.send(Ok(()));
                }
            }
            Frame::PublishOk { request_id, msg_id } => {
                if let Some(Pending::Publish(reply)) = self.take_pending(request_id) {
                    let _ = reply.send(Ok(msg_id));
                }
            }
            Frame::Error {
                code,
                message,
                request_id,
            } => {
                let pending = request_id.and_then(|id| self.take_pending(id));
                match pending {
                    Some(pending) => pending.fail(ClientError::Rejected { code, message }),
                    None => {
                        warn!(?code, %message, "broker reported error");
                        // Best-effort surface to `next_error`; if no one is
                        // listening and the channel is full, dropping the
                        // report is acceptable.
                        let _ = self.err_tx.try_send(ProtocolErrorReport { code, message });
                    }
                }
            }
            Frame::GoAway { code, reason } => {
                debug!(code, %reason, "broker is closing the connection");
                let _ = self.close_reason.set(CloseReason::Broker { code, reason });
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
            other => debug!(
                frame = other.name(),
                "ignoring unexpected frame from broker"
            ),
        }
    }

    /// Called when the connection has ended, with the reason to record if
    /// none is recorded yet. Ends every subscription (their subscribers then
    /// report `ConnectionClosed`) and fails every pending request.
    fn connection_ended(&self, reason: CloseReason) {
        let _ = self.close_reason.set(reason);
        // Flagged before the pending requests are drained: a request
        // registered concurrently either is drained below or sees the flag
        // (see `send_request`).
        self.closed_tx.send_replace(true);
        let routes: Vec<Route> = lock(&self.routes).drain().map(|(_, route)| route).collect();
        for route in routes {
            if let Route::Tracked(shared) = route {
                lock(&shared.tx).take();
            }
        }
        let pending: Vec<Pending> = lock(&self.pending).drain().map(|(_, p)| p).collect();
        for request in pending {
            request.fail(ClientError::ConnectionClosed);
        }
    }
}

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
    shared: Arc<Shared>,
    /// Receives `ERROR` frames the broker sends that answer no request.
    /// Behind a `Mutex` because `next_error` takes `&self` but a receiver
    /// requires `&mut` to poll.
    error_rx: tokio::sync::Mutex<mpsc::Receiver<ProtocolErrorReport>>,
    /// Held so the background tasks are aborted when the client is dropped.
    /// The writer is kept separately so a WebSocket close can still be sent.
    tasks: Vec<tokio::task::JoinHandle<()>>,
    writer: tokio::task::JoinHandle<()>,
    /// The principal the broker bound this connection to, when the client
    /// authenticated.
    principal_id: Option<String>,
    /// Bound on each request-scoped operation's reply.
    request_timeout: Duration,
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

        let (out_tx, out_rx) = mpsc::channel::<Frame>(OUTBOUND_CAPACITY);
        let (err_tx, err_rx) = mpsc::channel::<ProtocolErrorReport>(OUTBOUND_CAPACITY);
        let shared = Shared::new(out_tx, err_tx);
        let reader = tokio::spawn(control_reader_task(
            recv,
            connection.clone(),
            Arc::clone(&shared),
        ));
        // The broker opens one unidirectional stream per topic subscription and
        // sends that topic's DELIVER frames on it. Accept those streams and read
        // each in its own task so a slow consumer on one topic never blocks
        // delivery on another.
        let acceptor = tokio::spawn(acceptor_task(connection.clone(), Arc::clone(&shared)));
        let writer = tokio::spawn(writer_task(send, out_rx));

        Ok(Self {
            link: Link::Quic(connection),
            shared,
            error_rx: tokio::sync::Mutex::new(err_rx),
            tasks: vec![reader, acceptor],
            writer,
            principal_id,
            request_timeout: config.request_timeout(),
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

        let (out_tx, out_rx) = mpsc::channel::<Frame>(OUTBOUND_CAPACITY);
        let (err_tx, err_rx) = mpsc::channel::<ProtocolErrorReport>(OUTBOUND_CAPACITY);
        let shared = Shared::new(out_tx, err_tx);
        let reader = tokio::spawn(websocket_reader_task(
            websocket::FrameReader::new(stream, options.idle_timeout),
            Arc::clone(&shared),
        ));
        let close = Arc::new(Notify::new());
        let writer = tokio::spawn(websocket::writer_task(sink, out_rx, Arc::clone(&close)));

        Ok(Self {
            link: Link::WebSocket { close },
            shared,
            error_rx: tokio::sync::Mutex::new(err_rx),
            tasks: vec![reader],
            writer,
            principal_id,
            request_timeout: config.request_timeout(),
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
    /// frame, surfaced via [`next_error`](Self::next_error). Use
    /// [`publish_acked`](Self::publish_acked) to learn the outcome.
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
        self.shared
            .out_tx
            .send(Frame::Publish {
                topic,
                content_type,
                priority,
                payload,
            })
            .await
            .map_err(|_| ClientError::ConnectionClosed)
    }

    /// Publishes and waits for the broker's acknowledgement: the id it
    /// assigned to the message once it is logged (durable topics) and queued
    /// for every subscriber.
    ///
    /// # Errors
    ///
    /// [`ClientError::Rejected`] with the broker's code and reason (for
    /// example `NOT_AUTHORIZED`, `PAYLOAD_TOO_LARGE`, `RATE_LIMITED`,
    /// `TOPIC_CLOSED`); [`ClientError::Timeout`] after the request timeout;
    /// [`ClientError::ConnectionClosed`] if the connection ended first — the
    /// message may or may not have been published.
    pub async fn publish_acked(
        &self,
        topic: TopicName,
        payload: Bytes,
        content_type: ContentType,
        priority: Priority,
    ) -> Result<MessageId, ClientError> {
        self.start_publish(topic, payload, content_type, priority)
            .await?
            .await
    }

    /// Queues an acknowledged publish and returns its pending
    /// acknowledgement without waiting for it.
    ///
    /// Publishes are sent in the order `start_publish` is called, so a caller
    /// can keep many in flight — call it repeatedly, then await the
    /// [`PublishAck`]s — and still learn which ones the broker refused. The
    /// acknowledgement is bounded by the request timeout from the moment the
    /// publish is queued.
    ///
    /// # Errors
    ///
    /// [`ClientError::ConnectionClosed`] if the connection has ended (nothing
    /// was sent). The broker's verdict is the [`PublishAck`]'s output.
    pub async fn start_publish(
        &self,
        topic: TopicName,
        payload: Bytes,
        content_type: ContentType,
        priority: Priority,
    ) -> Result<PublishAck, ClientError> {
        let (reply, rx) = oneshot::channel();
        let request_id = self
            .shared
            .send_request(Pending::Publish(reply), |request_id| Frame::PublishReq {
                request_id,
                topic,
                content_type,
                priority,
                payload,
            })
            .await?;
        Ok(PublishAck {
            rx,
            timeout: Box::pin(tokio::time::sleep(self.request_timeout)),
            shared: Arc::downgrade(&self.shared),
            request_id,
        })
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
    /// Fire-and-forget: a refusal arrives through
    /// [`next_error`](Self::next_error), and the subscription may not be live
    /// yet when this returns. Use [`subscribe_with`](Self::subscribe_with) to
    /// wait for it.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    #[tracing::instrument(name = "QuicMQClient::subscribe", skip(self), fields(topic = %topic))]
    pub async fn subscribe(&self, topic: TopicName) -> Result<Subscriber, ClientError> {
        let (tx, rx) = mpsc::channel::<Item>(SUBSCRIBER_CAPACITY);
        lock(&self.shared.routes).insert(topic.clone(), Route::Plain(tx));

        self.shared
            .out_tx
            .send(Frame::Subscribe {
                topic: topic.clone(),
            })
            .await
            .map_err(|_| ClientError::ConnectionClosed)?;

        Ok(Subscriber {
            topic,
            rx,
            tracked: None,
            last_id: None,
            dropped: 0,
        })
    }

    /// Subscribes to `topic` and returns once the broker confirms the
    /// subscription is live (`SUBSCRIBE_OK`).
    ///
    /// On a durable topic the subscription is gap-free and in message-id
    /// order. With [`SubscribeOptions::resume_after`] (or a point recorded in
    /// [`SubscribeOptions::track`]) the broker first delivers the retained
    /// messages after that id, then live ones, with no gap and no duplicate;
    /// an ephemeral topic has no history and starts live
    /// ([`Subscriber::is_ephemeral`]). Subscribing again to the same topic
    /// replaces the earlier subscription, which ends with
    /// [`SubscriptionEndReason::Replaced`].
    ///
    /// The [`Subscriber`] yields messages until the subscription ends; it then
    /// returns [`ClientError::SubscriptionEnded`] with the reason (topic
    /// closed or deleted, subscription revoked, lagged) or
    /// [`ClientError::ConnectionClosed`]. Dropping it unsubscribes.
    ///
    /// # Errors
    ///
    /// [`ClientError::Rejected`] with the broker's code and reason (for
    /// example `NOT_AUTHORIZED`); [`ClientError::Timeout`] after the request
    /// timeout; [`ClientError::ConnectionClosed`].
    #[tracing::instrument(name = "QuicMQClient::subscribe_with", skip(self, options), fields(topic = %topic))]
    pub async fn subscribe_with(
        &self,
        topic: TopicName,
        options: SubscribeOptions,
    ) -> Result<Subscriber, ClientError> {
        let resume_after = options.resume_point(&topic);
        let (tx, rx) = mpsc::channel::<Item>(options.capacity);
        let shared = Arc::new(SubShared {
            topic: topic.clone(),
            tx: Mutex::new(Some(tx)),
            pending_drops: AtomicU64::new(0),
            end: OnceLock::new(),
            ephemeral: AtomicBool::new(false),
        });
        let (reply, reply_rx) = oneshot::channel();
        let pending = Pending::Subscribe {
            shared: Arc::clone(&shared),
            reply,
        };
        let request_topic = topic.clone();
        let request_id = self
            .shared
            .send_request(pending, |request_id| Frame::SubscribeReq {
                request_id,
                topic: request_topic,
                resume_after,
            })
            .await?;
        self.await_reply(request_id, reply_rx, "subscribe").await?;
        Ok(Subscriber {
            topic,
            rx,
            tracked: Some(Tracked {
                shared,
                client: Arc::downgrade(&self.shared),
                points: options.points,
            }),
            last_id: resume_after,
            dropped: 0,
        })
    }

    /// Ends this connection's subscription to `topic` at the broker and waits
    /// for the confirmation. A [`Subscriber`] for it then ends with
    /// [`SubscriptionEndReason::Unsubscribed`] (after what is already queued).
    /// Succeeds also when there was no subscription.
    ///
    /// # Errors
    ///
    /// [`ClientError::Timeout`] after the request timeout;
    /// [`ClientError::ConnectionClosed`].
    pub async fn unsubscribe(&self, topic: &TopicName) -> Result<(), ClientError> {
        let removed = lock(&self.shared.routes).remove(topic);
        if let Some(Route::Tracked(shared)) = removed {
            shared.end_with(SubscriptionEndReason::Unsubscribed);
        }
        let (reply, reply_rx) = oneshot::channel();
        let request_topic = topic.clone();
        let request_id = self
            .shared
            .send_request(Pending::Unsubscribe(reply), |request_id| {
                Frame::Unsubscribe {
                    request_id,
                    topic: request_topic,
                }
            })
            .await?;
        self.await_reply(request_id, reply_rx, "unsubscribe").await
    }

    /// Waits for request `request_id`'s reply, bounded by the request timeout.
    async fn await_reply<T>(
        &self,
        request_id: u32,
        reply: oneshot::Receiver<Result<T, ClientError>>,
        what: &'static str,
    ) -> Result<T, ClientError> {
        match tokio::time::timeout(self.request_timeout, reply).await {
            Ok(Ok(result)) => result,
            // The reader dropped the request without answering: it ended.
            Ok(Err(_)) => Err(ClientError::ConnectionClosed),
            Err(_) => {
                self.shared.take_pending(request_id);
                Err(ClientError::Timeout(what))
            }
        }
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
        self.shared
            .out_tx
            .send(Frame::Ack { msg_id })
            .await
            .map_err(|_| ClientError::ConnectionClosed)
    }

    /// Requests replay of `topic`'s history from message id `from`, inclusive.
    ///
    /// The broker streams every persisted message on `topic` with id `>= from`
    /// on that topic's delivery stream; replayed messages reach the topic's
    /// [`Subscriber`] exactly like live ones. The client must already be
    /// subscribed to `topic` so the delivery stream exists. Prefer
    /// [`SubscribeOptions::resume_after`], which joins the replay and live
    /// delivery without a gap or duplicate.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionClosed`] if the connection has ended.
    pub async fn replay(&self, topic: TopicName, from: MessageId) -> Result<(), ClientError> {
        self.shared
            .out_tx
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
        self.shared
            .out_tx
            .send(Frame::Ping)
            .await
            .map_err(|_| ClientError::ConnectionClosed)?;
        let mut closed = self.shared.closed_tx.subscribe();
        // `notify_one` in the reader stores a permit even if the PONG beats us
        // here, so this await resolves rather than hanging. If the connection
        // ends first, the reader flips `closed` and the flush fails instead.
        tokio::select! {
            biased;
            _ = self.shared.pong.notified() => Ok(()),
            _ = closed.wait_for(|closed| *closed) => Err(ClientError::ConnectionClosed),
        }
    }

    /// Returns the next protocol-level `ERROR` reported by the broker that
    /// answers no request-scoped operation, if any.
    ///
    /// Resolves to `None` when the connection closes and no further errors will
    /// arrive. Useful for tests and tooling that need to observe a rejected
    /// publish; ordinary applications may ignore it.
    pub async fn next_error(&self) -> Option<ProtocolErrorReport> {
        let mut errors = self.error_rx.lock().await;
        let mut closed = self.shared.closed_tx.subscribe();
        loop {
            // Errors received before the end are still reported.
            if let Ok(report) = errors.try_recv() {
                return Some(report);
            }
            if *closed.borrow_and_update() {
                return None;
            }
            tokio::select! {
                report = errors.recv() => return report,
                // `self` keeps the sender alive, so this fires only when the
                // connection ends; then drain what is left.
                _ = closed.changed() => {}
            }
        }
    }

    /// Waits until the connection has ended and returns why: the broker's
    /// `GOAWAY` (or close) code and reason, a local close, or a loss.
    pub async fn closed(&self) -> CloseReason {
        let mut closed = self.shared.closed_tx.subscribe();
        // `self` keeps the sender alive, so this resolves only on a close.
        let _ = closed.wait_for(|closed| *closed).await;
        self.close_reason()
            .unwrap_or_else(|| CloseReason::Lost("connection ended".to_string()))
    }

    /// Why the connection ended, once it has.
    pub fn close_reason(&self) -> Option<CloseReason> {
        if self.shared.is_closed() {
            self.shared.close_reason.get().cloned()
        } else {
            None
        }
    }

    /// Whether the connection has ended.
    pub fn is_closed(&self) -> bool {
        self.shared.is_closed()
    }

    /// Closes the connection cleanly.
    ///
    /// Sends a QUIC CONNECTION_CLOSE, or a WebSocket close frame; the
    /// background tasks then end on their own. Dropping the client without
    /// calling this also closes it. [`closed`](Self::closed) then reports
    /// [`CloseReason::Local`].
    pub fn close(&self) {
        let _ = self.shared.close_reason.set(CloseReason::Local);
        match &self.link {
            Link::Quic(connection) => connection.close(0u32.into(), b"client closing"),
            Link::WebSocket { close } => close.notify_one(),
        }
    }
}

impl Drop for QuicMQClient {
    fn drop(&mut self) {
        let _ = self.shared.close_reason.set(CloseReason::Local);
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
        // The reader tasks were aborted, so finish their job here.
        self.shared.connection_ended(CloseReason::Local);
    }
}

/// The broker's pending acknowledgement of a publish queued with
/// [`QuicMQClient::start_publish`]. Resolves to the message id the broker
/// assigned, or why it refused.
pub struct PublishAck {
    rx: oneshot::Receiver<Result<MessageId, ClientError>>,
    timeout: Pin<Box<tokio::time::Sleep>>,
    shared: Weak<Shared>,
    request_id: u32,
}

impl std::fmt::Debug for PublishAck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublishAck")
            .field("request_id", &self.request_id)
            .finish_non_exhaustive()
    }
}

impl Future for PublishAck {
    type Output = Result<MessageId, ClientError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(reply) = Pin::new(&mut self.rx).poll(cx) {
            return Poll::Ready(reply.unwrap_or(Err(ClientError::ConnectionClosed)));
        }
        if self.timeout.as_mut().poll(cx).is_ready() {
            if let Some(shared) = self.shared.upgrade() {
                shared.take_pending(self.request_id);
            }
            return Poll::Ready(Err(ClientError::Timeout("publish acknowledgement")));
        }
        Poll::Pending
    }
}

/// What a request-scoped [`Subscriber`] carries besides its channel.
struct Tracked {
    shared: Arc<SubShared>,
    client: Weak<Shared>,
    points: Option<ResumePoints>,
}

/// A handle to one topic subscription.
///
/// Call [`next`](Subscriber::next) to await the next message on the topic.
pub struct Subscriber {
    topic: TopicName,
    rx: mpsc::Receiver<Item>,
    /// For [`QuicMQClient::subscribe_with`] subscriptions.
    tracked: Option<Tracked>,
    /// The last message id returned (or the resume point).
    last_id: Option<MessageId>,
    /// Messages reported lost so far.
    dropped: u64,
}

impl std::fmt::Debug for Subscriber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscriber")
            .field("topic", &self.topic)
            .field("last_id", &self.last_id)
            .finish_non_exhaustive()
    }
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
    /// Once every message received before the end has been returned:
    /// [`ClientError::SubscriptionEnded`] when a request-scoped subscription
    /// ended while the connection stayed open, otherwise
    /// [`ClientError::ConnectionClosed`].
    ///
    /// On an ephemeral topic, messages lost because the subscriber fell
    /// behind are skipped silently here (counted in
    /// [`dropped_messages`](Self::dropped_messages)); use
    /// [`next_event`](Self::next_event) to be told where.
    pub async fn next(&mut self) -> Result<Message, ClientError> {
        loop {
            match self.next_event().await? {
                SubscriptionEvent::Message(message) => return Ok(message),
                SubscriptionEvent::Resync { .. } => {}
            }
        }
    }

    /// Awaits the next message, or the point where messages of an ephemeral
    /// topic were lost because the subscriber fell behind
    /// ([`SubscriptionEvent::Resync`]): the broker dropped them (`RESYNC`) or
    /// this subscription's queue was full. After a resync the subscription
    /// continues; the application should refresh the state the topic
    /// carries.
    ///
    /// # Errors
    ///
    /// As [`next`](Self::next).
    pub async fn next_event(&mut self) -> Result<SubscriptionEvent, ClientError> {
        use tokio::sync::mpsc::error::TryRecvError;

        let item = match self.rx.try_recv() {
            Ok(item) => Some(item),
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => {
                // Losses after everything queued surface once it is drained.
                match self.tracked.as_ref().map(|t| &t.shared) {
                    Some(shared) => match shared.take_pending_drops() {
                        0 => self.rx.recv().await,
                        pending => match self.rx.try_recv() {
                            // Queued meanwhile, so it came before those losses.
                            Ok(item) => {
                                shared.add_pending_drops(pending);
                                Some(item)
                            }
                            Err(_) => Some(Item::Resync(pending)),
                        },
                    },
                    None => self.rx.recv().await,
                }
            }
        };
        match item {
            Some(Item::Message(message)) => {
                self.last_id = Some(message.id);
                if let Some(points) = self.tracked.as_ref().and_then(|t| t.points.as_ref()) {
                    points.record(&self.topic, message.id);
                }
                Ok(SubscriptionEvent::Message(message))
            }
            Some(Item::Resync(dropped)) => {
                self.dropped = self.dropped.saturating_add(dropped);
                Ok(SubscriptionEvent::Resync { dropped })
            }
            None => Err(
                match self.tracked.as_ref().and_then(|t| t.shared.end.get()) {
                    Some(reason) => ClientError::SubscriptionEnded(reason.clone()),
                    None => ClientError::ConnectionClosed,
                },
            ),
        }
    }

    /// How many messages of an ephemeral topic this subscription has lost
    /// so far because it fell behind, as reported by
    /// [`next`](Self::next) and [`next_event`](Self::next_event) when they
    /// reached each loss.
    pub fn dropped_messages(&self) -> u64 {
        self.dropped
    }

    /// The id of the last message [`next`](Self::next) returned — or, before
    /// that, the id the subscription resumed after. Resume after it to
    /// continue without a gap.
    pub fn last_msg_id(&self) -> Option<MessageId> {
        self.last_id
    }

    /// For a request-scoped subscription: `true` when the topic keeps no
    /// history (a resume request was served live).
    pub fn is_ephemeral(&self) -> bool {
        self.tracked
            .as_ref()
            .is_some_and(|t| t.shared.ephemeral.load(Ordering::Relaxed))
    }
}

impl Drop for Subscriber {
    /// A request-scoped subscription that is still active is unsubscribed at
    /// the broker (best effort, without waiting).
    fn drop(&mut self) {
        let Some(tracked) = &self.tracked else {
            return;
        };
        if !tracked.shared.is_active() {
            return;
        }
        if let Some(client) = tracked.client.upgrade() {
            client.uninstall(&tracked.shared);
            tracked.shared.end_with(SubscriptionEndReason::Unsubscribed);
            let _ = client.out_tx.try_send(Frame::Unsubscribe {
                request_id: client.request_id(),
                topic: self.topic.clone(),
            });
        }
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

/// The reason a QUIC connection ended, from quinn's view of it.
fn quic_close_reason(error: &quinn::ConnectionError) -> CloseReason {
    match error {
        quinn::ConnectionError::ApplicationClosed(close) => {
            let code = close.error_code.into_inner();
            match u16::try_from(code) {
                Ok(code) if code != 0 => CloseReason::Broker {
                    code,
                    reason: String::from_utf8_lossy(&close.reason).into_owned(),
                },
                _ => CloseReason::Lost(format!(
                    "closed by the broker: {}",
                    String::from_utf8_lossy(&close.reason)
                )),
            }
        }
        quinn::ConnectionError::LocallyClosed => CloseReason::Local,
        other => CloseReason::Lost(other.to_string()),
    }
}

/// Reads the QUIC control stream: `ERROR`, `PONG` and request replies,
/// `PING` keepalives and `GOAWAY`, plus any `DELIVER` frames that arrive on it
/// (the broker delivers on per-topic uni streams, but routing a stray
/// control-stream `DELIVER` is harmless and future-proof).
async fn control_reader_task(
    mut recv: quinn::RecvStream,
    connection: quinn::Connection,
    shared: Arc<Shared>,
) {
    loop {
        match read_frame(&mut recv).await {
            Ok(frame) => shared.dispatch(frame).await,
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
    // The broker finishes the control stream just before closing the
    // connection; wait briefly for that close to learn its reason.
    let reason = match tokio::time::timeout(CLOSE_REASON_GRACE, connection.closed()).await {
        Ok(error) => quic_close_reason(&error),
        Err(_) => CloseReason::Lost("the broker ended the control stream".to_string()),
    };
    shared.connection_ended(reason);
}

/// Reads every inbound frame of a WebSocket connection.
async fn websocket_reader_task(
    mut reader: websocket::FrameReader<websocket::ClientWsStream>,
    shared: Arc<Shared>,
) {
    let lost = loop {
        match reader.next_frame().await {
            Ok(frame) => shared.dispatch(frame).await,
            Err(ProtocolError::UnexpectedEof) => {
                debug!("broker closed the websocket");
                break "the broker closed the WebSocket".to_string();
            }
            Err(ProtocolError::Io(e)) => {
                debug!(error = %e, "client websocket reader stopping");
                break e.to_string();
            }
            // A single malformed frame does not end the connection.
            Err(e) => debug!(error = %e, "ignoring malformed frame from broker"),
        }
    };
    let reason = match reader.close_frame() {
        Some((code, reason)) => CloseReason::Broker {
            code: *code,
            reason: reason.clone(),
        },
        None => CloseReason::Lost(lost),
    };
    shared.connection_ended(reason);
}

/// Accepts the broker's per-topic delivery streams, reading each in its own
/// task so topics never block one another.
async fn acceptor_task(connection: quinn::Connection, shared: Arc<Shared>) {
    loop {
        match connection.accept_uni().await {
            Ok(recv) => {
                // Each delivery stream is independent; read it in its own task.
                // Fire-and-forget: the task ends when the stream finishes or the
                // connection closes, so we do not retain its handle.
                tokio::spawn(delivery_reader_task(recv, Arc::clone(&shared)));
            }
            Err(e) => {
                // The connection closed: no more delivery streams will arrive.
                debug!(error = %e, "client acceptor stopping");
                break;
            }
        }
    }
}

/// Reads one per-topic delivery stream until it ends.
///
/// A stream that starts with `SUBSCRIBE_OK` belongs to that request-scoped
/// subscription: its deliveries and its final `SUBSCRIPTION_END` go to that
/// subscription only, however the topic's route changes meanwhile. Other
/// streams (plain subscriptions) are routed by topic.
async fn delivery_reader_task(mut recv: quinn::RecvStream, shared: Arc<Shared>) {
    let mut bound: Option<Arc<SubShared>> = None;
    loop {
        match read_frame(&mut recv).await {
            Ok(Frame::SubscribeOk {
                request_id,
                ephemeral,
                ..
            }) if bound.is_none() => {
                bound = shared.subscribed(request_id, ephemeral);
                if bound.is_none() {
                    // Nobody waits for it: ignore the rest of the stream.
                    return;
                }
            }
            Ok(Frame::Deliver {
                msg_id,
                topic,
                content_type,
                priority,
                payload,
            }) => {
                let message = Message::new(msg_id, topic, content_type, priority, payload, 0);
                match &bound {
                    Some(sub) => shared.deliver(sub, message),
                    None => shared.route_plain(message),
                }
            }
            Ok(Frame::Resync { dropped, .. }) => {
                if let Some(sub) = &bound {
                    shared.resync(sub, dropped);
                }
            }
            Ok(Frame::SubscriptionEnd { code, reason, .. }) => {
                if let Some(sub) = bound.take() {
                    shared.uninstall(&sub);
                    sub.end_with(SubscriptionEndReason::Broker { code, reason });
                }
            }
            // Anything else is protocol noise we ignore without tearing the
            // stream down.
            Ok(other) => debug!(frame = other.name(), "ignoring frame on delivery stream"),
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

#[cfg(test)]
mod tests {
    use quicmq_core::{ContentType, ErrorCode, Priority};

    use super::*;

    fn topic() -> TopicName {
        TopicName::new("eph.chat").expect("valid topic")
    }

    fn message(id: u64) -> Message {
        Message::new(
            MessageId(id),
            topic(),
            ContentType::Raw,
            Priority::Normal,
            Bytes::new(),
            0,
        )
    }

    /// A shared client state with one live, ephemeral, request-scoped
    /// subscription whose queue holds `capacity` items.
    fn tracked(capacity: usize) -> (Arc<Shared>, Subscriber) {
        let (out_tx, _out_rx) = mpsc::channel(8);
        let (err_tx, _err_rx) = mpsc::channel(8);
        let shared = Shared::new(out_tx, err_tx);
        let (tx, rx) = mpsc::channel(capacity);
        let sub = Arc::new(SubShared {
            topic: topic(),
            tx: Mutex::new(Some(tx)),
            pending_drops: AtomicU64::new(0),
            end: OnceLock::new(),
            ephemeral: AtomicBool::new(true),
        });
        shared.install(&sub);
        let subscriber = Subscriber {
            topic: topic(),
            rx,
            tracked: Some(Tracked {
                shared: sub,
                client: Arc::downgrade(&shared),
                points: None,
            }),
            last_id: None,
            dropped: 0,
        };
        (shared, subscriber)
    }

    async fn event(subscriber: &mut Subscriber) -> SubscriptionEvent {
        tokio::time::timeout(Duration::from_secs(1), subscriber.next_event())
            .await
            .expect("an event")
            .expect("not ended")
    }

    #[tokio::test]
    async fn a_broker_resync_reaches_the_subscriber_in_place() {
        let (shared, mut subscriber) = tracked(16);
        shared
            .dispatch(Frame::Deliver {
                msg_id: MessageId(1),
                topic: topic(),
                content_type: ContentType::Raw,
                priority: Priority::Normal,
                payload: Bytes::new(),
            })
            .await;
        shared
            .dispatch(Frame::Resync {
                topic: topic(),
                dropped: 7,
            })
            .await;
        shared
            .dispatch(Frame::Deliver {
                msg_id: MessageId(9),
                topic: topic(),
                content_type: ContentType::Raw,
                priority: Priority::Normal,
                payload: Bytes::new(),
            })
            .await;
        assert!(
            matches!(event(&mut subscriber).await, SubscriptionEvent::Message(m) if m.id == MessageId(1))
        );
        assert_eq!(
            event(&mut subscriber).await,
            SubscriptionEvent::Resync { dropped: 7 }
        );
        assert!(
            matches!(event(&mut subscriber).await, SubscriptionEvent::Message(m) if m.id == MessageId(9))
        );
        assert_eq!(subscriber.dropped_messages(), 7);
    }

    #[tokio::test]
    async fn messages_dropped_on_a_full_queue_are_reported_where_they_were_lost() {
        let (shared, mut subscriber) = tracked(2);
        let sub = match lock(&shared.routes).get(&topic()) {
            Some(Route::Tracked(sub)) => Arc::clone(sub),
            _ => panic!("route installed"),
        };
        for id in 0..5 {
            shared.deliver(&sub, message(id));
        }
        // Two fit; three were dropped after them.
        assert!(
            matches!(event(&mut subscriber).await, SubscriptionEvent::Message(m) if m.id == MessageId(0))
        );
        assert!(
            matches!(event(&mut subscriber).await, SubscriptionEvent::Message(m) if m.id == MessageId(1))
        );
        assert_eq!(
            event(&mut subscriber).await,
            SubscriptionEvent::Resync { dropped: 3 }
        );
        // A later loss is reported before the next message that fits.
        shared.deliver(&sub, message(5));
        shared.deliver(&sub, message(6));
        shared.deliver(&sub, message(7));
        shared.resync(&sub, 4);
        assert!(
            matches!(event(&mut subscriber).await, SubscriptionEvent::Message(m) if m.id == MessageId(5))
        );
        assert!(
            matches!(event(&mut subscriber).await, SubscriptionEvent::Message(m) if m.id == MessageId(6))
        );
        assert_eq!(
            event(&mut subscriber).await,
            SubscriptionEvent::Resync { dropped: 5 }
        );
        shared.deliver(&sub, message(8));
        assert_eq!(subscriber.next().await.expect("message").id, MessageId(8));
        assert_eq!(subscriber.dropped_messages(), 8);
    }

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
