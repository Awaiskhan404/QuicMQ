//! Per-connection handling: reads commands, fans out deliveries.
//!
//! Each accepted QUIC connection is served by one [`ConnectionHandler`].
//!
//! The **control stream** is the single bidirectional stream the client opens
//! on connect. It carries `SUBSCRIBE`, `PUBLISH`, `ACK`, `REPLAY`, `PING`,
//! `PONG`, and `ERROR` — everything except message delivery.
//!
//! Each `SUBSCRIBE` opens a **dedicated unidirectional stream** from broker to
//! client for that topic. Every `DELIVER` for the topic — live fan-out and
//! `REPLAY` history alike — travels on that stream. This is the head-of-line-
//! blocking elimination: a slow consumer on topic A backs up only topic A's
//! stream, never topic B's.
//!
//! Per topic, three concerns cooperate:
//! - the **forwarder task** waits on the topic's broadcast receiver and turns
//!   each live [`Message`] into a `DELIVER` frame;
//! - the **delivery-writer task** owns the topic's [`quinn::SendStream`] and
//!   serializes every outbound frame (live and replayed) onto it;
//! - the **command loop** (shared across all topics) drives `REPLAY` history
//!   into the same delivery channel so replayed and live messages stay ordered.
//!
//! ## Reconnect identity (Phase 2 limitation)
//!
//! Phase 2 does not track subscriber identity across connections. A new
//! connection is an entirely new set of subscribers with fresh `SubscriberId`s
//! and no memory of what a previous connection acknowledged. After a reconnect
//! the client is responsible for re-subscribing and sending `REPLAY` with its
//! own last-acked id to resume the stream. Durable, server-side reconnect
//! identity (resuming automatically from stored acks) is Phase 3 scope.

use std::collections::HashMap;
use std::sync::Arc;

use futures::StreamExt;
use quicmq_core::{ErrorCode, Frame, MessageId, ProtocolError, TopicName};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info_span, warn, Instrument};
use uuid::Uuid;

use crate::auth::{Authenticator, ConnectionInfo, Principal};
use crate::config::BrokerConfig;
use crate::control::{ConnCommand, ConnectionRegistry, COMMAND_CAPACITY};
use crate::cursor::{Cursor, Next};
use crate::delivery::DeliveryClass;
use crate::error::BrokerError;
use crate::fanout::SharedMessage;
use crate::hooks::Hooks;
use crate::lifecycle::CloseReason;
use crate::metrics::{self as broker_metrics};
use crate::rate_limit::{Limited, PublishLimiter, PublishRateLimiter, Stage};
use crate::registry::{Registry, SubscribeMode, SubscriberId};
use crate::transport::{
    delivery_writer_task, is_disconnect, quic_control_writer_task, ControlReader, DeliveryOpener,
    FrameSender, TransportKind,
};
use crate::websocket::CloseCell;

/// Capacity of each topic's delivery channel feeding its uni-stream writer.
///
/// Bounds how many frames may queue for one topic's dedicated stream before its
/// producers (forwarder, replay) must wait, providing per-topic backpressure
/// toward a slow client without affecting other topics.
const DELIVERY_CAPACITY: usize = 256;

/// Capacity of an ephemeral topic's delivery channel.
///
/// Deliberately small: an ephemeral subscriber's real buffer is its
/// drop-oldest queue in the registry, and every slot here is a message that can
/// no longer be superseded by a newer one when the client falls behind.
const EPHEMERAL_DELIVERY_CAPACITY: usize = 8;

/// Capacity of the control stream's outbound frame channel.
const CONTROL_CAPACITY: usize = 256;

/// Capacity of the channel on which forwarders report subscriptions the
/// broker ended (topic closed or deleted, subscription revoked).
const ENDED_CAPACITY: usize = 64;

/// How long teardown waits for the control writer to flush queued frames (for
/// example a final `ERROR`) before abandoning it.
const WRITER_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The longest connection-close reason sent with a QUIC close, in bytes.
const MAX_CLOSE_REASON: usize = 200;

/// Broker-wide state shared by every connection handler.
pub(crate) struct BrokerContext {
    pub(crate) registry: Arc<Registry>,
    pub(crate) config: Arc<BrokerConfig>,
    /// When set, every connection must authenticate before anything else.
    pub(crate) authenticator: Option<Arc<dyn Authenticator>>,
    /// Lifecycle and authorization callbacks.
    pub(crate) hooks: Arc<dyn Hooks>,
    /// Live connections, for embedder control.
    pub(crate) connections: Arc<ConnectionRegistry>,
    /// The token buckets of [`BrokerConfig::publish_limits`].
    pub(crate) publish_limits: Arc<PublishLimiter>,
}

/// Guarantees [`Hooks::on_disconnect`] runs exactly once for a connection that
/// received [`Hooks::on_connect`].
///
/// Teardown calls [`fire`](Self::fire). If the connection's future is dropped
/// before teardown runs — its task aborted, or the runtime shutting down — the
/// `Drop` impl spawns the callback instead, when a runtime is still available.
struct DisconnectGuard {
    hooks: Arc<dyn Hooks>,
    principal: Principal,
    info: ConnectionInfo,
    fired: bool,
}

impl DisconnectGuard {
    async fn fire(mut self) {
        self.fired = true;
        self.hooks.on_disconnect(&self.principal, &self.info).await;
    }
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        if self.fired {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let hooks = Arc::clone(&self.hooks);
            let principal = self.principal.clone();
            let info = self.info.clone();
            runtime.spawn(async move { hooks.on_disconnect(&principal, &info).await });
        }
    }
}

/// The transport-specific pieces a connection is served over.
///
/// Built by a transport entry point ([`ConnectionHandler::run_quic`] or
/// [`ConnectionHandler::run_websocket`]) and then consumed by the
/// transport-neutral [`ConnectionHandler::serve`].
struct Session {
    /// Inbound frames from the client.
    reader: ControlReader,
    /// Outbound control frames, drained by `writer`.
    out_tx: FrameSender,
    /// The task owning the control channel's send side.
    writer: tokio::task::JoinHandle<()>,
    /// Opens one delivery sink per subscription.
    deliveries: DeliveryOpener,
    /// The QUIC connection, so a failed authentication can close it with a
    /// reason. `None` for WebSocket, whose writer sends a close frame itself.
    quic: Option<quinn::Connection>,
    /// Over WebSocket, the code and reason the writer closes with.
    ws_close: Option<CloseCell>,
    /// Facts about the connection for the authenticator.
    info: ConnectionInfo,
    /// When authentication (if required) must have completed.
    auth_deadline: tokio::time::Instant,
}

/// Mutable per-connection state owned by the command loop.
struct ConnState {
    /// Who this connection is, fixed for its lifetime.
    principal: Principal,
    /// Whether the client has been sent `AUTH_OK`; at most one per connection.
    auth_acknowledged: bool,
    /// One entry per active topic subscription on this connection.
    subscriptions: HashMap<TopicName, Subscription>,
    /// A per-connection publish rate limiter, present only when the broker is
    /// configured with a default rate limit. Owned here and never shared, so
    /// the single-threaded poll-based driving in `handle_publish` is sound.
    rate_limiter: Option<PublishRateLimiter>,
    /// Set once the client sends any request-scoped frame. Such a client
    /// understands the broker-initiated frames (`GOAWAY`).
    request_scoped: bool,
    /// Handed to each forwarder, to report a subscription the broker ended.
    ended_tx: mpsc::Sender<Ended>,
    /// Drained by the command loop, which then drops the subscription.
    ended_rx: mpsc::Receiver<Ended>,
    /// Commands from the embedding application ([`ConnectionRegistry`]).
    commands: mpsc::Receiver<ConnCommand>,
}

/// Why the command loop stopped.
enum LoopExit {
    /// The client went away.
    ClientGone,
    /// The broker is shutting down.
    Shutdown,
    /// The embedding application closed the connection.
    Closed(CloseReason),
}

/// One `PUBLISH` or `PUBLISH_REQ`.
struct PublishRequest {
    /// `Some` for a `PUBLISH_REQ`.
    request_id: Option<u32>,
    topic: TopicName,
    content_type: quicmq_core::ContentType,
    priority: quicmq_core::Priority,
    payload: bytes::Bytes,
}

/// A subscription whose forwarder stopped because the broker ended it.
struct Ended {
    topic: TopicName,
    subscriber_id: SubscriberId,
}

/// The result of the authentication step.
enum AuthOutcome {
    /// The token was verified; the connection is bound to this principal.
    Accepted(Principal),
    /// Authentication failed; the reason is sent to the client before the
    /// connection is closed.
    Rejected(String),
    /// The peer went away, or the broker is shutting down.
    Gone,
}

/// Per-topic subscription state held by the command loop.
struct Subscription {
    /// This subscriber's slot id, used to record `ACK`s in the registry.
    subscriber_id: SubscriberId,
    /// The topic this subscription is for, retained so teardown can decrement
    /// the per-topic `active_subscriptions` gauge.
    topic: TopicName,
    /// Feeds the topic's dedicated unidirectional delivery stream. Both the
    /// live forwarder and `REPLAY` send `DELIVER` frames here.
    delivery_tx: FrameSender,
    /// The live-fan-out forwarder task.
    forwarder: tokio::task::JoinHandle<()>,
    /// The task owning the uni `SendStream`.
    writer: tokio::task::JoinHandle<()>,
}

impl Subscription {
    /// Aborts the subscription's tasks and removes its slot from the registry.
    ///
    /// Dropping `delivery_tx` lets the writer finish its stream cleanly once the
    /// forwarder is gone; removing the registry slot drops the priority senders
    /// so a later publish no longer counts this subscriber; and the gauge is
    /// decremented to mirror the increment at subscribe time.
    fn shutdown(self, registry: &Registry) {
        self.forwarder.abort();
        drop(self.delivery_tx);
        self.writer.abort();
        registry.unsubscribe(&self.topic, self.subscriber_id);
        broker_metrics::subscription_closed(registry.metric_labels(), self.topic.as_str());
    }

    /// Drops a subscription the broker ended, whose forwarder has already
    /// returned. Unlike [`shutdown`](Self::shutdown) the writer is left to
    /// flush what is queued — the last messages and, for a request-scoped
    /// subscription, its `SUBSCRIPTION_END` — and then finish the stream; it
    /// ends on its own once the last sender is gone.
    fn finish(self, registry: &Registry) {
        drop(self.delivery_tx);
        registry.unsubscribe(&self.topic, self.subscriber_id);
        broker_metrics::subscription_closed(registry.metric_labels(), self.topic.as_str());
    }
}

/// Handles a single client connection for its entire lifetime.
pub(crate) struct ConnectionHandler {
    ctx: Arc<BrokerContext>,
    cancel: CancellationToken,
    /// A per-connection identifier, generated on accept. Used both as a tracing
    /// span field and as the `subscriber_id` metric label for this connection's
    /// deliveries.
    connection_id: Uuid,
}

impl ConnectionHandler {
    /// Creates a handler bound to the shared broker context and a child
    /// cancellation token derived from the broker's. A fresh `connection_id` is
    /// minted for tracing and metrics.
    pub(crate) fn new(ctx: Arc<BrokerContext>, cancel: CancellationToken) -> Self {
        Self {
            ctx,
            cancel,
            connection_id: Uuid::new_v4(),
        }
    }

    /// When a connection accepted now must have finished authenticating.
    fn auth_deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.ctx.config.auth_timeout
    }

    /// Serves a QUIC connection until the client disconnects or the broker
    /// shuts down.
    ///
    /// Errors that are part of normal operation — the client closing the
    /// connection, a stream finishing — are logged at debug level and not
    /// propagated, so one client's disconnect never tears down the broker.
    ///
    /// The whole connection lifetime runs inside a `connection::run` span
    /// carrying the `connection_id`, so every event and child span emitted while
    /// serving this client is attributed to it.
    pub(crate) async fn run_quic(self, connection: quinn::Connection) {
        let peer = connection.remote_address();
        let span = info_span!(
            "connection::run",
            connection_id = %self.connection_id,
            %peer,
            transport = TransportKind::Quic.as_str(),
        );
        async move {
            // The connection is now accepted and being served; account it in the
            // active-connections gauge for its whole lifetime.
            broker_metrics::connection_opened();
            debug!("connection opened");
            let result = self.serve_quic(connection).await;
            broker_metrics::connection_closed();
            match result {
                Ok(()) => debug!("connection closed cleanly"),
                Err(e) => debug!(error = %e, "connection ended"),
            }
        }
        .instrument(span)
        .await
    }

    /// Accepts the QUIC control stream and serves the connection over it.
    async fn serve_quic(&self, connection: quinn::Connection) -> Result<(), ConnError> {
        // With an authenticator, the clock starts now: a peer that never even
        // opens its control stream must not hold the connection open.
        let auth_deadline = self.auth_deadline();
        let auth_required = self.ctx.authenticator.is_some();

        // The control stream: a single bidi stream the client opens on connect.
        // Accepting it is a distinct lifecycle event, traced under its own span.
        // `Ok(None)` is clean cancellation before the stream opened.
        let accept_span = info_span!("connection::accept", connection_id = %self.connection_id);
        let accepted = async {
            let result: Result<Option<(quinn::SendStream, quinn::RecvStream)>, ConnError> =
                tokio::select! {
                    accepted = connection.accept_bi() => {
                        let pair = accepted?;
                        debug!("control stream accepted");
                        Ok(Some(pair))
                    }
                    _ = self.cancel.cancelled() => Ok(None),
                    _ = tokio::time::sleep_until(auth_deadline), if auth_required => {
                        debug!("authentication timed out before the control stream opened");
                        broker_metrics::auth_failed("timeout");
                        close_quic(
                            &connection,
                            ErrorCode::AuthenticationFailed.as_u16(),
                            "authentication timed out",
                        );
                        Ok(None)
                    }
                };
            result
        }
        .instrument(accept_span)
        .await?;

        let (send, recv) = match accepted {
            Some(pair) => pair,
            None => return Ok(()),
        };
        let info = ConnectionInfo::new(
            self.connection_id,
            TransportKind::Quic,
            connection.remote_address(),
        );

        // A writer task owns the control send stream; the command loop and
        // PING/PONG/ERROR replies write by sending frames down this channel.
        let (out_tx, out_rx) = FrameSender::channel(CONTROL_CAPACITY);
        // The writer is not tied to the connection's token: it stops when the
        // channel closes, after flushing a final GOAWAY or ERROR (bounded by
        // `finish`).
        let writer = tokio::spawn(quic_control_writer_task(send, out_rx));

        self.serve(Session {
            reader: ControlReader::Quic(recv),
            out_tx,
            writer,
            deliveries: DeliveryOpener::Quic(connection.clone()),
            quic: Some(connection),
            ws_close: None,
            info,
            auth_deadline,
        })
        .await
    }

    /// Serves a WebSocket connection: completes the (optional) TLS and the
    /// WebSocket handshakes within `config.handshake_timeout`, then serves the
    /// same protocol as [`run_quic`](Self::run_quic) over it.
    pub(crate) async fn run_websocket(
        self,
        stream: tokio::net::TcpStream,
        peer: std::net::SocketAddr,
        config: crate::config::WebSocketConfig,
        acceptor: Option<tokio_rustls::TlsAcceptor>,
    ) {
        let span = info_span!(
            "connection::run",
            connection_id = %self.connection_id,
            %peer,
            transport = TransportKind::WebSocket.as_str(),
        );
        async move {
            let handshake = tokio::select! {
                result = tokio::time::timeout(
                    config.handshake_timeout,
                    crate::websocket::handshake(
                        stream,
                        acceptor.as_ref(),
                        self.ctx.config.inbound_frame_limit(),
                    ),
                ) => result,
                _ = self.cancel.cancelled() => return,
            };
            let ws = match handshake {
                Ok(Ok(ws)) => ws,
                Ok(Err(e)) => {
                    debug!(error = %e, "websocket handshake failed");
                    return;
                }
                Err(_) => {
                    debug!("websocket handshake timed out");
                    return;
                }
            };

            broker_metrics::connection_opened();
            debug!("connection opened");
            let auth_deadline = self.auth_deadline();

            let (sink, stream) = ws.split();
            let (out_tx, out_rx) = FrameSender::channel(CONTROL_CAPACITY);
            let close = CloseCell::default();
            let writer = tokio::spawn(crate::websocket::writer_task(
                sink,
                out_rx,
                config.ping_interval,
                close.clone(),
            ));
            let deliveries = DeliveryOpener::Shared(out_tx.clone());
            let result = self
                .serve(Session {
                    reader: ControlReader::WebSocket(crate::websocket::WsReader::new(
                        stream,
                        config.idle_timeout,
                    )),
                    out_tx,
                    writer,
                    deliveries,
                    quic: None,
                    ws_close: Some(close),
                    info: ConnectionInfo::new(self.connection_id, TransportKind::WebSocket, peer),
                    auth_deadline,
                })
                .await;

            broker_metrics::connection_closed();
            match result {
                Ok(()) => debug!("connection closed cleanly"),
                Err(e) => debug!(error = %e, "connection ended"),
            }
        }
        .instrument(span)
        .await
    }

    /// Serves an established session, whatever its transport, until the client
    /// disconnects or the broker shuts down.
    ///
    /// With an authenticator configured the first frame must be a valid
    /// `AUTH`; otherwise the client is told why and the connection is closed.
    async fn serve(&self, session: Session) -> Result<(), ConnError> {
        let Session {
            mut reader,
            out_tx,
            writer,
            deliveries,
            quic,
            ws_close,
            info,
            auth_deadline,
        } = session;

        let authenticated = match &self.ctx.authenticator {
            Some(authenticator) => {
                let outcome = self
                    .authenticate(authenticator.as_ref(), &mut reader, &info, auth_deadline)
                    .await;
                match outcome {
                    AuthOutcome::Accepted(principal) => Some(principal),
                    AuthOutcome::Rejected(reason) => {
                        let _ = out_tx
                            .send(Frame::Error {
                                code: ErrorCode::AuthenticationFailed,
                                message: reason.clone(),
                                request_id: None,
                            })
                            .await;
                        // Drain the ERROR to the client before closing, so it
                        // learns why rather than seeing a bare disconnect.
                        self.finish(out_tx, deliveries, writer).await;
                        if let Some(connection) = &quic {
                            close_quic(
                                connection,
                                ErrorCode::AuthenticationFailed.as_u16(),
                                &reason,
                            );
                        }
                        return Ok(());
                    }
                    AuthOutcome::Gone => {
                        self.finish(out_tx, deliveries, writer).await;
                        return Ok(());
                    }
                }
            }
            None => None,
        };

        let auth_acknowledged = authenticated.is_some();
        let principal = authenticated.unwrap_or_else(Principal::anonymous);

        // The connection is now bound to its principal. It is registered for
        // embedder control first, so a hook may already close it (commands
        // wait in the queue until the command loop starts). Lifecycle hooks
        // run before the client is acknowledged, so when `connect` returns on
        // the client, `on_connect` has completed.
        let (command_tx, commands) = mpsc::channel(COMMAND_CAPACITY);
        self.ctx
            .connections
            .register(&info, principal.id(), command_tx, self.cancel.clone());
        self.ctx.hooks.on_connect(&principal, &info).await;
        let disconnect = DisconnectGuard {
            hooks: Arc::clone(&self.ctx.hooks),
            principal: principal.clone(),
            info,
            fired: false,
        };

        if auth_acknowledged {
            let _ = out_tx
                .send(Frame::AuthOk {
                    principal_id: principal.id().to_string(),
                })
                .await;
        }

        let (ended_tx, ended_rx) = mpsc::channel(ENDED_CAPACITY);
        let mut state = ConnState {
            principal,
            auth_acknowledged,
            subscriptions: HashMap::new(),
            rate_limiter: self
                .ctx
                .config
                .default_rate_limit
                .as_ref()
                .map(PublishRateLimiter::new),
            request_scoped: false,
            ended_tx,
            ended_rx,
            commands,
        };

        let result = self
            .command_loop(&mut reader, &out_tx, &deliveries, &mut state)
            .await;
        self.ctx.connections.deregister(self.connection_id);

        // Tear down: stop each subscription's tasks, then end the control
        // writer, which flushes a final GOAWAY or ERROR first.
        for (_, sub) in state.subscriptions.drain() {
            sub.shutdown(&self.ctx.registry);
        }
        let close = match &result {
            Ok(LoopExit::Closed(reason)) => Some(reason.clone()),
            Ok(LoopExit::Shutdown) => Some(CloseReason::shutting_down()),
            Ok(LoopExit::ClientGone) | Err(_) => None,
        };
        if let (Some(close), Some(cell)) = (&close, &ws_close) {
            cell.set(close.code(), close.reason());
        }
        self.finish(out_tx, deliveries, writer).await;
        if let (Some(close), Some(connection)) = (&close, &quic) {
            close_quic(connection, close.code(), close.reason());
        }
        disconnect.fire().await;
        result.map(|_| ())
    }

    /// Ends the control writer — letting it flush anything queued, bounded by
    /// [`WRITER_DRAIN_TIMEOUT`] — and stops every task this connection spawned.
    async fn finish(
        &self,
        out_tx: FrameSender,
        deliveries: DeliveryOpener,
        mut writer: tokio::task::JoinHandle<()>,
    ) {
        drop(out_tx);
        drop(deliveries);
        if tokio::time::timeout(WRITER_DRAIN_TIMEOUT, &mut writer)
            .await
            .is_err()
        {
            writer.abort();
        }
        self.cancel.cancel();
    }

    /// Waits for the connection's first frame, which must be `AUTH`, and asks
    /// the authenticator to verify it — all before `deadline`.
    async fn authenticate(
        &self,
        authenticator: &dyn Authenticator,
        reader: &mut ControlReader,
        info: &ConnectionInfo,
        deadline: tokio::time::Instant,
    ) -> AuthOutcome {
        let max_token = u32::try_from(self.ctx.config.max_auth_token_bytes).unwrap_or(u32::MAX);
        let first = tokio::select! {
            read = tokio::time::timeout_at(deadline, reader.read_frame(max_token)) => read,
            _ = self.cancel.cancelled() => return AuthOutcome::Gone,
        };
        let token = match first {
            Err(_elapsed) => return reject("timeout", "authentication timed out".to_string()),
            Ok(Ok(Frame::Auth { token })) => token,
            Ok(Ok(other)) => {
                return reject(
                    "protocol",
                    format!(
                        "authentication required: expected AUTH as the first frame, got {}",
                        command_name(&other)
                    ),
                )
            }
            Ok(Err(ProtocolError::UnexpectedEof)) => return AuthOutcome::Gone,
            Ok(Err(ProtocolError::Io(e))) if is_disconnect(&e) => return AuthOutcome::Gone,
            Ok(Err(ProtocolError::FrameTooLarge(len, max))) => {
                return reject(
                    "protocol",
                    format!("first frame of {len} bytes exceeds the {max}-byte AUTH limit"),
                )
            }
            Ok(Err(e)) => return reject("protocol", format!("malformed first frame: {e}")),
        };

        let verdict = tokio::select! {
            verdict = tokio::time::timeout_at(deadline, authenticator.authenticate(&token, info)) => verdict,
            _ = self.cancel.cancelled() => return AuthOutcome::Gone,
        };
        match verdict {
            Err(_elapsed) => reject("timeout", "authentication timed out".to_string()),
            Ok(Err(e)) => reject("rejected", e.reason().to_string()),
            Ok(Ok(principal)) => {
                debug!(principal = principal.id(), "authenticated");
                AuthOutcome::Accepted(principal)
            }
        }
    }

    /// Reads and dispatches frames until the stream ends, shutdown fires or
    /// the embedding application closes the connection.
    async fn command_loop(
        &self,
        reader: &mut ControlReader,
        out_tx: &FrameSender,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<LoopExit, ConnError> {
        let frame_limit = self.ctx.config.inbound_frame_limit();
        loop {
            let frame = tokio::select! {
                read = reader.read_frame(frame_limit) => read,
                ended = state.ended_rx.recv() => {
                    // `state` holds a sender, so this never yields `None`.
                    if let Some(ended) = ended {
                        self.drop_ended(ended, state);
                    }
                    continue;
                }
                command = state.commands.recv() => {
                    // The registry holds a sender until the loop ends.
                    match command {
                        Some(ConnCommand::Close(reason)) => {
                            debug!(code = reason.code(), reason = reason.reason(), "closed by the embedder");
                            broker_metrics::connection_closed_by_embedder();
                            if state.request_scoped {
                                let _ = out_tx
                                    .send(Frame::GoAway {
                                        code: reason.code(),
                                        reason: reason.reason().to_string(),
                                    })
                                    .await;
                            }
                            return Ok(LoopExit::Closed(reason));
                        }
                        Some(ConnCommand::DropSubscription { topic, end }) => {
                            if let Some(sub) = state.subscriptions.get(&topic) {
                                debug!(%topic, "subscription dropped by the embedder");
                                // The forwarder delivers what is queued, then
                                // the end, and reports back like any end.
                                self.ctx
                                    .registry
                                    .end_subscriber(&topic, sub.subscriber_id, end);
                            }
                        }
                        None => {}
                    }
                    continue;
                }
                _ = self.cancel.cancelled() => {
                    // Graceful broker shutdown: tell the client and stop.
                    let goodbye = if state.request_scoped {
                        let close = CloseReason::shutting_down();
                        Frame::GoAway {
                            code: close.code(),
                            reason: close.reason().to_string(),
                        }
                    } else {
                        Frame::Error {
                            code: ErrorCode::MalformedFrame,
                            message: "broker shutting down".to_string(),
                            request_id: None,
                        }
                    };
                    let _ = out_tx.send(goodbye).await;
                    return Ok(LoopExit::Shutdown);
                }
            };

            match frame {
                Ok(frame) => self.handle_frame(frame, out_tx, deliveries, state).await?,
                // The client closing the connection — a clean EOF or a transport
                // I/O error signalling the connection is gone — is a normal
                // event, not a protocol violation. Log at debug and exit
                // cleanly; do not try to send an ERROR frame down a dead stream.
                Err(ProtocolError::UnexpectedEof) => {
                    debug!("client disconnected");
                    return Ok(LoopExit::ClientGone);
                }
                Err(ProtocolError::Io(e)) if is_disconnect(&e) => {
                    debug!(error = %e, "client disconnected");
                    return Ok(LoopExit::ClientGone);
                }
                // The frame's body was not read, so the stream cannot be
                // parsed any further: tell the client why and close.
                Err(ProtocolError::FrameTooLarge(len, max)) => {
                    warn!(
                        len,
                        max, "closing a connection that sent an oversized frame"
                    );
                    broker_metrics::oversized_frame();
                    let reason = format!("frame of {len} bytes exceeds the {max}-byte limit");
                    send_error(out_tx, ErrorCode::PayloadTooLarge, reason.clone(), None).await;
                    let close = CloseReason::protocol(ErrorCode::PayloadTooLarge, reason);
                    if state.request_scoped {
                        let _ = out_tx
                            .send(Frame::GoAway {
                                code: close.code(),
                                reason: close.reason().to_string(),
                            })
                            .await;
                    }
                    return Ok(LoopExit::Closed(close));
                }
                Err(e) => {
                    // A genuine protocol error (unknown frame type, bad length
                    // prefix, invalid topic) is the client's fault but not fatal
                    // to the broker: report it and keep serving.
                    warn!(error = %e, "rejecting malformed frame");
                    let _ = out_tx
                        .send(Frame::Error {
                            code: e.code(),
                            message: e.to_string(),
                            request_id: None,
                        })
                        .await;
                }
            }
        }
    }

    /// Drops the subscription a forwarder reported as ended by the broker,
    /// unless it has since been replaced.
    fn drop_ended(&self, ended: Ended, state: &mut ConnState) {
        let current = state
            .subscriptions
            .get(&ended.topic)
            .is_some_and(|sub| sub.subscriber_id == ended.subscriber_id);
        if current {
            if let Some(sub) = state.subscriptions.remove(&ended.topic) {
                debug!(topic = %ended.topic, "subscription ended by the broker");
                sub.finish(&self.ctx.registry);
            }
        }
    }

    /// Acts on a single decoded frame.
    ///
    /// Each command is handled inside a `connection::handle_command` span whose
    /// `command` field names the frame type and whose `topic` field, where the
    /// frame carries one, identifies the target topic.
    async fn handle_frame(
        &self,
        frame: Frame,
        out_tx: &FrameSender,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        let span = info_span!(
            "connection::handle_command",
            command = command_name(&frame),
            topic = frame_topic(&frame),
        );
        self.dispatch_frame(frame, out_tx, deliveries, state)
            .instrument(span)
            .await
    }

    /// Dispatches a decoded frame to its handler. Separated from
    /// [`handle_frame`](Self::handle_frame) so the span wraps the whole dispatch.
    async fn dispatch_frame(
        &self,
        frame: Frame,
        out_tx: &FrameSender,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        match frame {
            Frame::Subscribe { topic } => {
                self.handle_subscribe(topic, out_tx, deliveries, state)
                    .await?;
            }
            Frame::Publish {
                topic,
                content_type,
                priority,
                payload,
            } => {
                let publish = PublishRequest {
                    request_id: None,
                    topic,
                    content_type,
                    priority,
                    payload,
                };
                self.handle_publish(publish, out_tx, state).await?;
            }
            Frame::PublishReq {
                request_id,
                topic,
                content_type,
                priority,
                payload,
            } => {
                state.request_scoped = true;
                let publish = PublishRequest {
                    request_id: Some(request_id),
                    topic,
                    content_type,
                    priority,
                    payload,
                };
                self.handle_publish(publish, out_tx, state).await?;
            }
            Frame::SubscribeReq {
                request_id,
                topic,
                resume_after,
            } => {
                self.handle_subscribe_req(
                    request_id,
                    topic,
                    resume_after,
                    out_tx,
                    deliveries,
                    state,
                )
                .await?;
            }
            Frame::Unsubscribe { request_id, topic } => {
                self.handle_unsubscribe(request_id, topic, out_tx, state)
                    .await;
            }
            Frame::Ack { msg_id } => {
                self.handle_ack(msg_id, &state.subscriptions);
            }
            Frame::Replay { topic, from } => {
                self.handle_replay(topic, from, out_tx, &state.principal, &state.subscriptions)
                    .await?;
            }
            // An application-level keepalive: reply with a PONG on the control
            // stream so the client can confirm liveness.
            Frame::Ping => {
                let _ = out_tx.send(Frame::Pong).await;
            }
            // A PONG is just a keepalive reply (a client may answer a broker
            // PING). Ignore it rather than treating it as a protocol error.
            Frame::Pong => {
                debug!("received pong keepalive");
            }
            // The broker is the receiver, never the sender, of these frames.
            // A client sending them is misbehaving; reject without disconnecting.
            Frame::Deliver { .. }
            | Frame::Error { .. }
            | Frame::AuthOk { .. }
            | Frame::SubscribeOk { .. }
            | Frame::UnsubscribeOk { .. }
            | Frame::PublishOk { .. }
            | Frame::SubscriptionEnd { .. }
            | Frame::GoAway { .. }
            | Frame::Resync { .. } => {
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: "client sent a broker-only frame type".to_string(),
                        request_id: None,
                    })
                    .await;
            }
            // Without an authenticator a client may still send AUTH (for
            // example one configured with a token for another deployment):
            // acknowledge it once with the anonymous principal so its connect
            // completes. Any further AUTH is a protocol error; the principal
            // is fixed for the connection's lifetime.
            Frame::Auth { .. } => {
                if self.ctx.authenticator.is_none() && !state.auth_acknowledged {
                    state.auth_acknowledged = true;
                    let _ = out_tx
                        .send(Frame::AuthOk {
                            principal_id: state.principal.id().to_string(),
                        })
                        .await;
                } else {
                    let _ = out_tx
                        .send(Frame::Error {
                            code: ErrorCode::MalformedFrame,
                            message: "connection is already authenticated".to_string(),
                            request_id: None,
                        })
                        .await;
                }
            }
        }
        Ok(())
    }

    /// Handles a `SUBSCRIBE`: opens the topic's dedicated delivery sink (a uni
    /// stream over QUIC) and starts its forwarder and writer tasks.
    async fn handle_subscribe(
        &self,
        topic: TopicName,
        out_tx: &FrameSender,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        debug!("subscribe");

        // A repeat SUBSCRIBE on the same connection/topic is a no-op: the first
        // subscription's stream already carries every message.
        if state.subscriptions.contains_key(&topic) {
            debug!("already subscribed on this connection; ignoring");
            return Ok(());
        }

        if let Err(denied) = self
            .ctx
            .hooks
            .authorize_subscribe(&state.principal, &topic)
            .await
        {
            deny(out_tx, "subscribe", &topic, &denied, None).await;
            return Ok(());
        }

        let subscription = match self
            .ctx
            .registry
            .subscribe(&topic, SubscribeMode::Legacy)
            .await
        {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "failed to open subscription");
                send_error(
                    out_tx,
                    ErrorCode::MalformedFrame,
                    format!("could not subscribe to {topic}: {e}"),
                    None,
                )
                .await;
                return Ok(());
            }
        };
        // A closed topic has nothing live to offer a plain SUBSCRIBE.
        if let Some(end) = subscription.end.get() {
            send_error(
                out_tx,
                end.code(),
                format!("subscribe on {topic} refused: {}", end.reason()),
                None,
            )
            .await;
            return Ok(());
        }

        self.start_subscription(subscription, topic, None, None, deliveries, state)
            .await
    }

    /// Opens a subscription's delivery sink and starts its writer and
    /// forwarder. `opening` is sent on the sink before any message (the
    /// `SUBSCRIBE_OK` of a request-scoped subscription, which also makes the
    /// subscription request-scoped).
    async fn start_subscription(
        &self,
        subscription: crate::registry::Subscription,
        topic: TopicName,
        resume_after: Option<MessageId>,
        opening: Option<Frame>,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        // Dedicated sink for this topic's deliveries.
        let sink = match deliveries.open().await {
            Ok(sink) => sink,
            Err(e) => {
                self.ctx.registry.unsubscribe(&topic, subscription.id);
                return Err(e.into());
            }
        };
        let capacity = match subscription.class {
            DeliveryClass::Durable => DELIVERY_CAPACITY,
            DeliveryClass::Ephemeral => EPHEMERAL_DELIVERY_CAPACITY,
        };
        let (delivery_tx, delivery_rx) = FrameSender::channel(capacity);
        let writer = tokio::spawn(delivery_writer_task(
            sink,
            delivery_rx,
            self.cancel.child_token(),
        ));
        let subscriber_id = subscription.id;
        let delivered = broker_metrics::delivered_counter(
            self.ctx.registry.metric_labels(),
            topic.as_str(),
            self.connection_id,
        );
        let cursor = Cursor::new(
            subscription,
            Arc::clone(&self.ctx.registry),
            topic.clone(),
            resume_after,
        );
        // The forwarder records each delivery against this connection's id
        // (the `subscriber_id` metric label), so per-subscriber delivery rates
        // are visible.
        let forwarder = tokio::spawn(forwarder_task(
            cursor,
            delivery_tx.clone(),
            ForwarderSetup {
                topic: topic.clone(),
                subscriber_id,
                delivered,
                request_scoped: opening.is_some(),
                opening,
                ended: state.ended_tx.clone(),
            },
            self.cancel.child_token(),
        ));

        broker_metrics::subscription_opened(self.ctx.registry.metric_labels(), topic.as_str());
        state.subscriptions.insert(
            topic.clone(),
            Subscription {
                subscriber_id,
                topic,
                delivery_tx,
                forwarder,
                writer,
            },
        );
        Ok(())
    }

    /// Handles a `PUBLISH` (`request_id: None`) or `PUBLISH_REQ`: enforces
    /// the rate limit and payload size, then logs and fans out the payload. A
    /// `PUBLISH_REQ` is answered with `PUBLISH_OK` or an `ERROR` carrying its
    /// request id; a plain `PUBLISH` hears back only on failure.
    async fn handle_publish(
        &self,
        publish: PublishRequest,
        out_tx: &FrameSender,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        let PublishRequest {
            request_id,
            topic,
            content_type,
            priority,
            payload,
        } = publish;
        // Rate limit first, before any work: a throttled publish should cost the
        // broker nothing beyond the rejection.
        if let Some(limiter) = state.rate_limiter.as_mut() {
            if !acquire_publish_permit(limiter).await {
                warn!(%topic, "publish rejected: rate limit exceeded");
                send_error(
                    out_tx,
                    ErrorCode::RateLimited,
                    "publish rate limit exceeded".to_string(),
                    request_id,
                )
                .await;
                return Ok(());
            }
        }

        if let Err(limited) =
            self.ctx
                .publish_limits
                .check(Stage::BeforeAuthorization, &state.principal, &topic)
        {
            rate_limited(out_tx, &topic, limited, request_id).await;
            return Ok(());
        }

        if payload.len() > self.ctx.config.max_payload_bytes {
            warn!(%topic, len = payload.len(), "rejecting oversized payload");
            send_error(
                out_tx,
                ErrorCode::PayloadTooLarge,
                format!(
                    "payload of {} bytes exceeds limit of {}",
                    payload.len(),
                    self.ctx.config.max_payload_bytes
                ),
                request_id,
            )
            .await;
            return Ok(());
        }

        if let Err(denied) = self
            .ctx
            .hooks
            .authorize_publish(&state.principal, &topic)
            .await
        {
            deny(out_tx, "publish", &topic, &denied, request_id).await;
            return Ok(());
        }

        if let Err(limited) =
            self.ctx
                .publish_limits
                .check(Stage::AfterAuthorization, &state.principal, &topic)
        {
            rate_limited(out_tx, &topic, limited, request_id).await;
            return Ok(());
        }

        match self
            .ctx
            .registry
            .publish(topic.clone(), content_type, priority, payload)
            .await
        {
            Ok((msg_id, delivered)) => {
                debug!(%msg_id, delivered, "published");
                if let Some(request_id) = request_id {
                    let _ = out_tx.send(Frame::PublishOk { request_id, msg_id }).await;
                }
            }
            Err(BrokerError::TopicClosed { reason, .. }) => {
                debug!(%topic, "publish refused: topic is closed");
                send_error(
                    out_tx,
                    ErrorCode::TopicClosed,
                    format!("publish on {topic} refused: topic is closed: {reason}"),
                    request_id,
                )
                .await;
            }
            Err(e) => {
                // A WAL failure means we cannot guarantee durability; surface it
                // rather than silently dropping or delivering a non-durable
                // message.
                warn!(error = %e, "publish failed");
                send_error(
                    out_tx,
                    ErrorCode::MalformedFrame,
                    format!("publish failed: {e}"),
                    request_id,
                )
                .await;
            }
        }
        Ok(())
    }

    /// Handles a `SUBSCRIBE_REQ`: replaces any subscription this connection
    /// has to the topic, authorizes, subscribes in id order (gap-free, with
    /// WAL catch-up and an optional resume point on durable topics) and
    /// starts delivery with `SUBSCRIBE_OK` as the first frame of the
    /// subscription's stream. Failures are an `ERROR` with the request id.
    async fn handle_subscribe_req(
        &self,
        request_id: u32,
        topic: TopicName,
        resume_after: Option<MessageId>,
        out_tx: &FrameSender,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        debug!(
            request_id,
            resume = resume_after.is_some(),
            "subscribe request"
        );
        state.request_scoped = true;
        // A new request for the same topic replaces the old subscription. Its
        // stream simply ends; over WebSocket every frame it already queued
        // precedes the new SUBSCRIBE_OK.
        if let Some(previous) = state.subscriptions.remove(&topic) {
            previous.shutdown(&self.ctx.registry);
        }

        if let Err(denied) = self
            .ctx
            .hooks
            .authorize_subscribe(&state.principal, &topic)
            .await
        {
            deny(out_tx, "subscribe", &topic, &denied, Some(request_id)).await;
            return Ok(());
        }

        let subscription = match self
            .ctx
            .registry
            .subscribe(&topic, SubscribeMode::Ordered)
            .await
        {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "failed to open subscription");
                send_error(
                    out_tx,
                    ErrorCode::MalformedFrame,
                    format!("could not subscribe to {topic}: {e}"),
                    Some(request_id),
                )
                .await;
                return Ok(());
            }
        };
        // On a closed topic the subscription delivers the history after the
        // resume point (if any) and then its SUBSCRIPTION_END.
        let ok = Frame::SubscribeOk {
            request_id,
            topic: topic.clone(),
            ephemeral: subscription.class == DeliveryClass::Ephemeral,
        };
        self.start_subscription(
            subscription,
            topic,
            resume_after,
            Some(ok),
            deliveries,
            state,
        )
        .await
    }

    /// Handles an `UNSUBSCRIBE`: ends the subscription (if any) and confirms
    /// with `UNSUBSCRIBE_OK`.
    async fn handle_unsubscribe(
        &self,
        request_id: u32,
        topic: TopicName,
        out_tx: &FrameSender,
        state: &mut ConnState,
    ) {
        debug!(request_id, "unsubscribe");
        state.request_scoped = true;
        if let Some(subscription) = state.subscriptions.remove(&topic) {
            subscription.shutdown(&self.ctx.registry);
        }
        let _ = out_tx
            .send(Frame::UnsubscribeOk { request_id, topic })
            .await;
    }

    /// Handles an `ACK`: records the acknowledgement for every subscription on
    /// this connection that matches.
    ///
    /// The wire `ACK` carries only a message id, not a topic, so it advances the
    /// ack for whichever of this connection's subscriptions covers that message.
    /// In practice a client acks ids it received, each of which belongs to one
    /// subscribed topic; recording against all of them is harmless because
    /// `Registry::ack` only ever advances and ignores unrelated slots.
    fn handle_ack(&self, msg_id: MessageId, subscriptions: &HashMap<TopicName, Subscription>) {
        debug!(%msg_id, "ack");
        for (topic, sub) in subscriptions.iter() {
            self.ctx.registry.ack(topic, sub.subscriber_id, msg_id);
        }
    }

    /// Handles a `REPLAY`: streams the topic's WAL history from `from` onto the
    /// topic's dedicated delivery stream.
    #[tracing::instrument(
        name = "topic::replay",
        skip(self, out_tx, principal, subscriptions),
        fields(topic = %topic, from_id = from.as_u64())
    )]
    async fn handle_replay(
        &self,
        topic: TopicName,
        from: MessageId,
        out_tx: &FrameSender,
        principal: &Principal,
        subscriptions: &HashMap<TopicName, Subscription>,
    ) -> Result<(), ConnError> {
        debug!("replay requested");

        // Replay needs a live subscription so it has a dedicated stream to
        // deliver on. A REPLAY without a prior SUBSCRIBE is a client error.
        let Some(sub) = subscriptions.get(&topic) else {
            let _ = out_tx
                .send(Frame::Error {
                    code: ErrorCode::MalformedFrame,
                    message: format!("REPLAY for {topic} requires an active subscription"),
                    request_id: None,
                })
                .await;
            return Ok(());
        };

        // Replay exposes exactly what a subscription would, so it is gated by
        // the same check — re-evaluated now, since policy may have changed
        // since the SUBSCRIBE.
        if let Err(denied) = self.ctx.hooks.authorize_subscribe(principal, &topic).await {
            deny(out_tx, "replay", &topic, &denied, None).await;
            return Ok(());
        }

        if self.ctx.registry.delivery_class(&topic) == DeliveryClass::Ephemeral {
            let _ = out_tx
                .send(Frame::Error {
                    code: ErrorCode::ReplayUnavailable,
                    message: format!("{topic} is an ephemeral topic and keeps no history"),
                    request_id: None,
                })
                .await;
            return Ok(());
        }

        let reader = match self.ctx.registry.open_replay_reader(&topic).await {
            Ok(Some(reader)) => reader,
            // No WAL yet: nothing has ever been published, so nothing to replay.
            Ok(None) => return Ok(()),
            Err(e) => {
                warn!(%topic, error = %e, "failed to open replay reader");
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: format!("could not replay {topic}: {e}"),
                        request_id: None,
                    })
                    .await;
                return Ok(());
            }
        };

        // Stream replayed entries onto the topic's dedicated delivery channel,
        // interleaving safely with live deliveries already serialized there.
        let delivery_tx = sub.delivery_tx.clone();
        let cancel = self.cancel.child_token();
        // Fire-and-forget: bounded by the WAL contents and by cancellation. We
        // do not retain the handle — replay is independent of the command loop
        // and must not block it. Its lifetime ends when the WAL is exhausted,
        // the delivery channel closes, or the connection is cancelled.
        tokio::spawn(replay_task(reader, from, delivery_tx, cancel));
        Ok(())
    }
}

/// What a forwarder needs besides its cursor and channel.
struct ForwarderSetup {
    topic: TopicName,
    subscriber_id: SubscriberId,
    /// This subscription's `messages_delivered_total` series.
    delivered: metrics::Counter,
    /// Whether the subscription was made with `SUBSCRIBE_REQ`, so its client
    /// understands `SUBSCRIBE_OK` and `SUBSCRIPTION_END`.
    request_scoped: bool,
    /// Sent before any message.
    opening: Option<Frame>,
    /// Where to report that the broker ended the subscription.
    ended: mpsc::Sender<Ended>,
}

/// Moves a subscription's messages, in the order its [`Cursor`] yields them
/// (priority order for plain subscriptions, id order with WAL catch-up for
/// ordered ones), onto the topic's delivery channel as `DELIVER` frames, so
/// backpressure from a slow client stops here and never reaches the publisher.
///
/// When the broker ends the subscription, a request-scoped subscriber gets a
/// final `SUBSCRIPTION_END`, and the command loop is told to drop it.
///
/// `connection_id` labels the `messages_delivered_total` counter as the
/// `subscriber_id`, so deliveries are attributable to the connection that
/// received them.
async fn forwarder_task(
    mut cursor: Cursor,
    delivery_tx: FrameSender,
    setup: ForwarderSetup,
    cancel: CancellationToken,
) {
    if let Some(opening) = setup.opening {
        if delivery_tx.send(opening).await.is_err() {
            return;
        }
    }
    loop {
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            next = cursor.next() => next,
        };
        match next {
            Next::Message(message) => {
                if !forward(&delivery_tx, &message, &setup.delivered).await {
                    return;
                }
            }
            // The subscriber fell behind on an ephemeral topic (RT-7). A
            // request-scoped client is told where, so it can refresh its
            // state; an older client cannot decode RESYNC and just misses
            // the messages, as before.
            Next::Gap(dropped) => {
                if setup.request_scoped {
                    let resync = Frame::Resync {
                        topic: setup.topic.clone(),
                        dropped,
                    };
                    if delivery_tx.send(resync).await.is_err() {
                        return;
                    }
                    broker_metrics::resync_sent();
                }
            }
            // The queue closed without a reason: an unsubscribe or teardown,
            // which drops the subscription itself.
            Next::End(None) => return,
            Next::End(Some(end)) => {
                if setup.request_scoped {
                    let _ = delivery_tx
                        .send(Frame::SubscriptionEnd {
                            topic: setup.topic.clone(),
                            code: end.code().as_u16(),
                            reason: end.reason().to_string(),
                        })
                        .await;
                }
                let ended = Ended {
                    topic: setup.topic,
                    subscriber_id: setup.subscriber_id,
                };
                tokio::select! {
                    _ = setup.ended.send(ended) => {}
                    _ = cancel.cancelled() => {}
                }
                return;
            }
        }
    }
}

/// Sends `message`'s `DELIVER` frame on the delivery channel and records the
/// delivery. The frame is encoded once per message and its bytes shared by
/// every subscriber ([`SharedMessage::frame`], RT-8). Returns `false` if the
/// channel is closed (the stream is gone), signalling the forwarder to stop.
async fn forward(
    delivery_tx: &FrameSender,
    message: &SharedMessage,
    delivered: &metrics::Counter,
) -> bool {
    if delivery_tx.send_encoded(message.frame()).await.is_err() {
        return false;
    }
    delivered.increment(1);
    true
}

/// Streams WAL history for a topic onto its delivery channel.
///
/// Reads every persisted message with id `>= from` and sends it as a `DELIVER`
/// frame. A corrupt or unreadable entry ends the replay early with a log; it is
/// not surfaced to the client mid-stream because the dedicated delivery stream
/// carries only `DELIVER` frames.
async fn replay_task(
    mut reader: quicmq_wal::WalReader,
    from: MessageId,
    delivery_tx: FrameSender,
    cancel: CancellationToken,
) {
    let stream = match reader.read_from(from).await {
        Ok(stream) => stream,
        Err(e) => {
            warn!(error = %e, "replay stream could not be opened");
            return;
        }
    };
    futures::pin_mut!(stream);

    loop {
        tokio::select! {
            next = stream.next() => match next {
                Some(Ok(message)) => {
                    let frame = Frame::Deliver {
                        msg_id: message.id,
                        topic: message.topic.clone(),
                        content_type: message.content_type,
                        priority: message.priority,
                        payload: message.payload.clone(),
                    };
                    if delivery_tx.send(frame).await.is_err() {
                        return;
                    }
                }
                Some(Err(e)) => {
                    warn!(error = %e, "replay ended on corrupt or unreadable entry");
                    return;
                }
                None => return,
            },
            _ = cancel.cancelled() => return,
        }
    }
}

/// Tries to acquire one publish permit from `limiter`, yielding once before
/// giving up.
///
/// The rate limiter is non-blocking: a single poll tells us whether budget is
/// available now. Tower replenishes the budget from a timer, so a permit that
/// is unavailable this instant may become available imminently. Rather than
/// reject on the very first `Pending`, we yield the task once — giving Tower's
/// timer a chance to fire and any just-elapsed window to reset — then poll a
/// second time. Still no permit means the connection is genuinely over budget.
/// This is the deliberate "yield once, do not busy-spin" behaviour required by
/// the rate-limit design.
async fn acquire_publish_permit(limiter: &mut PublishRateLimiter) -> bool {
    if limiter.try_acquire().await {
        return true;
    }
    tokio::task::yield_now().await;
    limiter.try_acquire().await
}

/// Reports a publish refused by a [`PublishLimit`](crate::PublishLimit) and
/// records it.
async fn rate_limited(
    out_tx: &FrameSender,
    topic: &TopicName,
    limited: Limited,
    request_id: Option<u32>,
) {
    debug!(%topic, scope = limited.scope.as_str(), "publish rate limited");
    broker_metrics::publish_rate_limited(limited.scope.as_str());
    // Round up, so a client that waits this long finds a token.
    let retry_ms = limited.retry_after.as_millis().saturating_add(1);
    send_error(
        out_tx,
        ErrorCode::RateLimited,
        format!(
            "publish rate limit exceeded ({}); retry in {retry_ms} ms",
            limited.scope.as_str()
        ),
        request_id,
    )
    .await;
}

/// Reports an authorization denial to the client and records it.
async fn deny(
    out_tx: &FrameSender,
    operation: &'static str,
    topic: &TopicName,
    denied: &crate::hooks::Denied,
    request_id: Option<u32>,
) {
    debug!(operation, %topic, reason = denied.reason(), "not authorized");
    broker_metrics::authorization_denied(operation);
    send_error(
        out_tx,
        ErrorCode::NotAuthorized,
        format!("{operation} on {topic} not authorized: {}", denied.reason()),
        request_id,
    )
    .await;
}

/// Sends an `ERROR`. One answering a request-scoped frame carries its
/// `request_id` and any code; one answering a plain frame uses only codes a
/// client predating request-scoped frames can decode
/// ([`ErrorCode::for_legacy_client`]).
async fn send_error(
    out_tx: &FrameSender,
    code: ErrorCode,
    message: String,
    request_id: Option<u32>,
) {
    let code = match request_id {
        Some(_) => code,
        None => code.for_legacy_client(),
    };
    let _ = out_tx
        .send(Frame::Error {
            code,
            message,
            request_id,
        })
        .await;
}

/// Records a failed authentication and builds the rejection.
fn reject(metric_reason: &'static str, client_reason: String) -> AuthOutcome {
    debug!(reason = %client_reason, "authentication failed");
    broker_metrics::auth_failed(metric_reason);
    AuthOutcome::Rejected(client_reason)
}

/// Closes a QUIC connection with `code` as the application error code and
/// `reason` (truncated) as the close reason.
fn close_quic(connection: &quinn::Connection, code: u16, reason: &str) {
    let code = quinn::VarInt::from_u32(u32::from(code));
    let mut end = reason.len().min(MAX_CLOSE_REASON);
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    connection.close(code, &reason.as_bytes()[..end]);
}

/// Returns a static name for a frame's command type, for the
/// `connection::handle_command` span's `command` field.
fn command_name(frame: &Frame) -> &'static str {
    frame.name()
}

/// Returns the topic a frame targets as a borrowed `&str`, or `""` for frames
/// that carry no topic. Used as the `topic` field of the command span.
fn frame_topic(frame: &Frame) -> &str {
    match frame {
        Frame::Subscribe { topic }
        | Frame::Publish { topic, .. }
        | Frame::Deliver { topic, .. }
        | Frame::Replay { topic, .. }
        | Frame::SubscribeReq { topic, .. }
        | Frame::SubscribeOk { topic, .. }
        | Frame::Unsubscribe { topic, .. }
        | Frame::UnsubscribeOk { topic, .. }
        | Frame::PublishReq { topic, .. }
        | Frame::SubscriptionEnd { topic, .. }
        | Frame::Resync { topic, .. } => topic.as_str(),
        Frame::Error { .. }
        | Frame::Ping
        | Frame::Pong
        | Frame::Ack { .. }
        | Frame::Auth { .. }
        | Frame::AuthOk { .. }
        | Frame::PublishOk { .. }
        | Frame::GoAway { .. } => "",
    }
}

/// Internal connection error type, kept private to this module.
#[derive(Debug, thiserror::Error)]
enum ConnError {
    #[error(transparent)]
    Connection(#[from] quinn::ConnectionError),
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use quicmq_core::codec::MAX_FRAME_PAYLOAD;
    use quicmq_core::{ContentType, Message, MessageId, Priority, TopicName};

    use super::*;
    use crate::registry::PriorityReceiver;
    use crate::transport::Outbound;

    fn message(id: u64, priority: Priority, body: &'static [u8]) -> Arc<SharedMessage> {
        SharedMessage::new(Message::new(
            MessageId(id),
            TopicName::new("t").expect("valid topic"),
            ContentType::Raw,
            priority,
            Bytes::from_static(body),
            0,
        ))
    }

    /// The payload of an outbound `DELIVER`, or `None` for any other frame.
    fn delivered_payload(outbound: Outbound) -> Option<Bytes> {
        let mut wire = outbound.into_bytes();
        match quicmq_core::codec::decode_frame_from(&mut wire, MAX_FRAME_PAYLOAD) {
            Ok(Frame::Deliver { payload, .. }) => Some(payload),
            _ => None,
        }
    }

    /// Builds a [`PriorityReceiver`] plus the four senders feeding it, so a test
    /// can pre-load the channels before running the forwarder.
    #[allow(clippy::type_complexity)]
    fn priority_channels() -> (
        PriorityReceiver,
        [tokio::sync::mpsc::Sender<Arc<SharedMessage>>; 4],
    ) {
        let (crit_tx, crit_rx) = mpsc::channel(64);
        let (high_tx, high_rx) = mpsc::channel(64);
        let (norm_tx, norm_rx) = mpsc::channel(64);
        let (low_tx, low_rx) = mpsc::channel(64);
        (
            PriorityReceiver {
                critical: crit_rx,
                high: high_rx,
                normal: norm_rx,
                low: low_rx,
            },
            [crit_tx, high_tx, norm_tx, low_tx],
        )
    }

    /// Runs the forwarder over a pre-loaded receiver and returns the payloads of
    /// the `DELIVER` frames it produced, in delivery order. The senders are
    /// dropped first so the forwarder drains the buffered messages and then ends.
    async fn drain(rx: PriorityReceiver) -> Vec<Bytes> {
        let (delivery_tx, mut delivery_rx) = FrameSender::channel(64);
        let (ended, _ended_rx) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        // The forwarder ends once every channel is closed and drained.
        forwarder_task(
            Cursor::plain(rx.into()),
            delivery_tx,
            ForwarderSetup {
                topic: TopicName::new("t").expect("valid topic"),
                subscriber_id: SubscriberId::for_tests(0),
                delivered: metrics::Counter::noop(),
                request_scoped: false,
                opening: None,
                ended,
            },
            cancel,
        )
        .await;
        let mut out = Vec::new();
        while let Ok(outbound) = delivery_rx.try_recv() {
            if let Some(payload) = delivered_payload(outbound) {
                out.push(payload);
            }
        }
        out
    }

    /// Runs a forwarder over `queue` and returns every outbound frame,
    /// decoded.
    async fn forward_all(cursor: Cursor, request_scoped: bool) -> Vec<Frame> {
        let (delivery_tx, mut delivery_rx) = FrameSender::channel(64);
        let (ended, _ended_rx) = mpsc::channel(1);
        forwarder_task(
            cursor,
            delivery_tx,
            ForwarderSetup {
                topic: TopicName::new("eph.t").expect("valid topic"),
                subscriber_id: SubscriberId::for_tests(0),
                delivered: metrics::Counter::noop(),
                request_scoped,
                opening: None,
                ended,
            },
            CancellationToken::new(),
        )
        .await;
        let mut frames = Vec::new();
        while let Ok(outbound) = delivery_rx.try_recv() {
            let mut wire = outbound.into_bytes();
            frames.push(
                quicmq_core::codec::decode_frame_from(&mut wire, MAX_FRAME_PAYLOAD)
                    .expect("decodes"),
            );
        }
        frames
    }

    /// An ephemeral subscription that lost messages: queue capacity 2, five
    /// published, then the subscription ends.
    async fn lagging_ephemeral_cursor(dir: &tempfile::TempDir) -> Cursor {
        let registry = Arc::new(
            Registry::new(
                16,
                dir.path().to_path_buf(),
                64 * 1024 * 1024,
                None,
                CancellationToken::new(),
                0,
            )
            .with_ephemeral_capacity(2),
        );
        registry.set_resolver(Arc::new(crate::delivery::DeliveryClassRules::new(
            DeliveryClass::Ephemeral,
        )));
        let t = TopicName::new("eph.t").expect("valid topic");
        let sub = registry
            .subscribe(&t, SubscribeMode::Ordered)
            .await
            .expect("subscribe");
        let id = sub.id;
        for i in 0..5u8 {
            registry
                .publish(
                    t.clone(),
                    ContentType::Raw,
                    Priority::Normal,
                    Bytes::from(vec![i]),
                )
                .await
                .expect("publish");
        }
        registry.unsubscribe(&t, id);
        Cursor::new(sub, Arc::clone(&registry), t, None)
    }

    #[tokio::test]
    async fn a_request_scoped_forwarder_sends_resync_in_place_of_lost_messages() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let frames = forward_all(lagging_ephemeral_cursor(&dir).await, true).await;
        assert_eq!(frames.len(), 3, "{frames:?}");
        assert_eq!(
            frames[0],
            Frame::Resync {
                topic: TopicName::new("eph.t").expect("valid topic"),
                dropped: 3,
            }
        );
        for (frame, expected) in frames[1..].iter().zip([3u8, 4]) {
            match frame {
                Frame::Deliver { payload, .. } => assert_eq!(payload[..], [expected]),
                other => panic!("expected a delivery, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn a_plain_forwarder_never_sends_resync() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let frames = forward_all(lagging_ephemeral_cursor(&dir).await, false).await;
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert!(frames.iter().all(|f| matches!(f, Frame::Deliver { .. })));
    }

    /// Two subscriptions to the same message write the same encoded bytes:
    /// the `DELIVER` frame is encoded once and shared (RT-8).
    #[tokio::test]
    async fn subscribers_of_one_message_share_its_encoded_frame() {
        let shared = message(1, Priority::Normal, b"fan-out");
        let mut frames = Vec::new();
        for _ in 0..2 {
            let (rx, tx) = priority_channels();
            tx[2].send(Arc::clone(&shared)).await.expect("queue");
            drop(tx);
            let (delivery_tx, mut delivery_rx) = FrameSender::channel(4);
            let (ended, _ended_rx) = mpsc::channel(1);
            forwarder_task(
                Cursor::plain(rx.into()),
                delivery_tx,
                ForwarderSetup {
                    topic: TopicName::new("t").expect("valid topic"),
                    subscriber_id: SubscriberId::for_tests(0),
                    delivered: metrics::Counter::noop(),
                    request_scoped: false,
                    opening: None,
                    ended,
                },
                CancellationToken::new(),
            )
            .await;
            match delivery_rx.try_recv() {
                Ok(Outbound::Encoded(bytes)) => frames.push(bytes),
                Ok(Outbound::Frame(frame)) => panic!("expected shared bytes, got {frame:?}"),
                Err(e) => panic!("nothing delivered: {e}"),
            }
        }
        assert_eq!(frames[0].as_ptr(), frames[1].as_ptr());
        assert_eq!(
            delivered_payload(Outbound::Encoded(frames[0].clone())),
            Some(Bytes::from_static(b"fan-out"))
        );
    }

    #[tokio::test]
    async fn critical_message_delivered_before_normal_under_load() {
        let (rx, tx) = priority_channels();
        // A burst of Normal messages already queued, then a Critical behind them.
        for i in 0..20u64 {
            tx[2]
                .send(message(i, Priority::Normal, b"n"))
                .await
                .expect("send normal");
        }
        tx[0]
            .send(message(99, Priority::Critical, b"c"))
            .await
            .expect("send critical");
        drop(tx);

        let order = drain(rx).await;
        // Critical is drained first despite arriving after the Normal burst.
        assert_eq!(order.first(), Some(&Bytes::from_static(b"c")));
    }

    #[tokio::test]
    async fn high_priority_delivered_before_normal() {
        let (rx, tx) = priority_channels();
        tx[2]
            .send(message(0, Priority::Normal, b"n"))
            .await
            .expect("send normal");
        tx[1]
            .send(message(1, Priority::High, b"h"))
            .await
            .expect("send high");
        drop(tx);

        let order = drain(rx).await;
        assert_eq!(
            order,
            vec![Bytes::from_static(b"h"), Bytes::from_static(b"n")]
        );
    }

    #[tokio::test]
    async fn low_priority_delivered_last() {
        let (rx, tx) = priority_channels();
        // One message of every priority, queued low-to-high to prove ordering is
        // by priority, not arrival.
        tx[3]
            .send(message(0, Priority::Low, b"l"))
            .await
            .expect("send low");
        tx[2]
            .send(message(1, Priority::Normal, b"n"))
            .await
            .expect("send normal");
        tx[1]
            .send(message(2, Priority::High, b"h"))
            .await
            .expect("send high");
        tx[0]
            .send(message(3, Priority::Critical, b"c"))
            .await
            .expect("send critical");
        drop(tx);

        let order = drain(rx).await;
        assert_eq!(
            order,
            vec![
                Bytes::from_static(b"c"),
                Bytes::from_static(b"h"),
                Bytes::from_static(b"n"),
                Bytes::from_static(b"l"),
            ],
            "drain order must be Critical, High, Normal, Low"
        );
    }
}
