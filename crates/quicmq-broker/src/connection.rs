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
use quicmq_core::codec::MAX_FRAME_PAYLOAD;
use quicmq_core::{ErrorCode, Frame, Message, MessageId, ProtocolError, TopicName};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info_span, warn, Instrument};
use uuid::Uuid;

use crate::auth::{Authenticator, ConnectionInfo, Principal};
use crate::config::BrokerConfig;
use crate::hooks::Hooks;
use crate::metrics::{self as broker_metrics};
use crate::rate_limit::PublishRateLimiter;
use crate::registry::{Registry, SubscriberId};
use crate::transport::{
    delivery_writer_task, is_disconnect, quic_control_writer_task, ControlReader, DeliveryOpener,
    TransportKind,
};

/// Capacity of each topic's delivery channel feeding its uni-stream writer.
///
/// Bounds how many frames may queue for one topic's dedicated stream before its
/// producers (forwarder, replay) must wait, providing per-topic backpressure
/// toward a slow client without affecting other topics.
const DELIVERY_CAPACITY: usize = 256;

/// Capacity of the control stream's outbound frame channel.
const CONTROL_CAPACITY: usize = 256;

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
    out_tx: mpsc::Sender<Frame>,
    /// The task owning the control channel's send side.
    writer: tokio::task::JoinHandle<()>,
    /// Opens one delivery sink per subscription.
    deliveries: DeliveryOpener,
    /// The QUIC connection, so a failed authentication can close it with a
    /// reason. `None` for WebSocket, whose writer sends a close frame itself.
    quic: Option<quinn::Connection>,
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
    delivery_tx: mpsc::Sender<Frame>,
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
        broker_metrics::subscription_closed(self.topic.as_str());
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
                        close_quic(&connection, "authentication timed out");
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
        let (out_tx, out_rx) = mpsc::channel::<Frame>(CONTROL_CAPACITY);
        let writer = tokio::spawn(quic_control_writer_task(
            send,
            out_rx,
            self.cancel.child_token(),
        ));

        self.serve(Session {
            reader: ControlReader::Quic(recv),
            out_tx,
            writer,
            deliveries: DeliveryOpener::Quic(connection.clone()),
            quic: Some(connection),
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
                    crate::websocket::handshake(stream, acceptor.as_ref()),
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
            let (out_tx, out_rx) = mpsc::channel::<Frame>(CONTROL_CAPACITY);
            let writer = tokio::spawn(crate::websocket::writer_task(
                sink,
                out_rx,
                config.ping_interval,
                self.cancel.child_token(),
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
                            })
                            .await;
                        // Drain the ERROR to the client before closing, so it
                        // learns why rather than seeing a bare disconnect.
                        self.finish(out_tx, deliveries, writer).await;
                        if let Some(connection) = &quic {
                            close_quic(connection, &reason);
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

        // The connection is now bound to its principal. Lifecycle hooks run
        // before the client is acknowledged, so when `connect` returns on the
        // client, `on_connect` has completed.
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
        };

        let result = self
            .command_loop(&mut reader, &out_tx, &deliveries, &mut state)
            .await;

        // Tear down: stop each subscription's tasks, then end the control writer.
        for (_, sub) in state.subscriptions.drain() {
            sub.shutdown(&self.ctx.registry);
        }
        self.finish(out_tx, deliveries, writer).await;
        disconnect.fire().await;
        result
    }

    /// Ends the control writer — letting it flush anything queued, bounded by
    /// [`WRITER_DRAIN_TIMEOUT`] — and stops every task this connection spawned.
    async fn finish(
        &self,
        out_tx: mpsc::Sender<Frame>,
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

    /// Reads and dispatches frames until the stream ends or shutdown fires.
    async fn command_loop(
        &self,
        reader: &mut ControlReader,
        out_tx: &mpsc::Sender<Frame>,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        loop {
            let frame = tokio::select! {
                read = reader.read_frame(MAX_FRAME_PAYLOAD) => read,
                _ = self.cancel.cancelled() => {
                    // Graceful broker shutdown: tell the client and stop.
                    let _ = out_tx
                        .send(Frame::Error {
                            code: ErrorCode::MalformedFrame,
                            message: "broker shutting down".to_string(),
                        })
                        .await;
                    return Ok(());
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
                    return Ok(());
                }
                Err(ProtocolError::Io(e)) if is_disconnect(&e) => {
                    debug!(error = %e, "client disconnected");
                    return Ok(());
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
                        })
                        .await;
                }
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
        out_tx: &mpsc::Sender<Frame>,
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
        out_tx: &mpsc::Sender<Frame>,
        deliveries: &DeliveryOpener,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        match frame {
            Frame::Subscribe { topic } => {
                self.handle_subscribe(
                    topic,
                    out_tx,
                    deliveries,
                    &state.principal,
                    &mut state.subscriptions,
                )
                .await?;
            }
            Frame::Publish {
                topic,
                content_type,
                priority,
                payload,
            } => {
                self.handle_publish(topic, content_type, priority, payload, out_tx, state)
                    .await?;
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
            Frame::Deliver { .. } | Frame::Error { .. } | Frame::AuthOk { .. } => {
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: "client sent a broker-only frame type".to_string(),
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
        out_tx: &mpsc::Sender<Frame>,
        deliveries: &DeliveryOpener,
        principal: &Principal,
        subscriptions: &mut HashMap<TopicName, Subscription>,
    ) -> Result<(), ConnError> {
        debug!("subscribe");

        // A repeat SUBSCRIBE on the same connection/topic is a no-op: the first
        // subscription's stream already carries every message.
        if subscriptions.contains_key(&topic) {
            debug!("already subscribed on this connection; ignoring");
            return Ok(());
        }

        if let Err(denied) = self.ctx.hooks.authorize_subscribe(principal, &topic).await {
            deny(out_tx, "subscribe", &topic, &denied).await;
            return Ok(());
        }

        let subscription = match self.ctx.registry.subscribe(&topic).await {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "failed to open subscription");
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: format!("could not subscribe to {topic}: {e}"),
                    })
                    .await;
                return Ok(());
            }
        };

        // Dedicated sink for this topic's deliveries.
        let sink = deliveries.open().await?;
        let (delivery_tx, delivery_rx) = mpsc::channel::<Frame>(DELIVERY_CAPACITY);
        let writer = tokio::spawn(delivery_writer_task(
            sink,
            delivery_rx,
            self.cancel.child_token(),
        ));
        // The forwarder records each live delivery against this connection's id
        // (the `subscriber_id` metric label), so per-subscriber delivery rates
        // are visible.
        let forwarder = tokio::spawn(forwarder_task(
            subscription.receiver,
            delivery_tx.clone(),
            self.connection_id,
            self.cancel.child_token(),
        ));

        broker_metrics::subscription_opened(topic.as_str());
        subscriptions.insert(
            topic.clone(),
            Subscription {
                subscriber_id: subscription.id,
                topic,
                delivery_tx,
                forwarder,
                writer,
            },
        );
        Ok(())
    }

    /// Handles a `PUBLISH`: enforces the rate limit and payload size, then logs
    /// and fans out the payload.
    async fn handle_publish(
        &self,
        topic: TopicName,
        content_type: quicmq_core::ContentType,
        priority: quicmq_core::Priority,
        payload: bytes::Bytes,
        out_tx: &mpsc::Sender<Frame>,
        state: &mut ConnState,
    ) -> Result<(), ConnError> {
        // Rate limit first, before any work: a throttled publish should cost the
        // broker nothing beyond the rejection.
        if let Some(limiter) = state.rate_limiter.as_mut() {
            if !acquire_publish_permit(limiter).await {
                warn!(%topic, "publish rejected: rate limit exceeded");
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::RateLimited,
                        message: "publish rate limit exceeded".to_string(),
                    })
                    .await;
                return Ok(());
            }
        }

        if payload.len() > self.ctx.config.max_payload_bytes {
            warn!(%topic, len = payload.len(), "rejecting oversized payload");
            let _ = out_tx
                .send(Frame::Error {
                    code: ErrorCode::PayloadTooLarge,
                    message: format!(
                        "payload of {} bytes exceeds limit of {}",
                        payload.len(),
                        self.ctx.config.max_payload_bytes
                    ),
                })
                .await;
            return Ok(());
        }

        if let Err(denied) = self
            .ctx
            .hooks
            .authorize_publish(&state.principal, &topic)
            .await
        {
            deny(out_tx, "publish", &topic, &denied).await;
            return Ok(());
        }

        match self
            .ctx
            .registry
            .publish(topic, content_type, priority, payload)
            .await
        {
            Ok(delivered) => debug!(delivered, "published"),
            Err(e) => {
                // A WAL failure means we cannot guarantee durability; surface it
                // rather than silently dropping or delivering a non-durable
                // message.
                warn!(error = %e, "publish failed");
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: format!("publish failed: {e}"),
                    })
                    .await;
            }
        }
        Ok(())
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
        out_tx: &mpsc::Sender<Frame>,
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
                })
                .await;
            return Ok(());
        };

        // Replay exposes exactly what a subscription would, so it is gated by
        // the same check — re-evaluated now, since policy may have changed
        // since the SUBSCRIBE.
        if let Err(denied) = self.ctx.hooks.authorize_subscribe(principal, &topic).await {
            deny(out_tx, "replay", &topic, &denied).await;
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

/// Drains a subscriber's four priority channels in strict priority order and
/// forwards each message as a `DELIVER` frame onto the topic's delivery channel.
///
/// Ordering is enforced two ways. First, before blocking, both the Critical and
/// High channels are drained non-blocking so a queued higher-priority message is
/// never overtaken by a lower one. Second, the blocking `select!` is `biased`:
/// tokio evaluates its branches top-to-bottom instead of randomly, so when more
/// than one channel is ready Critical wins over High over Normal over Low.
///
/// `connection_id` labels the `messages_delivered_total` counter as the
/// `subscriber_id`, so deliveries are attributable to the connection that
/// received them.
async fn forwarder_task(
    mut rx: crate::registry::PriorityReceiver,
    delivery_tx: mpsc::Sender<Frame>,
    connection_id: Uuid,
    cancel: CancellationToken,
) {
    loop {
        // First, drain whatever is already queued, strictly highest-priority
        // first. A lower-priority burst can never jump a queued Critical because
        // every higher channel is checked before any lower one is touched.
        match try_recv_in_priority_order(&mut rx) {
            // A message was ready: forward it and re-check from the top.
            TryDrain::Message(message) => {
                if !forward(&delivery_tx, message, connection_id).await {
                    return;
                }
                continue;
            }
            // Every channel is closed and empty: the subscriber slot is gone.
            TryDrain::AllClosed => return,
            // Nothing ready right now, but at least one channel is still open.
            TryDrain::Empty => {}
        }

        // Block until any channel becomes ready, with priority bias so that if
        // several wake together the highest wins. The message that wakes us is
        // forwarded immediately; the next loop iteration re-drains in priority
        // order. A `None` (a closed channel) is ignored — we loop back to the
        // non-blocking drain, which only returns once *every* channel is closed,
        // so one closed channel never ends the forwarder while lower-priority
        // ones still hold messages.
        let woken = tokio::select! {
            biased;
            m = rx.critical.recv() => m,
            m = rx.high.recv() => m,
            m = rx.normal.recv() => m,
            m = rx.low.recv() => m,
            _ = cancel.cancelled() => return,
        };
        if let Some(message) = woken {
            if !forward(&delivery_tx, message, connection_id).await {
                return;
            }
        }
    }
}

/// The outcome of one non-blocking priority drain attempt.
enum TryDrain {
    /// A message was dequeued from the highest non-empty channel.
    Message(Arc<Message>),
    /// No channel had a message ready, but at least one is still open.
    Empty,
    /// Every channel is closed and drained: the subscriber is gone.
    AllClosed,
}

/// Tries to dequeue one message, checking Critical, then High, Normal, Low.
///
/// Returns the first message found. If none is ready, returns [`TryDrain::Empty`]
/// when any channel is still open, or [`TryDrain::AllClosed`] when all four are
/// closed and empty.
fn try_recv_in_priority_order(rx: &mut crate::registry::PriorityReceiver) -> TryDrain {
    use tokio::sync::mpsc::error::TryRecvError;

    let mut all_closed = true;
    for channel in [&mut rx.critical, &mut rx.high, &mut rx.normal, &mut rx.low] {
        match channel.try_recv() {
            Ok(message) => return TryDrain::Message(message),
            Err(TryRecvError::Empty) => all_closed = false,
            Err(TryRecvError::Disconnected) => {}
        }
    }
    if all_closed {
        TryDrain::AllClosed
    } else {
        TryDrain::Empty
    }
}

/// Encodes `message` as a `DELIVER` frame and sends it on the delivery channel,
/// recording the delivery metric. Returns `false` if the channel is closed
/// (the stream is gone), signalling the forwarder to stop.
async fn forward(
    delivery_tx: &mpsc::Sender<Frame>,
    message: Arc<Message>,
    connection_id: Uuid,
) -> bool {
    let topic = message.topic.clone();
    let frame = Frame::Deliver {
        msg_id: message.id,
        topic: message.topic.clone(),
        content_type: message.content_type,
        priority: message.priority,
        payload: message.payload.clone(),
    };
    if delivery_tx.send(frame).await.is_err() {
        return false;
    }
    broker_metrics::message_delivered(topic.as_str(), connection_id);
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
    delivery_tx: mpsc::Sender<Frame>,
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

/// Reports an authorization denial to the client and records it.
async fn deny(
    out_tx: &mpsc::Sender<Frame>,
    operation: &'static str,
    topic: &TopicName,
    denied: &crate::hooks::Denied,
) {
    debug!(operation, %topic, reason = denied.reason(), "not authorized");
    broker_metrics::authorization_denied(operation);
    let _ = out_tx
        .send(Frame::Error {
            code: ErrorCode::NotAuthorized,
            message: format!("{operation} on {topic} not authorized: {}", denied.reason()),
        })
        .await;
}

/// Records a failed authentication and builds the rejection.
fn reject(metric_reason: &'static str, client_reason: String) -> AuthOutcome {
    debug!(reason = %client_reason, "authentication failed");
    broker_metrics::auth_failed(metric_reason);
    AuthOutcome::Rejected(client_reason)
}

/// Closes a QUIC connection with the `AUTHENTICATION_FAILED` code as the
/// application error code and `reason` (truncated) as the close reason.
fn close_quic(connection: &quinn::Connection, reason: &str) {
    let code = quinn::VarInt::from_u32(u32::from(ErrorCode::AuthenticationFailed.as_u16()));
    let mut end = reason.len().min(MAX_CLOSE_REASON);
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    connection.close(code, &reason.as_bytes()[..end]);
}

/// Returns a static name for a frame's command type, for the
/// `connection::handle_command` span's `command` field.
fn command_name(frame: &Frame) -> &'static str {
    match frame {
        Frame::Subscribe { .. } => "SUBSCRIBE",
        Frame::Publish { .. } => "PUBLISH",
        Frame::Deliver { .. } => "DELIVER",
        Frame::Error { .. } => "ERROR",
        Frame::Ping => "PING",
        Frame::Pong => "PONG",
        Frame::Ack { .. } => "ACK",
        Frame::Replay { .. } => "REPLAY",
        Frame::Auth { .. } => "AUTH",
        Frame::AuthOk { .. } => "AUTH_OK",
    }
}

/// Returns the topic a frame targets as a borrowed `&str`, or `""` for frames
/// that carry no topic. Used as the `topic` field of the command span.
fn frame_topic(frame: &Frame) -> &str {
    match frame {
        Frame::Subscribe { topic }
        | Frame::Publish { topic, .. }
        | Frame::Deliver { topic, .. }
        | Frame::Replay { topic, .. } => topic.as_str(),
        Frame::Error { .. }
        | Frame::Ping
        | Frame::Pong
        | Frame::Ack { .. }
        | Frame::Auth { .. }
        | Frame::AuthOk { .. } => "",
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
    use quicmq_core::{ContentType, MessageId, Priority, TopicName};

    use super::*;
    use crate::registry::PriorityReceiver;

    fn message(id: u64, priority: Priority, body: &'static [u8]) -> Arc<Message> {
        Arc::new(Message::new(
            MessageId(id),
            TopicName::new("t").expect("valid topic"),
            ContentType::Raw,
            priority,
            Bytes::from_static(body),
            0,
        ))
    }

    /// Builds a [`PriorityReceiver`] plus the four senders feeding it, so a test
    /// can pre-load the channels before running the forwarder.
    #[allow(clippy::type_complexity)]
    fn priority_channels() -> (
        PriorityReceiver,
        [tokio::sync::mpsc::Sender<Arc<Message>>; 4],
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
        let (delivery_tx, mut delivery_rx) = mpsc::channel::<Frame>(64);
        let cancel = CancellationToken::new();
        // The forwarder ends once every channel is closed and drained.
        forwarder_task(rx, delivery_tx, Uuid::nil(), cancel).await;
        let mut out = Vec::new();
        while let Ok(frame) = delivery_rx.try_recv() {
            if let Frame::Deliver { payload, .. } = frame {
                out.push(payload);
            }
        }
        out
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
