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
use quicmq_core::codec::{read_frame, write_frame};
use quicmq_core::{ErrorCode, Frame, Message, MessageId, ProtocolError, TopicName};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info_span, warn, Instrument};
use uuid::Uuid;

use crate::config::BrokerConfig;
use crate::metrics::{self as broker_metrics};
use crate::registry::{Registry, SubscriberId};

/// Capacity of each topic's delivery channel feeding its uni-stream writer.
///
/// Bounds how many frames may queue for one topic's dedicated stream before its
/// producers (forwarder, replay) must wait, providing per-topic backpressure
/// toward a slow client without affecting other topics.
const DELIVERY_CAPACITY: usize = 256;

/// Capacity of the control stream's outbound frame channel.
const CONTROL_CAPACITY: usize = 256;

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
pub struct ConnectionHandler {
    registry: Arc<Registry>,
    config: Arc<BrokerConfig>,
    cancel: CancellationToken,
    /// A per-connection identifier, generated on accept. Used both as a tracing
    /// span field and as the `subscriber_id` metric label for this connection's
    /// deliveries.
    connection_id: Uuid,
}

impl ConnectionHandler {
    /// Creates a handler bound to the shared registry, config, and a child
    /// cancellation token derived from the broker's. A fresh `connection_id` is
    /// minted for tracing and metrics.
    pub fn new(
        registry: Arc<Registry>,
        config: Arc<BrokerConfig>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            registry,
            config,
            cancel,
            connection_id: Uuid::new_v4(),
        }
    }

    /// Serves the connection until the client disconnects or the broker shuts
    /// down.
    ///
    /// Errors that are part of normal operation — the client closing the
    /// connection, a stream finishing — are logged at debug level and not
    /// propagated, so one client's disconnect never tears down the broker.
    ///
    /// The whole connection lifetime runs inside a `connection::run` span
    /// carrying the `connection_id`, so every event and child span emitted while
    /// serving this client is attributed to it.
    pub async fn run(self, connection: quinn::Connection) {
        let peer = connection.remote_address();
        let span = info_span!(
            "connection::run",
            connection_id = %self.connection_id,
            %peer,
        );
        async move {
            // The connection is now accepted and being served; account it in the
            // active-connections gauge for its whole lifetime.
            broker_metrics::connection_opened();
            debug!("connection opened");
            let result = self.serve(connection).await;
            broker_metrics::connection_closed();
            match result {
                Ok(()) => debug!("connection closed cleanly"),
                Err(e) => debug!(error = %e, "connection ended"),
            }
        }
        .instrument(span)
        .await
    }

    /// The fallible body of [`run`](Self::run).
    async fn serve(&self, connection: quinn::Connection) -> Result<(), ConnError> {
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
                };
            result
        }
        .instrument(accept_span)
        .await?;

        let (send, mut recv) = match accepted {
            Some(pair) => pair,
            None => return Ok(()),
        };

        // A writer task owns the control send stream; the command loop and
        // PING/PONG/ERROR replies write by sending frames down this channel.
        let (out_tx, out_rx) = mpsc::channel::<Frame>(CONTROL_CAPACITY);
        let writer = tokio::spawn(control_writer_task(send, out_rx, self.cancel.child_token()));

        // One entry per active topic subscription on this connection.
        let mut subscriptions: HashMap<TopicName, Subscription> = HashMap::new();

        // A per-connection publish rate limiter, present only when the broker is
        // configured with a default rate limit. Owned here and never shared, so
        // the single-threaded poll-based driving in `handle_publish` is sound.
        let mut rate_limiter = self
            .config
            .default_rate_limit
            .as_ref()
            .map(crate::rate_limit::PublishRateLimiter::new);

        let result = self
            .command_loop(
                &mut recv,
                &out_tx,
                &connection,
                &mut subscriptions,
                &mut rate_limiter,
            )
            .await;

        // Tear down: stop each subscription's tasks, then end the control writer.
        for (_, sub) in subscriptions.drain() {
            sub.shutdown(&self.registry);
        }
        drop(out_tx);
        // Awaiting the writer flushes buffered control frames; ignore a JoinError.
        let _ = writer.await;

        result
    }

    /// Reads and dispatches frames until the stream ends or shutdown fires.
    async fn command_loop(
        &self,
        recv: &mut quinn::RecvStream,
        out_tx: &mpsc::Sender<Frame>,
        connection: &quinn::Connection,
        subscriptions: &mut HashMap<TopicName, Subscription>,
        rate_limiter: &mut Option<crate::rate_limit::PublishRateLimiter>,
    ) -> Result<(), ConnError> {
        loop {
            let frame = tokio::select! {
                read = read_frame(recv) => read,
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
                Ok(frame) => {
                    self.handle_frame(frame, out_tx, connection, subscriptions, rate_limiter)
                        .await?
                }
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
        connection: &quinn::Connection,
        subscriptions: &mut HashMap<TopicName, Subscription>,
        rate_limiter: &mut Option<crate::rate_limit::PublishRateLimiter>,
    ) -> Result<(), ConnError> {
        let span = info_span!(
            "connection::handle_command",
            command = command_name(&frame),
            topic = frame_topic(&frame),
        );
        self.dispatch_frame(frame, out_tx, connection, subscriptions, rate_limiter)
            .instrument(span)
            .await
    }

    /// Dispatches a decoded frame to its handler. Separated from
    /// [`handle_frame`](Self::handle_frame) so the span wraps the whole dispatch.
    async fn dispatch_frame(
        &self,
        frame: Frame,
        out_tx: &mpsc::Sender<Frame>,
        connection: &quinn::Connection,
        subscriptions: &mut HashMap<TopicName, Subscription>,
        rate_limiter: &mut Option<crate::rate_limit::PublishRateLimiter>,
    ) -> Result<(), ConnError> {
        match frame {
            Frame::Subscribe { topic } => {
                self.handle_subscribe(topic, out_tx, connection, subscriptions)
                    .await?;
            }
            Frame::Publish {
                topic,
                content_type,
                priority,
                payload,
            } => {
                self.handle_publish(topic, content_type, priority, payload, out_tx, rate_limiter)
                    .await?;
            }
            Frame::Ack { msg_id } => {
                self.handle_ack(msg_id, subscriptions);
            }
            Frame::Replay { topic, from } => {
                self.handle_replay(topic, from, out_tx, subscriptions)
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
            Frame::Auth { .. } => {
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: "AUTH is not supported by this broker".to_string(),
                    })
                    .await;
            }
        }
        Ok(())
    }

    /// Handles a `SUBSCRIBE`: opens the topic's dedicated uni stream and starts
    /// its forwarder and writer tasks.
    async fn handle_subscribe(
        &self,
        topic: TopicName,
        out_tx: &mpsc::Sender<Frame>,
        connection: &quinn::Connection,
        subscriptions: &mut HashMap<TopicName, Subscription>,
    ) -> Result<(), ConnError> {
        debug!("subscribe");

        // A repeat SUBSCRIBE on the same connection/topic is a no-op: the first
        // subscription's stream already carries every message.
        if subscriptions.contains_key(&topic) {
            debug!("already subscribed on this connection; ignoring");
            return Ok(());
        }

        let subscription = match self.registry.subscribe(&topic).await {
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

        // Dedicated uni stream for this topic's deliveries.
        let uni = connection.open_uni().await?;
        let (delivery_tx, delivery_rx) = mpsc::channel::<Frame>(DELIVERY_CAPACITY);
        let writer = tokio::spawn(delivery_writer_task(
            uni,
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
        rate_limiter: &mut Option<crate::rate_limit::PublishRateLimiter>,
    ) -> Result<(), ConnError> {
        // Rate limit first, before any work: a throttled publish should cost the
        // broker nothing beyond the rejection.
        if let Some(limiter) = rate_limiter.as_mut() {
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

        if payload.len() > self.config.max_payload_bytes {
            warn!(%topic, len = payload.len(), "rejecting oversized payload");
            let _ = out_tx
                .send(Frame::Error {
                    code: ErrorCode::PayloadTooLarge,
                    message: format!(
                        "payload of {} bytes exceeds limit of {}",
                        payload.len(),
                        self.config.max_payload_bytes
                    ),
                })
                .await;
            return Ok(());
        }

        match self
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
            self.registry.ack(topic, sub.subscriber_id, msg_id);
        }
    }

    /// Handles a `REPLAY`: streams the topic's WAL history from `from` onto the
    /// topic's dedicated delivery stream.
    #[tracing::instrument(
        name = "topic::replay",
        skip(self, out_tx, subscriptions),
        fields(topic = %topic, from_id = from.as_u64())
    )]
    async fn handle_replay(
        &self,
        topic: TopicName,
        from: MessageId,
        out_tx: &mpsc::Sender<Frame>,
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

        let reader = match self.registry.open_replay_reader(&topic).await {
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

/// Owns the control send stream and writes every outbound frame in order.
async fn control_writer_task(
    mut send: quinn::SendStream,
    mut out_rx: mpsc::Receiver<Frame>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            maybe_frame = out_rx.recv() => match maybe_frame {
                Some(frame) => {
                    if let Err(e) = write_frame(&mut send, &frame).await {
                        debug!(error = %e, "control write failed; ending writer");
                        return;
                    }
                }
                // All senders dropped: connection is tearing down. Finish the
                // stream so the client sees a clean end.
                None => {
                    let _ = send.finish();
                    return;
                }
            },
            _ = cancel.cancelled() => {
                let _ = send.finish();
                return;
            }
        }
    }
}

/// Owns one topic's unidirectional delivery stream and writes its frames.
async fn delivery_writer_task(
    mut send: quinn::SendStream,
    mut delivery_rx: mpsc::Receiver<Frame>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            maybe_frame = delivery_rx.recv() => match maybe_frame {
                Some(frame) => {
                    if let Err(e) = write_frame(&mut send, &frame).await {
                        debug!(error = %e, "delivery write failed; ending writer");
                        return;
                    }
                }
                None => {
                    let _ = send.finish();
                    return;
                }
            },
            _ = cancel.cancelled() => {
                let _ = send.finish();
                return;
            }
        }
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
async fn acquire_publish_permit(limiter: &mut crate::rate_limit::PublishRateLimiter) -> bool {
    if limiter.try_acquire().await {
        return true;
    }
    tokio::task::yield_now().await;
    limiter.try_acquire().await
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

/// Returns `true` if an I/O error from the frame reader means the connection
/// has closed, rather than that the client sent a malformed frame.
///
/// quinn maps a lost or closed connection to [`std::io::ErrorKind::NotConnected`]
/// and a peer reset to [`std::io::ErrorKind::ConnectionReset`] when surfacing
/// `ReadError` through `AsyncRead`. We also treat the usual transport-shutdown
/// kinds as disconnects. A genuine protocol fault (for example quinn's
/// illegal-ordered-read, which maps to `InvalidInput`) is deliberately not
/// matched here so it still reaches the malformed-frame path.
fn is_disconnect(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    matches!(
        error.kind(),
        UnexpectedEof | NotConnected | ConnectionReset | ConnectionAborted | BrokenPipe
    )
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
