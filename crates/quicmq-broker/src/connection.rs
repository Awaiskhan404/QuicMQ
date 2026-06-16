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
use tracing::{debug, warn};

use crate::config::BrokerConfig;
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
    /// Feeds the topic's dedicated unidirectional delivery stream. Both the
    /// live forwarder and `REPLAY` send `DELIVER` frames here.
    delivery_tx: mpsc::Sender<Frame>,
    /// The live-fan-out forwarder task.
    forwarder: tokio::task::JoinHandle<()>,
    /// The task owning the uni `SendStream`.
    writer: tokio::task::JoinHandle<()>,
}

impl Subscription {
    /// Aborts the subscription's tasks. Dropping `delivery_tx` lets the writer
    /// finish its stream cleanly once the forwarder is gone.
    fn shutdown(self) {
        self.forwarder.abort();
        drop(self.delivery_tx);
        self.writer.abort();
    }
}

/// Handles a single client connection for its entire lifetime.
pub struct ConnectionHandler {
    registry: Arc<Registry>,
    config: Arc<BrokerConfig>,
    cancel: CancellationToken,
}

impl ConnectionHandler {
    /// Creates a handler bound to the shared registry, config, and a child
    /// cancellation token derived from the broker's.
    pub fn new(
        registry: Arc<Registry>,
        config: Arc<BrokerConfig>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            registry,
            config,
            cancel,
        }
    }

    /// Serves the connection until the client disconnects or the broker shuts
    /// down.
    ///
    /// Errors that are part of normal operation — the client closing the
    /// connection, a stream finishing — are logged at debug level and not
    /// propagated, so one client's disconnect never tears down the broker.
    pub async fn run(self, connection: quinn::Connection) {
        let peer = connection.remote_address();
        match self.serve(connection).await {
            Ok(()) => debug!(%peer, "connection closed cleanly"),
            Err(e) => debug!(%peer, error = %e, "connection ended"),
        }
    }

    /// The fallible body of [`run`](Self::run).
    async fn serve(&self, connection: quinn::Connection) -> Result<(), ConnError> {
        // The control stream: a single bidi stream the client opens on connect.
        let (send, mut recv) = tokio::select! {
            accepted = connection.accept_bi() => accepted?,
            _ = self.cancel.cancelled() => return Ok(()),
        };

        // A writer task owns the control send stream; the command loop and
        // PING/PONG/ERROR replies write by sending frames down this channel.
        let (out_tx, out_rx) = mpsc::channel::<Frame>(CONTROL_CAPACITY);
        let writer = tokio::spawn(control_writer_task(send, out_rx, self.cancel.child_token()));

        // One entry per active topic subscription on this connection.
        let mut subscriptions: HashMap<TopicName, Subscription> = HashMap::new();

        let result = self
            .command_loop(&mut recv, &out_tx, &connection, &mut subscriptions)
            .await;

        // Tear down: stop each subscription's tasks, then end the control writer.
        for (_, sub) in subscriptions.drain() {
            sub.shutdown();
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
                    self.handle_frame(frame, out_tx, connection, subscriptions)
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
    async fn handle_frame(
        &self,
        frame: Frame,
        out_tx: &mpsc::Sender<Frame>,
        connection: &quinn::Connection,
        subscriptions: &mut HashMap<TopicName, Subscription>,
    ) -> Result<(), ConnError> {
        match frame {
            Frame::Subscribe { topic } => {
                self.handle_subscribe(topic, out_tx, connection, subscriptions)
                    .await?;
            }
            Frame::Publish { topic, payload } => {
                self.handle_publish(topic, payload, out_tx).await?;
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
            Frame::Deliver { .. } | Frame::Error { .. } => {
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: "client sent a broker-only frame type".to_string(),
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
        debug!(%topic, "subscribe");

        // A repeat SUBSCRIBE on the same connection/topic is a no-op: the first
        // subscription's stream already carries every message.
        if subscriptions.contains_key(&topic) {
            debug!(%topic, "already subscribed on this connection; ignoring");
            return Ok(());
        }

        let subscription = match self.registry.subscribe(&topic).await {
            Ok(s) => s,
            Err(e) => {
                warn!(%topic, error = %e, "failed to open subscription");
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
        let forwarder = tokio::spawn(forwarder_task(
            subscription.receiver,
            delivery_tx.clone(),
            self.cancel.child_token(),
        ));

        subscriptions.insert(
            topic,
            Subscription {
                subscriber_id: subscription.id,
                delivery_tx,
                forwarder,
                writer,
            },
        );
        Ok(())
    }

    /// Handles a `PUBLISH`: validates size, then logs and fans out the payload.
    async fn handle_publish(
        &self,
        topic: TopicName,
        payload: bytes::Bytes,
        out_tx: &mpsc::Sender<Frame>,
    ) -> Result<(), ConnError> {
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

        match self.registry.publish(topic, payload).await {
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
    async fn handle_replay(
        &self,
        topic: TopicName,
        from: MessageId,
        out_tx: &mpsc::Sender<Frame>,
        subscriptions: &HashMap<TopicName, Subscription>,
    ) -> Result<(), ConnError> {
        debug!(%topic, %from, "replay");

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

/// Waits on a subscription and forwards each live message as a `DELIVER` frame
/// onto the topic's delivery channel.
async fn forwarder_task(
    mut rx: tokio::sync::broadcast::Receiver<Arc<Message>>,
    delivery_tx: mpsc::Sender<Frame>,
    cancel: CancellationToken,
) {
    use tokio::sync::broadcast::error::RecvError;

    loop {
        tokio::select! {
            received = rx.recv() => match received {
                Ok(message) => {
                    let frame = Frame::Deliver {
                        id: message.id,
                        topic: message.topic.clone(),
                        payload: message.payload.clone(),
                    };
                    // If the delivery channel is closed the stream is gone.
                    if delivery_tx.send(frame).await.is_err() {
                        return;
                    }
                }
                // This subscriber fell behind and lost `n` live messages. The
                // client can recover them with REPLAY from its last ack; here we
                // just record the gap.
                Err(RecvError::Lagged(n)) => {
                    warn!(missed = n, "subscriber lagged; messages dropped from live stream");
                }
                // The topic's sender was dropped: no more messages will arrive.
                Err(RecvError::Closed) => return,
            },
            _ = cancel.cancelled() => return,
        }
    }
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
                        id: message.id,
                        topic: message.topic.clone(),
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
