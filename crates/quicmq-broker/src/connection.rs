//! Per-connection handling: reads commands, fans out deliveries.
//!
//! Each accepted QUIC connection is served by one [`ConnectionHandler`]. In
//! Phase 1 all traffic flows over a single bidirectional stream. The handler
//! splits responsibility across three concerns:
//!
//! - the **command loop** reads frames from the client and acts on them;
//! - one **forwarder task per subscription** waits on its broadcast receiver
//!   and turns each [`Message`] into a `DELIVER` frame;
//! - a single **writer task** owns the [`quinn::SendStream`] and serializes
//!   every outbound frame, so the command loop and all forwarders can write
//!   concurrently without sharing the stream.

use std::sync::Arc;

use quicmq_core::codec::{read_frame, write_frame};
use quicmq_core::{ErrorCode, Frame, Message, ProtocolError};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::config::BrokerConfig;
use crate::registry::Registry;

/// Capacity of the outbound frame channel feeding the writer task.
///
/// Bounds how many frames may queue for a single connection before the
/// producers (command loop, forwarders) must wait, providing backpressure
/// toward a slow or stalled client socket.
const OUTBOUND_CAPACITY: usize = 256;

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
        // Phase 1: a single bidirectional stream carries everything. The client
        // opens it immediately after connecting.
        let (send, mut recv) = tokio::select! {
            accepted = connection.accept_bi() => accepted?,
            _ = self.cancel.cancelled() => return Ok(()),
        };

        // The writer task owns the send stream. Everyone else writes by sending
        // frames down this channel.
        let (out_tx, out_rx) = mpsc::channel::<Frame>(OUTBOUND_CAPACITY);
        let writer = tokio::spawn(writer_task(send, out_rx, self.cancel.child_token()));

        // Forwarder tasks are tracked so we can drop them when the connection
        // ends; each is fire-and-forget aside from that.
        let mut forwarders: Vec<tokio::task::JoinHandle<()>> = Vec::new();

        let result = self
            .command_loop(&mut recv, &out_tx, &connection, &mut forwarders)
            .await;

        // Tear down: drop the outbound sender so the writer task finishes, then
        // abort forwarders (their broadcast receivers would otherwise keep them
        // parked).
        drop(out_tx);
        for handle in forwarders {
            handle.abort();
        }
        // Awaiting the writer ensures buffered frames are flushed before we
        // return; ignore a JoinError from an aborted/panicked writer.
        let _ = writer.await;

        result
    }

    /// Reads and dispatches frames until the stream ends or shutdown fires.
    async fn command_loop(
        &self,
        recv: &mut quinn::RecvStream,
        out_tx: &mpsc::Sender<Frame>,
        connection: &quinn::Connection,
        forwarders: &mut Vec<tokio::task::JoinHandle<()>>,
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
                    self.handle_frame(frame, out_tx, connection, forwarders)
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
        forwarders: &mut Vec<tokio::task::JoinHandle<()>>,
    ) -> Result<(), ConnError> {
        match frame {
            Frame::Subscribe { topic } => {
                debug!(%topic, "subscribe");
                let rx = self.registry.subscribe(&topic);
                let handle = tokio::spawn(forwarder_task(
                    rx,
                    out_tx.clone(),
                    self.cancel.child_token(),
                ));
                forwarders.push(handle);
            }
            Frame::Publish { topic, payload } => {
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
                let delivered = self.registry.publish(topic, payload);
                debug!(delivered, "published");
            }
            Frame::Ping => {
                let _ = out_tx.send(Frame::Pong).await;
            }
            // The broker is the receiver, never the sender, of these frames.
            // A client sending them is misbehaving; reject without disconnecting.
            Frame::Deliver { .. } | Frame::Error { .. } | Frame::Pong => {
                let _ = out_tx
                    .send(Frame::Error {
                        code: ErrorCode::MalformedFrame,
                        message: "client sent a broker-only frame type".to_string(),
                    })
                    .await;
            }
        }

        // Keep the connection reference live for future per-topic streams in
        // Phase 2; touching it here documents that intent without side effects.
        let _ = connection;
        Ok(())
    }
}

/// Owns the send stream and writes every outbound frame in order.
async fn writer_task(
    mut send: quinn::SendStream,
    mut out_rx: mpsc::Receiver<Frame>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            maybe_frame = out_rx.recv() => match maybe_frame {
                Some(frame) => {
                    if let Err(e) = write_frame(&mut send, &frame).await {
                        debug!(error = %e, "write failed; ending writer");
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

/// Waits on a subscription and forwards each message as a `DELIVER` frame.
async fn forwarder_task(
    mut rx: tokio::sync::broadcast::Receiver<Arc<Message>>,
    out_tx: mpsc::Sender<Frame>,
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
                    // If the writer channel is closed the connection is gone.
                    if out_tx.send(frame).await.is_err() {
                        return;
                    }
                }
                // This subscriber fell behind and lost `n` messages. Phase 1
                // surfaces this as a log; durability arrives in Phase 2.
                Err(RecvError::Lagged(n)) => {
                    warn!(missed = n, "subscriber lagged; messages dropped");
                }
                // The topic's sender was dropped: no more messages will arrive.
                Err(RecvError::Closed) => return,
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
