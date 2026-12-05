//! The transport seam between the protocol logic and the wire.
//!
//! [`ConnectionHandler`](crate::connection::ConnectionHandler) implements the
//! protocol — authentication, subscribe/publish/replay, fan-out — once, against
//! the small set of operations defined here. Each wire transport supplies:
//!
//! - a [`ControlReader`] yielding inbound frames from the client;
//! - a control writer task draining an `mpsc` channel of outbound frames;
//! - a [`DeliveryOpener`] that creates one [`DeliverySink`] per subscription.
//!
//! Over QUIC the control channel is the client's bidirectional stream and each
//! delivery sink is a dedicated unidirectional stream. Over WebSocket every
//! direction shares the one socket: the reader decodes frames from binary
//! messages and every delivery sink feeds the connection's single writer.
//! Keeping these as enums rather than trait objects keeps the per-frame hot
//! path free of boxing.

use bytes::Bytes;
use quicmq_core::codec::{encode_frame, read_frame_with_limit};
use quicmq_core::{Frame, ProtocolError};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::debug;

/// How long a finishing QUIC control stream waits for the peer to acknowledge
/// its final frames before the connection may be torn down.
const FINISH_LINGER: std::time::Duration = std::time::Duration::from_secs(1);

use crate::websocket::WsReader;

/// The wire transport a client connection arrived on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TransportKind {
    /// A QUIC connection: one control stream plus one delivery stream per
    /// subscription.
    Quic,
    /// A WebSocket connection (`ws://` or `wss://`): every frame in both
    /// directions travels over the one socket.
    WebSocket,
}

impl TransportKind {
    /// A short lowercase name for logs and metric labels.
    pub fn as_str(self) -> &'static str {
        match self {
            TransportKind::Quic => "quic",
            TransportKind::WebSocket => "websocket",
        }
    }
}

impl std::fmt::Display for TransportKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One frame on its way to a client.
pub(crate) enum Outbound {
    /// A frame still to be encoded.
    Frame(Frame),
    /// A frame already encoded: a `DELIVER` whose bytes every subscriber of
    /// the message shares ([`crate::fanout`]).
    Encoded(Bytes),
}

impl Outbound {
    /// The frame's wire bytes.
    pub(crate) fn into_bytes(self) -> Bytes {
        match self {
            Outbound::Frame(frame) => encode_frame(&frame),
            Outbound::Encoded(bytes) => bytes,
        }
    }
}

/// The sending side of a connection's (or one subscription's) outbound
/// frame channel.
#[derive(Clone)]
pub(crate) struct FrameSender(mpsc::Sender<Outbound>);

/// The receiving side of a [`FrameSender`]'s channel.
pub(crate) type FrameReceiver = mpsc::Receiver<Outbound>;

/// The channel's receiver has gone: the writer stopped.
#[derive(Debug)]
pub(crate) struct WriterGone;

impl FrameSender {
    /// A bounded outbound channel.
    pub(crate) fn channel(capacity: usize) -> (Self, FrameReceiver) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        (Self(tx), rx)
    }

    /// Queues `frame`, waiting for room.
    pub(crate) async fn send(&self, frame: Frame) -> Result<(), WriterGone> {
        self.0
            .send(Outbound::Frame(frame))
            .await
            .map_err(|_| WriterGone)
    }

    /// Queues an already encoded frame, waiting for room.
    pub(crate) async fn send_encoded(&self, bytes: Bytes) -> Result<(), WriterGone> {
        self.0
            .send(Outbound::Encoded(bytes))
            .await
            .map_err(|_| WriterGone)
    }

    async fn send_outbound(&self, outbound: Outbound) -> Result<(), WriterGone> {
        self.0.send(outbound).await.map_err(|_| WriterGone)
    }
}

/// Reads inbound frames from a connection's control channel.
pub(crate) enum ControlReader {
    /// The receive half of the client's QUIC control stream.
    Quic(quinn::RecvStream),
    /// The inbound half of a WebSocket.
    WebSocket(WsReader),
}

impl ControlReader {
    /// Reads the next frame, rejecting any whose payload exceeds `max_payload`.
    ///
    /// A cleanly closed channel is reported as
    /// [`ProtocolError::UnexpectedEof`]; a lost connection as an I/O error.
    pub(crate) async fn read_frame(&mut self, max_payload: u32) -> Result<Frame, ProtocolError> {
        match self {
            ControlReader::Quic(recv) => read_frame_with_limit(recv, max_payload).await,
            ControlReader::WebSocket(reader) => reader.read_frame(max_payload).await,
        }
    }
}

/// Creates the per-subscription delivery sinks for one connection.
pub(crate) enum DeliveryOpener {
    /// Opens a fresh unidirectional QUIC stream per subscription.
    Quic(quinn::Connection),
    /// Hands every subscription the connection's single outbound channel.
    Shared(FrameSender),
}

impl DeliveryOpener {
    /// Opens the sink one subscription's `DELIVER` frames are written to.
    pub(crate) async fn open(&self) -> Result<DeliverySink, quinn::ConnectionError> {
        match self {
            DeliveryOpener::Quic(connection) => {
                Ok(DeliverySink::Quic(connection.open_uni().await?))
            }
            DeliveryOpener::Shared(out_tx) => Ok(DeliverySink::Shared(out_tx.clone())),
        }
    }
}

/// Where one subscription's `DELIVER` frames are written.
pub(crate) enum DeliverySink {
    /// A dedicated unidirectional QUIC stream.
    Quic(quinn::SendStream),
    /// The connection's shared outbound channel (WebSocket).
    Shared(FrameSender),
}

impl DeliverySink {
    /// Writes one frame. An error means the sink is gone for good.
    async fn write(&mut self, outbound: Outbound) -> Result<(), ProtocolError> {
        match self {
            DeliverySink::Quic(send) => write_chunk(send, outbound.into_bytes()).await,
            DeliverySink::Shared(out_tx) => out_tx.send_outbound(outbound).await.map_err(|_| {
                ProtocolError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "connection writer has stopped",
                ))
            }),
        }
    }

    /// Signals a clean end of the sink.
    fn finish(&mut self) {
        match self {
            DeliverySink::Quic(send) => {
                let _ = send.finish();
            }
            // The shared writer belongs to the connection, not the
            // subscription; dropping this sender is all a subscription does.
            DeliverySink::Shared(_) => {}
        }
    }
}

/// Owns one subscription's [`DeliverySink`] and writes every frame queued for
/// it, in order, until the channel closes or `cancel` fires.
pub(crate) async fn delivery_writer_task(
    mut sink: DeliverySink,
    mut delivery_rx: FrameReceiver,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            maybe_frame = delivery_rx.recv() => match maybe_frame {
                Some(frame) => {
                    if let Err(e) = sink.write(frame).await {
                        debug!(error = %e, "delivery write failed; ending writer");
                        return;
                    }
                }
                None => {
                    sink.finish();
                    return;
                }
            },
            _ = cancel.cancelled() => {
                sink.finish();
                return;
            }
        }
    }
}

/// Owns the QUIC control send stream and writes every outbound frame in order,
/// until every sender is dropped.
///
/// It deliberately watches no cancellation token: on shutdown or close the
/// connection handler queues a final `GOAWAY` (or `ERROR`) and then drops its
/// sender, and the writer must flush that frame first. The handler bounds the
/// wait and aborts a writer whose peer does not read.
pub(crate) async fn quic_control_writer_task(
    mut send: quinn::SendStream,
    mut out_rx: FrameReceiver,
) {
    while let Some(outbound) = out_rx.recv().await {
        if let Err(e) = write_chunk(&mut send, outbound.into_bytes()).await {
            debug!(error = %e, "control write failed; ending writer");
            return;
        }
    }
    // All senders dropped: connection is tearing down. Finish the stream so
    // the client sees a clean end, and give the peer a moment to acknowledge
    // the final frames (such as an ERROR or GOAWAY explaining an imminent
    // close): closing the connection discards stream data the peer has not
    // yet acknowledged.
    let _ = send.finish();
    let _ = tokio::time::timeout(FINISH_LINGER, send.stopped()).await;
}

/// Writes `bytes` to a QUIC stream without copying them: the stream keeps a
/// reference to the buffer until the peer acknowledges it.
async fn write_chunk(send: &mut quinn::SendStream, bytes: Bytes) -> Result<(), ProtocolError> {
    send.write_chunk(bytes)
        .await
        .map_err(|e| ProtocolError::Io(std::io::Error::from(e)))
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
pub(crate) fn is_disconnect(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    matches!(
        error.kind(),
        UnexpectedEof | NotConnected | ConnectionReset | ConnectionAborted | BrokenPipe | TimedOut
    )
}
