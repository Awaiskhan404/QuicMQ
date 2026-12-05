//! The WebSocket transport: the same frame protocol over `ws://` / `wss://`.
//!
//! Each binary WebSocket message carries one or more complete frames in the
//! standard encoding; the broker always sends exactly one frame per message.
//! All of a connection's traffic — control replies and every subscription's
//! `DELIVER` frames — is multiplexed onto the single WebSocket, which is safe
//! because each `DELIVER` names its topic.
//!
//! The protocol logic itself is shared with QUIC: this module only adapts a
//! WebSocket into the [`ControlReader`](crate::transport::ControlReader) /
//! writer-task shape the connection handler consumes.

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use quicmq_core::codec::{decode_frame_from, FRAME_HEADER_LEN, MAX_FRAME_PAYLOAD};
use quicmq_core::error::{APPLICATION_CODE_MAX, APPLICATION_CODE_MIN};
use quicmq_core::{ErrorCode, Frame, ProtocolError};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig as WsProtocolConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::WebSocketStream;
use tokio_util::either::Either;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, warn};

use crate::config::WebSocketConfig;
use crate::transport::{FrameReceiver, Outbound};

/// The byte stream under a WebSocket: TLS-wrapped TCP, or plain TCP.
pub(crate) type WsIo = Either<tokio_rustls::server::TlsStream<TcpStream>, TcpStream>;

/// How long to wait for a close frame to be written during teardown before
/// giving up on a peer that is not reading.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// How long the accept loop backs off after a failed `accept` (for example
/// when the process is out of file descriptors) before trying again.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// The longest close reason a WebSocket close frame carries, in bytes.
const MAX_CLOSE_REASON: usize = 123;

/// The code and reason a connection's WebSocket writer closes with, set by the
/// connection handler before it drops its sender. Unset means a normal close.
#[derive(Clone, Default)]
pub(crate) struct CloseCell(Arc<std::sync::Mutex<Option<(u16, String)>>>);

impl CloseCell {
    /// Records the protocol close `code` and `reason`.
    pub(crate) fn set(&self, code: u16, reason: &str) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some((code, reason.to_string()));
    }

    /// The WebSocket close code and reason to send. Application codes
    /// (`4000..=4999`) are sent as they are; the broker's own codes map onto
    /// the closest WebSocket code (the precise one is in the `GOAWAY`).
    fn take(&self) -> (CloseCode, String) {
        let recorded = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        match recorded {
            None => (CloseCode::Normal, String::new()),
            Some((code, mut reason)) => {
                let ws_code = if (APPLICATION_CODE_MIN..=APPLICATION_CODE_MAX).contains(&code) {
                    CloseCode::from(code)
                } else if code == ErrorCode::ShuttingDown.as_u16() {
                    CloseCode::Away
                } else {
                    CloseCode::Policy
                };
                let mut end = reason.len().min(MAX_CLOSE_REASON);
                while end > 0 && !reason.is_char_boundary(end) {
                    end -= 1;
                }
                reason.truncate(end);
                (ws_code, reason)
            }
        }
    }
}

/// The tungstenite protocol configuration for a broker WebSocket whose
/// frames may carry at most `frame_limit` payload bytes: a message may hold
/// one such frame, so a client cannot make the broker buffer more.
pub(crate) fn protocol_config(frame_limit: u32) -> WsProtocolConfig {
    let max_message = frame_limit.min(MAX_FRAME_PAYLOAD) as usize + FRAME_HEADER_LEN;
    WsProtocolConfig::default()
        .max_message_size(Some(max_message))
        .max_frame_size(Some(max_message))
}

/// A bound WebSocket listener, ready to accept once the broker runs.
pub(crate) struct WsListener {
    pub(crate) listener: TcpListener,
    pub(crate) acceptor: Option<tokio_rustls::TlsAcceptor>,
    pub(crate) config: WebSocketConfig,
}

/// Accepts TCP connections until `cancel` fires, handing each to `on_accept`
/// in its own tracked task.
///
/// The TLS and WebSocket handshakes run inside the spawned task, never in this
/// loop, so a slow or malicious peer cannot delay other accepts.
pub(crate) async fn accept_loop<F, Fut>(
    listener: TcpListener,
    tracker: TaskTracker,
    cancel: CancellationToken,
    on_accept: F,
) where
    F: Fn(TcpStream, SocketAddr) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    // Small frames dominate this protocol; do not let Nagle's
                    // algorithm hold them back.
                    let _ = stream.set_nodelay(true);
                    tracker.spawn(on_accept(stream, peer));
                }
                Err(e) => {
                    warn!(error = %e, "websocket accept failed");
                    tokio::select! {
                        _ = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {}
                        _ = cancel.cancelled() => return,
                    }
                }
            },
            _ = cancel.cancelled() => {
                debug!("shutdown requested; halting websocket accept loop");
                return;
            }
        }
    }
}

/// Performs the optional TLS handshake and then the WebSocket upgrade.
pub(crate) async fn handshake(
    stream: TcpStream,
    acceptor: Option<&tokio_rustls::TlsAcceptor>,
    frame_limit: u32,
) -> Result<WebSocketStream<WsIo>, String> {
    let io: WsIo = match acceptor {
        Some(acceptor) => Either::Left(
            acceptor
                .accept(stream)
                .await
                .map_err(|e| format!("TLS handshake failed: {e}"))?,
        ),
        None => Either::Right(stream),
    };
    tokio_tungstenite::accept_async_with_config(io, Some(protocol_config(frame_limit)))
        .await
        .map_err(|e| format!("WebSocket handshake failed: {e}"))
}

/// Reads frames out of the inbound half of a WebSocket.
pub(crate) struct WsReader {
    stream: SplitStream<WebSocketStream<WsIo>>,
    /// Undecoded remainder of the current binary message.
    buffer: Bytes,
    idle_timeout: Duration,
}

impl WsReader {
    pub(crate) fn new(stream: SplitStream<WebSocketStream<WsIo>>, idle_timeout: Duration) -> Self {
        Self {
            stream,
            buffer: Bytes::new(),
            idle_timeout,
        }
    }

    /// Returns the next frame, reading further messages as needed.
    ///
    /// Pings and pongs are activity, not data: they restart the idle timer and
    /// are otherwise skipped (tungstenite answers pings itself). A close
    /// message or end of stream is reported as
    /// [`ProtocolError::UnexpectedEof`]; going `idle_timeout` without any
    /// inbound message as a `TimedOut` I/O error, which the handler treats as a
    /// disconnect.
    pub(crate) async fn read_frame(&mut self, max_payload: u32) -> Result<Frame, ProtocolError> {
        loop {
            if !self.buffer.is_empty() {
                return decode_frame_from(&mut self.buffer, max_payload);
            }
            let next = tokio::time::timeout(self.idle_timeout, self.stream.next())
                .await
                .map_err(|_| {
                    ProtocolError::Io(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "websocket idle timeout",
                    ))
                })?;
            match next {
                None | Some(Ok(Message::Close(_))) => return Err(ProtocolError::UnexpectedEof),
                Some(Ok(Message::Binary(data))) => self.buffer = data,
                Some(Ok(Message::Text(_))) => {
                    return Err(ProtocolError::Malformed(
                        "text WebSocket messages are not supported; send frames as binary",
                    ))
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
                Some(Err(e)) => return Err(ws_read_error(e)),
            }
        }
    }
}

/// Maps a tungstenite read error onto the protocol error the handler expects.
///
/// Every tungstenite read error leaves the WebSocket unusable, so all are
/// reported as I/O errors of a disconnect kind rather than as malformed frames
/// the handler would try to keep reading past.
fn ws_read_error(error: WsError) -> ProtocolError {
    match error {
        WsError::ConnectionClosed | WsError::AlreadyClosed => ProtocolError::UnexpectedEof,
        WsError::Io(e) => ProtocolError::Io(e),
        other => ProtocolError::Io(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            other.to_string(),
        )),
    }
}

/// Owns the outbound half of a WebSocket and writes every queued frame as one
/// binary message, pinging the client every `ping_interval`.
///
/// Frames queued back-to-back are written with a single flush. When every
/// sender is dropped the writer sends a close frame with the code and reason in
/// `close` (a normal close if unset), bounded by [`CLOSE_TIMEOUT`]. Like the
/// QUIC control writer it watches no cancellation token, so a final `GOAWAY`
/// or `ERROR` is flushed before the close.
pub(crate) async fn writer_task(
    mut sink: SplitSink<WebSocketStream<WsIo>, Message>,
    mut out_rx: FrameReceiver,
    ping_interval: Duration,
    close_with: CloseCell,
) {
    let start = tokio::time::Instant::now() + ping_interval;
    let mut ping = tokio::time::interval_at(start, ping_interval);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            maybe_frame = out_rx.recv() => match maybe_frame {
                Some(frame) => {
                    if let Err(e) = write_batch(&mut sink, frame, &mut out_rx).await {
                        debug!(error = %e, "websocket write failed; ending writer");
                        return;
                    }
                }
                None => {
                    let (code, reason) = close_with.take();
                    close(&mut sink, code, reason).await;
                    return;
                }
            },
            _ = ping.tick() => {
                if let Err(e) = sink.send(Message::Ping(Bytes::new())).await {
                    debug!(error = %e, "websocket ping failed; ending writer");
                    return;
                }
            }
        }
    }
}

/// Writes `first` and any frames already queued behind it, then flushes once.
///
/// A shared, already encoded `DELIVER` becomes the binary message as it is.
async fn write_batch(
    sink: &mut SplitSink<WebSocketStream<WsIo>, Message>,
    first: Outbound,
    out_rx: &mut FrameReceiver,
) -> Result<(), WsError> {
    sink.feed(Message::Binary(first.into_bytes())).await?;
    while let Ok(outbound) = out_rx.try_recv() {
        sink.feed(Message::Binary(outbound.into_bytes())).await?;
    }
    sink.flush().await
}

/// Sends a close frame with `code` and `reason`, bounded by [`CLOSE_TIMEOUT`].
async fn close(
    sink: &mut SplitSink<WebSocketStream<WsIo>, Message>,
    code: CloseCode,
    reason: String,
) {
    let frame = CloseFrame {
        code,
        reason: reason.into(),
    };
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
        let _ = sink.send(Message::Close(Some(frame))).await;
        let _ = sink.close().await;
    })
    .await;
}
