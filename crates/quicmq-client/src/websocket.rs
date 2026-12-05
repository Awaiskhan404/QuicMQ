//! The WebSocket transport for [`QuicMQClient`](crate::QuicMQClient).
//!
//! Speaks the same frame protocol as QUIC over one WebSocket: every frame is
//! sent as its own binary message, and inbound binary messages may carry one
//! or more whole frames. Because every subscription shares the socket, all
//! inbound frames — control replies and `DELIVER`s alike — are read by a
//! single task and routed by topic.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use quicmq_core::codec::{decode_frame_from, encode_frame, FRAME_HEADER_LEN, MAX_FRAME_PAYLOAD};
use quicmq_core::{Frame, ProtocolError};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Notify};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tracing::debug;

use crate::config::{ClientConfig, WebSocketOptions};
use crate::error::ClientError;

/// How long a close frame may take to write before the writer gives up.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// The byte stream under the client's WebSocket.
pub(crate) enum ClientIo {
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Plain(TcpStream),
}

impl AsyncRead for ClientIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            ClientIo::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            ClientIo::Plain(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ClientIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            ClientIo::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            ClientIo::Plain(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            ClientIo::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            ClientIo::Plain(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            ClientIo::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            ClientIo::Plain(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub(crate) type ClientWs = WebSocketStream<ClientIo>;

/// Opens the TCP connection, the optional TLS session, and the WebSocket.
pub(crate) async fn connect(
    config: &ClientConfig,
    options: &WebSocketOptions,
) -> Result<ClientWs, ClientError> {
    let tcp = TcpStream::connect(config.server_addr)
        .await
        .map_err(|e| ClientError::Connect(format!("TCP connect failed: {e}")))?;
    let _ = tcp.set_nodelay(true);

    let (io, scheme) = if options.tls {
        let crypto = config.rustls_config(b"http/1.1")?;
        let connector = tokio_rustls::TlsConnector::from(Arc::new(crypto));
        let name = ServerName::try_from(config.server_name().to_string())
            .map_err(|e| ClientError::Tls(format!("invalid server name: {e}")))?;
        let tls = connector
            .connect(name, tcp)
            .await
            .map_err(|e| ClientError::Tls(format!("TLS handshake failed: {e}")))?;
        (ClientIo::Tls(Box::new(tls)), "wss")
    } else {
        (ClientIo::Plain(tcp), "ws")
    };

    let path = if options.path.starts_with('/') {
        options.path.clone()
    } else {
        format!("/{}", options.path)
    };
    let url = format!(
        "{scheme}://{}:{}{path}",
        config.server_name(),
        config.server_addr.port()
    );
    let (ws, _response) =
        tokio_tungstenite::client_async_with_config(url, io, Some(protocol_config()))
            .await
            .map_err(|e| ClientError::WebSocket(format!("WebSocket handshake failed: {e}")))?;
    Ok(ws)
}

/// The tungstenite protocol configuration: accept one maximum-size frame per
/// message, matching the broker.
fn protocol_config() -> WebSocketConfig {
    let max = MAX_FRAME_PAYLOAD as usize + FRAME_HEADER_LEN;
    WebSocketConfig::default()
        .max_message_size(Some(max))
        .max_frame_size(Some(max))
}

/// Sends `AUTH` as the first message and waits for the broker's verdict.
pub(crate) async fn authenticate(
    ws: &mut ClientWs,
    token: Bytes,
    idle_timeout: Duration,
) -> Result<String, ClientError> {
    ws.send(Message::Binary(encode_frame(&Frame::Auth { token })))
        .await
        .map_err(|e| ClientError::WebSocket(e.to_string()))?;
    let mut reader = FrameReader::new(&mut *ws, idle_timeout);
    loop {
        match reader.next_frame().await {
            Ok(frame) => {
                if let Some(verdict) = crate::auth_verdict(frame) {
                    return verdict;
                }
            }
            Err(ProtocolError::UnexpectedEof) => return Err(ClientError::ConnectionClosed),
            Err(ProtocolError::Io(e)) => return Err(ClientError::WebSocket(e.to_string())),
            // A malformed frame is not a verdict; keep waiting.
            Err(_) => {}
        }
    }
}

/// Decodes inbound frames from WebSocket messages, one at a time.
pub(crate) struct FrameReader<S> {
    stream: S,
    buffer: Bytes,
    idle_timeout: Duration,
    /// The code and reason of the broker's close frame, once one arrived.
    close: Option<(u16, String)>,
}

impl<S> FrameReader<S>
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    pub(crate) fn new(stream: S, idle_timeout: Duration) -> Self {
        Self {
            stream,
            buffer: Bytes::new(),
            idle_timeout,
            close: None,
        }
    }

    /// The code and reason of the close frame the broker sent, if any.
    pub(crate) fn close_frame(&self) -> Option<&(u16, String)> {
        self.close.as_ref()
    }

    /// Returns the next inbound frame.
    ///
    /// A malformed frame inside a message is reported as an error but leaves
    /// the reader usable. The end of the WebSocket (close message, end of
    /// stream, transport error) is [`ProtocolError::UnexpectedEof`] or an I/O
    /// error; so is receiving nothing at all for `idle_timeout`, since the
    /// broker pings well within that window.
    pub(crate) async fn next_frame(&mut self) -> Result<Frame, ProtocolError> {
        loop {
            if !self.buffer.is_empty() {
                return decode_frame_from(&mut self.buffer, MAX_FRAME_PAYLOAD);
            }
            let next = tokio::time::timeout(self.idle_timeout, self.stream.next())
                .await
                .map_err(|_| {
                    ProtocolError::Io(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "no traffic from broker within the WebSocket idle timeout",
                    ))
                })?;
            match next {
                None => return Err(ProtocolError::UnexpectedEof),
                Some(Ok(Message::Close(frame))) => {
                    self.close = frame.map(|f| (u16::from(f.code), f.reason.to_string()));
                    return Err(ProtocolError::UnexpectedEof);
                }
                Some(Ok(Message::Binary(data))) => self.buffer = data,
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    return Err(ProtocolError::Io(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        e.to_string(),
                    )))
                }
            }
        }
    }
}

/// Owns the outbound half of the WebSocket: writes every queued frame as a
/// binary message, and sends a close when asked or when every sender is gone.
pub(crate) async fn writer_task(
    mut sink: SplitSink<ClientWs, Message>,
    mut out_rx: mpsc::Receiver<Frame>,
    close: Arc<Notify>,
) {
    loop {
        tokio::select! {
            maybe_frame = out_rx.recv() => match maybe_frame {
                Some(frame) => {
                    let mut result = sink.feed(Message::Binary(encode_frame(&frame))).await;
                    while result.is_ok() {
                        match out_rx.try_recv() {
                            Ok(next) => {
                                result = sink.feed(Message::Binary(encode_frame(&next))).await;
                            }
                            Err(_) => break,
                        }
                    }
                    if let Err(e) = result.and(sink.flush().await) {
                        debug!(error = %e, "websocket writer failed");
                        return;
                    }
                }
                None => break,
            },
            _ = close.notified() => break,
        }
    }
    let frame = CloseFrame {
        code: CloseCode::Normal,
        reason: "".into(),
    };
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
        let _ = sink.send(Message::Close(Some(frame))).await;
        let _ = sink.close().await;
    })
    .await;
}

/// The inbound half, typed for the reader task.
pub(crate) type ClientWsStream = SplitStream<ClientWs>;
