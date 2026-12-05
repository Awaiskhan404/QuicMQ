//! `quicmq` — a command-line pub/sub tool for a quicmq broker.
//!
//! ```text
//! quicmq pub <topic> <message>     publish a message and exit
//!   [--content-type <type>]        default: text
//!   [--priority <level>]           default: normal
//! quicmq sub <topic>               subscribe and print messages until interrupted
//! quicmq sub <topic> --replay <id> replay WAL history from <id>, then live
//! quicmq sub <topic> --filter-content-type <type>  print only matching messages
//! ```
//!
//! `--addr` selects the broker, defaulting to `127.0.0.1:4242`. For local
//! development the CLI accepts the broker's self-signed certificate.
//! `--transport ws|ws-plain` connects to the broker's WebSocket listener
//! instead of QUIC (point `--addr` at it), and `--token` authenticates with a
//! broker that requires it.

use std::net::SocketAddr;

use anyhow::Context;
use bytes::Bytes;
use clap::{Parser, Subcommand, ValueEnum};
use quicmq_client::{
    ClientConfig, MessageContentType, MessagePriority, QuicMQClient, Transport, WebSocketOptions,
};
use quicmq_core::{MessageId, TopicName};

/// Command-line publisher and subscriber for quicmq.
#[derive(Parser, Debug)]
#[command(name = "quicmq", about, version)]
struct Cli {
    /// The broker address to connect to.
    #[arg(long, default_value = "127.0.0.1:4242", global = true)]
    addr: SocketAddr,

    /// How to reach the broker: `quic` (default), `ws` (WebSocket over TLS)
    /// or `ws-plain` (WebSocket without TLS).
    #[arg(long, value_enum, default_value_t = TransportArg::Quic, global = true)]
    transport: TransportArg,

    /// An authentication token to present on connect, for brokers that
    /// require one.
    #[arg(long, global = true)]
    token: Option<String>,

    #[command(subcommand)]
    command: Command,
}

/// CLI spelling of the client transport.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum TransportArg {
    Quic,
    Ws,
    WsPlain,
}

/// Everything needed to open a connection to the broker.
struct Target {
    addr: SocketAddr,
    transport: TransportArg,
    token: Option<String>,
}

/// The available subcommands.
#[derive(Subcommand, Debug)]
enum Command {
    /// Publish a message to a topic, then exit.
    Pub {
        /// The topic to publish to.
        topic: String,
        /// The message payload (UTF-8).
        message: String,
        /// The content type to tag the message with. Defaults to `text`.
        #[arg(long, value_enum, default_value_t = ContentTypeArg::Text)]
        content_type: ContentTypeArg,
        /// The delivery priority. Defaults to `normal`.
        #[arg(long, value_enum, default_value_t = PriorityArg::Normal)]
        priority: PriorityArg,
    },
    /// Subscribe to a topic and print messages as they arrive.
    Sub {
        /// The topic to subscribe to.
        topic: String,
        /// Replay WAL history from this message id before live delivery begins.
        ///
        /// When omitted, only messages published after subscribing are
        /// delivered. `--replay 0` replays the topic's entire history first.
        #[arg(long, value_name = "id")]
        replay: Option<u64>,
        /// Print only messages of this content type; others are skipped at the
        /// CLI (the broker still delivers every message).
        #[arg(long, value_enum, value_name = "type")]
        filter_content_type: Option<ContentTypeArg>,
    },
}

/// CLI spelling of [`MessageContentType`]. The wire enum is `#[non_exhaustive]`,
/// so the CLI keeps its own closed mirror and maps across explicitly.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum ContentTypeArg {
    Raw,
    Json,
    Protobuf,
    Msgpack,
    Cbor,
    Avro,
    Text,
    Arrow,
    SomeIp,
    Can,
    Nmea,
    Uds,
    Autosar,
    DdsCdr,
    Ros2,
    OpcUa,
    Modbus,
    Dnp3,
    Iec61850,
    Matter,
    Coap,
    Lwm2m,
}

impl From<ContentTypeArg> for MessageContentType {
    fn from(arg: ContentTypeArg) -> Self {
        match arg {
            ContentTypeArg::Raw => MessageContentType::Raw,
            ContentTypeArg::Json => MessageContentType::Json,
            ContentTypeArg::Protobuf => MessageContentType::Protobuf,
            ContentTypeArg::Msgpack => MessageContentType::MessagePack,
            ContentTypeArg::Cbor => MessageContentType::Cbor,
            ContentTypeArg::Avro => MessageContentType::Avro,
            ContentTypeArg::Text => MessageContentType::Text,
            ContentTypeArg::Arrow => MessageContentType::ArrowIpc,
            ContentTypeArg::SomeIp => MessageContentType::SomeIp,
            ContentTypeArg::Can => MessageContentType::CanFrame,
            ContentTypeArg::Nmea => MessageContentType::Nmea,
            ContentTypeArg::Uds => MessageContentType::Uds,
            ContentTypeArg::Autosar => MessageContentType::AutosarPdu,
            ContentTypeArg::DdsCdr => MessageContentType::DdsCdr,
            ContentTypeArg::Ros2 => MessageContentType::Ros2Msg,
            ContentTypeArg::OpcUa => MessageContentType::OpcUaBinary,
            ContentTypeArg::Modbus => MessageContentType::ModbusRtu,
            ContentTypeArg::Dnp3 => MessageContentType::Dnp3,
            ContentTypeArg::Iec61850 => MessageContentType::Iec61850,
            ContentTypeArg::Matter => MessageContentType::MatterTlv,
            ContentTypeArg::Coap => MessageContentType::CoapPayload,
            ContentTypeArg::Lwm2m => MessageContentType::Lwm2mTlv,
        }
    }
}

/// CLI spelling of [`MessagePriority`].
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum PriorityArg {
    Critical,
    High,
    Normal,
    Low,
}

impl From<PriorityArg> for MessagePriority {
    fn from(arg: PriorityArg) -> Self {
        match arg {
            PriorityArg::Critical => MessagePriority::Critical,
            PriorityArg::High => MessagePriority::High,
            PriorityArg::Normal => MessagePriority::Normal,
            PriorityArg::Low => MessagePriority::Low,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // `RUST_LOG` controls broker/client tracing; the CLI's own output goes to
    // stdout regardless.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let target = Target {
        addr: cli.addr,
        transport: cli.transport,
        token: cli.token,
    };

    match cli.command {
        Command::Pub {
            topic,
            message,
            content_type,
            priority,
        } => {
            publish(
                &target,
                topic,
                message,
                content_type.into(),
                priority.into(),
            )
            .await
        }
        Command::Sub {
            topic,
            replay,
            filter_content_type,
        } => {
            subscribe(
                &target,
                topic,
                replay,
                filter_content_type.map(MessageContentType::from),
            )
            .await
        }
    }
}

/// Connects to the broker, accepting its development self-signed certificate.
async fn connect(target: &Target) -> anyhow::Result<QuicMQClient> {
    let transport = match target.transport {
        TransportArg::Quic => Transport::Quic,
        TransportArg::Ws => Transport::websocket(),
        TransportArg::WsPlain => Transport::WebSocket(WebSocketOptions {
            tls: false,
            ..WebSocketOptions::default()
        }),
    };
    let mut config = ClientConfig::new(target.addr)
        .danger_accept_any_certificate()
        .with_transport(transport);
    if let Some(token) = &target.token {
        config = config.with_auth_token(token.clone().into_bytes());
    }
    QuicMQClient::connect(config)
        .await
        .with_context(|| format!("failed to connect to broker at {}", target.addr))
}

/// Publishes a single message and waits for the broker to acknowledge it.
async fn publish(
    target: &Target,
    topic: String,
    message: String,
    content_type: MessageContentType,
    priority: MessagePriority,
) -> anyhow::Result<()> {
    let topic = TopicName::new(&topic).with_context(|| format!("invalid topic {topic:?}"))?;
    let client = connect(target).await?;

    client
        .publish_typed(
            topic.clone(),
            Bytes::from(message.into_bytes()),
            content_type,
            priority,
        )
        .await
        .context("failed to publish message")?;

    // Flush so the publish reaches the broker before this process exits.
    client.flush().await.context("failed to flush publish")?;
    client.close();

    println!("published to {topic} ({content_type}, {priority:?})");
    Ok(())
}

/// Subscribes to a topic and prints each delivered message until interrupted.
///
/// When `replay` is `Some(offset)`, a `REPLAY` is requested after subscribing so
/// the broker streams WAL history from `offset` ahead of live delivery; replayed
/// and live messages arrive on the same subscription.
async fn subscribe(
    target: &Target,
    topic: String,
    replay: Option<u64>,
    filter_content_type: Option<MessageContentType>,
) -> anyhow::Result<()> {
    let topic = TopicName::new(&topic).with_context(|| format!("invalid topic {topic:?}"))?;
    let client = connect(target).await?;
    let mut subscriber = client
        .subscribe(topic.clone())
        .await
        .context("failed to subscribe")?;

    // Request history before consuming live messages. Subscribe must come first
    // so the topic's delivery stream exists for replayed messages to arrive on.
    if let Some(offset) = replay {
        client
            .replay(topic.clone(), MessageId(offset))
            .await
            .context("failed to request replay")?;
        eprintln!("requested replay of {topic} from id {offset}");
    }

    if let Some(filter) = filter_content_type {
        eprintln!("filtering to content type {filter}");
    }
    eprintln!("subscribed to {topic}; waiting for messages (Ctrl-C to stop)");

    loop {
        tokio::select! {
            // Ctrl-C ends the subscription cleanly.
            _ = tokio::signal::ctrl_c() => {
                eprintln!("interrupted; closing");
                client.close();
                return Ok(());
            }
            result = subscriber.next() => match result {
                Ok(message) => {
                    // When a filter is set, silently skip non-matching messages;
                    // the broker still delivered them, but the CLI only prints
                    // the requested content type.
                    if filter_content_type.is_none_or(|f| f == message.content_type) {
                        print_message(&message);
                    }
                }
                Err(e) => {
                    // The connection closed (for example, broker shutdown).
                    return Err(anyhow::Error::new(e).context("subscription ended"));
                }
            },
        }
    }
}

/// Prints a delivered message: its id, topic, content type, priority, and
/// payload as UTF-8 (lossy).
fn print_message(message: &quicmq_core::Message) {
    let body = String::from_utf8_lossy(&message.payload);
    println!(
        "[{}] {} ({}, {:?}) {}",
        message.id, message.topic, message.content_type, message.priority, body
    );
}
