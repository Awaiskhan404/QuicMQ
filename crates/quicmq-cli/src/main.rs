//! `quicmq` — a command-line pub/sub tool for a quicmq broker.
//!
//! ```text
//! quicmq pub <topic> <message>   publish a message and exit
//! quicmq sub <topic>             subscribe and print messages until interrupted
//! ```
//!
//! `--addr` selects the broker, defaulting to `127.0.0.1:4242`. For local
//! development the CLI accepts the broker's self-signed certificate.

use std::net::SocketAddr;

use anyhow::Context;
use bytes::Bytes;
use clap::{Parser, Subcommand};
use quicmq_client::{ClientConfig, QuicMQClient};
use quicmq_core::TopicName;

/// Command-line publisher and subscriber for quicmq.
#[derive(Parser, Debug)]
#[command(name = "quicmq", about, version)]
struct Cli {
    /// The broker address to connect to.
    #[arg(long, default_value = "127.0.0.1:4242", global = true)]
    addr: SocketAddr,

    #[command(subcommand)]
    command: Command,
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
    },
    /// Subscribe to a topic and print messages as they arrive.
    Sub {
        /// The topic to subscribe to.
        topic: String,
    },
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

    match cli.command {
        Command::Pub { topic, message } => publish(cli.addr, topic, message).await,
        Command::Sub { topic } => subscribe(cli.addr, topic).await,
    }
}

/// Connects to the broker, accepting its development self-signed certificate.
async fn connect(addr: SocketAddr) -> anyhow::Result<QuicMQClient> {
    let config = ClientConfig::new(addr).danger_accept_any_certificate();
    QuicMQClient::connect(config)
        .await
        .with_context(|| format!("failed to connect to broker at {addr}"))
}

/// Publishes a single message and waits for the broker to acknowledge it.
async fn publish(addr: SocketAddr, topic: String, message: String) -> anyhow::Result<()> {
    let topic = TopicName::new(&topic).with_context(|| format!("invalid topic {topic:?}"))?;
    let client = connect(addr).await?;

    client
        .publish(topic.clone(), Bytes::from(message.into_bytes()))
        .await
        .context("failed to publish message")?;

    // Flush so the publish reaches the broker before this process exits.
    client.flush().await.context("failed to flush publish")?;
    client.close();

    println!("published to {topic}");
    Ok(())
}

/// Subscribes to a topic and prints each delivered message until interrupted.
async fn subscribe(addr: SocketAddr, topic: String) -> anyhow::Result<()> {
    let topic = TopicName::new(&topic).with_context(|| format!("invalid topic {topic:?}"))?;
    let client = connect(addr).await?;
    let mut subscriber = client
        .subscribe(topic.clone())
        .await
        .context("failed to subscribe")?;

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
                Ok(message) => print_message(&message),
                Err(e) => {
                    // The connection closed (for example, broker shutdown).
                    return Err(anyhow::Error::new(e).context("subscription ended"));
                }
            },
        }
    }
}

/// Prints a delivered message: its id, topic, and payload as UTF-8 (lossy).
fn print_message(message: &quicmq_core::Message) {
    let body = String::from_utf8_lossy(&message.payload);
    println!("[{}] {} {}", message.id, message.topic, body);
}
