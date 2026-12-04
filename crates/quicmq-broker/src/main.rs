//! `quicmq-broker` — the standalone QUIC pub/sub broker server.
//!
//! ```text
//! quicmq-broker [--addr 127.0.0.1:4242] [--cert path --key path]
//!               [--ws-addr 127.0.0.1:4243 [--ws-plain]] [--log-level info]
//! ```
//!
//! With no `--cert`/`--key` the broker generates a self-signed certificate for
//! local development. Provide both to serve a real certificate in production.
//! `--ws-addr` adds a WebSocket listener (`wss://`, same certificate) carrying
//! the same protocol; `--ws-plain` serves it as plain `ws://` for use behind a
//! TLS-terminating proxy. The server runs until interrupted with Ctrl-C, then
//! shuts down cleanly.

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use quicmq_broker::{Broker, BrokerConfig, CertificateConfig, WebSocketConfig};

/// Command-line arguments for the broker server.
#[derive(Parser, Debug)]
#[command(name = "quicmq-broker", about, version)]
struct Args {
    /// The socket address to listen on.
    #[arg(long, default_value = "127.0.0.1:4242")]
    addr: SocketAddr,

    /// Path to a PEM certificate chain. Requires `--key`.
    #[arg(long, requires = "key")]
    cert: Option<PathBuf>,

    /// Path to a PEM private key. Requires `--cert`.
    #[arg(long, requires = "cert")]
    key: Option<PathBuf>,

    /// Also listen for WebSocket clients on this address (`wss://` using the
    /// broker certificate, unless `--ws-plain`).
    #[arg(long)]
    ws_addr: Option<SocketAddr>,

    /// Serve the WebSocket listener as plain `ws://`. Only for deployments
    /// where a proxy terminates TLS in front of the broker.
    #[arg(long, requires = "ws_addr")]
    ws_plain: bool,

    /// Log verbosity: error, warn, info, debug, or trace.
    #[arg(long, default_value = "info")]
    log_level: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    init_tracing(&args.log_level)?;

    let config = build_config(&args)?;
    let broker = Broker::bind(config)
        .await
        .context("failed to bind broker")?;
    let addr = broker
        .local_addr()
        .context("failed to read local address")?;
    let shutdown = broker.shutdown_token();

    tracing::info!(%addr, "quicmq broker starting");

    // Watch for Ctrl-C in a separate task that cancels the broker's shutdown
    // token. This lets `run()` remain the awaited future so it drains in-flight
    // connections (via `wait_idle`) before returning, rather than being dropped
    // mid-flight. The handle is intentionally not joined: the task ends either
    // when the signal fires or when the runtime is torn down after `run()`
    // completes on its own.
    tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                tracing::info!("Ctrl-C received; shutting down");
                shutdown.cancel();
            }
            Err(e) => tracing::error!(error = %e, "failed to listen for Ctrl-C"),
        }
    });

    broker.run().await.context("broker exited with an error")?;

    println!("broker stopped cleanly");
    Ok(())
}

/// Builds the [`BrokerConfig`] from parsed arguments.
///
/// `clap`'s `requires` attributes guarantee `--cert` and `--key` are supplied
/// together, so matching on both being present is sufficient.
fn build_config(args: &Args) -> anyhow::Result<BrokerConfig> {
    let mut config = BrokerConfig::new(args.addr);
    config.certificate = match (&args.cert, &args.key) {
        (Some(cert_path), Some(key_path)) => CertificateConfig::Files {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
        },
        // No cert material: self-signed for local development.
        _ => CertificateConfig::SelfSigned,
    };
    config.websocket = args.ws_addr.map(|addr| {
        if args.ws_plain {
            WebSocketConfig::plain(addr)
        } else {
            WebSocketConfig::new(addr)
        }
    });
    Ok(config)
}

/// Initializes the tracing subscriber.
///
/// `RUST_LOG`, if set, takes precedence over `--log-level`, matching the
/// convention of the rest of the workspace.
fn init_tracing(log_level: &str) -> anyhow::Result<()> {
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(log_level))
        .with_context(|| format!("invalid log level {log_level:?}"))?;

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    Ok(())
}
