#![deny(clippy::all)]
//! Shared harness for quicmq's criterion benchmarks.
//!
//! The benchmarks measure quicmq's own components — frame codec, write-ahead
//! log, and end-to-end broker publish path — rather than comparing against an
//! external broker, so they stay self-contained and CI-stable. This crate holds
//! the one piece of setup the broker benchmark needs: starting a real broker
//! in-process on a random port and connecting a real client to it, mirroring
//! the integration-test harness.

use std::net::SocketAddr;

use quicmq_broker::{Broker, BrokerConfig};
use quicmq_client::{ClientConfig, QuicMQClient};
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// An in-process broker for benchmarking, with everything needed to drive and
/// later tear it down.
pub struct BenchBroker {
    /// The address the broker's QUIC endpoint is bound to.
    pub addr: SocketAddr,
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
    // Owns the temporary WAL directory so it is removed on drop.
    _wal_dir: TempDir,
}

impl BenchBroker {
    /// Starts a broker on `127.0.0.1:0` with default limits and a throwaway WAL
    /// directory, returning once it is bound and accepting.
    pub async fn start() -> Self {
        let wal_dir = tempfile::tempdir().expect("temp wal dir");
        let addr: SocketAddr = "127.0.0.1:0".parse().expect("addr");
        let mut config = BrokerConfig::new(addr);
        config.wal_dir = wal_dir.path().to_path_buf();

        let broker = Broker::bind(config).await.expect("broker binds");
        let addr = broker.local_addr().expect("local addr");
        let shutdown = broker.shutdown_token();
        let handle = tokio::spawn(async move {
            broker.run().await.expect("broker runs");
        });
        Self {
            addr,
            shutdown,
            handle,
            _wal_dir: wal_dir,
        }
    }

    /// Connects a development client that accepts the broker's self-signed cert.
    pub async fn connect(&self) -> QuicMQClient {
        let config = ClientConfig::new(self.addr).danger_accept_any_certificate();
        QuicMQClient::connect(config)
            .await
            .expect("client connects")
    }

    /// Signals shutdown and waits for the broker task to finish.
    pub async fn shutdown(self) {
        self.shutdown.cancel();
        self.handle.await.expect("broker task joins");
    }
}
