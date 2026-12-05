//! Smoke tests for the `quicmq` CLI binary.
//!
//! These start an in-process broker on a random port and drive the compiled
//! `quicmq` binary as a subprocess, asserting on its exit status and stdout.
//! Synchronization is by reading the child's stdout, never by sleeping.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Command, Stdio};

use quicmq_broker::{Broker, BrokerConfig, WebSocketConfig};
use tokio_util::sync::CancellationToken;

/// Path to the compiled `quicmq` binary, provided by Cargo for integration
/// tests of this crate.
const BIN: &str = env!("CARGO_BIN_EXE_quicmq");

/// Starts a broker on a random port and returns its address plus a shutdown
/// token. The broker runs on its own multi-thread runtime in a dedicated
/// thread so the synchronous test body can drive subprocesses freely.
fn start_broker() -> (SocketAddr, CancellationToken, std::thread::JoinHandle<()>) {
    let (addr, _ws, cancel, handle) = start_broker_with(false);
    (addr, cancel, handle)
}

/// Like [`start_broker`], optionally also serving a `wss://` listener whose
/// address is returned second.
fn start_broker_with(
    websocket: bool,
) -> (
    SocketAddr,
    Option<SocketAddr>,
    CancellationToken,
    std::thread::JoinHandle<()>,
) {
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    let cancel = CancellationToken::new();
    let cancel_for_thread = cancel.clone();

    let handle = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime builds");
        runtime.block_on(async move {
            // A throwaway WAL directory per broker keeps the test isolated and
            // out of the working tree. The guard is held for the broker's run.
            let wal_dir = tempfile::tempdir().expect("temp wal dir");
            let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
            let mut config = BrokerConfig::new(listen);
            config.wal_dir = wal_dir.path().to_path_buf();
            if websocket {
                config.websocket = Some(WebSocketConfig::new(listen));
            }
            let broker = Broker::bind(config).await.expect("broker binds");
            let addr = broker.local_addr().expect("local addr");
            let ws_addr = broker.local_websocket_addr().expect("ws addr");
            let shutdown = broker.shutdown_token();
            // Propagate the external cancel into the broker's own token.
            tokio::spawn(async move {
                cancel_for_thread.cancelled().await;
                shutdown.cancel();
            });
            addr_tx.send((addr, ws_addr)).expect("send addr");
            broker.run().await.expect("broker runs");
        });
    });

    let (addr, ws_addr) = addr_rx.recv().expect("broker reports its address");
    (addr, ws_addr, cancel, handle)
}

#[test]
fn cli_pub_over_websocket_with_token_exits_zero() {
    let (_quic, ws_addr, cancel, broker_thread) = start_broker_with(true);
    let ws_addr = ws_addr.expect("websocket listener");

    // `pub` flushes before exiting, so success means the broker received and
    // acknowledged the publish over the WebSocket transport. The broker has no
    // authenticator, so the token is acknowledged as the anonymous principal.
    let status = Command::new(BIN)
        .args([
            "--addr",
            &ws_addr.to_string(),
            "--transport",
            "ws",
            "--token",
            "any-token",
            "pub",
            "orders",
            "over websocket",
        ])
        .stderr(Stdio::null())
        .status()
        .expect("spawn quicmq pub");
    assert!(status.success(), "quicmq pub over ws should exit zero");

    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}

#[test]
fn cli_pub_exits_zero_on_success() {
    let (addr, cancel, broker_thread) = start_broker();

    let status = Command::new(BIN)
        .args([
            "--addr",
            &addr.to_string(),
            "pub",
            "orders",
            "hello from cli",
        ])
        .status()
        .expect("spawn quicmq pub");

    assert!(status.success(), "quicmq pub should exit zero");

    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}

#[test]
fn cli_sub_receives_message_published_concurrently() {
    let (addr, cancel, broker_thread) = start_broker();

    // Start the subscriber subprocess and capture its stdout.
    let mut sub = Command::new(BIN)
        .args(["--addr", &addr.to_string(), "sub", "orders"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn quicmq sub");

    // Forward the subscriber's stdout lines over a channel so the main thread
    // can publish and poll for output without blocking on a line that a
    // not-yet-registered subscription would never produce.
    let stdout = sub.stdout.take().expect("child stdout");
    let (line_tx, line_rx) = std::sync::mpsc::channel::<String>();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            // A closed receiver means the test is done; stop forwarding.
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });

    // The broker only delivers to subscriptions present at publish time, and we
    // can't observe the subscriber's registration directly across a process
    // boundary. So publish repeatedly until a delivery shows up on stdout. Each
    // `pub` invocation blocks until the broker acknowledges it (via flush), so
    // there is no sleep — just a bounded retry against the registration race.
    let mut received: Option<String> = None;
    for attempt in 0..100 {
        let payload = format!("msg-{attempt}");
        let status = Command::new(BIN)
            .args(["--addr", &addr.to_string(), "pub", "orders", &payload])
            .stdout(Stdio::null())
            .status()
            .expect("spawn quicmq pub");
        assert!(status.success(), "publish should succeed");

        // Drain any lines that have arrived; a short recv timeout bounds each
        // wait so a missed early publish doesn't stall the loop.
        if let Ok(line) = line_rx.recv_timeout(std::time::Duration::from_millis(200)) {
            received = Some(line);
            break;
        }
    }

    let line = received.expect("subscriber printed a delivered message");
    assert!(
        line.contains("orders") && line.contains("msg-"),
        "unexpected subscriber output: {line:?}"
    );

    let _ = sub.kill();
    let _ = sub.wait();
    drop(line_rx);
    let _ = reader.join();
    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}

// ── Phase 5: content-type and priority flags ──────────────────────────────

/// Runs `quicmq pub` with extra args and returns its captured stdout, asserting
/// a zero exit.
fn run_pub(addr: SocketAddr, args: &[&str]) -> String {
    let mut full = vec!["--addr".to_string(), addr.to_string(), "pub".to_string()];
    full.extend(args.iter().map(|s| s.to_string()));
    let out = Command::new(BIN)
        .args(&full)
        .stderr(Stdio::null())
        .output()
        .expect("spawn quicmq pub");
    assert!(out.status.success(), "quicmq pub should exit zero");
    String::from_utf8(out.stdout).expect("utf8 stdout")
}

#[test]
fn cli_pub_with_content_type_json_succeeds() {
    let (addr, cancel, broker_thread) = start_broker();
    let stdout = run_pub(addr, &["t", "{\"a\":1}", "--content-type", "json"]);
    assert!(
        stdout.contains("json"),
        "stdout should note json: {stdout:?}"
    );
    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}

#[test]
fn cli_pub_with_priority_critical_succeeds() {
    let (addr, cancel, broker_thread) = start_broker();
    let stdout = run_pub(addr, &["t", "stop", "--priority", "critical"]);
    assert!(
        stdout.contains("Critical"),
        "stdout should note critical priority: {stdout:?}"
    );
    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}

#[test]
fn cli_pub_default_content_type_is_text() {
    let (addr, cancel, broker_thread) = start_broker();
    let stdout = run_pub(addr, &["t", "hello"]);
    assert!(
        stdout.contains("text"),
        "default content type should be text: {stdout:?}"
    );
    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}

#[test]
fn cli_pub_default_priority_is_normal() {
    let (addr, cancel, broker_thread) = start_broker();
    let stdout = run_pub(addr, &["t", "hello"]);
    assert!(
        stdout.contains("Normal"),
        "default priority should be normal: {stdout:?}"
    );
    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}

#[test]
fn cli_sub_filter_content_type_only_prints_matching() {
    let (addr, cancel, broker_thread) = start_broker();

    // Subscribe filtering to json; capture stdout lines over a channel.
    let mut sub = Command::new(BIN)
        .args([
            "--addr",
            &addr.to_string(),
            "sub",
            "filtered",
            "--filter-content-type",
            "json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn quicmq sub");
    let stdout = sub.stdout.take().expect("child stdout");
    let (line_tx, line_rx) = std::sync::mpsc::channel::<String>();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });

    // Bounded retry against the registration race: each round publishes one text
    // (must be filtered out) and one json (must be printed). The first line the
    // subscriber prints must be a json message, never the text one.
    let mut printed: Option<String> = None;
    for attempt in 0..100 {
        let text_payload = format!("text-{attempt}");
        assert!(Command::new(BIN)
            .args([
                "--addr",
                &addr.to_string(),
                "pub",
                "filtered",
                &text_payload,
                "--content-type",
                "text",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn pub text")
            .success());
        let json_payload = format!("{{\"n\":{attempt}}}");
        assert!(Command::new(BIN)
            .args([
                "--addr",
                &addr.to_string(),
                "pub",
                "filtered",
                &json_payload,
                "--content-type",
                "json",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn pub json")
            .success());

        if let Ok(line) = line_rx.recv_timeout(std::time::Duration::from_millis(200)) {
            printed = Some(line);
            break;
        }
    }

    let line = printed.expect("subscriber printed a json message");
    // The printed line must be the json message and must not be a text one.
    assert!(
        line.contains("json"),
        "printed line should be json: {line:?}"
    );
    assert!(
        !line.contains("text-"),
        "text messages must be filtered out: {line:?}"
    );

    let _ = sub.kill();
    let _ = sub.wait();
    drop(line_rx);
    let _ = reader.join();
    cancel.cancel();
    broker_thread.join().expect("broker thread joins");
}
