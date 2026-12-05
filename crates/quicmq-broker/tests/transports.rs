//! The high-level client over both transports.
//!
//! Every behaviour here is run twice, over QUIC and over `wss://`, through the
//! unchanged `QuicMQClient` API — proving the WebSocket transport is a drop-in
//! for QUIC — plus cross-transport and fallback cases.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use common::{error_within, next_within, topic, TestBroker, Wire};
use quicmq_broker::{RateLimitConfig, WebSocketConfig};
use quicmq_client::{ClientConfig, ClientError, QuicMQClient, Transport, WebSocketOptions};
use quicmq_core::{ErrorCode, MessageId};

both_transports! {
    publish_and_subscribe => publish_and_subscribe;
    fan_out_to_two_subscribers => fan_out_to_two_subscribers;
    two_topics_on_one_connection => two_topics_on_one_connection;
    oversized_payload_reports_error => oversized_payload_reports_error;
    replay_from_offset => replay_from_offset;
    rate_limit_applies => rate_limit_applies;
    flush_round_trips => flush_round_trips;
    subscriber_ends_on_broker_shutdown => subscriber_ends_on_broker_shutdown;
    flush_fails_once_the_connection_ends => flush_fails_once_the_connection_ends;
}

async fn publish_and_subscribe(wire: Wire) {
    let broker = TestBroker::start().await;
    let client = broker.connect(wire).await;
    let mut sub = client.subscribe(topic("orders")).await.expect("subscribe");
    client
        .publish(topic("orders"), Bytes::from_static(b"payload"))
        .await
        .expect("publish");
    let message = next_within(&mut sub).await;
    assert_eq!(message.payload, Bytes::from_static(b"payload"));
    assert_eq!(message.topic, topic("orders"));
    broker.shutdown().await;
}

async fn fan_out_to_two_subscribers(wire: Wire) {
    let broker = TestBroker::start().await;
    let publisher = broker.connect(wire).await;
    let a = broker.connect(wire).await;
    let b = broker.connect(wire).await;
    let mut sub_a = a.subscribe(topic("t")).await.expect("sub a");
    let mut sub_b = b.subscribe(topic("t")).await.expect("sub b");
    a.flush().await.expect("flush a");
    b.flush().await.expect("flush b");

    publisher
        .publish(topic("t"), Bytes::from_static(b"all"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub_a).await.payload,
        Bytes::from_static(b"all")
    );
    assert_eq!(
        next_within(&mut sub_b).await.payload,
        Bytes::from_static(b"all")
    );
    broker.shutdown().await;
}

async fn two_topics_on_one_connection(wire: Wire) {
    let broker = TestBroker::start().await;
    let client = broker.connect(wire).await;
    let mut orders = client.subscribe(topic("orders")).await.expect("sub");
    let mut events = client.subscribe(topic("events")).await.expect("sub");
    client
        .publish(topic("events"), Bytes::from_static(b"e"))
        .await
        .expect("publish");
    client
        .publish(topic("orders"), Bytes::from_static(b"o"))
        .await
        .expect("publish");
    let o = next_within(&mut orders).await;
    let e = next_within(&mut events).await;
    assert_eq!(
        (o.topic, o.payload),
        (topic("orders"), Bytes::from_static(b"o"))
    );
    assert_eq!(
        (e.topic, e.payload),
        (topic("events"), Bytes::from_static(b"e"))
    );
    broker.shutdown().await;
}

async fn oversized_payload_reports_error(wire: Wire) {
    let broker = TestBroker::start_with(
        |mut c| {
            c.max_payload_bytes = 1024;
            c
        },
        |b| b,
    )
    .await;
    let client = broker.connect(wire).await;
    client
        .publish(topic("t"), Bytes::from(vec![0u8; 2048]))
        .await
        .expect("publish queues");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::PayloadTooLarge)
    );
    broker.shutdown().await;
}

async fn replay_from_offset(wire: Wire) {
    let broker = TestBroker::start().await;
    let publisher = broker.connect(wire).await;
    for body in [b"r0".as_slice(), b"r1", b"r2"] {
        publisher
            .publish(topic("history"), Bytes::copy_from_slice(body))
            .await
            .expect("publish");
    }
    publisher.flush().await.expect("flush");

    let consumer = broker.connect(wire).await;
    let mut sub = consumer.subscribe(topic("history")).await.expect("sub");
    consumer
        .replay(topic("history"), MessageId(1))
        .await
        .expect("replay");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"r1")
    );
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"r2")
    );
    broker.shutdown().await;
}

async fn rate_limit_applies(wire: Wire) {
    let broker = TestBroker::start_with(
        |mut c| {
            c.default_rate_limit = Some(RateLimitConfig {
                requests: 1,
                per_duration: Duration::from_secs(60),
            });
            c
        },
        |b| b,
    )
    .await;
    let client = broker.connect(wire).await;
    client
        .publish(topic("rl"), Bytes::from_static(b"1"))
        .await
        .expect("publish");
    client
        .publish(topic("rl"), Bytes::from_static(b"2"))
        .await
        .expect("publish");
    assert_eq!(
        error_within(&client, Duration::from_secs(5)).await,
        Some(ErrorCode::RateLimited)
    );
    broker.shutdown().await;
}

async fn flush_round_trips(wire: Wire) {
    let broker = TestBroker::start().await;
    let client = broker.connect(wire).await;
    tokio::time::timeout(Duration::from_secs(5), client.flush())
        .await
        .expect("flush completes")
        .expect("flush ok");
    broker.shutdown().await;
}

async fn subscriber_ends_on_broker_shutdown(wire: Wire) {
    let broker = TestBroker::start().await;
    let client = broker.connect(wire).await;
    let mut sub = client.subscribe(topic("t")).await.expect("subscribe");
    client.flush().await.expect("flush");
    broker.shutdown().await;
    let result = tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("next() resolves rather than hanging");
    assert!(result.is_err(), "the subscription ends with the connection");
}

async fn flush_fails_once_the_connection_ends(wire: Wire) {
    let broker = TestBroker::start().await;
    let client = broker.connect(wire).await;
    client.flush().await.expect("flush while connected");
    broker.shutdown().await;
    let result = tokio::time::timeout(Duration::from_secs(5), client.flush())
        .await
        .expect("flush resolves rather than waiting for a PONG forever");
    assert!(result.is_err(), "flush on a closed connection must fail");
}

#[tokio::test]
async fn quic_and_websocket_clients_exchange_messages_both_ways() {
    let broker = TestBroker::start().await;
    let quic = broker.connect(Wire::Quic).await;
    let ws = broker.connect(Wire::WebSocket).await;
    let mut on_quic = quic.subscribe(topic("to-quic")).await.expect("sub");
    let mut on_ws = ws.subscribe(topic("to-ws")).await.expect("sub");
    quic.flush().await.expect("flush");
    ws.flush().await.expect("flush");

    quic.publish(topic("to-ws"), Bytes::from_static(b"from-quic"))
        .await
        .expect("publish");
    ws.publish(topic("to-quic"), Bytes::from_static(b"from-ws"))
        .await
        .expect("publish");

    assert_eq!(
        next_within(&mut on_ws).await.payload,
        Bytes::from_static(b"from-quic")
    );
    assert_eq!(
        next_within(&mut on_quic).await.payload,
        Bytes::from_static(b"from-ws")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn plain_websocket_client_against_plain_listener() {
    let broker = TestBroker::start_with(
        |mut c| {
            c.websocket = Some(WebSocketConfig::plain("127.0.0.1:0".parse().expect("addr")));
            c
        },
        |b| b,
    )
    .await;
    let config =
        ClientConfig::new(broker.ws_addr).with_transport(Transport::WebSocket(WebSocketOptions {
            tls: false,
            ..WebSocketOptions::default()
        }));
    let client = QuicMQClient::connect(config).await.expect("connects");
    let mut sub = client.subscribe(topic("t")).await.expect("subscribe");
    client
        .publish(topic("t"), Bytes::from_static(b"plain"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"plain")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn websocket_client_verifies_certificates_by_default() {
    // Without `danger_accept_any_certificate`, the self-signed broker
    // certificate must be refused, exactly as over QUIC.
    let broker = TestBroker::start().await;
    let config = ClientConfig::new(broker.ws_addr).with_transport(Transport::websocket());
    let err = QuicMQClient::connect(config)
        .await
        .err()
        .expect("self-signed certificate is rejected");
    assert!(matches!(err, ClientError::Tls(_)), "got {err:?}");
    broker.shutdown().await;
}

#[tokio::test]
async fn connect_with_fallback_uses_websocket_when_quic_is_unreachable() {
    let broker = TestBroker::start().await;
    // Nothing answers QUIC on this port; a short timeout keeps the test fast.
    let dead: SocketAddr = {
        let probe = std::net::UdpSocket::bind("127.0.0.1:0").expect("probe");
        probe.local_addr().expect("probe addr")
    };
    let quic = ClientConfig::new(dead)
        .danger_accept_any_certificate()
        .with_connect_timeout(Duration::from_millis(300));
    let ws = broker.client_config(Wire::WebSocket);

    let client = QuicMQClient::connect_with_fallback([quic, ws])
        .await
        .expect("falls back to websocket");
    let mut sub = client.subscribe(topic("t")).await.expect("subscribe");
    client
        .publish(topic("t"), Bytes::from_static(b"via-fallback"))
        .await
        .expect("publish");
    assert_eq!(
        next_within(&mut sub).await.payload,
        Bytes::from_static(b"via-fallback")
    );
    broker.shutdown().await;
}

#[tokio::test]
async fn connect_times_out_against_a_silent_websocket_server() {
    // A TCP listener that accepts but never completes the WebSocket handshake.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let _hold = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });

    let config = ClientConfig::new(addr)
        .with_transport(Transport::WebSocket(WebSocketOptions {
            tls: false,
            ..WebSocketOptions::default()
        }))
        .with_connect_timeout(Duration::from_millis(200));
    let started = tokio::time::Instant::now();
    let err = QuicMQClient::connect(config)
        .await
        .err()
        .expect("connect must time out");
    assert!(matches!(err, ClientError::Timeout(_)), "got {err:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

/// The QUIC client reaches a broker on an IPv6 address (skipped where the
/// host has no IPv6 loopback).
#[tokio::test]
async fn quic_client_reaches_an_ipv6_broker() {
    let wal = tempfile::tempdir().expect("wal dir");
    let mut config = quicmq_broker::BrokerConfig::new("[::1]:0".parse().expect("addr"));
    config.wal_dir = wal.path().to_path_buf();
    let broker = match quicmq_broker::Broker::bind(config).await {
        Ok(broker) => broker,
        Err(e) => {
            eprintln!("SKIPPED quic_client_reaches_an_ipv6_broker: no IPv6 loopback ({e})");
            return;
        }
    };
    let addr = broker.local_addr().expect("addr");
    let shutdown = broker.shutdown_token();
    let task = tokio::spawn(broker.run());
    let client = quicmq_client::QuicMQClient::connect(
        quicmq_client::ClientConfig::new(addr).danger_accept_any_certificate(),
    )
    .await
    .expect("connects over IPv6");
    client.flush().await.expect("round trip");
    shutdown.cancel();
    let _ = task.await;
}
