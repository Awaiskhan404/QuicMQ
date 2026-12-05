# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Slow consumers on ephemeral topics.** New `RESYNC` frame (0x13) sent to a
  request-scoped subscriber, in place, when its ephemeral queue dropped
  messages because it fell behind; the subscription stays live. Client:
  `Subscriber::next_event` / `SubscriptionEvent::Resync { dropped }` (also
  for the client's own queue overflow), `Subscriber::dropped_messages`;
  `next()` skips resyncs. `LocalSubscription::dropped_messages`. Metric
  `resyncs_sent_total`.
- **Shared fan-out.** A message's `DELIVER` frame is encoded once
  (`codec::encode_deliver`) and its bytes shared by all subscribers; QUIC
  writes them with `write_chunk` (no copy). Bench `fanout_encode`.
- **Publish limits.** `BrokerConfig::publish_limits` (`PublishLimit`,
  `TokenBucket`, `LimitScope::{Principal, PrincipalAndTopic, Topic}`,
  pattern and principal-kind filters); `RATE_LIMITED` answers the
  `PUBLISH_REQ`. Metric `publish_rate_limited_total{scope}`.
- **Bounded inbound frames.** `BrokerConfig::max_frame_bytes`; an oversized
  frame gets `PAYLOAD_TOO_LARGE` and closes the connection (previously the
  QUIC stream was left mid-frame). Metric `oversized_frames_total`.
- **Bounded metric labels.** `BrokerConfig::metric_labels` (`MetricLabels`,
  `TopicLabels::{Full, Grouped, Omitted}`, optional connection ids).
- **Request-scoped frames** (`quicmq-core`, `quicmq-broker`, `quicmq-client`).
  `SUBSCRIBE_REQ`/`SUBSCRIBE_OK` (0x0B/0x0C), `UNSUBSCRIBE`/`UNSUBSCRIBE_OK`
  (0x0D/0x0E), `PUBLISH_REQ`/`PUBLISH_OK` (0x0F/0x10), and a trailing
  request id on `ERROR`, so clients learn when a subscription is live and can
  pipeline publishes while still learning which one was refused.
  `SUBSCRIBE_OK` is the first frame of the subscription's delivery stream.
  Client: `subscribe_with`, `unsubscribe`, `publish_acked`, `start_publish`
  (`PublishAck` future), `ClientConfig::with_request_timeout`.
- **Resume (gap-free subscriptions)**. `SUBSCRIBE_REQ` with the `RESUME` flag
  (and `BrokerHandle::subscribe_with` with `SubscribeOptions::resume_after`)
  delivers a durable topic's retained messages after a message id, then live
  ones, with no gap and no duplicate. Such subscriptions are in id order and
  never miss a durable message: an overflowing queue is caught up from the
  WAL. Client: `SubscribeOptions::resume_after`, `ResumePoints` with
  `SubscribeOptions::track` to resume automatically on a new connection,
  `Subscriber::last_msg_id`, `SubscriptionEndReason::Lagged` instead of
  silent loss when the application falls behind.
- **Topic lifecycle** (`BrokerHandle`). `create_topic`, `close_topic`
  (refuse publishes, end subscriptions; durable history kept and the closed
  state persisted across restarts), `delete_topic` (removes the WAL
  directory; ids of deleted history are never reissued, via
  `<wal_dir>/.id-floor`), `release_topic` (unload an idle topic), `topic_info`.
  `LocalSubscription::end_reason`. New `SUBSCRIPTION_END` frame (0x11) and
  codes 1010 `TOPIC_CLOSED`, 1011 `TOPIC_DELETED`.
- **Connection control** (`BrokerHandle`). `close_connection`,
  `close_principal` (with `CloseReason`, optionally an application code in
  4000-4999), `drop_subscription`, `drop_principal_subscription` (code 1012
  `SUBSCRIPTION_REVOKED`), `connections_of`, `connection_count`. New `GOAWAY`
  frame (0x12) sent before the broker closes a connection that uses
  request-scoped frames, on embedder close and on shutdown (1013
  `SHUTTING_DOWN`; 1014 `CONNECTION_CLOSED`). Client: `closed()` /
  `close_reason()` return a `CloseReason`.
- `quicmq-wal`: `WalReader::into_stream`, an owned replay stream.
- Metrics: `subscription_catch_ups_total`, `topic_lifecycle_total{action}`,
  `connections_closed_by_embedder_total`.
- **Token authentication on connect** (`quicmq-broker`). New `Authenticator`
  trait (async, object-safe) turning an opaque token into a `Principal`
  (stable id, `PrincipalKind` — `Anonymous`/`User`/`Service`/`Other` — and
  free-form attributes); installed with `Broker::with_authenticator`. When set,
  the first frame on every connection must be `AUTH` and be verified within
  `BrokerConfig::auth_timeout` (default 10 s); tokens above
  `max_auth_token_bytes` (default 16 KiB) are refused before being buffered.
  The connection is bound to the principal for its lifetime and the broker
  replies `AUTH_OK`. Failures get `AUTHENTICATION_FAILED` and the connection
  is closed (QUIC application close code 1007). `ConnectionInfo` (connection
  id, transport, remote address) is passed to authenticators and hooks.
- **Hooks** (`quicmq-broker`). New `Hooks` trait with `on_connect`,
  `on_disconnect`, `authorize_subscribe` and `authorize_publish`, installed
  with `Broker::with_hooks`; `AllowAll` is the default. `on_connect` completes
  before the client is acknowledged; `on_disconnect` fires exactly once per
  connection however it ends. Denials return `NOT_AUTHORIZED` without closing
  the connection. `REPLAY` is gated by `authorize_subscribe`, re-evaluated at
  replay time.
- **Per-topic delivery classes** (`quicmq-broker`). `DeliveryClass::Durable`
  (default; previous behaviour) or `DeliveryClass::Ephemeral` (memory only,
  never written to the WAL, bounded per-subscriber per-priority queue that
  drops the oldest message when full). Resolved once per topic from
  `BrokerConfig::delivery_classes` (`DeliveryClassRules`: ordered
  `TopicPattern` rules plus a default) or a custom `DeliveryClassResolver`
  (`Broker::with_delivery_class_resolver`). `REPLAY` on an ephemeral topic
  returns `REPLAY_UNAVAILABLE`. Queue size: `ephemeral_queue_capacity`
  (default 256).
- **WebSocket listener** (`quicmq-broker`). `BrokerConfig::websocket:
  Option<WebSocketConfig>` adds a second listener carrying the identical frame
  protocol in binary WebSocket messages, sharing the connection handling with
  QUIC so auth, hooks, delivery classes, rate limits and metrics behave the
  same. `wss://` with the broker certificate by default; `WebSocketTls::Plain`
  for deployments behind a TLS-terminating proxy. Bounded handshake, broker
  pings and an idle timeout. `Broker::local_websocket_addr`. Binary flags
  `--ws-addr` and `--ws-plain`.
- **Client transport choice and auth token** (`quicmq-client`).
  `ClientConfig::with_transport(Transport::Quic | Transport::WebSocket(..))`,
  `with_auth_token`, `with_connect_timeout` (default 10 s);
  `QuicMQClient::connect_with_fallback` tries configurations in order (stopping
  at an authentication failure); `QuicMQClient::principal_id`. New
  `ClientError::{AuthenticationFailed, Rejected, WebSocket, Timeout}`. CLI flags
  `--transport quic|ws|ws-plain` and `--token`.
- **In-process embedding** (`quicmq-broker`). `Broker::handle` returns a
  cloneable `BrokerHandle` (available before `run`, so hooks can hold one) with
  `publish`, `publish_typed` (returning a `PublishReceipt`), `subscribe`
  (returning a `LocalSubscription`) and `delivery_class`. In-process calls are
  trusted and bypass authentication, hooks and rate limits.
- `quicmq-core`: `Frame::Auth` (0x09), `Frame::AuthOk` (0x0A); error codes
  1007 `AuthenticationFailed`, 1008 `NotAuthorized`, 1009 `ReplayUnavailable`;
  `TopicPattern` (single-segment `*` wildcard); `codec::read_frame_with_limit`
  and `codec::decode_frame_from` (whole frames from a message buffer).
- Metrics: `messages_dropped_total{topic,class}` (ephemeral evictions and the
  existing drop-on-full of durable subscriber queues), `auth_failures_total{reason}`,
  `authorization_denials_total{operation}`.
- `async_trait` is re-exported from `quicmq-broker` for implementing its traits.

### Changed
- A topic's publishes are serialised by one lock covering id assignment, the
  WAL append and the fan-out, so ids increase in WAL and delivery order within
  a topic (two concurrent publishes could previously be logged out of order).
- On shutdown the broker lets connection handlers send their final frame and
  close their own connections (QUIC application code 1013) before closing the
  endpoint; control writers no longer stop on cancellation before flushing.
- The QUIC client binds its socket in the broker's address family, so IPv6
  brokers are reachable.
- `Broker::run` now waits (up to 10 s) for connection handlers to finish their
  teardown after shutdown is requested, so `on_disconnect` hooks have run when
  it returns.
- `QuicMQClient::connect` is bounded by the connect timeout.
- `QuicMQClient::flush` returns `ConnectionClosed` if the connection ends
  while it waits, instead of waiting forever.
- The QUIC control writer briefly waits for the peer to acknowledge its final
  frames before the connection is torn down, so a closing `ERROR` is not lost.
- README protocol table now shows the `content_type` and `priority` bytes of
  `PUBLISH`/`DELIVER` (protocol v2), which it previously omitted.

### Breaking changes
- `Frame::Error` gained a `request_id` field. `BrokerError::TopicClosed` and
  `ClientError::SubscriptionEnded` are new variants.
- `Frame`, `ErrorCode`, `BrokerError` and `ClientError` gained variants;
  exhaustive `match`es on them must add arms. `BrokerConfig` gained fields
  (construct it with `BrokerConfig::new`).
- Older clients and brokers interoperate with this release as long as
  authentication is not enabled; a broker with an authenticator requires
  clients that send `AUTH`.

## [0.2.0] - 2026-06-18

### Added
- **Content types** — 22 industry-standard payload formats carried
  on every message:
  - Universal: Raw, JSON, Protobuf, MessagePack, CBOR, Avro,
    Text, Apache Arrow IPC
  - Automotive: SOME/IP, CAN frame, NMEA 0183, UDS, AUTOSAR PDU
  - Robotics: DDS CDR (ROS2 native), ROS2 message format
  - Industrial: OPC-UA binary, Modbus RTU, DNP3, IEC 61850 GOOSE
  - IoT: Matter/Thread TLV, CoAP payload, LwM2M TLV
- **Message priority** — four levels with protocol-level ordering
  guarantees: Critical, High, Normal, Low. Broker fan-out uses
  `tokio::select! { biased; }` to drain Critical before High before
  Normal before Low.
- **Batched WAL writes** — configurable batch size (default 500) and
  flush interval (default 5 ms). Critical priority messages bypass
  the buffer and fsync immediately. 363× throughput improvement
  measured at 64-byte payload (4.56 s → 12.6 ms per 1000 messages).
- `ContentType` enum with `TryFrom<u8>`, `as_u8`, `Default` (Raw),
  `Display` in `quicmq-core`
- `Priority` enum with ordering (`Critical < High < Normal < Low`),
  `TryFrom<u8>`, `Default` (Normal) in `quicmq-core`
- `BatchConfig` struct (`max_batch_size`, `flush_interval`) in
  `quicmq-wal`
- `WalWriter::open_batched()` — batched writer with CancellationToken
  shutdown hook that flushes remaining buffer before exit
- `QuicMQClient::publish_typed()` — explicit content type and priority
- `QuicMQClient::publish_json()` — convenience wrapper, sets JSON
  content type automatically
- `QuicMQClient::publish_protobuf()` — convenience wrapper, sets
  Protobuf content type automatically
- CLI: `--content-type` flag on `pub` command (22 type values)
- CLI: `--priority` flag on `pub` command (critical/high/normal/low)
- CLI: `--filter-content-type` flag on `sub` command

### Changed
- **Wire protocol v2** — PUBLISH and DELIVER frames now carry
  `content_type (u8)` and `priority (u8)` after the topic field.
  Not compatible with v0.1.0 clients or brokers.
- **WAL format v2** — segment files start with version byte `0x02`.
  Each entry gains `content_type (1B)` and `priority (1B)` after
  the timestamp field. `WalReader` rejects v1 segments with
  `WalError::UnsupportedVersion { found: 1, expected: 2 }`.
- `WalWriter::append` takes `&self` (was `&mut self`) to allow
  concurrent callers to coalesce into shared batch fsyncs.
- Broker topic fan-out replaced `broadcast::Sender` with four
  per-priority `mpsc` channels per subscriber slot.
- Metrics tests stabilized: broker runs on a dedicated OS thread
  outside test runtimes; gauge-sensitive tests serialized.

### Breaking changes
- Wire protocol not backward compatible with v0.1.0.
- WAL format v2 is not readable by v0.1.0. Remove or drain any
  existing WAL directory before upgrading.

### Performance
- WAL batched throughput: **363× faster** than unbatched at 64 B
  payload (4.56 s → 12.6 ms per 1000 messages)
- WAL batched throughput: **145× faster** at 4 KB payload

## [0.1.0] - 2026-04-15

Phase 1: core broker.

### Added
- `quicmq-core`: `TopicName` and `MessageId` newtypes, `Message`, the `Frame`
  enum and wire codec (`FrameEncoder`/`FrameDecoder`), and `ProtocolError`.
- `quicmq-broker`: QUIC server with `BrokerConfig`, topic registry, broadcast
  fan-out, per-connection handling, graceful shutdown via `CancellationToken`,
  and a self-signed certificate generated at startup for development.
- `quicmq-client`: async client with `connect`, `publish`, `subscribe`, and a
  `Subscriber` handle exposing `next()`.
- `quicmq-cli`: `quicmq pub` and `quicmq sub` commands with an `--addr` flag.

[Unreleased]: https://github.com/Awaiskhan404/quicmq/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/Awaiskhan404/quicmq/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Awaiskhan404/quicmq/releases/tag/v0.1.0
