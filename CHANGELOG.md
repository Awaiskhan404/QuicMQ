# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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

[0.2.0]: https://github.com/Awaiskhan404/quicmq/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Awaiskhan404/quicmq/releases/tag/v0.1.0
