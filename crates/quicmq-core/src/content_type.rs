//! The [`ContentType`] of a message payload.

use std::fmt;

use thiserror::Error;

/// Content type carried with every message.
/// The broker stores and forwards this alongside the payload.
/// Subscribers inspect it to choose their deserializer.
/// The broker never validates payload contents — it trusts the publisher.
#[repr(u8)]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ContentType {
    // ── Universal ────────────────────────────────────────────
    /// Opaque bytes. Default. No content assumptions.
    Raw = 0x00,
    /// UTF-8 JSON (RFC 8259).
    Json = 0x01,
    /// Google Protocol Buffers (binary).
    Protobuf = 0x02,
    /// MessagePack — compact binary JSON alternative.
    MessagePack = 0x03,
    /// CBOR (RFC 7049) — IoT and constrained-device standard.
    /// Used by MQTT 5.0, CoAP, Matter protocol.
    Cbor = 0x04,
    /// Apache Avro — Kafka ecosystem serialization.
    Avro = 0x05,
    /// UTF-8 plain text.
    Text = 0x06,
    /// Apache Arrow IPC format — analytics and columnar data.
    ArrowIpc = 0x07,

    // ── Automotive (0x10–0x1F) ────────────────────────────────
    /// SOME/IP — AUTOSAR automotive service communication.
    SomeIp = 0x10,
    /// Raw CAN bus frame (11-bit or 29-bit ID + 8 bytes data).
    CanFrame = 0x11,
    /// NMEA 0183 sentence — GPS and navigation data.
    Nmea = 0x12,
    /// UDS (ISO 14229) — automotive diagnostic protocol.
    Uds = 0x13,
    /// AUTOSAR PDU (Protocol Data Unit).
    AutosarPdu = 0x14,

    // ── Robotics (0x20–0x2F) ─────────────────────────────────
    /// DDS CDR (Common Data Representation) — ROS2 native wire format.
    DdsCdr = 0x20,
    /// ROS2 serialized message (CDR with ROS2 header).
    Ros2Msg = 0x21,

    // ── Industrial (0x30–0x3F) ────────────────────────────────
    /// OPC-UA binary encoding — industrial automation standard.
    OpcUaBinary = 0x30,
    /// Modbus RTU frame — industrial device control.
    ModbusRtu = 0x31,
    /// DNP3 frame — SCADA and utility automation.
    Dnp3 = 0x32,
    /// IEC 61850 GOOSE — power systems protection and control.
    Iec61850 = 0x33,

    // ── IoT (0x40–0x4F) ──────────────────────────────────────
    /// Matter/Thread TLV encoding — smart home and IoT mesh.
    MatterTlv = 0x40,
    /// CoAP payload — Constrained Application Protocol (RFC 7252).
    CoapPayload = 0x41,
    /// LwM2M TLV — Lightweight M2M device management.
    Lwm2mTlv = 0x42,
}

/// Error returned when a content-type byte does not map to a known variant.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum ContentTypeError {
    /// The byte on the wire did not correspond to any [`ContentType`].
    #[error("unknown content type byte: {0:#04x}")]
    UnknownContentType(u8),
}

impl ContentType {
    /// Returns the numeric wire value for this content type.
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

impl TryFrom<u8> for ContentType {
    type Error = ContentTypeError;

    /// Parses a content type from its wire byte.
    ///
    /// Returns [`ContentTypeError::UnknownContentType`] for any byte that does
    /// not correspond to a known variant.
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x00 => Ok(Self::Raw),
            0x01 => Ok(Self::Json),
            0x02 => Ok(Self::Protobuf),
            0x03 => Ok(Self::MessagePack),
            0x04 => Ok(Self::Cbor),
            0x05 => Ok(Self::Avro),
            0x06 => Ok(Self::Text),
            0x07 => Ok(Self::ArrowIpc),
            0x10 => Ok(Self::SomeIp),
            0x11 => Ok(Self::CanFrame),
            0x12 => Ok(Self::Nmea),
            0x13 => Ok(Self::Uds),
            0x14 => Ok(Self::AutosarPdu),
            0x20 => Ok(Self::DdsCdr),
            0x21 => Ok(Self::Ros2Msg),
            0x30 => Ok(Self::OpcUaBinary),
            0x31 => Ok(Self::ModbusRtu),
            0x32 => Ok(Self::Dnp3),
            0x33 => Ok(Self::Iec61850),
            0x40 => Ok(Self::MatterTlv),
            0x41 => Ok(Self::CoapPayload),
            0x42 => Ok(Self::Lwm2mTlv),
            other => Err(ContentTypeError::UnknownContentType(other)),
        }
    }
}

impl Default for ContentType {
    /// The default content type is [`ContentType::Raw`] — opaque bytes.
    fn default() -> Self {
        Self::Raw
    }
}

impl fmt::Display for ContentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Raw => "raw",
            Self::Json => "json",
            Self::Protobuf => "protobuf",
            Self::MessagePack => "msgpack",
            Self::Cbor => "cbor",
            Self::Avro => "avro",
            Self::Text => "text",
            Self::ArrowIpc => "arrow",
            Self::SomeIp => "some-ip",
            Self::CanFrame => "can",
            Self::Nmea => "nmea",
            Self::Uds => "uds",
            Self::AutosarPdu => "autosar",
            Self::DdsCdr => "dds-cdr",
            Self::Ros2Msg => "ros2",
            Self::OpcUaBinary => "opc-ua",
            Self::ModbusRtu => "modbus",
            Self::Dnp3 => "dnp3",
            Self::Iec61850 => "iec61850",
            Self::MatterTlv => "matter",
            Self::CoapPayload => "coap",
            Self::Lwm2mTlv => "lwm2m",
        };
        f.write_str(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_type_raw_roundtrip_via_u8() {
        let ct = ContentType::Raw;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x00);
    }

    #[test]
    fn content_type_json_roundtrip_via_u8() {
        let ct = ContentType::Json;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x01);
    }

    #[test]
    fn content_type_protobuf_roundtrip_via_u8() {
        let ct = ContentType::Protobuf;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x02);
    }

    #[test]
    fn content_type_cbor_roundtrip_via_u8() {
        let ct = ContentType::Cbor;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x04);
    }

    #[test]
    fn content_type_can_frame_roundtrip_via_u8() {
        let ct = ContentType::CanFrame;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x11);
    }

    #[test]
    fn content_type_dds_cdr_roundtrip_via_u8() {
        let ct = ContentType::DdsCdr;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x20);
    }

    #[test]
    fn content_type_opc_ua_roundtrip_via_u8() {
        let ct = ContentType::OpcUaBinary;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x30);
    }

    #[test]
    fn content_type_matter_tlv_roundtrip_via_u8() {
        let ct = ContentType::MatterTlv;
        assert_eq!(ContentType::try_from(ct.as_u8()), Ok(ct));
        assert_eq!(ct.as_u8(), 0x40);
    }

    #[test]
    fn content_type_unknown_byte_returns_error() {
        assert_eq!(
            ContentType::try_from(0xFF),
            Err(ContentTypeError::UnknownContentType(0xFF))
        );
        // A gap inside an allocated range is also unknown.
        assert_eq!(
            ContentType::try_from(0x08),
            Err(ContentTypeError::UnknownContentType(0x08))
        );
    }

    #[test]
    fn content_type_default_is_raw() {
        assert_eq!(ContentType::default(), ContentType::Raw);
    }
}
