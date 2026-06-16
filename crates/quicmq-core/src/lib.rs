#![deny(clippy::all)]
//! Shared types, wire protocol, and frame codec for quicmq.
//!
//! This crate has no internal dependencies. The broker and client both depend
//! on it for the [`Frame`] wire format, the [`TopicName`] and [`MessageId`]
//! domain types, and the [`Message`] delivered to subscribers.

pub mod codec;
pub mod error;
pub mod frame;
pub mod message;
pub mod topic;

pub use error::{ErrorCode, ProtocolError, TopicError};
pub use frame::Frame;
pub use message::{Message, MessageId, MessageIdGenerator};
pub use topic::TopicName;
