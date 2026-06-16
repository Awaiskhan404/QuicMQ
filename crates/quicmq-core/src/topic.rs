//! The [`TopicName`] newtype: a validated, immutable topic identifier.

use std::fmt;
use std::sync::Arc;

use crate::error::TopicError;

/// The maximum length of a topic name, in UTF-8 bytes.
pub const MAX_TOPIC_BYTES: usize = 255;

/// A validated topic name.
///
/// Construction goes through [`TopicName::new`], which enforces the protocol's
/// validation rules. Once a `TopicName` exists it is guaranteed valid, so the
/// rest of the system never has to re-check it. The inner string is an
/// [`Arc<str>`] so cloning a `TopicName` — which the broker does on every
/// fan-out — is a cheap refcount bump rather than a heap allocation.
///
/// # Examples
///
/// ```
/// use quicmq_core::topic::TopicName;
///
/// let topic = TopicName::new("orders.eu").expect("valid topic");
/// assert_eq!(topic.as_str(), "orders.eu");
///
/// assert!(TopicName::new("").is_err());
/// assert!(TopicName::new(".bad").is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicName(Arc<str>);

impl TopicName {
    /// Validates `name` and constructs a `TopicName`.
    ///
    /// # Errors
    ///
    /// Returns a [`TopicError`] if `name` is empty, exceeds
    /// [`MAX_TOPIC_BYTES`], contains a character outside `[a-zA-Z0-9._-]`, or
    /// begins or ends with `.`.
    pub fn new(name: impl AsRef<str>) -> Result<Self, TopicError> {
        let name = name.as_ref();

        if name.is_empty() {
            return Err(TopicError::Empty);
        }
        if name.len() > MAX_TOPIC_BYTES {
            return Err(TopicError::TooLong(name.len()));
        }
        for ch in name.chars() {
            if !matches!(ch, 'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '_' | '-') {
                return Err(TopicError::InvalidCharacter(ch));
            }
        }
        // `starts_with`/`ends_with` on a non-empty ASCII-only-where-relevant
        // string is safe: '.' is a single byte so there is no multibyte hazard.
        if name.starts_with('.') {
            return Err(TopicError::LeadingDot);
        }
        if name.ends_with('.') {
            return Err(TopicError::TrailingDot);
        }

        Ok(Self(Arc::from(name)))
    }

    /// Returns the topic name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the topic name's length in UTF-8 bytes.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if the topic name is empty.
    ///
    /// A constructed `TopicName` is never empty; this exists to satisfy the
    /// `clippy::len_without_is_empty` lint and document the invariant.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for TopicName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_name_rejects_empty_string() {
        assert_eq!(TopicName::new(""), Err(TopicError::Empty));
    }

    #[test]
    fn topic_name_rejects_string_exceeding_255_bytes() {
        let long = "a".repeat(256);
        assert_eq!(TopicName::new(&long), Err(TopicError::TooLong(256)));
    }

    #[test]
    fn topic_name_rejects_invalid_characters() {
        assert_eq!(
            TopicName::new("bad/topic"),
            Err(TopicError::InvalidCharacter('/'))
        );
        assert_eq!(
            TopicName::new("spaces are bad"),
            Err(TopicError::InvalidCharacter(' '))
        );
    }

    #[test]
    fn topic_name_rejects_leading_dot() {
        assert_eq!(TopicName::new(".orders"), Err(TopicError::LeadingDot));
    }

    #[test]
    fn topic_name_rejects_trailing_dot() {
        assert_eq!(TopicName::new("orders."), Err(TopicError::TrailingDot));
    }

    #[test]
    fn topic_name_accepts_valid_names() {
        for name in [
            "orders",
            "orders.eu",
            "a_b-c.123",
            "A",
            "x".repeat(255).as_str(),
        ] {
            assert!(
                TopicName::new(name).is_ok(),
                "expected {name:?} to be valid"
            );
        }
    }
}
