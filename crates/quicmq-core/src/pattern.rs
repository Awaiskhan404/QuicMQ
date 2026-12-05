//! The [`TopicPattern`] type: a topic name with single-segment wildcards.
//!
//! Topic names are dot-separated (`orders.eu.retail`). A pattern has the same
//! shape, except that any whole segment may be `*`, which matches exactly one
//! segment of a topic name:
//!
//! | pattern       | matches                    | does not match                 |
//! |---------------|----------------------------|--------------------------------|
//! | `orders.*`    | `orders.eu`, `orders.us`   | `orders`, `orders.eu.retail`   |
//! | `*.state`     | `room1.state`              | `room1.state.extra`            |
//! | `a.*.c`       | `a.b.c`                    | `a.c`, `a.b.d`                 |
//! | `orders`      | `orders`                   | `orders.eu`                    |
//!
//! There is no multi-segment wildcard: a pattern matches only topics with the
//! same number of segments.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use thiserror::Error;

use crate::topic::{TopicName, MAX_TOPIC_BYTES};

/// The wildcard segment: matches exactly one segment of a topic name.
pub const WILDCARD: &str = "*";

/// Errors produced when validating a [`TopicPattern`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PatternError {
    /// The pattern was the empty string.
    #[error("topic pattern must not be empty")]
    Empty,
    /// The pattern exceeded 255 bytes.
    #[error("topic pattern must not exceed 255 bytes (was {0} bytes)")]
    TooLong(usize),
    /// The pattern contained a character outside `[a-zA-Z0-9._*-]`.
    #[error("topic pattern contains invalid character {0:?}")]
    InvalidCharacter(char),
    /// The pattern began with a `.`.
    #[error("topic pattern must not begin with '.'")]
    LeadingDot,
    /// The pattern ended with a `.`.
    #[error("topic pattern must not end with '.'")]
    TrailingDot,
    /// A `*` appeared inside a segment rather than as the whole segment.
    #[error("'*' must be a whole segment, found in {0:?}")]
    PartialWildcard(String),
}

/// One segment of a compiled pattern.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Segment {
    /// Matches only a segment equal to this text.
    Literal(Box<str>),
    /// Matches any single segment.
    Wildcard,
}

/// A validated topic pattern with optional single-segment `*` wildcards.
///
/// # Examples
///
/// ```
/// use quicmq_core::{TopicName, TopicPattern};
///
/// let pattern = TopicPattern::new("sensors.*.temp").expect("valid pattern");
/// assert!(pattern.matches(&TopicName::new("sensors.kitchen.temp").expect("topic")));
/// assert!(!pattern.matches(&TopicName::new("sensors.temp").expect("topic")));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicPattern {
    raw: Arc<str>,
    segments: Arc<[Segment]>,
}

impl TopicPattern {
    /// Validates `pattern` and compiles it.
    ///
    /// The rules are those of [`TopicName`] — at most 255 bytes, characters
    /// `[a-zA-Z0-9._-]`, no leading or trailing `.` — plus `*`, which may only
    /// appear as an entire segment.
    ///
    /// # Errors
    ///
    /// Returns a [`PatternError`] describing the first rule violated.
    pub fn new(pattern: impl AsRef<str>) -> Result<Self, PatternError> {
        let pattern = pattern.as_ref();
        if pattern.is_empty() {
            return Err(PatternError::Empty);
        }
        if pattern.len() > MAX_TOPIC_BYTES {
            return Err(PatternError::TooLong(pattern.len()));
        }
        if let Some(ch) = pattern
            .chars()
            .find(|ch| !matches!(ch, 'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '_' | '-' | '*'))
        {
            return Err(PatternError::InvalidCharacter(ch));
        }
        if pattern.starts_with('.') {
            return Err(PatternError::LeadingDot);
        }
        if pattern.ends_with('.') {
            return Err(PatternError::TrailingDot);
        }

        let mut segments = Vec::new();
        for segment in pattern.split('.') {
            if segment == WILDCARD {
                segments.push(Segment::Wildcard);
            } else if segment.contains('*') {
                return Err(PatternError::PartialWildcard(segment.to_string()));
            } else {
                segments.push(Segment::Literal(segment.into()));
            }
        }

        Ok(Self {
            raw: Arc::from(pattern),
            segments: segments.into(),
        })
    }

    /// Returns `true` if `topic` matches this pattern.
    ///
    /// The topic must have exactly as many segments as the pattern, and every
    /// literal segment must be equal. Matching does not allocate.
    pub fn matches(&self, topic: &TopicName) -> bool {
        let mut topic_segments = topic.as_str().split('.');
        for segment in self.segments.iter() {
            match (segment, topic_segments.next()) {
                (_, None) => return false,
                (Segment::Wildcard, Some(_)) => {}
                (Segment::Literal(expected), Some(actual)) => {
                    if &**expected != actual {
                        return false;
                    }
                }
            }
        }
        topic_segments.next().is_none()
    }

    /// Returns `true` if this pattern has no wildcard and so matches exactly
    /// one topic name.
    pub fn is_exact(&self) -> bool {
        self.segments
            .iter()
            .all(|s| matches!(s, Segment::Literal(_)))
    }

    /// Returns the pattern as written.
    pub fn as_str(&self) -> &str {
        &self.raw
    }
}

impl fmt::Display for TopicPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

impl FromStr for TopicPattern {
    type Err = PatternError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl TryFrom<&str> for TopicPattern {
    type Error = PatternError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(name: &str) -> TopicName {
        TopicName::new(name).expect("valid topic")
    }

    fn pattern(p: &str) -> TopicPattern {
        TopicPattern::new(p).expect("valid pattern")
    }

    #[test]
    fn literal_pattern_matches_only_the_same_topic() {
        let p = pattern("orders.eu");
        assert!(p.matches(&topic("orders.eu")));
        assert!(!p.matches(&topic("orders")));
        assert!(!p.matches(&topic("orders.eu.retail")));
        assert!(!p.matches(&topic("orders.us")));
        assert!(p.is_exact());
    }

    #[test]
    fn wildcard_matches_exactly_one_segment() {
        let p = pattern("orders.*");
        assert!(p.matches(&topic("orders.eu")));
        assert!(p.matches(&topic("orders.us")));
        assert!(!p.matches(&topic("orders")));
        assert!(!p.matches(&topic("orders.eu.retail")));
        assert!(!p.is_exact());
    }

    #[test]
    fn wildcard_in_the_middle_and_at_the_start() {
        let middle = pattern("a.*.c");
        assert!(middle.matches(&topic("a.b.c")));
        assert!(middle.matches(&topic("a.x-y_z.c")));
        assert!(!middle.matches(&topic("a.c")));
        assert!(!middle.matches(&topic("a.b.d")));

        let start = pattern("*.state");
        assert!(start.matches(&topic("room1.state")));
        assert!(!start.matches(&topic("state")));
        assert!(!start.matches(&topic("room1.state.extra")));
    }

    #[test]
    fn lone_wildcard_matches_any_single_segment_topic() {
        let p = pattern("*");
        assert!(p.matches(&topic("anything")));
        assert!(!p.matches(&topic("two.segments")));
    }

    #[test]
    fn multiple_wildcards() {
        let p = pattern("*.*");
        assert!(p.matches(&topic("a.b")));
        assert!(!p.matches(&topic("a")));
        assert!(!p.matches(&topic("a.b.c")));
    }

    #[test]
    fn rejects_invalid_patterns() {
        assert_eq!(TopicPattern::new(""), Err(PatternError::Empty));
        assert_eq!(
            TopicPattern::new("a".repeat(256)),
            Err(PatternError::TooLong(256))
        );
        assert_eq!(
            TopicPattern::new("a/b"),
            Err(PatternError::InvalidCharacter('/'))
        );
        assert_eq!(TopicPattern::new(".a"), Err(PatternError::LeadingDot));
        assert_eq!(TopicPattern::new("a."), Err(PatternError::TrailingDot));
        assert_eq!(
            TopicPattern::new("orders.eu*"),
            Err(PatternError::PartialWildcard("eu*".to_string()))
        );
        assert_eq!(
            TopicPattern::new("**"),
            Err(PatternError::PartialWildcard("**".to_string()))
        );
    }

    #[test]
    fn displays_and_parses_as_written() {
        let p: TopicPattern = "a.*.c".parse().expect("parses");
        assert_eq!(p.to_string(), "a.*.c");
        assert_eq!(p.as_str(), "a.*.c");
        assert_eq!(TopicPattern::try_from("x"), Ok(pattern("x")));
    }
}
