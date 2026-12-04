//! Per-topic delivery classes: durable (logged, replayable) or ephemeral
//! (memory only, latest-wins under pressure).
//!
//! Every topic has exactly one [`DeliveryClass`], resolved when the broker
//! first sees the topic (its first subscribe or publish) and fixed for the
//! rest of the process's life:
//!
//! - [`DeliveryClass::Durable`] — the default and the broker's original
//!   behaviour. Each message is appended to the topic's write-ahead log before
//!   it is delivered, survives restarts, and can be re-read with `REPLAY`. A
//!   subscriber whose queue is full misses new messages and recovers them with
//!   `REPLAY`.
//! - [`DeliveryClass::Ephemeral`] — for high-rate, short-lived state where
//!   only the latest values matter. Messages are never written to the WAL and
//!   `REPLAY` is refused with `REPLAY_UNAVAILABLE`. Each subscriber has a
//!   bounded in-memory queue per priority level; when it is full the *oldest*
//!   queued message is dropped to make room, so a slow consumer never blocks
//!   the publisher or other subscribers and always catches up to fresh data.
//!   Drops are counted in `messages_dropped_total{class="ephemeral"}`.
//!
//! The class comes from a [`DeliveryClassResolver`]. The broker uses
//! [`BrokerConfig::delivery_classes`](crate::BrokerConfig) — ordered
//! [`DeliveryClassRules`] — unless an embedder installs its own resolver with
//! [`Broker::with_delivery_class_resolver`](crate::Broker::with_delivery_class_resolver).

use std::fmt;
use std::str::FromStr;

use quicmq_core::{TopicName, TopicPattern};

/// How the broker stores and delivers a topic's messages. See the
/// [module documentation](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum DeliveryClass {
    /// Written to the WAL before delivery; replayable; survives restarts.
    #[default]
    Durable,
    /// Memory only; never logged; not replayable; drop-oldest per subscriber.
    Ephemeral,
}

impl DeliveryClass {
    /// The lowercase name used in configuration and metric labels.
    pub fn as_str(self) -> &'static str {
        match self {
            DeliveryClass::Durable => "durable",
            DeliveryClass::Ephemeral => "ephemeral",
        }
    }
}

impl fmt::Display for DeliveryClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An unrecognised delivery class name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown delivery class {0:?}; expected \"durable\" or \"ephemeral\"")]
pub struct UnknownDeliveryClass(pub String);

impl FromStr for DeliveryClass {
    type Err = UnknownDeliveryClass;

    /// Parses `durable` or `ephemeral`, ignoring ASCII case.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("durable") {
            Ok(DeliveryClass::Durable)
        } else if s.eq_ignore_ascii_case("ephemeral") {
            Ok(DeliveryClass::Ephemeral)
        } else {
            Err(UnknownDeliveryClass(s.to_string()))
        }
    }
}

/// Decides a topic's [`DeliveryClass`].
///
/// Called once per topic, the first time the broker sees it, so it may be
/// moderately expensive but must be deterministic: the broker does not
/// re-evaluate a topic's class while running.
pub trait DeliveryClassResolver: Send + Sync + 'static {
    /// Returns the delivery class for `topic`.
    fn resolve(&self, topic: &TopicName) -> DeliveryClass;
}

/// Ordered pattern rules with a fallback: the configuration-friendly
/// [`DeliveryClassResolver`].
///
/// Rules are checked in order and the first whose pattern matches decides;
/// topics matching no rule get the default class. Patterns are
/// [`TopicPattern`]s: dot-separated, with `*` matching exactly one segment.
///
/// ```
/// use quicmq_broker::{DeliveryClass, DeliveryClassResolver, DeliveryClassRules};
/// use quicmq_core::TopicName;
///
/// let rules = DeliveryClassRules::new(DeliveryClass::Durable)
///     .with_rule("sensors.*.live".parse().unwrap(), DeliveryClass::Ephemeral)
///     .with_rule("presence.*".parse().unwrap(), DeliveryClass::Ephemeral);
///
/// let live = TopicName::new("sensors.kitchen.live").unwrap();
/// let orders = TopicName::new("orders").unwrap();
/// assert_eq!(rules.resolve(&live), DeliveryClass::Ephemeral);
/// assert_eq!(rules.resolve(&orders), DeliveryClass::Durable);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeliveryClassRules {
    rules: Vec<(TopicPattern, DeliveryClass)>,
    default: DeliveryClass,
}

impl DeliveryClassRules {
    /// No rules; every topic gets `default`.
    pub fn new(default: DeliveryClass) -> Self {
        Self {
            rules: Vec::new(),
            default,
        }
    }

    /// Appends a rule (checked after every rule already present).
    pub fn with_rule(mut self, pattern: TopicPattern, class: DeliveryClass) -> Self {
        self.push_rule(pattern, class);
        self
    }

    /// Appends a rule in place (checked after every rule already present).
    pub fn push_rule(&mut self, pattern: TopicPattern, class: DeliveryClass) {
        self.rules.push((pattern, class));
    }

    /// The class for topics that match no rule.
    pub fn default_class(&self) -> DeliveryClass {
        self.default
    }

    /// The rules, in evaluation order.
    pub fn rules(&self) -> &[(TopicPattern, DeliveryClass)] {
        &self.rules
    }
}

impl DeliveryClassResolver for DeliveryClassRules {
    fn resolve(&self, topic: &TopicName) -> DeliveryClass {
        self.rules
            .iter()
            .find(|(pattern, _)| pattern.matches(topic))
            .map_or(self.default, |(_, class)| *class)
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
    fn default_rules_make_everything_durable() {
        let rules = DeliveryClassRules::default();
        assert_eq!(rules.resolve(&topic("anything")), DeliveryClass::Durable);
        assert_eq!(rules.default_class(), DeliveryClass::Durable);
    }

    #[test]
    fn first_matching_rule_wins() {
        let rules = DeliveryClassRules::new(DeliveryClass::Durable)
            .with_rule(pattern("a.keep"), DeliveryClass::Durable)
            .with_rule(pattern("a.*"), DeliveryClass::Ephemeral);
        assert_eq!(rules.resolve(&topic("a.keep")), DeliveryClass::Durable);
        assert_eq!(rules.resolve(&topic("a.other")), DeliveryClass::Ephemeral);
        assert_eq!(rules.resolve(&topic("a.b.c")), DeliveryClass::Durable);
    }

    #[test]
    fn default_applies_when_nothing_matches() {
        let rules = DeliveryClassRules::new(DeliveryClass::Ephemeral)
            .with_rule(pattern("logs.*"), DeliveryClass::Durable);
        assert_eq!(rules.resolve(&topic("logs.app")), DeliveryClass::Durable);
        assert_eq!(rules.resolve(&topic("ticks")), DeliveryClass::Ephemeral);
    }

    #[test]
    fn parses_class_names() {
        assert_eq!("durable".parse(), Ok(DeliveryClass::Durable));
        assert_eq!("Ephemeral".parse(), Ok(DeliveryClass::Ephemeral));
        assert!("sometimes".parse::<DeliveryClass>().is_err());
        assert_eq!(DeliveryClass::Ephemeral.to_string(), "ephemeral");
    }
}
