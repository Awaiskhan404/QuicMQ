//! The [`Priority`] of a message.

use thiserror::Error;

/// Delivery priority for a message.
///
/// CRITICAL messages bypass the WAL batch buffer and are fsynced
/// immediately before fan-out. All other priorities go through the
/// batch buffer for throughput.
///
/// Within a topic, messages are delivered in priority order.
/// Same-priority messages are delivered in arrival order (FIFO).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    /// Safety-critical. E-stop, brake commands, emergency alerts.
    /// Immediate fsync. Never batched. Delivered before all others.
    Critical = 0,
    /// Real-time control. Navigation, actuator commands.
    /// Goes through batch buffer. Delivered before Normal and Low.
    High = 1,
    /// Default. Sensor telemetry, state updates.
    Normal = 2,
    /// Best-effort. Logging, analytics, diagnostics.
    /// May be coalesced in future phases.
    Low = 3,
}

/// Error returned when a priority byte does not map to a known variant.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum PriorityError {
    /// The byte on the wire did not correspond to any [`Priority`].
    #[error("unknown priority byte: {0:#04x}")]
    UnknownPriority(u8),
}

impl Priority {
    /// Returns the numeric wire value for this priority.
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

impl TryFrom<u8> for Priority {
    type Error = PriorityError;

    /// Parses a priority from its wire byte.
    ///
    /// Returns [`PriorityError::UnknownPriority`] for any byte that does not
    /// correspond to a known variant.
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Critical),
            1 => Ok(Self::High),
            2 => Ok(Self::Normal),
            3 => Ok(Self::Low),
            other => Err(PriorityError::UnknownPriority(other)),
        }
    }
}

impl Default for Priority {
    /// The default priority is [`Priority::Normal`].
    fn default() -> Self {
        Self::Normal
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn priority_critical_is_lowest_ordinal() {
        assert_eq!(Priority::Critical.as_u8(), 0);
        assert!(Priority::Critical < Priority::High);
        assert!(Priority::Critical < Priority::Normal);
        assert!(Priority::Critical < Priority::Low);
    }

    #[test]
    fn priority_ordering_critical_lt_high_lt_normal_lt_low() {
        assert!(Priority::Critical < Priority::High);
        assert!(Priority::High < Priority::Normal);
        assert!(Priority::Normal < Priority::Low);
    }

    #[test]
    fn priority_roundtrip_all_variants() {
        for p in [
            Priority::Critical,
            Priority::High,
            Priority::Normal,
            Priority::Low,
        ] {
            assert_eq!(Priority::try_from(p.as_u8()), Ok(p));
        }
    }

    #[test]
    fn priority_unknown_byte_returns_error() {
        assert_eq!(
            Priority::try_from(4),
            Err(PriorityError::UnknownPriority(4))
        );
        assert_eq!(
            Priority::try_from(0xFF),
            Err(PriorityError::UnknownPriority(0xFF))
        );
    }

    #[test]
    fn priority_default_is_normal() {
        assert_eq!(Priority::default(), Priority::Normal);
    }
}
