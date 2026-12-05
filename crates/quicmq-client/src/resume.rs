//! Options for request-scoped subscriptions and the per-topic resume points
//! that let a subscription continue, without a gap, on a new connection.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use quicmq_core::{MessageId, TopicName};

/// The default capacity of a subscription's client-side queue.
pub const DEFAULT_SUBSCRIPTION_CAPACITY: usize = 256;

/// The last message id the application received, per topic, shared across
/// connections.
///
/// Pass the same `ResumePoints` to
/// [`SubscribeOptions::track`] on every connection: each
/// [`Subscriber::next`](crate::Subscriber::next) records the id it returns,
/// and a later [`subscribe_with`](crate::QuicMQClient::subscribe_with) on a
/// new connection (after a reconnect) resumes after the recorded id, so the
/// broker replays exactly what was missed and then continues live. Cloning is
/// cheap and clones share the same table.
#[derive(Clone, Default)]
pub struct ResumePoints {
    inner: Arc<Mutex<HashMap<TopicName, MessageId>>>,
}

impl std::fmt::Debug for ResumePoints {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResumePoints")
            .field("topics", &self.lock().len())
            .finish()
    }
}

impl ResumePoints {
    /// An empty table.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<TopicName, MessageId>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last id recorded for `topic`.
    pub fn get(&self, topic: &TopicName) -> Option<MessageId> {
        self.lock().get(topic).copied()
    }

    /// Sets `topic`'s resume point to `id` (for example one the application
    /// persisted itself).
    pub fn set(&self, topic: TopicName, id: MessageId) {
        self.lock().insert(topic, id);
    }

    /// Forgets `topic`, so the next subscription to it starts live.
    pub fn remove(&self, topic: &TopicName) -> Option<MessageId> {
        self.lock().remove(topic)
    }

    /// Every recorded topic and id.
    pub fn snapshot(&self) -> Vec<(TopicName, MessageId)> {
        self.lock()
            .iter()
            .map(|(topic, id)| (topic.clone(), *id))
            .collect()
    }

    /// Records that `id` was delivered on `topic`; never moves backwards.
    pub(crate) fn record(&self, topic: &TopicName, id: MessageId) {
        let mut table = self.lock();
        match table.get_mut(topic) {
            Some(existing) if *existing >= id => {}
            Some(existing) => *existing = id,
            None => {
                table.insert(topic.clone(), id);
            }
        }
    }
}

/// Options for [`subscribe_with`](crate::QuicMQClient::subscribe_with).
#[derive(Debug, Clone)]
pub struct SubscribeOptions {
    pub(crate) resume_after: Option<MessageId>,
    pub(crate) points: Option<ResumePoints>,
    pub(crate) capacity: usize,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        Self {
            resume_after: None,
            points: None,
            capacity: DEFAULT_SUBSCRIPTION_CAPACITY,
        }
    }
}

impl SubscribeOptions {
    /// Live delivery from now on, with the default queue capacity.
    pub fn new() -> Self {
        Self::default()
    }

    /// Resumes after `id`: the broker first delivers the topic's retained
    /// messages with greater ids, then live ones, with no gap and no
    /// duplicate. Takes precedence over a point recorded in [`track`](Self::track).
    pub fn resume_after(mut self, id: MessageId) -> Self {
        self.resume_after = Some(id);
        self
    }

    /// Records every delivered id in `points`, and — unless
    /// [`resume_after`](Self::resume_after) is set — resumes after the id
    /// already recorded there for the topic, if any.
    pub fn track(mut self, points: &ResumePoints) -> Self {
        self.points = Some(points.clone());
        self
    }

    /// The capacity of the client-side queue between the connection and the
    /// [`Subscriber`](crate::Subscriber). When a durable topic's queue fills
    /// the subscription ends with
    /// [`SubscriptionEndReason::Lagged`](crate::SubscriptionEndReason::Lagged)
    /// instead of skipping messages; an ephemeral topic's newest messages are
    /// dropped instead, and reported where they were lost as
    /// [`SubscriptionEvent::Resync`](crate::SubscriptionEvent::Resync). At
    /// least 1. Defaults to [`DEFAULT_SUBSCRIPTION_CAPACITY`].
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity.max(1);
        self
    }

    /// The id the subscription should resume after, if any.
    pub(crate) fn resume_point(&self, topic: &TopicName) -> Option<MessageId> {
        self.resume_after
            .or_else(|| self.points.as_ref().and_then(|points| points.get(topic)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(name: &str) -> TopicName {
        TopicName::new(name).expect("valid topic")
    }

    #[test]
    fn points_only_move_forward_when_recorded() {
        let points = ResumePoints::new();
        points.record(&topic("a"), MessageId(5));
        points.record(&topic("a"), MessageId(3));
        assert_eq!(points.get(&topic("a")), Some(MessageId(5)));
        points.record(&topic("a"), MessageId(9));
        assert_eq!(points.get(&topic("a")), Some(MessageId(9)));
        points.set(topic("a"), MessageId(1));
        assert_eq!(points.get(&topic("a")), Some(MessageId(1)));
        assert_eq!(points.remove(&topic("a")), Some(MessageId(1)));
        assert!(points.snapshot().is_empty());
    }

    #[test]
    fn explicit_resume_point_wins_over_tracked_one() {
        let points = ResumePoints::new();
        points.set(topic("a"), MessageId(7));
        let tracked = SubscribeOptions::new().track(&points);
        assert_eq!(tracked.resume_point(&topic("a")), Some(MessageId(7)));
        assert_eq!(tracked.resume_point(&topic("b")), None);
        let explicit = tracked.resume_after(MessageId(2));
        assert_eq!(explicit.resume_point(&topic("a")), Some(MessageId(2)));
        assert_eq!(SubscribeOptions::new().with_capacity(0).capacity, 1);
    }
}
