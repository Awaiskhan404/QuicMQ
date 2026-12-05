//! Reading one subscription: its live queue, plus WAL catch-up for resumed and
//! lagging ordered subscriptions.
//!
//! An ordered subscription to a durable topic (see
//! [`SubscribeMode::Ordered`](crate::registry::SubscribeMode)) is gap-free and
//! duplicate-free in message-id order:
//!
//! - **Resume.** It may start after a message id the client already has. The
//!   cursor first streams the topic's WAL from the next id, then switches to
//!   the live queue, skipping live messages it already sent from the WAL. The
//!   live queue was registered before the WAL was opened, and a message is
//!   appended to the WAL before it is offered to subscribers, so every message
//!   is in one or both, and the skip removes the overlap.
//! - **Lag.** When the live queue is full the publisher marks the subscription
//!   as lagging instead of dropping silently. The cursor then reads the WAL
//!   again from the last id it sent, and carries on with the queue.
//!
//! Both rely on the topic's ids increasing in the order its subscribers are
//! offered messages, which the registry guarantees (one lock covers id
//! assignment, WAL append and fan-out).

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use futures::{Stream, StreamExt};
use quicmq_core::{ErrorCode, Message, MessageId, TopicName};
use quicmq_wal::WalError;

use crate::fanout::SharedMessage;
use crate::lifecycle::SubscriptionEnd;
use crate::registry::{Received, Registry, SubscriberReceiver, Subscription};

/// A WAL replay that owns its state.
type ReplayStream = Pin<Box<dyn Stream<Item = Result<Message, WalError>> + Send>>;

/// What a [`Cursor`] yields.
pub(crate) enum Next {
    /// The next message.
    Message(Arc<SharedMessage>),
    /// The subscriber of an ephemeral topic fell behind and this many
    /// messages were dropped here (RT-7).
    Gap(u64),
    /// The subscription is over; `Some` when the broker ended it (topic
    /// closed or deleted, subscription revoked, history unreadable), `None`
    /// when its queue simply closed (unsubscribe, shutdown).
    End(Option<SubscriptionEnd>),
}

/// Reads one subscription.
pub(crate) struct Cursor {
    receiver: SubscriberReceiver,
    end: Arc<OnceLock<SubscriptionEnd>>,
    /// Present for ordered durable subscriptions.
    gapless: Option<Gapless>,
}

/// The catch-up state of an ordered durable subscription.
struct Gapless {
    registry: Arc<Registry>,
    topic: TopicName,
    lagged: Arc<AtomicBool>,
    /// The highest id handed out; later messages with an id at or below it
    /// are duplicates. `None` while nothing exists before the subscription.
    last_sent: Option<MessageId>,
    /// A WAL read from `last_sent + 1` must start before the next message.
    needs_replay: bool,
    replay: Option<ReplayStream>,
}

impl Cursor {
    /// Wraps `subscription` on `topic`. `resume_after` applies to ordered
    /// durable subscriptions only (the others have no history to read).
    pub(crate) fn new(
        subscription: Subscription,
        registry: Arc<Registry>,
        topic: TopicName,
        resume_after: Option<MessageId>,
    ) -> Self {
        let gapless = subscription.lagged.map(|lagged| {
            let start_after = subscription.start_after;
            // A resume point beyond anything issued (for example from a broker
            // whose log was wiped) cannot be honoured; it starts live.
            let last_sent = match resume_after {
                Some(after) => start_after.map(|start| after.min(start)),
                None => start_after,
            };
            Gapless {
                registry,
                topic,
                lagged,
                last_sent,
                needs_replay: resume_after.is_some(),
                replay: None,
            }
        });
        Self {
            receiver: subscription.receiver,
            end: subscription.end,
            gapless,
        }
    }

    /// A cursor over a bare receiver, with no end reason and no catch-up.
    #[cfg(test)]
    pub(crate) fn plain(receiver: SubscriberReceiver) -> Self {
        Self {
            receiver,
            end: Arc::new(OnceLock::new()),
            gapless: None,
        }
    }

    /// Returns the next message or the end. Cancel-safe: dropping the future
    /// loses no message.
    pub(crate) async fn next(&mut self) -> Next {
        loop {
            if let Some(gapless) = self.gapless.as_mut() {
                if gapless.needs_replay {
                    if let Err(reason) = gapless.open_replay().await {
                        return self.fail(reason);
                    }
                    gapless.needs_replay = false;
                }
                if let Some(replay) = gapless.replay.as_mut() {
                    match replay.next().await {
                        Some(Ok(message)) => {
                            if gapless.is_duplicate(message.id) {
                                continue;
                            }
                            gapless.last_sent = Some(message.id);
                            return Next::Message(SharedMessage::new(message));
                        }
                        Some(Err(e)) => {
                            gapless.replay = None;
                            return self.fail(e.to_string());
                        }
                        None => gapless.replay = None,
                    }
                }
            }

            let message = match self.receiver.next().await {
                Some(Received::Message(message)) => message,
                // Only ephemeral queues report gaps, and those have no
                // catch-up state.
                Some(Received::Gap(dropped)) => return Next::Gap(dropped),
                None => return Next::End(self.end.get().cloned()),
            };
            if let Some(gapless) = self.gapless.as_mut() {
                if gapless.lagged.swap(false, Ordering::AcqRel) {
                    // Something after the last message sent did not fit. This
                    // message is in the WAL too (logged before fan-out), so
                    // drop it and read everything after `last_sent` from there.
                    crate::metrics::subscription_caught_up();
                    gapless.needs_replay = true;
                    continue;
                }
                if gapless.is_duplicate(message.id) {
                    continue;
                }
                gapless.last_sent = Some(message.id);
            }
            return Next::Message(message);
        }
    }

    /// Ends the subscription because its history could not be read — unless
    /// the broker already ended it (a topic deleted mid-replay removes the
    /// files being read), whose reason wins.
    fn fail(&self, reason: String) -> Next {
        if let Some(end) = self.end.get() {
            return Next::End(Some(end.clone()));
        }
        tracing::warn!(%reason, "ending a subscription whose history could not be read");
        Next::End(Some(SubscriptionEnd::new(
            ErrorCode::ReplayUnavailable,
            format!("history could not be read: {reason}"),
        )))
    }
}

impl Gapless {
    fn is_duplicate(&self, id: MessageId) -> bool {
        self.last_sent.is_some_and(|last| id <= last)
    }

    /// Starts reading the WAL after `last_sent`.
    async fn open_replay(&mut self) -> Result<(), String> {
        let from = self.last_sent.map_or(MessageId(0), |last| {
            MessageId(last.as_u64().saturating_add(1))
        });
        match self.registry.open_replay_reader(&self.topic).await {
            Ok(Some(reader)) => {
                self.replay = Some(Box::pin(reader.into_stream(from)));
                Ok(())
            }
            // No log yet: nothing was ever published, so nothing to read.
            Ok(None) => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use quicmq_core::{ContentType, Priority};
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::registry::SubscribeMode;

    fn topic(name: &str) -> TopicName {
        TopicName::new(name).expect("valid topic")
    }

    fn registry(dir: &TempDir, capacity: usize) -> Arc<Registry> {
        Arc::new(Registry::new(
            capacity,
            dir.path().to_path_buf(),
            64 * 1024 * 1024,
            None,
            CancellationToken::new(),
            0,
        ))
    }

    async fn publish(registry: &Registry, t: &str, body: &str) -> MessageId {
        registry
            .publish(
                topic(t),
                ContentType::Raw,
                Priority::Normal,
                Bytes::copy_from_slice(body.as_bytes()),
            )
            .await
            .expect("publish")
            .0
    }

    async fn cursor(registry: &Arc<Registry>, t: &str, resume: Option<MessageId>) -> Cursor {
        let sub = registry
            .subscribe(&topic(t), SubscribeMode::Ordered)
            .await
            .expect("subscribe");
        Cursor::new(sub, Arc::clone(registry), topic(t), resume)
    }

    async fn next_body(cursor: &mut Cursor) -> String {
        match tokio::time::timeout(std::time::Duration::from_secs(5), cursor.next()).await {
            Ok(Next::Message(m)) => String::from_utf8_lossy(&m.payload).into_owned(),
            Ok(Next::Gap(dropped)) => panic!("unexpected gap of {dropped}"),
            Ok(Next::End(end)) => panic!("unexpected end: {end:?}"),
            Err(_) => panic!("timed out waiting for a message"),
        }
    }

    #[tokio::test]
    async fn resume_replays_the_gap_then_continues_live_without_duplicates() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir, 64);
        let first = publish(&registry, "t", "a").await;
        publish(&registry, "t", "b").await;
        publish(&registry, "other", "noise").await;
        publish(&registry, "t", "c").await;

        let mut cursor = cursor(&registry, "t", Some(first)).await;
        // Published after the subscription registered: in both the WAL read
        // and the live queue, delivered once.
        publish(&registry, "t", "d").await;
        assert_eq!(next_body(&mut cursor).await, "b");
        assert_eq!(next_body(&mut cursor).await, "c");
        assert_eq!(next_body(&mut cursor).await, "d");
        publish(&registry, "t", "e").await;
        assert_eq!(next_body(&mut cursor).await, "e");
    }

    #[tokio::test]
    async fn without_resume_only_live_messages_arrive() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir, 64);
        publish(&registry, "t", "old").await;
        let mut cursor = cursor(&registry, "t", None).await;
        publish(&registry, "t", "new").await;
        assert_eq!(next_body(&mut cursor).await, "new");
    }

    #[tokio::test]
    async fn resume_from_before_the_first_message_replays_everything() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir, 64);
        publish(&registry, "noise", "x").await;
        publish(&registry, "t", "a").await;
        let mut cursor = cursor(&registry, "t", Some(MessageId(0))).await;
        assert_eq!(next_body(&mut cursor).await, "a");
    }

    #[tokio::test]
    async fn a_resume_point_beyond_the_log_starts_live() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir, 64);
        publish(&registry, "t", "a").await;
        let mut cursor = cursor(&registry, "t", Some(MessageId(1_000))).await;
        publish(&registry, "t", "b").await;
        assert_eq!(next_body(&mut cursor).await, "b");
    }

    #[tokio::test]
    async fn a_lagging_subscriber_catches_up_from_the_wal_without_loss() {
        let dir = TempDir::new().expect("tempdir");
        // Room for two queued messages only.
        let registry = registry(&dir, 2);
        let mut cursor = cursor(&registry, "t", None).await;
        let bodies: Vec<String> = (0..20).map(|i| format!("m{i}")).collect();
        for body in &bodies {
            publish(&registry, "t", body).await;
        }
        let mut got = Vec::new();
        for _ in 0..20 {
            got.push(next_body(&mut cursor).await);
        }
        assert_eq!(got, bodies);
        publish(&registry, "t", "after").await;
        assert_eq!(next_body(&mut cursor).await, "after");
    }

    #[tokio::test]
    async fn a_closed_topic_replays_history_after_the_resume_point_then_ends() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir, 64);
        let first = publish(&registry, "m", "start").await;
        publish(&registry, "m", "result").await;
        registry
            .close_topic(&topic("m"), "match over")
            .await
            .expect("close");

        let mut cursor = cursor(&registry, "m", Some(first)).await;
        assert_eq!(next_body(&mut cursor).await, "result");
        match cursor.next().await {
            Next::End(Some(end)) => {
                assert_eq!(end.code(), ErrorCode::TopicClosed);
                assert_eq!(end.reason(), "match over");
            }
            other => panic!("expected the closed end, got {}", describe(&other)),
        }
    }

    #[tokio::test]
    async fn legacy_subscriptions_have_no_catch_up() {
        let dir = TempDir::new().expect("tempdir");
        let registry = registry(&dir, 64);
        publish(&registry, "t", "old").await;
        let sub = registry
            .subscribe(&topic("t"), SubscribeMode::Legacy)
            .await
            .expect("subscribe");
        let mut cursor = Cursor::new(sub, Arc::clone(&registry), topic("t"), Some(MessageId(0)));
        publish(&registry, "t", "new").await;
        assert_eq!(next_body(&mut cursor).await, "new");
    }

    fn describe(next: &Next) -> String {
        match next {
            Next::Message(m) => format!("message {}", m.id),
            Next::Gap(dropped) => format!("gap of {dropped}"),
            Next::End(end) => format!("end {end:?}"),
        }
    }
}
