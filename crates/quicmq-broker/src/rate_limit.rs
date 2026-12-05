//! Publish rate limiting.
//!
//! Two mechanisms:
//!
//! - [`PublishLimiter`]: the token buckets of
//!   [`BrokerConfig::publish_limits`](crate::BrokerConfig::publish_limits),
//!   shared by every connection, keyed per principal, per topic, or per
//!   principal and topic.
//! - [`PublishRateLimiter`]: the older per-connection window of
//!   [`BrokerConfig::default_rate_limit`](crate::BrokerConfig::default_rate_limit),
//!   described below.
//!
//! ## Per-connection window
//!
//! Built on Tower's [`RateLimit`] layer.
//!
//! Tower's rate limiter is a [`tower::Service`] middleware: it admits a fixed
//! number of calls per window and reports exhaustion through `poll_ready`
//! returning `Poll::Pending`. We wrap it around a trivial inner service so the
//! only thing being rate-limited is "permission to publish".
//!
//! The connection handler drives this synchronously: before each publish it
//! calls [`PublishRateLimiter::try_acquire`], which polls the service once. If
//! the limiter is ready the publish proceeds; if it is pending the publish is
//! rejected immediately with a `RATE_LIMITED` error rather than blocking the
//! command loop. This is deliberate — a publisher that has exhausted its budget
//! should be told so, not silently stalled behind a slow backpressure wait.

use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use dashmap::DashMap;
use quicmq_core::TopicName;
use tokio::time::Instant;
use tower::limit::RateLimit;
use tower::Service;

use crate::auth::Principal;
use crate::config::{LimitScope, PublishLimit, RateLimitConfig};

/// When in a publish's handling a limit is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Before the hooks authorize the publish: [`LimitScope::Principal`].
    BeforeAuthorization,
    /// After the hooks allowed it: [`LimitScope::PrincipalAndTopic`] and
    /// [`LimitScope::Topic`].
    AfterAuthorization,
}

impl LimitScope {
    fn stage(self) -> Stage {
        match self {
            LimitScope::Principal => Stage::BeforeAuthorization,
            LimitScope::PrincipalAndTopic | LimitScope::Topic => Stage::AfterAuthorization,
        }
    }
}

/// A publish refused by a [`PublishLimit`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Limited {
    /// The scope of the limit that refused it.
    pub(crate) scope: LimitScope,
    /// When the bucket will next have a token.
    pub(crate) retry_after: Duration,
}

/// One bucket's identity: the limit (its index) and the key within it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum BucketKey {
    Principal(usize, Arc<str>),
    PrincipalAndTopic(usize, Arc<str>, TopicName),
    Topic(usize, TopicName),
}

/// One bucket's state.
#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    updated: Instant,
}

impl Bucket {
    /// Refills to `now` at `rate` tokens a second, up to `capacity`.
    fn refill(&mut self, now: Instant, rate: f64, capacity: f64) {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        self.tokens = (self.tokens + elapsed * rate).min(capacity);
        self.updated = now;
    }
}

/// The token buckets of the configured [`PublishLimit`]s, shared by every
/// connection.
///
/// Buckets are created on first use. A bucket that has refilled completely
/// holds no information (a fresh one would be identical), so
/// [`sweep`](Self::sweep) drops those, bounding memory to the keys active in
/// the last few refill periods.
pub(crate) struct PublishLimiter {
    limits: Vec<PublishLimit>,
    buckets: DashMap<BucketKey, Bucket>,
}

impl PublishLimiter {
    pub(crate) fn new(limits: Vec<PublishLimit>) -> Self {
        Self {
            limits,
            buckets: DashMap::new(),
        }
    }

    /// Whether any limit is configured.
    pub(crate) fn is_empty(&self) -> bool {
        self.limits.is_empty()
    }

    /// Takes a token from every bucket that covers a publish by `principal`
    /// to `topic` and is checked at `stage`. If one is empty, nothing is
    /// taken and the publish is refused.
    pub(crate) fn check(
        &self,
        stage: Stage,
        principal: &Principal,
        topic: &TopicName,
    ) -> Result<(), Limited> {
        if self.limits.is_empty() {
            return Ok(());
        }
        let now = Instant::now();
        let mut taken: Vec<BucketKey> = Vec::new();
        for (index, limit) in self.limits.iter().enumerate() {
            if limit.scope.stage() != stage || !covers(limit, principal, topic) {
                continue;
            }
            let key = match limit.scope {
                LimitScope::Principal => {
                    BucketKey::Principal(index, Arc::clone(principal.shared_id()))
                }
                LimitScope::PrincipalAndTopic => BucketKey::PrincipalAndTopic(
                    index,
                    Arc::clone(principal.shared_id()),
                    topic.clone(),
                ),
                LimitScope::Topic => BucketKey::Topic(index, topic.clone()),
            };
            let rate = limit.bucket.rate_per_second();
            let capacity = limit.bucket.capacity();
            let mut bucket = self.buckets.entry(key.clone()).or_insert(Bucket {
                tokens: capacity,
                updated: now,
            });
            bucket.refill(now, rate, capacity);
            if bucket.tokens >= 1.0 {
                bucket.tokens -= 1.0;
                drop(bucket);
                taken.push(key);
            } else {
                let retry_after = Duration::from_secs_f64((1.0 - bucket.tokens) / rate);
                drop(bucket);
                self.refund(&taken);
                return Err(Limited {
                    scope: limit.scope,
                    retry_after,
                });
            }
        }
        Ok(())
    }

    /// Gives back the tokens taken for a publish that another limit refused.
    fn refund(&self, keys: &[BucketKey]) {
        for key in keys {
            if let Some(mut bucket) = self.buckets.get_mut(key) {
                bucket.tokens += 1.0;
            }
        }
    }

    /// Drops every bucket that has refilled completely.
    pub(crate) fn sweep(&self) {
        let now = Instant::now();
        self.buckets.retain(|key, bucket| {
            let index = match key {
                BucketKey::Principal(index, _)
                | BucketKey::PrincipalAndTopic(index, _, _)
                | BucketKey::Topic(index, _) => *index,
            };
            let Some(limit) = self.limits.get(index) else {
                return false;
            };
            let capacity = limit.bucket.capacity();
            bucket.refill(now, limit.bucket.rate_per_second(), capacity);
            bucket.tokens < capacity
        });
    }

    /// How many buckets are held.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.buckets.len()
    }
}

/// Whether `limit` applies to a publish by `principal` to `topic`.
fn covers(limit: &PublishLimit, principal: &Principal, topic: &TopicName) -> bool {
    limit
        .principal_kind
        .as_ref()
        .is_none_or(|kind| kind == principal.kind())
        && limit
            .topics
            .as_ref()
            .is_none_or(|pattern| pattern.matches(topic))
}

/// The unit request the inner service accepts: a request for permission to
/// publish.
struct PublishPermit;

/// A zero-cost inner service that always succeeds immediately.
///
/// All scheduling behaviour comes from the [`RateLimit`] layer wrapped around
/// it; this service only exists to give that layer something to gate.
#[derive(Clone)]
struct AlwaysReady;

impl Service<PublishPermit> for AlwaysReady {
    type Response = ();
    type Error = Infallible;
    type Future = std::future::Ready<Result<(), Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: PublishPermit) -> Self::Future {
        std::future::ready(Ok(()))
    }
}

/// A per-connection publish rate limiter.
///
/// Owned by one connection handler and never shared, so the non-`Send`-across-
/// await, single-threaded polling pattern below is sound: only that handler's
/// command loop ever touches it.
pub struct PublishRateLimiter {
    service: RateLimit<AlwaysReady>,
}

impl PublishRateLimiter {
    /// Builds a limiter admitting `config.requests` publishes per
    /// `config.per_duration`.
    pub fn new(config: &RateLimitConfig) -> Self {
        Self {
            service: tower::ServiceBuilder::new()
                .rate_limit(config.requests, config.per_duration)
                .service(AlwaysReady),
        }
    }

    /// Attempts to consume one unit of publish budget.
    ///
    /// Returns `true` if budget was available (the publish may proceed) and
    /// `false` if the limit is currently exhausted (the publish must be
    /// rejected).
    ///
    /// Polling once via [`poll_ready`](Service::poll_ready) is exactly the
    /// non-blocking check the rate limit middleware exposes: `Ready` means a
    /// permit is available now, `Pending` means the window is full. On `Ready`
    /// we drive `call` to consume the permit; the inner service resolves
    /// synchronously, so the returned future is already complete.
    pub async fn try_acquire(&mut self) -> bool {
        // Poll readiness with a throwaway no-op waker, then drop the context
        // before any await: the context borrows a non-`Send` waker, and holding
        // it across `.await` would make the enclosing connection future non-Send.
        let ready = {
            let mut cx = Context::from_waker(noop_waker_ref());
            matches!(self.service.poll_ready(&mut cx), Poll::Ready(Ok(())))
        };
        if ready {
            // Consume the permit. `AlwaysReady` resolves immediately, so this
            // future is ready on first poll; awaiting it cannot block.
            let _ = self.service.call(PublishPermit).await;
        }
        ready
    }
}

/// Returns a reference to a no-op [`Waker`](std::task::Waker).
///
/// The rate limit service never parks a real task — we poll it once and act on
/// the result — so it never needs to wake anything. A no-op waker is therefore
/// correct and avoids pulling in a futures dependency for `noop_waker`.
fn noop_waker_ref() -> &'static std::task::Waker {
    use std::task::{RawWaker, RawWakerVTable, Waker};

    const VTABLE: RawWakerVTable = RawWakerVTable::new(
        |_| RawWaker::new(std::ptr::null(), &VTABLE),
        |_| {},
        |_| {},
        |_| {},
    );
    const RAW: RawWaker = RawWaker::new(std::ptr::null(), &VTABLE);

    // Safety: the vtable's clone/wake/drop are all no-ops over a null pointer,
    // so the waker holds no state and is sound to treat as `'static`.
    static WAKER: std::sync::OnceLock<Waker> = std::sync::OnceLock::new();
    WAKER.get_or_init(|| unsafe { Waker::from_raw(RAW) })
}

#[cfg(test)]
mod tests {
    use quicmq_core::TopicPattern;

    use super::*;
    use crate::config::TokenBucket;
    use crate::PrincipalKind;

    fn topic(name: &str) -> TopicName {
        TopicName::new(name).expect("valid topic")
    }

    fn intents() -> TopicPattern {
        TopicPattern::new("room.*.intents").expect("pattern")
    }

    #[test]
    fn a_principal_bucket_allows_its_burst_then_refuses() {
        let limiter = PublishLimiter::new(vec![PublishLimit::new(
            LimitScope::Principal,
            TokenBucket::per_second(3, 1),
        )]);
        let alice = Principal::user("alice");
        let bob = Principal::user("bob");
        for _ in 0..3 {
            assert!(limiter
                .check(Stage::BeforeAuthorization, &alice, &topic("a"))
                .is_ok());
        }
        let refused = limiter
            .check(Stage::BeforeAuthorization, &alice, &topic("b"))
            .expect_err("over the burst, on any topic");
        assert_eq!(refused.scope, LimitScope::Principal);
        assert!(refused.retry_after > Duration::ZERO);
        assert!(refused.retry_after <= Duration::from_secs(1));
        // Other principals have their own bucket; the other stage is not
        // limited by a principal limit.
        assert!(limiter
            .check(Stage::BeforeAuthorization, &bob, &topic("a"))
            .is_ok());
        assert!(limiter
            .check(Stage::AfterAuthorization, &alice, &topic("a"))
            .is_ok());
    }

    #[test]
    fn topic_and_kind_filters_choose_what_counts() {
        let limiter = PublishLimiter::new(vec![PublishLimit::new(
            LimitScope::PrincipalAndTopic,
            TokenBucket::per_second(1, 1),
        )
        .for_topics(intents())
        .for_principal_kind(PrincipalKind::User)]);
        let user = Principal::user("u");
        let service = Principal::service("s");
        let room = topic("room.r1.intents");
        assert!(limiter
            .check(Stage::AfterAuthorization, &user, &room)
            .is_ok());
        assert!(limiter
            .check(Stage::AfterAuthorization, &user, &room)
            .is_err());
        // Another room is another bucket; other topics and services are
        // not covered.
        assert!(limiter
            .check(Stage::AfterAuthorization, &user, &topic("room.r2.intents"))
            .is_ok());
        for _ in 0..5 {
            assert!(limiter
                .check(Stage::AfterAuthorization, &user, &topic("room.r1.chat"))
                .is_ok());
            assert!(limiter
                .check(Stage::AfterAuthorization, &service, &room)
                .is_ok());
        }
    }

    #[test]
    fn a_topic_bucket_is_shared_and_a_refusal_takes_nothing() {
        let limiter = PublishLimiter::new(vec![
            PublishLimit::new(LimitScope::PrincipalAndTopic, TokenBucket::per_second(5, 1)),
            PublishLimit::new(LimitScope::Topic, TokenBucket::per_second(2, 1)),
        ]);
        let room = topic("room.r1.intents");
        let alice = Principal::user("alice");
        let bob = Principal::user("bob");
        assert!(limiter
            .check(Stage::AfterAuthorization, &alice, &room)
            .is_ok());
        assert!(limiter
            .check(Stage::AfterAuthorization, &bob, &room)
            .is_ok());
        let refused = limiter
            .check(Stage::AfterAuthorization, &alice, &room)
            .expect_err("the topic's budget is spent");
        assert_eq!(refused.scope, LimitScope::Topic);
        // The refused publish's principal-and-topic token was given back:
        // alice has used 1 of 5, so 4 remain once the topic refills.
        let alice_key = BucketKey::PrincipalAndTopic(0, Arc::from("alice"), room.clone());
        let tokens = limiter.buckets.get(&alice_key).expect("bucket").tokens;
        assert!((3.99..4.01).contains(&tokens), "{tokens}");
    }

    #[test]
    fn buckets_refill_and_full_ones_are_swept() {
        let limiter = PublishLimiter::new(vec![PublishLimit::new(
            LimitScope::Principal,
            TokenBucket {
                burst: 1,
                refill: 1,
                per: Duration::from_millis(20),
            },
        )]);
        let user = Principal::user("u");
        assert!(limiter
            .check(Stage::BeforeAuthorization, &user, &topic("t"))
            .is_ok());
        assert!(limiter
            .check(Stage::BeforeAuthorization, &user, &topic("t"))
            .is_err());
        limiter.sweep();
        assert_eq!(limiter.len(), 1, "an empty bucket is kept");
        std::thread::sleep(Duration::from_millis(60));
        limiter.sweep();
        assert_eq!(limiter.len(), 0, "a full bucket is dropped");
        assert!(limiter
            .check(Stage::BeforeAuthorization, &user, &topic("t"))
            .is_ok());
    }

    #[test]
    fn no_limits_means_no_buckets() {
        let limiter = PublishLimiter::new(Vec::new());
        assert!(limiter.is_empty());
        let user = Principal::user("u");
        for _ in 0..100 {
            assert!(limiter
                .check(Stage::BeforeAuthorization, &user, &topic("t"))
                .is_ok());
        }
        assert_eq!(limiter.len(), 0);
    }
}
