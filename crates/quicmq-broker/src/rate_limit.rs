//! Per-connection publish rate limiting, built on Tower's [`RateLimit`] layer.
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
use std::task::{Context, Poll};

use tower::limit::RateLimit;
use tower::Service;

use crate::config::RateLimitConfig;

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
