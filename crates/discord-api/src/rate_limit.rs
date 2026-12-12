//! Discord rate limit handling.
//!
//! Rules:
//! - a small global concurrency cap (default 4 in-flight requests),
//! - per-bucket cooldowns keyed by route template plus Discord's major
//!   parameter, driven by `X-RateLimit-*` response headers,
//! - a global cooldown that blocks every request after a global `429`,
//! - no permit is ever held while sleeping on a cooldown,
//! - [`RequestPriority::Background`] requests may never occupy the last
//!   global permit (when the cap is at least 2), so interactive calls always
//!   have room. With a cap of 1 there is no reservation. Background requests
//!   already queued for a global permit are not overtaken, so an interactive
//!   call waits behind at most `n - 1` of them.
//!
//! There is no fixed-sleep fallback and no unbounded parallel fetching.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

/// Default global concurrency for Discord requests.
pub const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 4;

/// Sanity ceiling for recorded cooldowns, even if a server misbehaves.
pub const MAX_COOLDOWN: Duration = Duration::from_secs(3600);

const PRUNE_THRESHOLD: usize = 1024;
const PRUNE_INTERVAL: Duration = Duration::from_secs(5);
const BACKGROUND_YIELD: Duration = Duration::from_millis(25);
const MAX_BACKGROUND_YIELDS: u32 = 40;

/// Scheduling class of one logical request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RequestPriority {
    /// A user is waiting on the answer: short wait budgets, never starved by
    /// background work.
    Interactive,
    /// Synchronisation / crawling: longer budgets, yields to interactive work.
    Background,
}

impl RequestPriority {
    /// Stable lowercase label for logs and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Background => "background",
        }
    }
}

/// How much cooldown waiting one logical request may still do.
///
/// The budget is shared by every attempt of a request, so repeated short
/// waits cannot add up past the limit, and no wait may run past `deadline`.
#[derive(Debug, Clone, Copy)]
pub struct WaitBudget {
    remaining: Duration,
    deadline: Instant,
    spent: Duration,
}

impl WaitBudget {
    pub fn new(max_wait: Duration, deadline: Instant) -> Self {
        Self {
            remaining: max_wait,
            deadline,
            spent: Duration::ZERO,
        }
    }

    /// The longest wait [`WaitBudget::check`] still accepts.
    pub fn room(&self) -> Duration {
        let until_deadline = self.deadline.saturating_duration_since(Instant::now());
        self.remaining
            .min(until_deadline.saturating_sub(Duration::from_millis(5)))
    }

    /// Total cooldown time waited so far.
    pub fn spent(&self) -> Duration {
        self.spent
    }

    /// Whether the request's overall deadline has passed.
    pub fn expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Fail with [`RateLimitError::WaitTooLong`] if `wait` does not fit.
    pub fn check(&self, wait: Duration) -> Result<(), RateLimitError> {
        let until_deadline = self.deadline.saturating_duration_since(Instant::now());
        if wait > self.remaining || wait >= until_deadline {
            Err(RateLimitError::WaitTooLong(wait))
        } else {
            Ok(())
        }
    }

    /// Sleep for `wait` if it fits in the budget, consuming it.
    pub async fn wait(&mut self, wait: Duration) -> Result<(), RateLimitError> {
        self.check(wait)?;
        tokio::time::sleep(wait).await;
        self.remaining = self.remaining.saturating_sub(wait);
        self.spent += wait;
        Ok(())
    }
}

#[derive(Debug)]
struct Cooldowns {
    global_until: Option<Instant>,
    buckets: HashMap<String, Instant>,
    last_prune: Instant,
}

impl Cooldowns {
    fn ready_in(&mut self, key: &str, now: Instant) -> Duration {
        let bucket = match self.buckets.get(key) {
            Some(until) if *until > now => *until,
            Some(_) => {
                self.buckets.remove(key);
                now
            }
            None => now,
        };
        let global = self
            .global_until
            .filter(|until| *until > now)
            .unwrap_or(now);
        bucket.max(global).saturating_duration_since(now)
    }

    fn extend_bucket(&mut self, key: &str, until: Instant, now: Instant) {
        let entry = self.buckets.entry(key.to_string()).or_insert(until);
        *entry = (*entry).max(until);
        if self.buckets.len() > PRUNE_THRESHOLD && now - self.last_prune >= PRUNE_INTERVAL {
            self.buckets.retain(|_, until| *until > now);
            self.last_prune = now;
        }
    }

    fn extend_global(&mut self, until: Instant) {
        self.global_until = Some(self.global_until.map_or(until, |old| old.max(until)));
    }
}

/// Rate limiter state shared by every request.
pub struct RateLimiter {
    global: Arc<Semaphore>,
    background: Arc<Semaphore>,
    cooldowns: Mutex<Cooldowns>,
    interactive_waiting: AtomicUsize,
}

/// Permits held by one in-flight request. Dropping it releases them.
pub struct RateGuard {
    _background: Option<OwnedSemaphorePermit>,
    _global: OwnedSemaphorePermit,
}

/// Counts interactive requests queued for a permit while it is alive.
struct InteractiveWaiting<'a>(&'a AtomicUsize);

impl<'a> InteractiveWaiting<'a> {
    fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(counter)
    }
}

impl Drop for InteractiveWaiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl RateLimiter {
    /// `max_concurrent_requests` is clamped to at least 1. Background work
    /// may use at most `max(1, n - 1)` of the permits.
    pub fn new(max_concurrent_requests: usize) -> Self {
        let n = max_concurrent_requests.max(1);
        Self {
            global: Arc::new(Semaphore::new(n)),
            background: Arc::new(Semaphore::new((n - 1).max(1))),
            cooldowns: Mutex::new(Cooldowns {
                global_until: None,
                buckets: HashMap::new(),
                last_prune: Instant::now(),
            }),
            interactive_waiting: AtomicUsize::new(0),
        }
    }

    /// Wait until the bucket `key` and the global cooldown allow a request,
    /// then take the concurrency permits for `priority`.
    ///
    /// Cooldown waits are charged to `budget` and happen without holding any
    /// permit. Fails with [`RateLimitError::WaitTooLong`] instead of waiting
    /// past the budget.
    pub async fn acquire(
        &self,
        key: &str,
        priority: RequestPriority,
        budget: &mut WaitBudget,
    ) -> Result<RateGuard, RateLimitError> {
        let mut yields = 0;
        loop {
            let wait = self.cooldown_remaining(key);
            if !wait.is_zero() {
                budget.wait(wait).await?;
                continue;
            }
            if priority == RequestPriority::Background
                && yields < MAX_BACKGROUND_YIELDS
                && self.interactive_waiting.load(Ordering::SeqCst) > 0
            {
                yields += 1;
                tokio::time::sleep(BACKGROUND_YIELD).await;
                continue;
            }
            let guard = self.take_permits(priority).await?;
            if self.cooldown_remaining(key).is_zero() {
                return Ok(guard);
            }
        }
    }

    async fn take_permits(&self, priority: RequestPriority) -> Result<RateGuard, RateLimitError> {
        let background = match priority {
            RequestPriority::Interactive => None,
            RequestPriority::Background => Some(
                self.background
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| RateLimitError::ShuttingDown)?,
            ),
        };
        let _waiting = (priority == RequestPriority::Interactive)
            .then(|| InteractiveWaiting::enter(&self.interactive_waiting));
        let global = self
            .global
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| RateLimitError::ShuttingDown)?;
        Ok(RateGuard {
            _background: background,
            _global: global,
        })
    }

    /// Time until both bucket `key` and the global cooldown allow a request.
    pub fn cooldown_remaining(&self, key: &str) -> Duration {
        self.cooldowns
            .lock()
            .expect("rate limit cooldown lock")
            .ready_in(key, Instant::now())
    }

    /// Record a response's rate limit headers for bucket `key`.
    ///
    /// The bucket is blocked until `reset_after` when `remaining` is zero,
    /// and until `retry_after` when given. Existing blocks are only extended.
    pub fn record(
        &self,
        key: &str,
        remaining: Option<u32>,
        reset_after: Option<Duration>,
        retry_after: Option<Duration>,
    ) {
        let block = [reset_after.filter(|_| remaining == Some(0)), retry_after]
            .into_iter()
            .flatten()
            .max();
        if let Some(block) = block {
            let now = Instant::now();
            self.cooldowns
                .lock()
                .expect("rate limit cooldown lock")
                .extend_bucket(key, now + block.min(MAX_COOLDOWN), now);
        }
    }

    /// Block every request for `retry_after` (a global `429`).
    pub fn block_global(&self, retry_after: Duration) {
        let until = Instant::now() + retry_after.min(MAX_COOLDOWN);
        self.cooldowns
            .lock()
            .expect("rate limit cooldown lock")
            .extend_global(until);
    }

    /// Snapshot of the currently blocked bucket keys (for tests / diagnostics).
    pub fn blocked_buckets(&self) -> Vec<String> {
        let now = Instant::now();
        self.cooldowns
            .lock()
            .expect("rate limit cooldown lock")
            .buckets
            .iter()
            .filter(|(_, until)| **until > now)
            .map(|(key, _)| key.clone())
            .collect()
    }

    #[cfg(test)]
    fn available_permits(&self) -> (usize, usize) {
        (
            self.global.available_permits(),
            self.background.available_permits(),
        )
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_CONCURRENT_REQUESTS)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum RateLimitError {
    #[error("rate limiter is shutting down")]
    ShuttingDown,
    #[error("refusing to wait {0:?} for a rate limit window")]
    WaitTooLong(Duration),
}

impl RateLimitError {
    /// How long the caller should wait before retrying, when known.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::ShuttingDown => None,
            Self::WaitTooLong(wait) => Some(*wait),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const X: &str = "GET /channels/{channel.id}/messages:1";
    const Y: &str = "GET /channels/{channel.id}/messages:2";

    fn budget(secs: u64) -> WaitBudget {
        WaitBudget::new(
            Duration::from_secs(secs),
            Instant::now() + Duration::from_secs(secs + 30),
        )
    }

    async fn settle() {
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retry_after_blocks_the_bucket() {
        let limiter = RateLimiter::new(4);
        limiter.record(X, Some(0), None, Some(Duration::from_millis(120)));

        let started = Instant::now();
        let mut budget = budget(60);
        let _guard = limiter
            .acquire(X, RequestPriority::Interactive, &mut budget)
            .await
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(120));
        assert_eq!(budget.spent(), Duration::from_millis(120));
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_is_capped() {
        let limiter = Arc::new(RateLimiter::new(2));
        let g1 = limiter
            .acquire("a", RequestPriority::Interactive, &mut budget(60))
            .await
            .unwrap();
        let g2 = limiter
            .acquire("a", RequestPriority::Interactive, &mut budget(60))
            .await
            .unwrap();

        let third = tokio::time::timeout(
            Duration::from_millis(100),
            limiter.acquire("a", RequestPriority::Interactive, &mut budget(60)),
        )
        .await;
        assert!(third.is_err(), "third concurrent request must wait");

        drop(g1);
        drop(g2);
        let _g3 = tokio::time::timeout(
            Duration::from_secs(1),
            limiter.acquire("a", RequestPriority::Interactive, &mut budget(60)),
        )
        .await
        .expect("permit becomes available after release")
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn waits_beyond_the_budget_are_refused_without_sleeping() {
        let limiter = RateLimiter::new(4);
        limiter.record(X, Some(0), None, Some(Duration::from_secs(120)));
        let started = Instant::now();
        let result = limiter
            .acquire(X, RequestPriority::Background, &mut budget(60))
            .await;
        assert!(matches!(
            result,
            Err(RateLimitError::WaitTooLong(wait)) if wait == Duration::from_secs(120)
        ));
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn budget_is_cumulative_across_waits() {
        let mut budget = budget(10);
        budget.wait(Duration::from_secs(8)).await.unwrap();
        assert!(matches!(
            budget.wait(Duration::from_secs(8)).await,
            Err(RateLimitError::WaitTooLong(_))
        ));
        assert_eq!(budget.spent(), Duration::from_secs(8));
    }

    #[tokio::test(start_paused = true)]
    async fn budget_never_waits_past_the_deadline() {
        let budget = WaitBudget::new(
            Duration::from_secs(60),
            Instant::now() + Duration::from_secs(5),
        );
        assert!(budget.check(Duration::from_secs(6)).is_err());
        assert!(budget.check(Duration::from_secs(4)).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_background_waiters_hold_no_permits_and_do_not_stall_other_buckets() {
        let limiter = Arc::new(RateLimiter::new(4));
        limiter.record(X, Some(0), Some(Duration::from_secs(30)), None);
        let waiters: Vec<_> = (0..8)
            .map(|_| {
                let limiter = Arc::clone(&limiter);
                tokio::spawn(async move {
                    limiter
                        .acquire(X, RequestPriority::Background, &mut budget(60))
                        .await
                        .map(drop)
                })
            })
            .collect();
        settle().await;

        assert_eq!(limiter.available_permits(), (4, 3));
        let started = Instant::now();
        let other = limiter
            .acquire(Y, RequestPriority::Background, &mut budget(60))
            .await
            .unwrap();
        let interactive = limiter
            .acquire(Y, RequestPriority::Interactive, &mut budget(10))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        drop((other, interactive));

        for waiter in waiters {
            waiter.await.unwrap().unwrap();
        }
        assert!(started.elapsed() >= Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn background_cannot_take_the_last_permit() {
        let limiter = RateLimiter::new(4);
        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(
                limiter
                    .acquire("a", RequestPriority::Background, &mut budget(60))
                    .await
                    .unwrap(),
            );
        }
        let fourth = tokio::time::timeout(
            Duration::from_secs(5),
            limiter.acquire("b", RequestPriority::Background, &mut budget(60)),
        )
        .await;
        assert!(fourth.is_err(), "background must not take the last permit");

        let _interactive = tokio::time::timeout(
            Duration::from_millis(1),
            limiter.acquire("b", RequestPriority::Interactive, &mut budget(10)),
        )
        .await
        .expect("interactive gets the reserved permit")
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn single_permit_has_no_reservation() {
        let limiter = RateLimiter::new(1);
        let guard = limiter
            .acquire("a", RequestPriority::Background, &mut budget(60))
            .await
            .unwrap();
        assert_eq!(limiter.available_permits(), (0, 0));
        drop(guard);
        assert_eq!(limiter.available_permits(), (1, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn global_block_stops_every_bucket() {
        let limiter = RateLimiter::new(4);
        limiter.block_global(Duration::from_secs(5));
        assert!(matches!(
            limiter
                .acquire(Y, RequestPriority::Interactive, &mut budget(1))
                .await,
            Err(RateLimitError::WaitTooLong(wait)) if wait == Duration::from_secs(5)
        ));
        let started = Instant::now();
        let _guard = limiter
            .acquire("other", RequestPriority::Background, &mut budget(60))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_blocked_while_queued_is_rechecked_after_taking_permits() {
        let limiter = Arc::new(RateLimiter::new(1));
        let holder = limiter
            .acquire("a", RequestPriority::Interactive, &mut budget(10))
            .await
            .unwrap();
        let waiter = {
            let limiter = Arc::clone(&limiter);
            tokio::spawn(async move {
                let started = Instant::now();
                let mut budget = budget(60);
                let guard = limiter
                    .acquire(X, RequestPriority::Interactive, &mut budget)
                    .await
                    .unwrap();
                drop(guard);
                (started.elapsed(), budget.spent())
            })
        };
        settle().await;
        limiter.record(X, Some(0), Some(Duration::from_secs(2)), None);
        drop(holder);
        let (elapsed, spent) = waiter.await.unwrap();
        assert_eq!(elapsed, Duration::from_secs(2));
        assert_eq!(spent, Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn background_yields_while_interactive_waits_for_a_permit() {
        let limiter = Arc::new(RateLimiter::new(2));
        let held = limiter
            .acquire("a", RequestPriority::Interactive, &mut budget(10))
            .await
            .unwrap();
        let held_bg = limiter
            .acquire("a", RequestPriority::Background, &mut budget(10))
            .await
            .unwrap();
        let interactive = {
            let limiter = Arc::clone(&limiter);
            tokio::spawn(async move {
                limiter
                    .acquire("b", RequestPriority::Interactive, &mut budget(10))
                    .await
                    .map(|_| Instant::now())
            })
        };
        settle().await;
        assert_eq!(limiter.interactive_waiting.load(Ordering::SeqCst), 1);
        let background = {
            let limiter = Arc::clone(&limiter);
            tokio::spawn(async move {
                limiter
                    .acquire("c", RequestPriority::Background, &mut budget(10))
                    .await
                    .map(|_| Instant::now())
            })
        };
        settle().await;
        drop(held_bg);
        drop(held);
        let interactive_at = interactive.await.unwrap().unwrap();
        let background_at = background.await.unwrap().unwrap();
        assert!(interactive_at <= background_at);
        assert_eq!(limiter.interactive_waiting.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_interactive_waiter_releases_its_counter() {
        let limiter = RateLimiter::new(1);
        let _held = limiter
            .acquire("a", RequestPriority::Interactive, &mut budget(10))
            .await
            .unwrap();
        let attempt = tokio::time::timeout(
            Duration::from_millis(10),
            limiter.acquire("b", RequestPriority::Interactive, &mut budget(10)),
        )
        .await;
        assert!(attempt.is_err());
        assert_eq!(limiter.interactive_waiting.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_buckets_are_pruned() {
        let limiter = RateLimiter::new(4);
        for id in 0..2000 {
            limiter.record(
                &format!("GET /channels/{{channel.id}}/messages:{id}"),
                None,
                None,
                Some(Duration::from_millis(1)),
            );
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        limiter.record(X, None, None, Some(Duration::from_secs(1)));
        let tracked = limiter.cooldowns.lock().unwrap().buckets.len();
        assert_eq!(tracked, 1);
        assert_eq!(limiter.blocked_buckets(), vec![X.to_string()]);
    }

    #[tokio::test(start_paused = true)]
    async fn cooldowns_are_capped_for_sanity() {
        let limiter = RateLimiter::new(4);
        limiter.record(X, None, None, Some(Duration::from_secs(1_000_000)));
        assert!(matches!(
            limiter
                .acquire(X, RequestPriority::Background, &mut budget(60))
                .await,
            Err(RateLimitError::WaitTooLong(wait)) if wait == MAX_COOLDOWN
        ));
    }
}
