//! A budget that shapes every REST request a client sends, whoever asks.
//!
//! Two token buckets hold the budget: a short one (a burst, then a
//! per-minute rate) and a long one (an hourly allowance). A request needs a
//! token from both.
//!
//! - An interactive request reserves its slot at once and waits until the
//!   slot comes. When the wait is longer than the caller may wait, it is
//!   refused with the wait it would need, and nothing is reserved.
//! - A background request takes a token only while each bucket holds more
//!   than its reserve for interactive calls; otherwise it is told how long
//!   to wait before asking again. It never reserves ahead, so a background
//!   job cannot push interactive calls back.
//!
//! The budget sends nothing and knows no endpoint: it only says when.

use std::sync::Mutex;
use std::time::Duration;

use serde::Serialize;
use tokio::time::Instant;

use crate::rate_limit::RequestPriority;

/// Rates of a [`RequestBudget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RequestBudgetConfig {
    /// Requests that may go out back to back after a quiet period.
    pub burst: u32,
    /// Requests per minute once the burst is spent.
    pub per_minute: u32,
    /// Requests per hour, whatever the minute rate allows.
    pub per_hour: u32,
    /// Burst tokens background requests leave to interactive ones.
    pub background_burst_reserve: u32,
    /// Hourly tokens background requests leave to interactive ones.
    pub background_hour_reserve: u32,
}

/// What a request may do now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// A slot is reserved: send after this wait (zero: now).
    SendAfter(Duration),
    /// Nothing is reserved: ask again after this wait (background only).
    AskAgainAfter(Duration),
}

/// Tokens a request could take without waiting, as of now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct BudgetAvailability {
    pub interactive: u32,
    pub background: u32,
}

/// The token buckets of one client. See the module documentation.
#[derive(Debug)]
pub struct RequestBudget {
    config: RequestBudgetConfig,
    buckets: Mutex<[Bucket; 2]>,
}

#[derive(Debug)]
struct Bucket {
    capacity: f64,
    per_second: f64,
    reserve: f64,
    /// Below zero while interactive requests hold reservations.
    tokens: f64,
    at: Instant,
}

impl Bucket {
    fn new(capacity: u32, per_second: f64, reserve: u32) -> Self {
        let capacity = f64::from(capacity.max(1));
        Self {
            capacity,
            per_second,
            reserve: f64::from(reserve).min(capacity - 1.0),
            tokens: capacity,
            at: Instant::now(),
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.per_second).min(self.capacity);
        self.at = now;
    }

    fn reserve_for(&self, priority: RequestPriority) -> f64 {
        match priority {
            RequestPriority::Interactive => 0.0,
            RequestPriority::Background => self.reserve,
        }
    }

    /// How long until one token is free for `priority`.
    fn wait(&self, priority: RequestPriority) -> Duration {
        let free = self.tokens - self.reserve_for(priority);
        if free >= 1.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((1.0 - free) / self.per_second)
        }
    }

    fn free(&self, priority: RequestPriority) -> u32 {
        (self.tokens - self.reserve_for(priority)).max(0.0).floor() as u32
    }
}

impl RequestBudget {
    /// A budget that starts full. Rates below one are raised to one, and a
    /// reserve is lowered so background requests can still send.
    pub fn new(config: RequestBudgetConfig) -> Self {
        let per_minute = f64::from(config.per_minute.max(1)) / 60.0;
        let per_hour = f64::from(config.per_hour.max(1)) / 3600.0;
        Self {
            config,
            buckets: Mutex::new([
                Bucket::new(config.burst, per_minute, config.background_burst_reserve),
                Bucket::new(config.per_hour, per_hour, config.background_hour_reserve),
            ]),
        }
    }

    /// The rates this budget was built with.
    pub fn config(&self) -> RequestBudgetConfig {
        self.config
    }

    /// Admit one request of `priority` that may wait at most `max_wait`.
    ///
    /// `Err` carries the wait the request would need; it is refused and
    /// nothing is reserved.
    pub fn admit(
        &self,
        priority: RequestPriority,
        max_wait: Duration,
    ) -> Result<Admission, Duration> {
        let now = Instant::now();
        let mut buckets = self.buckets.lock().expect("request budget lock");
        buckets.iter_mut().for_each(|bucket| bucket.refill(now));
        let wait = buckets
            .iter()
            .map(|bucket| bucket.wait(priority))
            .max()
            .unwrap_or_default();
        if wait > max_wait {
            return Err(wait);
        }
        match priority {
            RequestPriority::Background if !wait.is_zero() => Ok(Admission::AskAgainAfter(wait)),
            _ => {
                buckets.iter_mut().for_each(|bucket| bucket.tokens -= 1.0);
                Ok(Admission::SendAfter(wait))
            }
        }
    }

    /// How long a request of `priority` would wait for its slot if it asked
    /// now. Nothing is reserved.
    pub fn wait_for(&self, priority: RequestPriority) -> Duration {
        let now = Instant::now();
        let mut buckets = self.buckets.lock().expect("request budget lock");
        buckets.iter_mut().for_each(|bucket| bucket.refill(now));
        buckets
            .iter()
            .map(|bucket| bucket.wait(priority))
            .max()
            .unwrap_or_default()
    }

    /// Requests of each priority that could go out now without waiting.
    pub fn availability(&self) -> BudgetAvailability {
        let now = Instant::now();
        let mut buckets = self.buckets.lock().expect("request budget lock");
        buckets.iter_mut().for_each(|bucket| bucket.refill(now));
        let free = |priority| {
            buckets
                .iter()
                .map(|bucket| bucket.free(priority))
                .min()
                .unwrap_or(0)
        };
        BudgetAvailability {
            interactive: free(RequestPriority::Interactive),
            background: free(RequestPriority::Background),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERACTIVE: RequestPriority = RequestPriority::Interactive;
    const BACKGROUND: RequestPriority = RequestPriority::Background;
    const FOREVER: Duration = Duration::from_secs(86_400);

    fn budget(burst: u32, per_minute: u32, per_hour: u32) -> RequestBudget {
        RequestBudget::new(RequestBudgetConfig {
            burst,
            per_minute,
            per_hour,
            background_burst_reserve: 0,
            background_hour_reserve: 0,
        })
    }

    fn send_after(admission: Result<Admission, Duration>) -> Duration {
        match admission {
            Ok(Admission::SendAfter(wait)) => wait,
            other => panic!("expected a reserved slot, got {other:?}"),
        }
    }

    fn approx(actual: Duration, expected_ms: u64) {
        let actual = actual.as_millis() as i128;
        assert!(
            (actual - i128::from(expected_ms)).abs() <= 2,
            "{actual} ms, expected {expected_ms} ms"
        );
    }

    /// Send times of requests sent as early as `budget` admits them, for
    /// `span`: each reservation queues behind the ones before it.
    fn earliest_sends(budget: &RequestBudget, span: Duration) -> Vec<Duration> {
        let mut sends = Vec::new();
        loop {
            let at = send_after(budget.admit(INTERACTIVE, FOREVER));
            if at >= span {
                return sends;
            }
            sends.push(at);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_daemon_rates_bound_any_minute_and_any_hour() {
        let budget = RequestBudget::new(RequestBudgetConfig {
            burst: 10,
            per_minute: 15,
            per_hour: 180,
            background_burst_reserve: 3,
            background_hour_reserve: 30,
        });
        let sends = earliest_sends(&budget, Duration::from_secs(3 * 3600));
        let most_within = |window: Duration| {
            sends
                .iter()
                .enumerate()
                .map(|(first, start)| {
                    sends[first..]
                        .iter()
                        .take_while(|at| **at < *start + window)
                        .count()
                })
                .max()
                .unwrap()
        };
        assert!(most_within(Duration::from_secs(60)) <= 25);
        // A full allowance plus an hour of refill.
        assert!(most_within(Duration::from_secs(3600)) <= 360);
        let third_hour = sends
            .iter()
            .filter(|at| (7200..10_800).contains(&at.as_secs()))
            .count();
        assert!((179..=181).contains(&third_hour), "{third_hour}");
    }

    /// Background requests sent as soon as `budget` lets them, for `span`.
    async fn background_sends(budget: &RequestBudget, span: Duration) -> Vec<Duration> {
        let started = Instant::now();
        let mut sends = Vec::new();
        while started.elapsed() < span {
            match budget.admit(BACKGROUND, FOREVER) {
                Ok(Admission::SendAfter(wait)) => {
                    assert!(wait.is_zero());
                    sends.push(started.elapsed());
                }
                Ok(Admission::AskAgainAfter(wait)) => tokio::time::advance(wait).await,
                Err(wait) => panic!("refused with {wait:?}"),
            }
        }
        sends
    }

    #[tokio::test(start_paused = true)]
    async fn background_work_alone_can_reach_the_daemon_bounds() {
        let budget = RequestBudget::new(RequestBudgetConfig {
            burst: 10,
            per_minute: 15,
            per_hour: 180,
            background_burst_reserve: 3,
            background_hour_reserve: 30,
        });
        let sends = background_sends(&budget, Duration::from_secs(3 * 3600)).await;
        let in_hour = |hour: u64| {
            sends
                .iter()
                .filter(|at| (hour * 3600..(hour + 1) * 3600).contains(&at.as_secs()))
                .count()
        };
        // The reserves keep a floor for interactive calls, not a share of the refill.
        assert!((325..=332).contains(&in_hour(0)), "{}", in_hour(0));
        assert!((179..=181).contains(&in_hour(2)), "{}", in_hour(2));
        let free = budget.availability();
        assert_eq!(free.background, 0);
        assert!(free.interactive >= 3, "{free:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_for_a_priority_reserves_nothing() {
        let budget = RequestBudget::new(RequestBudgetConfig {
            burst: 2,
            per_minute: 60,
            per_hour: 1000,
            background_burst_reserve: 1,
            background_hour_reserve: 0,
        });
        assert_eq!(budget.wait_for(BACKGROUND), Duration::ZERO);
        assert_eq!(budget.wait_for(BACKGROUND), Duration::ZERO);
        send_after(budget.admit(BACKGROUND, FOREVER));
        approx(budget.wait_for(BACKGROUND), 1000);
        assert_eq!(budget.wait_for(INTERACTIVE), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_goes_out_at_once_then_requests_are_spaced_at_the_minute_rate() {
        let budget = budget(3, 60, 1000);
        for _ in 0..3 {
            assert_eq!(
                send_after(budget.admit(INTERACTIVE, FOREVER)),
                Duration::ZERO
            );
        }
        approx(send_after(budget.admit(INTERACTIVE, FOREVER)), 1000);
        approx(send_after(budget.admit(INTERACTIVE, FOREVER)), 2000);

        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(
            budget.availability().interactive,
            3,
            "the burst refills up to its size, never past it"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_hourly_allowance_caps_a_long_run() {
        let budget = budget(100, 6000, 10);
        for _ in 0..10 {
            assert_eq!(
                send_after(budget.admit(INTERACTIVE, FOREVER)),
                Duration::ZERO
            );
        }
        approx(send_after(budget.admit(INTERACTIVE, FOREVER)), 360_000);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_cannot_wait_long_enough_is_refused_and_reserves_nothing() {
        let budget = budget(1, 60, 1000);
        assert_eq!(
            send_after(budget.admit(INTERACTIVE, FOREVER)),
            Duration::ZERO
        );

        let refused = budget
            .admit(INTERACTIVE, Duration::from_millis(500))
            .unwrap_err();
        approx(refused, 1000);
        let refused = budget.admit(BACKGROUND, Duration::ZERO).unwrap_err();
        approx(refused, 1000);

        approx(send_after(budget.admit(INTERACTIVE, FOREVER)), 1000);
    }

    #[tokio::test(start_paused = true)]
    async fn background_requests_leave_the_reserve_and_never_reserve_ahead() {
        let budget = RequestBudget::new(RequestBudgetConfig {
            burst: 3,
            per_minute: 60,
            per_hour: 1000,
            background_burst_reserve: 2,
            background_hour_reserve: 0,
        });
        assert_eq!(
            budget.availability(),
            BudgetAvailability {
                interactive: 3,
                background: 1
            }
        );
        assert_eq!(
            send_after(budget.admit(BACKGROUND, FOREVER)),
            Duration::ZERO
        );
        match budget.admit(BACKGROUND, FOREVER) {
            Ok(Admission::AskAgainAfter(wait)) => approx(wait, 1000),
            other => panic!("background must wait without reserving: {other:?}"),
        }
        // The reserve is still whole for interactive calls.
        assert_eq!(
            send_after(budget.admit(INTERACTIVE, FOREVER)),
            Duration::ZERO
        );
        assert_eq!(
            send_after(budget.admit(INTERACTIVE, FOREVER)),
            Duration::ZERO
        );
    }

    #[tokio::test(start_paused = true)]
    async fn interactive_reservations_push_background_requests_back() {
        let budget = budget(1, 60, 1000);
        assert_eq!(
            send_after(budget.admit(INTERACTIVE, FOREVER)),
            Duration::ZERO
        );
        approx(send_after(budget.admit(INTERACTIVE, FOREVER)), 1000);
        match budget.admit(BACKGROUND, FOREVER) {
            Ok(Admission::AskAgainAfter(wait)) => approx(wait, 2000),
            other => panic!("{other:?}"),
        }
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(
            send_after(budget.admit(BACKGROUND, FOREVER)),
            Duration::ZERO
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_hour_reserve_stops_background_long_before_interactive_calls() {
        let budget = RequestBudget::new(RequestBudgetConfig {
            burst: 100,
            per_minute: 6000,
            per_hour: 5,
            background_burst_reserve: 0,
            background_hour_reserve: 3,
        });
        for _ in 0..2 {
            assert_eq!(
                send_after(budget.admit(BACKGROUND, FOREVER)),
                Duration::ZERO
            );
        }
        assert!(matches!(
            budget.admit(BACKGROUND, FOREVER),
            Ok(Admission::AskAgainAfter(_))
        ));
        for _ in 0..3 {
            assert_eq!(
                send_after(budget.admit(INTERACTIVE, FOREVER)),
                Duration::ZERO
            );
        }
        assert_eq!(budget.availability().interactive, 0);
    }

    #[test]
    fn a_reserve_never_shuts_background_out_entirely() {
        let budget = RequestBudget::new(RequestBudgetConfig {
            burst: 2,
            per_minute: 1,
            per_hour: 1,
            background_burst_reserve: 5,
            background_hour_reserve: 5,
        });
        assert_eq!(
            budget.availability(),
            BudgetAvailability {
                interactive: 1,
                background: 1
            }
        );
        assert_eq!(
            send_after(budget.admit(BACKGROUND, Duration::ZERO)),
            Duration::ZERO
        );
    }
}
