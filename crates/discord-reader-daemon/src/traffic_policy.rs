//! How much Discord traffic the daemon starts on its own: whether account
//! discovery crawls thread search, whether account rounds read the mentions
//! inbox, and how long inventory read from Discord (guilds, channels, DMs, the
//! account's own guild membership) answers requests before it is read again.

use std::time::Duration;

use chrono::{DateTime, Utc};

/// Whether account discovery pages through every channel's thread search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ThreadDiscovery {
    /// Threads are read only when a tool asks for one channel's threads.
    #[default]
    Off,
    /// Discovery queues a thread-search crawl for every text, announcement,
    /// forum and media channel it lists.
    On,
}

impl ThreadDiscovery {
    /// The configuration value naming this setting.
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::On => "on",
        }
    }
}

/// Whether account rounds read the notification inbox's mentions
/// (`GET /users/@me/mentions`) before they pick targets. User tokens only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MentionsInbox {
    /// The daemon's own default; the binary turns it on unless configured off.
    #[default]
    Off,
    On,
}

impl MentionsInbox {
    /// The configuration value naming this setting.
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::On => "on",
        }
    }
}

/// Limits on the Discord traffic the daemon starts by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrafficPolicy {
    pub thread_discovery: ThreadDiscovery,
    pub mentions_inbox: MentionsInbox,
    /// How long an inventory observation stays fresh enough to answer from the cache.
    pub inventory_refresh_interval: Duration,
}

impl TrafficPolicy {
    /// One day, so inventory is read from Discord at most once a day.
    pub const DEFAULT_INVENTORY_REFRESH_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

    /// How soon a guild or DM listing that failed is tried again, alone.
    pub const LISTING_RETRY_INTERVAL: Duration = Duration::from_secs(60 * 60);

    /// The most discovery HTTP attempts one account sync job may reserve,
    /// whatever its caller asks for.
    pub const MAX_DISCOVERY_HTTP_REQUESTS: u32 = 100;

    /// The most targets one account sync job may read, whatever its caller
    /// asks for.
    pub const MAX_TARGETS: u32 = 25;

    /// How recent a direct message's newest held message must be for it to
    /// take priority turns; quieter direct messages wait for the fair lane.
    pub const DM_ACTIVE_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);

    /// Whether an observation made at `observed_at` (RFC 3339) is still
    /// fresh at `now`. An unreadable or future timestamp is never fresh.
    pub(crate) fn is_fresh(&self, observed_at: &str, now: DateTime<Utc>) -> bool {
        Self::is_within(observed_at, now, self.inventory_refresh_interval)
    }

    /// The retry delay of a refresh whose listing failed: at most
    /// [`Self::LISTING_RETRY_INTERVAL`], and never past the refresh interval.
    pub(crate) fn listing_retry_interval(&self) -> Duration {
        self.inventory_refresh_interval
            .min(Self::LISTING_RETRY_INTERVAL)
    }

    /// Whether `observed_at` (RFC 3339) is less than `limit` before `now`.
    /// An unreadable or future timestamp never is.
    pub(crate) fn is_within(observed_at: &str, now: DateTime<Utc>, limit: Duration) -> bool {
        let Ok(observed) = DateTime::parse_from_rfc3339(observed_at) else {
            return false;
        };
        let Ok(age) = now
            .signed_duration_since(observed.with_timezone(&Utc))
            .to_std()
        else {
            return false;
        };
        age < limit
    }
}

impl Default for TrafficPolicy {
    fn default() -> Self {
        Self {
            thread_discovery: ThreadDiscovery::default(),
            mentions_inbox: MentionsInbox::default(),
            inventory_refresh_interval: Self::DEFAULT_INVENTORY_REFRESH_INTERVAL,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn defaults_are_no_thread_crawl_and_a_daily_inventory() {
        let policy = TrafficPolicy::default();
        assert_eq!(policy.thread_discovery, ThreadDiscovery::Off);
        assert_eq!(
            policy.inventory_refresh_interval,
            Duration::from_secs(86_400)
        );
        assert_eq!(ThreadDiscovery::Off.name(), "off");
        assert_eq!(ThreadDiscovery::On.name(), "on");
    }

    #[test]
    fn observations_are_fresh_only_within_the_interval() {
        let policy = TrafficPolicy::default();
        let now = at("2026-12-12T12:00:00Z");
        assert!(policy.is_fresh("2026-12-12T11:59:59Z", now));
        assert!(policy.is_fresh("2026-12-11T12:00:01Z", now));
        assert!(policy.is_fresh("2026-12-12T21:00:00+09:00", now));
        assert!(!policy.is_fresh("2026-12-11T12:00:00Z", now));
        assert!(!policy.is_fresh("2000-01-01T00:00:00Z", now));
        assert!(!policy.is_fresh("2026-12-12T12:00:01Z", now), "future");
        assert!(!policy.is_fresh("not a time", now));
    }
}
