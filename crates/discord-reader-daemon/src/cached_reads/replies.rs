//! Reply previews resolved from the cache first and from Discord within a shared budget.

use std::time::Duration;

use discord_api::types::{Message, MessageRefView, MessageView};
use tokio::time::{timeout_at, Instant};

/// Status of a reply whose live lookup was skipped because the call's budget ran out.
pub(crate) const BUDGET_EXHAUSTED: &str = "resolution_budget_exhausted";

/// Where reply targets can be read from.
#[async_trait::async_trait]
pub(crate) trait ReplyTargets: Send + Sync {
    /// Whether the referenced channel may be read now (decided without network access).
    async fn permitted(&self, channel_id: &str) -> bool;
    /// A cached, fully described message of exactly this channel.
    async fn cached(&self, channel_id: &str, message_id: &str) -> Option<MessageView>;
    /// Live lookup; failures carry the `reply_to.status` to report.
    async fn fetch(&self, channel_id: &str, message_id: &str) -> Result<Message, String>;
    /// Save a live-fetched target to the cache; `false` when it was not saved.
    async fn remember(&self, target: &Message) -> bool;
}

/// Limits shared by all live reply lookups of one call.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReplyBudget {
    pub(crate) max_lookups: usize,
    pub(crate) wall_clock: Duration,
}

/// How the reply previews of one call were resolved.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ReplyStats {
    pub(crate) from_cache: usize,
    /// Live lookups started, whatever their outcome.
    pub(crate) live_attempted: usize,
    pub(crate) live_resolved: usize,
    /// Live-resolved targets that could not be saved to the cache within the budget.
    pub(crate) cache_writes_failed: usize,
    pub(crate) budget_exhausted: usize,
}

impl ReplyStats {
    /// Emit the single reply-resolution event of one `route` call.
    pub(crate) fn log(&self, route: &str, elapsed: Duration) {
        tracing::info!(
            route,
            cache_hits = self.from_cache,
            live_lookups_attempted = self.live_attempted,
            live_lookups_resolved = self.live_resolved,
            cache_writes_failed = self.cache_writes_failed,
            budget_exhausted = self.budget_exhausted,
            elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            "reply previews resolved"
        );
    }
}

/// Resolve unknown reply previews: cache first, then live lookups within `budget`.
///
/// Policy checks, cache reads, live lookups and saving live results share one
/// deadline that starts with the first reply needing resolution. The policy is
/// checked for every reply and again right before its live lookup. A live
/// result is attached before it is saved, so a slow or failed save only costs
/// the cache copy.
pub(crate) async fn resolve_replies(
    views: &mut [MessageView],
    targets: &dyn ReplyTargets,
    budget: ReplyBudget,
) -> ReplyStats {
    resolve(views, targets, budget.wall_clock, Some(budget.max_lookups)).await
}

/// Resolve unknown reply previews from the cache only, within `wall_clock`.
///
/// Replies left unresolved by the cache stay `unknown`; those not reached in
/// time are marked [`BUDGET_EXHAUSTED`].
pub(crate) async fn resolve_replies_from_cache(
    views: &mut [MessageView],
    targets: &dyn ReplyTargets,
    wall_clock: Duration,
) -> ReplyStats {
    resolve(views, targets, wall_clock, None).await
}

/// Outcome of a policy check bounded by the call's deadline.
enum Policy {
    Permitted,
    Withheld,
    OutOfTime,
}

async fn policy(targets: &dyn ReplyTargets, channel: &str, deadline: Instant) -> Policy {
    match timeout_at(deadline, targets.permitted(channel)).await {
        Ok(true) => Policy::Permitted,
        Ok(false) => Policy::Withheld,
        Err(_) => Policy::OutOfTime,
    }
}

async fn resolve(
    views: &mut [MessageView],
    targets: &dyn ReplyTargets,
    wall_clock: Duration,
    max_lookups: Option<usize>,
) -> ReplyStats {
    let mut deadline = None;
    let mut stats = ReplyStats::default();
    for view in views.iter_mut() {
        let own_channel = view.channel_id.clone();
        let Some(reply) = view.reply_to.as_mut() else {
            continue;
        };
        if reply.status != "unknown" || reply.referenced.is_some() {
            continue;
        }
        let deadline = *deadline.get_or_insert_with(|| Instant::now() + wall_clock);
        let exhausted = |reply: &mut MessageRefView, stats: &mut ReplyStats| {
            reply.status = BUDGET_EXHAUSTED.into();
            stats.budget_exhausted += 1;
        };
        if Instant::now() >= deadline {
            exhausted(reply, &mut stats);
            continue;
        }
        let channel = reply.channel_id.clone().unwrap_or(own_channel);
        match policy(targets, &channel, deadline).await {
            Policy::Permitted => {}
            Policy::Withheld => continue,
            Policy::OutOfTime => {
                exhausted(reply, &mut stats);
                continue;
            }
        }
        match timeout_at(deadline, targets.cached(&channel, &reply.message_id)).await {
            Ok(Some(target)) => {
                reply.status = "resolved".into();
                reply.referenced = Some(Box::new(target));
                stats.from_cache += 1;
                continue;
            }
            Ok(None) => {}
            Err(_) => {
                exhausted(reply, &mut stats);
                continue;
            }
        }
        let Some(max_lookups) = max_lookups else {
            continue;
        };
        if stats.live_attempted >= max_lookups || Instant::now() >= deadline {
            exhausted(reply, &mut stats);
            continue;
        }
        match policy(targets, &channel, deadline).await {
            Policy::Permitted => {}
            Policy::Withheld => continue,
            Policy::OutOfTime => {
                exhausted(reply, &mut stats);
                continue;
            }
        }
        stats.live_attempted += 1;
        let target = match timeout_at(deadline, targets.fetch(&channel, &reply.message_id)).await {
            Ok(Ok(target)) => target,
            Ok(Err(status)) => {
                reply.status = status;
                continue;
            }
            Err(_) => {
                exhausted(reply, &mut stats);
                continue;
            }
        };
        reply.status = "resolved".into();
        reply.referenced = Some(Box::new(MessageView::from(&target)));
        stats.live_resolved += 1;
        if !matches!(
            timeout_at(deadline, targets.remember(&target)).await,
            Ok(true)
        ) {
            stats.cache_writes_failed += 1;
        }
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::types::AuthorView;
    use std::collections::HashMap;
    use std::sync::Mutex;

    fn view(id: &str, reply_to: Option<&str>) -> MessageView {
        let raw = serde_json::json!({
            "id": id, "channel_id": "200", "author": {"id": "7", "name": "alice"},
            "timestamp": "2026-10-05T00:00:00Z", "content": id, "content_kind": "text",
        });
        let mut view: MessageView = serde_json::from_value(raw).unwrap();
        view.reply_to = reply_to.map(|target| MessageRefView {
            reference_type: None,
            message_id: target.into(),
            channel_id: Some("200".into()),
            guild_id: None,
            status: "unknown".into(),
            referenced: None,
        });
        view.author = AuthorView {
            id: "7".into(),
            name: "alice".into(),
        };
        view
    }

    fn message(id: &str) -> Message {
        serde_json::from_value(serde_json::json!({
            "id": id, "channel_id": "200", "author": {"id": "7", "username": "alice"},
            "content": id, "timestamp": "2026-10-05T00:00:00Z",
        }))
        .unwrap()
    }

    #[derive(Default)]
    struct Fake {
        cached: HashMap<String, MessageView>,
        withheld: bool,
        /// Policy checks answered `true` before the channel becomes withheld.
        permitted_checks: Option<usize>,
        policy_delay: Duration,
        cache_delay: Duration,
        fetch_delay: Duration,
        remember_delay: Duration,
        remember_fails: bool,
        policy_checks: Mutex<Vec<String>>,
        fetched: Mutex<Vec<String>>,
        remembered: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl ReplyTargets for Fake {
        async fn permitted(&self, channel_id: &str) -> bool {
            let checks = {
                let mut checks = self.policy_checks.lock().unwrap();
                checks.push(channel_id.into());
                checks.len()
            };
            tokio::time::sleep(self.policy_delay).await;
            !self.withheld
                && self
                    .permitted_checks
                    .is_none_or(|allowed| checks <= allowed)
        }
        async fn cached(&self, _channel_id: &str, message_id: &str) -> Option<MessageView> {
            tokio::time::sleep(self.cache_delay).await;
            self.cached.get(message_id).cloned()
        }
        async fn fetch(&self, _channel_id: &str, message_id: &str) -> Result<Message, String> {
            self.fetched.lock().unwrap().push(message_id.into());
            tokio::time::sleep(self.fetch_delay).await;
            if message_id == "missing" {
                return Err("not_observed".into());
            }
            Ok(message(message_id))
        }
        async fn remember(&self, target: &Message) -> bool {
            tokio::time::sleep(self.remember_delay).await;
            self.remembered.lock().unwrap().push(target.id.clone());
            !self.remember_fails
        }
    }

    fn budget(max_lookups: usize, millis: u64) -> ReplyBudget {
        ReplyBudget {
            max_lookups,
            wall_clock: Duration::from_millis(millis),
        }
    }

    #[tokio::test]
    async fn cached_targets_resolve_without_live_lookups() {
        let fake = Fake {
            cached: HashMap::from([("1".to_string(), view("1", None))]),
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1"))];
        let stats = resolve_replies(&mut views, &fake, budget(5, 1000)).await;
        let reply = views[0].reply_to.as_ref().unwrap();
        assert_eq!(reply.status, "resolved");
        assert_eq!(reply.referenced.as_ref().unwrap().id, "1");
        assert_eq!(stats.from_cache, 1);
        assert!(fake.fetched.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn lookup_count_and_wall_clock_bound_live_resolution() {
        let fake = Fake::default();
        let mut views = vec![
            view("10", Some("1")),
            view("11", Some("missing")),
            view("12", Some("3")),
        ];
        let stats = resolve_replies(&mut views, &fake, budget(2, 1000)).await;
        let statuses: Vec<_> = views
            .iter()
            .map(|v| v.reply_to.as_ref().unwrap().status.clone())
            .collect();
        assert_eq!(statuses, ["resolved", "not_observed", BUDGET_EXHAUSTED]);
        assert_eq!(stats.live_attempted, 2);
        assert_eq!(stats.live_resolved, 1);
        assert_eq!(stats.budget_exhausted, 1);

        let slow = Fake {
            fetch_delay: Duration::from_millis(500),
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1")), view("11", Some("2"))];
        let started = Instant::now();
        let stats = resolve_replies(&mut views, &slow, budget(5, 60)).await;
        assert!(started.elapsed() < Duration::from_millis(400));
        assert_eq!(stats.budget_exhausted, 2);
        assert!(views
            .iter()
            .all(|v| v.reply_to.as_ref().unwrap().status == BUDGET_EXHAUSTED));
    }

    #[tokio::test]
    async fn cache_only_resolution_and_withheld_channels_never_fetch() {
        let fake = Fake::default();
        let mut views = vec![view("10", Some("1"))];
        let stats = resolve_replies_from_cache(&mut views, &fake, Duration::from_secs(1)).await;
        assert_eq!(views[0].reply_to.as_ref().unwrap().status, "unknown");
        assert_eq!(stats, ReplyStats::default());

        let withheld = Fake {
            withheld: true,
            cached: HashMap::from([("1".to_string(), view("1", None))]),
            ..Fake::default()
        };
        resolve_replies(&mut views, &withheld, budget(5, 1000)).await;
        assert_eq!(views[0].reply_to.as_ref().unwrap().status, "unknown");
        assert!(withheld.fetched.lock().unwrap().is_empty());
        assert!(fake.fetched.lock().unwrap().is_empty());
    }

    fn statuses(views: &[MessageView]) -> Vec<String> {
        views
            .iter()
            .map(|v| v.reply_to.as_ref().unwrap().status.clone())
            .collect()
    }

    #[tokio::test]
    async fn slow_policy_and_cache_checks_share_the_live_deadline() {
        let slow = Fake {
            cached: HashMap::from([("1".to_string(), view("1", None))]),
            cache_delay: Duration::from_millis(150),
            ..Fake::default()
        };
        let mut views = vec![
            view("10", Some("1")),
            view("11", Some("2")),
            view("12", Some("3")),
        ];
        let started = Instant::now();
        let stats = resolve_replies(&mut views, &slow, budget(5, 250)).await;
        assert!(started.elapsed() < Duration::from_millis(400));
        assert_eq!(
            statuses(&views),
            ["resolved", BUDGET_EXHAUSTED, BUDGET_EXHAUSTED]
        );
        assert_eq!(stats.from_cache, 1);
        assert_eq!(stats.budget_exhausted, 2);
        assert!(slow.fetched.lock().unwrap().is_empty());

        let slow_policy = Fake {
            policy_delay: Duration::from_millis(300),
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1")), view("11", Some("2"))];
        let started = Instant::now();
        let stats = resolve_replies(&mut views, &slow_policy, budget(5, 100)).await;
        assert!(started.elapsed() < Duration::from_millis(250));
        assert_eq!(statuses(&views), [BUDGET_EXHAUSTED, BUDGET_EXHAUSTED]);
        assert_eq!(stats.budget_exhausted, 2);
    }

    #[tokio::test]
    async fn cache_only_resolution_has_a_shared_deadline() {
        let slow = Fake {
            cached: HashMap::from([
                ("1".to_string(), view("1", None)),
                ("2".to_string(), view("2", None)),
                ("3".to_string(), view("3", None)),
            ]),
            cache_delay: Duration::from_millis(150),
            ..Fake::default()
        };
        let mut views = vec![
            view("10", Some("1")),
            view("11", Some("2")),
            view("12", Some("3")),
        ];
        let started = Instant::now();
        let stats = resolve_replies_from_cache(&mut views, &slow, Duration::from_millis(250)).await;
        assert!(started.elapsed() < Duration::from_millis(400));
        assert_eq!(
            statuses(&views),
            ["resolved", BUDGET_EXHAUSTED, BUDGET_EXHAUSTED]
        );
        assert_eq!(stats.from_cache, 1);
        assert_eq!(stats.budget_exhausted, 2);
        assert!(slow.fetched.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn policy_is_rechecked_for_every_target_and_before_each_live_lookup() {
        let fake = Fake {
            cached: HashMap::from([("1".to_string(), view("1", None))]),
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1")), view("11", Some("2"))];
        resolve_replies(&mut views, &fake, budget(5, 1000)).await;
        assert_eq!(*fake.policy_checks.lock().unwrap(), ["200", "200", "200"]);

        let revoked_after_first = Fake {
            cached: HashMap::from([("1".to_string(), view("1", None))]),
            permitted_checks: Some(1),
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1")), view("11", Some("2"))];
        resolve_replies(&mut views, &revoked_after_first, budget(5, 1000)).await;
        assert_eq!(statuses(&views), ["resolved", "unknown"]);
        assert!(revoked_after_first.fetched.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_gap_recorded_before_the_live_lookup_prevents_it() {
        let fake = Fake {
            permitted_checks: Some(1),
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1"))];
        let stats = resolve_replies(&mut views, &fake, budget(5, 1000)).await;
        assert_eq!(statuses(&views), ["unknown"]);
        assert!(fake.fetched.lock().unwrap().is_empty());
        assert_eq!(stats.live_attempted, 0);
    }

    #[tokio::test]
    async fn live_targets_stay_attached_when_saving_them_fails_or_outlasts_the_budget() {
        let failing = Fake {
            remember_fails: true,
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1"))];
        let stats = resolve_replies(&mut views, &failing, budget(5, 1000)).await;
        assert_eq!(statuses(&views), ["resolved"]);
        assert_eq!(
            views[0]
                .reply_to
                .as_ref()
                .unwrap()
                .referenced
                .as_ref()
                .unwrap()
                .id,
            "1"
        );
        assert_eq!(stats.live_resolved, 1);
        assert_eq!(stats.cache_writes_failed, 1);

        let slow_save = Fake {
            remember_delay: Duration::from_millis(500),
            ..Fake::default()
        };
        let mut views = vec![view("10", Some("1")), view("11", Some("2"))];
        let started = Instant::now();
        let stats = resolve_replies(&mut views, &slow_save, budget(5, 100)).await;
        assert!(started.elapsed() < Duration::from_millis(400));
        assert_eq!(statuses(&views), ["resolved", BUDGET_EXHAUSTED]);
        assert_eq!(
            views[0]
                .reply_to
                .as_ref()
                .unwrap()
                .referenced
                .as_ref()
                .unwrap()
                .id,
            "1"
        );
        assert_eq!(stats.live_attempted, 1);
        assert_eq!(stats.live_resolved, 1);
        assert_eq!(stats.cache_writes_failed, 1);
        assert_eq!(stats.budget_exhausted, 1);

        let saved = Fake::default();
        let mut views = vec![view("10", Some("1"))];
        let stats = resolve_replies(&mut views, &saved, budget(5, 1000)).await;
        assert_eq!(stats.cache_writes_failed, 0);
        assert_eq!(*saved.remembered.lock().unwrap(), ["1"]);
    }
}
