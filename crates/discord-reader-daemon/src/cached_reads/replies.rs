//! Reply previews resolved from the cache first and from Discord within a shared budget.

use std::time::Duration;

use discord_api::types::MessageView;
use tokio::time::Instant;

/// Status of a reply whose live lookup was skipped because the call's budget ran out.
pub(crate) const BUDGET_EXHAUSTED: &str = "resolution_budget_exhausted";

/// Where reply targets can be read from.
#[async_trait::async_trait]
pub(crate) trait ReplyTargets: Send + Sync {
    /// Whether the referenced channel may be read at all (decided without network access).
    async fn permitted(&self, channel_id: &str) -> bool;
    /// A cached, fully described message of exactly this channel.
    async fn cached(&self, channel_id: &str, message_id: &str) -> Option<MessageView>;
    /// Live lookup; failures carry the `reply_to.status` to report.
    async fn fetch(&self, channel_id: &str, message_id: &str) -> Result<MessageView, String>;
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
    pub(crate) live: usize,
    pub(crate) budget_exhausted: usize,
}

/// Resolve unknown reply previews: cache first, then live lookups within `budget`.
pub(crate) async fn resolve_replies(
    views: &mut [MessageView],
    targets: &dyn ReplyTargets,
    budget: ReplyBudget,
) -> ReplyStats {
    resolve(views, targets, Some(budget)).await
}

/// Resolve unknown reply previews from the cache only, leaving the rest untouched.
pub(crate) async fn resolve_replies_from_cache(
    views: &mut [MessageView],
    targets: &dyn ReplyTargets,
) -> ReplyStats {
    resolve(views, targets, None).await
}

async fn resolve(
    views: &mut [MessageView],
    targets: &dyn ReplyTargets,
    budget: Option<ReplyBudget>,
) -> ReplyStats {
    let deadline = budget.map(|budget| Instant::now() + budget.wall_clock);
    let mut stats = ReplyStats::default();
    let mut lookups = 0;
    for view in views.iter_mut() {
        let own_channel = view.channel_id.clone();
        let Some(reply) = view.reply_to.as_mut() else {
            continue;
        };
        if reply.status != "unknown" || reply.referenced.is_some() {
            continue;
        }
        let channel = reply.channel_id.clone().unwrap_or(own_channel);
        if !targets.permitted(&channel).await {
            continue;
        }
        if let Some(target) = targets.cached(&channel, &reply.message_id).await {
            reply.status = "resolved".into();
            reply.referenced = Some(Box::new(target));
            stats.from_cache += 1;
            continue;
        }
        let (Some(budget), Some(deadline)) = (budget, deadline) else {
            continue;
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if lookups >= budget.max_lookups || remaining.is_zero() {
            reply.status = BUDGET_EXHAUSTED.into();
            stats.budget_exhausted += 1;
            continue;
        }
        lookups += 1;
        match tokio::time::timeout(remaining, targets.fetch(&channel, &reply.message_id)).await {
            Ok(Ok(target)) => {
                reply.status = "resolved".into();
                reply.referenced = Some(Box::new(target));
                stats.live += 1;
            }
            Ok(Err(status)) => reply.status = status,
            Err(_) => {
                reply.status = BUDGET_EXHAUSTED.into();
                stats.budget_exhausted += 1;
            }
        }
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::types::{AuthorView, MessageRefView};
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

    #[derive(Default)]
    struct Fake {
        cached: HashMap<String, MessageView>,
        withheld: bool,
        fetch_delay: Duration,
        fetched: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl ReplyTargets for Fake {
        async fn permitted(&self, _channel_id: &str) -> bool {
            !self.withheld
        }
        async fn cached(&self, _channel_id: &str, message_id: &str) -> Option<MessageView> {
            self.cached.get(message_id).cloned()
        }
        async fn fetch(&self, _channel_id: &str, message_id: &str) -> Result<MessageView, String> {
            self.fetched.lock().unwrap().push(message_id.into());
            tokio::time::sleep(self.fetch_delay).await;
            if message_id == "missing" {
                return Err("not_observed".into());
            }
            Ok(view(message_id, None))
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
        assert_eq!(stats.live, 1);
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
        let stats = resolve_replies_from_cache(&mut views, &fake).await;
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
}
