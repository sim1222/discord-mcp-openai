//! Cached answers for interactive reads while Discord is transiently
//! unavailable or has rejected the credential.
//!
//! A live read runs under a wall-clock deadline. Transient failures (rate
//! limits, transport errors, retryable Discord statuses, deadline overruns)
//! and a rejected credential become a [`Fallback`] so the caller can answer
//! from the cache, clearly marked as stale. Every other failure is returned
//! unchanged.

mod replies;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use discord_api::account_observation::AccountObservation;
use discord_api::types::{DmView, MessageView};
use discord_store::sqlite::cached_reads::DmListSnapshot;
use discord_store::sqlite::CoverageRange;
use discord_store::{Store, StoreError};
use serde_json::{json, Value};

use crate::cache_task::{self, INTERACTIVE_BUDGET};
use crate::rpc::RpcError;

pub(crate) use replies::{resolve_replies, resolve_replies_from_cache, ReplyBudget, ReplyTargets};

/// Safety net around the live part of one interactive read.
pub(crate) const LIVE_READ_DEADLINE: Duration = Duration::from_secs(24);

/// Live reply lookups of one call share this budget after the main read.
pub(crate) const REPLY_BUDGET: ReplyBudget = ReplyBudget {
    max_lookups: 5,
    wall_clock: Duration::from_secs(5),
};

/// Bound on resolving the account identity after a successful live read.
pub(crate) const IDENTITY_DEADLINE: Duration = Duration::from_secs(5);

/// Why a live read is answered from the cache, with the error it replaces.
#[derive(Debug)]
pub(crate) struct Fallback {
    reason: String,
    retry_after_ms: Option<u64>,
    action: Option<String>,
    error: RpcError,
}

impl Fallback {
    /// Classify a live failure. Transient failures and a rejected credential
    /// fall back; other errors are handed back unchanged.
    pub(crate) fn from_error(error: RpcError) -> Result<Self, RpcError> {
        let detail = error.data.as_ref().map(|data| &data["error"]);
        let cacheable = detail.is_some_and(|detail| {
            let transient = detail["retryable"] == true
                && matches!(
                    detail["error_source"].as_str(),
                    Some("discord" | "transport" | "rate_limit")
                );
            transient || detail["code"] == "credential_rejected"
        });
        if !cacheable {
            return Err(error);
        }
        let detail = detail.expect("cacheable errors carry details");
        Ok(Self {
            reason: detail["code"].as_str().unwrap_or("transient").to_owned(),
            retry_after_ms: detail["retry_after_ms"].as_u64(),
            action: detail["action"].as_str().map(str::to_owned),
            error,
        })
    }

    fn deadline_exceeded(deadline: Duration) -> Self {
        Self {
            reason: "live_deadline_exceeded".into(),
            retry_after_ms: None,
            action: None,
            error: RpcError::structured(
                -32005,
                json!({"error":{
                    "error_source":"daemon", "code":"INTERACTIVE_READ_TIMEOUT", "retryable":true,
                    "deadline_ms": deadline.as_millis() as u64,
                    "message":"Discord did not answer within the interactive deadline and no cached answer exists"
                }}),
            ),
        }
    }

    /// The live error, returned when the cache cannot answer either.
    pub(crate) fn into_error(self) -> RpcError {
        self.error
    }

    /// Mark `response` as a stale cached answer and record that a fallback was served.
    pub(crate) fn mark(&self, method: &str, response: &mut Value, rows: usize) {
        response["source"] = json!("cache");
        response["stale"] = json!(true);
        response["complete"] = json!(false);
        response["fallback_reason"] = json!(self.reason);
        if let Some(retry_after_ms) = self.retry_after_ms {
            response["retry_after_ms"] = json!(retry_after_ms);
        }
        if let Some(action) = &self.action {
            response["action"] = json!(action);
        }
        tracing::info!(
            method,
            fallback_reason = %self.reason,
            rows,
            "served cached fallback for interactive read"
        );
    }
}

/// Result of the live part of an interactive read.
pub(crate) enum LiveRead<T> {
    Fresh(T),
    Unavailable(Fallback),
}

/// Run `live` under `deadline`, turning transient failures into a [`Fallback`].
pub(crate) async fn live_read<T>(
    deadline: Duration,
    live: impl Future<Output = Result<T, RpcError>>,
) -> Result<LiveRead<T>, RpcError> {
    match tokio::time::timeout(deadline, live).await {
        Ok(Ok(value)) => Ok(LiveRead::Fresh(value)),
        Ok(Err(error)) => Fallback::from_error(error).map(LiveRead::Unavailable),
        Err(_) => Ok(LiveRead::Unavailable(Fallback::deadline_exceeded(deadline))),
    }
}

/// The message-id window a page read asked for.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PageWindow<'a> {
    Newest,
    Before(&'a str),
    After(&'a str),
}

/// Cached rows standing in for one live page, newest first.
pub(crate) struct CachedPage {
    pub(crate) views: Vec<MessageView>,
    cached_at: Option<String>,
    coverage: Vec<CoverageRange>,
}

/// Cached messages of `window`, or `None` when the cache knows nothing about the channel.
///
/// Runs off the async runtime within the interactive cache budget.
pub(crate) async fn cached_page(
    store: &Arc<Store>,
    channel_id: &str,
    window: PageWindow<'_>,
    limit: u32,
) -> Result<Option<CachedPage>, StoreError> {
    let channel = channel_id.to_owned();
    let cursor = match window {
        PageWindow::Newest => None,
        PageWindow::Before(id) | PageWindow::After(id) => Some(id.to_owned()),
    };
    let forward = matches!(window, PageWindow::After(_));
    cache_task::run(store, INTERACTIVE_BUDGET, move |store| {
        let window = match (cursor.as_deref(), forward) {
            (None, _) => PageWindow::Newest,
            (Some(id), false) => PageWindow::Before(id),
            (Some(id), true) => PageWindow::After(id),
        };
        read_page(store, &channel, window, limit)
    })
    .await
}

fn read_page(
    store: &Store,
    channel_id: &str,
    window: PageWindow<'_>,
    limit: u32,
) -> Result<Option<CachedPage>, StoreError> {
    let limit = limit.clamp(1, 100);
    let mut rows = match window {
        PageWindow::Newest => store.channel_messages(channel_id, limit, None, None)?,
        PageWindow::Before(before) => {
            store.channel_messages(channel_id, limit, Some(before), None)?
        }
        PageWindow::After(after) => store.channel_messages_after(channel_id, after, limit)?,
    };
    if matches!(window, PageWindow::After(_)) {
        rows.reverse();
    }
    let coverage = store.coverage(channel_id)?;
    if rows.is_empty() && coverage.is_empty() {
        return Ok(None);
    }
    let cached_at = rows.iter().filter_map(|row| row.fetched_at.clone()).min();
    Ok(Some(CachedPage {
        views: rows.iter().map(|row| row.to_view()).collect(),
        cached_at,
        coverage,
    }))
}

impl CachedPage {
    /// Render the page in the live response shape of the method that asked for `window`.
    pub(crate) fn into_response(
        self,
        channel_id: &str,
        window: PageWindow<'_>,
        limit: u32,
    ) -> Value {
        let rows = self.views.len();
        let mut response = json!({
            "channel_id": channel_id,
            "messages": self.views,
            "cached_at": self.cached_at,
            "coverage": coverage_json(&self.coverage),
        });
        if let PageWindow::After(after) = window {
            // The live cursor must not advance over ids Discord never confirmed;
            // cache browsing continues through the separate `cache_*` fields.
            let newest = response["messages"][0]["id"].clone();
            let oldest = response["messages"][rows.saturating_sub(1)]["id"].clone();
            response["next_after_message_id"] = json!(after);
            response["has_more"] = json!(false);
            response["cache_next_after_message_id"] = if newest.is_null() {
                json!(after)
            } else {
                newest.clone()
            };
            response["cache_has_more"] = json!(rows == limit.clamp(1, 100) as usize);
            response["covered_from"] = oldest;
            response["covered_to"] = newest;
        }
        response
    }
}

/// Confirmed coverage ranges of a channel and the unproven gaps between them.
pub(crate) fn coverage_json(ranges: &[CoverageRange]) -> Value {
    let gaps: Vec<Value> = ranges
        .windows(2)
        .map(
            |pair| json!({"after_message_id": pair[0].to_id, "before_message_id": pair[1].from_id}),
        )
        .collect();
    json!({"ranges": ranges, "has_gaps": !gaps.is_empty(), "gaps": gaps, "complete": false})
}

/// A cached message with its time of retrieval and, when `context` asks for
/// `(before, after)` neighbours, the cached conversation around it.
pub(crate) type CachedLookup = (
    (MessageView, Option<String>),
    Option<(Vec<MessageView>, Vec<MessageView>)>,
);

/// A cached message of exactly `channel_id` plus the requested context, or
/// `None` when it is not cached; runs within the interactive cache budget.
pub(crate) async fn cached_lookup(
    store: &Arc<Store>,
    channel_id: &str,
    message_id: &str,
    context: Option<(u32, u32)>,
) -> Result<Option<CachedLookup>, StoreError> {
    let (channel, message) = (channel_id.to_owned(), message_id.to_owned());
    cache_task::run(store, INTERACTIVE_BUDGET, move |store| {
        let Some(found) = cached_message(store, &channel, &message)? else {
            return Ok(None);
        };
        let around = context
            .map(|(before, after)| cached_context(store, &channel, &message, before, after))
            .transpose()?;
        Ok(Some((found, around)))
    })
    .await
}

/// A cached message of exactly `channel_id`, with the time it was fetched.
fn cached_message(
    store: &Store,
    channel_id: &str,
    message_id: &str,
) -> Result<Option<(MessageView, Option<String>)>, StoreError> {
    Ok(store
        .get_message(message_id)?
        .filter(|row| row.channel_id == channel_id)
        .map(|row| (row.to_view(), row.fetched_at.clone())))
}

/// Cached conversation around a cached message, both sides oldest first.
fn cached_context(
    store: &Store,
    channel_id: &str,
    message_id: &str,
    before: u32,
    after: u32,
) -> Result<(Vec<MessageView>, Vec<MessageView>), StoreError> {
    let mut older = if before == 0 {
        Vec::new()
    } else {
        store.channel_messages(channel_id, before, Some(message_id), None)?
    };
    older.reverse();
    let newer = if after == 0 {
        Vec::new()
    } else {
        store.channel_messages_after(channel_id, message_id, after)?
    };
    let views = |rows: Vec<discord_store::MessageRow>| rows.iter().map(|r| r.to_view()).collect();
    Ok((views(older), views(newer)))
}

/// DM list answered from what the cache last observed for one account.
pub(crate) struct CachedDms {
    dms: Vec<DmView>,
    cache_state: &'static str,
    cached_at: Option<String>,
    participants_known: bool,
    /// Whether an account observation made after the retained list holds a
    /// DM the list lacks.
    outdated_by_observation: bool,
}

/// The last complete `list_dms` answer, else the Gateway READY private channels;
/// runs within the interactive cache budget.
pub(crate) async fn cached_dms(store: &Arc<Store>, user: &str) -> Result<CachedDms, StoreError> {
    let user = user.to_owned();
    cache_task::run(store, INTERACTIVE_BUDGET, move |store| {
        read_dms(store, &user)
    })
    .await
}

fn read_dms(store: &Store, user: &str) -> Result<CachedDms, StoreError> {
    let observation = store.load_account_observation(user)?;
    if let Some(snapshot) = store.dm_list_snapshot(user)? {
        let outdated_by_observation = observation
            .as_ref()
            .is_some_and(|observation| observes_unlisted_dms(observation, &snapshot));
        let mut dms = snapshot.dms;
        for dm in &mut dms {
            newer_last_message_id(store, dm)?;
        }
        return Ok(CachedDms {
            dms,
            cache_state: "list_dms_snapshot",
            cached_at: Some(snapshot.observed_at),
            participants_known: true,
            outdated_by_observation,
        });
    }
    let Some(observation) = observation else {
        return Ok(CachedDms {
            dms: Vec::new(),
            cache_state: "never_observed",
            cached_at: None,
            participants_known: false,
            outdated_by_observation: false,
        });
    };
    Ok(CachedDms {
        dms: observation
            .channels
            .iter()
            .filter(|channel| matches!(channel.kind, 1 | 3))
            .map(DmView::from)
            .collect(),
        cache_state: "gateway_observation",
        cached_at: Some(observation.observed_at),
        participants_known: false,
        outdated_by_observation: false,
    })
}

/// Whether `observation`, made after `listed` was, holds a DM or group DM
/// the list lacks. One made earlier proves nothing: the DM may have been
/// closed since.
fn observes_unlisted_dms(observation: &AccountObservation, listed: &DmListSnapshot) -> bool {
    let at = |text: &str| chrono::DateTime::parse_from_rfc3339(text).ok();
    let (Some(observed), Some(listed_at)) = (at(&observation.observed_at), at(&listed.observed_at))
    else {
        return false;
    };
    observed > listed_at
        && observation.channels.iter().any(|channel| {
            matches!(channel.kind, 1 | 3)
                && !listed.dms.iter().any(|dm| dm.channel_id == channel.id)
        })
}

/// Take a newer `last_message_id` from the channel cache, which a Gateway
/// READY or a later read may have updated since the DM list was observed.
fn newer_last_message_id(store: &Store, dm: &mut DmView) -> Result<(), StoreError> {
    let cached = store
        .cached_channel(&dm.channel_id)?
        .and_then(|channel| channel.last_message_id);
    let id = |value: &Option<String>| value.as_deref().and_then(|id| id.parse::<u64>().ok());
    if id(&cached) > id(&dm.last_message_id) {
        dm.last_message_id = cached;
    }
    Ok(())
}

impl CachedDms {
    pub(crate) fn len(&self) -> usize {
        self.dms.len()
    }

    /// When the retained `list_dms` answer was observed, while no later
    /// observation holds a DM it lacks; `None` when the answer comes from
    /// anything else or is known to be outdated.
    pub(crate) fn complete_list_observed_at(&self) -> Option<&str> {
        if self.cache_state == "list_dms_snapshot" && !self.outdated_by_observation {
            self.cached_at.as_deref()
        } else {
            None
        }
    }

    /// Render in the live `list_dms` shape plus cache provenance.
    pub(crate) fn into_response(self) -> Value {
        json!({
            "dms": self.dms,
            "cache_state": self.cache_state,
            "cached_at": self.cached_at,
            "participants_known": self.participants_known,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api_failure(source: &str, code: &str, retryable: bool) -> RpcError {
        RpcError::structured(
            -32000,
            json!({"error":{"error_source":source,"code":code,"retryable":retryable,"retry_after_ms":1500}}),
        )
    }

    #[test]
    fn only_transient_discord_failures_fall_back() {
        for (source, code) in [
            ("rate_limit", "rate_limited"),
            ("transport", "transport"),
            ("discord", "discord_error"),
            ("discord", "credential_superseded"),
        ] {
            let fallback = Fallback::from_error(api_failure(source, code, true)).unwrap();
            assert_eq!(fallback.reason, code);
            assert_eq!(fallback.retry_after_ms, Some(1500));
        }
        for error in [
            api_failure("discord", "forbidden", false),
            api_failure("discord", "not_found", false),
            api_failure("cache", "CACHE_BUSY", true),
            api_failure("orchestration", "SYNC_JOB_RUNNING", true),
            api_failure("orchestration", "ACQUISITION_WITHHELD", false),
            RpcError::invalid_params("bad id"),
        ] {
            assert!(Fallback::from_error(error).is_err());
        }
    }

    #[tokio::test]
    async fn deadline_overrun_becomes_a_fallback() {
        let pending = std::future::pending::<Result<(), RpcError>>();
        let started = std::time::Instant::now();
        let outcome = live_read(Duration::from_millis(30), pending).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        let LiveRead::Unavailable(fallback) = outcome else {
            panic!("expected fallback");
        };
        assert_eq!(fallback.reason, "live_deadline_exceeded");
        let error = fallback.into_error();
        assert_eq!(
            error.data.unwrap()["error"]["code"],
            "INTERACTIVE_READ_TIMEOUT"
        );
    }

    #[test]
    fn rejected_credential_falls_back_and_carries_the_action() {
        let error = RpcError::structured(
            -32000,
            json!({"error":{"error_source":"discord","code":"credential_rejected","retryable":false,"http_status":null,"action":"replace the token"}}),
        );
        let fallback = Fallback::from_error(error).unwrap();
        let mut response = json!({"messages": []});
        fallback.mark("recent_messages", &mut response, 0);
        assert_eq!(response["fallback_reason"], "credential_rejected");
        assert_eq!(response["action"], "replace the token");
        assert!(response.get("retry_after_ms").is_none());
    }

    #[test]
    fn marked_responses_carry_stale_provenance() {
        let fallback =
            Fallback::from_error(api_failure("rate_limit", "rate_limited", true)).unwrap();
        let mut response = json!({"messages": []});
        fallback.mark("recent_messages", &mut response, 0);
        assert_eq!(response["source"], "cache");
        assert_eq!(response["stale"], true);
        assert_eq!(response["complete"], false);
        assert_eq!(response["fallback_reason"], "rate_limited");
        assert_eq!(response["retry_after_ms"], 1500);
    }

    #[tokio::test]
    async fn unknown_channels_have_no_cached_page() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        assert!(cached_page(&store, "200", PageWindow::Newest, 50)
            .await
            .unwrap()
            .is_none());
    }
}
