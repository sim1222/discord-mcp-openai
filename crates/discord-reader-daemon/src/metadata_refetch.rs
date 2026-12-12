//! Refresh retained metadata without inferring historical coverage.

use std::collections::HashMap;

use discord_api::types::Message;
use discord_store::{Store, StoreError};
use serde::Serialize;
use serde_json::{json, Value};

use crate::cancellation::CancelSignal;
use crate::job_cache::JobCache;
use crate::message_lookup::MessageLookup;

/// Retained rows read per bounded cache query while scanning a channel.
const CHUNK_ROWS: u32 = 200;

/// Retained messages awaiting authentic metadata, read one bounded chunk at a time.
#[async_trait::async_trait]
pub(crate) trait RefetchCache: Send + Sync {
    async fn withheld(&self, _channel: &str) -> Result<bool, StoreError> {
        Ok(false)
    }
    /// One chunk of retained rows strictly older than `before`, newest first.
    async fn chunk(&self, channel: &str, before: Option<&str>)
        -> Result<RetainedChunk, StoreError>;
    async fn save(&self, message: &Message) -> Result<(), StoreError>;
}

/// Rows of one chunk that still require refetch, and where the next chunk starts.
#[derive(Debug, Clone, Default)]
pub(crate) struct RetainedChunk {
    /// Pending message IDs, newest first.
    pub(crate) pending: Vec<String>,
    /// Exclusive cursor of the next chunk; `None` once the channel is exhausted.
    pub(crate) next_before: Option<String>,
}

/// Receives snapshots of a bounded metadata refresh.
pub(crate) trait RefetchProgress: Send + Sync {
    fn record(&self, report: &RefetchReport);
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct RefetchReport {
    pub(crate) scope: &'static str,
    pub(crate) status: &'static str,
    pub(crate) channels_total: usize,
    pub(crate) channels_done: usize,
    pub(crate) attempted: u64,
    pub(crate) refetched: u64,
    pub(crate) remaining: Option<u64>,
    pub(crate) remaining_channels: Vec<Value>,
    pub(crate) next_refetch_before: HashMap<String, String>,
    pub(crate) failures: Vec<Value>,
    /// Why the whole run stopped, when no single row is to blame (a rejected
    /// credential). Row failures stay in `failures`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<Value>,
    /// Why the run paused before its bound: the bridge's request budget
    /// refused a lookup, which was never sent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) pause_reason: Option<Value>,
}

pub(crate) struct SqliteRefetchCache {
    cache: JobCache,
    execution_policy: Option<Option<String>>,
}

impl SqliteRefetchCache {
    #[cfg(test)]
    pub(crate) fn new(cache: JobCache) -> Self {
        Self {
            cache,
            execution_policy: None,
        }
    }

    pub(crate) fn with_execution_policy(cache: JobCache, user: Option<String>) -> Self {
        Self {
            cache,
            execution_policy: Some(user),
        }
    }
}

#[async_trait::async_trait]
impl RefetchCache for SqliteRefetchCache {
    async fn withheld(&self, channel: &str) -> Result<bool, StoreError> {
        let Some(user) = self.execution_policy.clone() else {
            return Ok(false);
        };
        let channel = channel.to_owned();
        self.cache
            .read(move |store| match user {
                None => store.has_execution_restrictions(),
                Some(user) => Ok(store.target_sync_withheld(&user, &channel)?
                    || (store.has_execution_restrictions()?
                        && !store.target_execution_scope_known(&user, &channel)?)),
            })
            .await
    }

    async fn chunk(
        &self,
        channel: &str,
        before: Option<&str>,
    ) -> Result<RetainedChunk, StoreError> {
        let (channel, before) = (channel.to_owned(), before.map(str::to_owned));
        self.cache
            .read(move |store| retained_chunk(store, &channel, before.as_deref()))
            .await
    }

    async fn save(&self, message: &Message) -> Result<(), StoreError> {
        let message = message.clone();
        self.cache
            .write(move |store| store.insert_message(&message))
            .await
    }
}

fn retained_chunk(
    store: &Store,
    channel: &str,
    before: Option<&str>,
) -> Result<RetainedChunk, StoreError> {
    let rows = store.channel_messages(channel, CHUNK_ROWS, before, None)?;
    let next_before = if rows.len() < CHUNK_ROWS as usize {
        None
    } else {
        rows.last().map(|row| row.id.clone())
    };
    let pending = rows
        .into_iter()
        .filter(|row| row.known_view().is_none())
        .map(|row| row.id)
        .collect();
    Ok(RetainedChunk {
        pending,
        next_before,
    })
}

/// The newest pending row older than `before`; `None` when exhausted or cancelled.
async fn next_pending(
    cache: &dyn RefetchCache,
    channel: &str,
    before: Option<&str>,
    cancel: &CancelSignal,
) -> Result<Option<String>, StoreError> {
    let mut cursor = before.map(str::to_owned);
    while !cancel.is_cancelled() {
        let chunk = cache.chunk(channel, cursor.as_deref()).await?;
        if let Some(id) = chunk.pending.into_iter().next() {
            return Ok(Some(id));
        }
        match chunk.next_before {
            Some(next) => cursor = Some(next),
            None => return Ok(None),
        }
    }
    Ok(None)
}

/// Rows of `channel` still requiring refetch; `None` when cancelled mid-count.
async fn count_remaining(
    cache: &dyn RefetchCache,
    channel: &str,
    cancel: &CancelSignal,
) -> Result<Option<u64>, StoreError> {
    let mut cursor = None;
    let mut count = 0;
    while !cancel.is_cancelled() {
        let chunk = cache.chunk(channel, cursor.as_deref()).await?;
        count += chunk.pending.len() as u64;
        match chunk.next_before {
            Some(next) => cursor = Some(next),
            None => return Ok(Some(count)),
        }
    }
    Ok(None)
}

fn cache_failure(channel: &str, error: &StoreError) -> Value {
    json!({"channel_id": channel, "error": {
        "error_source": "cache", "code": error.code(), "message": error.to_string(),
        "operation": "metadata_refetch", "retryable": error.retryable()
    }})
}

/// Whether policy still lets the job read `channel`; a denial or failed policy
/// read is recorded in `report` and must stop the channel before any request.
async fn execution_allowed(
    cache: &dyn RefetchCache,
    channel: &str,
    report: &mut RefetchReport,
) -> Result<bool, StoreError> {
    match cache.withheld(channel).await {
        Ok(false) => Ok(true),
        Ok(true) => {
            report.failures.push(json!({"channel_id":channel,"error":{"code":"execution_withheld","layer":"orchestration_approval","retryable":false,"http_status":null,"discord_code":null}}));
            Ok(false)
        }
        Err(error) => {
            report.failures.push(cache_failure(channel, &error));
            Err(error)
        }
    }
}

/// Attempts each selected pending row once; refreshed rows persist as the resume state.
///
/// Policy is checked before scanning a channel and again right before every lookup.
/// Cancellation is checked before every attempt and every cache chunk and races the
/// in-flight lookup; a cancelled run reports `cancelled` with its continuation cursors
/// and skips the remaining-row count. A retryable cache failure (busy cache, expired
/// budget) pauses the run; any other cache failure fails it. A row whose save fails
/// keeps its cursor, so resuming retries it.
pub(crate) async fn run_refetch(
    cache: &dyn RefetchCache,
    lookup: &dyn MessageLookup,
    progress: &dyn RefetchProgress,
    channels: &[String],
    max_messages: u32,
    refetch_before: &HashMap<String, String>,
    cancel: &CancelSignal,
) -> RefetchReport {
    let mut report = RefetchReport {
        scope: "refetch",
        status: "running",
        channels_total: channels.len(),
        channels_done: 0,
        attempted: 0,
        refetched: 0,
        remaining: None,
        remaining_channels: Vec::new(),
        next_refetch_before: refetch_before.clone(),
        failures: Vec::new(),
        error: None,
        pause_reason: None,
    };
    progress.record(&report);
    let mut cache_failed: Option<StoreError> = None;
    for channel in channels {
        let failures_before = report.failures.len();
        let mut channel_exhausted = false;
        let mut before = refetch_before.get(channel).cloned();
        while report.attempted < u64::from(max_messages) {
            if cancel.is_cancelled() {
                break;
            }
            match execution_allowed(cache, channel, &mut report).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    cache_failed = Some(error);
                    break;
                }
            }
            let pending = match next_pending(cache, channel, before.as_deref(), cancel).await {
                Ok(pending) => pending,
                Err(error) => {
                    report.failures.push(cache_failure(channel, &error));
                    cache_failed = Some(error);
                    break;
                }
            };
            if cancel.is_cancelled() {
                break;
            }
            let Some(id) = pending else {
                channel_exhausted = true;
                break;
            };
            // Finding the row may have awaited several chunks; the policy may have changed since.
            match execution_allowed(cache, channel, &mut report).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    cache_failed = Some(error);
                    break;
                }
            }
            let Some(outcome) = cancel.run(lookup.lookup(channel, &id)).await else {
                break;
            };
            // Never sent: the row keeps its cursor and the run waits for the budget.
            if let Err(error) = &outcome {
                if error.is_bridge_rate_limited() {
                    report.pause_reason = Some(error.error_payload());
                    break;
                }
            }
            report.attempted += 1;
            match outcome {
                Ok(located) => match cache.save(&located.message).await {
                    Ok(()) => report.refetched += 1,
                    Err(error) => {
                        report.failures.push(cache_failure(channel, &error));
                        cache_failed = Some(error);
                        break;
                    }
                },
                // The row keeps its cursor: the credential, not the row, failed.
                Err(error) if error.is_credential_rejected() => {
                    report.error = Some(error.error_payload());
                    break;
                }
                Err(error) => {
                    report.failures.push(json!({"channel_id": channel, "message_id": id, "error": error.error_payload()}));
                }
            }
            before = Some(id.clone());
            report.next_refetch_before.insert(channel.clone(), id);
            progress.record(&report);
        }
        if channel_exhausted && report.failures.len() == failures_before {
            report.channels_done += 1;
        }
        if cache_failed.is_some()
            || cancel.is_cancelled()
            || report.error.is_some()
            || report.pause_reason.is_some()
        {
            break;
        }
    }
    if report.error.is_some() {
        report.status = "failed";
        progress.record(&report);
        return report;
    }
    if cancel.is_cancelled() && cache_failed.is_none() {
        report.status = "cancelled";
        progress.record(&report);
        return report;
    }
    let mut remaining = 0;
    if cache_failed.is_none() {
        for channel in channels {
            match count_remaining(cache, channel, cancel).await {
                Ok(Some(count)) => {
                    remaining += count;
                    report
                        .remaining_channels
                        .push(json!({"channel_id": channel, "messages_requiring_refetch": count}));
                }
                Ok(None) => {
                    report.remaining_channels.clear();
                    report.status = "cancelled";
                    progress.record(&report);
                    return report;
                }
                Err(error) => {
                    report.failures.push(cache_failure(channel, &error));
                    cache_failed = Some(error);
                    break;
                }
            }
        }
    }
    if cache_failed.is_none() {
        report.remaining = Some(remaining);
        report.channels_done = report
            .remaining_channels
            .iter()
            .filter(|entry| {
                entry["messages_requiring_refetch"] == 0
                    && !report
                        .failures
                        .iter()
                        .any(|failure| failure["channel_id"] == entry["channel_id"])
            })
            .count();
    }
    report.status = match &cache_failed {
        Some(error) if error.retryable() => "paused",
        Some(_) => "failed",
        None if report.pause_reason.is_some() => "paused",
        None if remaining > 0 && report.attempted >= u64::from(max_messages) => "paused",
        None if !report.failures.is_empty() || remaining > 0 => "done_with_gaps",
        None => "done",
    };
    progress.record(&report);
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cancellation::CancelSignal;
    use crate::message_lookup::{LocatedMessage, LookupError};
    use async_trait::async_trait;
    use std::sync::{Arc, Mutex};

    fn message(id: &str) -> Message {
        serde_json::from_value(serde_json::json!({
            "id": id, "channel_id": "200", "content": "retained",
            "timestamp": "2026-10-07T08:30:00Z", "author": {"id": "7"},
            "mentions": [{"id": "8"}]
        }))
        .unwrap()
    }

    struct Lookup;

    #[async_trait]
    impl MessageLookup for Lookup {
        async fn lookup(
            &self,
            channel_id: &str,
            message_id: &str,
        ) -> Result<LocatedMessage, LookupError> {
            assert_eq!(channel_id, "200");
            Ok(LocatedMessage {
                message: message(message_id),
                raw: serde_json::json!({}),
                operation: "refetch_test".into(),
            })
        }
    }

    #[derive(Default)]
    struct Progress(Mutex<Vec<RefetchReport>>);

    impl RefetchProgress for Progress {
        fn record(&self, report: &RefetchReport) {
            self.0.lock().unwrap().push(report.clone());
        }
    }

    fn legacy_store(path: &std::path::Path) -> Arc<Store> {
        let connection = rusqlite::Connection::open(path).unwrap();
        connection.execute_batch("CREATE TABLE channels (id TEXT PRIMARY KEY, guild_id TEXT, name TEXT, kind INTEGER NOT NULL, parent_id TEXT, topic TEXT);").unwrap();
        connection.execute_batch("CREATE TABLE messages (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL, guild_id TEXT, author_id TEXT, timestamp TEXT NOT NULL, edited_timestamp TEXT, content TEXT NOT NULL); INSERT INTO messages VALUES ('10','200',NULL,'7','2026-10-07T08:30:00Z',NULL,'retained'),('20','200',NULL,'7','2026-10-07T08:30:00Z',NULL,'retained');").unwrap();
        drop(connection);
        Arc::new(Store::open(path).unwrap())
    }

    #[tokio::test]
    async fn policy_inserted_during_refetch_stops_before_next_attempt_or_boundary() {
        struct RestrictingLookup {
            store: Arc<Store>,
            calls: std::sync::atomic::AtomicUsize,
        }
        #[async_trait]
        impl MessageLookup for RestrictingLookup {
            async fn lookup(&self, _: &str, id: &str) -> Result<LocatedMessage, LookupError> {
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.store
                    .persist_account_exclusions(
                        "9",
                        &[],
                        &["200".into()],
                        &discord_store::sqlite::now_iso(),
                    )
                    .unwrap();
                Ok(LocatedMessage {
                    message: message(id),
                    raw: json!({}),
                    operation: "test".into(),
                })
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let store = legacy_store(&dir.path().join("test.sqlite"));
        let lookup = RestrictingLookup {
            store: Arc::clone(&store),
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let cache = SqliteRefetchCache::with_execution_policy(JobCache::new(store), None);
        let report = run_refetch(
            &cache,
            &lookup,
            &Progress::default(),
            &["200".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(lookup.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(report.attempted, 1);
        assert_eq!(report.next_refetch_before["200"], "20");
        assert_eq!(report.failures[0]["error"]["code"], "execution_withheld");
    }

    #[tokio::test]
    async fn rejected_credential_stops_refetch_and_keeps_the_row_cursor() {
        struct RejectedLookup(std::sync::atomic::AtomicUsize);
        #[async_trait]
        impl MessageLookup for RejectedLookup {
            async fn lookup(&self, _: &str, _: &str) -> Result<LocatedMessage, LookupError> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Err(LookupError::Api(Box::new(
                    discord_api::ApiError::credential_rejected(
                        discord_api::CredentialRejection {
                            at: "2026-12-11T00:00:00.000Z".into(),
                            via: discord_api::RejectionEvidence::Gateway { close_code: 4004 },
                        },
                        None,
                    ),
                )))
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let store = legacy_store(&dir.path().join("test.sqlite"));
        let lookup = RejectedLookup(std::sync::atomic::AtomicUsize::new(0));
        let cache = SqliteRefetchCache::with_execution_policy(JobCache::new(store), None);
        let report = run_refetch(
            &cache,
            &lookup,
            &Progress::default(),
            &["200".into(), "300".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(lookup.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(report.status, "failed");
        assert!(report.failures.is_empty(), "a row was blamed");
        let error = report.error.as_ref().unwrap();
        assert_eq!(error["code"], "credential_rejected");
        assert_eq!(error["action"], crate::credential::ACTION);
        assert!(report.next_refetch_before.is_empty());
        let ordinary = serde_json::to_value(RefetchReport {
            error: None,
            ..report
        })
        .unwrap();
        assert!(ordinary.get("error").is_none(), "{ordinary}");
    }

    #[tokio::test]
    async fn a_lookup_the_bridge_budget_refuses_pauses_refetch_and_blames_no_row() {
        struct RefusedLookup(std::sync::atomic::AtomicUsize);
        #[async_trait]
        impl MessageLookup for RefusedLookup {
            async fn lookup(&self, _: &str, _: &str) -> Result<LocatedMessage, LookupError> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Err(LookupError::Api(Box::new(
                    discord_api::ApiError::from_discord_error(
                        &discord_api::DiscordError::BridgeRateLimited {
                            retry_after: std::time::Duration::from_secs(90),
                        },
                        None,
                    ),
                )))
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let store = legacy_store(&dir.path().join("test.sqlite"));
        let lookup = RefusedLookup(std::sync::atomic::AtomicUsize::new(0));
        let cache = SqliteRefetchCache::with_execution_policy(JobCache::new(store), None);
        let report = run_refetch(
            &cache,
            &lookup,
            &Progress::default(),
            &["200".into(), "300".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(lookup.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(report.status, "paused");
        assert!(report.failures.is_empty(), "a row was blamed");
        assert_eq!(report.attempted, 0, "nothing was sent");
        assert!(report.next_refetch_before.is_empty());
        let reason = report.pause_reason.as_ref().unwrap();
        assert_eq!(reason["code"], "bridge_rate_limited");
        assert_eq!(reason["retry_after_ms"], 90_000);
    }

    /// Withholds or fails policy reads once the scan has moved past its first chunk.
    struct PolicyChangesDuringScan {
        chunks: std::sync::atomic::AtomicUsize,
        fail_read: bool,
    }

    #[async_trait]
    impl RefetchCache for PolicyChangesDuringScan {
        async fn withheld(&self, _: &str) -> Result<bool, StoreError> {
            if self.chunks.load(std::sync::atomic::Ordering::SeqCst) < 2 {
                Ok(false)
            } else if self.fail_read {
                Err(StoreError::Busy)
            } else {
                Ok(true)
            }
        }
        async fn chunk(&self, _: &str, before: Option<&str>) -> Result<RetainedChunk, StoreError> {
            self.chunks
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(match before {
                Some("100") => RetainedChunk {
                    pending: vec!["20".into()],
                    next_before: None,
                },
                _ => RetainedChunk {
                    pending: vec![],
                    next_before: Some("100".into()),
                },
            })
        }
        async fn save(&self, _: &Message) -> Result<(), StoreError> {
            unreachable!("no lookup may run")
        }
    }

    #[tokio::test]
    async fn policy_change_between_chunk_reads_prevents_the_lookup_and_keeps_the_cursor() {
        struct CountingLookup(std::sync::atomic::AtomicUsize);
        #[async_trait]
        impl MessageLookup for CountingLookup {
            async fn lookup(&self, channel: &str, id: &str) -> Result<LocatedMessage, LookupError> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Lookup.lookup(channel, id).await
            }
        }
        for (fail_read, code, status) in [
            (false, "execution_withheld", "done_with_gaps"),
            (true, "CACHE_BUSY", "paused"),
        ] {
            let cache = PolicyChangesDuringScan {
                chunks: std::sync::atomic::AtomicUsize::new(0),
                fail_read,
            };
            let lookup = CountingLookup(std::sync::atomic::AtomicUsize::new(0));
            let before = HashMap::from([("200".to_owned(), "500".to_owned())]);
            let report = run_refetch(
                &cache,
                &lookup,
                &Progress::default(),
                &["200".into()],
                10,
                &before,
                &CancelSignal::new(),
            )
            .await;
            assert_eq!(lookup.0.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(report.attempted, 0);
            assert_eq!(report.next_refetch_before["200"], "500");
            assert_eq!(report.failures[0]["error"]["code"], code);
            assert_eq!(report.status, status);
        }
    }

    #[tokio::test]
    async fn legacy_refetch_is_bounded_and_resumes_after_reopening_without_coverage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite3");
        let store = legacy_store(&path);
        let cache = SqliteRefetchCache::new(JobCache::new(Arc::clone(&store)));
        let report = run_refetch(
            &cache,
            &Lookup,
            &Progress::default(),
            &["200".into()],
            1,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(report.status, "paused");
        assert_eq!(report.attempted, 1);
        assert_eq!(report.refetched, 1);
        assert_eq!(report.remaining, Some(1));
        assert!(store
            .get_message("20")
            .unwrap()
            .unwrap()
            .known_view()
            .is_some());
        assert!(store.coverage("200").unwrap().is_empty());
        assert!(store.channel_sync("200").unwrap().is_none());
        drop(cache);
        drop(store);
        let store = Arc::new(Store::open(&path).unwrap());
        let cache = SqliteRefetchCache::new(JobCache::new(Arc::clone(&store)));
        let report = run_refetch(
            &cache,
            &Lookup,
            &Progress::default(),
            &["200".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(report.status, "done");
        assert_eq!(report.attempted, 1);
        assert_eq!(report.remaining, Some(0));
        assert_eq!(store.message_count().unwrap(), 2);
        assert!(store.coverage("200").unwrap().is_empty());
    }

    struct FailingCache;

    #[async_trait]
    impl RefetchCache for FailingCache {
        async fn chunk(&self, _: &str, _: Option<&str>) -> Result<RetainedChunk, StoreError> {
            Err(StoreError::Schema("missing metadata".into()))
        }
        async fn save(&self, _: &Message) -> Result<(), StoreError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn cache_failure_is_reported_instead_of_success() {
        let progress = Progress::default();
        let report = run_refetch(
            &FailingCache,
            &Lookup,
            &progress,
            &["200".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(report.status, "failed");
        assert_eq!(report.failures[0]["error"]["code"], "CACHE_SCHEMA_MISMATCH");
        assert_eq!(report.failures[0]["error"]["retryable"], false);
    }

    struct MissingLookup;

    #[async_trait]
    impl MessageLookup for MissingLookup {
        async fn lookup(
            &self,
            channel_id: &str,
            message_id: &str,
        ) -> Result<LocatedMessage, LookupError> {
            Err(LookupError::NotObserved {
                channel_id: channel_id.into(),
                message_id: message_id.into(),
                operation: "metadata_refetch".into(),
            })
        }
    }

    #[tokio::test]
    async fn missing_messages_stay_pending_and_do_not_block_other_attempts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite3");
        let store = legacy_store(&path);
        let cache = SqliteRefetchCache::new(JobCache::new(Arc::clone(&store)));
        let report = run_refetch(
            &cache,
            &MissingLookup,
            &Progress::default(),
            &["200".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(report.status, "done_with_gaps");
        assert_eq!(report.attempted, 2);
        assert_eq!(report.refetched, 0);
        assert_eq!(report.remaining, Some(2));
        assert_eq!(report.failures.len(), 2);
        assert_eq!(report.channels_done, 0);
        assert!(store
            .get_message("10")
            .unwrap()
            .unwrap()
            .known_view()
            .is_none());
        assert!(store.coverage("200").unwrap().is_empty());
        assert_eq!(store.message_count().unwrap(), 2);
    }

    #[tokio::test]
    async fn pending_scans_past_known_chunks_and_respects_exclusive_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite3");
        let store = legacy_store(&path);
        let known: Vec<Message> = (1000..1205).map(|id| message(&id.to_string())).collect();
        store.insert_messages(&known).unwrap();
        let cache = SqliteRefetchCache::new(JobCache::new(store));
        let first = cache.chunk("200", None).await.unwrap();
        assert!(first.pending.is_empty());
        assert!(first.next_before.is_some());
        let signal = CancelSignal::new();
        let next = next_pending(&cache, "200", None, &signal).await.unwrap();
        assert_eq!(next.as_deref(), Some("20"));
        let next = next_pending(&cache, "200", Some("20"), &signal)
            .await
            .unwrap();
        assert_eq!(next.as_deref(), Some("10"));
        let next = next_pending(&cache, "200", Some("10"), &signal)
            .await
            .unwrap();
        assert_eq!(next, None);
        assert_eq!(
            count_remaining(&cache, "200", &signal).await.unwrap(),
            Some(2)
        );
    }

    /// Endless known chunks; cancels its signal on the chunk numbered `cancel_at`.
    struct EndlessChunks {
        signal: CancelSignal,
        cancel_at: usize,
        calls: std::sync::atomic::AtomicUsize,
        pending_first: bool,
    }

    #[async_trait]
    impl RefetchCache for EndlessChunks {
        async fn chunk(&self, _: &str, _: Option<&str>) -> Result<RetainedChunk, StoreError> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if call == self.cancel_at {
                self.signal.cancel();
            }
            Ok(RetainedChunk {
                pending: if self.pending_first && call == 0 {
                    vec!["20".into()]
                } else {
                    vec![]
                },
                next_before: Some("1".into()),
            })
        }
        async fn save(&self, _: &Message) -> Result<(), StoreError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn cancellation_is_checked_between_chunks_of_a_long_scan() {
        for pending_first in [false, true] {
            let signal = CancelSignal::new();
            let cache = EndlessChunks {
                signal: signal.clone(),
                cancel_at: 3,
                calls: std::sync::atomic::AtomicUsize::new(0),
                pending_first,
            };
            let report = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                run_refetch(
                    &cache,
                    &Lookup,
                    &Progress::default(),
                    &["200".into()],
                    1,
                    &HashMap::new(),
                    &signal,
                ),
            )
            .await
            .unwrap();
            assert_eq!(report.status, "cancelled");
            assert_eq!(report.remaining, None);
            assert_eq!(cache.calls.load(std::sync::atomic::Ordering::SeqCst), 4);
        }
    }

    struct BusySave;

    #[async_trait]
    impl RefetchCache for BusySave {
        async fn chunk(&self, _: &str, before: Option<&str>) -> Result<RetainedChunk, StoreError> {
            Ok(RetainedChunk {
                pending: if before.is_none() {
                    vec!["20".into(), "10".into()]
                } else {
                    vec![]
                },
                next_before: None,
            })
        }
        async fn save(&self, _: &Message) -> Result<(), StoreError> {
            Err(StoreError::Busy)
        }
    }

    #[tokio::test]
    async fn failed_save_pauses_without_advancing_the_cursor() {
        let report = run_refetch(
            &BusySave,
            &Lookup,
            &Progress::default(),
            &["200".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(report.status, "paused");
        assert_eq!(report.attempted, 1);
        assert_eq!(report.refetched, 0);
        assert!(report.next_refetch_before.is_empty());
        assert_eq!(report.failures[0]["error"]["code"], "CACHE_BUSY");
        assert_eq!(report.failures[0]["error"]["retryable"], true);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn contended_cache_pauses_refetch_without_stalling_the_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let store = legacy_store(&dir.path().join("busy.sqlite3"));
        let readers = (
            store.lease_reader_for_test().unwrap(),
            store.lease_reader_for_test().unwrap(),
        );
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ticker = {
            let ticks = Arc::clone(&ticks);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            })
        };
        let cache = SqliteRefetchCache::with_execution_policy(
            JobCache::with_budgets(
                Arc::clone(&store),
                crate::job_cache::JobCacheBudgets {
                    read: std::time::Duration::from_millis(150),
                    write: std::time::Duration::from_millis(150),
                    ..Default::default()
                },
            ),
            Some("9".into()),
        );
        let started = std::time::Instant::now();
        let report = run_refetch(
            &cache,
            &Lookup,
            &Progress::default(),
            &["200".into()],
            10,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        ticker.abort();
        assert_eq!(report.status, "paused");
        assert_eq!(report.attempted, 0);
        assert_eq!(report.failures[0]["error"]["retryable"], true);
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(
            ticks.load(std::sync::atomic::Ordering::Relaxed) >= 5,
            "runtime stalled"
        );
        drop(readers);
    }

    struct NewestUnavailable;

    #[async_trait]
    impl MessageLookup for NewestUnavailable {
        async fn lookup(
            &self,
            channel_id: &str,
            message_id: &str,
        ) -> Result<LocatedMessage, LookupError> {
            if message_id == "20" {
                MissingLookup.lookup(channel_id, message_id).await
            } else {
                Lookup.lookup(channel_id, message_id).await
            }
        }
    }

    #[tokio::test]
    async fn continuation_cursor_advances_past_failed_newer_rows_without_marking_them_known() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite3");
        let store = legacy_store(&path);
        let cache = SqliteRefetchCache::new(JobCache::new(Arc::clone(&store)));
        let first = run_refetch(
            &cache,
            &NewestUnavailable,
            &Progress::default(),
            &["200".into()],
            1,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(first.status, "paused");
        assert_eq!(first.next_refetch_before["200"], "20");
        let retry = run_refetch(
            &cache,
            &NewestUnavailable,
            &Progress::default(),
            &["200".into()],
            1,
            &HashMap::new(),
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(retry.refetched, 0);
        let continued = run_refetch(
            &cache,
            &NewestUnavailable,
            &Progress::default(),
            &["200".into()],
            1,
            &first.next_refetch_before,
            &CancelSignal::new(),
        )
        .await;
        assert_eq!(continued.refetched, 1);
        assert_eq!(continued.remaining, Some(1));
        assert_eq!(continued.next_refetch_before["200"], "10");
        assert!(store
            .get_message("10")
            .unwrap()
            .unwrap()
            .known_view()
            .is_some());
        assert!(store
            .get_message("20")
            .unwrap()
            .unwrap()
            .known_view()
            .is_none());
        assert!(store.coverage("200").unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancellation_interrupts_in_flight_lookup_and_keeps_rows_pending() {
        struct PendingLookup(CancelSignal);
        #[async_trait]
        impl MessageLookup for PendingLookup {
            async fn lookup(&self, _: &str, _: &str) -> Result<LocatedMessage, LookupError> {
                self.0.cancel();
                std::future::pending().await
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let store = legacy_store(&dir.path().join("cancel.sqlite3"));
        let cache = SqliteRefetchCache::new(JobCache::new(Arc::clone(&store)));
        let signal = CancelSignal::new();
        let progress = Progress::default();
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run_refetch(
                &cache,
                &PendingLookup(signal.clone()),
                &progress,
                &["200".into(), "300".into()],
                10,
                &HashMap::new(),
                &signal,
            ),
        )
        .await
        .unwrap();
        assert_eq!(report.status, "cancelled");
        assert_eq!(report.attempted, 0);
        assert!(report.next_refetch_before.is_empty());
        assert_eq!(report.refetched, 0);
        assert_eq!(report.remaining, None);
        assert_eq!(
            progress.0.lock().unwrap().last().unwrap().status,
            "cancelled"
        );
        assert!(store
            .get_message("20")
            .unwrap()
            .unwrap()
            .known_view()
            .is_none());
    }
}
