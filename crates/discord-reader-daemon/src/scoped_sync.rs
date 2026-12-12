//! Bounded scoped `start_sync` jobs: target selection, a one-job registry and the cancellable crawl.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use discord_api::types::Message;
use discord_api::{DiscordRequest, SharedDiscordClient};
use discord_store::sqlite::account::{SyncTargetQuery, SyncTargetSelection};
use discord_store::{Store, StoreError};
use serde_json::{json, Value};

use crate::cancellation::CancelSignal;
use crate::job_cache::JobCache;
use crate::message_lookup::DiscordMessageLookup;
use crate::metadata_refetch::{run_refetch, RefetchProgress, RefetchReport, SqliteRefetchCache};

/// Target cap applied when the caller does not pass `max_channels`.
pub(crate) const DEFAULT_MAX_CHANNELS: u32 = 200;
/// Window of retained messages that make a channel a `mentions`/`replies` candidate.
const INBOX_CANDIDATE_WINDOW: chrono::Duration = chrono::Duration::days(7);
const RETAINED_FINISHED_JOBS: usize = 32;
const PROGRESS_LOG_CHANNELS: usize = 25;
const PROGRESS_LOG_INTERVAL: Duration = Duration::from_secs(10);
const DISCORD_EPOCH_MS: i64 = 1_420_070_400_000;

/// The smallest snowflake that could have been created at `at`.
pub(crate) fn snowflake_at(at: DateTime<Utc>) -> u64 {
    u64::try_from(at.timestamp_millis() - DISCORD_EPOCH_MS).unwrap_or(0) << 22
}

/// What a scoped job refreshes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncScope {
    ChangedChannels,
    All,
    Mentions,
    Replies,
    Refetch,
}

impl SyncScope {
    pub(crate) fn parse(scope: &str) -> Option<Self> {
        Some(match scope {
            "changed_channels" => Self::ChangedChannels,
            "all" => Self::All,
            "mentions" => Self::Mentions,
            "replies" => Self::Replies,
            "refetch" => Self::Refetch,
            _ => return None,
        })
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ChangedChannels => "changed_channels",
            Self::All => "all",
            Self::Mentions => "mentions",
            Self::Replies => "replies",
            Self::Refetch => "refetch",
        }
    }

    /// Inbox scopes select by the authenticated account's mentions and replies.
    pub(crate) fn needs_identity(self) -> bool {
        matches!(self, Self::Mentions | Self::Replies)
    }
}

/// Inputs for choosing a job's channels.
#[derive(Debug, Clone)]
pub(crate) struct TargetRequest {
    pub(crate) scope: SyncScope,
    pub(crate) channel_ids: Option<Vec<String>>,
    pub(crate) guild_id: Option<String>,
    pub(crate) max_channels: u32,
    pub(crate) account_user_id: Option<String>,
}

/// Channels a job may read, after the SQL cap and individual withholding checks.
#[derive(Debug, Clone)]
pub(crate) struct SelectedTargets {
    pub(crate) channel_ids: Vec<String>,
    pub(crate) withheld: usize,
    pub(crate) truncated: bool,
}

/// Choose at most `max_channels` targets, then drop individually withheld or unproven ones.
pub(crate) fn select_targets(
    store: &Store,
    request: &TargetRequest,
) -> Result<SelectedTargets, StoreError> {
    let since = snowflake_at(Utc::now() - INBOX_CANDIDATE_WINDOW).to_string();
    let selection = match (&request.channel_ids, request.scope) {
        (Some(ids), _) => SyncTargetSelection::Explicit(ids),
        (None, SyncScope::ChangedChannels) => SyncTargetSelection::Changed,
        (None, SyncScope::All) => SyncTargetSelection::Cached,
        (None, SyncScope::Refetch) => SyncTargetSelection::RefetchPending,
        (None, scope @ (SyncScope::Mentions | SyncScope::Replies)) => {
            SyncTargetSelection::InboxCandidates {
                since_message_id: &since,
                replies_only: scope == SyncScope::Replies,
            }
        }
    };
    let user = request.account_user_id.as_deref();
    let page = store.scoped_sync_targets(&SyncTargetQuery {
        account_user_id: user,
        guild_id: request.guild_id.as_deref(),
        selection,
        limit: request.max_channels,
    })?;
    let mut channel_ids = page.channel_ids;
    let selected = channel_ids.len();
    if store.has_execution_restrictions()? {
        let mut allowed = Vec::with_capacity(selected);
        for channel in channel_ids {
            if let Some(user) = user {
                if !store.target_sync_withheld(user, &channel)?
                    && store.target_execution_scope_known(user, &channel)?
                {
                    allowed.push(channel);
                }
            }
        }
        channel_ids = allowed;
    }
    Ok(SelectedTargets {
        withheld: selected - channel_ids.len(),
        channel_ids,
        truncated: page.truncated,
    })
}

/// Lifecycle of a scoped job; `paused` is a bounded refetch that stopped at its attempt
/// budget, or a job stopped by a retryable cache failure (busy cache, expired budget).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobStatus {
    Queued,
    Running,
    Cancelling,
    Cancelled,
    Done,
    DoneWithGaps,
    Paused,
    Failed,
}

impl JobStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Cancelling => "cancelling",
            Self::Cancelled => "cancelled",
            Self::Done => "done",
            Self::DoneWithGaps => "done_with_gaps",
            Self::Paused => "paused",
            Self::Failed => "failed",
        }
    }

    fn is_terminal(self) -> bool {
        !matches!(self, Self::Queued | Self::Running | Self::Cancelling)
    }

    fn from_refetch(status: &str) -> Self {
        match status {
            "done" => Self::Done,
            "done_with_gaps" => Self::DoneWithGaps,
            "paused" => Self::Paused,
            "cancelled" => Self::Cancelled,
            _ => Self::Failed,
        }
    }
}

/// Result of asking a scoped job to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CancelOutcome {
    Requested,
    AlreadyFinished(JobStatus),
    Unknown,
}

/// In-memory registry of scoped jobs that admits one active job at a time.
#[derive(Debug, Default)]
pub(crate) struct ScopedSyncJobs {
    registry: Mutex<Registry>,
}

#[derive(Debug, Default)]
struct Registry {
    jobs: HashMap<String, Entry>,
    active: Option<String>,
    admitted: u64,
}

#[derive(Debug)]
struct Entry {
    status: JobStatus,
    progress: Value,
    signal: CancelSignal,
    sequence: u64,
}

impl ScopedSyncJobs {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The job currently holding the single active slot, if any.
    #[cfg(test)]
    pub(crate) fn active_job(&self) -> Option<String> {
        self.lock().active.clone()
    }

    /// Register a queued job, or return the ID of the job that is still active.
    pub(crate) fn admit(
        self: &Arc<Self>,
        job_id: &str,
        progress: Value,
    ) -> Result<JobHandle, String> {
        let mut registry = self.lock();
        if let Some(active) = &registry.active {
            return Err(active.clone());
        }
        registry.prune_finished();
        registry.admitted += 1;
        let signal = CancelSignal::new();
        let entry = Entry {
            status: JobStatus::Queued,
            progress,
            signal: signal.clone(),
            sequence: registry.admitted,
        };
        registry.jobs.insert(job_id.to_owned(), entry);
        registry.active = Some(job_id.to_owned());
        Ok(JobHandle {
            jobs: Arc::clone(self),
            job_id: job_id.to_owned(),
            signal,
            settled: false,
        })
    }

    /// Progress snapshot with the authoritative status and cancellation flag.
    pub(crate) fn progress(&self, job_id: &str) -> Option<Value> {
        let registry = self.lock();
        let entry = registry.jobs.get(job_id)?;
        let mut progress = entry.progress.clone();
        progress["status"] = json!(entry.status.as_str());
        progress["cancel_requested"] = json!(entry.signal.is_cancelled());
        Some(progress)
    }

    pub(crate) fn cancel(&self, job_id: &str) -> CancelOutcome {
        let mut registry = self.lock();
        let Some(entry) = registry.jobs.get_mut(job_id) else {
            return CancelOutcome::Unknown;
        };
        if entry.status.is_terminal() {
            return CancelOutcome::AlreadyFinished(entry.status);
        }
        entry.status = JobStatus::Cancelling;
        entry.signal.cancel();
        CancelOutcome::Requested
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry.lock().expect("scoped sync registry lock")
    }
}

impl Registry {
    fn release(&mut self, job_id: &str) {
        if self.active.as_deref() == Some(job_id) {
            self.active = None;
        }
    }

    fn prune_finished(&mut self) {
        let mut finished: Vec<(u64, String)> = self
            .jobs
            .iter()
            .filter(|(_, entry)| entry.status.is_terminal())
            .map(|(id, entry)| (entry.sequence, id.clone()))
            .collect();
        if finished.len() < RETAINED_FINISHED_JOBS {
            return;
        }
        finished.sort();
        let excess = finished.len() + 1 - RETAINED_FINISHED_JOBS;
        for (_, id) in finished.into_iter().take(excess) {
            self.jobs.remove(&id);
        }
    }
}

/// Exclusive access to one admitted job; dropping it unsettled marks the job failed.
#[derive(Debug)]
pub(crate) struct JobHandle {
    jobs: Arc<ScopedSyncJobs>,
    job_id: String,
    signal: CancelSignal,
    settled: bool,
}

impl JobHandle {
    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    pub(crate) fn signal(&self) -> &CancelSignal {
        &self.signal
    }

    /// Move a queued job to running unless cancellation already arrived.
    ///
    /// A handle dropped before starting discards its reservation instead of recording a failure.
    fn start(&self) {
        let mut registry = self.jobs.lock();
        if let Some(entry) = registry.jobs.get_mut(&self.job_id) {
            if entry.status == JobStatus::Queued {
                entry.status = JobStatus::Running;
            }
        }
    }

    /// Mutate progress fields; the status is owned by the registry and is not taken from here.
    pub(crate) fn update(&self, change: impl FnOnce(&mut Value)) {
        let mut registry = self.jobs.lock();
        if let Some(entry) = registry.jobs.get_mut(&self.job_id) {
            change(&mut entry.progress);
        }
    }

    /// Settle the job; a requested cancellation wins over any outcome except failure.
    fn finish(mut self, status: JobStatus) -> JobStatus {
        self.settle(status)
    }

    /// Cancellation is decided under the registry lock, so an accepted cancel cannot be lost.
    fn settle(&mut self, status: JobStatus) -> JobStatus {
        self.settled = true;
        let mut registry = self.jobs.lock();
        let mut settled = status;
        if let Some(entry) = registry.jobs.get_mut(&self.job_id) {
            if entry.status == JobStatus::Cancelling && status != JobStatus::Failed {
                settled = JobStatus::Cancelled;
            }
            entry.status = settled;
            entry.progress["finished_at"] = json!(discord_store::sqlite::now_iso());
        }
        registry.release(&self.job_id);
        settled
    }
}

impl Drop for JobHandle {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let mut registry = self.jobs.lock();
        let started = registry
            .jobs
            .get(&self.job_id)
            .is_some_and(|entry| entry.status != JobStatus::Queued);
        if started {
            drop(registry);
            self.update(|progress| {
                progress["error"] =
                    json!({"code":"job_task_ended","error_source":"daemon","retryable":true});
            });
            self.settle(JobStatus::Failed);
        } else {
            registry.jobs.remove(&self.job_id);
            registry.release(&self.job_id);
        }
    }
}

/// Everything a spawned job needs after target selection.
#[derive(Debug, Clone)]
pub(crate) struct ScopedSyncPlan {
    pub(crate) scope: SyncScope,
    pub(crate) targets: Vec<String>,
    pub(crate) execution_user: Option<String>,
    pub(crate) max_messages: u32,
    pub(crate) refetch_before: HashMap<String, String>,
}

/// Run an admitted job to a terminal state; its cache work stays off the async runtime.
pub(crate) async fn run_scoped_sync(
    client: SharedDiscordClient,
    cache: JobCache,
    plan: ScopedSyncPlan,
    job: JobHandle,
) {
    let started = Instant::now();
    job.start();
    tracing::info!(
        job_id = job.job_id(),
        scope = plan.scope.as_str(),
        targets = plan.targets.len(),
        "scoped sync started"
    );
    let status = if plan.scope == SyncScope::Refetch {
        refetch(client, cache, &plan, &job).await
    } else {
        crawl_recent(&client, &cache, &plan, &job).await
    };
    let job_id = job.job_id().to_owned();
    let (done, failed) = {
        let progress = job.jobs.progress(&job_id).unwrap_or_default();
        (
            progress["channels_done"].as_u64().unwrap_or(0),
            progress["channels_failed"].as_array().map_or(0, Vec::len),
        )
    };
    let error = job.jobs.progress(&job_id).unwrap_or_default()["error"].clone();
    let status = job.finish(status);
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if status == JobStatus::Failed {
        tracing::warn!(
            job_id,
            elapsed_ms,
            done,
            failed,
            code = error["code"].as_str(),
            http_status = error["http_status"].as_u64(),
            discord_code = error["discord_code"].as_i64(),
            "scoped sync failed"
        );
    } else {
        tracing::info!(
            job_id,
            status = status.as_str(),
            elapsed_ms,
            done,
            failed,
            "scoped sync finished"
        );
    }
}

struct RefetchJobProgress<'a>(&'a JobHandle);

impl RefetchProgress for RefetchJobProgress<'_> {
    fn record(&self, report: &RefetchReport) {
        let snapshot = serde_json::to_value(report).expect("serializable refetch report");
        self.0.update(|progress| {
            for (key, value) in snapshot.as_object().expect("report object") {
                if key != "status" {
                    progress[key] = value.clone();
                }
            }
            progress["channels_failed"] = json!(report.failures);
        });
    }
}

async fn refetch(
    client: SharedDiscordClient,
    cache: JobCache,
    plan: &ScopedSyncPlan,
    job: &JobHandle,
) -> JobStatus {
    let cache = SqliteRefetchCache::with_execution_policy(cache, plan.execution_user.clone());
    let lookup = DiscordMessageLookup::background(client);
    let report = run_refetch(
        &cache,
        &lookup,
        &RefetchJobProgress(job),
        &plan.targets,
        plan.max_messages,
        &plan.refetch_before,
        job.signal(),
    )
    .await;
    JobStatus::from_refetch(report.status)
}

/// Rate-limited progress logging without channel names or content.
struct ProgressLog<'a> {
    job_id: &'a str,
    total: usize,
    logged_at: Instant,
    logged_processed: usize,
}

impl ProgressLog<'_> {
    fn observe(&mut self, processed: usize, failed: usize) {
        if processed - self.logged_processed < PROGRESS_LOG_CHANNELS
            && self.logged_at.elapsed() < PROGRESS_LOG_INTERVAL
        {
            return;
        }
        self.logged_at = Instant::now();
        self.logged_processed = processed;
        tracing::info!(
            job_id = self.job_id,
            processed,
            failed,
            remaining = self.total - processed,
            "scoped sync progress"
        );
    }
}

fn cache_error(error: &StoreError) -> Value {
    json!({"error_source":"cache","code":error.code(),"operation":"start_sync","retryable":error.retryable()})
}

/// A busy cache or expired cache budget stops the crawl instead of failing every remaining target.
fn pauses_crawl(error: &Value) -> bool {
    error["error_source"] == "cache" && error["retryable"] == true
}

async fn execution_withheld(
    cache: &JobCache,
    user: Option<&str>,
    channel: &str,
) -> Result<(), Value> {
    let (user, channel) = (user.map(str::to_owned), channel.to_owned());
    let policy = cache
        .read(move |store| match user {
            Some(user) => Ok(store.target_sync_withheld(&user, &channel)?
                || (store.has_execution_restrictions()?
                    && !store.target_execution_scope_known(&user, &channel)?)),
            None => store.has_execution_restrictions(),
        })
        .await;
    match policy {
        Ok(false) => Ok(()),
        Ok(true) => Err(
            json!({"code":"execution_withheld","retryable":false,"http_status":null,"discord_code":null}),
        ),
        Err(error) => Err(cache_error(&error)),
    }
}

async fn save_recent_page(cache: &JobCache, channel: &str, page: Value) -> Result<(), Value> {
    let messages = serde_json::from_value::<Vec<Message>>(page).map_err(|_| {
        json!({"error_source":"daemon","code":"INVALID_PAYLOAD","operation":"start_sync","retryable":false})
    })?;
    let snowflake = |id: &String| id.parse::<u128>().unwrap_or(0);
    let min = messages
        .iter()
        .map(|m| &m.id)
        .min_by_key(|id| snowflake(id))
        .cloned();
    let max = messages
        .iter()
        .map(|m| &m.id)
        .max_by_key(|id| snowflake(id))
        .cloned();
    let channel = channel.to_owned();
    cache
        .write(move |store| {
            store.save_body_page(
                &channel,
                &messages,
                min.as_deref().zip(max.as_deref()),
                &discord_store::sqlite::now_iso(),
                false,
            )
        })
        .await
        .map_err(|error| cache_error(&error))
}

/// Fetch the latest page of each target; policy is rechecked before every request.
async fn crawl_recent(
    client: &SharedDiscordClient,
    cache: &JobCache,
    plan: &ScopedSyncPlan,
    job: &JobHandle,
) -> JobStatus {
    let total = plan.targets.len();
    let mut log = ProgressLog {
        job_id: job.job_id(),
        total,
        logged_at: Instant::now(),
        logged_processed: 0,
    };
    let mut done = 0u64;
    let mut failed = 0usize;
    let mut paused = false;
    for (index, channel_id) in plan.targets.iter().enumerate() {
        if job.signal().is_cancelled() {
            break;
        }
        let outcome =
            match execution_withheld(cache, plan.execution_user.as_deref(), channel_id).await {
                Err(error) => Err(error),
                Ok(()) => {
                    let request = DiscordRequest::GetMessages {
                        channel_id: channel_id.clone(),
                        limit: 50,
                        before: None,
                        after: None,
                        around: None,
                    };
                    let Some(response) = job
                        .signal()
                        .run(client.execute_for_background(&request))
                        .await
                    else {
                        break;
                    };
                    match response {
                        Ok(page) => save_recent_page(cache, channel_id, page).await,
                        // Every remaining target would fail the same way: stop, blaming no channel.
                        Err(api) if api.is_credential_rejected() => {
                            job.update(|progress| {
                                progress["error"] = crate::credential::discord_failure(&api);
                            });
                            return JobStatus::Failed;
                        }
                        // Never sent: no channel is blamed and the crawl waits for the budget.
                        Err(api) if api.is_bridge_rate_limited() => {
                            job.update(|progress| {
                                progress["pause_reason"] = crate::credential::discord_failure(&api);
                            });
                            return JobStatus::Paused;
                        }
                        Err(api) => Err(crate::credential::discord_failure(&api)),
                    }
                }
            };
        match &outcome {
            Ok(()) => done += 1,
            Err(error) => {
                failed += 1;
                paused = pauses_crawl(error);
            }
        }
        let processed = index + 1;
        job.update(|progress| {
            progress["channels_done"] = json!(done);
            progress["channels_remaining"] = json!(total - processed);
            if let Err(error) = outcome {
                if let Some(failures) = progress["channels_failed"].as_array_mut() {
                    failures.push(json!({"channel_id": channel_id, "error": error}));
                }
            }
        });
        log.observe(processed, failed);
        if paused {
            break;
        }
    }
    if job.signal().is_cancelled() {
        JobStatus::Cancelled
    } else if paused {
        JobStatus::Paused
    } else if failed == 0 {
        JobStatus::Done
    } else {
        JobStatus::DoneWithGaps
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_admits_one_active_job_and_releases_it_on_finish() {
        let jobs = ScopedSyncJobs::new();
        let first = jobs.admit("sync-1", json!({})).unwrap();
        assert_eq!(jobs.admit("sync-2", json!({})).unwrap_err(), "sync-1");
        assert_eq!(jobs.progress("sync-1").unwrap()["status"], "queued");
        first.start();
        assert_eq!(jobs.progress("sync-1").unwrap()["status"], "running");
        assert_eq!(first.finish(JobStatus::Done), JobStatus::Done);
        assert!(jobs.active_job().is_none());
        assert_eq!(
            jobs.cancel("sync-1"),
            CancelOutcome::AlreadyFinished(JobStatus::Done)
        );
        assert!(jobs.admit("sync-2", json!({})).is_ok());
    }

    #[test]
    fn cancellation_is_visible_and_wins_over_success() {
        let jobs = ScopedSyncJobs::new();
        let handle = jobs.admit("sync-1", json!({"channels_done": 3})).unwrap();
        assert_eq!(jobs.cancel("sync-1"), CancelOutcome::Requested);
        assert!(handle.signal().is_cancelled());
        let progress = jobs.progress("sync-1").unwrap();
        assert_eq!(progress["status"], "cancelling");
        assert_eq!(progress["cancel_requested"], true);
        handle.start();
        assert_eq!(jobs.progress("sync-1").unwrap()["status"], "cancelling");
        assert_eq!(handle.finish(JobStatus::Done), JobStatus::Cancelled);
        let progress = jobs.progress("sync-1").unwrap();
        assert_eq!(progress["status"], "cancelled");
        assert_eq!(progress["channels_done"], 3);
        assert_eq!(jobs.cancel("unknown"), CancelOutcome::Unknown);
    }

    #[test]
    fn dropped_handle_fails_a_started_job_and_discards_an_unstarted_reservation() {
        let jobs = ScopedSyncJobs::new();
        drop(jobs.admit("sync-1", json!({})).unwrap());
        assert!(jobs.progress("sync-1").is_none());
        assert!(jobs.active_job().is_none());
        let started = jobs.admit("sync-2", json!({})).unwrap();
        started.start();
        drop(started);
        assert_eq!(jobs.progress("sync-2").unwrap()["status"], "failed");
        assert!(jobs.active_job().is_none());
    }

    #[test]
    fn cancel_accepted_before_settling_is_never_overwritten() {
        let jobs = ScopedSyncJobs::new();
        let handle = jobs.admit("sync-1", json!({})).unwrap();
        handle.start();
        jobs.lock().jobs.get_mut("sync-1").unwrap().status = JobStatus::Cancelling;
        assert_eq!(handle.finish(JobStatus::Done), JobStatus::Cancelled);
    }

    #[test]
    fn finished_jobs_are_pruned_to_a_bounded_history() {
        let jobs = ScopedSyncJobs::new();
        for index in 0..(RETAINED_FINISHED_JOBS + 5) {
            jobs.admit(&format!("sync-{index}"), json!({}))
                .unwrap()
                .finish(JobStatus::Done);
        }
        assert!(jobs.progress("sync-0").is_none());
        let last = format!("sync-{}", RETAINED_FINISHED_JOBS + 4);
        assert!(jobs.progress(&last).is_some());
        assert!(jobs.lock().jobs.len() <= RETAINED_FINISHED_JOBS);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn contended_cache_pauses_crawl_without_stalling_the_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path().join("cache.sqlite3")).unwrap());
        let readers = (
            store.lease_reader_for_test().unwrap(),
            store.lease_reader_for_test().unwrap(),
        );
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ticker = {
            let ticks = Arc::clone(&ticks);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            })
        };
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            "http://127.0.0.1:9".into(),
            1,
        )
        .unwrap();
        let jobs = ScopedSyncJobs::new();
        let job = jobs
            .admit("sync-1", json!({"channels_failed": []}))
            .unwrap();
        let cache = JobCache::with_budgets(
            Arc::clone(&store),
            crate::job_cache::JobCacheBudgets {
                read: Duration::from_millis(150),
                write: Duration::from_millis(150),
                ..Default::default()
            },
        );
        let plan = ScopedSyncPlan {
            scope: SyncScope::All,
            targets: vec!["1".into(), "2".into(), "3".into()],
            execution_user: Some("9".into()),
            max_messages: 100,
            refetch_before: HashMap::new(),
        };
        let started = Instant::now();
        run_scoped_sync(Arc::new(client), cache, plan, job).await;
        ticker.abort();
        let progress = jobs.progress("sync-1").unwrap();
        assert_eq!(progress["status"], "paused");
        assert_eq!(progress["channels_remaining"], 2);
        let failures = progress["channels_failed"].as_array().unwrap();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0]["error"]["error_source"], "cache");
        assert_eq!(failures[0]["error"]["retryable"], true);
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(
            ticks.load(std::sync::atomic::Ordering::Relaxed) >= 5,
            "runtime stalled"
        );
        assert!(jobs.active_job().is_none());
        drop(readers);
    }

    /// A client whose every request Discord answers `401`, and the number of
    /// requests that reached it.
    async fn rejected_client() -> (SharedDiscordClient, Arc<std::sync::atomic::AtomicUsize>) {
        let (client, requests) = answering_client(
            "401 Unauthorized",
            r#"{"message":"401: Unauthorized","code":0}"#,
        )
        .await;
        (Arc::new(client), requests)
    }

    /// A client whose every request Discord answers with `status` and `body`,
    /// and the number of requests that reached it.
    async fn answering_client(
        status: &'static str,
        body: &'static str,
    ) -> (
        discord_api::DiscordClient,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut request = [0_u8; 4096];
                let _ = stream.read(&mut request).await;
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            }
        });
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            base,
            1,
        )
        .unwrap();
        (client, requests)
    }

    #[tokio::test]
    async fn a_crawl_the_bridge_budget_refuses_pauses_without_blaming_channels() {
        let (client, requests) = answering_client("200 OK", "[]").await;
        // One request an hour: the second waits far past what background may wait.
        let client = client.with_request_budget(discord_api::RequestBudget::new(
            discord_api::RequestBudgetConfig {
                burst: 1,
                per_minute: 1,
                per_hour: 1,
                background_burst_reserve: 0,
                background_hour_reserve: 0,
            },
        ));
        let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
        let jobs = ScopedSyncJobs::new();
        let job = jobs
            .admit("sync-1", json!({"channels_failed": []}))
            .unwrap();
        let plan = ScopedSyncPlan {
            scope: SyncScope::All,
            targets: vec!["1".into(), "2".into(), "3".into()],
            execution_user: None,
            max_messages: 100,
            refetch_before: HashMap::new(),
        };
        run_scoped_sync(Arc::new(client), JobCache::new(store), plan, job).await;
        let progress = jobs.progress("sync-1").unwrap();
        assert_eq!(progress["status"], "paused");
        assert_eq!(progress["channels_failed"], json!([]));
        assert_eq!(progress["channels_done"], 1);
        assert_eq!(progress["channels_remaining"], 2);
        assert_eq!(progress["pause_reason"]["code"], "bridge_rate_limited");
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(jobs.active_job().is_none());
    }

    #[tokio::test]
    async fn rejected_credential_stops_the_crawl_without_blaming_channels() {
        let (client, requests) = rejected_client().await;
        let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
        let jobs = ScopedSyncJobs::new();
        let job = jobs
            .admit("sync-1", json!({"channels_failed": []}))
            .unwrap();
        let plan = ScopedSyncPlan {
            scope: SyncScope::All,
            targets: vec!["1".into(), "2".into(), "3".into()],
            execution_user: None,
            max_messages: 100,
            refetch_before: HashMap::new(),
        };
        run_scoped_sync(client, JobCache::new(store), plan, job).await;
        let progress = jobs.progress("sync-1").unwrap();
        assert_eq!(progress["status"], "failed");
        assert_eq!(progress["error"]["code"], "credential_rejected");
        assert_eq!(progress["error"]["http_status"], 401);
        assert_eq!(progress["error"]["action"], crate::credential::ACTION);
        assert_eq!(progress["channels_failed"], json!([]));
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(jobs.active_job().is_none());
    }

    #[tokio::test]
    async fn rejected_credential_fails_refetch_with_a_job_error_and_blames_no_channel() {
        #[derive(Clone, Default)]
        struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Logs {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // A permanent level-less global dispatcher keeps tracing's cached max level and
        // callsite interest from being lowered by other tests' short-lived subscribers.
        let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        let logs = Logs::default();
        let writer = logs.clone();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish(),
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite3");
        let legacy = rusqlite::Connection::open(&path).unwrap();
        legacy.execute_batch("CREATE TABLE channels (id TEXT PRIMARY KEY, guild_id TEXT, name TEXT, kind INTEGER NOT NULL, parent_id TEXT, topic TEXT); CREATE TABLE messages (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL, guild_id TEXT, author_id TEXT, timestamp TEXT NOT NULL, edited_timestamp TEXT, content TEXT NOT NULL); INSERT INTO messages VALUES ('10','200',NULL,'7','2026-10-07T08:30:00Z',NULL,'retained'),('20','300',NULL,'7','2026-10-07T08:30:00Z',NULL,'retained');").unwrap();
        drop(legacy);
        let store = Arc::new(discord_store::Store::open(&path).unwrap());
        let (client, requests) = rejected_client().await;
        let jobs = ScopedSyncJobs::new();
        let job = jobs
            .admit("refetch-1", json!({"channels_failed": []}))
            .unwrap();
        let plan = ScopedSyncPlan {
            scope: SyncScope::Refetch,
            targets: vec!["200".into(), "300".into()],
            execution_user: None,
            max_messages: 10,
            refetch_before: HashMap::new(),
        };
        run_scoped_sync(client, JobCache::new(store), plan, job).await;
        let progress = jobs.progress("refetch-1").unwrap();
        assert_eq!(progress["status"], "failed");
        assert_eq!(progress["channels_failed"], json!([]));
        assert_eq!(progress["error"]["code"], "credential_rejected");
        assert_eq!(progress["error"]["action"], crate::credential::ACTION);
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let failed = text
            .lines()
            .find(|line| line.contains("scoped sync failed"))
            .unwrap_or_else(|| panic!("no failure line in {text}"));
        assert!(failed.contains("code=\"credential_rejected\""), "{failed}");
        assert!(failed.contains("http_status=401"), "{failed}");
        assert!(!text.contains("SECRET-TOKEN"));
    }

    #[test]
    fn snowflake_boundary_matches_discord_epoch() {
        let at = DateTime::parse_from_rfc3339("2015-01-01T00:00:01Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(snowflake_at(at), 1000 << 22);
    }
}
