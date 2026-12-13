//! Account discovery and fair, resumable, bounded message retrieval.

use crate::{
    account_jobs::AccountJobHandle,
    channel_metadata::{ChannelDirectory, ChannelLookupError},
    credential::CredentialFailure,
    job_cache::JobCache,
    message_lookup::parse_message,
    thread_listing::{DiscordThreadListing, ThreadListing, ThreadQuery},
    traffic_policy::{ThreadDiscovery, TrafficPolicy},
};
use chrono::{Duration, Utc};
use discord_api::{
    endpoints::MAX_MESSAGES_PER_PAGE,
    types::{Channel, DmView, Guild, Message},
    ApiError, DiscordRequest, SharedDiscordClient,
};
use discord_store::{
    sqlite::{
        account::{AccountInventory, AccountJob, AccountSchedule, AccountTarget, TargetCheckpoint},
        now_iso,
    },
    Store, StoreError,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct AccountSyncOptions {
    pub(crate) max_targets: u32,
    pub(crate) page_size: u8,
    pub(crate) refresh_inventory: bool,
    pub(crate) scope: AccountScope,
    pub(crate) max_discovery_http_requests: u32,
    pub(crate) max_body_http_requests: u32,
    pub(crate) max_messages: u32,
    pub(crate) max_duration_seconds: u32,
    pub(crate) identity_http_reservation: u32,
    pub(crate) execution_timeout: Option<std::time::Duration>,
    pub(crate) execution_deadline: Option<tokio::time::Instant>,
    /// The daemon's limits on traffic it starts by itself; not a caller's choice.
    pub(crate) traffic: TrafficPolicy,
    /// Caller budgets the traffic policy's ceilings lowered.
    pub(crate) clamped: Vec<ClampedBudget>,
    /// The `inventory_refresh_skipped` report of a live session keeping the
    /// inventory current; discovery is skipped while it is set.
    pub(crate) session_inventory: Option<Value>,
    /// Targets a live session proves gone.
    pub(crate) known_gone: Option<Arc<dyn KnownGone>>,
    /// The mentions inbox poll run before the round, when the daemon polls it.
    pub(crate) mentions_inbox: Option<crate::mentions_inbox::MentionsInboxPolicy>,
}

/// A caller budget lowered to the daemon's ceiling.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ClampedBudget {
    pub(crate) budget: &'static str,
    pub(crate) requested: u32,
    pub(crate) effective: u32,
}

impl AccountSyncOptions {
    /// The budgets a job runs with, and the caller budgets lowered to the
    /// daemon's ceilings.
    pub(crate) fn budgets(&self) -> Value {
        json!({"max_targets":self.max_targets,"max_discovery_http_requests":self.max_discovery_http_requests,"max_body_http_requests":self.max_body_http_requests,"max_messages":self.max_messages,"max_duration_seconds":self.max_duration_seconds,"concurrency":1,"clamped":self.clamped})
    }

    /// Targets read per round unless the caller says otherwise.
    pub(crate) const DEFAULT_MAX_TARGETS: u32 = 10;
    /// Discovery HTTP attempts reserved per job unless the caller says
    /// otherwise: 33 requests at the client's 3 attempts per request.
    pub(crate) const DEFAULT_MAX_DISCOVERY_HTTP_REQUESTS: u32 = 100;
}

impl Default for AccountSyncOptions {
    fn default() -> Self {
        Self {
            max_targets: Self::DEFAULT_MAX_TARGETS,
            page_size: MAX_MESSAGES_PER_PAGE,
            refresh_inventory: true,
            scope: AccountScope::default(),
            max_discovery_http_requests: Self::DEFAULT_MAX_DISCOVERY_HTTP_REQUESTS,
            max_body_http_requests: 3000,
            max_messages: 100000,
            max_duration_seconds: 60,
            identity_http_reservation: 0,
            execution_timeout: None,
            execution_deadline: None,
            traffic: TrafficPolicy::default(),
            clamped: Vec::new(),
            session_inventory: None,
            known_gone: None,
            mentions_inbox: None,
        }
    }
}

#[derive(Clone, serde::Serialize)]
pub(crate) struct AccountScope {
    pub(crate) guild_ids: Option<Vec<String>>,
    pub(crate) channel_ids: Option<Vec<String>>,
    pub(crate) exclude_guild_ids: Vec<String>,
    pub(crate) exclude_channel_ids: Vec<String>,
    pub(crate) include_dms: bool,
    pub(crate) include_threads: bool,
}
impl Default for AccountScope {
    fn default() -> Self {
        Self {
            guild_ids: None,
            channel_ids: None,
            exclude_guild_ids: vec![],
            exclude_channel_ids: vec![],
            include_dms: true,
            include_threads: true,
        }
    }
}
impl AccountScope {
    fn allows(&self, channel: &str, guild: Option<&str>, parent: Option<&str>, kind: i32) -> bool {
        if self
            .exclude_channel_ids
            .iter()
            .any(|id| id == channel || Some(id.as_str()) == parent)
            || guild.is_some_and(|guild| self.exclude_guild_ids.iter().any(|id| id == guild))
        {
            return false;
        }
        if !self.include_threads && matches!(kind, 10..=12) {
            return false;
        }
        if guild.is_none() && (!self.include_dms || self.guild_ids.is_some()) {
            return false;
        }
        if self
            .guild_ids
            .as_ref()
            .is_some_and(|ids| !guild.is_some_and(|guild| ids.iter().any(|id| id == guild)))
        {
            return false;
        }
        !self.channel_ids.as_ref().is_some_and(|ids| {
            !ids.iter()
                .any(|id| id == channel || (self.include_threads && Some(id.as_str()) == parent))
        })
    }
    fn target(&self, target: &AccountTarget) -> bool {
        self.allows(
            &target.channel_id,
            target.guild_id.as_deref(),
            target.parent_id.as_deref(),
            target.kind,
        )
    }
    fn channel(&self, channel: &Channel) -> bool {
        self.allows(
            &channel.id,
            channel.guild_id.as_deref(),
            channel.parent_id.as_deref(),
            channel.kind,
        )
    }
}

struct HttpAttemptBudget {
    limit: u32,
    reserved: u32,
}
impl HttpAttemptBudget {
    fn new(limit: u32) -> Self {
        Self { limit, reserved: 0 }
    }
    fn reserve(&mut self, logical_requests: u32) -> bool {
        let cost =
            logical_requests.saturating_mul(discord_api::DiscordClient::max_attempts_per_request());
        if cost > self.limit.saturating_sub(self.reserved) {
            return false;
        }
        self.reserved += cost;
        true
    }
}

/// Apply durable user exclusions without clearing them through a new job scope.
pub(crate) fn merge_persistent_exclusions(
    store: &Store,
    user: &str,
    options: &mut AccountSyncOptions,
) -> Result<(), StoreError> {
    let (guilds, channels) = store.account_exclusions(user)?;
    for guild in guilds {
        if !options.scope.exclude_guild_ids.contains(&guild) {
            options.scope.exclude_guild_ids.push(guild);
        }
    }
    for channel in channels {
        if !options.scope.exclude_channel_ids.contains(&channel) {
            options.scope.exclude_channel_ids.push(channel);
        }
    }
    Ok(())
}

/// Cache-only preview. Unknown discovery cost and permissions remain unknown.
pub(crate) fn preview_account_sync(
    store: &Store,
    user: &str,
    options: &AccountSyncOptions,
) -> Result<Value, StoreError> {
    let mut options = options.clone();
    merge_persistent_exclusions(store, user, &mut options)?;
    let all = store.account_targets(user)?;
    let selected: Vec<_> = all
        .iter()
        .filter(|target| options.scope.target(target))
        .collect();
    let mut budgets = options.budgets();
    budgets["reservation"] = json!("maximum_client_retry_attempts");
    Ok(
        json!({"dry_run":true,"job_id":null,"network_requests":0,"state_changes":0,"metadata_reading":"cache_only","scope":options.scope,"known_targets":all.len(),"selected_targets":selected.len(),"excluded_or_out_of_scope":all.len()-selected.len(),"unknown_discovery_targets":null,"permission_status":"unknown","complete":false,"budgets":budgets}),
    )
}

#[derive(Debug, thiserror::Error)]
#[error("account synchronization failed: {data}")]
pub(crate) struct AccountSyncError {
    data: Value,
}
impl AccountSyncError {
    #[cfg(test)]
    pub(crate) fn payload(&self) -> Value {
        self.data.clone()
    }
}
impl From<StoreError> for AccountSyncError {
    fn from(error: StoreError) -> Self {
        Self {
            data: json!({"error_source":"cache","code":error.code(),"retryable":error.retryable(),"message":"account synchronization cache operation failed"}),
        }
    }
}

/// Why a page read from Discord (messages, guilds, channels or threads)
/// could not be used.
#[derive(Debug)]
enum PageError {
    /// Discord rejected the credential. Every later request fails too, so
    /// the job stops and no target or discovery resource is blamed.
    CredentialRejected(Value),
    /// Discord refused a token a Gateway READY had already replaced. The
    /// target or resource stays due and is blamed for nothing.
    CredentialSuperseded,
    /// The bridge's own request budget refused the request before it was
    /// sent. The job pauses; no target or discovery resource is blamed.
    BridgeRateLimited(Value),
    /// This target or discovery resource failed; others may still succeed.
    Target(Value),
}

impl From<ApiError> for PageError {
    fn from(api: ApiError) -> Self {
        Self::new(
            crate::credential::discord_failure(&api),
            CredentialFailure::of(&api),
        )
    }
}

impl From<ChannelLookupError> for PageError {
    fn from(error: ChannelLookupError) -> Self {
        match error {
            ChannelLookupError::Discord(api) => (*api).into(),
            ChannelLookupError::InvalidResponse => Self::Target(
                json!({"code":"invalid_response","retryable":false,"message":"channel metadata does not describe the requested channel"}),
            ),
        }
    }
}

impl From<crate::thread_listing::ThreadListingError> for PageError {
    fn from(error: crate::thread_listing::ThreadListingError) -> Self {
        Self::new(error.payload(), error.credential_failure())
    }
}

impl PageError {
    fn new(payload: Value, credential: Option<CredentialFailure>) -> Self {
        match credential {
            Some(CredentialFailure::Rejected) => Self::CredentialRejected(payload),
            Some(CredentialFailure::Superseded) => Self::CredentialSuperseded,
            None if payload["code"] == "bridge_rate_limited" => Self::BridgeRateLimited(payload),
            None => Self::Target(payload),
        }
    }

    #[cfg(test)]
    fn into_payload(self) -> Value {
        match self {
            Self::CredentialRejected(payload)
            | Self::BridgeRateLimited(payload)
            | Self::Target(payload) => payload,
            Self::CredentialSuperseded => {
                json!({"error_source":"discord","code":"credential_superseded","retryable":true})
            }
        }
    }
}

#[async_trait::async_trait]
trait AccountSource: Send + Sync {
    async fn page(&self, target: &AccountTarget, limit: u8) -> Result<Vec<Message>, PageError>;

    /// The wait after which the bridge's request budget would admit a page,
    /// when a page asked for now would be refused unsent.
    fn budget_refusal(&self) -> Option<std::time::Duration> {
        None
    }
}

/// Job state the round reads and persists; every call may wait on the cache.
#[async_trait::async_trait]
trait AccountSyncState: Send + Sync {
    /// Due targets within `scope`, in schedule order, ranked within `budget`.
    async fn targets(
        &self,
        user: &str,
        at: &str,
        scope: &AccountScope,
        budget: std::time::Duration,
    ) -> Result<AccountSchedule, StoreError>;
    async fn withheld(&self, _user: &str, _channel: &str) -> Result<bool, StoreError> {
        Ok(false)
    }
    /// The round skipped `channels` as withheld: their unread mentions no
    /// longer lead the priority lane.
    async fn skipped_withheld(&self, _user: &str, _channels: &[String]) -> Result<(), StoreError> {
        Ok(())
    }
    async fn attempt(&self, user: &str, channel: &str, at: &str) -> Result<(), StoreError>;
    async fn save_page(
        &self,
        user: &str,
        channel: &str,
        messages: Vec<Message>,
        checkpoint: TargetCheckpoint,
    ) -> Result<(), StoreError>;
    async fn fail(
        &self,
        user: &str,
        channel: &str,
        at: &str,
        error: &Value,
    ) -> Result<(), StoreError>;
    async fn cancelled(&self, job: &str) -> Result<bool, StoreError>;
    async fn progress(&self, job: &AccountJob) -> Result<(), StoreError>;
}

struct SqliteAccountState {
    cache: JobCache,
    /// Targets a live source proves gone are not selected, only counted.
    known_gone: Option<Arc<dyn KnownGone>>,
    skipped: Arc<SkippedKnownGone>,
}

impl SqliteAccountState {
    fn new(cache: JobCache) -> Self {
        Self {
            cache,
            known_gone: None,
            skipped: Arc::default(),
        }
    }
}

/// Why a live source proves a target gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GoneReason {
    LeftGuild,
    DeletedChannel,
    DeletedThread,
}

/// Proves targets gone, so a round does not select them; nothing is deleted.
pub(crate) trait KnownGone: Send + Sync {
    fn gone(&self, target: &AccountTarget) -> Option<GoneReason>;
}

/// The report's `skipped_known_gone` counts.
#[derive(Debug, Default)]
struct SkippedKnownGone {
    left_guild: AtomicU64,
    deleted_channel: AtomicU64,
    deleted_thread: AtomicU64,
}

impl SkippedKnownGone {
    fn count(&self, reason: GoneReason) {
        let counter = match reason {
            GoneReason::LeftGuild => &self.left_guild,
            GoneReason::DeletedChannel => &self.deleted_channel,
            GoneReason::DeletedThread => &self.deleted_thread,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn report(&self) -> Value {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        json!({"left_guild": load(&self.left_guild), "deleted_channel": load(&self.deleted_channel), "deleted_thread": load(&self.deleted_thread)})
    }
}
#[async_trait::async_trait]
impl AccountSyncState for SqliteAccountState {
    async fn targets(
        &self,
        user: &str,
        at: &str,
        scope: &AccountScope,
        budget: std::time::Duration,
    ) -> Result<AccountSchedule, StoreError> {
        let (user, at, scope) = (user.to_owned(), at.to_owned(), scope.clone());
        let (known_gone, skipped) = (self.known_gone.clone(), Arc::clone(&self.skipped));
        self.cache
            .within(budget, move |store| {
                let gone = std::cell::RefCell::new(Vec::new());
                let schedule = store.due_account_schedule(
                    &user,
                    &at,
                    TrafficPolicy::DM_ACTIVE_WINDOW,
                    |target| {
                        if !scope.target(target) {
                            return false;
                        }
                        match known_gone.as_ref().and_then(|rule| rule.gone(target)) {
                            Some(reason) => {
                                skipped.count(reason);
                                gone.borrow_mut().push(target.channel_id.clone());
                                false
                            }
                            None => true,
                        }
                    },
                )?;
                let gone = gone.into_inner();
                if !gone.is_empty() {
                    store.forget_mentions(&user, &gone, &at)?;
                }
                Ok(schedule)
            })
            .await
    }
    async fn withheld(&self, user: &str, channel: &str) -> Result<bool, StoreError> {
        let (user, channel) = (user.to_owned(), channel.to_owned());
        self.cache
            .read(move |store| {
                Ok(store.target_sync_withheld(&user, &channel)?
                    || (store.has_execution_restrictions()?
                        && !store.target_execution_scope_known(&user, &channel)?))
            })
            .await
    }
    async fn skipped_withheld(&self, user: &str, channels: &[String]) -> Result<(), StoreError> {
        let (user, channels) = (user.to_owned(), channels.to_vec());
        self.cache
            .write(move |store| store.forget_mentions(&user, &channels, &now_iso()))
            .await
    }
    async fn attempt(&self, user: &str, channel: &str, at: &str) -> Result<(), StoreError> {
        let (user, channel, at) = (user.to_owned(), channel.to_owned(), at.to_owned());
        self.cache
            .write(move |store| store.record_account_attempt(&user, &channel, &at))
            .await
    }
    async fn save_page(
        &self,
        user: &str,
        channel: &str,
        messages: Vec<Message>,
        checkpoint: TargetCheckpoint,
    ) -> Result<(), StoreError> {
        let (user, channel) = (user.to_owned(), channel.to_owned());
        self.cache
            .write(move |store| store.save_account_page(&user, &channel, &messages, &checkpoint))
            .await
    }
    async fn fail(
        &self,
        user: &str,
        channel: &str,
        at: &str,
        error: &Value,
    ) -> Result<(), StoreError> {
        let (user, channel, at, error) = (
            user.to_owned(),
            channel.to_owned(),
            at.to_owned(),
            error.clone(),
        );
        self.cache
            .write(move |store| store.fail_account_target(&user, &channel, &at, &error))
            .await
    }
    async fn cancelled(&self, job: &str) -> Result<bool, StoreError> {
        let job = job.to_owned();
        self.cache
            .read(move |store| store.account_cancel_requested(&job))
            .await
    }
    async fn progress(&self, job: &AccountJob) -> Result<(), StoreError> {
        let job = job.clone();
        self.cache
            .write(move |store| store.save_account_job(&job))
            .await
    }
}

struct DiscordAccountSource {
    client: SharedDiscordClient,
    channels: Arc<ChannelDirectory>,
}

#[async_trait::async_trait]
trait GuildInventorySource: Send + Sync {
    async fn guild_page(&self, after: Option<String>) -> Result<Vec<Guild>, PageError>;
}

#[async_trait::async_trait]
impl GuildInventorySource for DiscordAccountSource {
    async fn guild_page(&self, after: Option<String>) -> Result<Vec<Guild>, PageError> {
        let request = DiscordRequest::ListGuilds {
            limit: 200,
            before: None,
            after,
        };
        let raw = self.client.execute_for_background(&request).await?;
        serde_json::from_value(raw).map_err(|_|PageError::Target(json!({"code":"invalid_response","retryable":false,"operation":request.bucket_key()})))
    }
}

#[cfg(test)]
struct GuildInventory {
    guilds: Vec<Guild>,
    exhausted: bool,
    resume_after: Option<String>,
    error: Option<Value>,
}

#[cfg(test)]
async fn collect_guild_inventory(
    source: &dyn GuildInventorySource,
    store: &Store,
    job: &str,
    budget: &mut HttpAttemptBudget,
) -> Result<GuildInventory, AccountSyncError> {
    let mut result = GuildInventory {
        guilds: vec![],
        exhausted: false,
        resume_after: None,
        error: None,
    };
    let mut seen = std::collections::HashSet::new();
    for _ in 0..1000 {
        if store.account_cancel_requested(job)? {
            return Ok(result);
        }
        if !budget.reserve(1) {
            result.error = Some(json!({"code":"discovery_http_budget_exhausted","retryable":true}));
            return Ok(result);
        }
        let page = source.guild_page(result.resume_after.clone()).await;
        if store.account_cancel_requested(job)? {
            return Ok(result);
        }
        let page = match page {
            Ok(page) => page,
            Err(error) => {
                result.error = Some(error.into_payload());
                return Ok(result);
            }
        };
        let invalid = page.len() > 200
            || page.iter().any(|guild| {
                let id = snowflake(&guild.id);
                id.is_none()
                    || !seen.insert(guild.id.clone())
                    || result
                        .resume_after
                        .as_deref()
                        .is_some_and(|after| id <= snowflake(after))
            });
        if invalid {
            result.error = Some(
                json!({"code":"invalid_response","retryable":false,"message":"guild inventory page has invalid identifiers, cursor progression, or duplicates"}),
            );
            return Ok(result);
        }
        let exhausted = page.len() < 200;
        if let Some(high) = page.iter().max_by_key(|guild| snowflake(&guild.id)) {
            result.resume_after = Some(high.id.clone());
        }
        result.guilds.extend(page);
        if exhausted {
            result.exhausted = true;
            result.resume_after = None;
            return Ok(result);
        }
    }
    result.error = Some(json!({"code":"inventory_page_limit","retryable":true}));
    Ok(result)
}
#[async_trait::async_trait]
impl AccountSource for DiscordAccountSource {
    fn budget_refusal(&self) -> Option<std::time::Duration> {
        self.client.background_budget_refusal()
    }

    async fn page(&self, target: &AccountTarget, limit: u8) -> Result<Vec<Message>, PageError> {
        let request = message_page_request(target, limit);
        let raw = self.client.execute_for_background(&request).await?;
        let array=raw.as_array().ok_or_else(||PageError::Target(json!({"code":"invalid_response","retryable":false,"message":"message page is not an array"})))?;
        let mut messages = Vec::new();
        for value in array {
            messages.push(
                parse_message(value.clone())
                    .map_err(|error| PageError::Target(error.error_payload()))?,
            );
        }
        Ok(messages)
    }
}

/// Where a target's next page starts, as the web client pages a channel:
/// the newest page first, then `before=` the oldest message seen, and
/// `after=` only from a message already seen.
enum PageCursor<'a> {
    /// No cursor in the lane: the channel's newest page.
    Newest,
    Before(&'a str),
    After(&'a str),
}

impl<'a> PageCursor<'a> {
    fn of(target: &'a AccountTarget) -> Self {
        let cursor = if target.next_direction == "backfill" {
            target.backfill_before.as_deref().map(Self::Before)
        } else {
            target.increment_after.as_deref().map(Self::After)
        };
        cursor.unwrap_or(Self::Newest)
    }
}

fn message_page_request(target: &AccountTarget, limit: u8) -> DiscordRequest {
    let (before, after) = match PageCursor::of(target) {
        PageCursor::Newest => (None, None),
        PageCursor::Before(id) => (Some(id.to_owned()), None),
        PageCursor::After(id) => (None, Some(id.to_owned())),
    };
    DiscordRequest::GetMessages {
        channel_id: target.channel_id.clone(),
        limit,
        before,
        after,
        around: None,
    }
}

/// Persist a pending job before the application spawns its worker.
pub(crate) fn create_account_job(store: &Store, id: &str, user: &str) -> Result<Value, StoreError> {
    let at = now_iso();
    let job = AccountJob {
        job_id: id.into(),
        account_user_id: user.into(),
        generation: String::new(),
        status: "pending".into(),
        created_at: at.clone(),
        updated_at: at,
        cancel_requested: false,
        progress: json!({"job_id":id,"scope":"account","account_user_id":user,"status":"pending","complete":false}),
    };
    store.save_account_job(&job)?;
    Ok(job.progress)
}

/// Observe inventory and perform one fair bounded retrieval round.
///
/// The job's time budget bounds Discord requests only: none starts after the
/// deadline and an unfinished one is abandoned at it. A response that arrived
/// in time is validated and committed under `cache`'s write budget even when
/// the deadline passes meanwhile; the job pauses afterwards.
///
/// Every cache access runs off the async runtime under `cache`'s budgets. A
/// retryable cache failure (busy cache, expired budget) pauses the job like an
/// expired time budget: the active target records the retryable failure and no
/// cursor advances past what was persisted.
pub(crate) async fn run_account_sync(
    client: SharedDiscordClient,
    channels: Arc<ChannelDirectory>,
    cache: JobCache,
    mut job: AccountJobHandle,
    user: String,
    mut options: AccountSyncOptions,
) -> Result<Value, AccountSyncError> {
    let started = std::time::Instant::now();
    let id = job.job_id().to_owned();
    tracing::info!(
        job_id = id.as_str(),
        max_targets = options.max_targets,
        max_discovery_http_requests = options.max_discovery_http_requests,
        max_body_http_requests = options.max_body_http_requests,
        max_messages = options.max_messages,
        max_duration_seconds = options.max_duration_seconds,
        refresh_inventory = options.refresh_inventory,
        thread_discovery = options.traffic.thread_discovery.name(),
        "account sync started"
    );
    let budget = options
        .execution_timeout
        .unwrap_or_else(|| std::time::Duration::from_secs(options.max_duration_seconds.into()));
    options.execution_deadline = Some(tokio::time::Instant::now() + budget);
    let source = DiscordAccountSource { client, channels };
    let result =
        run_account_sync_inner(&source, cache.clone(), id.clone(), user.clone(), options).await;
    job.settle(match &result {
        Ok(report) => report.clone(),
        Err(error) => json!({"job_id":id,"scope":"account","account_user_id":user,"status":if pauses_job(&error.data) {"paused"} else {"failed"},"error":error.data,"complete":false}),
    });
    if let Err(error) = &result {
        persist_interruption(&cache, &id, &error.data).await;
    }
    log_account_sync_outcome(&id, &result, started.elapsed());
    result
}

/// Retry delays of a terminal record that met a busy cache.
const SETTLE_BACKOFF: (std::time::Duration, std::time::Duration) = (
    std::time::Duration::from_millis(100),
    std::time::Duration::from_secs(5),
);

/// Record the interruption durably, retrying retryable cache failures with
/// backoff within the cache's settle window. A record still missing at the
/// next startup is normalized by `interrupt_account_jobs`.
async fn persist_interruption(cache: &JobCache, id: &str, error: &Value) {
    let window_end = tokio::time::Instant::now() + cache.settle_window();
    let (mut delay, max_delay) = SETTLE_BACKOFF;
    loop {
        let (job, data) = (id.to_owned(), error.clone());
        let failure = match cache
            .write(move |store| record_interruption(store, &job, &data))
            .await
        {
            Ok(()) => return,
            Err(failure) => failure,
        };
        if !failure.retryable() || tokio::time::Instant::now() + delay >= window_end {
            tracing::warn!(
                job_id = id,
                code = failure.code(),
                "account sync interruption not recorded"
            );
            return;
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(max_delay);
    }
}

/// Whether an error leaves the job resumable (`paused`) rather than `failed`.
fn pauses_job(error: &Value) -> bool {
    error["retryable"] == true
}

/// Mark the job's discovery interrupted and settle the job as paused or failed.
fn record_interruption(store: &Store, id: &str, error: &Value) -> Result<(), StoreError> {
    let reason = error["code"].as_str().unwrap_or("failed");
    store.interrupt_account_inventory(&inventory_generation(id), &now_iso(), reason)?;
    let Some(mut job) = store.account_job(id)? else {
        return Ok(());
    };
    let paused = pauses_job(error);
    if paused {
        if let Some(channel) = job.progress["active_channel_id"].as_str() {
            store.fail_account_target(&job.account_user_id, channel, &now_iso(), error)?;
        }
    }
    job.status = if paused { "paused" } else { "failed" }.into();
    job.updated_at = now_iso();
    job.progress["status"] = json!(job.status);
    job.progress["error"] = error.clone();
    job.progress["as_of"] = json!(job.updated_at);
    store.save_account_job(&job)
}

/// Counts and status only: no target IDs, names or content.
fn log_account_sync_outcome(
    job_id: &str,
    result: &Result<Value, AccountSyncError>,
    elapsed: std::time::Duration,
) {
    let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
    match result {
        Ok(report) => {
            let status = report["status"].as_str().unwrap_or("unknown");
            let attempted = report["attempted"].as_u64();
            let synced = report["synced"].as_u64();
            let failed = report["failures_total"].as_u64();
            match status {
                "paused" => tracing::info!(
                    job_id,
                    status,
                    elapsed_ms,
                    attempted,
                    synced,
                    failed,
                    "account sync paused"
                ),
                "cancelled" => tracing::info!(
                    job_id,
                    status,
                    elapsed_ms,
                    attempted,
                    synced,
                    failed,
                    "account sync cancelled"
                ),
                _ => tracing::info!(
                    job_id,
                    status,
                    elapsed_ms,
                    attempted,
                    synced,
                    failed,
                    "account sync finished"
                ),
            }
        }
        Err(error) => {
            let code = error.data["code"].as_str().unwrap_or("unknown");
            let http_status = error.data["http_status"].as_u64();
            let discord_code = error.data["discord_code"].as_i64();
            if pauses_job(&error.data) {
                tracing::info!(
                    job_id,
                    status = "paused",
                    elapsed_ms,
                    code,
                    http_status,
                    discord_code,
                    "account sync paused"
                );
            } else {
                tracing::warn!(
                    job_id,
                    status = "failed",
                    elapsed_ms,
                    code,
                    http_status,
                    discord_code,
                    "account sync failed"
                );
            }
        }
    }
}

async fn run_account_sync_inner(
    source: &DiscordAccountSource,
    cache: JobCache,
    id: String,
    user: String,
    options: AccountSyncOptions,
) -> Result<Value, AccountSyncError> {
    let job_id = id.clone();
    let job = cache
        .read(move |store| store.account_job(&job_id))
        .await?
        .ok_or_else(|| AccountSyncError {
            data: json!({"code":"unknown_job","retryable":false}),
        })?;
    if job.account_user_id != user {
        return Err(AccountSyncError {
            data: json!({"code":"account_mismatch","retryable":false}),
        });
    }
    let owner = user.clone();
    let (mut job, options) = cache
        .write(move |store| {
            let (mut job, mut options) = (job, options);
            merge_persistent_exclusions(store, &owner, &mut options)?;
            job.progress["target_scope"] = json!(options.scope);
            job.progress["identity_http_attempt_upper_bound"] =
                json!(options.identity_http_reservation);
            job.progress["budgets"] = options.budgets();
            store.save_account_job(&job)?;
            Ok((job, options))
        })
        .await?;
    let state = SqliteAccountState {
        known_gone: options.known_gone.clone(),
        ..SqliteAccountState::new(cache.clone())
    };
    // A live session keeps an existing inventory current; explicit channel
    // scopes keep their tasks, and an account without an inventory discovers.
    let mut session_inventory = options
        .session_inventory
        .clone()
        .filter(|_| options.refresh_inventory && options.scope.channel_ids.is_none());
    if session_inventory.is_some() {
        let owner = user.clone();
        let inventory = cache
            .read(move |store| store.account_inventory(&owner))
            .await?;
        session_inventory = session_inventory.filter(|_| inventory.is_some());
    }
    let refresh =
        options.refresh_inventory && session_inventory.is_none() && !state.cancelled(&id).await?;
    let fresh_since = if refresh {
        fresh_inventory_cycle(&cache, &user, &options).await?
    } else {
        None
    };
    let mut refresh_in_progress = false;
    if refresh && fresh_since.is_none() {
        job.status = "running".into();
        job.updated_at = now_iso();
        state.progress(&job).await?;
        let discovery = discover_inventory(source, &cache, &id, &user, &options).await?;
        job.generation = discovery.generation;
        refresh_in_progress = discovery.cycle_in_progress;
    } else {
        let owner = user.clone();
        if let Some(inventory) = cache
            .read(move |store| store.account_inventory(&owner))
            .await?
        {
            job.generation = inventory.generation;
        }
    }
    let refresh_skipped = session_inventory.or(fresh_since.map(|cycle| cycle.report()));
    if let Some(skipped) = &refresh_skipped {
        tracing::info!(
            job_id = id.as_str(),
            last_refreshed_at = skipped["last_refreshed_at"].as_str(),
            reason = skipped["reason"].as_str(),
            listing_retry_at = skipped["listing_retry_at"].as_str(),
            "account inventory refresh skipped"
        );
    }
    let inbox = match &options.mentions_inbox {
        Some(policy) if !state.cancelled(&id).await? => {
            let poll = poll_mentions_inbox(source, &cache, &id, &user, policy);
            Some(match options.execution_deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, poll)
                    .await
                    .unwrap_or_else(|_| {
                        Ok(json!({"status":"paused","reason":"job_deadline_reached"}))
                    })?,
                None => poll.await?,
            })
        }
        _ => None,
    };
    let mut job = run_round(&state, source, job, &options).await?;
    let report = &mut job.progress;
    if let Some(inbox) = inbox {
        report["mentions_inbox"] = inbox;
    }
    report["inventory_refresh_skipped"] = json!(refresh_skipped);
    report["skipped_known_gone"] = state.skipped.report();
    // Normal progress of a cycle split across rounds, not a reason to raise budgets.
    report["inventory_refresh_in_progress"] = json!(refresh_in_progress);
    report["budgets"] = options.budgets();
    let (owner, stale_after) = (user.clone(), options.traffic.inventory_refresh_interval);
    report["coverage"] = cache
        .read(move |store| account_coverage(store, &owner, stale_after))
        .await?;
    // The terminal status is written once, in the complete record.
    state.progress(&job).await?;
    Ok(job.progress)
}

/// Read the mentions inbox before the round, so channels with new mentions
/// are read in it. Only a rejected credential stops the job.
async fn poll_mentions_inbox(
    source: &DiscordAccountSource,
    cache: &JobCache,
    id: &str,
    user: &str,
    policy: &crate::mentions_inbox::MentionsInboxPolicy,
) -> Result<Value, AccountSyncError> {
    let inbox = crate::mentions_inbox::DiscordMentions::new(
        Arc::clone(&source.client),
        Arc::clone(&source.channels),
    );
    let report = crate::mentions_inbox::poll(&inbox, cache, user, policy)
        .await
        .map_err(|rejected| AccountSyncError { data: rejected.0 })?;
    tracing::info!(
        job_id = id,
        status = report["status"].as_str(),
        pages = report["pages"].as_u64(),
        mentions_new = report["mentions_new"].as_u64(),
        stored = report["stored"].as_u64(),
        channels_marked = report["channels_marked"].as_u64(),
        channels_enrolled = report["channels_enrolled"].as_u64(),
        "mentions inbox polled"
    );
    Ok(report)
}

/// Round progress is logged after this many attempted targets.
const PROGRESS_LOG_TARGETS: u32 = 10;

/// Run one round and return the job with its outcome in `progress`. The
/// terminal status is the caller's to record, with the job's own fields.
async fn run_round(
    state: &dyn AccountSyncState,
    source: &dyn AccountSource,
    mut job: AccountJob,
    options: &AccountSyncOptions,
) -> Result<AccountJob, AccountSyncError> {
    let deadline = options.execution_deadline.unwrap_or_else(|| {
        tokio::time::Instant::now()
            + options.execution_timeout.unwrap_or_else(|| {
                std::time::Duration::from_secs(options.max_duration_seconds.into())
            })
    });
    let at = now_iso();
    let ranking = deadline.saturating_duration_since(tokio::time::Instant::now());
    let mut schedule = state
        .targets(&job.account_user_id, &at, &options.scope, ranking)
        .await?;
    let candidates = schedule.len();
    let outside_fair_lane = schedule.outside_fair_lane();
    let mut body_budget = HttpAttemptBudget::new(options.max_body_http_requests);
    let mut selected = 0;
    let mut failures = Vec::new();
    let mut withheld_targets = Vec::new();
    let mut attempted = 0;
    let mut saved = 0;
    let mut messages_saved = 0;
    let mut pause_reason = None;
    job.status = "running".into();
    // A withheld candidate keeps the lane's turn, so its replacement comes from the same lane.
    while let Some(target) = schedule.next_in_turn() {
        if attempted >= options.max_targets {
            break;
        }
        if state.cancelled(&job.job_id).await? {
            job.status = "cancelled".into();
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            job.status = "paused".into();
            break;
        }
        if state
            .withheld(&job.account_user_id, &target.channel_id)
            .await?
        {
            withheld_targets.push(target.channel_id.clone());
            continue;
        }
        selected += 1;
        let remaining_messages = options.max_messages.saturating_sub(messages_saved as u32);
        if tokio::time::Instant::now() >= deadline
            || remaining_messages == 0
            || !body_budget.reserve(1)
        {
            job.status = "paused".into();
            break;
        }
        // Recording an attempt would cost the target its turn for a page never sent.
        if let Some(retry_after) = source.budget_refusal() {
            let refusal = discord_api::DiscordError::BridgeRateLimited { retry_after };
            pause_reason = Some(crate::credential::discord_failure(
                &ApiError::from_discord_error(&refusal, None),
            ));
            job.status = "paused".into();
            break;
        }
        let limit =
            u32::from(options.page_size.min(MAX_MESSAGES_PER_PAGE)).min(remaining_messages) as u8;
        let attempt_at = now_iso();
        state
            .attempt(&job.account_user_id, &target.channel_id, &attempt_at)
            .await?;
        attempted += 1;
        schedule.pass_turn();
        job.progress["active_channel_id"] = json!(target.channel_id);
        job.updated_at = attempt_at.clone();
        state.progress(&job).await?;
        if tokio::time::Instant::now() >= deadline {
            job.status = "paused".into();
            break;
        }
        // A request abandoned at the job's own deadline is not a target failure.
        let Ok(result) = tokio::time::timeout_at(deadline, source.page(&target, limit)).await
        else {
            job.status = "paused".into();
            break;
        };
        if state.cancelled(&job.job_id).await? {
            job.status = "cancelled".into();
            break;
        }
        let page = result.and_then(|messages| {
            validate_page(&target, messages, limit).map_err(PageError::Target)
        });
        match page {
            Ok(messages) => {
                let oldest = messages.last().map(|m| m.id.clone());
                let newest = messages.first().map(|m| m.id.clone());
                let cursor = PageCursor::of(&target);
                // A newest page starts the history below it, as a channel's first read does.
                let newest_page = matches!(cursor, PageCursor::Newest);
                let backfill = newest_page || target.next_direction == "backfill";
                let exhausted = messages.len() < limit as usize;
                let reached_newest = match cursor {
                    PageCursor::Newest => true,
                    PageCursor::After(_) => exhausted,
                    PageCursor::Before(_) => false,
                };
                let history_pending = newest_page
                    || matches!(target.history_status.as_str(), "unfetched" | "partial");
                let page_interval = oldest
                    .as_ref()
                    .zip(newest.as_ref())
                    .map(|(oldest, newest)| match cursor {
                        PageCursor::Before(before) => (
                            oldest.clone(),
                            snowflake(before)
                                .and_then(|before| before.checked_sub(1))
                                .map(|id| id.to_string())
                                .unwrap_or_else(|| newest.clone()),
                        ),
                        PageCursor::After(after) => (
                            snowflake(after)
                                .and_then(|after| after.checked_add(1))
                                .map(|id| id.to_string())
                                .unwrap_or_else(|| oldest.clone()),
                            newest.clone(),
                        ),
                        PageCursor::Newest => (oldest.clone(), newest.clone()),
                    });
                let initial_latest = newest_page && target.increment_after.is_none();
                let high = if backfill && !initial_latest {
                    target.increment_after.clone()
                } else {
                    match (&target.increment_after, newest) {
                        (Some(previous), Some(next)) => {
                            Some(if snowflake(previous) > snowflake(&next) {
                                previous.clone()
                            } else {
                                next
                            })
                        }
                        (previous, next) => next.or_else(|| previous.clone()),
                    }
                };
                let checkpoint = TargetCheckpoint {
                    page_interval,
                    backfill_before: if backfill {
                        oldest.or_else(|| target.backfill_before.clone())
                    } else {
                        target.backfill_before.clone()
                    },
                    increment_after: high,
                    checked_at: now_iso(),
                    next_check_at: if !exhausted || (history_pending && !backfill) {
                        Some(now_iso())
                    } else {
                        Some(
                            (Utc::now() + Duration::minutes(5))
                                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                        )
                    },
                    history_status: if backfill && exhausted {
                        "history_access_unknown".into()
                    } else if history_pending {
                        "partial".into()
                    } else {
                        target.history_status.clone()
                    },
                    next_direction: if !backfill && history_pending {
                        "backfill"
                    } else {
                        "incremental"
                    }
                    .into(),
                    activity_checked_through: reached_newest
                        .then(|| target.known_activity_id.clone())
                        .flatten(),
                };
                let count = messages.len();
                state
                    .save_page(
                        &job.account_user_id,
                        &target.channel_id,
                        messages,
                        checkpoint,
                    )
                    .await?;
                saved += 1;
                messages_saved += count;
            }
            // Not this target's failure: stop the job without recording a gap.
            Err(PageError::CredentialRejected(error)) => {
                return Err(AccountSyncError { data: error });
            }
            // Answered for a replaced token: the target stays due, unblamed.
            Err(PageError::CredentialSuperseded) => {}
            // Never sent: the target stays due, unblamed, and the round waits.
            Err(PageError::BridgeRateLimited(error)) => {
                pause_reason = Some(error);
                job.status = "paused".into();
            }
            Err(PageError::Target(error)) => {
                state
                    .fail(
                        &job.account_user_id,
                        &target.channel_id,
                        &attempt_at,
                        &error,
                    )
                    .await?;
                failures.push(json!({"channel_id":target.channel_id,"error":error}));
            }
        }
        job.updated_at = now_iso();
        job.progress = json!({"job_id":job.job_id,"scope":"account","account_user_id":job.account_user_id,"generation":job.generation,"as_of":job.updated_at,"status":"running","selected_targets":selected,"candidate_targets":candidates,"candidate_targets_outside_fair_lane":outside_fair_lane,"attempted":attempted,"synced":saved,"messages_saved":messages_saved,"failures":failures.iter().take(20).map(failure_summary).collect::<Vec<_>>(),"failures_total":failures.len(),"failures_omitted":failures.len().saturating_sub(20),"complete":false});
        state.progress(&job).await?;
        if attempted % PROGRESS_LOG_TARGETS == 0 {
            tracing::info!(
                job_id = job.job_id.as_str(),
                attempted,
                succeeded = saved,
                failed = failures.len(),
                remaining_due =
                    candidates.saturating_sub(attempted as usize + withheld_targets.len()),
                "account sync progress"
            );
        }
        if job.status == "paused" {
            break;
        }
    }
    if !withheld_targets.is_empty() {
        state
            .skipped_withheld(&job.account_user_id, &withheld_targets)
            .await?;
    }
    if state.cancelled(&job.job_id).await? {
        job.status = "cancelled".into();
    }
    if job.status != "cancelled" && tokio::time::Instant::now() >= deadline {
        job.status = "paused".into();
    }
    if job.status != "cancelled" && job.status != "paused" {
        job.status = if failures.is_empty() && withheld_targets.is_empty() {
            "finished"
        } else {
            "partial"
        }
        .into();
    }
    job.updated_at = now_iso();
    job.progress = json!({"job_id":job.job_id,"scope":"account","account_user_id":job.account_user_id,"generation":job.generation,"as_of":job.updated_at,"status":job.status,"selected_targets":selected,"candidate_targets":candidates,"candidate_targets_outside_fair_lane":outside_fair_lane,"attempted":attempted,"synced":saved,"messages_saved":messages_saved,"failures":failures.iter().take(20).map(failure_summary).collect::<Vec<_>>(),"failures_total":failures.len(),"failures_omitted":failures.len().saturating_sub(20),"cancel_reason":if job.status=="cancelled"{Some("cancellation_requested")}else{None},"resume_cursor":{"account_user_id":job.account_user_id,"generation":job.generation,"source":"persisted_target_checkpoints"},"complete":false});
    job.progress["withheld_count"] = json!(withheld_targets.len());
    job.progress["withheld_targets"] = json!(withheld_targets.iter().take(20).collect::<Vec<_>>());
    job.progress["withheld_omitted"] = json!(withheld_targets.len().saturating_sub(20));
    job.progress["page_complete"] =
        json!(job.status == "finished" && saved == selected && withheld_targets.is_empty());
    job.progress["scope_complete"] = json!(false);
    job.progress["inventory_complete"] = json!(false);
    job.progress["history_complete"] = json!(false);
    job.progress["continuous_coverage"] = json!(false);
    job.progress["target_scope"] = json!(options.scope);
    job.progress["body_http_attempt_upper_bound"] = json!(body_budget.reserved);
    job.progress["identity_http_attempt_upper_bound"] = json!(options.identity_http_reservation);
    job.progress["budget_accounting"] = json!("conservative_maximum_client_retry_reservation");
    job.progress["cancel_actor"] = json!("unknown");
    if let Some(reason) = pause_reason {
        job.progress["pause_reason"] = reason;
    }
    tracing::info!(
        job_id = job.job_id.as_str(),
        status = job.status.as_str(),
        candidates,
        outside_fair_lane,
        attempted,
        succeeded = saved,
        failed = failures.len(),
        withheld = withheld_targets.len(),
        remaining_due = candidates.saturating_sub(attempted as usize + withheld_targets.len()),
        messages_saved,
        "account sync round finished"
    );
    Ok(job)
}

fn snowflake(id: &str) -> Option<u64> {
    id.parse().ok()
}
fn validate_page(
    target: &AccountTarget,
    mut messages: Vec<Message>,
    limit: u8,
) -> Result<Vec<Message>, Value> {
    let mut seen = std::collections::HashSet::new();
    let backfill = target.next_direction == "backfill";
    let invalid = messages.len() > limit as usize
        || messages.iter().any(|message| {
            let id = snowflake(&message.id);
            message.channel_id != target.channel_id
                || id.is_none_or(|id| id == 0)
                || !seen.insert(message.id.clone())
                || (backfill
                    && target
                        .backfill_before
                        .as_deref()
                        .is_some_and(|before| id >= snowflake(before)))
                || (!backfill
                    && target
                        .increment_after
                        .as_deref()
                        .is_some_and(|after| id <= snowflake(after)))
        });
    if invalid {
        return Err(
            json!({"code":"invalid_response","retryable":false,"message":"message page has invalid identity, boundaries, or duplicates"}),
        );
    }
    messages.sort_by_key(|message| std::cmp::Reverse(snowflake(&message.id)));
    Ok(messages)
}

async fn fetch_channels(
    client: &SharedDiscordClient,
    request: DiscordRequest,
) -> Result<Vec<Channel>, PageError> {
    let raw = client.execute_for_background(&request).await?;
    serde_json::from_value(raw).map_err(|_| {
        PageError::Target(
            json!({"code":"invalid_response","retryable":false,"operation":request.bucket_key()}),
        )
    })
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
enum DiscoveryTask {
    GuildPage {
        after: Option<String>,
    },
    Dms,
    GuildChannels {
        guild_id: String,
    },
    Channel {
        channel_id: String,
    },
    Threads {
        parent: Box<Channel>,
        cursor: Option<String>,
    },
}
impl DiscoveryTask {
    fn resource_key(&self) -> String {
        match self {
            Self::GuildPage { .. } => "guild_inventory".into(),
            Self::Dms => "dm_inventory".into(),
            Self::GuildChannels { guild_id } => format!("guild:{guild_id}"),
            Self::Channel { channel_id } => format!("channel:{channel_id}"),
            Self::Threads { parent, .. } => format!("thread_parent:{}", parent.id),
        }
    }
}
#[derive(serde::Serialize, serde::Deserialize)]
struct DiscoveryCheckpoint {
    pending: std::collections::VecDeque<DiscoveryTask>,
    completed_at: Option<String>,
    failures: Vec<Value>,
    #[serde(default)]
    blocked: Vec<String>,
    /// When this cycle started; `None` for a cycle saved before it was recorded.
    #[serde(default)]
    started_at: Option<String>,
    /// Guild or DM listings of this cycle that failed for good, waiting to be retried alone.
    #[serde(default)]
    listing_retry: Option<ListingRetry>,
}

/// Failed guild or DM listings, retried alone once the policy's listing retry
/// interval has passed since the last failure.
#[derive(serde::Serialize, serde::Deserialize)]
struct ListingRetry {
    tasks: Vec<DiscoveryTask>,
    failed_at: String,
}

impl ListingRetry {
    fn is_due(&self, policy: &TrafficPolicy, now: chrono::DateTime<Utc>) -> bool {
        !TrafficPolicy::is_within(&self.failed_at, now, policy.listing_retry_interval())
    }

    fn due_at(&self, policy: &TrafficPolicy) -> Option<String> {
        let failed_at = chrono::DateTime::parse_from_rfc3339(&self.failed_at).ok()?;
        let wait = chrono::Duration::from_std(policy.listing_retry_interval()).ok()?;
        Some((failed_at + wait).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    }

    fn operations(&self) -> Vec<String> {
        self.tasks.iter().map(DiscoveryTask::resource_key).collect()
    }
}

/// A recent discovery cycle that lets a refresh be skipped.
struct FreshCycle {
    /// When the cycle started, or completed for a cycle that did not record its start.
    since: String,
    /// How long the cycle skips refreshes.
    interval: std::time::Duration,
    /// When the cycle's failed listings are retried, and which, if any wait.
    listing_retry: Option<(Option<String>, Vec<String>)>,
}

impl FreshCycle {
    /// The report's `inventory_refresh_skipped` object.
    fn report(&self) -> Value {
        let mut report = json!({
            "reason": "refreshed_within_interval",
            "last_refreshed_at": self.since,
            "refresh_interval_seconds": self.interval.as_secs(),
        });
        if let Some((at, operations)) = &self.listing_retry {
            report["reason"] = json!("listing_retry_pending");
            report["listing_retry_at"] = json!(at);
            report["listing_retry_operations"] = json!(operations);
        }
        report
    }
}

/// What a job does with the retained discovery cycle of its scope.
enum CycleStep {
    /// Skip discovery: the cycle completed within the interval and no listing retry is due.
    Skip(FreshCycle),
    /// Run the unfinished cycle's pending tasks.
    Continue,
    /// Run only the cycle's failed listings, whose retry is due.
    RetryListings,
    /// Start a new cycle.
    Restart,
}

impl DiscoveryCheckpoint {
    /// What to do with this cycle under `policy` at `now`.
    ///
    /// Freshness counts from the cycle's start, so a cycle that took several
    /// rounds is no fresher than its first listing. A completed cycle within
    /// the interval is skipped, except that its failed listings are retried
    /// alone once due. A cycle starts over:
    ///
    /// * once completed and no longer fresh;
    /// * when unfinished and started an interval ago or longer, or its start is
    ///   unknown: finishing it would stamp a fresh completion on listings that old;
    /// * when still crawling thread search after the crawl was turned off:
    ///   finishing it without its thread pages would claim a fresh inventory
    ///   its earlier listings do not give.
    fn step(&self, policy: &TrafficPolicy, now: chrono::DateTime<Utc>) -> CycleStep {
        let crawl_turned_off = policy.thread_discovery == ThreadDiscovery::Off
            && self
                .pending
                .iter()
                .any(|task| matches!(task, DiscoveryTask::Threads { .. }));
        if crawl_turned_off {
            return CycleStep::Restart;
        }
        let since = self.started_at.as_ref().or(self.completed_at.as_ref());
        match (
            since,
            self.completed_at.is_some() && self.pending.is_empty(),
        ) {
            (Some(since), _) if !policy.is_fresh(since, now) => CycleStep::Restart,
            (Some(since), true) => match &self.listing_retry {
                Some(retry) if retry.is_due(policy, now) => CycleStep::RetryListings,
                retry => CycleStep::Skip(FreshCycle {
                    since: since.clone(),
                    interval: policy.inventory_refresh_interval,
                    listing_retry: retry
                        .as_ref()
                        .map(|retry| (retry.due_at(policy), retry.operations())),
                }),
            },
            (Some(_), false) if self.started_at.is_some() => CycleStep::Continue,
            _ => CycleStep::Restart,
        }
    }

    /// A new cycle keeping this one's failures and blocks. A listing whose
    /// retry still waits stays deferred to its retry, so a restart never asks
    /// for it sooner.
    fn restarted(
        mut self,
        scope: &AccountScope,
        policy: &TrafficPolicy,
        now: chrono::DateTime<Utc>,
    ) -> Self {
        let mut next = Self::initial(scope);
        next.failures = std::mem::take(&mut self.failures);
        next.blocked = std::mem::take(&mut self.blocked);
        if let Some(waiting) = self
            .listing_retry
            .filter(|retry| !retry.is_due(policy, now))
        {
            let deferred = waiting.operations();
            let (tasks, pending) = std::mem::take(&mut next.pending)
                .into_iter()
                .partition(|task| deferred.contains(&task.resource_key()));
            next.pending = pending;
            if !tasks.is_empty() {
                next.listing_retry = Some(ListingRetry {
                    tasks: tasks.into(),
                    failed_at: waiting.failed_at,
                });
            }
        }
        next
    }

    /// Queue the failed listings again, reopening the completed cycle.
    fn reopen_failed_listings(&mut self) {
        if let Some(retry) = self.listing_retry.take() {
            self.pending.extend(retry.tasks);
            self.completed_at = None;
        }
    }

    /// Record a listing that failed for good, to be retried alone later.
    fn defer_listing(&mut self, task: DiscoveryTask) {
        let failed_at = now_iso();
        match &mut self.listing_retry {
            Some(retry) => {
                retry.tasks.push(task);
                retry.failed_at = failed_at;
            }
            None => {
                self.listing_retry = Some(ListingRetry {
                    tasks: vec![task],
                    failed_at,
                })
            }
        }
    }

    fn initial(scope: &AccountScope) -> Self {
        let mut pending = std::collections::VecDeque::new();
        if let Some(ids) = &scope.channel_ids {
            pending.extend(
                ids.iter()
                    .filter(|id| !scope.exclude_channel_ids.contains(id))
                    .map(|id| DiscoveryTask::Channel {
                        channel_id: id.clone(),
                    }),
            );
        } else if let Some(ids) = &scope.guild_ids {
            pending.extend(
                ids.iter()
                    .filter(|id| !scope.exclude_guild_ids.contains(id))
                    .map(|id| DiscoveryTask::GuildChannels {
                        guild_id: id.clone(),
                    }),
            );
        } else {
            pending.push_back(DiscoveryTask::GuildPage { after: None });
            if scope.include_dms {
                pending.push_back(DiscoveryTask::Dms);
            }
        }
        Self {
            pending,
            completed_at: None,
            failures: vec![],
            blocked: vec![],
            started_at: Some(now_iso()),
            listing_retry: None,
        }
    }
}

#[async_trait::async_trait]
trait InventorySource: Send + Sync {
    async fn guilds(&self, after: Option<String>) -> Result<Vec<Guild>, PageError>;
    /// A channel list: the account's DMs or one guild's channels.
    async fn channels(&self, request: DiscordRequest) -> Result<Vec<Channel>, PageError>;
    /// One channel's metadata, from the cache when it is known there.
    async fn channel(&self, channel_id: &str) -> Result<Channel, PageError>;
    async fn threads(
        &self,
        parent: &Channel,
        cursor: Option<&str>,
    ) -> Result<crate::thread_listing::ThreadPage, PageError>;
}
#[async_trait::async_trait]
impl InventorySource for DiscordAccountSource {
    async fn guilds(&self, after: Option<String>) -> Result<Vec<Guild>, PageError> {
        self.guild_page(after).await
    }
    async fn channels(&self, request: DiscordRequest) -> Result<Vec<Channel>, PageError> {
        fetch_channels(&self.client, request).await
    }
    async fn channel(&self, channel_id: &str) -> Result<Channel, PageError> {
        Ok(self
            .channels
            .channel(channel_id, discord_api::RequestPriority::Background)
            .await?
            .channel)
    }
    async fn threads(
        &self,
        parent: &Channel,
        cursor: Option<&str>,
    ) -> Result<crate::thread_listing::ThreadPage, PageError> {
        let query = ThreadQuery::discovery(&parent.id, parent.guild_id.as_deref(), cursor)?;
        Ok(DiscordThreadListing::background(Arc::clone(&self.client))
            .list(&query, parent)
            .await?)
    }
}
fn discovery_scope_key(scope: &AccountScope) -> String {
    let mut value = json!(scope);
    for field in [
        "guild_ids",
        "channel_ids",
        "exclude_guild_ids",
        "exclude_channel_ids",
    ] {
        if let Some(ids) = value[field].as_array_mut() {
            ids.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            ids.dedup();
        }
    }
    format!("inventory-v1:{value}")
}
/// The discovery cycle of this job's scope, if it completed recently enough
/// for the job to skip discovery.
async fn fresh_inventory_cycle(
    cache: &JobCache,
    user: &str,
    options: &AccountSyncOptions,
) -> Result<Option<FreshCycle>, AccountSyncError> {
    let (owner, key) = (user.to_owned(), discovery_scope_key(&options.scope));
    let Some(persisted) = cache
        .read(move |store| store.account_discovery_checkpoint(&owner, &key))
        .await?
    else {
        return Ok(None);
    };
    let checkpoint = serde_json::from_value::<DiscoveryCheckpoint>(persisted)
        .map_err(|_| StoreError::Data("invalid persisted discovery checkpoint".into()))?;
    Ok(match checkpoint.step(&options.traffic, Utc::now()) {
        CycleStep::Skip(cycle) => Some(cycle),
        _ => None,
    })
}
/// Whether a failed discovery task is blocked until explicitly resumed.
///
/// Discord denials block only with a resource-scoped Discord code
/// ([`discord_api::error::denies_resource`]); a `403` without one, such as
/// a proxy answer, does not. A rejected credential never reaches here.
fn discovery_requires_explicit_resume(error: &Value) -> bool {
    matches!(
        error["code"].as_str(),
        Some(
            "execution_withheld"
                | "unsupported_scope"
                | "unsupported_filter"
                | "unsupported_channel_kind"
        )
    ) || discord_api::error::denies_resource(error)
}

/// The inventory generation a job's discovery writes; unfinished rows are marked interrupted.
fn inventory_generation(job: &str) -> String {
    format!("inventory:{job}")
}

/// What one job's discovery did.
#[derive(Debug)]
struct DiscoveryRun {
    /// The inventory generation the job wrote.
    generation: String,
    /// Whether the cycle still has tasks for later rounds.
    cycle_in_progress: bool,
}

/// Run queued discovery tasks within the job's budgets, persisting the
/// checkpoint after each task; a failed persist propagates before the next one.
async fn discover_inventory(
    source: &dyn InventorySource,
    cache: &JobCache,
    job: &str,
    user: &str,
    options: &AccountSyncOptions,
) -> Result<DiscoveryRun, AccountSyncError> {
    let deadline = options.execution_deadline.unwrap_or_else(|| {
        tokio::time::Instant::now()
            + options
                .execution_timeout
                .unwrap_or(std::time::Duration::from_secs(u64::from(
                    options.max_duration_seconds,
                )))
    });
    let key = discovery_scope_key(&options.scope);
    let (owner, scope_key) = (user.to_owned(), key.clone());
    let persisted = cache
        .read(move |store| store.account_discovery_checkpoint(&owner, &scope_key))
        .await?;
    let mut checkpoint = match persisted {
        Some(value) => serde_json::from_value::<DiscoveryCheckpoint>(value)
            .map_err(|_| StoreError::Data("invalid persisted discovery checkpoint".into()))?,
        None => DiscoveryCheckpoint::initial(&options.scope),
    };
    let now = Utc::now();
    match checkpoint.step(&options.traffic, now) {
        CycleStep::Restart => {
            checkpoint = checkpoint.restarted(&options.scope, &options.traffic, now);
        }
        CycleStep::RetryListings => checkpoint.reopen_failed_listings(),
        CycleStep::Continue | CycleStep::Skip(_) => {}
    }
    let generation = inventory_generation(job);
    let (owner, started) = (user.to_owned(), generation.clone());
    let (retained_blocks, (excluded_guilds, excluded_channels)) = cache
        .write(move |store| {
            store.begin_account_inventory(&owner, &started, &now_iso())?;
            Ok((
                store.account_discovery_blocked_operations(&owner)?,
                store.account_exclusions(&owner)?,
            ))
        })
        .await?;
    let mut budget = HttpAttemptBudget::new(options.max_discovery_http_requests);
    budget.reserved = options.identity_http_reservation;
    let mut visited = std::collections::HashSet::new();
    let mut budget_blocked = Vec::new();
    let mut tasks = 0_usize;
    let mut failed = 0_usize;
    let mut withheld_tasks = 0_usize;
    while let Some(task) = checkpoint.pending.pop_front() {
        let task_key = serde_json::to_string(&task)
            .map_err(|_| StoreError::Data("invalid discovery task".into()))?;
        let resource_key = task.resource_key();
        if retained_blocks.contains(&resource_key) || checkpoint.blocked.contains(&resource_key) {
            continue;
        }
        let checked_channel = match &task {
            DiscoveryTask::Channel { channel_id } => Some(channel_id.clone()),
            DiscoveryTask::Threads { parent, .. } => Some(parent.id.clone()),
            _ => None,
        };
        let (owner, job_id) = (user.to_owned(), job.to_owned());
        let (target_withheld, cancelled) = cache
            .read(move |store| {
                let withheld = match checked_channel {
                    Some(channel) => store.target_sync_withheld(&owner, &channel)?,
                    None => false,
                };
                Ok((withheld, store.account_cancel_requested(&job_id)?))
            })
            .await?;
        let withheld = target_withheld
            || match &task {
                DiscoveryTask::GuildChannels { guild_id } => excluded_guilds.contains(guild_id),
                DiscoveryTask::Channel { channel_id } => excluded_channels.contains(channel_id),
                DiscoveryTask::Threads { parent, .. } => {
                    excluded_channels.contains(&parent.id)
                        || parent
                            .guild_id
                            .as_ref()
                            .is_some_and(|id| excluded_guilds.contains(id))
                }
                _ => false,
            };
        if withheld {
            withheld_tasks += 1;
            checkpoint.failures.push(json!({"source":"discovery","code":"execution_withheld","retryable":false,"resource":resource_key}));
            checkpoint.blocked.push(resource_key);
            continue;
        }

        if !visited.insert(task_key.clone()) || cancelled {
            checkpoint.pending.push_front(task);
            break;
        }
        // A round that ran tasks before stopping is progress; the cycle continues
        // next round. Only a round that could not run one task is blocked.
        if tokio::time::Instant::now() >= deadline {
            checkpoint.pending.push_front(task);
            if tasks == 0 {
                budget_blocked
                    .push(json!({"code":"execution_time_budget_exhausted","retryable":true}));
            }
            break;
        }
        // Every task is one request, so once one does not fit, none does.
        if !budget.reserve(1) {
            if tasks == 0 {
                budget_blocked.push(json!({"code":"insufficient_discovery_budget","required_http_attempt_upper_bound":discord_api::DiscordClient::max_attempts_per_request(),"configured_http_attempt_cap":options.max_discovery_http_requests,"operation":match &task{DiscoveryTask::Threads{..}=>"threads",_=>"inventory"}}));
            }
            checkpoint.pending.push_front(task);
            break;
        }
        tasks += 1;
        let request = async {
            Ok::<Result<Vec<Channel>, PageError>, AccountSyncError>(match &task {
                DiscoveryTask::GuildPage { after } => match source.guilds(after.clone()).await {
                    Ok(guilds) => {
                        let last = guilds.last().map(|guild| guild.id.clone());
                        if guilds.iter().any(|guild| {
                            guild
                                .id
                                .parse::<u64>()
                                .ok()
                                .filter(|id| {
                                    *id > 0
                                        && after
                                            .as_deref()
                                            .and_then(snowflake)
                                            .is_none_or(|after| *id > after)
                                })
                                .is_none()
                        }) || (guilds.len() == 200
                            && last.as_deref().is_none_or(|last| {
                                snowflake(last).unwrap_or(0)
                                    <= after.as_deref().and_then(snowflake).unwrap_or(0)
                            }))
                        {
                            Err(PageError::Target(
                                json!({"code":"invalid_guild_pagination","retryable":false}),
                            ))
                        } else {
                            for guild in &guilds {
                                if !options.scope.exclude_guild_ids.contains(&guild.id) {
                                    checkpoint.pending.push_back(DiscoveryTask::GuildChannels {
                                        guild_id: guild.id.clone(),
                                    });
                                }
                            }
                            if guilds.len() == 200 {
                                checkpoint
                                    .pending
                                    .push_back(DiscoveryTask::GuildPage { after: last });
                            }
                            Ok(vec![])
                        }
                    }
                    Err(error) => Err(error),
                },
                DiscoveryTask::Dms => source.channels(DiscordRequest::ListUserDmChannels).await,
                DiscoveryTask::GuildChannels { guild_id } => source
                    .channels(DiscordRequest::GetGuildChannels {
                        guild_id: guild_id.clone(),
                    })
                    .await
                    .map(|mut channels| {
                        for channel in &mut channels {
                            channel.guild_id = Some(guild_id.clone());
                        }
                        channels
                    }),
                DiscoveryTask::Channel { channel_id } => source
                    .channel(channel_id)
                    .await
                    .map(|channel| vec![channel]),
                DiscoveryTask::Threads { parent, cursor } => {
                    let (owner, parent_id) = (user.to_owned(), parent.id.clone());
                    if cache
                        .read(move |store| store.target_sync_withheld(&owner, &parent_id))
                        .await?
                    {
                        Err(PageError::Target(
                            json!({"code":"execution_withheld","retryable":false}),
                        ))
                    } else {
                        match source.threads(parent, cursor.as_deref()).await {
                            Ok(page) => {
                                if let Some(cursor) = page.next_cursor {
                                    checkpoint.pending.push_back(DiscoveryTask::Threads {
                                        parent: parent.clone(),
                                        cursor: Some(cursor),
                                    });
                                }
                                if page.search_window_exhausted {
                                    checkpoint.failures.push(json!({"source":"threads","parent_id":parent.id,"code":"search_window_exhausted","retryable":false}));
                                }
                                Ok(page.threads)
                            }
                            Err(error) => Err(error),
                        }
                    }
                }
            })
        };
        // Results persist under the cache's own budget even if the deadline passes meanwhile.
        let Ok(result) = tokio::time::timeout_at(deadline, request).await else {
            return Err(AccountSyncError {
                data: json!({"error_source":"transport","code":"budget_timeout","retryable":true,"complete":false}),
            });
        };
        match result? {
            Ok(mut channels) => {
                // The whole DM list, as list_dms answers it, before scope filtering.
                let dm_list: Option<Vec<DmView>> = matches!(task, DiscoveryTask::Dms).then(|| {
                    channels
                        .iter()
                        .filter(|channel| matches!(channel.kind, 1 | 3))
                        .map(DmView::from)
                        .collect()
                });
                channels.retain(|channel| options.scope.channel(channel));
                for channel in &channels {
                    if options.traffic.thread_discovery == ThreadDiscovery::On
                        && options.scope.include_threads
                        && !matches!(task, DiscoveryTask::Threads { .. })
                        && matches!(channel.kind, 0 | 5 | 15 | 16)
                    {
                        checkpoint.pending.push_back(DiscoveryTask::Threads {
                            parent: Box::new(channel.clone()),
                            cursor: None,
                        });
                    }
                }
                let (owner, observed) = (user.to_owned(), generation.clone());
                cache
                    .write(move |store| {
                        for channel in &channels {
                            store.upsert_channel(channel)?;
                        }
                        let at = now_iso();
                        if let Some(dms) = &dm_list {
                            store.save_dm_list_snapshot(&owner, dms, &at)?;
                        }
                        store.observe_account_targets(&owner, &observed, &channels, &at)
                    })
                    .await?;
            }
            // Not this resource's failure: keep the task first in line and stop.
            Err(PageError::CredentialRejected(error)) => {
                checkpoint.pending.push_front(task);
                let (owner, scope_key, saved) = (user.to_owned(), key.clone(), json!(checkpoint));
                cache
                    .write(move |store| {
                        store.save_account_discovery_checkpoint(
                            &owner,
                            &scope_key,
                            &saved,
                            &now_iso(),
                        )
                    })
                    .await?;
                return Err(AccountSyncError { data: error });
            }
            // Answered for a replaced token: retried first, blamed for nothing.
            Err(PageError::CredentialSuperseded) => checkpoint.pending.push_front(task),
            // Never sent: retried first next round, blamed for nothing.
            Err(PageError::BridgeRateLimited(error)) => {
                checkpoint.pending.push_front(task);
                budget_blocked.push(error);
                break;
            }
            Err(PageError::Target(error)) => {
                failed += 1;
                let (guild_id, channel_id, parent_id) = match &task {
                    DiscoveryTask::GuildChannels { guild_id } => {
                        (Some(guild_id.as_str()), None, None)
                    }
                    DiscoveryTask::Channel { channel_id } => {
                        (None, Some(channel_id.as_str()), None)
                    }
                    DiscoveryTask::Threads { parent, .. } => {
                        (parent.guild_id.as_deref(), None, Some(parent.id.as_str()))
                    }
                    _ => (None, None, None),
                };
                checkpoint.failures.push(json!({"source":"discovery","guild_id":guild_id,"channel_id":channel_id,"parent_id":parent_id,"resource":resource_key,"task":task,"error":error}));
                let retried = if discovery_requires_explicit_resume(&error) {
                    checkpoint.blocked.push(resource_key);
                    false
                } else if error["retryable"].as_bool() == Some(true) {
                    checkpoint.pending.push_back(task.clone());
                    true
                } else {
                    false
                };
                if !retried && matches!(task, DiscoveryTask::GuildPage { .. } | DiscoveryTask::Dms)
                {
                    checkpoint.defer_listing(task);
                }
            }
        }
        checkpoint.failures.truncate(100);
        let (owner, scope_key, saved) = (user.to_owned(), key.clone(), json!(checkpoint));
        cache
            .write(move |store| {
                store.save_account_discovery_checkpoint(&owner, &scope_key, &saved, &now_iso())
            })
            .await?;
    }
    if checkpoint.pending.is_empty() && checkpoint.completed_at.is_none() {
        checkpoint.completed_at = Some(now_iso());
    }
    let mut discovery = json!({"scope":"account","complete":false,"target_scope":options.scope,"discovery_http_attempt_upper_bound":budget.reserved,"budget_accounting":"conservative_maximum_client_retry_reservation","discovery_cycle_completed_at":checkpoint.completed_at,"pending_discovery_operations":checkpoint.pending.len(),"discovery_checkpoint_scope":key,"failures":checkpoint.failures,"budget_blocked":budget_blocked,"inventory_refresh_in_progress":!checkpoint.pending.is_empty(),"reasons":["inventory_discovery_not_proven_exhaustive","thread_search_index_not_exhaustive","history_permissions_not_verified"]});
    let (owner, job_id, finished, saved) = (
        user.to_owned(),
        job.to_owned(),
        generation.clone(),
        json!(checkpoint),
    );
    cache
        .write(move |store| {
            store.save_account_discovery_checkpoint(&owner, &key, &saved, &now_iso())?;
            discovery["cancelled"] = json!(store.account_cancel_requested(&job_id)?);
            discovery["blocked_discovery_resources"] =
                json!(store.account_discovery_blocked_operations(&owner)?);
            store.finish_account_inventory(&finished, &now_iso(), &discovery)
        })
        .await?;
    tracing::info!(
        job_id = job,
        tasks,
        http_attempt_upper_bound = budget.reserved,
        failures = failed,
        withheld = withheld_tasks,
        pending = checkpoint.pending.len(),
        budget_blocked = budget_blocked.len(),
        cycle_complete = checkpoint.completed_at.is_some(),
        "account discovery finished"
    );
    Ok(DiscoveryRun {
        generation,
        cycle_in_progress: !checkpoint.pending.is_empty(),
    })
}

fn failure_summary(failure: &Value) -> Value {
    let error = failure.get("error").unwrap_or(failure);
    json!({"source":failure["source"].as_str().map(|s|s.chars().take(64).collect::<String>()),"channel_id":failure["channel_id"].as_str(),"guild_id":failure["guild_id"].as_str(),"parent_id":failure["parent_id"].as_str(),"error":{"code":error["code"].as_str().map(|s|s.chars().take(128).collect::<String>()),"error_source":error["error_source"].as_str(),"http_status":error["http_status"].as_u64(),"retryable":error["retryable"].as_bool(),"retry_after_ms":error["retry_after_ms"].as_u64(),"message":error["message"].as_str().map(|s|s.chars().take(256).collect::<String>())}})
}

fn inventory_summary(inventory: &AccountInventory) -> Value {
    let discovery = &inventory.discovery;
    let inventory_errors = discovery["inventory_errors"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let displayed_inventory_errors: Vec<_> = inventory_errors
        .iter()
        .take(20)
        .filter_map(Value::as_str)
        .map(|s| s.chars().take(256).collect::<String>())
        .collect();
    let failures = discovery["failures"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let displayed: Vec<_> = failures.iter().take(20).map(failure_summary).collect();
    let reasons: Vec<_> = discovery["reasons"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .take(16)
        .filter_map(Value::as_str)
        .map(|s| s.chars().take(256).collect::<String>())
        .collect();
    json!({"generation":inventory.generation,"account_user_id":inventory.account_user_id,"started_at":inventory.started_at,"refreshed_at":inventory.refreshed_at,"status":inventory.status,"discovery":{"interruption":discovery["interruption"].as_str(),"interrupted_at":discovery["interrupted_at"].as_str(),"source":discovery["source"].as_str(),"partial":discovery["partial"].as_bool(),"inventory_errors":displayed_inventory_errors,"inventory_errors_total":inventory_errors.len(),"inventory_errors_omitted":inventory_errors.len().saturating_sub(20),"complete":false,"cancelled":discovery["cancelled"].as_bool(),"guilds_observed":discovery["guilds_observed"].as_u64(),"guild_inventory_exhausted":discovery["guild_inventory_exhausted"].as_bool(),"failures_total":failures.len(),"failures":displayed,"failures_omitted":failures.len().saturating_sub(20),"pending_discovery_operations":discovery["pending_discovery_operations"].as_u64(),"discovery_cycle_completed_at":discovery["discovery_cycle_completed_at"],"blocked_discovery_resource_count":discovery["blocked_discovery_resources"].as_array().map(Vec::len),"budget_blocked":discovery["budget_blocked"].as_array().map(|entries|entries.iter().take(20).cloned().collect::<Vec<_>>()),"inventory_refresh_in_progress":discovery["inventory_refresh_in_progress"].as_bool(),"thread_resume_cursor_count":discovery["thread_resume_cursors"].as_object().map(|map|map.len()),"reasons":reasons}})
}

fn coverage_summary(
    store: &Store,
    user: &str,
    guild: Option<&str>,
    channel: Option<&str>,
    as_of: &str,
    stale_after: std::time::Duration,
) -> Result<Value, StoreError> {
    let counts = store.account_target_counts(user, guild, channel, as_of)?;
    let (gap_observations, unresolved_gaps) = store.account_gap_counts(user, guild, channel)?;
    let excluded_count = store.account_excluded_target_count(user, guild, channel)?;
    let inventory = store.account_inventory(user)?;
    let inventory_at = inventory
        .as_ref()
        .and_then(|entry| entry.refreshed_at.clone());
    let stale = inventory_at
        .as_deref()
        .is_none_or(|at| !TrafficPolicy::is_within(at, Utc::now(), stale_after));
    let scope = if channel.is_some() {
        "channel"
    } else if guild.is_some() {
        "guild"
    } else {
        "account"
    };
    Ok(
        json!({"observation_consistency":"sequential_cache_reads","as_of_basis":"inspection_started_at","scope":scope,"target_scope":{"guild_id":guild,"channel_id":channel},"account_user_id":user,"as_of":as_of,"inventory_updated_at":inventory_at,"inventory_stale":stale,"inventory_initialized":inventory.is_some(),"inventory":inventory.as_ref().map(inventory_summary),"targets_total":counts.total,"target_count_basis":"retained_discovered_targets","undiscovered_target_count":null,"enumerated":counts.total,"synced":counts.synced,"unfetched":counts.unfetched,"failed":counts.failed,"blocked":counts.blocked,"due":counts.due,"targets":[],"details_included":false,"has_more":null,"next_cursor":null,"page_complete":true,"scope_complete":false,"inventory_complete":false,"history_complete":false,"continuous_coverage":false,"gap_observations":gap_observations,"unresolved_gaps":unresolved_gaps,"excluded_count":excluded_count,"excluded_count_basis":"retained_discovered_targets","complete":false,"reasons":["account_inventory_not_proven_exhaustive","history_permissions_not_verified","edits_and_deletions_not_continuously_observed"]}),
    )
}

/// Return bounded account summary counts without expanding retained targets;
/// inventory older than `stale_after` is reported stale.
pub(crate) fn account_coverage(
    store: &Store,
    user: &str,
    stale_after: std::time::Duration,
) -> Result<Value, StoreError> {
    coverage_summary(store, user, None, None, &now_iso(), stale_after)
}

/// Return summary counts for the requested guild and channel intersection.
pub(crate) fn account_coverage_scoped(
    store: &Store,
    user: &str,
    guild: Option<&str>,
    channel: Option<&str>,
    stale_after: std::time::Duration,
) -> Result<Value, StoreError> {
    coverage_summary(store, user, guild, channel, &now_iso(), stale_after)
}

/// Return scoped retrieval details with a bounded keyset continuation.
pub(crate) fn account_coverage_page(
    store: &Store,
    user: &str,
    guild: Option<&str>,
    channel: Option<&str>,
    after: Option<&str>,
    limit: u32,
    stale_after: std::time::Duration,
) -> Result<Value, StoreError> {
    let limit = limit.clamp(1, 100);
    let mut report = coverage_summary(store, user, guild, channel, &now_iso(), stale_after)?;
    let generation = report["inventory"]["generation"].as_str();
    let mut page = store.account_target_page(user, guild, channel, after, limit)?;
    let has_more = page.len() > limit as usize;
    page.truncate(limit as usize);
    let next_cursor = if has_more {
        page.last().map(|target| target.channel_id.clone())
    } else {
        None
    };
    let mut entries = Vec::new();
    for target in &page {
        let mut ranges = store.account_target_ranges(&target.channel_id, 20)?;
        let ranges_truncated = ranges.len() > 20;
        ranges.truncate(20);
        let gaps:Vec<_>=ranges.windows(2).map(|pair|json!({"after_message_id":pair[0].to_id,"before_message_id":pair[1].from_id})).collect();
        let body = store.channel_sync(&target.channel_id)?;
        let body_success = body
            .as_ref()
            .and_then(|row| row.body_last_success_at.as_deref());
        let stale = body_success
            .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
            .is_none_or(|at| Utc::now().signed_duration_since(at) > Duration::minutes(5));
        entries.push(json!({"channel_id":target.channel_id,"guild_id":target.guild_id,"present_in_current_inventory":generation==Some(target.generation.as_str()),"first_discovered_at":target.first_discovered_at,"last_checked_at":target.last_checked_at,"account_checkpoint_checked_at":target.last_checked_at,"body_synced":body_success.is_some(),"last_body_success_at":body_success,"metadata_fetched_at":body.as_ref().and_then(|row|row.metadata_fetched_at.as_deref()),"unfetched_since":if body_success.is_none(){Some(&target.first_discovered_at)}else{None},"last_attempt_at":target.last_attempt_at,"next_check_at":target.next_check_at,"stale":stale,"history_status":target.history_status,"next_direction":target.next_direction,"covered_ranges":ranges,"ranges_truncated":ranges_truncated,"gaps":gaps,"covered_from":target.backfill_before,"covered_to":target.increment_after,"remaining_history":{"before_message_id":target.backfill_before,"status":"unknown"},"error":target.last_error.as_ref().map(|error|failure_summary(&json!({"error":error}))["error"].clone())}));
    }
    report["targets"] = json!(entries);
    report["details_included"] = json!(true);
    report["has_more"] = json!(has_more);
    report["next_cursor"] = json!(next_cursor);
    report["limit"] = json!(limit);
    Ok(report)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    };

    const DAY: std::time::Duration = TrafficPolicy::DEFAULT_INVENTORY_REFRESH_INTERVAL;

    /// `run_account_sync` with a channel directory over `store`.
    fn run_sync(
        client: discord_api::DiscordClient,
        store: &Arc<Store>,
        cache: JobCache,
        job: AccountJobHandle,
        user: String,
        options: AccountSyncOptions,
    ) -> impl std::future::Future<Output = Result<Value, AccountSyncError>> {
        let client: SharedDiscordClient = Arc::new(client);
        let channels = Arc::new(ChannelDirectory::new(
            Arc::clone(&client),
            Arc::clone(store),
            DAY,
        ));
        run_account_sync(client, channels, cache, job, user, options)
    }

    struct Source {
        messages: Vec<Message>,
    }
    #[async_trait::async_trait]
    impl AccountSource for Source {
        async fn page(&self, _: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            Ok(self.messages.clone())
        }
    }
    struct State {
        target: AccountTarget,
        saved: Mutex<Vec<TargetCheckpoint>>,
        cancelled: AtomicBool,
        save_failure: bool,
    }
    #[async_trait::async_trait]
    impl AccountSyncState for State {
        async fn targets(
            &self,
            _: &str,
            _: &str,
            scope: &AccountScope,
            _: std::time::Duration,
        ) -> Result<AccountSchedule, StoreError> {
            let targets = vec![self.target.clone()];
            Ok(AccountSchedule::from(
                targets
                    .into_iter()
                    .filter(|t| scope.target(t))
                    .collect::<Vec<_>>(),
            ))
        }
        async fn attempt(&self, _: &str, _: &str, _: &str) -> Result<(), StoreError> {
            Ok(())
        }
        async fn save_page(
            &self,
            _: &str,
            _: &str,
            _: Vec<Message>,
            checkpoint: TargetCheckpoint,
        ) -> Result<(), StoreError> {
            if self.save_failure {
                return Err(StoreError::Data("save failed".into()));
            }
            self.saved.lock().unwrap().push(checkpoint);
            Ok(())
        }
        async fn fail(&self, _: &str, _: &str, _: &str, _: &Value) -> Result<(), StoreError> {
            Ok(())
        }
        async fn cancelled(&self, _: &str) -> Result<bool, StoreError> {
            Ok(self.cancelled.load(Ordering::SeqCst))
        }
        async fn progress(&self, _: &AccountJob) -> Result<(), StoreError> {
            Ok(())
        }
    }
    fn state(cancelled: bool) -> State {
        State {
            target: AccountTarget {
                account_user_id: "me".into(),
                channel_id: "1".into(),
                guild_id: None,
                parent_id: None,
                kind: 1,
                generation: "g".into(),
                first_discovered_at: "2026-01-01".into(),
                last_seen_at: "2026-01-01".into(),
                last_attempt_at: None,
                last_checked_at: None,
                next_check_at: None,
                backfill_before: None,
                increment_after: None,
                history_status: "unfetched".into(),
                next_direction: "backfill".into(),
                last_error: None,
                known_activity_id: None,
            },
            saved: Mutex::new(vec![]),
            cancelled: AtomicBool::new(cancelled),
            save_failure: false,
        }
    }
    fn job() -> AccountJob {
        AccountJob {
            job_id: "j".into(),
            account_user_id: "me".into(),
            generation: "g".into(),
            status: "pending".into(),
            created_at: "2026-01-01".into(),
            updated_at: "2026-01-01".into(),
            cancel_requested: false,
            progress: json!({}),
        }
    }
    struct FairFixtureSource {
        calls: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl AccountSource for FairFixtureSource {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.calls.lock().unwrap().push(target.channel_id.clone());
            if target.channel_id == "3" && target.last_checked_at.is_none() {
                return Ok(vec![]);
            }
            let id = match target.channel_id.as_str() {
                "1" => {
                    target
                        .increment_after
                        .as_deref()
                        .and_then(snowflake)
                        .unwrap_or(100)
                        + 1
                }
                "2" => 20,
                _ => 30,
            };
            Ok(vec![Message {
                id: id.to_string(),
                channel_id: target.channel_id.clone(),
                guild_id: Some("10".into()),
                mentions: if target.channel_id == "2" {
                    vec![discord_api::types::User {
                        id: "9".into(),
                        ..Default::default()
                    }]
                } else {
                    vec![]
                },
                ..Default::default()
            }])
        }
    }
    /// Answers each channel's page from a fixed map; unknown channels are empty.
    struct PagesByChannel(std::collections::HashMap<&'static str, Vec<&'static str>>);
    #[async_trait::async_trait]
    impl AccountSource for PagesByChannel {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            let ids = self.0.get(target.channel_id.as_str()).cloned();
            Ok(ids
                .unwrap_or_default()
                .into_iter()
                .map(|id| Message {
                    id: id.into(),
                    channel_id: target.channel_id.clone(),
                    guild_id: Some("10".into()),
                    ..Default::default()
                })
                .collect())
        }
    }

    #[tokio::test]
    async fn only_a_page_that_reached_the_newest_message_settles_known_activity() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        // Every channel knows activity its pages will not find.
        let channels: Vec<_> = [("1", "900"), ("2", "700"), ("3", "800"), ("4", "950")]
            .into_iter()
            .map(|(id, last)| Channel {
                id: id.into(),
                guild_id: Some("10".into()),
                kind: 0,
                last_message_id: Some(last.into()),
                ..Default::default()
            })
            .collect();
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01T00:00:00Z")
            .unwrap();
        let held = |direction: &str| TargetCheckpoint {
            backfill_before: Some("300".into()),
            increment_after: Some("500".into()),
            checked_at: "2026-01-01T00:00:00Z".into(),
            next_check_at: None,
            history_status: "partial".into(),
            next_direction: direction.into(),
            page_interval: None,
            activity_checked_through: None,
        };
        // 1: an empty incremental page. 2: a full incremental page. 3: never
        // read, its newest page. 4: an empty backfill page.
        store
            .advance_account_target("9", "1", &held("incremental"))
            .unwrap();
        store
            .advance_account_target("9", "2", &held("incremental"))
            .unwrap();
        store
            .advance_account_target("9", "4", &held("backfill"))
            .unwrap();
        let source = PagesByChannel(
            [("2", vec!["600"]), ("3", vec!["500"])]
                .into_iter()
                .collect(),
        );
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let options = AccountSyncOptions {
            max_targets: 4,
            page_size: 1,
            refresh_inventory: false,
            ..Default::default()
        };
        let mut job = job();
        job.account_user_id = "9".into();
        let report = run_round(&state, &source, job, &options)
            .await
            .unwrap()
            .progress;
        assert_eq!(report["synced"], 4, "{report}");
        let checked = store
            .account_discovery_checkpoint("9", "activity-checked-v1")
            .unwrap()
            .unwrap();
        assert_eq!(
            checked["checked"],
            json!({"1": "900", "3": "800"}),
            "a full incremental page and a backfill page did not reach the newest message"
        );
    }

    #[tokio::test]
    async fn fair_round_finds_quiet_old_mention_and_rechecks_initial_empty_target() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = (1..=3)
            .map(|id| Channel {
                id: id.to_string(),
                guild_id: Some("10".into()),
                kind: 0,
                ..Default::default()
            })
            .collect();
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = FairFixtureSource {
            calls: Mutex::new(vec![]),
        };
        let options = AccountSyncOptions {
            max_targets: 1,
            page_size: 1,
            refresh_inventory: false,
            ..Default::default()
        };
        for _ in 0..3 {
            let mut job = job();
            job.account_user_id = "9".into();
            run_round(&state, &source, job, &options).await.unwrap();
        }
        assert_eq!(*source.calls.lock().unwrap(), vec!["1", "2", "3"]);
        let quiet = store.get_message("20").unwrap().unwrap();
        let message = quiet.known_view().unwrap();
        assert_eq!(message.mentions[0].id, "9");
        let empty = store
            .account_targets("9")
            .unwrap()
            .into_iter()
            .find(|target| target.channel_id == "3")
            .unwrap();
        assert!(empty.last_checked_at.is_some());
        assert!(empty.increment_after.is_none());
        assert!(empty.backfill_before.is_none());
        store
            .save_account_page(
                "9",
                "3",
                &[],
                &TargetCheckpoint {
                    page_interval: None,
                    activity_checked_through: None,
                    backfill_before: None,
                    increment_after: None,
                    checked_at: empty.last_checked_at.unwrap(),
                    next_check_at: Some("2026-01-01".into()),
                    history_status: empty.history_status,
                    next_direction: empty.next_direction,
                },
            )
            .unwrap();
        // Make only the previously empty channel eligible after its periodic deadline.
        let options = AccountSyncOptions {
            scope: AccountScope {
                channel_ids: Some(vec!["3".into()]),
                ..Default::default()
            },
            ..options
        };
        let mut job = job();
        job.account_user_id = "9".into();
        run_round(&state, &source, job, &options).await.unwrap();
        assert!(store.get_message("30").unwrap().is_some());
    }

    struct RestrictionDuringRoundSource {
        store: Arc<Store>,
        calls: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl AccountSource for RestrictionDuringRoundSource {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.calls.lock().unwrap().push(target.channel_id.clone());
            if target.channel_id == "1" {
                self.store
                    .record_account_gap(&discord_store::sqlite::account::AccountGapOutcome {
                        account_user_id: "9",
                        channel_id: "2",
                        layer: "orchestration_approval",
                        status: "cancelled",
                        reason: "caller_reported_cancellation",
                        observed_at: &now_iso(),
                        evidence: &json!({"cancel_actor":"unknown"}),
                    })
                    .unwrap();
            }
            Ok(vec![])
        }
    }
    #[tokio::test]
    async fn unknown_scope_does_not_starve_next_allowed_candidate() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        store
            .persist_account_exclusions("9", &[], &["99".into()], "2026-01-01")
            .unwrap();
        let channels = vec![
            Channel {
                id: "1".into(),
                kind: 0,
                ..Default::default()
            },
            Channel {
                id: "2".into(),
                guild_id: Some("5".into()),
                kind: 0,
                ..Default::default()
            },
        ];
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = RestrictionDuringRoundSource {
            store: Arc::clone(&store),
            calls: Mutex::new(vec![]),
        };
        let mut job = job();
        job.account_user_id = "9".into();
        let report = run_round(
            &state,
            &source,
            job,
            &AccountSyncOptions {
                max_targets: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(*source.calls.lock().unwrap(), vec!["2"]);
        assert_eq!(report["attempted"], 1);
        assert_eq!(report["withheld_count"], 1);
        assert!(store
            .account_targets("9")
            .unwrap()
            .iter()
            .find(|t| t.channel_id == "1")
            .unwrap()
            .last_attempt_at
            .is_none());
    }

    const RANKING: std::time::Duration = std::time::Duration::from_secs(5);

    struct DeadlineState {
        state: State,
        deadline: tokio::time::Instant,
        delay_before_request: bool,
        fetched: Arc<AtomicBool>,
    }
    impl DeadlineState {
        fn wait_for_deadline(&self) {
            while tokio::time::Instant::now() < self.deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
    }
    #[async_trait::async_trait]
    impl AccountSyncState for DeadlineState {
        async fn targets(
            &self,
            user: &str,
            at: &str,
            scope: &AccountScope,
            budget: std::time::Duration,
        ) -> Result<AccountSchedule, StoreError> {
            self.state.targets(user, at, scope, budget).await
        }
        async fn attempt(&self, user: &str, channel: &str, at: &str) -> Result<(), StoreError> {
            self.state.attempt(user, channel, at).await
        }
        async fn save_page(
            &self,
            user: &str,
            channel: &str,
            messages: Vec<Message>,
            checkpoint: TargetCheckpoint,
        ) -> Result<(), StoreError> {
            self.state
                .save_page(user, channel, messages, checkpoint)
                .await
        }
        async fn fail(
            &self,
            user: &str,
            channel: &str,
            at: &str,
            error: &Value,
        ) -> Result<(), StoreError> {
            self.state.fail(user, channel, at, error).await
        }
        async fn cancelled(&self, job: &str) -> Result<bool, StoreError> {
            if !self.delay_before_request && self.fetched.load(Ordering::SeqCst) {
                self.wait_for_deadline();
            }
            self.state.cancelled(job).await
        }
        async fn progress(&self, job: &AccountJob) -> Result<(), StoreError> {
            if self.delay_before_request {
                self.wait_for_deadline();
            }
            self.state.progress(job).await
        }
    }
    struct ObservedSource(Arc<AtomicBool>);
    #[async_trait::async_trait]
    impl AccountSource for ObservedSource {
        async fn page(&self, _: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(vec![])
        }
    }
    #[tokio::test]
    async fn state_work_past_the_deadline_blocks_new_http_but_keeps_a_fetched_page() {
        for delay_before_request in [true, false] {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(100);
            let fetched = Arc::new(AtomicBool::new(false));
            let state = DeadlineState {
                state: state(false),
                deadline,
                delay_before_request,
                fetched: Arc::clone(&fetched),
            };
            let report = run_round(
                &state,
                &ObservedSource(Arc::clone(&fetched)),
                job(),
                &AccountSyncOptions {
                    execution_deadline: Some(deadline),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .progress;
            assert_eq!(report["status"], "paused");
            assert_eq!(fetched.load(Ordering::SeqCst), !delay_before_request);
            assert_eq!(
                state.state.saved.lock().unwrap().len(),
                usize::from(!delay_before_request)
            );
        }
    }

    #[tokio::test]
    async fn expired_round_budget_pauses_before_attempt_or_http_reservation() {
        let state = state(false);
        let source = Source { messages: vec![] };
        let report = run_round(
            &state,
            &source,
            job(),
            &AccountSyncOptions {
                execution_timeout: Some(std::time::Duration::ZERO),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(report["status"], "paused");
        assert_eq!(report["attempted"], 0);
        assert_eq!(report["body_http_attempt_upper_bound"], 0);
        assert_eq!(report["page_complete"], false);
        assert!(state.saved.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn candidate_listing_defers_individual_scope_checks_until_selected_round() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        store
            .persist_account_exclusions("9", &[], &["99".into()], "2026-01-01")
            .unwrap();
        let channels = vec![
            Channel {
                id: "1".into(),
                kind: 1,
                ..Default::default()
            },
            Channel {
                id: "2".into(),
                kind: 0,
                ..Default::default()
            },
        ];
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let candidates = state
            .targets("9", &now_iso(), &AccountScope::default(), RANKING)
            .await
            .unwrap();
        assert_eq!(candidates.len(), 2);
        assert!(state.withheld("9", "2").await.unwrap());
        let source = RestrictionDuringRoundSource {
            store,
            calls: Mutex::new(vec![]),
        };
        let mut job = job();
        job.account_user_id = "9".into();
        let report = run_round(
            &state,
            &source,
            job,
            &AccountSyncOptions {
                scope: AccountScope {
                    channel_ids: Some(vec!["2".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert!(source.calls.lock().unwrap().is_empty());
        assert_eq!(report["attempted"], 0);
        assert_eq!(report["withheld_count"], 1);
    }

    #[tokio::test]
    async fn scoped_candidates_alternate_lanes_within_the_scope() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = [
            ("1", "40", Some("900")),
            ("2", "41", Some("5")),
            ("3", "41", None),
        ]
        .into_iter()
        .map(|(id, guild, last)| Channel {
            id: id.into(),
            guild_id: Some(guild.into()),
            kind: 0,
            last_message_id: last.map(Into::into),
            ..Default::default()
        })
        .collect();
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        store
            .record_account_attempt("9", "2", "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let scope = AccountScope {
            guild_ids: Some(vec!["41".into()]),
            ..Default::default()
        };
        let ids: Vec<_> = state
            .targets("9", "2026-01-03", &scope, RANKING)
            .await
            .unwrap()
            .map(|target| target.channel_id)
            .collect();
        assert_eq!(ids, vec!["3", "2"]);
    }

    /// Real store state, listed as of a fixed far-future instant so no attempt counts as
    /// recent (rounds spaced more than 15 minutes apart), with one target always withheld.
    struct SpacedRoundsState {
        inner: SqliteAccountState,
        withheld: &'static str,
    }
    #[async_trait::async_trait]
    impl AccountSyncState for SpacedRoundsState {
        async fn targets(
            &self,
            user: &str,
            _: &str,
            scope: &AccountScope,
            budget: std::time::Duration,
        ) -> Result<AccountSchedule, StoreError> {
            self.inner
                .targets(user, "2100-01-01T00:00:00Z", scope, budget)
                .await
        }
        async fn withheld(&self, _: &str, channel: &str) -> Result<bool, StoreError> {
            Ok(channel == self.withheld)
        }
        async fn attempt(&self, user: &str, channel: &str, at: &str) -> Result<(), StoreError> {
            self.inner.attempt(user, channel, at).await
        }
        async fn save_page(
            &self,
            user: &str,
            channel: &str,
            messages: Vec<Message>,
            checkpoint: TargetCheckpoint,
        ) -> Result<(), StoreError> {
            self.inner
                .save_page(user, channel, messages, checkpoint)
                .await
        }
        async fn fail(
            &self,
            user: &str,
            channel: &str,
            at: &str,
            error: &Value,
        ) -> Result<(), StoreError> {
            self.inner.fail(user, channel, at, error).await
        }
        async fn cancelled(&self, job: &str) -> Result<bool, StoreError> {
            self.inner.cancelled(job).await
        }
        async fn progress(&self, job: &AccountJob) -> Result<(), StoreError> {
            self.inner.progress(job).await
        }
    }
    struct RecordingSource(Mutex<Vec<String>>);
    #[async_trait::async_trait]
    impl AccountSource for RecordingSource {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.0.lock().unwrap().push(target.channel_id.clone());
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn withheld_fair_candidate_is_replaced_from_the_fair_lane() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        // 10 leads the priority lane with the newest known activity.
        let channels: Vec<_> = [
            ("10", Some("40"), Some("900")),
            ("20", Some("41"), None),
            ("30", Some("41"), None),
        ]
        .into_iter()
        .map(
            |(id, guild, last): (&str, Option<&str>, Option<&str>)| Channel {
                id: id.into(),
                guild_id: guild.map(Into::into),
                kind: if guild.is_none() { 1 } else { 0 },
                last_message_id: last.map(Into::into),
                ..Default::default()
            },
        )
        .collect();
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SpacedRoundsState {
            inner: SqliteAccountState::new(JobCache::new(Arc::clone(&store))),
            withheld: "20",
        };
        let source = RecordingSource(Mutex::new(vec![]));
        let options = AccountSyncOptions {
            max_targets: 1,
            page_size: 1,
            refresh_inventory: false,
            ..Default::default()
        };
        for _ in 0..4 {
            let mut job = job();
            job.account_user_id = "9".into();
            run_round(&state, &source, job, &options).await.unwrap();
        }
        assert_eq!(*source.0.lock().unwrap(), vec!["10", "30", "10", "30"]);
    }

    /// A text channel and a public thread nobody follows, neither read yet.
    fn text_channel_and_unfollowed_thread() -> Arc<Store> {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channels = [
            Channel {
                id: "10".into(),
                guild_id: Some("40".into()),
                kind: 0,
                last_message_id: Some("900".into()),
                ..Default::default()
            },
            Channel {
                id: "20".into(),
                guild_id: Some("40".into()),
                parent_id: Some("10".into()),
                kind: 11,
                last_message_id: Some("800".into()),
                ..Default::default()
            },
        ];
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        store
    }

    #[tokio::test]
    async fn a_round_naming_an_unfollowed_thread_reads_it_whichever_lane_leads() {
        for fair_leads in [false, true] {
            let store = text_channel_and_unfollowed_thread();
            if fair_leads {
                store
                    .record_account_attempt("9", "10", "2026-01-02T00:00:00Z")
                    .unwrap();
            }
            let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
            let source = RecordingSource(Mutex::new(vec![]));
            let options = AccountSyncOptions {
                max_targets: 1,
                page_size: 1,
                refresh_inventory: false,
                scope: AccountScope {
                    channel_ids: Some(vec!["20".into()]),
                    ..Default::default()
                },
                ..Default::default()
            };
            let mut job = job();
            job.account_user_id = "9".into();
            run_round(&state, &source, job, &options).await.unwrap();
            assert_eq!(
                *source.0.lock().unwrap(),
                ["20"],
                "fair leads: {fair_leads}"
            );
        }
    }

    #[tokio::test]
    async fn the_round_reports_the_candidates_the_fair_lane_leaves_out() {
        let store = text_channel_and_unfollowed_thread();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = RecordingSource(Mutex::new(vec![]));
        let mut job = job();
        job.account_user_id = "9".into();
        let report = run_round(&state, &source, job, &pages_of(1)).await.unwrap();
        assert_eq!(report.progress["candidate_targets"], 2);
        assert_eq!(report.progress["candidate_targets_outside_fair_lane"], 1);
    }

    /// Channel 10 and thread 20 of account `9`; 20's parent is unknown, so
    /// with any exclusion on record its scope is unknown and a round skips it
    /// as withheld. A mention marks 20.
    fn mentioned_thread_of_unknown_scope() -> Arc<Store> {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channels = [
            Channel {
                id: "10".into(),
                guild_id: Some("40".into()),
                kind: 0,
                last_message_id: Some("900".into()),
                ..Default::default()
            },
            Channel {
                id: "20".into(),
                guild_id: Some("40".into()),
                parent_id: Some("99".into()),
                kind: 11,
                last_message_id: Some("800".into()),
                ..Default::default()
            },
        ];
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        store
            .persist_account_exclusions("9", &["999".into()], &[], "2026-01-01")
            .unwrap();
        store
            .mark_mentioned("9", "20", "850", "2026-01-01T00:00:00Z")
            .unwrap();
        store
    }

    fn unread_mentions(store: &Store) -> Value {
        store
            .account_discovery_checkpoint("9", "mentioned-v1")
            .unwrap()
            .map_or(Value::Null, |state| state["mentioned"].clone())
    }

    #[tokio::test]
    async fn a_mentioned_target_skipped_as_withheld_loses_its_lead() {
        let store = mentioned_thread_of_unknown_scope();
        assert_eq!(unread_mentions(&store), json!({"20": "850"}));
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = RecordingSource(Mutex::new(vec![]));
        let mut job = job();
        job.account_user_id = "9".into();
        let report = run_round(&state, &source, job, &pages_of(1)).await.unwrap();
        assert_eq!(report.progress["withheld_targets"], json!(["20"]));
        assert_eq!(*source.0.lock().unwrap(), ["10"]);
        assert_eq!(unread_mentions(&store), json!({}));
    }

    struct GoneThread(&'static str);
    impl KnownGone for GoneThread {
        fn gone(&self, target: &AccountTarget) -> Option<GoneReason> {
            (target.channel_id == self.0).then_some(GoneReason::DeletedThread)
        }
    }

    #[tokio::test]
    async fn a_mentioned_target_a_live_session_proves_gone_loses_its_lead() {
        let store = mentioned_thread_of_unknown_scope();
        let state = SqliteAccountState {
            known_gone: Some(Arc::new(GoneThread("20"))),
            ..SqliteAccountState::new(JobCache::new(Arc::clone(&store)))
        };
        let schedule = state
            .targets(
                "9",
                "2026-01-02T00:00:00Z",
                &AccountScope::default(),
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(schedule.len(), 1);
        assert_eq!(unread_mentions(&store), json!({}));
    }

    /// Account `9`'s targets for a round led by mentions: `quiet` channels
    /// from 1001, which lead the fair lane; `dms` DMs from 2001, active
    /// within the hour; `mentions` channels from 3001, mentioned; 4001, with
    /// unseen activity; and 9001, whose attempt long ago makes the fair lane
    /// lead when `fair_leads`.
    fn mentions_dms_and_quiet_channels(
        quiet: u32,
        dms: u32,
        mentions: u32,
        fair_leads: bool,
    ) -> Arc<Store> {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let active = crate::scoped_sync::snowflake_at(Utc::now() - Duration::hours(1)).to_string();
        let channel = |id: u32, guild: Option<&str>, last: Option<&str>| Channel {
            id: id.to_string(),
            guild_id: guild.map(Into::into),
            kind: if guild.is_none() { 1 } else { 0 },
            last_message_id: last.map(Into::into),
            ..Default::default()
        };
        let mut channels: Vec<Channel> = (1001..1001 + quiet)
            .map(|id| channel(id, Some("40"), None))
            .collect();
        channels.extend((2001..2001 + dms).map(|id| channel(id, None, Some(&active))));
        channels.extend(
            (3001..3001 + mentions)
                .chain([4001, 9001])
                .map(|id| channel(id, Some("40"), Some("500"))),
        );
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        let at = "2026-01-01T00:00:00Z";
        for id in 3001..3001 + mentions {
            store
                .mark_mentioned("9", &id.to_string(), "700", at)
                .unwrap();
        }
        store
            .raise_channel_activity("9", &[("4001".into(), "990".into())], at)
            .unwrap();
        if fair_leads {
            store.record_account_attempt("9", "9001", at).unwrap();
        }
        store
    }

    /// The channels one 10-target round of account `9` reads, in order.
    async fn ten_target_round(store: &Arc<Store>) -> Vec<String> {
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(store)));
        let source = RecordingSource(Mutex::new(vec![]));
        let mut job = job();
        job.account_user_id = "9".into();
        let options = AccountSyncOptions {
            max_targets: 10,
            ..pages_of(1)
        };
        run_round(&state, &source, job, &options).await.unwrap();
        source.0.into_inner().unwrap()
    }

    #[tokio::test]
    async fn a_round_reads_every_mention_before_any_dm_and_keeps_the_fair_lanes_share() {
        for fair_leads in [false, true] {
            let store = mentions_dms_and_quiet_channels(5, 2, 3, fair_leads);
            // The fair lane takes the turns the mentions used, then the lanes
            // alternate from the round's leader.
            let expected = if fair_leads {
                [
                    "3001", "3002", "3003", "1001", "1002", "1003", "1004", "2001", "1005", "4001",
                ]
            } else {
                [
                    "3001", "3002", "3003", "1001", "1002", "1003", "2001", "1004", "4001", "1005",
                ]
            };
            assert_eq!(
                ten_target_round(&store).await,
                expected,
                "fair leads: {fair_leads}"
            );
            assert_eq!(unread_mentions(&store), json!({}));
        }
    }

    #[tokio::test]
    async fn mentions_beyond_max_targets_fill_the_round_and_lead_the_next() {
        for fair_leads in [false, true] {
            let store = mentions_dms_and_quiet_channels(6, 1, 12, fair_leads);
            let first: Vec<String> = (3001..3011).map(|id| id.to_string()).collect();
            assert_eq!(ten_target_round(&store).await, first);
            assert_eq!(
                unread_mentions(&store),
                json!({"3011": "700", "3012": "700"}),
                "the mentions the round did not reach keep their lead"
            );
            // Ten attempts later the same lane leads. The two mentions use two
            // priority turns, the fair lane takes them back, then the lanes
            // alternate: the DM and 4001 by priority turns, 9001 (known
            // activity) before the never-read channels in the priority lane.
            let expected = if fair_leads {
                [
                    "3011", "3012", "1001", "1002", "1003", "2001", "1004", "4001", "1005", "9001",
                ]
            } else {
                [
                    "3011", "3012", "1001", "1002", "2001", "1003", "4001", "1004", "9001", "1005",
                ]
            };
            assert_eq!(
                ten_target_round(&store).await,
                expected,
                "fair leads: {fair_leads}"
            );
            assert_eq!(unread_mentions(&store), json!({}));
        }
    }

    /// Reads the job's saved progress before each page.
    struct ProgressReadingSource {
        store: Arc<Store>,
        seen: Mutex<Vec<Value>>,
    }
    #[async_trait::async_trait]
    impl AccountSource for ProgressReadingSource {
        async fn page(&self, _: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            let job = self.store.account_job("j").unwrap();
            self.seen
                .lock()
                .unwrap()
                .push(job.map_or(Value::Null, |job| job.progress));
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn the_progress_during_a_round_reports_the_candidates_the_fair_lane_leaves_out() {
        let store = text_channel_and_unfollowed_thread();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = ProgressReadingSource {
            store: Arc::clone(&store),
            seen: Mutex::new(vec![]),
        };
        let mut job = job();
        job.account_user_id = "9".into();
        let options = AccountSyncOptions {
            max_targets: 2,
            ..pages_of(1)
        };
        run_round(&state, &source, job, &options).await.unwrap();
        let seen = source.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        let running = &seen[1];
        assert_eq!(running["status"], "running", "{running}");
        assert_eq!(running["attempted"], 1, "{running}");
        assert_eq!(running["candidate_targets"], 2, "{running}");
        assert_eq!(
            running["candidate_targets_outside_fair_lane"], 1,
            "{running}"
        );
    }

    #[tokio::test]
    async fn restrictions_inserted_during_round_skip_preselected_targets_before_attempt() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = (1..=2)
            .map(|id| Channel {
                id: id.to_string(),
                kind: 1,
                ..Default::default()
            })
            .collect();
        store
            .observe_account_targets("9", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = RestrictionDuringRoundSource {
            store: Arc::clone(&store),
            calls: Mutex::new(vec![]),
        };
        let mut job = job();
        job.account_user_id = "9".into();
        let report = run_round(
            &state,
            &source,
            job,
            &AccountSyncOptions {
                max_targets: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(*source.calls.lock().unwrap(), vec!["1"]);
        assert_eq!(report["attempted"], 1);
        assert_eq!(report["withheld_count"], 1);
        let blocked = store
            .account_targets("9")
            .unwrap()
            .into_iter()
            .find(|target| target.channel_id == "2")
            .unwrap();
        assert!(blocked.last_attempt_at.is_none());
        assert!(blocked.last_checked_at.is_none());
        assert!(state
            .targets("9", &now_iso(), &AccountScope::default(), RANKING)
            .await
            .unwrap()
            .all(|target| target.channel_id != "2"));
    }

    #[tokio::test]
    async fn persisted_exclusion_cannot_be_bypassed_by_new_default_or_allowlisted_round() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .persist_account_exclusions("me", &[], &["1".into()], "2026-01-01")
            .unwrap();
        for mut options in [
            AccountSyncOptions::default(),
            AccountSyncOptions {
                scope: AccountScope {
                    channel_ids: Some(vec!["1".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
        ] {
            merge_persistent_exclusions(&store, "me", &mut options).unwrap();
            let state = state(false);
            assert_eq!(
                run_round(&state, &Source { messages: vec![] }, job(), &options)
                    .await
                    .unwrap()
                    .progress["attempted"],
                0
            );
            assert!(state.saved.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn coverage_detail_and_summary_share_body_success_evidence() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets(
                "me",
                "g",
                &[Channel {
                    id: "1".into(),
                    kind: 1,
                    ..Default::default()
                }],
                "2026-01-01",
            )
            .unwrap();
        store
            .record_channel_sync("1", None, None, &now_iso())
            .unwrap();
        let report = account_coverage_page(&store, "me", None, None, None, 10, DAY).unwrap();
        assert_eq!(report["synced"], 0);
        assert_eq!(report["targets"][0]["body_synced"], false);
        assert!(report["targets"][0]["last_body_success_at"].is_null());
        let at = now_iso();
        store
            .save_account_page(
                "me",
                "1",
                &[],
                &TargetCheckpoint {
                    page_interval: None,
                    activity_checked_through: None,
                    backfill_before: None,
                    increment_after: None,
                    checked_at: at.clone(),
                    next_check_at: None,
                    history_status: "history_access_unknown".into(),
                    next_direction: "incremental".into(),
                },
            )
            .unwrap();
        let report = account_coverage_page(&store, "me", None, None, None, 10, DAY).unwrap();
        assert_eq!(report["synced"], 1);
        assert_eq!(report["targets"][0]["body_synced"], true);
        assert_eq!(report["targets"][0]["last_body_success_at"], at);
        assert!(report["targets"][0]["unfetched_since"].is_null());
        assert_eq!(report["scope_complete"], false);
        assert_eq!(report["page_complete"], true);
    }

    #[test]
    fn cache_preview_preserves_unfetched_state_and_creates_no_job() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets(
                "me",
                "g",
                &[Channel {
                    id: "1".into(),
                    kind: 1,
                    ..Default::default()
                }],
                "2026-01-01",
            )
            .unwrap();
        let preview = preview_account_sync(&store, "me", &AccountSyncOptions::default()).unwrap();
        assert_eq!(preview["selected_targets"], 1);
        assert_eq!(preview["network_requests"], 0);
        assert_eq!(preview["state_changes"], 0);
        assert_eq!(
            store.account_targets("me").unwrap()[0].history_status,
            "unfetched"
        );
        assert!(store.account_job("preview").unwrap().is_none());
    }
    #[tokio::test]
    async fn discovery_zero_budget_leaves_guild_page_unrequested() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        create_account_job(&store, "guilds", "me").unwrap();
        let source = GuildPages {
            pages: Mutex::new([vec![]].into()),
            after: Mutex::new(vec![]),
        };
        let result =
            collect_guild_inventory(&source, &store, "guilds", &mut HttpAttemptBudget::new(0))
                .await
                .unwrap();
        assert!(!result.exhausted);
        assert!(source.after.lock().unwrap().is_empty());
        assert_eq!(
            result.error.unwrap()["code"],
            "discovery_http_budget_exhausted"
        );
    }

    #[test]
    fn scope_and_retry_budget_fail_closed() {
        let scope = AccountScope {
            guild_ids: Some(vec!["10".into()]),
            exclude_channel_ids: vec!["2".into()],
            ..Default::default()
        };
        assert!(scope.allows("1", Some("10"), None, 0));
        assert!(!scope.allows("2", Some("10"), None, 0));
        assert!(!scope.allows("3", Some("20"), None, 0));
        assert!(!scope.allows("4", None, None, 1));
        let mut budget = HttpAttemptBudget::new(5);
        assert!(budget.reserve(1));
        assert!(!budget.reserve(1));
        assert_eq!(budget.reserved, 3);
    }
    #[tokio::test]
    async fn excluded_target_and_zero_budget_do_not_fetch_or_checkpoint() {
        for options in [
            AccountSyncOptions {
                scope: AccountScope {
                    exclude_channel_ids: vec!["1".into()],
                    ..Default::default()
                },
                ..Default::default()
            },
            AccountSyncOptions {
                max_body_http_requests: 0,
                ..Default::default()
            },
        ] {
            let state = state(false);
            let report = run_round(&state, &Source { messages: vec![] }, job(), &options)
                .await
                .unwrap()
                .progress;
            assert_eq!(report["attempted"], 0);
            assert!(state.saved.lock().unwrap().is_empty());
        }
    }
    #[tokio::test]
    async fn empty_page_keeps_history_unknown() {
        let state = state(false);
        let source = Source { messages: vec![] };
        let report = run_round(
            &state,
            &source,
            job(),
            &AccountSyncOptions {
                max_targets: 10,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(
            state.saved.lock().unwrap()[0].history_status,
            "history_access_unknown"
        );
        assert_eq!(report["complete"], false);
    }
    #[tokio::test]
    async fn cancelled_job_saves_no_checkpoint() {
        let state = state(true);
        let source = Source { messages: vec![] };
        let report = run_round(
            &state,
            &source,
            job(),
            &AccountSyncOptions {
                max_targets: 10,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(report["status"], "cancelled");
        assert!(state.saved.lock().unwrap().is_empty());
    }

    struct CancelDuringRead<'a> {
        state: &'a State,
    }
    #[async_trait::async_trait]
    impl AccountSource for CancelDuringRead<'_> {
        async fn page(&self, _: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.state.cancelled.store(true, Ordering::SeqCst);
            Ok(vec![])
        }
    }
    #[tokio::test]
    async fn cancellation_during_request_prevents_checkpoint_commit() {
        let state = state(false);
        let source = CancelDuringRead { state: &state };
        let report = run_round(
            &state,
            &source,
            job(),
            &AccountSyncOptions {
                max_targets: 10,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(report["status"], "cancelled");
        assert!(state.saved.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn failed_save_cannot_advance_checkpoint() {
        let mut state = state(false);
        state.save_failure = true;
        assert!(run_round(
            &state,
            &Source { messages: vec![] },
            job(),
            &AccountSyncOptions {
                max_targets: 10,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            }
        )
        .await
        .is_err());
        assert!(state.saved.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn mis_scoped_and_duplicate_pages_cannot_advance_checkpoint() {
        let state = state(false);
        let message=parse_message(json!({"id":"10","channel_id":"2","content":"x","timestamp":"2026-01-01T00:00:00Z","author":{"id":"4","username":"u"}})).unwrap();
        let source = Source {
            messages: vec![message.clone(), message],
        };
        let report = run_round(
            &state,
            &source,
            job(),
            &AccountSyncOptions {
                max_targets: 10,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(report["failures"][0]["error"]["code"], "invalid_response");
        assert!(state.saved.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn continuing_new_posts_alternate_with_historical_backfill() {
        let mut state = state(false);
        state.target.next_direction = "backfill".into();
        let options = AccountSyncOptions {
            max_targets: 1,
            page_size: 1,
            refresh_inventory: false,
            ..Default::default()
        };
        for (id, direction, oldest) in [
            ("100", "incremental", "100"),
            ("101", "backfill", "100"),
            ("90", "incremental", "90"),
            ("102", "backfill", "90"),
        ] {
            let message=parse_message(json!({"id":id,"channel_id":"1","content":"<@me>","timestamp":"2026-01-01T00:00:00Z","author":{"id":"4","username":"u"}})).unwrap();
            run_round(
                &state,
                &Source {
                    messages: vec![message],
                },
                job(),
                &options,
            )
            .await
            .unwrap();
            let checkpoints = state.saved.lock().unwrap();
            let checkpoint = checkpoints.last().unwrap();
            assert_eq!(checkpoint.next_direction, direction);
            assert_eq!(checkpoint.backfill_before.as_deref(), Some(oldest));
            assert_eq!(checkpoint.history_status, "partial");
            state.target.backfill_before = checkpoint.backfill_before.clone();
            state.target.increment_after = checkpoint.increment_after.clone();
            state.target.history_status = checkpoint.history_status.clone();
            state.target.next_direction = checkpoint.next_direction.clone();
        }
        assert_eq!(state.target.increment_after.as_deref(), Some("102"));
    }

    #[tokio::test]
    async fn empty_incremental_page_keeps_backfill_pending() {
        let mut state = state(false);
        state.target.history_status = "partial".into();
        state.target.next_direction = "incremental".into();
        state.target.backfill_before = Some("90".into());
        state.target.increment_after = Some("100".into());
        run_round(
            &state,
            &Source { messages: vec![] },
            job(),
            &AccountSyncOptions {
                max_targets: 1,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let checkpoints = state.saved.lock().unwrap();
        let checkpoint = checkpoints.last().unwrap();
        assert_eq!(checkpoint.history_status, "partial");
        assert_eq!(checkpoint.backfill_before.as_deref(), Some("90"));
        assert_eq!(checkpoint.next_direction, "backfill");
        assert!(checkpoint.next_check_at.is_some());
    }

    /// Answers each page with the next queued message ids and records the
    /// query string of the request the daemon would send for it.
    #[derive(Default)]
    struct PagedSource {
        pages: Mutex<std::collections::VecDeque<Vec<&'static str>>>,
        requests: Mutex<Vec<String>>,
    }
    impl PagedSource {
        fn new(pages: Vec<Vec<&'static str>>) -> Self {
            Self {
                pages: Mutex::new(pages.into()),
                requests: Mutex::default(),
            }
        }
        fn requests(&self) -> Vec<String> {
            self.requests.lock().unwrap().clone()
        }
    }
    #[async_trait::async_trait]
    impl AccountSource for PagedSource {
        async fn page(&self, target: &AccountTarget, limit: u8) -> Result<Vec<Message>, PageError> {
            let request = message_page_request(target, limit);
            request.path().expect("a request the client would send");
            self.requests.lock().unwrap().push(query_of(&request));
            let ids = self.pages.lock().unwrap().pop_front().unwrap_or_default();
            Ok(ids
                .into_iter()
                .map(|id| Message {
                    id: id.into(),
                    channel_id: target.channel_id.clone(),
                    ..Default::default()
                })
                .collect())
        }
    }
    fn query_of(request: &DiscordRequest) -> String {
        request
            .query()
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join("&")
    }
    /// The state an empty first page leaves: no message observed yet.
    fn never_observed(state: &mut State) {
        state.target.history_status = "history_access_unknown".into();
        state.target.next_direction = "incremental".into();
        state.target.last_checked_at = Some("2026-01-01".into());
    }
    fn pages_of(size: u8) -> AccountSyncOptions {
        AccountSyncOptions {
            max_targets: 1,
            page_size: size,
            refresh_inventory: false,
            ..Default::default()
        }
    }

    #[test]
    fn incremental_without_observed_id_requests_the_newest_page() {
        let mut state = state(false);
        never_observed(&mut state);
        let request = message_page_request(&state.target, 50);
        let DiscordRequest::GetMessages {
            before,
            after,
            around,
            ..
        } = &request
        else {
            panic!("message request")
        };
        assert_eq!((before, after, around), (&None, &None, &None));
        assert_eq!(query_of(&request), "limit=50");
    }

    #[tokio::test]
    async fn full_newest_page_of_a_never_observed_target_starts_backfill_below_it() {
        let mut state = state(false);
        never_observed(&mut state);
        let source = PagedSource::new(vec![vec!["200", "190"]]);
        run_round(&state, &source, job(), &pages_of(2))
            .await
            .unwrap();
        assert_eq!(source.requests(), ["limit=2"]);
        let checkpoints = state.saved.lock().unwrap();
        let checkpoint = &checkpoints[0];
        assert_eq!(checkpoint.page_interval, Some(("190".into(), "200".into())));
        assert_eq!(checkpoint.backfill_before.as_deref(), Some("190"));
        assert_eq!(checkpoint.increment_after.as_deref(), Some("200"));
        assert_eq!(checkpoint.history_status, "partial");
        assert_eq!(checkpoint.next_direction, "incremental");
        assert!(checkpoint.next_check_at.clone().unwrap() <= now_iso());
    }

    #[tokio::test]
    async fn short_newest_page_of_a_never_observed_target_claims_no_history_below_it() {
        let mut state = state(false);
        never_observed(&mut state);
        let source = PagedSource::new(vec![vec!["200"]]);
        run_round(&state, &source, job(), &pages_of(2))
            .await
            .unwrap();
        let checkpoints = state.saved.lock().unwrap();
        let checkpoint = &checkpoints[0];
        assert_eq!(checkpoint.page_interval, Some(("200".into(), "200".into())));
        assert_eq!(checkpoint.backfill_before.as_deref(), Some("200"));
        assert_eq!(checkpoint.increment_after.as_deref(), Some("200"));
        assert_eq!(checkpoint.history_status, "history_access_unknown");
        assert_eq!(checkpoint.next_direction, "incremental");
        assert!(checkpoint.next_check_at.clone().unwrap() > now_iso());
    }

    #[tokio::test]
    async fn newest_page_without_an_incremental_cursor_replaces_a_stale_backfill_cursor() {
        let mut state = state(false);
        never_observed(&mut state);
        state.target.backfill_before = Some("50".into());
        let source = PagedSource::new(vec![vec!["200", "190"]]);
        run_round(&state, &source, job(), &pages_of(2))
            .await
            .unwrap();
        assert_eq!(source.requests(), ["limit=2"]);
        let checkpoints = state.saved.lock().unwrap();
        let checkpoint = &checkpoints[0];
        assert_eq!(checkpoint.page_interval, Some(("190".into(), "200".into())));
        assert_eq!(checkpoint.backfill_before.as_deref(), Some("190"));
        assert_eq!(checkpoint.increment_after.as_deref(), Some("200"));
        assert_eq!(checkpoint.history_status, "partial");
    }

    #[tokio::test]
    async fn never_observed_target_reads_newest_first_then_pages_backwards_with_contiguous_coverage(
    ) {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channel = Channel {
            id: "1".into(),
            guild_id: Some("10".into()),
            kind: 0,
            ..Default::default()
        };
        store
            .observe_account_targets("9", "g", &[channel], "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = PagedSource::new(vec![vec![], vec!["200", "190"], vec![], vec!["180", "170"]]);
        let round = || async {
            let mut job = job();
            job.account_user_id = "9".into();
            run_round(&state, &source, job, &pages_of(2)).await.unwrap();
        };
        round().await;
        // The empty channel waits five minutes; make it due again now.
        let empty = store.account_targets("9").unwrap().remove(0);
        assert_eq!(empty.history_status, "history_access_unknown");
        assert_eq!(empty.next_direction, "incremental");
        assert!(empty.increment_after.is_none());
        store
            .save_account_page(
                "9",
                "1",
                &[],
                &TargetCheckpoint {
                    page_interval: None,
                    activity_checked_through: None,
                    backfill_before: None,
                    increment_after: None,
                    checked_at: empty.last_checked_at.unwrap(),
                    next_check_at: Some("2026-01-01".into()),
                    history_status: empty.history_status,
                    next_direction: empty.next_direction,
                },
            )
            .unwrap();
        for _ in 0..3 {
            round().await;
        }
        assert_eq!(
            source.requests(),
            [
                "limit=2",
                "limit=2",
                "after=200&limit=2",
                "before=190&limit=2"
            ]
        );
        let coverage: Vec<_> = store
            .coverage("1")
            .unwrap()
            .into_iter()
            .map(|range| (range.from_id, range.to_id))
            .collect();
        assert_eq!(coverage, [("170".to_string(), "200".to_string())]);
        let target = store.account_targets("9").unwrap().remove(0);
        assert_eq!(target.backfill_before.as_deref(), Some("170"));
        assert_eq!(target.increment_after.as_deref(), Some("200"));
        assert_eq!(target.history_status, "partial");
    }

    #[test]
    fn an_incremental_cursor_from_the_oldest_first_era_keeps_paging_forward() {
        let mut state = state(false);
        never_observed(&mut state);
        state.target.history_status = "partial".into();
        state.target.increment_after = Some("100".into());
        assert_eq!(
            query_of(&message_page_request(&state.target, 50)),
            "after=100&limit=50"
        );
    }

    /// Answers every page with the same wire messages, parsed as Discord's are.
    struct WirePage(Value);
    #[async_trait::async_trait]
    impl AccountSource for WirePage {
        async fn page(&self, _: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            Ok(self
                .0
                .as_array()
                .unwrap()
                .iter()
                .map(|value| parse_message(value.clone()).unwrap())
                .collect())
        }
    }

    #[tokio::test]
    async fn an_account_page_enrolls_the_threads_its_messages_start() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channel = Channel {
            id: "1".into(),
            guild_id: Some("10".into()),
            kind: 0,
            ..Default::default()
        };
        store.upsert_channel(&channel).unwrap();
        store
            .observe_account_targets("9", "g", &[channel], "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = WirePage(json!([{
            "id":"200","channel_id":"1","author":{"id":"7","username":"alice"},
            "content":"starts a thread","timestamp":"2026-10-05T00:00:00.000000+00:00",
            "thread":{"id":"200","type":11,"guild_id":"10","parent_id":"1","name":"design"}
        }]));
        let mut job = job();
        job.account_user_id = "9".into();
        run_round(&state, &source, job, &pages_of(2)).await.unwrap();
        let thread = store
            .account_targets("9")
            .unwrap()
            .into_iter()
            .find(|target| target.channel_id == "200")
            .expect("the started thread is an account target");
        assert_eq!(thread.parent_id.as_deref(), Some("1"));
        assert_eq!(thread.guild_id.as_deref(), Some("10"));
        assert_eq!(thread.kind, 11);
        assert_eq!(thread.history_status, "unfetched");
    }

    #[tokio::test]
    async fn account_pages_never_ask_for_more_than_the_web_clients_largest_read() {
        assert_eq!(AccountSyncOptions::default().page_size, 50);
        for page_size in [50, 51, 100, u8::MAX] {
            let source = PagedSource::default();
            run_round(&state(false), &source, job(), &pages_of(page_size))
                .await
                .unwrap();
            assert_eq!(source.requests(), ["limit=50"], "page_size {page_size}");
        }
    }

    #[tokio::test]
    async fn cancelled_job_with_no_due_targets_stays_cancelled() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        create_account_job(&store, "cancelled", "me").unwrap();
        store
            .request_account_cancel("cancelled", &now_iso())
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let report = run_round(
            &state,
            &Source { messages: vec![] },
            store.account_job("cancelled").unwrap().unwrap(),
            &AccountSyncOptions {
                max_targets: 1,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(report["status"], "cancelled");
    }

    /// Captures this thread's tracing output while the guard is alive.
    pub(crate) struct LogCapture {
        logs: Arc<Mutex<Vec<u8>>>,
        _guard: tracing::subscriber::DefaultGuard,
    }
    impl LogCapture {
        pub(crate) fn start() -> Self {
            use tracing_subscriber::layer::SubscriberExt;
            #[derive(Clone)]
            struct Writer(Arc<Mutex<Vec<u8>>>);
            impl std::io::Write for Writer {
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
            let logs = Arc::new(Mutex::new(Vec::new()));
            let writer = Writer(Arc::clone(&logs));
            let subscriber = tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .without_time()
                    .with_writer(move || writer.clone()),
            );
            Self {
                logs,
                _guard: tracing::subscriber::set_default(subscriber),
            }
        }
        pub(crate) fn text(&self) -> String {
            String::from_utf8(self.logs.lock().unwrap().clone()).unwrap()
        }
        pub(crate) fn line(&self, message: &str) -> String {
            self.text()
                .lines()
                .find(|line| line.contains(message))
                .unwrap_or_else(|| panic!("no {message:?} log in {}", self.text()))
                .to_string()
        }
    }

    #[tokio::test]
    async fn round_logs_counts_without_target_ids() {
        let mut state = state(false);
        state.target.channel_id = "555000111".into();
        let logs = LogCapture::start();
        run_round(
            &state,
            &Source { messages: vec![] },
            job(),
            &AccountSyncOptions {
                max_targets: 10,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let line = logs.line("account sync round finished");
        for field in [
            "job_id=\"j\"",
            "status=\"finished\"",
            "attempted=1",
            "succeeded=1",
            "failed=0",
            "remaining_due=0",
        ] {
            assert!(line.contains(field), "{field}: {line}");
        }
        assert!(!logs.text().contains("555000111"), "{}", logs.text());
        assert!(!logs.text().contains("\"me\""), "{}", logs.text());
    }

    #[tokio::test]
    async fn discovery_logs_task_budget_and_failure_counts() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = DiscoveryFixture {
            calls: Mutex::new(vec![]),
        };
        let mut options = AccountSyncOptions {
            max_discovery_http_requests: 3,
            ..Default::default()
        };
        options.scope.include_dms = false;
        options.scope.exclude_guild_ids = (1..200).map(|id| id.to_string()).collect();
        create_account_job(&store, "disc", "424242").unwrap();
        let logs = LogCapture::start();
        discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "disc",
            "424242",
            &options,
        )
        .await
        .unwrap();
        let line = logs.line("account discovery finished");
        for field in [
            "job_id=\"disc\"",
            "tasks=",
            "http_attempt_upper_bound=",
            "failures=0",
            "pending=",
        ] {
            assert!(line.contains(field), "{field}: {line}");
        }
        assert!(!logs.text().contains("424242"), "{}", logs.text());
    }

    struct DiscoveryFixture {
        calls: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl InventorySource for DiscoveryFixture {
        async fn channel(&self, channel_id: &str) -> Result<Channel, PageError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("channel:{channel_id}"));
            Ok(Channel {
                id: channel_id.into(),
                ..Default::default()
            })
        }
        async fn guilds(&self, after: Option<String>) -> Result<Vec<Guild>, PageError> {
            self.calls.lock().unwrap().push(format!("guilds:{after:?}"));
            Ok(if after.is_none() {
                (1..=200)
                    .map(|id| Guild {
                        id: id.to_string(),
                        ..Default::default()
                    })
                    .collect()
            } else {
                vec![]
            })
        }
        async fn channels(&self, request: DiscordRequest) -> Result<Vec<Channel>, PageError> {
            self.calls.lock().unwrap().push(format!("{request:?}"));
            Ok(vec![])
        }
        async fn threads(
            &self,
            _: &Channel,
            _: Option<&str>,
        ) -> Result<crate::thread_listing::ThreadPage, PageError> {
            panic!("no parents")
        }
    }
    #[tokio::test]
    async fn small_discovery_budget_resumes_guild_pages_and_rotates_guild_channels() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = DiscoveryFixture {
            calls: Mutex::new(vec![]),
        };
        let mut options = AccountSyncOptions {
            max_discovery_http_requests: 3,
            ..Default::default()
        };
        options.scope.include_dms = false;
        options.scope.exclude_guild_ids = (1..200).map(|id| id.to_string()).collect();
        for job in ["one", "two", "three"] {
            create_account_job(&store, job, "9").unwrap();
            discover_inventory(
                &source,
                &JobCache::new(Arc::clone(&store)),
                job,
                "9",
                &options,
            )
            .await
            .unwrap();
        }
        let calls = source.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0], "guilds:None");
        assert!(calls.iter().any(|call| call == "guilds:Some(\"200\")"));
        assert!(calls
            .iter()
            .any(|call| call.contains("200") && call != "guilds:Some(\"200\")"));
    }
    #[tokio::test]
    async fn explicit_guild_discovery_does_not_restart_first_guild_with_small_budget() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = DiscoveryFixture {
            calls: Mutex::new(vec![]),
        };
        let mut options = AccountSyncOptions {
            max_discovery_http_requests: 3,
            ..Default::default()
        };
        options.scope.guild_ids = Some(vec!["10".into(), "20".into()]);
        for job in ["one", "two", "three"] {
            create_account_job(&store, job, "9").unwrap();
            discover_inventory(
                &source,
                &JobCache::new(Arc::clone(&store)),
                job,
                "9",
                &options,
            )
            .await
            .unwrap();
        }
        let calls = source.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].contains("10"));
        assert!(calls[1].contains("20"));
    }

    #[test]
    fn invalid_discovery_payload_is_not_a_permanent_permission_or_capability_denial() {
        for code in [
            "invalid_response",
            "invalid_guild_pagination",
            "UNKNOWN_ERROR",
        ] {
            assert!(!discovery_requires_explicit_resume(
                &json!({"code":code,"retryable":false})
            ));
        }
        for (error, blocks) in [
            (
                json!({"error_source":"discord","code":"forbidden","http_status":403,"retryable":false}),
                false,
            ),
            (
                json!({"error_source":"discord","code":"forbidden","http_status":403,"discord_code":40333,"retryable":false}),
                false,
            ),
            (
                json!({"error_source":"discord","code":"discord_error","http_status":401,"discord_code":0,"retryable":false}),
                false,
            ),
            (
                json!({"error_source":"discord","code":"forbidden","http_status":403,"discord_code":50001,"retryable":false}),
                true,
            ),
            (
                json!({"error_source":"discord","code":"forbidden","http_status":403,"discord_code":50013,"retryable":false}),
                true,
            ),
            (
                json!({"error_source":"discord","code":"bot_only","http_status":403,"discord_code":20002,"retryable":false}),
                true,
            ),
        ] {
            assert_eq!(
                discovery_requires_explicit_resume(&error),
                blocks,
                "{error}"
            );
        }
        assert!(discovery_requires_explicit_resume(
            &json!({"code":"execution_withheld","retryable":false})
        ));
    }

    #[tokio::test]
    async fn invalid_discovery_response_recovers_after_cycle_refresh_and_scope_change() {
        struct RecoveringInventory {
            fail: AtomicBool,
            calls: Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl InventorySource for RecoveringInventory {
            async fn channel(&self, channel_id: &str) -> Result<Channel, PageError> {
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("channel:{channel_id}"));
                Ok(Channel {
                    id: channel_id.into(),
                    ..Default::default()
                })
            }
            async fn guilds(&self, _: Option<String>) -> Result<Vec<Guild>, PageError> {
                panic!("scoped")
            }
            async fn channels(&self, request: DiscordRequest) -> Result<Vec<Channel>, PageError> {
                self.calls.lock().unwrap().push(format!("{request:?}"));
                if self.fail.load(Ordering::SeqCst) {
                    Err(PageError::Target(
                        json!({"code":"invalid_response","retryable":false}),
                    ))
                } else {
                    Ok(vec![])
                }
            }
            async fn threads(
                &self,
                _: &Channel,
                _: Option<&str>,
            ) -> Result<crate::thread_listing::ThreadPage, PageError> {
                panic!("no parent")
            }
        }
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = RecoveringInventory {
            fail: AtomicBool::new(true),
            calls: Mutex::new(vec![]),
        };
        let mut options = AccountSyncOptions::default();
        options.scope.guild_ids = Some(vec!["10".into()]);
        create_account_job(&store, "bad", "9").unwrap();
        discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "bad",
            "9",
            &options,
        )
        .await
        .unwrap();
        let key = discovery_scope_key(&options.scope);
        let mut saved = store
            .account_discovery_checkpoint("9", &key)
            .unwrap()
            .unwrap();
        saved["started_at"] = json!("2000-01-01T00:00:00Z");
        saved["completed_at"] = json!("2000-01-01T00:00:00Z");
        store
            .save_account_discovery_checkpoint("9", &key, &saved, &now_iso())
            .unwrap();
        source.fail.store(false, Ordering::SeqCst);
        create_account_job(&store, "recover", "9").unwrap();
        discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "recover",
            "9",
            &options,
        )
        .await
        .unwrap();
        assert_eq!(source.calls.lock().unwrap().len(), 2);
        assert!(store
            .account_discovery_blocked_operations("9")
            .unwrap()
            .is_empty());
        options.scope.guild_ids = Some(vec!["10".into(), "20".into()]);
        create_account_job(&store, "newscope", "9").unwrap();
        discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "newscope",
            "9",
            &options,
        )
        .await
        .unwrap();
        assert_eq!(source.calls.lock().unwrap().len(), 4);
    }

    #[derive(Default)]
    struct ThreadDiscoveryFixture {
        /// Parents whose thread search was read.
        calls: Mutex<Vec<String>>,
        /// Guilds whose channel list was read.
        listings: Mutex<Vec<String>>,
        deny: bool,
    }
    #[async_trait::async_trait]
    impl InventorySource for ThreadDiscoveryFixture {
        async fn channel(&self, _: &str) -> Result<Channel, PageError> {
            unreachable!("no explicit channel scope")
        }
        async fn guilds(&self, _: Option<String>) -> Result<Vec<Guild>, PageError> {
            panic!("scoped")
        }
        async fn channels(&self, request: DiscordRequest) -> Result<Vec<Channel>, PageError> {
            let DiscordRequest::GetGuildChannels { guild_id } = request else {
                panic!("guild")
            };
            self.listings.lock().unwrap().push(guild_id.clone());
            Ok(vec![Channel {
                id: format!("{guild_id}0"),
                guild_id: Some(guild_id),
                kind: 0,
                ..Default::default()
            }])
        }
        async fn threads(
            &self,
            parent: &Channel,
            _: Option<&str>,
        ) -> Result<crate::thread_listing::ThreadPage, PageError> {
            self.calls.lock().unwrap().push(parent.id.clone());
            if self.deny {
                return Err(PageError::Target(
                    json!({"error_source":"discord","code":"forbidden","discord_code":50001,"http_status":403,"retryable":false}),
                ));
            }
            Ok(crate::thread_listing::ThreadPage {
                threads: vec![Channel {
                    id: format!("{}1", parent.id),
                    guild_id: parent.guild_id.clone(),
                    parent_id: Some(parent.id.clone()),
                    kind: 11,
                    ..Default::default()
                }],
                next_cursor: None,
                has_more: false,
                effective_limit: 25,
                search_window_exhausted: false,
            })
        }
    }
    /// Inventory answers by request, recording each as `guilds`, `dms` or
    /// `guild:{id}`. Every listed guild has no channels.
    #[derive(Default)]
    struct ScriptedInventory {
        guilds: Vec<String>,
        dms: Vec<Channel>,
        dm_error: Option<Value>,
        guild_page_error: Option<Value>,
        failing_guild: Option<(String, Value)>,
        requests: Mutex<Vec<String>>,
    }
    impl ScriptedInventory {
        fn with_guilds(count: u32) -> Self {
            Self {
                guilds: (1..=count).map(|id| id.to_string()).collect(),
                ..Default::default()
            }
        }
        fn take_requests(&self) -> Vec<String> {
            std::mem::take(&mut *self.requests.lock().unwrap())
        }
    }
    #[async_trait::async_trait]
    impl InventorySource for ScriptedInventory {
        async fn guilds(&self, after: Option<String>) -> Result<Vec<Guild>, PageError> {
            self.requests.lock().unwrap().push("guilds".into());
            if let Some(error) = &self.guild_page_error {
                return Err(PageError::Target(error.clone()));
            }
            if after.is_some() {
                return Ok(vec![]);
            }
            Ok(self
                .guilds
                .iter()
                .map(|id| serde_json::from_value(json!({"id":id,"name":"g"})).unwrap())
                .collect())
        }
        async fn channels(&self, request: DiscordRequest) -> Result<Vec<Channel>, PageError> {
            match request {
                DiscordRequest::ListUserDmChannels => {
                    self.requests.lock().unwrap().push("dms".into());
                    match &self.dm_error {
                        Some(error) => Err(PageError::Target(error.clone())),
                        None => Ok(self.dms.clone()),
                    }
                }
                DiscordRequest::GetGuildChannels { guild_id } => {
                    self.requests
                        .lock()
                        .unwrap()
                        .push(format!("guild:{guild_id}"));
                    match &self.failing_guild {
                        Some((failing, error)) if *failing == guild_id => {
                            Err(PageError::Target(error.clone()))
                        }
                        _ => Ok(vec![]),
                    }
                }
                other => panic!("unexpected inventory request {other:?}"),
            }
        }
        async fn channel(&self, _: &str) -> Result<Channel, PageError> {
            unreachable!("no explicit channel scope")
        }
        async fn threads(
            &self,
            _: &Channel,
            _: Option<&str>,
        ) -> Result<crate::thread_listing::ThreadPage, PageError> {
            unreachable!("thread discovery is off")
        }
    }

    /// One discovery run of job `job` for user 9.
    async fn discover(
        store: &Arc<Store>,
        source: &ScriptedInventory,
        job: &str,
        options: &AccountSyncOptions,
    ) {
        create_account_job(store, job, "9").unwrap();
        discover_inventory(source, &JobCache::new(Arc::clone(store)), job, "9", options)
            .await
            .unwrap();
    }

    async fn fresh_since(store: &Arc<Store>, options: &AccountSyncOptions) -> Option<String> {
        fresh_inventory_cycle(&JobCache::new(Arc::clone(store)), "9", options)
            .await
            .unwrap()
            .map(|cycle| cycle.since)
    }

    /// Move the retained cycle of `options`' scope, and its waiting listing
    /// retry, `by` into the past.
    fn age_cycle(store: &Store, options: &AccountSyncOptions, by: Duration) {
        let key = discovery_scope_key(&options.scope);
        let mut state = store
            .account_discovery_checkpoint("9", &key)
            .unwrap()
            .unwrap();
        for field in ["/started_at", "/completed_at", "/listing_retry/failed_at"] {
            if let Some(at) = state.pointer_mut(field) {
                if let Some(text) = at.as_str() {
                    let shifted = chrono::DateTime::parse_from_rfc3339(text).unwrap() - by;
                    *at = json!(shifted.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
                }
            }
        }
        store
            .save_account_discovery_checkpoint("9", &key, &state, &now_iso())
            .unwrap();
    }

    fn retained_cycle(store: &Store, options: &AccountSyncOptions) -> Value {
        store
            .account_discovery_checkpoint("9", &discovery_scope_key(&options.scope))
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn a_cycle_larger_than_one_round_continues_where_it_stopped() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = ScriptedInventory::with_guilds(34);
        let options = AccountSyncOptions::default();

        discover(&store, &source, "one", &options).await;
        let first = source.take_requests();
        assert_eq!(first.len(), 33, "{first:?}");
        assert_eq!(first[..2], ["guilds", "dms"]);
        assert_eq!(first[32], "guild:31");
        let discovery = store.account_inventory("9").unwrap().unwrap().discovery;
        assert_eq!(
            discovery["inventory_refresh_in_progress"], true,
            "{discovery}"
        );
        assert_eq!(discovery["budget_blocked"], json!([]), "{discovery}");
        assert!(discovery["discovery_cycle_completed_at"].is_null());
        assert!(fresh_since(&store, &options).await.is_none());

        // A process restart between rounds does not start the cycle over.
        store.interrupt_account_inventories(&now_iso()).unwrap();
        discover(&store, &source, "two", &options).await;
        assert_eq!(source.take_requests(), ["guild:32", "guild:33", "guild:34"]);
        let discovery = store.account_inventory("9").unwrap().unwrap().discovery;
        assert_eq!(
            discovery["inventory_refresh_in_progress"], false,
            "{discovery}"
        );
        assert!(discovery["discovery_cycle_completed_at"].is_string());
        let since = fresh_since(&store, &options).await.unwrap();
        assert_eq!(
            Some(since.as_str()),
            retained_cycle(&store, &options)["started_at"].as_str()
        );

        // Another scope is another cycle.
        let mut excluding = options.clone();
        excluding.scope.exclude_guild_ids = vec!["5".into()];
        assert!(fresh_since(&store, &excluding).await.is_none());
    }

    #[tokio::test]
    async fn a_failed_guild_listing_alone_is_retried_after_a_short_backoff() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let options = AccountSyncOptions::default();
        let failing = ScriptedInventory {
            guild_page_error: Some(json!({"code":"invalid_response","retryable":false})),
            ..ScriptedInventory::with_guilds(1)
        };
        discover(&store, &failing, "failed", &options).await;
        assert_eq!(failing.take_requests(), ["guilds", "dms"]);
        assert!(retained_cycle(&store, &options)["completed_at"].is_string());
        assert!(
            fresh_since(&store, &options).await.is_some(),
            "within the backoff"
        );

        age_cycle(&store, &options, Duration::hours(2));
        assert!(
            fresh_since(&store, &options).await.is_none(),
            "past the backoff"
        );
        let healthy = ScriptedInventory::with_guilds(1);
        discover(&store, &healthy, "retry", &options).await;
        assert_eq!(
            healthy.take_requests(),
            ["guilds", "guild:1"],
            "the DM listing that succeeded is not asked again"
        );
        let cycle = retained_cycle(&store, &options);
        assert!(cycle["listing_retry"].is_null(), "{cycle}");

        age_cycle(&store, &options, Duration::hours(2));
        assert!(
            fresh_since(&store, &options).await.is_some(),
            "a complete cycle stays fresh for the whole interval"
        );
    }

    #[tokio::test]
    async fn a_listing_that_keeps_failing_costs_at_most_one_request_an_hour() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let options = AccountSyncOptions::default();
        // The first round lists only the guilds, so the DM listing fails half an
        // hour into the cycle and its retries fall between the daily restarts.
        let first_round = AccountSyncOptions {
            max_discovery_http_requests: 3,
            ..options.clone()
        };
        let source = ScriptedInventory {
            dm_error: Some(json!({"code":"invalid_response","retryable":false})),
            ..ScriptedInventory::with_guilds(34)
        };
        let mut requests = Vec::new();
        for round in 0..=56_i64 {
            let minute = round * 30;
            let round_options = if round == 0 { &first_round } else { &options };
            if fresh_since(&store, round_options).await.is_none() {
                discover(&store, &source, &format!("round-{round}"), round_options).await;
            }
            requests.extend(
                source
                    .take_requests()
                    .into_iter()
                    .map(|request| (minute, request)),
            );
            age_cycle(&store, &options, Duration::minutes(30));
        }
        let at = |name: &str| -> Vec<i64> {
            requests
                .iter()
                .filter(|(_, request)| request == name)
                .map(|(minute, _)| *minute)
                .collect()
        };
        assert_eq!(at("guilds"), [0, 1440]);
        let guild_channels = requests
            .iter()
            .filter(|(_, request)| request.starts_with("guild:"))
            .count();
        assert_eq!(guild_channels, 68, "two cycles of 34 guilds");
        let dms = at("dms");
        assert!(dms.len() >= 20, "retried every hour: {dms:?}");
        assert!(
            dms.windows(2).all(|pair| pair[1] - pair[0] >= 60),
            "{dms:?}"
        );
    }

    #[tokio::test]
    async fn an_unfinished_cycle_older_than_the_interval_starts_over_keeping_its_failures() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let options = AccountSyncOptions::default();
        let source = ScriptedInventory {
            failing_guild: Some((
                "2".into(),
                json!({"code":"discord_error","http_status":500,"retryable":true}),
            )),
            ..ScriptedInventory::with_guilds(3)
        };
        discover(&store, &source, "one", &options).await;
        assert_eq!(
            source.take_requests(),
            ["guilds", "dms", "guild:1", "guild:2", "guild:3"]
        );
        discover(&store, &source, "two", &options).await;
        assert_eq!(
            source.take_requests(),
            ["guild:2"],
            "retried, not restarted"
        );
        assert!(fresh_since(&store, &options).await.is_none());

        age_cycle(&store, &options, Duration::hours(25));
        discover(&store, &source, "three", &options).await;
        let requests = source.take_requests();
        assert_eq!(requests[..2], ["guilds", "dms"], "{requests:?}");
        let cycle = retained_cycle(&store, &options);
        assert!(
            cycle["failures"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|failure| failure["guild_id"] == "2")
                .count()
                >= 3,
            "{cycle}"
        );
    }

    #[tokio::test]
    async fn the_discovered_dm_list_answers_list_dms() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let dm: Channel = serde_json::from_value(json!({
            "id":"70","type":1,"last_message_id":"700",
            "recipients":[{"id":"5","username":"alice"}]
        }))
        .unwrap();
        let source = ScriptedInventory {
            dms: vec![dm],
            ..Default::default()
        };
        discover(&store, &source, "one", &AccountSyncOptions::default()).await;
        let snapshot = store.dm_list_snapshot("9").unwrap().unwrap();
        assert_eq!(snapshot.dms.len(), 1);
        assert_eq!(snapshot.dms[0].channel_id, "70");
    }

    /// Options that let discovery crawl thread search.
    fn thread_discovery_on(max_discovery_http_requests: u32) -> AccountSyncOptions {
        AccountSyncOptions {
            max_discovery_http_requests,
            traffic: TrafficPolicy {
                thread_discovery: ThreadDiscovery::On,
                ..TrafficPolicy::default()
            },
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn discovery_resumes_later_thread_parent_and_reports_too_small_budget() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = ThreadDiscoveryFixture::default();
        let mut options = thread_discovery_on(6);
        options.scope.guild_ids = Some(vec!["10".into(), "20".into()]);
        create_account_job(&store, "one", "9").unwrap();
        discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "one",
            "9",
            &options,
        )
        .await
        .unwrap();
        options.max_discovery_http_requests = 2;
        create_account_job(&store, "small", "9").unwrap();
        discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "small",
            "9",
            &options,
        )
        .await
        .unwrap();
        assert!(source.calls.lock().unwrap().is_empty());
        assert_eq!(
            store.account_inventory("9").unwrap().unwrap().discovery["budget_blocked"][0]
                ["required_http_attempt_upper_bound"],
            3
        );
        options.max_discovery_http_requests = 3;
        for job in ["two", "three"] {
            create_account_job(&store, job, "9").unwrap();
            discover_inventory(
                &source,
                &JobCache::new(Arc::clone(&store)),
                job,
                "9",
                &options,
            )
            .await
            .unwrap();
        }
        let mut calls = source.calls.lock().unwrap().clone();
        calls.sort();
        assert_eq!(calls, vec!["100", "200"]);
    }
    #[tokio::test]
    async fn discovery_denial_is_retained_across_new_scope_and_parent_metadata() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = ThreadDiscoveryFixture {
            deny: true,
            ..Default::default()
        };
        let mut options = thread_discovery_on(30);
        options.scope.guild_ids = Some(vec!["10".into()]);
        for job in ["one", "two"] {
            if job == "two" {
                options.scope.guild_ids = Some(vec!["10".into(), "20".into()]);
            }
            create_account_job(&store, job, "9").unwrap();
            discover_inventory(
                &source,
                &JobCache::new(Arc::clone(&store)),
                job,
                "9",
                &options,
            )
            .await
            .unwrap();
        }
        assert_eq!(*source.calls.lock().unwrap(), vec!["100", "200"]);
    }

    #[tokio::test]
    async fn turning_thread_discovery_off_restarts_a_cycle_with_pending_thread_searches() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let cache = JobCache::new(Arc::clone(&store));
        let source = ThreadDiscoveryFixture::default();
        let mut options = thread_discovery_on(6);
        options.scope.guild_ids = Some(vec!["10".into(), "20".into()]);
        create_account_job(&store, "on", "9").unwrap();
        discover_inventory(&source, &cache, "on", "9", &options)
            .await
            .unwrap();
        assert!(
            fresh_inventory_cycle(&cache, "9", &options)
                .await
                .unwrap()
                .is_none(),
            "two thread searches are pending"
        );
        options.traffic.thread_discovery = ThreadDiscovery::Off;
        create_account_job(&store, "off", "9").unwrap();
        discover_inventory(&source, &cache, "off", "9", &options)
            .await
            .unwrap();
        assert!(source.calls.lock().unwrap().is_empty());
        assert_eq!(
            *source.listings.lock().unwrap(),
            vec!["10", "20", "10", "20"],
            "the guild channel lists are read again"
        );
        assert!(fresh_inventory_cycle(&cache, "9", &options)
            .await
            .unwrap()
            .is_some());
    }

    const GUILDS: &str = r#"[{"id":"10","name":"g"}]"#;
    const GUILD_CHANNELS: &str = r#"[{"id":"100","guild_id":"10","name":"general","type":0}]"#;

    /// One account round for user 9 against a fake Discord that answers
    /// `bodies` in order; the report and the paths Discord was asked for.
    async fn round_against_discord(
        store: &Arc<Store>,
        job: &str,
        bodies: &[&str],
        options: AccountSyncOptions,
    ) -> (Value, Vec<String>) {
        let mock = crate::api::tests::spawn_mock(
            bodies.iter().map(|body| (200, body.to_string())).collect(),
        )
        .await;
        create_account_job(store, job, "9").unwrap();
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            mock.base.clone(),
            1,
        )
        .unwrap();
        let report = run_sync(
            client,
            store,
            JobCache::new(Arc::clone(store)),
            crate::account_jobs::AccountJobs::new().start(job),
            "9".into(),
            options,
        )
        .await
        .unwrap();
        let paths = mock
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|line| {
                line.split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect();
        (report, paths)
    }

    #[tokio::test]
    async fn a_default_round_never_searches_threads_or_reads_channel_metadata() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let (report, paths) = round_against_discord(
            &store,
            "off",
            &[GUILDS, "[]", GUILD_CHANNELS, "[]"],
            AccountSyncOptions::default(),
        )
        .await;
        assert!(report["inventory_refresh_skipped"].is_null(), "{report}");
        assert_eq!(report["inventory_refresh_in_progress"], false, "{report}");
        assert_eq!(report["budgets"]["max_targets"], 10, "{report}");
        assert_eq!(paths.len(), 4, "{paths:?}");
        assert!(paths[0].contains("/users/@me/guilds"), "{paths:?}");
        assert!(paths[1].ends_with("/users/@me/channels"), "{paths:?}");
        assert!(paths[2].ends_with("/guilds/10/channels"), "{paths:?}");
        assert!(paths[3].contains("/channels/100/messages"), "{paths:?}");
        assert!(paths.iter().all(|path| !path.contains("/threads")));
        assert!(paths.iter().all(|path| !path.ends_with("/channels/100")));
    }

    #[tokio::test]
    async fn a_round_without_inventory_refresh_reads_only_messages() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        let channel: Channel =
            serde_json::from_value(json!({"id":"100","guild_id":"10","type":0})).unwrap();
        store.upsert_channel(&channel).unwrap();
        store
            .observe_account_targets("9", "g", &[channel], "2026-01-01T00:00:00Z")
            .unwrap();
        let options = AccountSyncOptions {
            refresh_inventory: false,
            ..Default::default()
        };
        let (_, paths) = round_against_discord(&store, "quiet", &["[]"], options).await;
        assert_eq!(paths.len(), 1, "{paths:?}");
        assert!(paths[0].contains("/channels/100/messages"), "{paths:?}");
    }

    #[tokio::test]
    async fn explicit_channels_without_thread_discovery_never_search_threads() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let mut options = AccountSyncOptions::default();
        options.scope.channel_ids = Some(vec!["100".into()]);
        let (_, paths) = round_against_discord(
            &store,
            "explicit",
            &[r#"{"id":"100","guild_id":"10","type":0}"#, "[]"],
            options,
        )
        .await;
        assert_eq!(paths.len(), 2, "{paths:?}");
        assert!(paths[0].ends_with("/channels/100"), "{paths:?}");
        assert!(paths[1].contains("/channels/100/messages"), "{paths:?}");
    }

    #[tokio::test]
    async fn thread_discovery_on_searches_each_parent_without_reading_its_metadata() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let (_, paths) = round_against_discord(
            &store,
            "on",
            &[
                GUILDS,
                "[]",
                GUILD_CHANNELS,
                r#"{"threads":[],"has_more":false}"#,
                "[]",
            ],
            thread_discovery_on(AccountSyncOptions::DEFAULT_MAX_DISCOVERY_HTTP_REQUESTS),
        )
        .await;
        assert_eq!(paths.len(), 5, "{paths:?}");
        assert!(
            paths[3].contains("/channels/100/threads/search"),
            "{paths:?}"
        );
        assert!(paths.iter().all(|path| !path.ends_with("/channels/100")));
    }

    #[tokio::test]
    async fn inventory_is_read_at_most_once_per_refresh_interval() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let (first, _) = round_against_discord(
            &store,
            "first",
            &[GUILDS, "[]", GUILD_CHANNELS, "[]"],
            AccountSyncOptions::default(),
        )
        .await;
        assert!(first["inventory_refresh_skipped"].is_null(), "{first}");

        let (second, paths) =
            round_against_discord(&store, "second", &["[]"], AccountSyncOptions::default()).await;
        let skipped = &second["inventory_refresh_skipped"];
        assert_eq!(skipped["reason"], "refreshed_within_interval", "{second}");
        assert!(skipped["last_refreshed_at"].is_string(), "{second}");
        assert_eq!(skipped["refresh_interval_seconds"], 86_400, "{second}");
        assert!(
            paths.iter().all(|path| path.contains("/messages")),
            "{paths:?}"
        );

        let elapsed = AccountSyncOptions {
            traffic: TrafficPolicy {
                inventory_refresh_interval: std::time::Duration::ZERO,
                ..TrafficPolicy::default()
            },
            ..Default::default()
        };
        let (third, paths) = round_against_discord(
            &store,
            "third",
            &[GUILDS, "[]", GUILD_CHANNELS, "[]"],
            elapsed,
        )
        .await;
        assert!(third["inventory_refresh_skipped"].is_null(), "{third}");
        assert!(paths[0].contains("/users/@me/guilds"), "{paths:?}");
    }

    #[tokio::test]
    async fn a_failed_dm_listing_reports_its_waiting_retry_and_is_retried_alone() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let options = AccountSyncOptions::default();
        let (first, _) = round_against_discord(
            &store,
            "first",
            &[GUILDS, r#"{"not":"a list"}"#, GUILD_CHANNELS, "[]"],
            options.clone(),
        )
        .await;
        assert!(first["inventory_refresh_skipped"].is_null(), "{first}");

        let (second, paths) =
            round_against_discord(&store, "second", &["[]"], options.clone()).await;
        let skipped = &second["inventory_refresh_skipped"];
        assert_eq!(skipped["reason"], "listing_retry_pending", "{second}");
        assert_eq!(skipped["refresh_interval_seconds"], 86_400, "{second}");
        assert_eq!(
            skipped["listing_retry_operations"],
            json!(["dm_inventory"]),
            "{second}"
        );
        let retry_at = skipped["listing_retry_at"].as_str().unwrap();
        let wait = chrono::DateTime::parse_from_rfc3339(retry_at)
            .unwrap()
            .with_timezone(&Utc)
            - Utc::now();
        assert!(
            wait > Duration::minutes(55) && wait <= Duration::hours(1),
            "{second}"
        );
        assert!(
            paths.iter().all(|path| path.contains("/messages")),
            "{paths:?}"
        );
        let guild_targets = |store: &Store| {
            store
                .account_target_page("9", Some("10"), None, None, 10)
                .unwrap()
                .into_iter()
                .map(|target| (target.channel_id, target.generation, target.last_seen_at))
                .collect::<Vec<_>>()
        };
        let listed = guild_targets(&store);
        assert_eq!(listed.len(), 1, "{listed:?}");

        age_cycle(&store, &options, Duration::minutes(61));
        let (third, paths) =
            round_against_discord(&store, "third", &["[]", "[]"], options.clone()).await;
        assert!(third["inventory_refresh_skipped"].is_null(), "{third}");
        assert!(paths[0].ends_with("/users/@me/channels"), "{paths:?}");
        assert!(
            paths[1..].iter().all(|path| path.contains("/messages")),
            "only the DM listing is retried: {paths:?}"
        );
        assert_eq!(guild_targets(&store), listed);

        let (fourth, _) = round_against_discord(&store, "fourth", &["[]"], options).await;
        assert_eq!(
            fourth["inventory_refresh_skipped"]["reason"], "refreshed_within_interval",
            "{fourth}"
        );
    }

    struct GuildPages {
        pages: Mutex<std::collections::VecDeque<Vec<Guild>>>,
        after: Mutex<Vec<Option<String>>>,
    }
    #[async_trait::async_trait]
    impl GuildInventorySource for GuildPages {
        async fn guild_page(&self, after: Option<String>) -> Result<Vec<Guild>, PageError> {
            self.after.lock().unwrap().push(after);
            Ok(self.pages.lock().unwrap().pop_front().unwrap())
        }
    }
    #[tokio::test]
    async fn guild_inventory_continues_full_page_until_confirmed_exhaustion() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        create_account_job(&store, "guilds", "me").unwrap();
        let first = (1..=200)
            .map(|id| serde_json::from_value(json!({"id":id.to_string(),"name":"g"})).unwrap())
            .collect();
        let source = GuildPages {
            pages: Mutex::new([first, vec![]].into()),
            after: Mutex::new(vec![]),
        };
        let result = collect_guild_inventory(
            &source,
            &store,
            "guilds",
            &mut HttpAttemptBudget::new(10000),
        )
        .await
        .unwrap();
        assert_eq!(result.guilds.len(), 200);
        assert!(result.exhausted);
        assert_eq!(
            *source.after.lock().unwrap(),
            vec![None, Some("200".into())]
        );
    }

    #[tokio::test]
    async fn uninitialized_incremental_empty_page_keeps_cursor_unknown() {
        let mut state = state(false);
        state.target.next_direction = "incremental".into();
        state.target.history_status = "history_access_unknown".into();
        run_round(
            &state,
            &Source { messages: vec![] },
            job(),
            &AccountSyncOptions {
                max_targets: 1,
                page_size: 100,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(state.saved.lock().unwrap()[0].increment_after.is_none());
    }

    struct CancelGuildRead<'a> {
        store: &'a Store,
    }
    #[async_trait::async_trait]
    impl GuildInventorySource for CancelGuildRead<'_> {
        async fn guild_page(&self, _: Option<String>) -> Result<Vec<Guild>, PageError> {
            self.store
                .request_account_cancel("guilds", &now_iso())
                .unwrap();
            Ok(vec![])
        }
    }
    #[tokio::test]
    async fn cancellation_during_discovery_does_not_claim_exhaustion() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        create_account_job(&store, "guilds", "me").unwrap();
        let result = collect_guild_inventory(
            &CancelGuildRead { store: &store },
            &store,
            "guilds",
            &mut HttpAttemptBudget::new(10000),
        )
        .await
        .unwrap();
        assert!(!result.exhausted);
        assert!(store.account_cancel_requested("guilds").unwrap());
    }

    #[tokio::test]
    async fn later_latest_backfill_cannot_jump_incremental_over_pending_gap() {
        let mut state = state(false);
        state.target.history_status = "partial".into();
        state.target.increment_after = Some("100".into());
        let message=parse_message(json!({"id":"1000","channel_id":"1","content":"test","timestamp":"2026-01-01T00:00:00Z"})).unwrap();
        run_round(
            &state,
            &Source {
                messages: vec![message],
            },
            job(),
            &AccountSyncOptions {
                max_targets: 1,
                page_size: 1,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let checkpoints = state.saved.lock().unwrap();
        assert_eq!(checkpoints[0].increment_after.as_deref(), Some("100"));
        assert_eq!(checkpoints[0].backfill_before.as_deref(), Some("1000"));
    }

    #[tokio::test]
    async fn short_backfill_records_proven_upper_boundary_without_claiming_channel_start() {
        let mut state = state(false);
        state.target.history_status = "partial".into();
        state.target.backfill_before = Some("1000".into());
        state.target.increment_after = Some("2000".into());
        let message=parse_message(json!({"id":"900","channel_id":"1","content":"test","timestamp":"2026-01-01T00:00:00Z"})).unwrap();
        run_round(
            &state,
            &Source {
                messages: vec![message],
            },
            job(),
            &AccountSyncOptions {
                max_targets: 1,
                page_size: 50,
                refresh_inventory: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let checkpoints = state.saved.lock().unwrap();
        assert_eq!(
            checkpoints[0].page_interval,
            Some(("900".into(), "999".into()))
        );
        assert_eq!(checkpoints[0].history_status, "history_access_unknown");
    }

    #[test]
    fn large_account_summary_and_scoped_details_are_bounded() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        let channels: Vec<Channel> = (1..=13000)
            .map(|id| {
                serde_json::from_value(json!({"id":id.to_string(),"type":0,"guild_id":"42"}))
                    .unwrap()
            })
            .collect();
        store
            .observe_account_targets("me", "g", &channels, "2026-01-01T00:00:00Z")
            .unwrap();
        let failures:Vec<_>=(1..=13000).map(|id|json!({"channel_id":id.to_string(),"error":{"code":"failed","message":"x".repeat(1000)}})).collect();
        store
            .finish_account_inventory("g", "2026-01-01T00:00:00Z", &json!({"failures":failures}))
            .unwrap();
        let summary = account_coverage(&store, "me", DAY).unwrap();
        assert_eq!(summary["targets_total"], 13000);
        assert!(summary.to_string().len() < 65536);
        assert!(summary["targets"].as_array().unwrap().is_empty());
        assert_eq!(summary["inventory"]["discovery"]["failures_total"], 13000);
        let page = account_coverage_page(&store, "me", Some("42"), None, None, 2, DAY).unwrap();
        assert_eq!(page["targets_total"], 13000);
        assert_eq!(page["targets"].as_array().unwrap().len(), 2);
        assert_eq!(page["has_more"], true);
        assert!(page.to_string().len() < 65536);
        let next = account_coverage_page(
            &store,
            "me",
            Some("42"),
            None,
            page["next_cursor"].as_str(),
            2,
            DAY,
        )
        .unwrap();
        assert_ne!(
            page["targets"][1]["channel_id"],
            next["targets"][0]["channel_id"]
        );
        let empty = account_coverage(&store, "unknown", DAY).unwrap();
        assert_eq!(empty["inventory_initialized"], false);
        assert_eq!(empty["scope"], "account");
        assert_eq!(empty["targets_total"], 0);
        assert_eq!(empty["complete"], false);
    }

    #[tokio::test]
    async fn timed_out_discovery_does_not_leave_inventory_running() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            base,
            1,
        )
        .unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        create_account_job(&store, "slow", "9").unwrap();
        let options = AccountSyncOptions {
            execution_timeout: Some(std::time::Duration::from_millis(200)),
            ..Default::default()
        };
        let logs = LogCapture::start();
        let error = run_sync(
            client,
            &store,
            JobCache::new(Arc::clone(&store)),
            crate::account_jobs::AccountJobs::new().start("slow"),
            "9".into(),
            options,
        )
        .await
        .unwrap_err();
        assert_eq!(error.data["code"], "budget_timeout");
        let inventory = store.account_inventory("9").unwrap().unwrap();
        assert_eq!(inventory.generation, "inventory:slow");
        assert_eq!(inventory.status, "interrupted");
        assert_eq!(inventory.discovery["interruption"], "budget_timeout");
        assert_eq!(store.account_job("slow").unwrap().unwrap().status, "paused");
        let started = logs.line("account sync started");
        for field in [
            "job_id=\"slow\"",
            "max_targets=10",
            "max_discovery_http_requests=100",
            "max_body_http_requests=3000",
            "max_messages=100000",
            "thread_discovery=\"off\"",
        ] {
            assert!(started.contains(field), "{field}: {started}");
        }
        let paused = logs.line("account sync paused");
        assert!(paused.contains("status=\"paused\""), "{paused}");
        assert!(paused.contains("elapsed_ms="), "{paused}");
        assert!(paused.contains("code=\"budget_timeout\""), "{paused}");
        assert!(!logs.text().contains("SECRET-TOKEN"));
    }

    fn rejected_credential() -> PageError {
        PageError::CredentialRejected(
            json!({"error_source":"discord","code":"credential_rejected","retryable":false,"http_status":401,"discord_code":0,"action":crate::credential::ACTION}),
        )
    }

    struct RejectingSource {
        calls: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl AccountSource for RejectingSource {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.calls.lock().unwrap().push(target.channel_id.clone());
            Err(rejected_credential())
        }
    }

    #[tokio::test]
    async fn round_stops_at_the_first_credential_rejection_without_blaming_targets() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = ["1", "2", "3"]
            .into_iter()
            .map(|id| Channel {
                id: id.into(),
                kind: 1,
                ..Default::default()
            })
            .collect();
        store
            .observe_account_targets("me", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = RejectingSource {
            calls: Mutex::new(vec![]),
        };
        let error = run_round(&state, &source, job(), &AccountSyncOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.data["code"], "credential_rejected");
        assert_eq!(error.data["retryable"], false);
        assert_eq!(source.calls.lock().unwrap().len(), 1);
        assert!(store
            .account_gap_page("me", None, None, None, 10)
            .unwrap()
            .is_empty());
        assert!(store
            .account_targets("me")
            .unwrap()
            .iter()
            .all(|target| target.last_error.is_none() && target.history_status != "blocked"));
    }

    struct RejectingInventory {
        calls: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl InventorySource for RejectingInventory {
        async fn channel(&self, _: &str) -> Result<Channel, PageError> {
            unreachable!("no explicit channel scope")
        }
        async fn guilds(&self, after: Option<String>) -> Result<Vec<Guild>, PageError> {
            self.calls.lock().unwrap().push(format!("guilds:{after:?}"));
            Ok(vec![Guild {
                id: "10".into(),
                ..Default::default()
            }])
        }
        async fn channels(&self, request: DiscordRequest) -> Result<Vec<Channel>, PageError> {
            self.calls.lock().unwrap().push(format!("{request:?}"));
            Err(rejected_credential())
        }
        async fn threads(
            &self,
            _: &Channel,
            _: Option<&str>,
        ) -> Result<crate::thread_listing::ThreadPage, PageError> {
            panic!("no parents")
        }
    }

    #[tokio::test]
    async fn discovery_keeps_the_rejected_task_first_and_blocks_nothing() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let source = RejectingInventory {
            calls: Mutex::new(vec![]),
        };
        let mut options = AccountSyncOptions::default();
        options.scope.include_dms = false;
        create_account_job(&store, "disc", "9").unwrap();
        let error = discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "disc",
            "9",
            &options,
        )
        .await
        .unwrap_err();
        assert_eq!(error.data["code"], "credential_rejected");
        assert_eq!(
            *source.calls.lock().unwrap(),
            vec![
                "guilds:None".to_string(),
                format!(
                    "{:?}",
                    DiscordRequest::GetGuildChannels {
                        guild_id: "10".into()
                    }
                )
            ],
            "discovery stops at the first rejection"
        );
        let checkpoint = store
            .account_discovery_checkpoint("9", &discovery_scope_key(&options.scope))
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint["blocked"], json!([]));
        assert_eq!(checkpoint["failures"], json!([]));
        assert_eq!(
            checkpoint["pending"][0],
            json!({"GuildChannels":{"guild_id":"10"}})
        );
        assert!(store
            .account_discovery_blocked_operations("9")
            .unwrap()
            .is_empty());
    }

    fn superseded_credential() -> PageError {
        let api = ApiError::from_discord_error(
            &discord_api::DiscordError::CredentialSuperseded {
                discord_code: Some(0),
            },
            Some("GET /channels/{channel.id}/messages".into()),
        );
        PageError::from(api)
    }

    struct SupersededSource {
        calls: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl AccountSource for SupersededSource {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.calls.lock().unwrap().push(target.channel_id.clone());
            Err(superseded_credential())
        }
    }

    #[tokio::test]
    async fn a_401_for_a_replaced_token_leaves_targets_due_and_unblamed() {
        assert!(matches!(
            superseded_credential(),
            PageError::CredentialSuperseded
        ));
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = ["1", "2"]
            .into_iter()
            .map(|id| Channel {
                id: id.into(),
                kind: 1,
                ..Default::default()
            })
            .collect();
        store
            .observe_account_targets("me", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = SupersededSource {
            calls: Mutex::new(vec![]),
        };
        run_round(&state, &source, job(), &AccountSyncOptions::default())
            .await
            .unwrap();
        assert_eq!(source.calls.lock().unwrap().len(), 2, "the round went on");
        assert!(store
            .account_gap_page("me", None, None, None, 10)
            .unwrap()
            .is_empty());
        assert!(store
            .account_targets("me")
            .unwrap()
            .iter()
            .all(|target| target.last_error.is_none() && target.history_status != "blocked"));
    }

    struct SupersededInventory;
    #[async_trait::async_trait]
    impl InventorySource for SupersededInventory {
        async fn channel(&self, _: &str) -> Result<Channel, PageError> {
            unreachable!("no explicit channel scope")
        }
        async fn guilds(&self, _: Option<String>) -> Result<Vec<Guild>, PageError> {
            Ok(vec![Guild {
                id: "10".into(),
                ..Default::default()
            }])
        }
        async fn channels(&self, _: DiscordRequest) -> Result<Vec<Channel>, PageError> {
            Err(superseded_credential())
        }
        async fn threads(
            &self,
            _: &Channel,
            _: Option<&str>,
        ) -> Result<crate::thread_listing::ThreadPage, PageError> {
            panic!("no parents")
        }
    }

    #[tokio::test]
    async fn discovery_retries_a_task_answered_for_a_replaced_token_and_blames_nothing() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let mut options = AccountSyncOptions::default();
        options.scope.include_dms = false;
        create_account_job(&store, "disc", "9").unwrap();
        discover_inventory(
            &SupersededInventory,
            &JobCache::new(Arc::clone(&store)),
            "disc",
            "9",
            &options,
        )
        .await
        .unwrap();
        let checkpoint = store
            .account_discovery_checkpoint("9", &discovery_scope_key(&options.scope))
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint["blocked"], json!([]));
        assert_eq!(checkpoint["failures"], json!([]));
        assert_eq!(
            checkpoint["pending"][0],
            json!({"GuildChannels":{"guild_id":"10"}})
        );
    }

    fn bridge_refusal() -> PageError {
        let api = ApiError::from_discord_error(
            &discord_api::DiscordError::BridgeRateLimited {
                retry_after: std::time::Duration::from_secs(90),
            },
            Some("GET /channels/{channel.id}/messages".into()),
        );
        PageError::from(api)
    }

    struct RefusedSource {
        calls: Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl AccountSource for RefusedSource {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            self.calls.lock().unwrap().push(target.channel_id.clone());
            Err(bridge_refusal())
        }
    }

    #[tokio::test]
    async fn a_round_the_bridge_budget_refuses_pauses_and_blames_no_target() {
        assert!(matches!(bridge_refusal(), PageError::BridgeRateLimited(_)));
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = ["1", "2"]
            .into_iter()
            .map(|id| Channel {
                id: id.into(),
                kind: 1,
                ..Default::default()
            })
            .collect();
        store
            .observe_account_targets("me", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = RefusedSource {
            calls: Mutex::new(vec![]),
        };
        let job = run_round(&state, &source, job(), &AccountSyncOptions::default())
            .await
            .unwrap();
        assert_eq!(source.calls.lock().unwrap().len(), 1, "the round stopped");
        assert_eq!(job.status, "paused");
        assert_eq!(job.progress["pause_reason"]["code"], "bridge_rate_limited");
        assert_eq!(job.progress["pause_reason"]["retry_after_ms"], 90_000);
        assert_eq!(job.progress["failures_total"], 0);
        assert!(store
            .account_gap_page("me", None, None, None, 10)
            .unwrap()
            .is_empty());
        assert!(store
            .account_targets("me")
            .unwrap()
            .iter()
            .all(|target| target.last_error.is_none() && target.history_status != "blocked"));
    }

    /// A source whose request budget would refuse any page now.
    struct SpentBudgetSource {
        calls: Mutex<usize>,
    }
    #[async_trait::async_trait]
    impl AccountSource for SpentBudgetSource {
        async fn page(&self, _: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            *self.calls.lock().unwrap() += 1;
            Err(bridge_refusal())
        }
        fn budget_refusal(&self) -> Option<std::time::Duration> {
            Some(std::time::Duration::from_secs(120))
        }
    }

    #[tokio::test]
    async fn a_round_the_budget_would_refuse_attempts_nothing_so_targets_keep_their_turn() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let channels = [Channel {
            id: "1".into(),
            kind: 1,
            ..Default::default()
        }];
        store
            .observe_account_targets("me", "g", &channels, "2026-01-01")
            .unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = SpentBudgetSource {
            calls: Mutex::new(0),
        };
        let job = run_round(&state, &source, job(), &AccountSyncOptions::default())
            .await
            .unwrap();
        assert_eq!(*source.calls.lock().unwrap(), 0, "nothing was asked for");
        assert_eq!(job.status, "paused");
        assert_eq!(job.progress["attempted"], 0);
        assert_eq!(job.progress["pause_reason"]["code"], "bridge_rate_limited");
        assert_eq!(job.progress["pause_reason"]["retry_after_ms"], 120_000);
        let target = &store.account_targets("me").unwrap()[0];
        assert!(target.last_attempt_at.is_none(), "the target kept its turn");
    }

    struct RefusedInventory {
        channel_calls: Mutex<usize>,
    }
    #[async_trait::async_trait]
    impl InventorySource for RefusedInventory {
        async fn channel(&self, _: &str) -> Result<Channel, PageError> {
            unreachable!("no explicit channel scope")
        }
        async fn guilds(&self, _: Option<String>) -> Result<Vec<Guild>, PageError> {
            Ok(["10", "11"]
                .into_iter()
                .map(|id| Guild {
                    id: id.into(),
                    ..Default::default()
                })
                .collect())
        }
        async fn channels(&self, _: DiscordRequest) -> Result<Vec<Channel>, PageError> {
            *self.channel_calls.lock().unwrap() += 1;
            Err(bridge_refusal())
        }
        async fn threads(
            &self,
            _: &Channel,
            _: Option<&str>,
        ) -> Result<crate::thread_listing::ThreadPage, PageError> {
            panic!("no parents")
        }
    }

    #[tokio::test]
    async fn discovery_the_bridge_budget_refuses_stops_keeps_the_task_first_and_blames_nothing() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let mut options = AccountSyncOptions::default();
        options.scope.include_dms = false;
        create_account_job(&store, "disc", "9").unwrap();
        let source = RefusedInventory {
            channel_calls: Mutex::new(0),
        };
        discover_inventory(
            &source,
            &JobCache::new(Arc::clone(&store)),
            "disc",
            "9",
            &options,
        )
        .await
        .unwrap();
        assert_eq!(
            *source.channel_calls.lock().unwrap(),
            1,
            "discovery stopped"
        );
        let checkpoint = store
            .account_discovery_checkpoint("9", &discovery_scope_key(&options.scope))
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint["blocked"], json!([]));
        assert_eq!(checkpoint["failures"], json!([]));
        assert_eq!(
            checkpoint["pending"][0],
            json!({"GuildChannels":{"guild_id":"10"}})
        );
        assert_eq!(
            checkpoint["pending"][1],
            json!({"GuildChannels":{"guild_id":"11"}})
        );
        let inventory = store.account_inventory("9").unwrap().unwrap();
        assert_eq!(
            inventory.discovery["budget_blocked"][0]["code"],
            "bridge_rate_limited"
        );
        assert!(store
            .account_discovery_blocked_operations("9")
            .unwrap()
            .is_empty());
    }

    /// Answers every request with `401`, counting them.
    async fn unauthorized_discord() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                counted.fetch_add(1, Ordering::SeqCst);
                let mut request = [0_u8; 4096];
                let _ = stream.read(&mut request).await;
                let body = r#"{"message":"401: Unauthorized","code":0}"#;
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 401 Unauthorized\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            }
        });
        (base, requests)
    }

    #[tokio::test]
    async fn rejected_credential_fails_the_job_without_gaps_or_discovery_blocks() {
        let (base, requests) = unauthorized_discord().await;
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            base,
            1,
        )
        .unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets(
                "9",
                "g",
                &[Channel {
                    id: "1".into(),
                    kind: 1,
                    ..Default::default()
                }],
                "2026-01-01",
            )
            .unwrap();
        create_account_job(&store, "rejected", "9").unwrap();
        let logs = LogCapture::start();
        let error = run_sync(
            client,
            &store,
            JobCache::new(Arc::clone(&store)),
            crate::account_jobs::AccountJobs::new().start("rejected"),
            "9".into(),
            AccountSyncOptions::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.data["code"], "credential_rejected");
        assert_eq!(error.data["http_status"], 401);
        assert_eq!(error.data["action"], crate::credential::ACTION);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        let job = store.account_job("rejected").unwrap().unwrap();
        assert_eq!(job.status, "failed");
        assert_eq!(job.progress["error"]["code"], "credential_rejected");
        assert!(store
            .account_gap_page("9", None, None, None, 10)
            .unwrap()
            .is_empty());
        assert!(store.account_targets("9").unwrap()[0].last_error.is_none());
        assert!(store
            .account_discovery_blocked_operations("9")
            .unwrap()
            .is_empty());
        let failed = logs.line("account sync failed");
        for field in [
            "status=\"failed\"",
            "code=\"credential_rejected\"",
            "http_status=401",
            "discord_code=0",
        ] {
            assert!(failed.contains(field), "{field}: {failed}");
        }
        assert!(!logs.text().contains("SECRET-TOKEN"));
    }

    #[tokio::test]
    async fn failed_account_sync_warns_with_status_and_elapsed() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        create_account_job(&store, "mismatch", "9").unwrap();
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            "http://127.0.0.1:9".into(),
            1,
        )
        .unwrap();
        let logs = LogCapture::start();
        let error = run_sync(
            client,
            &store,
            JobCache::new(Arc::clone(&store)),
            crate::account_jobs::AccountJobs::new().start("mismatch"),
            "8".into(),
            AccountSyncOptions::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.data["code"], "account_mismatch");
        let failed = logs.line("account sync failed");
        assert!(failed.contains("WARN"), "{failed}");
        assert!(failed.contains("status=\"failed\""), "{failed}");
        assert!(failed.contains("elapsed_ms="), "{failed}");
        assert!(failed.contains("code=\"account_mismatch\""), "{failed}");
    }

    #[tokio::test]
    async fn ranking_waits_off_the_runtime_and_stops_at_the_round_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path().join("cache.sqlite3")).unwrap());
        let (leased_tx, leased) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let readers = (
                    store.lease_reader_for_test().unwrap(),
                    store.lease_reader_for_test().unwrap(),
                );
                leased_tx.send(()).unwrap();
                let _ = released.recv_timeout(std::time::Duration::from_secs(4));
                drop(readers);
            })
        };
        leased.recv().unwrap();
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ticker = {
            let ticks = Arc::clone(&ticks);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    ticks.fetch_add(1, Ordering::Relaxed);
                }
            })
        };
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let source = ObservedSource(Arc::new(AtomicBool::new(false)));
        let started = std::time::Instant::now();
        let outcome = run_round(
            &state,
            &source,
            job(),
            &AccountSyncOptions {
                execution_timeout: Some(std::time::Duration::from_millis(300)),
                ..Default::default()
            },
        )
        .await;
        ticker.abort();
        let error = outcome.unwrap_err().payload();
        assert_eq!(error["retryable"], true, "{error}");
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(ticks.load(Ordering::Relaxed) >= 3, "runtime stalled");
        let _ = release.send(());
        holder.join().unwrap();
    }

    fn ticker() -> (
        tokio::task::JoinHandle<()>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&ticks);
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                counter.fetch_add(1, Ordering::Relaxed);
            }
        });
        (task, ticks)
    }

    fn short_budgets(store: &Arc<Store>, write: std::time::Duration) -> JobCache {
        JobCache::with_budgets(
            Arc::clone(store),
            crate::job_cache::JobCacheBudgets {
                read: std::time::Duration::from_millis(100),
                write,
                ..Default::default()
            },
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn contended_cache_pauses_the_job_without_stalling_the_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        create_account_job(&store, "busy", "9").unwrap();
        let (leased_tx, leased) = std::sync::mpsc::channel();
        let holder = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let readers = (
                    store.lease_reader_for_test().unwrap(),
                    store.lease_reader_for_test().unwrap(),
                );
                let external = rusqlite::Connection::open(&path).unwrap();
                external.execute_batch("BEGIN IMMEDIATE").unwrap();
                leased_tx.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(500));
                external.execute_batch("ROLLBACK").unwrap();
                drop(readers);
            })
        };
        leased.recv().unwrap();
        let (ticker, ticks) = ticker();
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            "http://127.0.0.1:9".into(),
            1,
        )
        .unwrap();
        let started = std::time::Instant::now();
        let error = run_sync(
            client,
            &store,
            short_budgets(&store, std::time::Duration::from_secs(5)),
            crate::account_jobs::AccountJobs::new().start("busy"),
            "9".into(),
            AccountSyncOptions {
                refresh_inventory: false,
                max_duration_seconds: 30,
                ..Default::default()
            },
        )
        .await
        .unwrap_err()
        .payload();
        let ticked_while_contended = ticks.load(Ordering::Relaxed);
        ticker.abort();
        holder.join().unwrap();
        assert_eq!(error["error_source"], "cache", "{error}");
        assert_eq!(error["retryable"], true, "{error}");
        assert!(started.elapsed() < std::time::Duration::from_secs(3));
        assert!(ticked_while_contended >= 20, "runtime stalled");
        let job = store.account_job("busy").unwrap().unwrap();
        assert_eq!(job.status, "paused");
        assert_eq!(job.progress["error"]["retryable"], true);
    }

    /// Takes the database write lock from another connection while the page is in flight.
    struct LockingSource {
        path: std::path::PathBuf,
        lock: Mutex<Option<rusqlite::Connection>>,
    }
    #[async_trait::async_trait]
    impl AccountSource for LockingSource {
        async fn page(&self, target: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
            let external = rusqlite::Connection::open(&self.path).unwrap();
            external.execute_batch("BEGIN IMMEDIATE").unwrap();
            *self.lock.lock().unwrap() = Some(external);
            Ok(vec![Message {
                id: "500".into(),
                channel_id: target.channel_id.clone(),
                ..Default::default()
            }])
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn busy_page_persistence_stops_the_round_without_advancing_the_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channel = Channel {
            id: "1".into(),
            guild_id: Some("10".into()),
            kind: 0,
            ..Default::default()
        };
        store
            .observe_account_targets("9", "g", &[channel], "2026-01-01")
            .unwrap();
        let before = store.account_targets("9").unwrap();
        let state =
            SqliteAccountState::new(short_budgets(&store, std::time::Duration::from_millis(200)));
        let source = LockingSource {
            path,
            lock: Mutex::new(None),
        };
        let mut job = job();
        job.account_user_id = "9".into();
        let started = std::time::Instant::now();
        let error = run_round(&state, &source, job, &AccountSyncOptions::default())
            .await
            .unwrap_err()
            .payload();
        assert_eq!(error["retryable"], true, "{error}");
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        source.lock.lock().unwrap().take();
        let after = store.account_targets("9").unwrap();
        assert_eq!(after[0].backfill_before, before[0].backfill_before);
        assert_eq!(after[0].increment_after, before[0].increment_after);
        assert_eq!(after[0].history_status, "unfetched");
        assert!(store
            .channel_messages("1", 10, None, None)
            .unwrap()
            .is_empty());
    }

    /// One observed guild text channel `1` owned by account `9`.
    fn seeded_store() -> Arc<Store> {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .begin_account_inventory("9", "g", "2026-01-01")
            .unwrap();
        let channel = Channel {
            id: "1".into(),
            guild_id: Some("10".into()),
            kind: 0,
            ..Default::default()
        };
        store
            .observe_account_targets("9", "g", &[channel], "2026-01-01")
            .unwrap();
        store
    }

    #[tokio::test]
    async fn request_abandoned_at_the_deadline_keeps_the_target_due_without_a_failure() {
        struct Hanging;
        #[async_trait::async_trait]
        impl AccountSource for Hanging {
            async fn page(&self, _: &AccountTarget, _: u8) -> Result<Vec<Message>, PageError> {
                std::future::pending().await
            }
        }
        let store = seeded_store();
        let before = store.account_targets("9").unwrap();
        let state = SqliteAccountState::new(JobCache::new(Arc::clone(&store)));
        let mut job = job();
        job.account_user_id = "9".into();
        let report = run_round(
            &state,
            &Hanging,
            job,
            &AccountSyncOptions {
                execution_timeout: Some(std::time::Duration::from_millis(200)),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .progress;
        assert_eq!(report["status"], "paused");
        assert_eq!(report["attempted"], 1);
        assert_eq!(report["failures_total"], 0);
        let after = &store.account_targets("9").unwrap()[0];
        assert!(after.last_error.is_none(), "{:?}", after.last_error);
        assert_eq!(after.next_check_at, before[0].next_check_at);
    }

    #[tokio::test]
    async fn page_fetched_just_before_the_deadline_is_saved_and_advances_the_cursor() {
        let store = seeded_store();
        create_account_job(&store, "edge", "9").unwrap();
        let budget = std::time::Duration::from_millis(800);
        let started = tokio::time::Instant::now();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let contended = Arc::clone(&store);
        let server = tokio::spawn(async move {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut lines = tokio::io::BufReader::new(read).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
            }
            // Holding the in-memory store's only connection delays every cache
            // call after the response until past the deadline.
            let hold = (started + budget + std::time::Duration::from_millis(300))
                .saturating_duration_since(tokio::time::Instant::now());
            let (leased_tx, leased) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                let lease = contended.lease_reader_for_test().unwrap();
                leased_tx.send(()).unwrap();
                std::thread::sleep(hold);
                drop(lease);
            });
            leased.recv().unwrap();
            tokio::time::sleep_until(started + budget - std::time::Duration::from_millis(150))
                .await;
            let body = r#"[{"id":"500","channel_id":"1","content":"edge","timestamp":"2026-10-07T08:30:00Z","author":{"id":"7"}}]"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            write.write_all(response.as_bytes()).await.unwrap();
            write.flush().await.unwrap();
            holder
        });
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("SECRET-TOKEN").unwrap(),
            discord_api::TokenKind::User,
            base,
            1,
        )
        .unwrap();
        let report = run_sync(
            client,
            &store,
            JobCache::new(Arc::clone(&store)),
            crate::account_jobs::AccountJobs::new().start("edge"),
            "9".into(),
            AccountSyncOptions {
                refresh_inventory: false,
                execution_timeout: Some(budget),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let holder = server.await.unwrap();
        tokio::task::spawn_blocking(move || holder.join().unwrap())
            .await
            .unwrap();
        assert!(
            started.elapsed() > budget,
            "the commit outlived the deadline"
        );
        assert_eq!(report["status"], "paused", "{report}");
        assert_eq!(report["synced"], 1, "{report}");
        let target = &store.account_targets("9").unwrap()[0];
        assert_eq!(target.increment_after.as_deref(), Some("500"));
        assert!(target.last_error.is_none(), "{:?}", target.last_error);
        assert_eq!(
            store.channel_messages("1", 10, None, None).unwrap().len(),
            1
        );
        assert_eq!(store.account_job("edge").unwrap().unwrap().status, "paused");
    }

    #[tokio::test]
    async fn settled_outcome_is_visible_while_the_terminal_record_waits_for_the_writer() {
        use crate::account_jobs::{AccountJobs, LocalAccountJob};
        for (hold_ms, settle_ms, durable) in [(1200, 5000, "paused"), (1200, 300, "pending")] {
            let store = seeded_store();
            create_account_job(&store, "held", "9").unwrap();
            let (leased_tx, leased) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let holder = {
                let store = Arc::clone(&store);
                std::thread::spawn(move || {
                    let lease = store.lease_reader_for_test().unwrap();
                    leased_tx.send(()).unwrap();
                    let _ = released.recv_timeout(std::time::Duration::from_millis(hold_ms));
                    drop(lease);
                })
            };
            leased.recv().unwrap();
            let jobs = AccountJobs::new();
            let cache = JobCache::with_budgets(
                Arc::clone(&store),
                crate::job_cache::JobCacheBudgets {
                    read: std::time::Duration::from_millis(100),
                    write: std::time::Duration::from_millis(100),
                    settle: std::time::Duration::from_millis(settle_ms),
                },
            );
            let client = discord_api::DiscordClient::with_options(
                discord_api::Token::new("SECRET-TOKEN").unwrap(),
                discord_api::TokenKind::User,
                "http://127.0.0.1:9".into(),
                1,
            )
            .unwrap();
            let started = std::time::Instant::now();
            let worker = tokio::spawn(run_sync(
                client,
                &store,
                cache,
                jobs.start("held"),
                "9".into(),
                AccountSyncOptions {
                    refresh_inventory: false,
                    ..Default::default()
                },
            ));
            let settled = loop {
                if let Some(LocalAccountJob::Settled(progress)) = jobs.get("held") {
                    break progress;
                }
                assert!(started.elapsed() < std::time::Duration::from_secs(1));
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            };
            assert_eq!(settled["status"], "paused", "{settled}");
            assert_eq!(settled["error"]["code"], "CACHE_BUSY", "{settled}");
            assert!(
                !holder.is_finished(),
                "settled only after the writer was released"
            );
            let error = worker.await.unwrap().unwrap_err().payload();
            assert_eq!(error["retryable"], true, "{error}");
            let _ = release.send(());
            holder.join().unwrap();
            assert!(started.elapsed() < std::time::Duration::from_secs(4));
            let job = store.account_job("held").unwrap().unwrap();
            assert_eq!(job.status, durable);
        }
    }
}
