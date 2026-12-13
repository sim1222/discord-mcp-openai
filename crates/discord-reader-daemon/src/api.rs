//! Discord-backed implementation of [`ReaderApi`].
//!
//! Everything here is read-only: the only network operations are the
//! allowlisted `GET` requests of [`DiscordRequest`]. Fetched data is written
//! to the SQLite cache; search reads the cache first.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use discord_api::account_observation::ObservationError;
use discord_api::endpoints::{MessageSearchSort, MAX_MESSAGES_PER_PAGE, MESSAGE_SEARCH_PAGE};
use discord_api::types::{
    AttachmentView, Channel, ChannelView, DmView, Guild, GuildView, Message, MessageSnapshotView,
    MessageView, User,
};
use discord_api::{ApiError, DiscordRequest, ErrorSource, SharedDiscordClient};
use discord_store::{SearchQuery, Store, StoreError};
use serde_json::{json, Value};

use crate::account_jobs::{AccountJobs, LocalAccountJob};
use crate::cache_task;
use crate::cache_write::{CacheWrite, CacheWriteTally};
use crate::cached_reads::{
    self, live_read, Fallback, LiveRead, PageWindow, ReplyTargets, LIVE_READ_DEADLINE,
};
use crate::gateway_observation::{GatewayMode, GatewayObservation, ShortObservation};
use crate::live_account::LiveAccount;
use crate::live_page::LivePage;
use crate::message_lookup::{parse_message, DiscordMessageLookup, LookupError, MessageLookup};
use crate::rpc::{
    AccountSyncParams, AfterParams, BeforeParams, ChangedChannelsParams, ChannelParams,
    ContextParams, GuildIdParams, InboxFilter, InboxStateParams, MemberParams, MessageEventsParams,
    MessageParams, ReadStateParams, ReaderApi, RpcError, SearchParams, StatusParams,
    SyncProgressParams, SyncStartParams, ThreadParams, ThreadsParams,
};
use crate::scoped_sync::{
    run_scoped_sync, select_targets, CancelOutcome, ScopedSyncJobs, ScopedSyncPlan, SyncScope,
    TargetRequest,
};
use crate::status_query::{METADATA_CHECK_BUDGET, STATUS_BUDGET};

/// Reads Discord on demand and caches the results.
pub struct DaemonApi {
    client: SharedDiscordClient,
    store: Arc<Store>,
    /// Memoized current user id (`GetCurrentUser`), fetched once per process.
    me_id: Mutex<Option<String>>,
    /// The `get_me` view memoized with `me_id` from the same request.
    me: Mutex<Option<Value>>,
    /// Held while the identity is fetched, so one process sends one request.
    identity_fetch: tokio::sync::Mutex<()>,
    /// Cached channel metadata; unknown channels are fetched once per process.
    channels: Arc<crate::channel_metadata::ChannelDirectory>,
    traffic: crate::traffic_policy::TrafficPolicy,
    /// Account jobs started by this process, settled before their durable record.
    account_jobs: Arc<AccountJobs>,
    /// In-memory registry of scoped `start_sync` jobs.
    scoped_jobs: Arc<ScopedSyncJobs>,
    account_sync_lock: Arc<tokio::sync::Mutex<()>>,
    observation_lock: tokio::sync::Mutex<()>,
    /// The operator's switch; every account observation goes through it.
    gateway_observation: GatewayObservation,
    /// The persistent session, in `persistent` mode.
    live_account: Option<Arc<LiveAccount>>,
    /// The Gateway ledger: holds on record in every mode, and where a short
    /// session records what it learns.
    ledger: Arc<crate::StoreSessionLedger>,
    /// The ledger's view of the holds.
    holds: Arc<crate::HoldsOnRecord>,
    /// Page reads Discord answered moments ago.
    fresh: crate::fresh_answers::FreshAnswers,
}

impl std::fmt::Debug for DaemonApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonApi")
            .field("client", &self.client)
            .field("gateway_observation", &self.gateway_observation)
            .finish_non_exhaustive()
    }
}

fn api_error(error: discord_api::DiscordError) -> RpcError {
    rpc_error_from_api(ApiError::from_discord_error(&error, None), None)
}

fn member_cache_error(
    error: discord_store::StoreError,
    stage: &str,
    historical: Value,
) -> RpcError {
    let mut error = store_error(error);
    if let Some(data) = error.data.as_mut() {
        data["error"]["operation"] = json!("get_member");
        data["error"]["cache_stage"] = json!(stage);
        data["error"]["role_membership_status"] = json!("unknown");
        data["error"]["last_observed"] = historical;
    }
    error
}

/// The search order from the caller's `sort` and `sort_order`; only the
/// orders the web client offers are accepted.
fn search_sort(sort: Option<&str>, order: Option<&str>) -> Result<MessageSearchSort, RpcError> {
    match (sort.unwrap_or("timestamp"), order.unwrap_or("desc")) {
        ("timestamp", "desc") => Ok(MessageSearchSort::Newest),
        ("timestamp", "asc") => Ok(MessageSearchSort::Oldest),
        ("relevance", "desc") => Ok(MessageSearchSort::Relevance),
        _ => Err(RpcError::invalid_params(
            "sort must be timestamp (sort_order desc or asc) or relevance (sort_order desc)",
        )),
    }
}

/// Discord's search operators. The web client turns each into a parameter
/// of its own and sends only the remaining text as `content`.
const SEARCH_OPERATORS: [&str; 8] = [
    "from:",
    "mentions:",
    "has:",
    "before:",
    "after:",
    "during:",
    "in:",
    "pinned:",
];

/// The search `content` for `query`, which must be free text: an operator
/// sent as text would not filter anything, so it is refused instead.
fn free_text_search(query: &str) -> Result<String, RpcError> {
    let operator = query.split_whitespace().find_map(|word| {
        let word = word.to_ascii_lowercase();
        SEARCH_OPERATORS
            .into_iter()
            .find(|operator| word.starts_with(operator))
    });
    match operator {
        Some(operator) => Err(RpcError::invalid_params(format!(
            "search_server_side takes free text only; the search operator `{operator}` is not supported"
        ))),
        None => Ok(query.to_owned()),
    }
}

/// The retryable error for a search answered while Discord indexes the
/// guild (HTTP 202, code 110000), or with no result count at all.
fn search_index_not_ready(request: &DiscordRequest, body: &Value, context: Value) -> RpcError {
    RpcError::structured(
        -32000,
        json!({"error": {"error_source":"discord","code":"index_not_ready",
            "discord_code":body.get("code").and_then(Value::as_i64),"retryable":true,
            "retry_after_ms":body["retry_after"].as_f64().map(|seconds| (seconds * 1000.0) as u64),
            "operation":request.bucket_key(),"message":"Discord search index is not ready"},
            "context": context}),
    )
}

fn store_error(error: discord_store::StoreError) -> RpcError {
    tracing::error!(%error, code = error.code(), "cache operation failed");
    RpcError::structured(
        crate::rpc::CACHE_ERROR,
        json!({"error": {
            "error_source": "cache", "code": error.code(),
            "operation": "cache", "retryable": error.retryable(),
            "message": "cache operation failed; inspect daemon database diagnostics"
        }}),
    )
}

fn lookup_error(error: LookupError) -> RpcError {
    RpcError::structured(-32005, json!({"error": error.error_payload()}))
}

fn sync_job_running(running_job_id: &str) -> RpcError {
    RpcError::structured(
        -32007,
        json!({"error":{"code":"SYNC_JOB_RUNNING","error_source":"orchestration","operation":"start_sync","retryable":true,"running_job_id":running_job_id,"http_status":null,"discord_code":null,"message":"a scoped sync job is already running; cancel it or wait for it to finish"}}),
    )
}

const INBOX_REFRESH_CHANNELS: u32 = 10;
/// Total wall clock for `refresh=true` channel fetches before the cached inbox scan.
const INBOX_REFRESH_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);

fn identity_not_initialized() -> RpcError {
    RpcError::structured(
        -32005,
        json!({"error":{
            "error_source":"daemon", "code":"IDENTITY_NOT_INITIALIZED", "retryable":false,
            "message":"Call get_me first to initialize the current account identity"
        }}),
    )
}

fn inbox_scan_error(error: crate::inbox_scan::ScanError) -> RpcError {
    match error {
        crate::inbox_scan::ScanError::InvalidParams(message) => RpcError::invalid_params(message),
        crate::inbox_scan::ScanError::Cache(error) => store_error(error),
    }
}

/// Wall clock of one `list_recent_mentions` page.
const RECENT_MENTIONS_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

fn recent_mentions_timeout() -> RpcError {
    RpcError::structured(
        -32005,
        json!({"error":{
            "error_source":"daemon", "code":"RECENT_MENTIONS_TIMEOUT", "retryable":true,
            "message":"Recent mention query exceeded its time budget; retry with a narrower scope"
        }}),
    )
}

/// Map a structured [`ApiError`] to a machine-readable [`RpcError`].
///
/// The `error_source` selects the JSON-RPC code so callers can branch on
/// retry behaviour without parsing prose:
/// `-32000` Discord, `-32001` transport, `-32002` rate limit, `-32003`
/// client/invalid. The full structured error is embedded in the message as
/// JSON so nothing is flattened into an empty result.
fn rpc_error_from_api(api: ApiError, context: Option<Value>) -> RpcError {
    let code = match api.error_source {
        ErrorSource::Discord => -32000,
        ErrorSource::Transport => -32001,
        ErrorSource::RateLimit => -32002,
        ErrorSource::Client => -32003,
    };
    let payload = json!({"error": crate::credential::discord_failure(&api), "context": context});
    RpcError::structured(code, payload)
}

/// Map a failed Gateway observation of `get_read_state`.
///
/// A rejected credential reports like any other: Discord source, code
/// `credential_rejected`, no HTTP status, and the operator action.
fn observation_error(error: ObservationError) -> RpcError {
    let (code, retryable, close_code, http_status) = match &error {
        ObservationError::CredentialRejected(rejection) => {
            return rpc_error_from_api(
                ApiError::credential_rejected((**rejection).clone(), Some("get_read_state".into())),
                None,
            )
        }
        ObservationError::Unsupported => ("unsupported", false, None, None),
        ObservationError::Transport => ("observation_failed", true, None, None),
        ObservationError::Timeout => ("timeout", true, None, None),
        ObservationError::InvalidPayload => ("observation_failed", false, None, None),
        // 4010-4014: shard, API version or intents the session cannot change.
        ObservationError::Closed { code, .. } => (
            "session_closed",
            !matches!(code, Some(4010..=4014)),
            *code,
            None,
        ),
        ObservationError::InvalidSession => ("invalid_session", true, None, None),
        ObservationError::ReconnectRequested => ("reconnect_requested", true, None, None),
        ObservationError::HeartbeatTimeout => ("heartbeat_timeout", true, None, None),
        ObservationError::UpgradeRejected { http_status } => (
            "upgrade_rejected",
            matches!(http_status, 429 | 500..=599),
            None,
            Some(*http_status),
        ),
    };
    RpcError::structured(
        -32005,
        json!({"error":{"error_source":"gateway","code":code,"operation":"get_read_state","retryable":retryable,"close_code":close_code,"http_status":http_status,"message":error.to_string(),"discord_mention_count":null}}),
    )
}

impl DaemonApi {
    /// Run this request's cache work off the async runtime within `budget`.
    ///
    /// `work` reports its own failures as RPC errors; an expired budget or a
    /// failed task becomes a retryable cache error.
    async fn on_cache<T, F>(&self, budget: Duration, work: F) -> Result<T, RpcError>
    where
        T: Send + 'static,
        F: FnOnce(&Store) -> Result<T, RpcError> + Send + 'static,
    {
        cache_task::run(&self.store, budget, move |store| Ok(work(store)))
            .await
            .map_err(store_error)?
    }

    async fn ensure_target_execution(&self, channel: &str) -> Result<(), RpcError> {
        if !self.has_execution_restrictions().await? {
            return Ok(());
        }
        let user = self.me_user_id().await?;
        self.target_execution_verdict(&user, channel).await
    }

    async fn has_execution_restrictions(&self) -> Result<bool, RpcError> {
        cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, |store| {
            store.has_execution_restrictions()
        })
        .await
        .map_err(store_error)
    }

    /// Execution policy decided from local state only; `Ok(false)` when the
    /// account identity needed to evaluate retained restrictions is unknown.
    async fn cached_target_execution(&self, channel: &str) -> Result<bool, RpcError> {
        if !self.has_execution_restrictions().await? {
            return Ok(true);
        }
        let Some(user) = self.me_id.lock().expect("me_id lock").clone() else {
            return Ok(false);
        };
        self.target_execution_verdict(&user, channel)
            .await
            .map(|()| true)
    }

    async fn target_execution_verdict(&self, user: &str, channel: &str) -> Result<(), RpcError> {
        let (owner, target) = (user.to_owned(), channel.to_owned());
        let (withheld, scope_known) =
            cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, move |store| {
                if store.target_sync_withheld(&owner, &target)? {
                    return Ok((true, true));
                }
                Ok((false, store.target_execution_scope_known(&owner, &target)?))
            })
            .await
            .map_err(store_error)?;
        if withheld {
            return Err(RpcError::structured(
                -32006,
                json!({"error":{"code":"ACQUISITION_WITHHELD","error_source":"orchestration","layer":"unknown","operation":"read_messages","channel_id":channel,"http_status":null,"discord_code":null,"retryable":false,"requires_user_action":true,"reason":"retained_restriction_requires_explicit_resolution","message":"target acquisition is withheld; inspect account gaps and exclusions"}}),
            ));
        }
        if !scope_known {
            return Err(RpcError::structured(
                -32006,
                json!({"error":{"code":"ACQUISITION_SCOPE_UNKNOWN","error_source":"orchestration","layer":"unknown","operation":"read_messages","channel_id":channel,"http_status":null,"discord_code":null,"retryable":false,"requires_user_action":true,"reason":"target_guild_or_parent_scope_not_proven","message":"target scope is unknown under retained restrictions; obtain metadata evidence before body access"}}),
            ));
        }
        Ok(())
    }
    /// Serve reads through `client` and `store` under the default
    /// [`TrafficPolicy`](crate::TrafficPolicy); `gateway_observation`
    /// decides whether `get_read_state` may open a Gateway session.
    ///
    /// The API reports and honours the Gateway holds of `ledger`, and a
    /// short session records there what it learns. Give the client the same
    /// ledger (`DiscordClient::with_hold_ledger`) so a REST 401 counts here
    /// at once, and the persistent session too.
    pub fn new(
        client: SharedDiscordClient,
        store: Arc<Store>,
        gateway_observation: GatewayObservation,
        ledger: Arc<crate::StoreSessionLedger>,
    ) -> Self {
        let traffic = crate::traffic_policy::TrafficPolicy::default();
        Self {
            channels: Self::channel_directory(&client, &store, &traffic),
            client,
            store,
            me_id: Mutex::new(None),
            me: Mutex::new(None),
            identity_fetch: tokio::sync::Mutex::new(()),
            traffic,
            account_jobs: AccountJobs::new(),
            scoped_jobs: ScopedSyncJobs::new(),
            account_sync_lock: Arc::new(tokio::sync::Mutex::new(())),
            observation_lock: tokio::sync::Mutex::new(()),
            gateway_observation,
            live_account: None,
            holds: ledger.holds_on_record(),
            ledger,
            fresh: crate::fresh_answers::FreshAnswers::new(
                crate::fresh_answers::FreshAnswers::WINDOW,
                crate::fresh_answers::FreshAnswers::CAPACITY,
            ),
        }
    }

    /// Discord's answer to an identical `read` of `channel_id` given within
    /// the freshness window, marked as given again from memory. A channel the
    /// caller may no longer read is not answered from memory.
    async fn fresh_answer(&self, channel_id: &str, read: &str) -> Option<Value> {
        let (mut answer, age) = self.fresh.get(read)?;
        self.ensure_target_execution(channel_id).await.ok()?;
        answer["source"] = json!("cache");
        answer["stale"] = json!(false);
        answer["cache_reason"] = json!("answered_within_window");
        answer["answered_ms_ago"] = json!(u64::try_from(age.as_millis()).unwrap_or(u64::MAX));
        Some(answer)
    }

    /// Answer from the persistent session's account state where it can.
    pub fn with_live_account(mut self, live_account: Arc<LiveAccount>) -> Self {
        self.live_account = Some(live_account);
        self
    }

    /// Replace the ledger, for a test that records holds after building the
    /// API.
    #[cfg(test)]
    pub(crate) fn with_session_ledger(mut self, ledger: Arc<crate::StoreSessionLedger>) -> Self {
        self.holds = ledger.holds_on_record();
        self.ledger = ledger;
        self
    }

    /// Background rounds pause while a required action is on record or the
    /// live session sees one; only an operator clears the record.
    fn required_action_pauses(&self) -> bool {
        self.holds.required_action()
            || self
                .live_account
                .as_ref()
                .and_then(|live| live.required_action_present())
                == Some(true)
    }

    /// The `gateway_session` status object of `ping` and `get_capabilities`.
    fn gateway_session_report(&self) -> Value {
        let mut report = match &self.live_account {
            Some(live) => live.status_report(Utc::now()),
            None => json!({"mode": self.gateway_observation.name(), "state": null}),
        };
        report["background_paused_by_required_action"] = json!(self.required_action_pauses());
        let (required_action, rejected) = (
            self.holds.required_action(),
            self.holds.credential_rejected(),
        );
        let mut blocks = Vec::new();
        if required_action || rejected {
            blocks.push("gateway_identify");
        }
        if required_action {
            blocks.push("background_rounds");
        }
        report["holds"] = json!({
            "required_action_on_record": required_action,
            "credential_rejected_on_record": rejected,
            "hold_matches_current_token": self.holds.rejection_matches_current_token(),
            "blocks": blocks,
            "about": HOLDS_ABOUT,
        });
        report
    }

    /// The `traffic_policy.request_budget` object of `get_capabilities`.
    fn request_budget_report(&self) -> Value {
        let Some(budget) = self.client.request_budget() else {
            return json!({"enabled": false});
        };
        let mut report = json!(budget.config());
        report["enabled"] = json!(true);
        report["available_now"] = json!(budget.availability());
        report["over_budget"] =
            json!("cached_answer_marked_stale_or_retryable_bridge_rate_limited");
        report
    }

    fn persistent(&self) -> bool {
        self.gateway_observation.mode() == GatewayMode::Persistent
    }

    /// The coverage reason about active threads: unobserved without a live
    /// session, narrower while a persistent session is live.
    fn active_thread_reason(&self) -> Option<&'static str> {
        match self.gateway_observation.mode() {
            GatewayMode::OnDemand => None,
            GatewayMode::Disabled => Some("active_threads_unobserved"),
            GatewayMode::Persistent => Some(
                if self
                    .live_account
                    .as_ref()
                    .is_some_and(|live| live.live(Utc::now()))
                {
                    "active_threads_without_guild_subscription"
                } else {
                    "active_threads_unobserved"
                },
            ),
        }
    }

    /// `list_dms` from the live session; unknown participant names are null.
    fn session_dms(&self) -> Option<Value> {
        let (channels, as_of) = self.live_account.as_ref()?.dms(Utc::now())?;
        let dms: Vec<Value> = channels
            .iter()
            .map(|channel| {
                let mut view = json!(DmView::from(channel));
                view["participants"] = channel
                    .recipients
                    .iter()
                    .map(|user| json!({"id": user.id, "name": user.global_name.clone().or_else(|| user.username.clone())}))
                    .collect();
                view
            })
            .collect();
        Some(
            json!({"dms": dms, "source": "gateway_session", "as_of": as_of, "participants_known": true, "session_backed": true}),
        )
    }

    /// Apply `policy` to the traffic this API starts by itself.
    pub fn with_traffic_policy(mut self, policy: crate::traffic_policy::TrafficPolicy) -> Self {
        self.channels = Self::channel_directory(&self.client, &self.store, &policy);
        self.traffic = policy;
        self
    }

    /// The mentions inbox poll account rounds run, when the traffic policy
    /// turns it on and the account is a user's: bots have no inbox.
    fn mentions_inbox_policy(&self) -> Option<crate::mentions_inbox::MentionsInboxPolicy> {
        (self.traffic.mentions_inbox == crate::traffic_policy::MentionsInbox::On
            && self.client.token_kind() == discord_api::TokenKind::User)
            .then(crate::mentions_inbox::MentionsInboxPolicy::default)
    }

    /// Channel metadata remembers Discord's refusals for one inventory interval.
    fn channel_directory(
        client: &SharedDiscordClient,
        store: &Arc<Store>,
        traffic: &crate::traffic_policy::TrafficPolicy,
    ) -> Arc<crate::channel_metadata::ChannelDirectory> {
        Arc::new(crate::channel_metadata::ChannelDirectory::new(
            Arc::clone(client),
            Arc::clone(store),
            traffic.inventory_refresh_interval,
        ))
    }

    /// Fetch and validate one live history page; nothing is saved yet. A
    /// page holds at most [`MAX_MESSAGES_PER_PAGE`] messages, whatever the
    /// caller asked for.
    async fn fetch_page(
        &self,
        channel_id: &str,
        limit: u32,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Result<LivePage, RpcError> {
        let cursor = |id: Option<&str>| {
            id.map(|id| {
                id.parse::<u64>().map_err(|_| {
                    RpcError::invalid_params("message cursors must be numeric message ids")
                })
            })
            .transpose()
        };
        let (before_id, after_id) = (cursor(before)?, cursor(after)?);
        // The same size bounds the request and the page's own end-of-history check.
        let limit = limit.min(u32::from(MAX_MESSAGES_PER_PAGE));
        self.ensure_target_execution(channel_id).await?;
        let now = discord_store::sqlite::now_iso();
        let channel = channel_id.to_owned();
        let attempt = cache_task::run(&self.store, cache_task::BOOKKEEPING_BUDGET, move |store| {
            store.record_body_fetch_attempt(&channel, &now)
        })
        .await;
        if let Err(error) = attempt {
            // Only bookkeeping: a busy cache must not keep the read from Discord.
            tracing::warn!(%error, code = error.code(), "body fetch attempt not recorded");
        }
        let value = self
            .client
            .execute(DiscordRequest::GetMessages {
                channel_id: channel_id.to_string(),
                limit: limit as u8,
                before: before.map(str::to_string),
                after: after.map(str::to_string),
                around: None,
            })
            .await
            .map_err(api_error)?;
        let messages: Vec<Message> = value
            .as_array()
            .ok_or_else(|| RpcError::internal("expected message list"))?
            .iter()
            .cloned()
            .map(parse_message)
            .collect::<Result<_, _>>()
            .map_err(lookup_error)?;
        LivePage::new(channel_id, messages, before_id, after_id, limit).map_err(|invalid| {
            lookup_error(LookupError::InvalidPayload {
                operation: "validate message page".into(),
                message: invalid.to_string(),
            })
        })
    }

    /// Save a fetched page within the persistence budget.
    async fn save_page(&self, page: LivePage) -> Result<(), StoreError> {
        cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            page.save(store)
        })
        .await
    }

    /// Fetch a page and save it; a failed save fails the call.
    async fn refresh_page(
        &self,
        channel_id: &str,
        limit: u32,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Result<(), RpcError> {
        let page = self.fetch_page(channel_id, limit, before, after).await?;
        self.save_page(page).await.map_err(store_error)
    }

    async fn cache_message(&self, message: &Message) {
        let message = message.clone();
        let cached = cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            store.insert_message(&message)
        })
        .await;
        if let Err(error) = cached {
            tracing::warn!(%error, "failed to cache message");
        }
    }

    async fn cache_user(&self, user: &User) {
        let user = user.clone();
        let cached = cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            store.upsert_user(&user)
        })
        .await;
        if let Err(error) = cached {
            tracing::warn!(%error, "failed to cache current user");
        }
    }

    /// Current user id: memoized, else fetched once for the process.
    async fn me_user_id(&self) -> Result<String, RpcError> {
        if let Some(id) = self.me_id.lock().expect("me_id lock").clone() {
            return Ok(id);
        }
        self.identity().await.map(|(id, _)| id)
    }

    /// The current user's id and normalized `me` view. Both are memoized
    /// from one `GET /users/@me`, so a process sends it once; a failed
    /// lookup memoizes nothing.
    async fn identity(&self) -> Result<(String, Value), RpcError> {
        // A live session's user is current: USER_UPDATE reaches it.
        if let Some(user) = self.live_account.as_ref().and_then(|live| live.user()) {
            return Ok(self.remember_identity(&user));
        }
        let _fetching = self.identity_fetch.lock().await;
        let id = self.me_id.lock().expect("me_id lock").clone();
        let me = self.me.lock().expect("me lock").clone();
        if let (Some(id), Some(me)) = (id, me) {
            return Ok((id, me));
        }
        let session_user = match &self.live_account {
            Some(live) => live.wait_for_user().await,
            None => None,
        };
        let user = match session_user {
            Some(user) => user,
            None => {
                let value = self
                    .client
                    .execute_for(&DiscordRequest::GetCurrentUser)
                    .await
                    .map_err(|api| rpc_error_from_api(api, None))?;
                serde_json::from_value::<User>(value)
                    .map_err(|e| RpcError::internal(format!("unexpected user payload: {e}")))?
            }
        };
        self.cache_user(&user).await;
        Ok(self.remember_identity(&user))
    }

    /// Memoize `user` as the account and return its id and `me` view.
    fn remember_identity(&self, user: &User) -> (String, Value) {
        let me = json!({
            "id": user.id,
            "username": user.username,
            "global_name": user.global_name,
            "bot": user.bot,
            "discriminator": user.discriminator,
            "avatar": user.avatar,
        });
        *self.me.lock().expect("me lock") = Some(me.clone());
        *self.me_id.lock().expect("me_id lock") = Some(user.id.clone());
        (user.id.clone(), me)
    }

    /// Resolve reply previews of a `route` response: cache first, then live
    /// lookups, all within the call's shared reply budget.
    async fn resolve_reply_previews(&self, route: &str, views: &mut [MessageView]) {
        let started = std::time::Instant::now();
        let targets = ApiReplyTargets(self);
        cached_reads::resolve_replies(views, &targets, cached_reads::REPLY_BUDGET)
            .await
            .log(route, started.elapsed());
    }

    /// Resolve reply previews of a cached `route` fallback from the cache only.
    async fn resolve_cached_reply_previews(&self, route: &str, views: &mut [MessageView]) {
        let started = std::time::Instant::now();
        let targets = ApiReplyTargets(self);
        let wall_clock = cached_reads::REPLY_BUDGET.wall_clock;
        cached_reads::resolve_replies_from_cache(views, &targets, wall_clock)
            .await
            .log(route, started.elapsed());
    }

    /// Answer a failed page read from the cache, or return the live error.
    async fn cached_page_fallback(
        &self,
        method: &str,
        channel_id: &str,
        window: PageWindow<'_>,
        limit: u32,
        fallback: Fallback,
    ) -> Result<Value, RpcError> {
        if !self.cached_target_execution(channel_id).await? {
            return Err(fallback.into_error());
        }
        let mut page = match cached_reads::cached_page(&self.store, channel_id, window, limit).await
        {
            Ok(Some(page)) => page,
            Ok(None) => return Err(fallback.into_error()),
            Err(error) => {
                tracing::warn!(%error, method, "cached fallback read failed");
                return Err(fallback.into_error());
            }
        };
        self.resolve_cached_reply_previews(method, &mut page.views)
            .await;
        let rows = page.views.len();
        let mut response = page.into_response(channel_id, window, limit);
        response["effective_limit"] = json!(limit);
        fallback.mark(method, &mut response, rows);
        Ok(response)
    }

    /// Live single-message lookup; the result is cached best-effort.
    async fn lookup_message(
        &self,
        channel_id: &str,
        message_id: &str,
    ) -> Result<MessageView, RpcError> {
        let message = self.fetch_message(channel_id, message_id).await?;
        self.cache_message(&message).await;
        Ok(MessageView::from(&message))
    }

    /// Live single-message lookup; nothing is saved.
    async fn fetch_message(&self, channel_id: &str, message_id: &str) -> Result<Message, RpcError> {
        self.ensure_target_execution(channel_id).await?;
        Ok(DiscordMessageLookup::new(Arc::clone(&self.client))
            .lookup(channel_id, message_id)
            .await
            .map_err(lookup_error)?
            .message)
    }

    /// Save the target and side pages of a `message_context` answer under one budget.
    async fn save_context(&self, target: Message, sides: [Option<LivePage>; 2]) -> CacheWrite {
        let saved = cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            let mut tally = CacheWriteTally::default();
            tally.record(&store.insert_message(&target));
            for page in sides.iter().flatten() {
                tally.record(&page.save(store));
            }
            Ok(tally)
        })
        .await;
        match saved {
            Ok(tally) => tally.outcome(),
            Err(error) => CacheWrite::of(&Err::<(), _>(error)),
        }
    }

    /// Answer a failed `get_message` / `message_context` from the cache, or
    /// return the live error. `context` is the requested `(before, after)` size.
    async fn cached_message_fallback(
        &self,
        method: &str,
        channel_id: &str,
        message_id: &str,
        context: Option<(u32, u32)>,
        fallback: Fallback,
    ) -> Result<Value, RpcError> {
        if !self.cached_target_execution(channel_id).await? {
            return Err(fallback.into_error());
        }
        let read = cached_reads::cached_lookup(&self.store, channel_id, message_id, context).await;
        let ((mut message, cached_at), around) = match read {
            Ok(Some(found)) => found,
            Ok(None) => return Err(fallback.into_error()),
            Err(error) => {
                tracing::warn!(%error, method, "cached fallback read failed");
                return Err(fallback.into_error());
            }
        };
        self.resolve_cached_reply_previews(method, std::slice::from_mut(&mut message))
            .await;
        let mut response = json!({"message": message, "cached_at": cached_at});
        let mut rows = 1;
        if let Some((before, after)) = around {
            rows += before.len() + after.len();
            response["channel_id"] = json!(channel_id);
            response["message_id"] = json!(message_id);
            response["before"] = json!(before);
            response["after"] = json!(after);
        }
        fallback.mark(method, &mut response, rows);
        Ok(response)
    }

    /// Persist a complete live DM list so later transient failures can answer from it.
    async fn retain_dm_list(&self, channels: &[Channel], dms: &[DmView]) {
        let channels = channels.to_vec();
        let cached = cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            for channel in &channels {
                if let Err(error) = store.upsert_channel(channel) {
                    tracing::warn!(%error, "failed to cache dm channel");
                }
            }
            Ok(())
        })
        .await;
        if let Err(error) = cached {
            tracing::warn!(%error, "failed to cache dm channels");
        }
        let identity =
            tokio::time::timeout(cached_reads::IDENTITY_DEADLINE, self.me_user_id()).await;
        let Ok(Ok(user)) = identity else {
            tracing::warn!("dm list snapshot skipped: account identity unavailable");
            return;
        };
        let observed_at = discord_store::sqlite::now_iso();
        let dms = dms.to_vec();
        let saved = cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            store.save_dm_list_snapshot(&user, &dms, &observed_at)
        })
        .await;
        if let Err(error) = saved {
            tracing::warn!(%error, "failed to retain dm list snapshot");
        }
    }

    /// The retained DM list of this account while it is younger than the
    /// inventory refresh interval; `None` sends the caller to Discord.
    async fn fresh_cached_dms(&self) -> Option<Value> {
        let identity =
            tokio::time::timeout(cached_reads::IDENTITY_DEADLINE, self.me_user_id()).await;
        let Ok(Ok(user)) = identity else {
            return None;
        };
        let dms = match cached_reads::cached_dms(&self.store, &user).await {
            Ok(dms) => dms,
            Err(error) => {
                tracing::warn!(code = error.code(), "cached dm list unreadable");
                return None;
            }
        };
        let observed_at = dms.complete_list_observed_at()?;
        if !self.traffic.is_fresh(observed_at, Utc::now()) {
            return None;
        }
        let mut response = dms.into_response();
        response["source"] = json!("cache");
        response["cache_reason"] = json!("within_inventory_refresh_interval");
        response["refresh_interval_seconds"] =
            json!(self.traffic.inventory_refresh_interval.as_secs());
        Some(response)
    }

    /// Answer a failed `list_dms` from the last observed list of this account.
    async fn cached_dms_fallback(&self, fallback: Fallback) -> Result<Value, RpcError> {
        let Some(user) = self.me_id.lock().expect("me_id lock").clone() else {
            return Err(fallback.into_error());
        };
        let dms = match cached_reads::cached_dms(&self.store, &user).await {
            Ok(dms) => dms,
            Err(error) => {
                tracing::warn!(%error, "cached fallback read failed");
                return Err(fallback.into_error());
            }
        };
        let rows = dms.len();
        let mut response = dms.into_response();
        fallback.mark("list_dms", &mut response, rows);
        Ok(response)
    }

    /// Reject a channel known to belong to another guild; report whether it is known to match.
    async fn ensure_inbox_scope(
        &self,
        params: &InboxFilter,
        budget: std::time::Duration,
    ) -> Result<bool, RpcError> {
        let (Some(channel_id), Some(wanted)) =
            (params.channel_id.clone(), params.guild_id.as_deref())
        else {
            return Ok(false);
        };
        let association = {
            let channel_id = channel_id.clone();
            cache_task::run(&self.store, budget, move |store| {
                store.channel_guild(&channel_id)
            })
            .await
            .map_err(store_error)?
        };
        if association != discord_store::sqlite::ChannelGuild::Unknown
            && association.id() != Some(wanted)
        {
            return Err(RpcError::structured(
                -32602,
                json!({"error":{
                    "error_source":"client","code":"scope_mismatch","retryable":false,
                    "operation":"inbox_scope","message":"channel does not belong to the requested guild",
                    "channel_id":channel_id,"expected_guild_id":wanted,"actual_guild_id":association.id()
                }}),
            ));
        }
        Ok(association.id() == Some(wanted))
    }

    /// Refresh at most a few targeted channels within one total `budget`, recording
    /// failures and channels left untried instead of aborting.
    async fn refresh_inbox_channels(
        &self,
        me_id: &str,
        params: &InboxFilter,
        budget: std::time::Duration,
    ) -> Result<crate::inbox_scan::RefreshReport, RpcError> {
        let end = tokio::time::Instant::now() + budget;
        let mut report = crate::inbox_scan::RefreshReport::default();
        let channels = match (params.channel_id.as_deref(), params.guild_id.as_deref()) {
            (Some(channel), _) => vec![channel.to_owned()],
            (None, Some(guild)) => {
                let (me_id, owned_guild) = (me_id.to_owned(), guild.to_owned());
                let listed = cache_task::run(&self.store, budget, move |store| {
                    store.inbox_guild_channels(&me_id, &owned_guild, INBOX_REFRESH_CHANNELS)
                })
                .await;
                match listed {
                    Ok(channels) => channels,
                    // A busy cache only costs the refresh; the cached scan still runs.
                    Err(error) if error.retryable() => {
                        report.failures.push(json!({
                            "guild_id": guild, "channel_id": null,
                            "reason": "refresh_targets_unavailable", "attempted": false,
                            "rpc_code": null, "error": {"code": error.code()},
                        }));
                        return Ok(report);
                    }
                    Err(error) => return Err(store_error(error)),
                }
            }
            (None, None) => return Err(RpcError::invalid_params(
                "refresh=true requires channel_id or guild_id; omit refresh for a cache-only scan",
            )),
        };
        let exhausted = |channel: String, attempted: bool| {
            json!({
                "channel_id": channel, "reason": "refresh_budget_exhausted",
                "attempted": attempted, "rpc_code": null, "error": null,
            })
        };
        for channel in channels {
            if tokio::time::Instant::now() >= end {
                report.failures.push(exhausted(channel, false));
                continue;
            }
            let fetch = self.refresh_page(&channel, MAX_MESSAGES_PER_PAGE.into(), None, None);
            match tokio::time::timeout_at(end, fetch).await {
                Ok(Ok(_)) => report.refreshed_channels.push(channel),
                Ok(Err(error)) => report.failures.push(json!({
                    "channel_id": channel,
                    "reason": "request_failed",
                    "attempted": true,
                    "rpc_code": error.code,
                    "error": error.data.as_ref().map(|data| data["error"].clone()),
                })),
                Err(_) => report.failures.push(exhausted(channel, true)),
            }
        }
        Ok(report)
    }

    /// One `list_recent_mentions` page whose cache read is interrupted, and its connection
    /// returned, once `budget` elapses.
    async fn recent_mentions_within(
        &self,
        user: String,
        params: crate::recent_mentions::Request,
        budget: std::time::Duration,
    ) -> Result<Value, RpcError> {
        use crate::recent_mentions::Error;
        let inbox = self.mentions_inbox_policy();
        let result = cache_task::run(&self.store, budget, move |store| {
            let coverage = crate::mentions_inbox::coverage(store, &user, inbox.as_ref())?;
            Ok(crate::recent_mentions::page(
                store,
                &user,
                params,
                Some(coverage),
            ))
        })
        .await
        .map_err(Error::Cache)
        .and_then(|page| page);
        result.map_err(|error| match error {
            Error::InvalidParams(message) => RpcError::invalid_params(message),
            Error::Cache(discord_store::StoreError::DeadlineExceeded) | Error::DeadlineExceeded => {
                recent_mentions_timeout()
            }
            Error::Cache(error) => store_error(error),
            _ => RpcError::internal("recent mention cache response could not be rendered"),
        })
    }

    /// Shared implementation for `list_mentions` / `list_replies`.
    async fn inbox_scan(
        &self,
        params: &InboxFilter,
        replies_only: bool,
    ) -> Result<Value, RpcError> {
        self.inbox_scan_within(
            params,
            replies_only,
            crate::inbox_scan::RequestBudget::default(),
        )
        .await
    }

    /// One inbox request under one absolute deadline shared by identity resolution, refresh,
    /// the cached scan, coverage, enrichment and the snapshot write. All cache work runs on
    /// the blocking pool and stops when the request is dropped.
    async fn inbox_scan_within(
        &self,
        params: &InboxFilter,
        replies_only: bool,
        budget: crate::inbox_scan::RequestBudget,
    ) -> Result<Value, RpcError> {
        let started = std::time::Instant::now();
        let deadline = started + budget.total;
        let remaining = || deadline.saturating_duration_since(std::time::Instant::now());
        let list_start = deadline.checked_sub(budget.list_reserve).unwrap_or(started);
        crate::inbox_scan::InboxWindow::from_filter(params).map_err(inbox_scan_error)?;
        if params.refresh && params.next_cursor.is_some() {
            return Err(RpcError::invalid_params(
                "refresh is not allowed when resuming an inbox snapshot",
            ));
        }
        let me_id = if params.refresh {
            let identity = self.me_user_id();
            tokio::time::timeout_at(tokio::time::Instant::from_std(list_start), identity)
                .await
                .map_err(|_| {
                    let operation = if replies_only {
                        "list_replies"
                    } else {
                        "list_mentions"
                    };
                    RpcError::deadline_exceeded(
                        operation,
                        started.elapsed(),
                        list_start.duration_since(started),
                    )
                })??
        } else {
            self.me_id
                .lock()
                .expect("me_id lock")
                .clone()
                .ok_or_else(identity_not_initialized)?
        };
        if let Some(cursor) = params.next_cursor.clone() {
            let params = params.clone();
            let budget = cache_task::INTERACTIVE_BUDGET.min(remaining());
            let inbox = self.mentions_inbox_policy();
            return cache_task::run(&self.store, budget, move |store| {
                let mut page =
                    crate::inbox_scan::resume(store, &me_id, &params, replies_only, &cursor);
                if let (Ok(page), false) = (&mut page, replies_only) {
                    page["mentions_inbox"] =
                        crate::mentions_inbox::coverage(store, &me_id, inbox.as_ref())?;
                }
                Ok(page)
            })
            .await
            .map_err(store_error)?
            .map_err(inbox_scan_error);
        }
        let channel_guild_confirmed = self
            .ensure_inbox_scope(params, cache_task::INTERACTIVE_BUDGET.min(remaining()))
            .await?;
        let refresh = if params.refresh {
            let budget = INBOX_REFRESH_BUDGET
                .min(list_start.saturating_duration_since(std::time::Instant::now()));
            Some(self.refresh_inbox_channels(&me_id, params, budget).await?)
        } else {
            None
        };
        let session_read_states = if self.persistent() {
            self.live_account
                .as_ref()
                .and_then(|live| live.read_states(Utc::now()))
                .map(|(view, _, _)| view.observation)
        } else {
            None
        };
        let request = crate::inbox_scan::ListRequest {
            account_user_id: me_id,
            filter: params.clone(),
            replies_only,
            channel_guild_confirmed,
            refresh,
            deadline,
            session_read_states,
        };
        let scan = budget.scan;
        let inbox = self.mentions_inbox_policy();
        cache_task::run(&self.store, remaining(), move |store| {
            let mut page = crate::inbox_scan::list(store, &request, &scan);
            if let (Ok(page), false) = (&mut page, replies_only) {
                page["mentions_inbox"] = crate::mentions_inbox::coverage(
                    store,
                    &request.account_user_id,
                    inbox.as_ref(),
                )?;
            }
            Ok(page)
        })
        .await
        .map_err(store_error)?
        .map_err(inbox_scan_error)
    }

    /// The guild of a channel to search, or `None` for a DM or group DM. The
    /// cache answers when it knows the channel; otherwise the channel
    /// directory does.
    async fn search_guild(&self, channel_id: &str) -> Result<Option<String>, RpcError> {
        use discord_store::sqlite::ChannelGuild;
        let channel = channel_id.to_owned();
        let cached = cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, move |store| {
            store.channel_guild(&channel)
        })
        .await
        .map_err(store_error)?;
        match cached {
            ChannelGuild::Guild(id) => return Ok(Some(id)),
            ChannelGuild::NoGuild => return Ok(None),
            ChannelGuild::Unknown => {}
        }
        let channel = self
            .channels
            .channel(channel_id, discord_api::RequestPriority::Interactive)
            .await
            .map_err(|error| match error {
                crate::channel_metadata::ChannelLookupError::Discord(api) => {
                    rpc_error_from_api(*api, Some(json!({"channel_id": channel_id})))
                }
                crate::channel_metadata::ChannelLookupError::InvalidResponse => {
                    RpcError::internal("unexpected channel payload for search")
                }
            })?
            .channel;
        let guild = channel.guild_id.clone();
        if guild.is_none() && !matches!(channel.kind, 1 | 3) {
            return Err(RpcError::internal(
                "channel without a guild is not a DM or group DM",
            ));
        }
        Ok(guild)
    }
}

/// Reply targets read through this daemon's cache, policy and Discord client.
struct ApiReplyTargets<'a>(&'a DaemonApi);

#[async_trait::async_trait]
impl ReplyTargets for ApiReplyTargets<'_> {
    async fn permitted(&self, channel_id: &str) -> bool {
        matches!(self.0.cached_target_execution(channel_id).await, Ok(true))
    }

    async fn cached(&self, channel_id: &str, message_id: &str) -> Option<MessageView> {
        let id = message_id.to_owned();
        let row = cache_task::run(
            &self.0.store,
            cache_task::INTERACTIVE_BUDGET,
            move |store| store.get_message(&id),
        )
        .await
        .ok()
        .flatten()?;
        (row.channel_id == channel_id)
            .then(|| row.known_view())
            .flatten()
    }

    async fn fetch(&self, channel_id: &str, message_id: &str) -> Result<Message, String> {
        match DiscordMessageLookup::new(Arc::clone(&self.0.client))
            .lookup(channel_id, message_id)
            .await
        {
            Ok(found) => Ok(found.message),
            Err(error) => {
                let status = match error.error_payload()["code"].as_str() {
                    Some("bot_only") => "bot_only",
                    Some("forbidden") => "forbidden",
                    Some("message_not_observed" | "not_found") => "not_observed",
                    _ => "unavailable",
                };
                Err(status.to_owned())
            }
        }
    }

    async fn remember(&self, target: &Message) -> bool {
        let message = target.clone();
        let saved = cache_task::run(&self.0.store, cache_task::PERSIST_BUDGET, move |store| {
            store.insert_message(&message)
        })
        .await;
        if let Err(error) = &saved {
            tracing::warn!(code = error.code(), "failed to cache live reply target");
        }
        saved.is_ok()
    }
}

/// Persist a Gateway READY observation and the inventory it proves.
fn retain_account_observation(
    store: &Store,
    observation: &discord_api::account_observation::AccountObservation,
) -> Result<(), discord_store::StoreError> {
    let user = &observation.account_user_id;
    store.save_account_observation(observation)?;
    let existing_inventory = store.account_inventory(user)?;
    let bootstrap = existing_inventory.is_none();
    let generation = existing_inventory
        .map(|inventory| inventory.generation)
        .unwrap_or_else(|| {
            format!(
                "gateway-{}",
                Utc::now().timestamp_nanos_opt().unwrap_or_default()
            )
        });
    if bootstrap {
        store.begin_account_inventory(user, &generation, &observation.observed_at)?;
    }
    store.observe_account_targets(
        user,
        &generation,
        &observation.channels,
        &observation.observed_at,
    )?;
    for channel in &observation.channels {
        store.upsert_channel(channel)?;
    }
    if bootstrap {
        store.finish_account_inventory(&generation,&observation.observed_at,&json!({"source":"discord_gateway_ready","complete":false,"partial":observation.partial,"inventory_errors":observation.inventory_errors,"reasons":["thread_and_closed_dm_inventory_not_proven"]}))?;
    }
    Ok(())
}

/// One cached page of channels whose last known message is newer than their sync cursor.
fn changed_channel_page(
    store: &Store,
    guild: Option<&str>,
    cursor: Option<(String, String)>,
    limit: u32,
) -> Result<Value, discord_store::StoreError> {
    let changed = store.changed_channels_page(
        guild,
        cursor
            .as_ref()
            .map(|(last, channel)| (last.as_str(), channel.as_str())),
        limit + 1,
    )?;
    let has_more = changed.len() > limit as usize;
    let next_cursor = if has_more {
        changed
            .get(limit as usize - 1)
            .and_then(|(channel, last)| last.as_ref().map(|last| format!("{last}:{channel}")))
    } else {
        None
    };
    let mut entries = Vec::new();
    for (channel_id, last_message_id) in changed.into_iter().take(limit as usize) {
        let sync = store.channel_sync(&channel_id)?;
        let guild = store.channel_guild_id(&channel_id)?;
        let reason = if sync
            .as_ref()
            .and_then(|row| row.last_synced_message_id.as_ref())
            .is_none()
        {
            "never_synced"
        } else {
            "newer_activity"
        };
        entries.push(json!({
            "channel_id": channel_id,
            "guild_id": guild,
            "reason":reason,
            "last_message_id": last_message_id,
            "last_synced_message_id": sync.as_ref().and_then(|s| s.last_synced_message_id.clone()),
            "last_activity_at": sync.as_ref().and_then(|s| s.last_activity_at.clone()),
            "last_fetched_at": sync.as_ref().and_then(|s| s.last_fetched_at.clone()),
            "backfill": sync.as_ref().map(|s| s.backfill.clone()).unwrap_or_else(|| "partial".into()),
        }));
    }
    Ok(json!({
        "changed_channels": entries,
        "freshness":{"source":"cache","live_checked":false,"refresh_method":"list_channels",
            "last_fetched_at_semantics":"latest recorded channel metadata or message fetch; not a live activity probe"},
        "next_cursor": next_cursor,
        "has_more": has_more,
    }))
}

/// Persist a live channel list of `guild` and render it with recorded activity.
fn list_channel_snapshot(
    store: &Store,
    guild: &str,
    channels: &[Channel],
    fetched_at: &str,
) -> Result<Value, discord_store::StoreError> {
    for channel in channels {
        store.upsert_channel(channel)?;
    }
    let mut views = store.channels(guild)?;
    views.retain(|view| channels.iter().any(|channel| channel.id == view.id));
    views.sort_by(|a, b| {
        a.parent_id
            .is_none()
            .cmp(&b.parent_id.is_none())
            .then(a.name.cmp(&b.name))
    });
    let mut entries = Vec::new();
    for view in views {
        let activity = view
            .last_message_id
            .as_deref()
            .and_then(|id| id.parse::<u64>().ok())
            .and_then(|id| {
                DateTime::<Utc>::from_timestamp_millis((id >> 22) as i64 + 1_420_070_400_000)
            })
            .map(|time| time.to_rfc3339());
        store.record_channel_sync(
            &view.id,
            view.last_message_id.as_deref(),
            activity.as_deref(),
            fetched_at,
        )?;
        let source = if channels
            .iter()
            .any(|channel| channel.id == view.id && channel.last_message_id.is_some())
        {
            "discord"
        } else if view.last_message_id.is_some() {
            "cache"
        } else {
            "unknown"
        };
        let mut entry = json!(view);
        entry["last_activity_at"] = json!(activity);
        entry["last_fetched_at"] = json!(fetched_at);
        entry["last_message_id_source"] = json!(source);
        entries.push(entry);
    }
    Ok(json!({"channels": entries, "fetched_at": fetched_at}))
}

/// Numeric snowflake value, saturating at 0 for malformed ids.
fn snowflake_num(id: &str) -> u128 {
    id.parse::<u128>().unwrap_or(0)
}

#[async_trait::async_trait]
impl ReaderApi for DaemonApi {
    async fn get_inbox_state(
        &self,
        params: crate::local_state::InboxItemParams,
    ) -> Result<Value, RpcError> {
        let user = self.me_user_id().await?;
        self.on_cache(cache_task::INTERACTIVE_BUDGET, move |store| {
            crate::local_state::get_inbox_state(store, &user, params)
        })
        .await
    }
    async fn patch_inbox_state(
        &self,
        params: crate::local_state::InboxPatchParams,
    ) -> Result<Value, RpcError> {
        let user = self.me_user_id().await?;
        self.on_cache(cache_task::PERSIST_BUDGET, move |store| {
            crate::local_state::patch_inbox_state(store, &user, params)
        })
        .await
    }
    async fn get_account_gaps(
        &self,
        params: crate::local_state::GapListParams,
    ) -> Result<Value, RpcError> {
        let user = self.me_user_id().await?;
        self.on_cache(cache_task::INTERACTIVE_BUDGET, move |store| {
            crate::local_state::get_account_gaps(store, &user, params)
        })
        .await
    }
    async fn record_account_gap(
        &self,
        params: crate::local_state::GapRecordParams,
    ) -> Result<Value, RpcError> {
        let user = self.me_user_id().await?;
        self.on_cache(cache_task::PERSIST_BUDGET, move |store| {
            crate::local_state::record_account_gap(store, &user, params)
        })
        .await
    }
    async fn notification_outbox(
        &self,
        params: crate::local_state::NotificationParams,
    ) -> Result<Value, RpcError> {
        let user = self.me_user_id().await?;
        self.on_cache(cache_task::PERSIST_BUDGET, move |store| {
            crate::local_state::notification_outbox(store, &user, params)
        })
        .await
    }
    async fn ping(&self) -> Result<Value, RpcError> {
        // Deliberately touches neither Discord nor the cache: this is the
        // health check for the RPC socket. A rejected credential is reported
        // but does not fail it.
        Ok(
            json!({"ok": true,"build":{"version":env!("CARGO_PKG_VERSION"),"source_revision":option_env!("DISCORD_READER_BUILD_SHA").filter(|value|*value!="unknown"),"source_revision_source":"build_argument"},"credential":self.client.credential_status(),"gateway_session":self.gateway_session_report()}),
        )
    }

    async fn list_guilds(&self) -> Result<Value, RpcError> {
        let value = self
            .client
            .execute(DiscordRequest::ListGuilds {
                limit: 200,
                before: None,
                after: None,
            })
            .await
            .map_err(api_error)?;
        let guilds: Vec<Guild> = serde_json::from_value(value)
            .map_err(|e| RpcError::internal(format!("unexpected guild payload: {e}")))?;
        let views: Vec<GuildView> = guilds.iter().map(GuildView::from).collect();
        let saved = cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            store.upsert_guilds(&guilds)
        })
        .await;
        let cache_write = match saved {
            Ok(outcomes) => {
                let mut tally = CacheWriteTally::default();
                outcomes.iter().for_each(|outcome| tally.record(outcome));
                tally.outcome()
            }
            Err(error) => CacheWrite::of(&Err::<(), _>(error)),
        };
        cache_write.log("list_guilds");
        Ok(json!({"guilds": views, "cache_write": cache_write.to_json()}))
    }

    async fn list_channels(&self, params: GuildIdParams) -> Result<Value, RpcError> {
        let value = self
            .client
            .execute(DiscordRequest::GetGuildChannels {
                guild_id: params.guild_id.clone(),
            })
            .await
            .map_err(api_error)?;
        let mut channels: Vec<Channel> = serde_json::from_value(value)
            .map_err(|e| RpcError::internal(format!("unexpected channel payload: {e}")))?;
        let fetched_at = discord_store::sqlite::now_iso();
        for channel in &mut channels {
            if channel.guild_id.is_none() {
                channel.guild_id = Some(params.guild_id.clone());
            }
        }
        let (guild, fetched) = (params.guild_id.clone(), fetched_at.clone());
        self.on_cache(cache_task::PERSIST_BUDGET, move |store| {
            list_channel_snapshot(store, &guild, &channels, &fetched).map_err(store_error)
        })
        .await
    }

    async fn recent_messages(&self, params: ChannelParams) -> Result<Value, RpcError> {
        let channel = &params.channel_id;
        let limit = params.limit.clamp(1, u32::from(MAX_MESSAGES_PER_PAGE));
        let read = format!("recent_messages {channel} {limit}");
        if let Some(answer) = self.fresh_answer(channel, &read).await {
            return Ok(answer);
        }
        let live = self.fetch_page(channel, limit, None, None);
        let page = match live_read(LIVE_READ_DEADLINE, live).await? {
            LiveRead::Fresh(page) => page,
            LiveRead::Unavailable(fallback) => {
                return self
                    .cached_page_fallback(
                        "recent_messages",
                        channel,
                        PageWindow::Newest,
                        limit,
                        fallback,
                    )
                    .await
            }
        };
        let mut views: Vec<MessageView> = page.messages().iter().map(MessageView::from).collect();
        let cache_write = CacheWrite::of(&self.save_page(page).await);
        cache_write.log("recent_messages");
        self.resolve_reply_previews("recent_messages", &mut views)
            .await;
        let answer = json!({"channel_id": channel, "messages": views, "effective_limit": limit,
            "source": "discord", "cache_write": cache_write.to_json()});
        self.fresh.keep(read, &answer);
        Ok(answer)
    }

    async fn messages_before(&self, params: BeforeParams) -> Result<Value, RpcError> {
        let (channel, before) = (&params.channel_id, params.before_message_id.as_str());
        let limit = params.limit.clamp(1, u32::from(MAX_MESSAGES_PER_PAGE));
        let read = format!("messages_before {channel} {before} {limit}");
        if let Some(answer) = self.fresh_answer(channel, &read).await {
            return Ok(answer);
        }
        let live = self.fetch_page(channel, limit, Some(before), None);
        let page = match live_read(LIVE_READ_DEADLINE, live).await? {
            LiveRead::Fresh(page) => page,
            LiveRead::Unavailable(fallback) => {
                let window = PageWindow::Before(before);
                return self
                    .cached_page_fallback("messages_before", channel, window, limit, fallback)
                    .await;
            }
        };
        let mut views: Vec<MessageView> = page.messages().iter().map(MessageView::from).collect();
        let cache_write = CacheWrite::of(&self.save_page(page).await);
        cache_write.log("messages_before");
        self.resolve_reply_previews("messages_before", &mut views)
            .await;
        let answer = json!({"channel_id": channel, "messages": views, "effective_limit": limit,
            "source": "discord", "cache_write": cache_write.to_json()});
        self.fresh.keep(read, &answer);
        Ok(answer)
    }

    async fn get_message(&self, params: MessageParams) -> Result<Value, RpcError> {
        let (channel, id) = (&params.channel_id, &params.message_id);
        let mut view = match live_read(LIVE_READ_DEADLINE, self.lookup_message(channel, id)).await?
        {
            LiveRead::Fresh(view) => view,
            LiveRead::Unavailable(fallback) => {
                return self
                    .cached_message_fallback("get_message", channel, id, None, fallback)
                    .await
            }
        };
        self.resolve_reply_previews("get_message", std::slice::from_mut(&mut view))
            .await;
        Ok(json!({"message": view, "source": "discord"}))
    }

    async fn message_context(&self, params: ContextParams) -> Result<Value, RpcError> {
        let (channel, id) = (&params.channel_id, &params.message_id);
        let mut target = None;
        let mut sides: [Option<LivePage>; 2] = [None, None];
        let live = live_read(LIVE_READ_DEADLINE, async {
            target = Some(self.fetch_message(channel, id).await?);
            let windows = [
                (params.before, Some(id.as_str()), None),
                (params.after, None, Some(id.as_str())),
            ];
            for (side, (size, before, after)) in sides.iter_mut().zip(windows) {
                if size > 0 {
                    *side = Some(self.fetch_page(channel, size, before, after).await?);
                }
            }
            Ok(())
        })
        .await;
        let message = target.as_ref().map(MessageView::from);
        let [mut before_views, mut after_views] = sides.each_ref().map(|side| {
            side.as_ref().map_or_else(Vec::new, |page| {
                page.messages().iter().map(MessageView::from).collect()
            })
        });
        // Saved whatever happens next, so a fallback after a later transient
        // failure can still serve the parts fetched so far.
        let cache_write = match target {
            Some(target) => self.save_context(target, sides).await,
            None => CacheWrite::Saved,
        };
        if let LiveRead::Unavailable(fallback) = live? {
            let context = Some((params.before, params.after));
            return self
                .cached_message_fallback("message_context", channel, id, context, fallback)
                .await;
        }
        let mut message = message.expect("a fresh context has its target");
        cache_write.log("message_context");
        self.resolve_reply_previews("message_context", std::slice::from_mut(&mut message))
            .await;

        // Normalize to chronological order so that
        // `before ++ [message] ++ after` reads naturally.
        before_views.sort_by_key(|m| snowflake_key(&m.id));
        after_views.sort_by_key(|m| snowflake_key(&m.id));

        Ok(json!({
            "channel_id": channel,
            "message_id": id,
            "before": before_views,
            "message": message,
            "after": after_views,
            "source": "discord",
            "cache_write": cache_write.to_json(),
        }))
    }

    async fn search_messages(&self, params: SearchParams) -> Result<Value, RpcError> {
        // Optional targeted refresh: only the explicitly named channel is
        // fetched, and only its recent messages. Never a crawl.
        let mut cache_write = None;
        if params.refresh {
            if let Some(channel_id) = params.channel_id.as_deref() {
                let page = self.fetch_page(channel_id, 50, None, None).await?;
                let saved = CacheWrite::of(&self.save_page(page).await);
                saved.log("search_messages");
                cache_write = Some(saved);
            }
        }

        let query = SearchQuery::new(params.query.clone())
            .limit(params.limit.clamp(1, 200).saturating_add(1))
            .guild_id(params.guild_id.clone())
            .channel_id(params.channel_id.clone())
            .author_id(params.author_id.clone())
            .after(params.after.clone())
            .before(params.before.clone());

        let offset = params
            .next_cursor
            .as_deref()
            .and_then(|c| c.parse::<u32>().ok())
            .unwrap_or(params.offset) as usize;
        let channel = params.channel_id.clone();
        let (hits, coverage, cached_messages) = self
            .on_cache(cache_task::QUERY_BUDGET, move |store| {
                let hits = store.search(&query).map_err(store_error)?;
                // Coverage summary for the searched channel (when scoped to one).
                let coverage = channel
                    .as_deref()
                    .map(|cid| store.coverage_envelope(cid))
                    .transpose();
                Ok((hits, coverage, store.message_count().map_err(store_error)?))
            })
            .await?;
        let limit = params.limit.clamp(1, 200) as usize;
        let total = hits.len();
        let page = hits
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect::<Vec<_>>();
        let results: Vec<_> = page
            .iter()
            .map(|hit| {
                json!({
                    "message": hit.message.to_view(),
                    "relevance": hit.relevance,
                })
            })
            .collect();
        let has_more = (offset + page.len()) < total;
        let next_cursor = if has_more {
            Some((offset + page.len()).to_string())
        } else {
            None
        };
        let coverage = match coverage {
            Ok(envelope) => match envelope.flatten() {
                Some((from, to, _)) => json!({"from": from, "to": to}),
                None => json!({"from": Value::Null, "to": Value::Null}),
            },
            Err(error) => {
                tracing::warn!(code = error.code(), "search coverage unreadable");
                json!({"from": Value::Null, "to": Value::Null,
                    "error": {"code": error.code(), "retryable": error.retryable()}})
            }
        };

        Ok(json!({
            "results": results,
            "source": "local-fts",
            "cached_messages": cached_messages,
            "next_cursor": next_cursor,
            "has_more": has_more,
            "coverage": coverage,
            "cache_write": cache_write.map(CacheWrite::to_json),
        }))
    }

    async fn read_thread(&self, params: ThreadParams) -> Result<Value, RpcError> {
        use crate::channel_metadata::{ChannelLookupError, MetadataOrigin};
        // A fetched thread is cached before the body request: target policy
        // reads the thread's scope from the cache.
        let resolved = self
            .channels
            .channel(&params.thread_id, discord_api::RequestPriority::Interactive)
            .await
            .map_err(|error| match error {
                ChannelLookupError::Discord(api) => rpc_error_from_api(*api, None),
                ChannelLookupError::InvalidResponse => {
                    RpcError::internal("unexpected channel payload")
                }
            })?;
        let thread = resolved.channel;
        let mut tally = CacheWriteTally::default();
        if let MetadataOrigin::Discord(saved) = &resolved.origin {
            tally.record(saved);
        }
        let limit = params.limit.clamp(1, u32::from(MAX_MESSAGES_PER_PAGE));
        let page = self
            .fetch_page(&params.thread_id, limit, None, None)
            .await?;
        let views: Vec<MessageView> = page.messages().iter().map(MessageView::from).collect();
        tally.record(&self.save_page(page).await);
        let cache_write = tally.outcome();
        cache_write.log("read_thread");
        Ok(json!({
            "thread": ChannelView::from(&thread),
            "messages": views,
            "effective_limit": limit,
            "cache_write": cache_write.to_json(),
        }))
    }

    async fn list_threads(&self, params: ThreadsParams) -> Result<Value, RpcError> {
        use crate::thread_listing::{DiscordThreadListing, ThreadListing, ThreadQuery};
        let listing_error = |error: crate::thread_listing::ThreadListingError| {
            RpcError::structured(-32006, json!({"error":error.payload()}))
        };
        let query = ThreadQuery::new(
            params.channel_id.as_deref(),
            params.guild_id.as_deref(),
            params.filter.as_deref(),
            params.include_archived,
            params.limit,
            params.cursor.as_deref(),
        )
        .map_err(listing_error)?;
        let omits_active = query.omits_active_threads();
        let parent = self
            .channels
            .channel(
                query.channel_id(),
                discord_api::RequestPriority::Interactive,
            )
            .await
            .map_err(|error| {
                listing_error(match error {
                    crate::channel_metadata::ChannelLookupError::Discord(api) => {
                        query.parent_refused(*api)
                    }
                    crate::channel_metadata::ChannelLookupError::InvalidResponse => {
                        query.parent_malformed()
                    }
                })
            })?;
        let page = DiscordThreadListing::new(Arc::clone(&self.client))
            .list(&query, &parent.channel)
            .await
            .map_err(listing_error)?;
        let threads = page.threads.clone();
        self.on_cache(cache_task::PERSIST_BUDGET, move |store| {
            threads
                .iter()
                .try_for_each(|channel| store.upsert_channel(channel))
                .map_err(store_error)
        })
        .await?;
        let mut entries = Vec::new();
        for channel in page.threads {
            let meta = channel.thread_metadata.as_ref();
            entries.push(json!({
                        "id": channel.id,
                        "guild_id": channel.guild_id,
                        "name": channel.name,
                        "kind": channel.kind,
                        "parent_id": channel.parent_id,
                        "topic": channel.topic,
                        "archived": meta.and_then(|m| m.archived),
                        "locked": meta.and_then(|m| m.locked),
                        "last_message_id": channel.last_message_id,
                        "message_count": channel.message_count,
                        "member_count": channel.member_count,
            }));
        }
        let reasons: Vec<&str> = [
            (page.search_window_exhausted, "search_window_exhausted"),
            (omits_active, "active_threads_not_listed"),
        ]
        .into_iter()
        .filter_map(|(applies, reason)| applies.then_some(reason))
        .chain(self.active_thread_reason())
        .collect();
        Ok(json!({
            "threads": entries,
            "next_cursor": page.next_cursor,
            "has_more": page.has_more,
            "effective_limit": page.effective_limit,
            "search_window_exhausted":page.search_window_exhausted,
            "source": "discord_thread_search",
            "coverage": {"complete":false, "scope":"parent_channel", "notes":"search index results do not prove complete thread discovery",
                "reasons":reasons},
        }))
    }

    async fn list_dms(&self) -> Result<Value, RpcError> {
        if let Some(session) = self.session_dms() {
            return Ok(session);
        }
        if let Some(cached) = self.fresh_cached_dms().await {
            return Ok(cached);
        }
        let live = async {
            let value = self
                .client
                .execute(DiscordRequest::ListUserDmChannels)
                .await
                .map_err(api_error)?;
            serde_json::from_value::<Vec<Channel>>(value)
                .map_err(|e| RpcError::internal(format!("unexpected dm payload: {e}")))
        };
        let channels = match live_read(LIVE_READ_DEADLINE, live).await? {
            LiveRead::Fresh(channels) => channels,
            LiveRead::Unavailable(fallback) => return self.cached_dms_fallback(fallback).await,
        };
        let channels: Vec<Channel> = channels
            .into_iter()
            .filter(|c| c.kind == 1 || c.kind == 3)
            .collect();
        let dms: Vec<DmView> = channels.iter().map(DmView::from).collect();
        self.retain_dm_list(&channels, &dms).await;
        Ok(json!({"dms": dms, "source": "discord"}))
    }

    async fn messages_after(&self, params: AfterParams) -> Result<Value, RpcError> {
        let limit = params.limit.clamp(1, u32::from(MAX_MESSAGES_PER_PAGE));
        let (channel, after) = (&params.channel_id, params.after_message_id.as_str());
        let read = format!("messages_after {channel} {after} {limit}");
        if let Some(answer) = self.fresh_answer(channel, &read).await {
            return Ok(answer);
        }
        let live = self.fetch_page(channel, limit, None, Some(after));
        let page = match live_read(LIVE_READ_DEADLINE, live).await? {
            LiveRead::Fresh(page) => page,
            LiveRead::Unavailable(fallback) => {
                let window = PageWindow::After(after);
                return self
                    .cached_page_fallback("messages_after", channel, window, limit, fallback)
                    .await;
            }
        };
        let mut views: Vec<MessageView> = page.messages().iter().map(MessageView::from).collect();
        let cache_write = CacheWrite::of(&self.save_page(page).await);
        cache_write.log("messages_after");
        // Discord returns `after` pages oldest-first; normalize to newest-first.
        views.sort_by_key(|m| std::cmp::Reverse(snowflake_num(&m.id)));
        let next_after_message_id = views
            .first()
            .map(|m| m.id.clone())
            .unwrap_or_else(|| params.after_message_id.clone());
        let has_more = views.len() == limit as usize;
        let covered_from = views.last().map(|message| message.id.clone());
        let covered_to = views.first().map(|message| message.id.clone());
        let channel = params.channel_id.clone();
        let ranges = cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, move |store| {
            store.coverage(&channel)
        })
        .await;
        let coverage = match ranges {
            Ok(ranges) => cached_reads::coverage_json(&ranges),
            Err(error) => {
                tracing::warn!(code = error.code(), "page coverage unreadable");
                json!({"ranges": null, "has_gaps": null, "gaps": null, "complete": false,
                    "error": {"code": error.code(), "retryable": error.retryable()}})
            }
        };
        self.resolve_reply_previews("messages_after", &mut views)
            .await;
        let answer = json!({"channel_id": params.channel_id, "messages": views, "effective_limit": limit,
            "next_after_message_id": next_after_message_id, "has_more": has_more,
            "covered_from": covered_from, "covered_to": covered_to,
            "coverage": coverage, "source": "discord",
            "cache_write": cache_write.to_json()});
        self.fresh.keep(read, &answer);
        Ok(answer)
    }

    async fn get_me(&self) -> Result<Value, RpcError> {
        let (_id, me) = self.identity().await?;
        Ok(json!({"me": me}))
    }

    async fn get_read_state(&self, params: ReadStateParams) -> Result<Value, RpcError> {
        let mode = params.pagination_mode.as_deref().unwrap_or("snapshot");
        if !matches!(mode, "snapshot" | "live") || !(1..=100).contains(&params.limit.unwrap_or(50))
        {
            return Err(RpcError::invalid_params(
                "pagination_mode must be snapshot or live; limit must be 1..100",
            ));
        }
        let pinned = mode == "snapshot";
        let snapshot_query = json!({"operation":"get_read_state","guild_id":params.guild_id,"channel_id":params.channel_id,"sort":"channel_id_lexicographic_ascending","pagination_mode":"snapshot"}).to_string();
        for id in [params.guild_id.as_deref(), params.channel_id.as_deref()]
            .into_iter()
            .flatten()
        {
            if id.parse::<u64>().ok().filter(|n| *n > 0).is_none() {
                return Err(RpcError::invalid_params(
                    "scope IDs must be numeric strings",
                ));
            }
        }
        let user = self.me_user_id().await?;
        if params.cursor.is_some() && params.refresh {
            return Err(RpcError::invalid_params(
                "read-state continuation requires refresh=false",
            ));
        }
        if pinned {
            if let Some(cursor) = params.cursor.clone() {
                return self
                    .on_cache(cache_task::QUERY_BUDGET, move |store| {
                        crate::read_snapshot::resume(
                            store,
                            &user,
                            &snapshot_query,
                            &cursor,
                            params.limit.unwrap_or(50),
                        )
                    })
                    .await;
            }
        }
        let mut query = crate::status_query::StatusQuery::new(
            StatusParams {
                guild_id: params.guild_id.clone(),
                channel_id: params.channel_id.clone(),
                include_details: true,
                limit: params.limit,
                cursor: params.cursor.clone(),
            },
            "get_read_state",
            &user,
        )?;
        let _guard = self.observation_lock.lock().await;
        // In persistent mode the session answers; no short session is ever opened.
        let session = if self.persistent() {
            self.live_account
                .as_ref()
                .and_then(|live| live.read_states(Utc::now()))
        } else {
            None
        };
        let mut fresh = None;
        let mut refused = None;
        if params.refresh {
            match self
                .gateway_observation
                .observe(self.client.as_ref(), &self.ledger)
                .await
            {
                ShortObservation::Observed(observation) => fresh = Some(observation),
                ShortObservation::Refused(reason) => refused = Some(reason),
            }
        }
        let refresh_skipped = if self.persistent() {
            let state = match &session {
                Some((_, true, _)) => None,
                Some((_, false, state)) => Some(json!(state)),
                None => Some(self.gateway_session_report()["state"].clone()),
            };
            state.map(|state| json!({"reason": "gateway_session_not_live", "session_state": state}))
        } else {
            refused.map(|reason| json!({"reason": reason}))
        };
        if let (Some(reason), false) = (refused, self.persistent()) {
            tracing::info!(
                reason,
                "get_read_state refresh skipped: no Gateway session opened; \
                 answering from the retained observation"
            );
        }
        let source = if session.is_some() {
            "discord_gateway_session"
        } else {
            "discord_gateway_ready"
        };
        let mut mentions_observed = std::collections::BTreeMap::new();
        let snapshot = if let Some((view, _, _)) = session {
            if view.observation.account_user_id != user {
                return Err(RpcError::internal("Gateway account identity mismatch"));
            }
            mentions_observed = view.mentions_observed;
            view.observation
        } else if let Some(observation) = fresh {
            let observation = observation.map_err(observation_error)?;
            if observation.account_user_id != user {
                return Err(RpcError::internal("Gateway account identity mismatch"));
            }
            let retained = observation.clone();
            self.on_cache(cache_task::PERSIST_BUDGET, move |store| {
                retain_account_observation(store, &retained).map_err(store_error)
            })
            .await?;
            observation
        } else {
            let account = user.clone();
            self.on_cache(cache_task::INTERACTIVE_BUDGET, move |store| {
                store
                    .load_account_observation(&account)
                    .map_err(store_error)
            })
            .await?
            .unwrap_or(discord_api::account_observation::AccountObservation {
                account_user_id: user.clone(),
                observed_at: String::new(),
                version: None,
                partial: true,
                read_states: Vec::new(),
                channels: Vec::new(),
                inventory_complete: false,
                inventory_errors: vec!["gateway_inventory_unobserved".into()],
            })
        };
        drop(_guard);
        let stale_after = self.traffic.inventory_refresh_interval;
        let mut response = self.on_cache(cache_task::QUERY_BUDGET, move |store| {
            if let (Some(guild), Some(channel)) =
                (params.guild_id.as_deref(), params.channel_id.as_deref())
            {
                let actual = store.channel_guild_id(channel).map_err(store_error)?;
                if actual.as_deref() != Some(guild) {
                    return Err(RpcError::invalid_params(
                        "channel guild scope is unverified or mismatched",
                    ));
                }
            }
            let mut targets = if let Some(channel) = params.channel_id.as_ref() {
                discord_store::sqlite::ReadStateTargetPage {
                    target_basis: "requested_channel".into(),
                    total: 1,
                    channel_ids: if query.after.as_ref().is_none_or(|after| channel > after) {
                        vec![channel.clone()]
                    } else {
                        Vec::new()
                    },
                }
            } else {
                if pinned {
                    store.read_state_target_snapshot(&user, params.guild_id.as_deref(), None).map_err(store_error)?
                } else {store
                    .read_state_target_page(
                        &user,
                        params.guild_id.as_deref(),
                        None,
                        query.after.as_deref(),
                        query.limit,
                    )
                    .map_err(store_error)?}
            };
            query.bind_basis(&targets.target_basis)?;
            let has_more = targets.channel_ids.len() > query.limit as usize;
            if !pinned { targets.channel_ids.truncate(query.limit as usize); }
            let next_cursor = if has_more {
                targets.channel_ids.last().map(|id| query.next_cursor(id))
            } else {
                None
            };
            let mut response =
                crate::read_state::render_read_states(&snapshot, &targets.channel_ids, source);
            crate::read_state::mark_mentions_observed(&mut response, &mentions_observed);
            response["channels_total_known"] = json!(targets.total);
            response["target_basis"] = json!(targets.target_basis);
            response["has_more"] = json!(has_more);
            response["next_cursor"] = json!(next_cursor);
            response["limit"] = json!(query.limit);
            response["pagination_mode"] = json!(if pinned {"snapshot"}else{"live"});
            if !pinned {
                response["counts"]["discord_scope_mention_total"] = Value::Null;
                response["counts"]["basis"] = json!("returned_live_page_at_as_of");
                response["counts"]["page_observed_mention_sum"] = response["counts"]["observed_mention_sum"].clone();
            }
            response["observation_values_complete"] = response["complete"].clone();
            response["complete"] = json!(false);
            response["page_complete"] = json!(true);
            response["scope_complete"] = json!(false);
            response["history_complete"] = json!(false);
            response["continuous_coverage"] = json!(false);
            response["scope"]["guild_id"] = json!(params.guild_id);
            response["discord_guild_badge_count"] = Value::Null;
            response["guild_badge_reason"] = json!("browser_aggregation_not_reproduced");
            response["coverage"] = crate::account_sync::account_coverage_scoped(
                store,
                &user,
                params.guild_id.as_deref(),
                params.channel_id.as_deref(),
                stale_after,
            )
            .map_err(store_error)?;
            if pinned {
                response["scope"] = json!({"guild_id":params.guild_id,"channel_id":params.channel_id,"sort":"channel_id_lexicographic_ascending"});
                crate::read_snapshot::capture(store,&user,&snapshot_query,response,query.limit)
            } else { Ok(response) }
        })
        .await?;
        // Marks only this answer: a snapshot keeps no marker for its later pages.
        if let Some(skipped) = refresh_skipped {
            response["refresh_skipped"] = skipped;
        }
        Ok(response)
    }

    async fn record_inbox_state(&self, params: InboxStateParams) -> Result<Value, RpcError> {
        let state = discord_store::sqlite::workflow::InboxWorkflow {
            account_user_id: self.me_user_id().await?,
            channel_id: params.channel_id,
            message_id: params.message_id,
            notified_at: params.notified_at,
            snoozed_until: params.snoozed_until,
            action_required: params.action_required,
            action_evidence: params.action_evidence,
            completed_at: params.completed_at,
            completion_evidence: params.completion_evidence,
        };
        let state = self
            .on_cache(cache_task::PERSIST_BUDGET, move |store| {
                store
                    .record_inbox_workflow(&state)
                    .map_err(|error| match error {
                        discord_store::StoreError::Data(message) => {
                            RpcError::invalid_params(message)
                        }
                        other => store_error(other),
                    })
                    .map(|()| state)
            })
            .await?;
        Ok(json!({"state":state,"source":"explicit_local_confirmation","discord_modified":false}))
    }

    async fn get_account_coverage(&self) -> Result<Value, RpcError> {
        self.get_account_coverage_page(StatusParams::default())
            .await
    }

    async fn get_account_coverage_page(&self, params: StatusParams) -> Result<Value, RpcError> {
        let user = self.me_user_id().await?;
        let query = crate::status_query::StatusQuery::new(params, "get_account_coverage", &user)?;
        let active_thread_reason = self.active_thread_reason();
        let stale_after = self.traffic.inventory_refresh_interval;
        self.on_cache(cache_task::QUERY_BUDGET, move |store| {
            let mut report = if query.details {
                crate::account_sync::account_coverage_page(
                    store,
                    &user,
                    query.params.guild_id.as_deref(),
                    query.params.channel_id.as_deref(),
                    query.after.as_deref(),
                    query.limit,
                    stale_after,
                )
            } else {
                crate::account_sync::account_coverage_scoped(
                    store,
                    &user,
                    query.params.guild_id.as_deref(),
                    query.params.channel_id.as_deref(),
                    stale_after,
                )
            }
            .map_err(store_error)?;
            if let Some(after) = report["next_cursor"].as_str().map(str::to_owned) {
                report["next_cursor"] = json!(query.next_cursor(&after));
            }
            // Without a live session, active threads come only from starter messages.
            if let (Some(reason), Some(reasons)) =
                (active_thread_reason, report["reasons"].as_array_mut())
            {
                reasons.push(json!(reason));
            }
            Ok(json!({"coverage":report}))
        })
        .await
    }

    async fn start_account_sync(&self, params: AccountSyncParams) -> Result<Value, RpcError> {
        let mut options = crate::rpc::account_sync_options(&params, self.traffic)?;
        if params.dry_run != Some(true) {
            crate::credential::ensure_accepted(&self.client, "start_account_sync")
                .map_err(|api| rpc_error_from_api(api, None))?;
            if self.required_action_pauses() {
                return Err(RpcError::structured(
                    -32005,
                    json!({"error":{"code":"gateway_required_action","error_source":"discord","operation":"start_account_sync","retryable":false,"http_status":null,"discord_code":null,"message":"Discord requires an action of the account; background rounds are paused until it is resolved"}}),
                ));
            }
        }
        if params.dry_run == Some(true) {
            let cached_user = self.me_id.lock().expect("me_id lock").clone();
            return match cached_user {
                Some(user) => {
                    self.on_cache(cache_task::QUERY_BUDGET, move |store| {
                        crate::account_sync::preview_account_sync(store, &user, &options)
                            .map_err(store_error)
                    })
                    .await
                }
                None => Ok(
                    json!({"dry_run":true,"job_id":null,"network_requests":0,"state_changes":0,"metadata_reading":"cache_only","account_user_id":null,"selected_targets":null,"permission_status":"unknown","reason":"authenticated_identity_not_cached","scope":options.scope,"complete":false}),
                ),
            };
        }
        let permit = Arc::clone(&self.account_sync_lock)
            .try_lock_owned()
            .map_err(|_| RpcError::invalid_params("an account sync job is already running"))?;
        if self.me_id.lock().expect("me_id lock").is_none() {
            let reservation = discord_api::DiscordClient::max_attempts_per_request();
            if options.max_discovery_http_requests < reservation {
                return Err(RpcError::invalid_params(
                    "discovery budget cannot cover uncached identity lookup",
                ));
            }
            options.identity_http_reservation = reservation;
        }
        let identity_started = std::time::Instant::now();
        let user = tokio::time::timeout(std::time::Duration::from_secs(u64::from(options.max_duration_seconds)),self.me_user_id()).await
            .map_err(|_|RpcError::structured(-32005,json!({"error":{"code":"timeout","error_source":"transport","operation":"start_account_sync","retryable":true,"http_status":null,"discord_code":null,"message":"identity lookup exceeded synchronization time budget"}})))??;
        let remaining = std::time::Duration::from_secs(u64::from(options.max_duration_seconds))
            .saturating_sub(identity_started.elapsed());
        options.execution_timeout = Some(remaining);
        if remaining.is_zero() {
            return Err(RpcError::invalid_params(
                "synchronization time budget exhausted before job creation",
            ));
        }
        let id = format!(
            "account-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let (job, owner) = (id.clone(), user.clone());
        let options = self
            .on_cache(cache_task::PERSIST_BUDGET, move |store| {
                crate::account_sync::merge_persistent_exclusions(store, &owner, &mut options)
                    .map_err(store_error)?;
                store
                    .persist_account_exclusions(
                        &owner,
                        &options.scope.exclude_guild_ids,
                        &options.scope.exclude_channel_ids,
                        &discord_store::sqlite::now_iso(),
                    )
                    .map_err(store_error)?;
                crate::account_sync::create_account_job(store, &job, &owner)
                    .map_err(store_error)?;
                Ok(options)
            })
            .await?;
        let mut options = options;
        if let Some(live) = &self.live_account {
            options.session_inventory = live.inventory_skip(&user, Utc::now());
            options.known_gone = live.known_gone(Utc::now());
        }
        // A scoped job reads only what the caller named.
        let whole_account =
            options.scope.guild_ids.is_none() && options.scope.channel_ids.is_none();
        options.mentions_inbox = self.mentions_inbox_policy().filter(|_| whole_account);
        let job = self.account_jobs.start(&id);
        let cache = crate::job_cache::JobCache::new(Arc::clone(&self.store));
        let (client, channels) = (Arc::clone(&self.client), Arc::clone(&self.channels));
        let budgets = options.budgets();
        tokio::spawn(async move {
            let _permit = permit;
            let _ =
                crate::account_sync::run_account_sync(client, channels, cache, job, user, options)
                    .await;
        });
        Ok(json!({"job_id":id,"scope":"account","complete":false,"budgets":budgets}))
    }

    async fn cancel_sync(&self, params: SyncProgressParams) -> Result<Value, RpcError> {
        match self.scoped_jobs.cancel(&params.job_id) {
            CancelOutcome::Requested => {
                return Ok(
                    json!({"job_id":params.job_id,"cancel_requested":true,"status":"cancelling","reason":Value::Null}),
                )
            }
            CancelOutcome::AlreadyFinished(status) => {
                return Ok(
                    json!({"job_id":params.job_id,"cancel_requested":false,"status":status.as_str(),"reason":"job_already_finished"}),
                )
            }
            CancelOutcome::Unknown => {}
        }
        if let Some(LocalAccountJob::Settled(progress)) = self.account_jobs.get(&params.job_id) {
            return Ok(
                json!({"job_id":params.job_id,"cancel_requested":false,"status":progress["status"],"reason":"job_already_finished"}),
            );
        }
        let job = params.job_id.clone();
        let requested = self
            .on_cache(cache_task::PERSIST_BUDGET, move |store| {
                store
                    .request_account_cancel(&job, &discord_store::sqlite::now_iso())
                    .map_err(store_error)
            })
            .await?;
        Ok(
            json!({"job_id":params.job_id,"cancel_requested":requested,"reason":if requested {Value::Null}else{json!("unknown_or_terminal_sync_job")}}),
        )
    }

    async fn get_capabilities(&self) -> Result<Value, RpcError> {
        // A rejected credential or a spent request budget is reported rather
        // than failed, so the caller learns what to do; any other identity
        // failure stays an error, with the credential status beside it.
        let (user, identity_error) = match self.me_user_id().await {
            Ok(user) => (Some(user), None),
            Err(error)
                if error.data.as_ref().is_some_and(|data| {
                    matches!(
                        data["error"]["code"].as_str(),
                        Some("credential_rejected" | "bridge_rate_limited")
                    )
                }) =>
            {
                (None, error.data.map(|data| data["error"].clone()))
            }
            Err(error) => {
                return Err(error.with_detail(
                    "get_capabilities",
                    "credential",
                    json!(self.client.credential_status()),
                ))
            }
        };
        let user_auth = self.client.token_kind() == discord_api::TokenKind::User;
        let profile = self.client.client_profile();
        // No profile sends a presence update operation; the browser profile
        // declares a fixed away presence inside IDENTIFY only.
        let identify_presence = profile.identify_presence();
        let schema_version = self
            .on_cache(cache_task::INTERACTIVE_BUDGET, |store| {
                store.schema_version().map_err(store_error)
            })
            .await?;
        let inbox_polled = self.mentions_inbox_policy().is_some();
        let refresh_interval_seconds = self.traffic.inventory_refresh_interval.as_secs();
        let sync_defaults = crate::account_sync::AccountSyncOptions::default();
        let persistent = self.persistent();
        let disabled = self.gateway_observation.mode() == GatewayMode::Disabled;
        // Without a session to read from, the retained observation is never refreshed.
        let read_state_stuck = if disabled {
            Some("gateway_observation_disabled")
        } else if self.holds.required_action() || self.holds.credential_rejected() {
            Some("gateway_hold_on_record")
        } else {
            None
        };
        let read_state_source = if read_state_stuck.is_some() {
            "retained_gateway_observation"
        } else if persistent {
            "discord_gateway_session"
        } else {
            "discord_gateway_ready"
        };
        let read_state_supported = match (user_auth, read_state_stuck) {
            (false, _) => json!(false),
            (true, Some(_)) => json!("partial"),
            (true, None) => json!(true),
        };
        let read_state_reason = if user_auth {
            read_state_stuck
        } else {
            Some("user_authentication_required")
        };
        let events = if disabled {
            json!({"supported":false,"mode":"none","continuous_subscription":false,"continuous_session":false,"reason":"gateway_observation_disabled"})
        } else if persistent {
            json!({"supported":"partial","mode":"persistent_session","continuous_subscription":false,"continuous_session":true,"reason":"guild_subscriptions_not_sent"})
        } else {
            json!({"supported":"partial","mode":"on_demand_ready_snapshot","continuous_subscription":false,"continuous_session":false,"reason":"continuous_event_subscription_not_implemented"})
        };
        let client_afk = if persistent {
            let mut presence = discord_api::client_profile::away_presence(0);
            presence["since"] = json!("identify_time");
            json!({"supported":false,"enabled":false,"reason":"identify_presence_only","presence_updates_sent":false,"identify_presence":presence,"mobile_push_recovery_verified":false,"mobile_call_recovery_verified":false})
        } else {
            json!({"supported":false,"enabled":false,"reason":"insufficient_session_state","presence_updates_sent":false,"identify_presence":identify_presence,"mobile_push_recovery_verified":false,"mobile_call_recovery_verified":false})
        };
        let mut list_dms =
            json!({"supported": true, "cache_within_seconds": refresh_interval_seconds});
        if persistent {
            list_dms["session_backed"] = json!(true);
        }
        let mut limitations = vec![
            "read-only: only GET requests are issued; no write operations exist",
            "GetGuildActiveThreads is bot-only (20002) for user accounts; list_threads uses per-channel/thread-search endpoints",
            "search_server_side searches one channel (no global search), as the web client does",
            "list_threads lists archived threads only; active threads are not listed",
            "a live message page holds at most 50 messages",
            "get_member only returns the current user's membership",
            "no automatic background crawling; data is fetched on demand and cached in SQLite, and start_account_sync and start_sync run bounded rounds only when called",
            "inventory (guilds, channels, DMs) is read from Discord at most once per traffic_policy.inventory_refresh_interval_seconds by start_account_sync and list_dms; list_guilds and list_channels always read live",
        ];
        if persistent {
            limitations.push("in persistent mode one Gateway session runs in the background and only updates the local cache");
        }
        Ok(json!({
            "auth": if user_auth {"user"} else {"bot"},
            "client_profile": profile.name(),
            "gateway_observation": self.gateway_observation.name(),
            "gateway_session": self.gateway_session_report(),
            "traffic_policy": {"thread_discovery": self.traffic.thread_discovery.name(), "mentions_inbox": self.traffic.mentions_inbox.name(), "inventory_refresh_interval_seconds": refresh_interval_seconds, "request_budget": self.request_budget_report()},
            "build":{"version":env!("CARGO_PKG_VERSION"),"source_revision":option_env!("DISCORD_READER_BUILD_SHA").filter(|value|*value!="unknown"),"schema_version":schema_version},
            "authenticated_user_id":user,
            "identity_error":identity_error,
            "credential":self.client.credential_status(),
            "read_state":{"supported":read_state_supported,"source":read_state_source,"discord_mention_count_supported":user_auth && read_state_stuck.is_none(),"guild_badge_supported":false,"guild_badge_reason":"browser_aggregation_not_reproduced","reason":read_state_reason},
            "events":events,
            "client_afk":client_afk,
            "message_change_detection":{"continuous_coverage":false,"observed_before_deletion_guaranteed":false,"edits":"explicit_refetch_only","deletions":"explicit_evidence_only","reason":"changes_between_observations_and_pre_observation_deletion_not_guaranteed"},
            "methods": {
                "ping": {"supported": true},
                "get_me": {"supported": true, "discord_requests": "once_per_process"},
                "get_capabilities": {"supported": true},
                "get_read_state":{"supported":read_state_supported,"source":read_state_source,"missing_counts":null,"gateway_observation":self.gateway_observation.name(),"reason":read_state_reason},
                "get_account_coverage":{"supported":true,"complete":false,"default":"summary","details_page_limit_max":100},
                "start_account_sync":{"supported":true,"mode":"bounded_fair_round","automatic_background":false,
                    "defaults":{"max_targets":sync_defaults.max_targets,"max_discovery_http_requests":sync_defaults.max_discovery_http_requests,"max_duration_seconds":sync_defaults.max_duration_seconds,"refresh_inventory":true},
                    "ceilings":{"max_targets":crate::traffic_policy::TrafficPolicy::MAX_TARGETS,"max_discovery_http_requests":crate::traffic_policy::TrafficPolicy::MAX_DISCOVERY_HTTP_REQUESTS,"over_ceiling":"lowered_and_reported_in_budgets_clamped"},
                    "inventory_refresh":{"at_most_once_per_seconds":refresh_interval_seconds,"skipped_field":"inventory_refresh_skipped"},
                    "thread_discovery":self.traffic.thread_discovery.name()},
                "cancel_sync":{"supported":true,"scope":"local_account_sync_job","scoped_sync_jobs":true},
                "record_inbox_state":{"supported":true,"scope":"explicit_local_confirmation","discord_modified":false},
                "get_inbox_state":{"supported":true,"source":"local_workflow"},
                "patch_inbox_state":{"supported":true,"expected_version_required":true,"discord_modified":false},
                "get_account_gaps":{"supported":true,"source":"local_evidence"},
                "record_account_gap":{"supported":true,"source":"caller_reported","does_not_change_caller_approval":true},
                "notification_outbox":{"supported":true,"delivery":"local_bookkeeping_only","external_send":false},
                "list_guilds": {"supported": true},
                "list_channels": {"supported": true},
                "list_dms": list_dms,
                "recent_messages": {"supported": true},
                "messages_before": {"supported": true},
                "messages_after": {"supported": true, "continuation_argument":"after_message_id", "continuation_field":"next_after_message_id", "boundary":"exclusive", "page_bounds":["covered_from","covered_to"]},
                "get_message": {"supported": true, "notes": "user authentication uses exact ID selection from GET message list with around"},
                "get_message_raw": {"supported": true, "notes": "returns verbatim wire payload"},
                "message_context": {"supported": true},
                "search_messages": {"supported": true, "notes": "local FTS over cached messages"},
                "search_server_side": {"supported": "partial", "page_size":MESSAGE_SEARCH_PAGE, "notes": "one channel per search: a server channel through the guild search restricted to it, a DM or group DM through the channel search; free text only (search operators are refused); index_not_ready while Discord indexes"},
                "list_mentions": {"supported": true,"time_bounds":"inclusive","guild_and_channel":"intersection","includes_self_posts":true,"coverage_basis":"cached_observations","mentions_inbox_polled":inbox_polled},
                "list_recent_mentions": {"supported":true,"source":"cache","network_requests":0,"scan_limit":200,"limit_default":20,"limit_max":50,"response_bytes_max":12288,"wait_timeout_seconds":2,"includes_self_posts":false,"read_state_evaluated":false,"classification":["direct","reply"],"paging":"live_exclusive_message_id","complete":false,"mentions_inbox_polled":inbox_polled},
                "list_replies": {"supported": true,"time_bounds":"inclusive","guild_and_channel":"intersection","includes_self_posts":true,"coverage_basis":"cached_observations"},
                "read_thread": {"supported": true},
                "list_threads": {"supported": "partial", "requires":"channel_id", "filters":["archived","all"], "effective_limit_max":25,"notes": "GET parent channel threads/search in the web client's archived-thread form: archived threads only; parent metadata from the cache, fetched once per process when unknown; active, joined and guild-wide scopes unsupported"},
                "list_changed_channels": {"supported": true,"source":"cache","live_checked":false,"refresh_method":"list_channels","notes":"never_synced is not recent new activity"},
                "get_sync_status": {"supported": true,"default":"summary","details_page_limit_max":100},
                "start_sync": {"supported": true,"scopes":["changed_channels","all","mentions","replies","refetch"],"period_filter_supported":false,
                    "refetch":{"attempt_limit":{"argument":"max_messages","default":100,"min":1,"max":1000},"resume_field":"next_refetch_before","resume_argument":"refetch_before","restart":"successful rows persist; retain cursor client-side and start a new job"},
                    "recent_scopes":{"page_size":50,"history_complete":false,"notes":"one newest page per cached target; not full backfill or edit/deletion monitoring"},
                    "target_limit":{"argument":"max_channels","default":crate::scoped_sync::DEFAULT_MAX_CHANNELS,"min":1,"max":crate::rpc::MAX_SYNC_CHANNELS},"concurrent_jobs":1,"cancellable":true},
                "get_sync_progress": {"supported": true},
                "get_member": {"supported": "partial", "notes": "only self member is fetchable with a user account + GET-only", "cache_within_seconds": refresh_interval_seconds, "cached_fields": ["roles"]},
                "get_message_events": {"supported": true, "on_demand_only": true},
                "get_attachment": {"supported": true}
            },
            "tool_contract_revision":13,
            "limitations": limitations
        }))
    }

    async fn get_message_raw(&self, params: MessageParams) -> Result<Value, RpcError> {
        self.ensure_target_execution(&params.channel_id).await?;
        let found = DiscordMessageLookup::new(Arc::clone(&self.client))
            .lookup(&params.channel_id, &params.message_id)
            .await
            .map_err(lookup_error)?;
        let raw = found.raw;
        let message = found.message;
        self.cache_message(&message).await;
        let normalized = MessageView::from(&message);
        let fields_present: Vec<String> = raw
            .as_object()
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default();
        Ok(json!({
            "raw": raw,
            "normalized": normalized,
            "fields_present": fields_present,
            "operation": found.operation,
            "api_base": discord_api::endpoints::API_BASE,
            "fetched_at": discord_store::sqlite::now_iso(),
        }))
    }

    async fn search_server_side(&self, params: SearchParams) -> Result<Value, RpcError> {
        let Some(channel_id) = params.channel_id.clone() else {
            return Err(RpcError::invalid_params(
                "channel_id is required for search_server_side",
            ));
        };
        let sort = search_sort(params.sort.as_deref(), params.sort_order.as_deref())?;
        let content = Some(free_text_search(&params.query)?);
        let offset = params
            .next_cursor
            .as_deref()
            .and_then(|c| c.parse::<u32>().ok())
            .unwrap_or(params.offset);
        if !offset.is_multiple_of(MESSAGE_SEARCH_PAGE) {
            return Err(RpcError::invalid_params(format!(
                "search offset must be a multiple of {MESSAGE_SEARCH_PAGE}"
            )));
        }
        self.ensure_target_execution(&channel_id).await?;
        let request = match self.search_guild(&channel_id).await? {
            Some(guild_id) => DiscordRequest::SearchGuildMessages {
                guild_id,
                channel_id: channel_id.clone(),
                content,
                sort,
                offset,
            },
            None => DiscordRequest::SearchChannelMessages {
                channel_id: channel_id.clone(),
                content,
                sort,
                offset,
            },
        };
        let context = json!({"channel_id": channel_id, "query": params.query});
        let value = self
            .client
            .execute_for(&request)
            .await
            .map_err(|api| rpc_error_from_api(api, Some(context.clone())))?;
        let indexing = value.get("code").and_then(Value::as_i64) == Some(110000);
        let total_results = match value.get("total_results").and_then(Value::as_i64) {
            Some(total) if !indexing => total,
            _ => return Err(search_index_not_ready(&request, &value, context)),
        };

        let empty = Vec::new();
        let groups = value
            .get("messages")
            .and_then(|m| m.as_array())
            .unwrap_or(&empty);

        let mut results = Vec::new();
        let mut parsed: Vec<Message> = Vec::new();
        for group in groups {
            let Some(first) = group.as_array().and_then(|a| a.first()) else {
                continue;
            };
            match serde_json::from_value::<Message>(first.clone()) {
                Ok(message) => {
                    parsed.push(message.clone());
                    let context: Vec<Value> = group
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .skip(1)
                                .filter_map(|m| serde_json::from_value::<Message>(m.clone()).ok())
                                .map(|m| MessageView::from(&m))
                                .map(|v| json!(v))
                                .collect()
                        })
                        .unwrap_or_default();
                    results.push(json!({
                        "message": MessageView::from(&message),
                        "context": context,
                    }));
                }
                Err(error) => {
                    tracing::warn!(%error, "skipping malformed search hit");
                }
            }
        }
        let cache_write = CacheWrite::of(
            &cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
                store.insert_messages(&parsed)
            })
            .await,
        );
        cache_write.log("search_server_side");

        // Pages are fixed at 25 results even when Discord withholds some of them.
        let next = offset.saturating_add(MESSAGE_SEARCH_PAGE);
        let has_more = i64::from(next) < total_results;
        Ok(json!({
            "results": results,
            "total_results": total_results,
            "next_cursor": has_more.then(|| next.to_string()),
            "has_more": has_more,
            "source": "discord-search",
            "uncovered_ranges": [],
            "cache_write": cache_write.to_json(),
        }))
    }

    async fn list_mentions(&self, params: InboxFilter) -> Result<Value, RpcError> {
        self.inbox_scan(&params, false).await
    }

    async fn list_recent_mentions(
        &self,
        params: crate::recent_mentions::Request,
    ) -> Result<Value, RpcError> {
        let user = self
            .me_id
            .lock()
            .expect("me_id lock")
            .clone()
            .ok_or_else(identity_not_initialized)?;
        self.recent_mentions_within(user, params, RECENT_MENTIONS_BUDGET)
            .await
    }

    async fn list_replies(&self, params: InboxFilter) -> Result<Value, RpcError> {
        self.inbox_scan(&params, true).await
    }

    async fn list_changed_channels(
        &self,
        params: ChangedChannelsParams,
    ) -> Result<Value, RpcError> {
        let cursor = params
            .cursor
            .as_deref()
            .map(|c| {
                let (last, channel) = c
                    .split_once(':')
                    .ok_or_else(|| RpcError::invalid_params("invalid changed-channel cursor"))?;
                if last.parse::<u64>().is_err() || channel.parse::<u64>().is_err() {
                    return Err(RpcError::invalid_params("invalid changed-channel cursor"));
                }
                Ok((last, channel))
            })
            .transpose()?;
        let limit = params.limit.clamp(1, 100);
        let guild = params.guild_id.clone();
        let cursor = cursor.map(|(last, channel)| (last.to_owned(), channel.to_owned()));
        self.on_cache(cache_task::INTERACTIVE_BUDGET, move |store| {
            changed_channel_page(store, guild.as_deref(), cursor, limit).map_err(store_error)
        })
        .await
    }

    async fn get_sync_status(&self) -> Result<Value, RpcError> {
        self.get_sync_status_page(StatusParams::default()).await
    }

    async fn get_sync_status_page(&self, params: StatusParams) -> Result<Value, RpcError> {
        let user =
            if params.include_details || params.channel_id.is_some() || params.cursor.is_some() {
                Some(self.me_user_id().await?)
            } else {
                self.me_id.lock().expect("me_id lock").clone()
            };
        let query = crate::status_query::StatusQuery::new(
            params,
            "get_sync_status",
            user.as_deref().unwrap_or("unobserved"),
        )?;
        let metrics = self.client.metrics().snapshot();
        let stale_after = self.traffic.inventory_refresh_interval;
        let status = cache_task::run(&self.store, STATUS_BUDGET, move |store| {
            let guild=query.params.guild_id.as_deref();
            let channel=query.params.channel_id.as_deref();
            let (counts,metadata)=store.sync_status_snapshot(guild,channel,METADATA_CHECK_BUDGET)?;
            let mut coverage=Vec::new();
            let mut next_cursor=None;
            let mut has_more=false;
            if query.details {
                let mut page=store.sync_status_page(guild,channel,query.after.as_deref(),query.limit)?;
                has_more=page.len()>query.limit as usize;
                page.truncate(query.limit as usize);
                if has_more { next_cursor=page.last().map(|row|query.next_cursor(&row.channel_id)); }
                for row in page {
                    let envelope=store.coverage_envelope(&row.channel_id)?;
                    let (from,to,gaps)=envelope.map_or((None,None,false),|(from,to,gaps)|(Some(from),Some(to),gaps));
                    coverage.push(json!({"channel_id":row.channel_id,"covered_from":from,"covered_to":to,"has_gaps":gaps,"backfill":row.backfill,"last_synced_message_id":row.last_synced_message_id,"oldest_synced_message_id":row.oldest_synced_message_id,"last_message_id":row.last_message_id,"last_activity_at":row.last_activity_at,"last_fetched_at":row.last_fetched_at,"metadata_fetched_at":row.metadata_fetched_at,"body_fetch_attempted_at":row.body_fetch_attempted_at,"body_last_success_at":row.body_last_success_at,"body_synced":row.body_last_success_at.is_some()}));
                }
            }
            let account=user.as_deref().map(|user|crate::account_sync::account_coverage_scoped(store,user,guild,channel,stale_after)).transpose()?;
            Ok(json!({"db_id":format!("discord-cache-{}",std::process::id()),"generated_at":discord_store::sqlite::now_iso(),"cached_messages":counts.message_count,"schema_version":store.schema_version()?,"messages_requiring_refetch":metadata.pending,"checks_truncated":metadata.truncated,"metadata_check":metadata,"channels_tracked":counts.known_channels,"synced":counts.synced,"body_synced":counts.synced,"metadata_fetched":counts.metadata_fetched,"history_complete_targets":counts.history_complete,"unfetched":counts.unfetched,"scope":"cached_targets","target_scope":{"guild_id":guild,"channel_id":channel},"complete":false,"account_coverage":account,"coverage":coverage,"details_included":query.details,"limit":query.limit,"has_more":if query.details {Some(has_more)} else {None},"next_cursor":next_cursor,"deletions_observed":counts.deletion_count,"metrics":metrics}))
        }).await;
        status.map_err(store_error)
    }

    async fn start_sync(&self, params: SyncStartParams) -> Result<Value, RpcError> {
        crate::rpc::validate_sync_start(&params)?;
        crate::credential::ensure_accepted(&self.client, "start_sync")
            .map_err(|api| rpc_error_from_api(api, None))?;
        let scope = SyncScope::parse(params.scope.as_deref().unwrap_or("changed_channels"))
            .ok_or_else(|| RpcError::invalid_params("unknown sync scope"))?;
        let job_id = format!(
            "sync-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let max_channels = params
            .max_channels
            .unwrap_or(crate::scoped_sync::DEFAULT_MAX_CHANNELS);
        let started_at = discord_store::sqlite::now_iso();
        // Reserved before any await; an early return drops the unstarted reservation.
        let job = self
            .scoped_jobs
            .admit(
                &job_id,
                json!({"job_id":job_id,"scope":scope.as_str(),"max_channels":max_channels,"complete":false,"started_at":started_at,"finished_at":null}),
            )
            .map_err(|running| sync_job_running(&running))?;
        let restricted = self.has_execution_restrictions().await?;
        let execution_user =
            if restricted || (params.channel_ids.is_none() && scope.needs_identity()) {
                Some(self.me_user_id().await?)
            } else {
                self.me_id.lock().expect("me_id lock").clone()
            };
        let request = TargetRequest {
            scope,
            channel_ids: params.channel_ids,
            guild_id: params.guild_id,
            max_channels,
            account_user_id: execution_user.clone(),
        };
        let selected = self
            .on_cache(cache_task::QUERY_BUDGET, move |store| {
                select_targets(store, &request).map_err(store_error)
            })
            .await?;
        let summary = json!({
            "job_id": job_id,
            "scope": scope.as_str(),
            "channels_total": selected.channel_ids.len(),
            "channels_withheld": selected.withheld,
            "channels_truncated": selected.truncated,
            "max_channels": max_channels,
        });
        job.update(|progress| {
            for (key, value) in summary.as_object().expect("summary object") {
                progress[key] = value.clone();
            }
            progress["channels_done"] = json!(0);
            progress["channels_failed"] = json!([]);
            progress["next_cursor"] = Value::Null;
            if scope != SyncScope::Refetch {
                progress["channels_remaining"] = json!(selected.channel_ids.len());
            }
        });
        let plan = ScopedSyncPlan {
            scope,
            targets: selected.channel_ids,
            execution_user,
            max_messages: params.max_messages.unwrap_or(100),
            refetch_before: params.refetch_before.unwrap_or_default(),
        };
        tokio::spawn(run_scoped_sync(
            Arc::clone(&self.client),
            crate::job_cache::JobCache::new(Arc::clone(&self.store)),
            plan,
            job,
        ));
        Ok(summary)
    }

    async fn get_sync_progress(&self, params: SyncProgressParams) -> Result<Value, RpcError> {
        if let Some(progress) = self.scoped_jobs.progress(&params.job_id) {
            return Ok(json!({"progress": progress}));
        }
        let local = self.account_jobs.get(&params.job_id);
        let job = params.job_id.clone();
        let saved = self
            .on_cache(cache_task::INTERACTIVE_BUDGET, move |store| {
                store.account_job(&job).map_err(store_error)
            })
            .await;
        // The worker settles here before its durable record, which may still be pending.
        if let Some(LocalAccountJob::Settled(settled)) = &local {
            let durable_settled = matches!(&saved, Ok(Some(job)) if !matches!(job.status.as_str(), "pending" | "running"));
            if !durable_settled {
                let mut progress = settled.clone();
                progress["job_id"] = json!(params.job_id);
                progress["durable_record"] = json!("pending");
                progress["restart_resume"] =
                    json!("start_account_sync uses persisted target checkpoints");
                return Ok(json!({"progress": progress}));
            }
        }
        let local_account_job = local.is_some();
        let saved = saved?;
        let progress = saved.map(|job| {
            let mut progress = job.progress;
            progress["job_id"] = json!(job.job_id);
            progress["status"] = json!(if !local_account_job
                && matches!(job.status.as_str(), "pending" | "running")
            {
                "interrupted"
            } else {
                job.status.as_str()
            });
            progress["account_user_id"] = json!(job.account_user_id);
            progress["cancel_requested"] = json!(job.cancel_requested);
            progress["restart_resume"] =
                json!("start_account_sync uses persisted target checkpoints");
            progress
        });
        Ok(json!({"progress": progress}))
    }

    async fn get_member(&self, params: MemberParams) -> Result<Value, RpcError> {
        let me_id = self.me_user_id().await?;
        if let Some(user_id) = params.user_id.as_deref() {
            if user_id != me_id {
                return Ok(json!({
                    "member": Value::Null,
                    "reason": "only self member is fetchable with user account + GET-only",
                }));
            }
        }
        if let Some(member) = self
            .live_account
            .as_ref()
            .and_then(|live| live.own_member(&params.guild_id, Utc::now()))
        {
            return Ok(json!({"member": member, "source": "gateway_session"}));
        }
        let (account, guild) = (me_id.clone(), params.guild_id.clone());
        let observation =
            cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, move |store| {
                store.member_observation(&account, &guild)
            })
            .await
            .map_err(|error| member_cache_error(error, "observation_read", Value::Null))?;
        let historical = json!(observation);
        if let Some(fresh) =
            observation.filter(|observed| self.traffic.is_fresh(&observed.observed_at, Utc::now()))
        {
            let ids = fresh.role_ids;
            let roles =
                cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, move |store| {
                    ids.iter()
                        .map(|role_id| {
                            Ok(json!({"id": role_id, "name": store.role_name(role_id)?}))
                        })
                        .collect::<Result<Vec<_>, _>>()
                })
                .await
                .map_err(|error| member_cache_error(error, "role_name_read", historical))?;
            // Only roles are retained, so nick and joined_at are unknown here.
            return Ok(json!({
                "member": {
                    "user_id": me_id,
                    "guild_id": params.guild_id,
                    "nick": null,
                    "roles": roles,
                    "role_membership_status": "observed",
                    "role_membership_reason": null,
                    "observed_at": fresh.observed_at,
                    "joined_at": null,
                    "unretained_fields": ["nick", "joined_at"],
                },
                "source": "cache",
                "cache_reason": "within_inventory_refresh_interval",
                "refresh_interval_seconds": self.traffic.inventory_refresh_interval.as_secs(),
            }));
        }
        let value = self
            .client
            .execute_for(&DiscordRequest::GetOwnGuildMember {
                guild_id: params.guild_id.clone(),
            })
            .await
            .map_err(|api| {
                let mut error = rpc_error_from_api(api, Some(json!({"guild_id": params.guild_id})));
                if let Some(data) = error.data.as_mut() {
                    data["error"]["role_membership_status"] = json!("unknown");
                    data["error"]["last_observed"] = historical.clone();
                }
                error
            })?;
        let user_id = value
            .get("user")
            .and_then(|u| u.get("id"))
            .and_then(|i| i.as_str())
            .unwrap_or(&me_id)
            .to_string();
        let nick = value
            .get("nick")
            .and_then(|n| n.as_str())
            .map(str::to_string);
        let joined_at = value
            .get("joined_at")
            .and_then(|j| j.as_str())
            .map(str::to_string);
        let role_ids: Option<Vec<String>> =
            value.get("roles").and_then(|r| r.as_array()).and_then(|a| {
                a.iter()
                    .map(|v| {
                        v.as_str()
                            .filter(|id| id.parse::<u64>().is_ok_and(|id| id > 0))
                            .map(str::to_string)
                    })
                    .collect()
            });
        let Some(role_ids) = role_ids else {
            return Ok(
                json!({"member":{"user_id":user_id,"guild_id":params.guild_id,"nick":nick,"joined_at":joined_at,"roles":null,"role_membership_status":"unknown","role_membership_reason":"invalid_member_roles_response","last_observed":historical}}),
            );
        };
        let ids = role_ids.clone();
        let roles = cache_task::run(&self.store, cache_task::INTERACTIVE_BUDGET, move |store| {
            ids.iter()
                .map(|role_id| Ok(json!({"id": role_id, "name": store.role_name(role_id)?})))
                .collect::<Result<Vec<_>, _>>()
        })
        .await
        .map_err(|error| member_cache_error(error, "role_name_read", historical.clone()))?;
        let observed_at = discord_store::sqlite::now_iso();
        let (account, guild, at) = (me_id.clone(), params.guild_id.clone(), observed_at.clone());
        cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            store.save_member_observation(&account, &guild, &role_ids, &at)
        })
        .await
        .map_err(|error| member_cache_error(error, "observation_write", historical))?;
        Ok(json!({
            "member": {
                "user_id": user_id,
                "guild_id": params.guild_id,
                "nick": nick,
                "roles": roles,
                "role_membership_status": "observed",
                "role_membership_reason": null,
                "observed_at": observed_at,
                "joined_at": joined_at,
            }
        }))
    }

    async fn get_message_events(&self, params: MessageEventsParams) -> Result<Value, RpcError> {
        let req = DiscordRequest::GetMessageEvents {
            channel_id: params.channel_id.clone(),
            message_id: params.message_id.clone(),
        };
        match self.client.execute_for(&req).await {
            Ok(value) => {
                let events = value.as_array().cloned().unwrap_or_else(|| {
                    value
                        .get("events")
                        .and_then(|e| e.as_array())
                        .cloned()
                        .unwrap_or_default()
                });
                Ok(json!({"events": events, "fetched_at": discord_store::sqlite::now_iso()}))
            }
            Err(api) => {
                if api.http_status == Some(404) {
                    Ok(json!({"events": [], "note": "no scheduled events linked"}))
                } else {
                    Err(rpc_error_from_api(api, None))
                }
            }
        }
    }

    async fn get_attachment(&self, params: MessageParams) -> Result<Value, RpcError> {
        self.ensure_target_execution(&params.channel_id).await?;
        let message = DiscordMessageLookup::new(Arc::clone(&self.client))
            .lookup(&params.channel_id, &params.message_id)
            .await
            .map_err(lookup_error)?
            .message;
        self.cache_message(&message).await;
        let attachments: Vec<AttachmentView> = message
            .attachments
            .iter()
            .map(AttachmentView::from)
            .collect();
        let snapshot_attachments: Vec<AttachmentView> = message
            .message_snapshots
            .iter()
            .map(MessageSnapshotView::from)
            .flat_map(|s| s.attachments)
            .collect();
        Ok(json!({
            "attachments": attachments,
            "snapshot_attachments": snapshot_attachments,
        }))
    }
}

/// What `gateway_session.holds` means, reported beside it.
pub(crate) const HOLDS_ABOUT: &str = "Holds are records only an operator clears (discord-reader-daemon gateway-holds clear). While one is on record no Gateway IDENTIFY is sent, with any token; a required action also pauses background rounds. A hold does not say whether the current token works over REST: see credential.";

/// Numeric ordering key for a Discord snowflake (falling back to 0).
fn snowflake_key(id: &str) -> u64 {
    id.parse::<u64>().unwrap_or(0)
}

#[cfg(test)]
mod contention_tests;
#[cfg(test)]
mod credential_tests;
#[cfg(test)]
mod fallback_tests;
#[cfg(test)]
mod gateway_switch_tests;
#[cfg(test)]
mod inbox_deadline_tests;
#[cfg(test)]
mod persistent_session_tests;
#[cfg(test)]
mod request_budget_tests;
#[cfg(test)]
mod request_shape_tests;

#[cfg(test)]
pub(crate) mod tests {
    #[tokio::test]
    async fn recent_mentions_requires_cached_identity_without_discord_requests() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        let params = serde_json::from_value(json!({"since_message_id":"1"})).unwrap();
        let error = api.list_recent_mentions(params).await.unwrap_err();
        assert_eq!(
            error.data.unwrap()["error"]["code"],
            "IDENTITY_NOT_INITIALIZED"
        );
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn recent_mentions_rpc_returns_compact_empty_cache_without_network() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let response = crate::rpc::dispatch(
            &api,
            crate::rpc::RpcRequest {
                id: Some(1),
                method: "list_recent_mentions".into(),
                params: json!({"since_message_id":"1"}),
            },
        )
        .await
        .unwrap();
        assert!(response.error.is_none());
        let value = response.result.unwrap();
        assert_eq!(value["mentions"], json!([]));
        assert_eq!(value["complete"], false);
        assert!(serde_json::to_vec(&value).unwrap().len() <= 12 * 1024);
        assert!(mock.requests.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn unknown_channel_scope_cannot_bypass_persisted_excluded_guild() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        store
            .persist_account_exclusions("7", &["42".into()], &[], "2026-01-01T00:00:00Z")
            .unwrap();
        let error = api
            .get_message_raw(MessageParams {
                channel_id: "200".into(),
                message_id: "300".into(),
            })
            .await
            .unwrap_err();
        assert!(error.message.contains("ACQUISITION_SCOPE_UNKNOWN"));
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn persisted_approval_gap_blocks_alternate_body_routes() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        store
            .record_account_gap(&discord_store::sqlite::account::AccountGapOutcome {
                account_user_id: "7",
                channel_id: "200",
                layer: "orchestration_approval",
                status: "denied",
                reason: "caller_reported_rejection",
                observed_at: "2026-01-01T00:00:00Z",
                evidence: &json!({"source":"caller_reported"}),
            })
            .unwrap();
        assert!(api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 10
            })
            .await
            .is_err());
        assert!(api
            .get_message(MessageParams {
                channel_id: "200".into(),
                message_id: "300".into()
            })
            .await
            .is_err());
        for operation in ["raw", "attachment"] {
            let params = MessageParams {
                channel_id: "200".into(),
                message_id: "300".into(),
            };
            let result = if operation == "raw" {
                api.get_message_raw(params).await
            } else {
                api.get_attachment(params).await
            };
            assert!(result.is_err());
        }
        let search: SearchParams =
            serde_json::from_value(json!({"query":"fixture","channel_id":"200"})).unwrap();
        assert!(api.search_server_side(search).await.is_err());
        let started = api
            .start_sync(SyncStartParams {
                channel_ids: Some(vec!["200".into()]),
                ..Default::default()
            })
            .await
            .unwrap();
        let progress = api
            .get_sync_progress(SyncProgressParams {
                job_id: started["job_id"].as_str().unwrap().into(),
            })
            .await
            .unwrap();
        assert_eq!(progress["progress"]["channels_withheld"], 1);
        assert!(mock.requests.lock().unwrap().is_empty());
        assert!(store.channel_sync("200").unwrap().is_none());
    }
    #[tokio::test]
    async fn settled_account_job_is_reported_and_not_cancellable_before_its_durable_record() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        crate::account_sync::create_account_job(&store, "acct", "9").unwrap();
        let mut job = api.account_jobs.start("acct");
        async fn progress(api: &DaemonApi) -> Value {
            let params = SyncProgressParams {
                job_id: "acct".into(),
            };
            api.get_sync_progress(params).await.unwrap()["progress"].clone()
        }
        let running = progress(&api).await;
        assert_eq!(running["status"], "pending", "{running}");
        job.settle(json!({"job_id":"acct","status":"paused","error":{"code":"CACHE_BUSY"}}));
        let settled = progress(&api).await;
        assert_eq!(settled["status"], "paused", "{settled}");
        assert_eq!(settled["error"]["code"], "CACHE_BUSY", "{settled}");
        assert_eq!(settled["durable_record"], "pending", "{settled}");
        let cancel = api
            .cancel_sync(SyncProgressParams {
                job_id: "acct".into(),
            })
            .await
            .unwrap();
        assert_eq!(cancel["cancel_requested"], false, "{cancel}");
        assert_eq!(cancel["status"], "paused", "{cancel}");
        assert_eq!(cancel["reason"], "job_already_finished", "{cancel}");
        let durable = store.account_job("acct").unwrap().unwrap();
        assert!(!durable.cancel_requested);
        let mut recorded = durable;
        recorded.status = "paused".into();
        recorded.progress = json!({"status":"paused","synced":3});
        store.save_account_job(&recorded).unwrap();
        let durable_view = progress(&api).await;
        assert_eq!(durable_view["synced"], 3, "{durable_view}");
        assert!(
            durable_view.get("durable_record").is_none(),
            "{durable_view}"
        );
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sync_preview_and_invalid_or_insufficient_budget_do_not_touch_network_or_jobs() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        let preview = api
            .start_account_sync(AccountSyncParams {
                dry_run: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(preview["network_requests"], 0);
        assert!(preview["job_id"].is_null());
        for params in [
            AccountSyncParams {
                channel_ids: Some(vec![]),
                ..Default::default()
            },
            AccountSyncParams {
                max_discovery_http_requests: Some(0),
                ..Default::default()
            },
        ] {
            assert!(api.start_account_sync(params).await.is_err());
        }
        assert!(api.account_jobs.is_empty());
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn caller_budgets_above_the_daemon_ceilings_are_lowered_and_reported() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let preview = api
            .start_account_sync(AccountSyncParams {
                dry_run: Some(true),
                max_targets: Some(500),
                max_discovery_http_requests: Some(5000),
                ..Default::default()
            })
            .await
            .unwrap();
        let budgets = &preview["budgets"];
        assert_eq!(budgets["max_targets"], 25, "{preview}");
        assert_eq!(budgets["max_discovery_http_requests"], 100, "{preview}");
        assert_eq!(
            budgets["clamped"],
            json!([
                {"budget":"max_targets","requested":500,"effective":25},
                {"budget":"max_discovery_http_requests","requested":5000,"effective":100}
            ])
        );
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn concurrent_identity_reads_send_one_request() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"{"id":"7","username":"alice"}"#.into(),
        )]))
        .await;
        let (api, _) = api_for(&mock.base);
        let (first, second) = tokio::join!(api.get_me(), api.get_me());
        assert_eq!(first.unwrap()["me"]["id"], "7");
        assert_eq!(second.unwrap()["me"]["id"], "7");
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
    }

    /// Answers the account's identity, one guild with one channel, one DM,
    /// and empty message pages.
    fn scheduled_discord() -> Route {
        Arc::new(|line: String| {
            let path = line
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .to_owned();
            Box::pin(async move {
                let body = if path.ends_with("/users/@me") {
                    r#"{"id":"7","username":"alice"}"#
                } else if path.contains("/users/@me/guilds") {
                    r#"[{"id":"10","name":"g"}]"#
                } else if path.ends_with("/users/@me/channels") {
                    r#"[{"id":"300","type":1,"recipients":[{"id":"8","username":"bob"}]}]"#
                } else if path.ends_with("/guilds/10/channels") {
                    r#"[{"id":"100","guild_id":"10","name":"general","type":0}]"#
                } else if path.contains("/messages") {
                    "[]"
                } else {
                    return (404, r#"{"message":"not mocked"}"#.to_string());
                };
                (200, body.to_string())
            })
        })
    }

    async fn finished_account_sync(api: &DaemonApi) -> Value {
        settled_account_sync(
            api,
            AccountSyncParams {
                max_duration_seconds: Some(600),
                refresh_inventory: true,
                ..Default::default()
            },
        )
        .await
    }

    /// Start a job with `params` and return its progress once it settles.
    async fn settled_account_sync(api: &DaemonApi, params: AccountSyncParams) -> Value {
        let started = api.start_account_sync(params).await.unwrap();
        let id = started["job_id"].as_str().unwrap().to_owned();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let progress = api
                    .get_sync_progress(SyncProgressParams { job_id: id.clone() })
                    .await
                    .unwrap();
                // The next start needs the job's permit, released after the
                // terminal status is visible (§12).
                if matches!(
                    progress["progress"]["status"].as_str(),
                    Some("finished" | "partial" | "failed" | "paused")
                ) && api.account_sync_lock.try_lock().is_ok()
                {
                    break progress;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_scheduled_run_on_a_fresh_inventory_reads_only_messages() {
        let mock = spawn_routed_mock(scheduled_discord()).await;
        let (api, _) = api_for(&mock.base);
        let paths = |mock: &MockServer| -> Vec<String> {
            std::mem::take(&mut *mock.requests.lock().unwrap())
                .iter()
                .map(|line| {
                    line.split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_owned()
                })
                .collect()
        };

        // The first run of the process reads the inventory and the identity once.
        api.get_capabilities().await.unwrap();
        let first = finished_account_sync(&api).await;
        assert_eq!(first["progress"]["status"], "finished", "{first}");
        let warmup = paths(&mock);
        assert_eq!(
            warmup
                .iter()
                .filter(|path| path.ends_with("/users/@me"))
                .count(),
            1,
            "{warmup:?}"
        );
        assert!(warmup.iter().any(|path| path.contains("/users/@me/guilds")));

        api.get_capabilities().await.unwrap();
        let second = finished_account_sync(&api).await;
        assert!(
            second["progress"]["inventory_refresh_skipped"].is_object(),
            "{second}"
        );
        for _ in 0..2 {
            let dms = api.list_dms().await.unwrap();
            assert_eq!(dms["source"], "cache", "{dms}");
            assert_eq!(dms["dms"][0]["channel_id"], "300");
        }
        api.get_me().await.unwrap();
        let scheduled = paths(&mock);
        assert!(
            scheduled.iter().all(|path| path.contains("/messages")),
            "{scheduled:?}"
        );
        assert!(scheduled.len() <= 10, "{scheduled:?}");
    }

    #[tokio::test]
    async fn a_round_reads_the_mentions_inbox_first_and_the_mention_tools_report_it() {
        let scheduled = scheduled_discord();
        let mock = spawn_routed_mock(Arc::new(move |line: String| {
            if line.contains("/users/@me/mentions") {
                return Box::pin(async {
                    (
                        200,
                        r#"[{"id":"5000","channel_id":"100","guild_id":"10","author":{"id":"8","username":"bob"},"content":"<@7> hi","timestamp":"2026-12-13T00:00:00.000000+00:00","mentions":[{"id":"7","username":"alice"}]}]"#
                            .to_string(),
                    )
                });
            }
            scheduled(line)
        }))
        .await;
        let (api, store) = api_for(&mock.base);
        let api = api.with_traffic_policy(crate::TrafficPolicy {
            mentions_inbox: crate::MentionsInbox::On,
            ..crate::TrafficPolicy::default()
        });
        api.get_capabilities().await.unwrap();
        let first = finished_account_sync(&api).await;
        assert_eq!(
            first["progress"]["mentions_inbox"]["status"], "done",
            "{first}"
        );
        assert_eq!(first["progress"]["mentions_inbox"]["stored"], 1, "{first}");
        let requests: Vec<String> = std::mem::take(&mut *mock.requests.lock().unwrap());
        let mentions: Vec<&String> = requests
            .iter()
            .filter(|line| line.contains("/users/@me/mentions"))
            .collect();
        assert_eq!(mentions.len(), 1, "{requests:?}");
        assert!(
            mentions[0].contains(
                "/users/@me/mentions?limit=25&roles=true&everyone=true&feature=notifications-inbox "
            ),
            "{mentions:?}"
        );
        let first_page = requests
            .iter()
            .position(|line| line.contains("/messages"))
            .unwrap();
        let inbox = requests
            .iter()
            .position(|line| line.contains("/users/@me/mentions"))
            .unwrap();
        assert!(inbox < first_page, "{requests:?}");
        assert!(store.get_message("5000").unwrap().is_some());

        let recent = api
            .list_recent_mentions(serde_json::from_value(json!({"since_message_id":"1"})).unwrap())
            .await
            .unwrap();
        assert_eq!(recent["mentions"][0]["id"], "5000", "{recent}");
        assert_eq!(recent["mentions_inbox"]["newest_mention_id"], "5000");
        assert_eq!(recent["mentions_inbox"]["enabled"], true);
        let listed = api.list_mentions(InboxFilter::default()).await.unwrap();
        assert_eq!(listed["mentions_inbox"]["newest_mention_id"], "5000");

        let second = finished_account_sync(&api).await;
        assert_eq!(
            second["progress"]["mentions_inbox"]["status"], "skipped",
            "{second}"
        );
        assert!(!mock
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("/users/@me/mentions")));
    }

    #[tokio::test]
    async fn a_mention_in_a_thread_nobody_follows_is_read_in_the_same_round() {
        let scheduled = scheduled_discord();
        let mock = spawn_routed_mock(Arc::new(move |line: String| {
            if line.contains("/users/@me/mentions") {
                return Box::pin(async {
                    (
                        200,
                        r#"[{"id":"5000","channel_id":"700","guild_id":"10","author":{"id":"8","username":"bob"},"content":"<@7> hi","timestamp":"2026-12-13T00:00:00.000000+00:00","mentions":[{"id":"7","username":"alice"}]}]"#
                            .to_string(),
                    )
                });
            }
            if line.contains("/channels/700 ") {
                return Box::pin(async {
                    (
                        200,
                        r#"{"id":"700","type":11,"guild_id":"10","parent_id":"100","name":"t"}"#
                            .to_string(),
                    )
                });
            }
            scheduled(line)
        }))
        .await;
        let (api, store) = api_for(&mock.base);
        let api = inbox_on(api);
        // Ten text channels never read, and threads nobody follows, never read.
        let channels: Vec<Channel> = (100..110)
            .map(|id| Channel {
                id: id.to_string(),
                guild_id: Some("10".into()),
                kind: 0,
                last_message_id: Some("4000".into()),
                ..Default::default()
            })
            .chain((800..810).map(|id| Channel {
                id: id.to_string(),
                guild_id: Some("10".into()),
                parent_id: Some("100".into()),
                kind: 11,
                last_message_id: Some("4500".into()),
                ..Default::default()
            }))
            .collect();
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .begin_account_inventory("7", "g", "2026-12-01T00:00:00Z")
            .unwrap();
        store
            .observe_account_targets("7", "g", &channels, "2026-12-01T00:00:00Z")
            .unwrap();
        api.get_capabilities().await.unwrap();
        let report = settled_account_sync(
            &api,
            AccountSyncParams {
                max_duration_seconds: Some(600),
                max_targets: Some(2),
                ..Default::default()
            },
        )
        .await;
        let progress = &report["progress"];
        assert_eq!(
            progress["mentions_inbox"]["channels_enrolled"], 1,
            "{report}"
        );
        assert_eq!(progress["attempted"], 2, "{report}");
        assert_eq!(progress["candidate_targets"], 21, "{report}");
        assert_eq!(
            progress["candidate_targets_outside_fair_lane"], 11,
            "{report}"
        );
        let requests: Vec<String> = std::mem::take(&mut *mock.requests.lock().unwrap());
        let pages: Vec<&String> = requests
            .iter()
            .filter(|line| line.contains("/messages"))
            .collect();
        assert_eq!(pages.len(), 2, "{requests:?}");
        assert!(
            pages
                .iter()
                .any(|line| line.contains("/channels/700/messages")),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn a_mention_is_read_in_the_same_round_ahead_of_competing_unseen_channels() {
        for fair_leads in [false, true] {
            let scheduled = scheduled_discord();
            let mock = spawn_routed_mock(Arc::new(move |line: String| {
                if line.contains("/users/@me/mentions") {
                    return Box::pin(async {
                        (
                            200,
                            r#"[{"id":"5000","channel_id":"700","guild_id":"10","author":{"id":"8","username":"bob"},"content":"<@7> hi","timestamp":"2026-12-13T00:00:00.000000+00:00","mentions":[{"id":"7","username":"alice"}]}]"#
                                .to_string(),
                        )
                    });
                }
                if line.contains("/channels/700 ") {
                    return Box::pin(async {
                        (
                            200,
                            r#"{"id":"700","type":11,"guild_id":"10","parent_id":"100","name":"t"}"#
                                .to_string(),
                        )
                    });
                }
                scheduled(line)
            }))
            .await;
            let (api, store) = api_for(&mock.base);
            let api = inbox_on(api);
            // Ten text channels never read, and five read through 3000 that
            // hold newer messages than the mention: unseen activity that
            // ranked ahead of the mention by its age.
            let quiet = (100..110).map(|id| (id, "4000"));
            let competing = (120..125).map(|id| (id, "6000"));
            let channels: Vec<Channel> = quiet
                .chain(competing)
                .map(|(id, last)| Channel {
                    id: id.to_string(),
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
                .begin_account_inventory("7", "g", "2026-12-01T00:00:00Z")
                .unwrap();
            store
                .observe_account_targets("7", "g", &channels, "2026-12-01T00:00:00Z")
                .unwrap();
            for id in 120..125 {
                store
                    .record_coverage(
                        &id.to_string(),
                        "2000",
                        "3000",
                        "2026-12-01T00:00:00Z",
                        false,
                    )
                    .unwrap();
            }
            if fair_leads {
                store
                    .record_account_attempt("7", "109", "2026-12-01T00:00:00Z")
                    .unwrap();
            }
            api.get_capabilities().await.unwrap();
            let report = settled_account_sync(
                &api,
                AccountSyncParams {
                    max_duration_seconds: Some(600),
                    max_targets: Some(4),
                    ..Default::default()
                },
            )
            .await;
            assert_eq!(report["progress"]["attempted"], 4, "{report}");
            let requests: Vec<String> = std::mem::take(&mut *mock.requests.lock().unwrap());
            let pages: Vec<&String> = requests
                .iter()
                .filter(|line| line.contains("/messages"))
                .collect();
            assert_eq!(pages.len(), 4, "{requests:?}");
            assert!(
                pages
                    .iter()
                    .any(|line| line.contains("/channels/700/messages")),
                "fair leads: {fair_leads}: {requests:?}"
            );
        }
    }

    /// [`scheduled_discord`] with a mentions inbox that answers an empty
    /// page after `delay`.
    fn scheduled_discord_with_inbox(delay: std::time::Duration) -> Route {
        let scheduled = scheduled_discord();
        Arc::new(move |line: String| {
            if line.contains("/users/@me/mentions") {
                return Box::pin(async move {
                    tokio::time::sleep(delay).await;
                    (200, "[]".to_string())
                });
            }
            scheduled(line)
        })
    }

    fn inbox_on(api: DaemonApi) -> DaemonApi {
        api.with_traffic_policy(crate::TrafficPolicy {
            mentions_inbox: crate::MentionsInbox::On,
            ..crate::TrafficPolicy::default()
        })
    }

    #[tokio::test]
    async fn a_scoped_round_leaves_the_mentions_inbox_alone() {
        let mock = spawn_routed_mock(scheduled_discord_with_inbox(Duration::ZERO)).await;
        let (api, _) = api_for(&mock.base);
        let api = inbox_on(api);
        api.get_capabilities().await.unwrap();
        let scoped = settled_account_sync(
            &api,
            AccountSyncParams {
                max_duration_seconds: Some(600),
                guild_ids: Some(vec!["10".into()]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(
            scoped["progress"]["mentions_inbox"],
            Value::Null,
            "{scoped}"
        );
        assert!(!mock
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("/users/@me/mentions")));
    }

    #[tokio::test]
    async fn the_mentions_inbox_poll_stops_at_the_jobs_deadline() {
        let mock = spawn_routed_mock(scheduled_discord_with_inbox(Duration::from_secs(5))).await;
        let (api, _) = api_for(&mock.base);
        let api = inbox_on(api);
        api.get_capabilities().await.unwrap();
        let started = std::time::Instant::now();
        let job = settled_account_sync(
            &api,
            AccountSyncParams {
                max_duration_seconds: Some(1),
                refresh_inventory: true,
                ..Default::default()
            },
        )
        .await;
        // The inbox answers after 5 s; the job pauses at its 1 s deadline,
        // as it does wherever the deadline finds it.
        assert!(started.elapsed() < Duration::from_secs(4));
        assert_eq!(job["progress"]["status"], "paused", "{job}");
        assert!(mock
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("/users/@me/mentions")));
    }

    #[tokio::test]
    async fn the_account_identity_is_read_from_discord_once_per_process() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"{"id":"7","username":"alice"}"#.into(),
        )]))
        .await;
        let (api, _) = api_for(&mock.base);
        assert_eq!(api.get_me().await.unwrap()["me"]["id"], "7");
        assert_eq!(
            api.get_capabilities().await.unwrap()["authenticated_user_id"],
            "7"
        );
        for _ in 0..2 {
            assert_eq!(api.get_me().await.unwrap()["me"]["username"], "alice");
        }
        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(requests[0].contains("/users/@me "), "{requests:?}");
    }

    #[tokio::test]
    async fn a_fresh_own_membership_is_answered_from_the_cache_and_a_stale_one_from_discord() {
        let mock = spawn_mock(VecDeque::from([
            (
                200,
                r#"{"user":{"id":"7"},"nick":"n","roles":["556"],"joined_at":"2026-01-01T00:00:00Z"}"#
                    .into(),
            ),
            (
                200,
                r#"{"user":{"id":"7"},"nick":"live","roles":["558"],"joined_at":"2026-01-01T00:00:00Z"}"#
                    .into(),
            ),
        ]))
        .await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let now = discord_store::sqlite::now_iso();
        store
            .save_member_observation("7", "42", &["555".into()], &now)
            .unwrap();
        let params = || MemberParams {
            guild_id: "42".into(),
            user_id: None,
        };
        let cached = api.get_member(params()).await.unwrap();
        assert_eq!(cached["source"], "cache", "{cached}");
        assert_eq!(cached["member"]["roles"], json!([{"id":"555","name":null}]));
        assert_eq!(cached["member"]["observed_at"], now.as_str());
        assert_eq!(cached["member"]["nick"], Value::Null);
        assert_eq!(
            cached["member"]["unretained_fields"],
            json!(["nick", "joined_at"])
        );
        assert!(mock.requests.lock().unwrap().is_empty());

        store
            .save_member_observation("8", "43", &["557".into()], &now)
            .unwrap();
        let other_guild = api
            .get_member(MemberParams {
                guild_id: "43".into(),
                user_id: None,
            })
            .await
            .unwrap();
        assert_eq!(other_guild["member"]["nick"], "n", "{other_guild}");
        assert_eq!(mock.requests.lock().unwrap().len(), 1);

        // The same retained observation is stale under a zero interval.
        let api = api_with_store(&mock.base, Arc::clone(&store)).with_traffic_policy(
            crate::TrafficPolicy {
                inventory_refresh_interval: Duration::ZERO,
                ..crate::TrafficPolicy::default()
            },
        );
        *api.me_id.lock().unwrap() = Some("7".into());
        let live = api.get_member(params()).await.unwrap();
        assert_eq!(live["member"]["nick"], "live", "{live}");
        assert!(
            live.get("source").is_none_or(|source| source != "cache"),
            "{live}"
        );
        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert!(
            requests[1].contains("/users/@me/guilds/42/member"),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn known_channel_metadata_is_never_fetched_again() {
        let thread_page = r#"[{"id":"10","channel_id":"300","author":{"id":"7","username":"alice"},"content":"hi","timestamp":"2026-10-05T00:00:00.000000+00:00"}]"#;
        let search = r#"{"threads":[],"has_more":false}"#;
        let mock = spawn_mock(VecDeque::from([
            (200, thread_page.to_string()),
            (200, search.to_string()),
        ]))
        .await;
        let (api, store) = api_for(&mock.base);
        for channel in [
            Channel {
                id: "200".into(),
                guild_id: Some("42".into()),
                kind: 0,
                ..Channel::default()
            },
            Channel {
                id: "300".into(),
                guild_id: Some("42".into()),
                parent_id: Some("200".into()),
                kind: 11,
                ..Channel::default()
            },
        ] {
            store.upsert_channel(&channel).unwrap();
        }
        let thread = api
            .read_thread(ThreadParams {
                thread_id: "300".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert_eq!(thread["thread"]["id"], "300");
        assert_eq!(thread["messages"][0]["id"], "10");
        let listed = api
            .list_threads(ThreadsParams {
                channel_id: Some("200".into()),
                filter: Some("archived".into()),
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(listed["threads"], json!([]));
        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert!(
            requests[0].contains("/channels/300/messages"),
            "{requests:?}"
        );
        assert!(
            requests[1].contains("/channels/200/threads/search"),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn member_with_cached_null_role_name_keeps_observed_role_ids() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"{"user":{"id":"7"},"roles":["555"]}"#.into(),
        )]))
        .await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        store
            .upsert_role(
                Some("42"),
                &discord_api::types::Role {
                    id: "555".into(),
                    name: None,
                    color: None,
                    position: None,
                },
            )
            .unwrap();
        let member = api
            .get_member(MemberParams {
                guild_id: "42".into(),
                user_id: None,
            })
            .await
            .unwrap();
        assert_eq!(member["member"]["role_membership_status"], "observed");
        assert_eq!(member["member"]["roles"], json!([{"id":"555","name":null}]));
        assert_eq!(
            store
                .member_observation("7", "42")
                .unwrap()
                .unwrap()
                .role_ids,
            vec!["555"]
        );
    }

    #[tokio::test]
    async fn empty_body_success_and_member_cache_failures_remain_distinct() {
        let mock = spawn_mock(VecDeque::from([(200, "[]".into())])).await;
        let (api, store) = api_for(&mock.base);
        api.recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 10,
        })
        .await
        .unwrap();
        let state = store.channel_sync("200").unwrap().unwrap();
        assert!(state.body_last_success_at.is_some());
        assert!(state.last_synced_message_id.is_none());
        assert_eq!(
            store.sync_status_summary(None, Some("200")).unwrap().synced,
            1
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("member.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        store
            .save_member_observation("7", "42", &["555".into()], "2026-01-01T00:00:00Z")
            .unwrap();
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("INSERT INTO roles(id,guild_id,name) VALUES('555','42',X'00')")
            .unwrap();
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"{"user":{"id":"7"},"roles":["555"]}"#.into(),
        )]))
        .await;
        let (base, _) = api_for(&mock.base);
        let api = DaemonApi::new(
            base.client,
            Arc::clone(&store),
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            test_ledger(&store),
        );
        *api.me_id.lock().unwrap() = Some("7".into());
        let error = api
            .get_member(MemberParams {
                guild_id: "42".into(),
                user_id: None,
            })
            .await
            .unwrap_err();
        let data = error.data.unwrap();
        assert_eq!(error.code, -32004);
        assert_eq!(data["error"]["code"], "CACHE_SQLITE_ERROR");
        assert_eq!(data["error"]["cache_stage"], "role_name_read");
        assert_eq!(data["error"]["last_observed"]["role_ids"], json!(["555"]));
        assert_eq!(data["error"]["role_membership_status"], "unknown");
        assert_eq!(data["error"]["retryable"], false);
    }
    #[tokio::test]
    async fn known_empty_body_without_cursor_remains_successful_when_caller_withholds_next_read() {
        let mock = spawn_mock(VecDeque::from([(200, "[]".into())])).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        store
            .upsert_channel(
                &serde_json::from_value(json!({"id":"200","guild_id":"42","type":0})).unwrap(),
            )
            .unwrap();
        api.recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 10,
        })
        .await
        .unwrap();
        let before = store.channel_sync("200").unwrap().unwrap();
        store
            .record_account_gap(&discord_store::sqlite::account::AccountGapOutcome {
                account_user_id: "7",
                channel_id: "200",
                layer: "orchestration_approval",
                status: "denied",
                reason: "caller_reported_rejection",
                observed_at: "2026-01-01T00:00:00Z",
                evidence: &json!({"source":"caller_reported"}),
            })
            .unwrap();
        let error = api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 10,
            })
            .await
            .unwrap_err();
        let data = error.data.unwrap();
        assert!(data["error"]["http_status"].is_null());
        assert!(data["error"]["discord_code"].is_null());
        let after = store.channel_sync("200").unwrap().unwrap();
        assert_eq!(after.body_last_success_at, before.body_last_success_at);
        assert!(after.last_synced_message_id.is_none());
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn member_observation_read_and_write_failures_preserve_storage_classification() {
        for stage in ["observation_read", "observation_write"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("member.sqlite3");
            let store = Arc::new(Store::open(&path).unwrap());
            store
                .save_member_observation("7", "42", &["555".into()], "2026-01-01T00:00:00Z")
                .unwrap();
            let conn = rusqlite::Connection::open(&path).unwrap();
            if stage == "observation_read" {
                conn.execute_batch("DROP TABLE member_observations")
                    .unwrap();
            } else {
                conn.execute_batch("CREATE TRIGGER refuse_member_observation BEFORE INSERT ON member_observations BEGIN SELECT RAISE(ABORT,'fixture write failure'); END").unwrap();
            }
            let mock = spawn_mock(VecDeque::from([(
                200,
                r#"{"user":{"id":"7"},"roles":["555"]}"#.into(),
            )]))
            .await;
            let (base, _) = api_for(&mock.base);
            let api = DaemonApi::new(
                base.client,
                Arc::clone(&store),
                crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
                test_ledger(&store),
            );
            *api.me_id.lock().unwrap() = Some("7".into());
            let error = api
                .get_member(MemberParams {
                    guild_id: "42".into(),
                    user_id: None,
                })
                .await
                .unwrap_err();
            let data = error.data.unwrap();
            assert_eq!(error.code, -32004);
            assert_eq!(
                data["error"]["code"],
                if stage == "observation_read" {
                    "CACHE_SCHEMA_MISMATCH"
                } else {
                    "CACHE_SQLITE_ERROR"
                }
            );
            assert_eq!(data["error"]["cache_stage"], stage);
            assert_eq!(data["error"]["role_membership_status"], "unknown");
            assert_eq!(data["error"]["retryable"], false);
            assert!(data["error"]["http_status"].is_null());
            if stage == "observation_read" {
                assert!(mock.requests.lock().unwrap().is_empty());
            } else {
                assert_eq!(data["error"]["last_observed"]["role_ids"], json!(["555"]));
            }
        }
    }

    #[tokio::test]
    async fn pinned_read_state_continuation_keeps_old_membership_and_observation() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let at = discord_store::sqlite::now_iso();
        let old=serde_json::from_value(json!({"account_user_id":"7","observed_at":at,"version":"1","partial":false,"inventory_complete":false,"channels":[],"read_states":[{"channel_id":"200","discord_mention_count":0,"last_read_message_id":"100","observed_at":at,"availability":"available","version":"1"},{"channel_id":"201","discord_mention_count":2,"observed_at":at,"availability":"partial","reason":"last_read_position_unobserved","version":"1"}]})).unwrap();
        store.save_account_observation(&old).unwrap();
        let first = api
            .get_read_state(ReadStateParams {
                refresh: false,
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        let cursor = first["next_cursor"].as_str().unwrap().to_string();
        let newer=serde_json::from_value(json!({"account_user_id":"7","observed_at":discord_store::sqlite::now_iso(),"version":"2","partial":false,"inventory_complete":false,"channels":[],"read_states":[{"channel_id":"201","discord_mention_count":9,"observed_at":at,"availability":"available","version":"2"},{"channel_id":"202","discord_mention_count":0,"observed_at":at,"availability":"available","version":"2"}]})).unwrap();
        store.save_account_observation(&newer).unwrap();
        let next = api
            .get_read_state(ReadStateParams {
                refresh: false,
                limit: Some(1),
                cursor: Some(cursor),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(next["read_state"][0]["discord_mention_count"], 2);
        assert_eq!(first["as_of"], next["as_of"]);
        assert_eq!(first["snapshot_id"], next["snapshot_id"]);
        assert_eq!(next["channels_total_known"], 2);
        assert_eq!(next["has_more"], false);
        assert!(mock.requests.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn malformed_member_roles_remain_unknown_instead_of_empty() {
        for roles in [
            serde_json::Value::Null,
            serde_json::json!([12]),
            serde_json::json!(["invalid"]),
        ] {
            let mock = spawn_mock(VecDeque::from([(
                200,
                serde_json::json!({"user":{"id":"7"},"roles":roles}).to_string(),
            )]))
            .await;
            let (api, _) = api_for(&mock.base);
            *api.me_id.lock().unwrap() = Some("7".into());
            let result = api
                .get_member(MemberParams {
                    guild_id: "42".into(),
                    user_id: None,
                })
                .await
                .unwrap();
            assert!(result["member"]["roles"].is_null());
            assert_eq!(result["member"]["role_membership_status"], "unknown");
            assert_eq!(
                result["member"]["role_membership_reason"],
                "invalid_member_roles_response"
            );
        }
    }
    use super::*;
    use crate::inbox_scan::InboxWindow;
    use crate::rpc::{BeforeParams, ChannelParams, ContextParams, MessageParams, SearchParams};
    use discord_api::types::Role;
    use discord_api::{DiscordClient, Token, TokenKind};
    use std::collections::HashMap;
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn legacy_sync_rechecks_policy_before_each_body_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (api, store) = api_for(&base);
        let policy_store = Arc::clone(&store);
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
            }
            policy_store
                .persist_account_exclusions(
                    "9",
                    &[],
                    &["20".into()],
                    &discord_store::sqlite::now_iso(),
                )
                .unwrap();
            write
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]")
                .await
                .unwrap();
        });
        let started = api
            .start_sync(SyncStartParams {
                scope: Some("all".into()),
                channel_ids: Some(vec!["10".into(), "20".into()]),
                ..Default::default()
            })
            .await
            .unwrap();
        let report = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let value = api
                    .get_sync_progress(SyncProgressParams {
                        job_id: started["job_id"].as_str().unwrap().into(),
                    })
                    .await
                    .unwrap();
                if !matches!(
                    value["progress"]["status"].as_str(),
                    Some("queued" | "running" | "cancelling")
                ) {
                    break value;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(report["progress"]["channels_done"], 1);
        assert_eq!(
            report["progress"]["channels_failed"][0]["error"]["code"],
            "execution_withheld"
        );
        assert!(store.channel_sync("20").unwrap().is_none());
    }

    #[tokio::test]
    async fn refetch_sync_job_refreshes_legacy_rows_and_reports_remaining() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sync-legacy.sqlite3");
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "CREATE TABLE messages (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL, guild_id TEXT, author_id TEXT, timestamp TEXT NOT NULL, edited_timestamp TEXT, content TEXT NOT NULL);
             CREATE TABLE channels (id TEXT PRIMARY KEY, guild_id TEXT, name TEXT, kind INTEGER NOT NULL, parent_id TEXT, topic TEXT);
             INSERT INTO messages VALUES ('10','200','42','7','2026-10-07T08:30:00Z',NULL,'original'),('20','200','42','7','2026-10-07T08:31:00Z',NULL,'original'),('30','300','99','7','2026-10-07T08:32:00Z',NULL,'other');"
        ).unwrap();
        let mock = spawn_mock(VecDeque::from([(200, r#"[{"id":"20","channel_id":"200","guild_id":"42","author":{"id":"7"},"content":"original","timestamp":"2026-10-07T08:31:00Z","mentions":[{"id":"8"}]}]"#.into())])).await;
        let store = Arc::new(Store::open(&path).unwrap());
        let (base_api, _) = api_for(&mock.base);
        let api = DaemonApi::new(
            base_api.client,
            Arc::clone(&store),
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            test_ledger(&store),
        );
        let started = api
            .start_sync(SyncStartParams {
                scope: Some("refetch".into()),
                guild_id: Some("42".into()),
                channel_ids: None,
                max_messages: Some(1),
                refetch_before: None,
                max_channels: None,
            })
            .await
            .unwrap();
        let progress = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let value = api
                    .get_sync_progress(SyncProgressParams {
                        job_id: started["job_id"].as_str().unwrap().into(),
                    })
                    .await
                    .unwrap();
                if !matches!(
                    value["progress"]["status"].as_str(),
                    Some("queued" | "running" | "cancelling")
                ) {
                    break value["progress"].clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(progress["status"], "paused");
        assert_eq!(progress["channels_total"], 1);
        assert_eq!(progress["attempted"], 1);
        assert_eq!(progress["refetched"], 1);
        assert_eq!(progress["remaining"], 1);
        assert_eq!(progress["next_refetch_before"]["200"], "20");
        assert!(store
            .get_message("20")
            .unwrap()
            .unwrap()
            .known_view()
            .is_some());
        assert!(store
            .get_message("30")
            .unwrap()
            .unwrap()
            .known_view()
            .is_none());
        assert!(store.coverage("200").unwrap().is_empty());
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
        assert!(mock.requests.lock().unwrap()[0].starts_with("GET /channels/200/messages?"));
    }

    #[tokio::test]
    async fn sync_rejects_unknown_scope_and_invalid_budget_before_starting() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        assert!(api
            .start_sync(SyncStartParams {
                scope: Some("unknown".into()),
                ..Default::default()
            })
            .await
            .is_err());
        assert!(api
            .start_sync(SyncStartParams {
                scope: Some("refetch".into()),
                max_messages: Some(0),
                ..Default::default()
            })
            .await
            .is_err());
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn refetch_sync_rejects_invalid_or_out_of_scope_boundaries() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        assert!(api
            .start_sync(SyncStartParams {
                scope: Some("refetch".into()),
                refetch_before: Some(HashMap::from([("200".into(), "invalid".into())])),
                ..Default::default()
            })
            .await
            .is_err());
        assert!(api
            .start_sync(SyncStartParams {
                scope: Some("all".into()),
                refetch_before: Some(HashMap::new()),
                ..Default::default()
            })
            .await
            .is_err());
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn recent_sync_reports_malformed_payload_as_failure() {
        let mock = spawn_mock(VecDeque::from([(200, "{}".into())])).await;
        let (api, _) = api_for(&mock.base);
        let started = api
            .start_sync(SyncStartParams {
                channel_ids: Some(vec!["200".into()]),
                ..Default::default()
            })
            .await
            .unwrap();
        let progress = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let value = api
                    .get_sync_progress(SyncProgressParams {
                        job_id: started["job_id"].as_str().unwrap().into(),
                    })
                    .await
                    .unwrap();
                if !matches!(
                    value["progress"]["status"].as_str(),
                    Some("queued" | "running" | "cancelling")
                ) {
                    break value["progress"].clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(progress["status"], "done_with_gaps");
        assert_eq!(progress["channels_done"], 0);
        assert_eq!(
            progress["channels_failed"][0]["error"]["code"],
            "INVALID_PAYLOAD"
        );
    }

    async fn wait_for_terminal_sync(api: &DaemonApi, job_id: &str) -> Value {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let value = api
                    .get_sync_progress(SyncProgressParams {
                        job_id: job_id.into(),
                    })
                    .await
                    .unwrap();
                if !matches!(
                    value["progress"]["status"].as_str(),
                    Some("queued" | "running" | "cancelling")
                ) {
                    break value["progress"].clone();
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }

    /// Accepts requests and records their request line but never answers.
    async fn spawn_unresponsive_mock() -> MockServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let mut lines = BufReader::new(stream).lines();
                    if let Ok(Some(line)) = lines.next_line().await {
                        recorded.lock().unwrap().push(line);
                    }
                    std::future::pending::<()>().await;
                    drop(lines);
                });
            }
        });
        MockServer { base, requests }
    }

    #[tokio::test]
    async fn cancel_sync_stops_scoped_job_during_slow_request_and_rejects_concurrent_start() {
        let mock = spawn_unresponsive_mock().await;
        let (api, store) = api_for(&mock.base);
        let started = api
            .start_sync(SyncStartParams {
                channel_ids: Some(vec!["10".into(), "20".into()]),
                ..Default::default()
            })
            .await
            .unwrap();
        let job_id = started["job_id"].as_str().unwrap().to_owned();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while mock.requests.lock().unwrap().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let busy = api
            .start_sync(SyncStartParams {
                channel_ids: Some(vec!["30".into()]),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .data
            .unwrap();
        assert_eq!(busy["error"]["code"], "SYNC_JOB_RUNNING");
        assert_eq!(busy["error"]["retryable"], true);
        assert_eq!(busy["error"]["running_job_id"], job_id);
        let cancel = api
            .cancel_sync(SyncProgressParams {
                job_id: job_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(cancel["cancel_requested"], true);
        let progress = wait_for_terminal_sync(&api, &job_id).await;
        assert_eq!(progress["status"], "cancelled");
        assert_eq!(progress["cancel_requested"], true);
        assert_eq!(progress["channels_total"], 2);
        assert_eq!(progress["channels_done"], 0);
        assert!(!progress["finished_at"].is_null());
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
        assert!(store.channel_sync("10").unwrap().is_none());
        let repeated = api
            .cancel_sync(SyncProgressParams {
                job_id: job_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(repeated["cancel_requested"], false);
        assert_eq!(repeated["status"], "cancelled");
        assert!(api
            .start_sync(SyncStartParams {
                channel_ids: Some(vec!["30".into()]),
                ..Default::default()
            })
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn mentions_scope_selects_only_recent_inbox_channels() {
        let mock = spawn_mock(VecDeque::from([(200, "[]".into())])).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let recent = crate::scoped_sync::snowflake_at(Utc::now() - chrono::Duration::hours(1));
        for (offset, channel, mentioned) in [(1, "300", "7"), (2, "301", "6"), (3, "302", "6")] {
            store
                .insert_message(
                    &serde_json::from_value(json!({
                        "id": (recent + offset).to_string(), "channel_id": channel,
                        "guild_id": "42", "author": {"id": "8"}, "content": "x",
                        "timestamp": "2026-11-28T00:00:00Z", "mentions": [{"id": mentioned}]
                    }))
                    .unwrap(),
                )
                .unwrap();
        }
        let started = api
            .start_sync(SyncStartParams {
                scope: Some("mentions".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(started["channels_total"], 1);
        assert_eq!(started["channels_truncated"], false);
        let progress = wait_for_terminal_sync(&api, started["job_id"].as_str().unwrap()).await;
        assert_eq!(progress["status"], "done");
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].starts_with("GET /channels/300/messages"));
    }

    #[tokio::test]
    async fn max_channels_truncation_is_reported_and_bounds_requests() {
        let mock = spawn_mock(VecDeque::from([(200, "[]".into()), (200, "[]".into())])).await;
        let (api, store) = api_for(&mock.base);
        for (id, last) in [("1", "10"), ("2", "30"), ("3", "20")] {
            store
                .upsert_channel(&Channel {
                    id: id.into(),
                    guild_id: Some("42".into()),
                    last_message_id: Some(last.into()),
                    ..Channel::default()
                })
                .unwrap();
        }
        let started = api
            .start_sync(SyncStartParams {
                scope: Some("all".into()),
                max_channels: Some(2),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(started["channels_total"], 2);
        assert_eq!(started["channels_truncated"], true);
        assert_eq!(started["max_channels"], 2);
        let progress = wait_for_terminal_sync(&api, started["job_id"].as_str().unwrap()).await;
        assert_eq!(progress["status"], "done");
        assert_eq!(progress["channels_truncated"], true);
        assert_eq!(progress["channels_done"], 2);
        assert_eq!(progress["channels_remaining"], 0);
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].starts_with("GET /channels/2/messages"));
        assert!(requests[1].starts_with("GET /channels/3/messages"));
    }

    #[tokio::test]
    async fn sync_rejects_out_of_range_target_bounds() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        for params in [
            SyncStartParams {
                max_channels: Some(0),
                ..Default::default()
            },
            SyncStartParams {
                max_channels: Some(2001),
                ..Default::default()
            },
            SyncStartParams {
                channel_ids: Some((1..=2001).map(|id| id.to_string()).collect()),
                ..Default::default()
            },
        ] {
            assert_eq!(api.start_sync(params).await.unwrap_err().code, -32602);
        }
        assert!(api.scoped_jobs.active_job().is_none());
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    const SECRET: &str = "SECRET-USER-TOKEN-DO-NOT-LEAK";

    /// Minimal HTTP/1.1 test server: records request lines and replays canned
    /// responses. Used to prove that only GET requests ever leave the client.
    pub(crate) struct MockServer {
        pub(crate) base: String,
        pub(crate) requests: Arc<Mutex<Vec<String>>>,
    }

    pub(crate) async fn spawn_mock(responses: VecDeque<(u16, String)>) -> MockServer {
        let responses = Arc::new(Mutex::new(responses));
        spawn_routed_mock(Arc::new(move |_| {
            let response = responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or((404, "{\"message\":\"not mocked\"}".to_string()));
            Box::pin(async move { response })
        }))
        .await
    }

    /// Answers a request line; it may wait before answering.
    pub(crate) type Route = Arc<
        dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = (u16, String)> + Send>>
            + Send
            + Sync,
    >;

    /// [`spawn_mock`] answering each request from `route` instead of in order.
    pub(crate) async fn spawn_routed_mock(route: Route) -> MockServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let requests_clone = Arc::clone(&requests);

        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let requests = Arc::clone(&requests_clone);
                let route = Arc::clone(&route);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = stream.into_split();
                    let mut lines = BufReader::new(read_half).lines();
                    let mut request_line = String::new();
                    while let Ok(Some(line)) = lines.next_line().await {
                        if request_line.is_empty() {
                            request_line = line;
                        } else if line.is_empty() {
                            break;
                        }
                    }
                    requests.lock().unwrap().push(request_line.clone());
                    let (status, body) = route(request_line).await;
                    let reason = if status == 200 { "OK" } else { "Mock" };
                    let response = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = write_half.write_all(response.as_bytes()).await;
                    let _ = write_half.flush().await;
                });
            }
        });

        MockServer { base, requests }
    }

    pub(super) fn api_for(base: &str) -> (DaemonApi, Arc<discord_store::Store>) {
        let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
        (api_with_store(base, Arc::clone(&store)), store)
    }

    /// A ledger over `store` for a test API; it reads the holds on record.
    pub(super) fn test_ledger(store: &Arc<discord_store::Store>) -> Arc<crate::StoreSessionLedger> {
        Arc::new(crate::StoreSessionLedger::new(
            Arc::clone(store),
            "test-fingerprint".into(),
        ))
    }

    pub(super) fn api_with_store(base: &str, store: Arc<discord_store::Store>) -> DaemonApi {
        let ledger = test_ledger(&store);
        api_with_ledger(base, store, ledger)
    }

    /// [`api_with_store`] with a ledger built earlier, e.g. before every
    /// reader of `store` was leased.
    pub(super) fn api_with_ledger(
        base: &str,
        store: Arc<discord_store::Store>,
        ledger: Arc<crate::StoreSessionLedger>,
    ) -> DaemonApi {
        let client = DiscordClient::with_options(
            Token::new(SECRET).unwrap(),
            TokenKind::User,
            base.to_string(),
            2,
        )
        .unwrap();
        DaemonApi::new(
            Arc::new(client),
            store,
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            ledger,
        )
    }

    #[tokio::test]
    async fn legacy_db_inbox_refetch_and_after_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite3");
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "CREATE TABLE messages (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL,
             guild_id TEXT, author_id TEXT, timestamp TEXT NOT NULL,
             edited_timestamp TEXT, content TEXT NOT NULL);
             CREATE TABLE channels (id TEXT PRIMARY KEY, guild_id TEXT, name TEXT,
             kind INTEGER NOT NULL, parent_id TEXT, topic TEXT);
             INSERT INTO messages VALUES ('10','200','42','7','2026-10-07T08:30:00Z',NULL,'original');
             INSERT INTO channels VALUES ('200','42','general',0,NULL,NULL);"
        ).unwrap();
        let mock = spawn_mock(VecDeque::from([
            (200, r#"[{"id":"11","channel_id":"200","guild_id":"42","author":{"id":"99"},"content":"mention","timestamp":"2026-10-07T08:31:00Z","mentions":[{"id":"7"}]},{"id":"12","channel_id":"200","guild_id":"42","author":{"id":"99"},"content":"reply","timestamp":"2026-10-07T08:32:00Z","message_reference":{"message_id":"10","channel_id":"200"}},{"id":"13","channel_id":"200","guild_id":"42","author":{"id":"99"},"content":"no match","timestamp":"2026-10-07T08:33:00Z"}]"#.into()),
            (200, r#"[{"id":"10","channel_id":"200","author":{"id":"7"},"content":"original","timestamp":"2026-10-07T08:30:00Z"}]"#.into()),
            (200, "[]".into()),
        ])).await;
        let store = Arc::new(Store::open(&path).unwrap());
        let (base_api, _) = api_for(&mock.base);
        let api = DaemonApi::new(
            base_api.client,
            Arc::clone(&store),
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            test_ledger(&store),
        );
        *api.me_id.lock().unwrap() = Some("7".into());
        let filter = InboxFilter {
            guild_id: None,
            channel_id: Some("200".into()),
            after: Some("2026-10-07T08:00:00Z".into()),
            before: Some("2026-10-07T09:21:00Z".into()),
            limit: 5,
            refresh: false,
            next_cursor: None,
        };
        for result in [
            api.list_mentions(filter.clone()).await.unwrap(),
            api.list_replies(filter.clone()).await.unwrap(),
        ] {
            assert_eq!(result["checked"]["messages_requiring_refetch"], 1);
            assert_eq!(result["checked"]["messages_classified"], 0);
            assert_eq!(result["coverage"]["complete"], false);
        }
        let status = api.get_sync_status().await.unwrap();
        let all_channels = api
            .list_mentions(InboxFilter {
                channel_id: None,
                ..filter.clone()
            })
            .await
            .unwrap();
        assert_eq!(all_channels["checked"]["messages_requiring_refetch"], 1);
        assert_eq!(status["cached_messages"], 1);
        assert_eq!(status["channels_tracked"], 1);
        assert_eq!(status["schema_version"], 8);
        assert_eq!(status["messages_requiring_refetch"], 1);
        assert!(api
            .list_changed_channels(ChangedChannelsParams {
                guild_id: Some("42".into()),
                limit: 5,
                cursor: None
            })
            .await
            .unwrap()["changed_channels"]
            .as_array()
            .unwrap()
            .is_empty());
        let page = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "10".into(),
                limit: 3,
            })
            .await
            .unwrap();
        assert_eq!(page["next_after_message_id"], "13");
        assert_eq!(page["messages"].as_array().unwrap().len(), 3);
        let mentions = api.list_mentions(filter.clone()).await.unwrap();
        assert_eq!(mentions["mentions"].as_array().unwrap().len(), 2);
        assert_eq!(mentions["checked"]["messages_requiring_refetch"], 0);
        assert_eq!(
            api.list_replies(filter).await.unwrap()["mentions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let empty = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "13".into(),
                limit: 3,
            })
            .await
            .unwrap();
        assert_eq!(empty["next_after_message_id"], "13");
        assert_eq!(empty["has_more"], false);
        drop(api);
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.message_count().unwrap(), 4);
        assert_eq!(
            reopened
                .channel_sync("200")
                .unwrap()
                .unwrap()
                .last_synced_message_id
                .as_deref(),
            Some("13")
        );
        assert!(mock
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| r.starts_with("GET ")));
    }

    #[tokio::test]
    async fn changed_channels_filters_before_paging_and_has_continuation() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        for (id, guild, last) in [("1", "other", "900"), ("2", "42", "100"), ("3", "42", "90")] {
            store
                .upsert_channel(&Channel {
                    id: id.into(),
                    guild_id: Some(guild.into()),
                    last_message_id: Some(last.into()),
                    ..Channel::default()
                })
                .unwrap();
        }
        let first = api
            .list_changed_channels(ChangedChannelsParams {
                guild_id: Some("42".into()),
                limit: 1,
                cursor: None,
            })
            .await
            .unwrap();
        assert_eq!(first["changed_channels"][0]["channel_id"], "2");
        assert_eq!(first["has_more"], true);
        assert_eq!(first["next_cursor"], "100:2");
        store
            .record_coverage("2", "100", "100", "2026-10-07T09:00:00Z", false)
            .unwrap();
        let second = api
            .list_changed_channels(ChangedChannelsParams {
                guild_id: Some("42".into()),
                limit: 1,
                cursor: first["next_cursor"].as_str().map(str::to_owned),
            })
            .await
            .unwrap();
        assert_eq!(second["changed_channels"][0]["channel_id"], "3");
        assert_eq!(second["has_more"], false);
    }

    #[tokio::test]
    async fn channel_listing_includes_nullable_activity_and_fetch_time() {
        let mock = spawn_mock(VecDeque::from([(200, r#"[{"id":"200","type":0,"name":"general","last_message_id":"100"},{"id":"201","type":4,"name":"category"}]"#.into())])).await;
        let (api, store) = api_for(&mock.base);
        let result = api
            .list_channels(GuildIdParams {
                guild_id: "42".into(),
            })
            .await
            .unwrap();
        let channels = result["channels"].as_array().unwrap();
        let general = channels.iter().find(|c| c["id"] == "200").unwrap();
        assert_eq!(general["last_message_id"], "100");
        assert!(general["last_activity_at"].as_str().is_some());
        assert!(general["last_fetched_at"].as_str().is_some());
        let category = channels.iter().find(|c| c["id"] == "201").unwrap();
        assert_eq!(category.get("last_message_id"), Some(&Value::Null));
        assert_eq!(category.get("last_activity_at"), Some(&Value::Null));
        assert!(category["last_fetched_at"].as_str().is_some());
        let changed = api
            .list_changed_channels(ChangedChannelsParams {
                guild_id: Some("42".into()),
                limit: 5,
                cursor: None,
            })
            .await
            .unwrap();
        assert_eq!(
            changed["changed_channels"][0]["last_message_id"],
            general["last_message_id"]
        );
        assert_eq!(
            changed["changed_channels"][0]["last_activity_at"],
            general["last_activity_at"]
        );
        assert!(store.coverage("200").unwrap().is_empty());
    }

    #[tokio::test]
    async fn after_pages_expose_page_bounds_and_cached_gaps() {
        let mock = spawn_mock(VecDeque::from([
            (200,r#"[{"id":"11","channel_id":"200","content":"one","timestamp":"2026-10-07T08:30:00Z"},{"id":"12","channel_id":"200","content":"two","timestamp":"2026-10-07T08:31:00Z"}]"#.into()),
            (200,r#"[{"id":"13","channel_id":"200","content":"three","timestamp":"2026-10-07T08:32:00Z"}]"#.into()),
        ])).await;
        let (api, store) = api_for(&mock.base);
        store
            .record_coverage("200", "1", "5", "2026-10-07T08:00:00Z", false)
            .unwrap();
        let first = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "10".into(),
                limit: 2,
            })
            .await
            .unwrap();
        assert_eq!(first["covered_from"], "11");
        assert_eq!(first["covered_to"], "12");
        assert_eq!(first["coverage"]["has_gaps"], true);
        assert_eq!(first["coverage"]["complete"], false);
        assert_eq!(first["coverage"]["ranges"].as_array().unwrap().len(), 2);
        let second = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: first["next_after_message_id"].as_str().unwrap().into(),
                limit: 2,
            })
            .await
            .unwrap();
        assert_eq!(second["messages"][0]["id"], "13");
        assert_eq!(second["has_more"], false);
        assert_eq!(second["covered_from"], "13");
        assert_eq!(second["coverage"]["has_gaps"], true);
        assert!(mock.requests.lock().unwrap()[1].contains("after=12"));
    }

    #[tokio::test]
    async fn sparse_cursor_pages_merge_intervals_without_fabricating_message_cursors() {
        let page = |ids: &[&str]| {
            serde_json::to_string(
                &ids.iter()
                    .map(|id| {
                        json!({
                            "id": id, "channel_id":"200", "timestamp":"2026-10-07T09:00:00Z"
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        let mock = spawn_mock(VecDeque::from([
            (200, page(&["1000", "2000"])),
            (200, page(&["4000"])),
            (200, page(&["900"])),
        ]))
        .await;
        let (api, store) = api_for(&mock.base);
        api.messages_after(AfterParams {
            channel_id: "200".into(),
            after_message_id: "500".into(),
            limit: 2,
        })
        .await
        .unwrap();
        let next = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "2000".into(),
                limit: 2,
            })
            .await
            .unwrap();
        assert_eq!(next["coverage"]["ranges"].as_array().unwrap().len(), 1);
        assert_eq!(next["next_after_message_id"], "4000");
        api.messages_before(BeforeParams {
            channel_id: "200".into(),
            before_message_id: "1000".into(),
            limit: 2,
        })
        .await
        .unwrap();
        let sync = store.channel_sync("200").unwrap().unwrap();
        assert_eq!(sync.last_synced_message_id.as_deref(), Some("4000"));
        assert_eq!(sync.oldest_synced_message_id.as_deref(), Some("900"));
    }

    #[tokio::test]
    async fn inbox_window_compares_instants_with_subseconds_and_offsets() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for (id, time) in [
            ("1", "2026-10-07T08:30:00.000001+00:00"),
            ("2", "2026-10-07T17:30:00.999999+09:00"),
            ("3", "2026-10-07T08:30:01Z"),
        ] {
            store.insert_message(&serde_json::from_value(json!({"id":id,"channel_id":"200", "author":{"id":"99"},"content":"hi","timestamp":time,"mentions":[{"id":"7"}]})).unwrap()).unwrap();
        }
        let result = api
            .list_mentions(InboxFilter {
                guild_id: None,
                channel_id: Some("200".into()),
                after: Some("2026-10-07T08:30:00Z".into()),
                before: Some("2026-10-07T08:30:01Z".into()),
                limit: 5,
                refresh: false,
                next_cursor: None,
            })
            .await
            .unwrap();
        assert_eq!(result["mentions"].as_array().unwrap().len(), 3);
        assert_eq!(result["checked"]["messages_classified"], 3);
    }

    #[test]
    fn inbox_time_bounds_are_inclusive_at_the_same_instant_and_millisecond_neighbors() {
        for equal in ["2026-09-30T09:05:16.669Z", "2026-09-30T09:05:16.669+00:00"] {
            for (after, before, expected) in [
                ("2026-09-30T09:05:16.668Z", equal, true),
                (equal, equal, true),
                (equal, "2026-09-30T09:05:16.670Z", true),
                (
                    "2026-09-30T09:05:16.670Z",
                    "2026-09-30T09:05:16.671Z",
                    false,
                ),
                (
                    "2026-09-30T09:05:16.667Z",
                    "2026-09-30T09:05:16.668Z",
                    false,
                ),
            ] {
                let window = InboxWindow::from_filter(&InboxFilter {
                    after: Some(after.into()),
                    before: Some(before.into()),
                    ..Default::default()
                })
                .unwrap();
                assert_eq!(window.contains(equal).unwrap(), expected);
            }
        }
        assert!(InboxWindow::from_filter(&InboxFilter {
            after: Some("2026-09-30T09:05:17Z".into()),
            before: Some("2026-09-30T09:05:16Z".into()),
            ..Default::default()
        })
        .is_err());
    }

    #[tokio::test]
    async fn inbox_guild_filter_intersects_channel_without_inventing_membership() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for value in [
            json!({"id":"10","guild_id":"42","mention_roles":["555"]}),
            json!({"id":"11"}),
            json!({"id":"12","guild_id":"43"}),
        ] {
            let mut value = value;
            value["channel_id"] = json!("200");
            value["timestamp"] = json!("2026-09-30T09:05:16.669Z");
            value["mentions"] = json!([{"id":"7"}]);
            store
                .insert_message(&serde_json::from_value(value).unwrap())
                .unwrap();
        }
        let filter = InboxFilter {
            channel_id: Some("200".into()),
            guild_id: Some("43".into()),
            limit: 5,
            ..Default::default()
        };
        let result = api.list_mentions(filter.clone()).await.unwrap();
        assert_eq!(result["mentions"].as_array().unwrap().len(), 1);
        assert_eq!(result["mentions"][0]["message"]["id"], "12");
        assert_eq!(result["mentions"][0]["guild_id"], "43");
        assert_eq!(result["checked"]["messages_out_of_scope"], 1);
        assert_eq!(result["checked"]["messages_scope_unverified"], 1);
        let replies = api.list_replies(filter).await.unwrap();
        assert!(replies["mentions"].as_array().unwrap().is_empty());
        let no_guild = api
            .list_mentions(InboxFilter {
                channel_id: Some("200".into()),
                limit: 5,
                ..Default::default()
            })
            .await
            .unwrap();
        let unknown = no_guild["mentions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["message"]["id"] == "11")
            .unwrap();
        assert!(unknown["guild_id"].is_null());
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn inbox_rejects_known_channel_guild_mismatch_without_discord_requests() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for (kind, guild) in [(0, Some("42")), (1, None)] {
            store
                .upsert_channel(
                    &serde_json::from_value(json!({"id":"200","type":kind,"guild_id":guild}))
                        .unwrap(),
                )
                .unwrap();
            for replies_only in [false, true] {
                let filter = InboxFilter {
                    channel_id: Some("200".into()),
                    guild_id: Some("43".into()),
                    limit: 5,
                    ..Default::default()
                };
                let result = if replies_only {
                    api.list_replies(filter).await
                } else {
                    api.list_mentions(filter).await
                };
                assert_eq!(
                    result.unwrap_err().data.unwrap()["error"]["code"],
                    "scope_mismatch"
                );
            }
        }
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn inbox_requested_window_distinguishes_confirmed_zero_from_outside_cache() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let start = DateTime::parse_from_rfc3339("2026-09-30T09:05:16.669Z").unwrap();
        let from = ((start.timestamp_millis() - 1_420_070_400_000) as u64) << 22;
        let to = from | ((1 << 22) - 1);
        store
            .record_coverage(
                "200",
                &from.to_string(),
                &to.to_string(),
                "2026-10-07T11:00:00Z",
                false,
            )
            .unwrap();
        let filter = InboxFilter {
            channel_id: Some("200".into()),
            after: Some(start.to_rfc3339()),
            before: Some(start.to_rfc3339()),
            limit: 5,
            ..Default::default()
        };
        for replies_only in [false, true] {
            let result = if replies_only {
                api.list_replies(filter.clone()).await
            } else {
                api.list_mentions(filter.clone()).await
            }
            .unwrap();
            assert!(result["mentions"].as_array().unwrap().is_empty());
            assert_eq!(result["coverage"]["complete"], true);
            assert_eq!(result["coverage"]["history_complete"], false);
            assert_eq!(
                result["coverage"]["requested_window"]["before_inclusive"],
                true
            );
            assert!(result["coverage"]["uncovered_ranges"]
                .as_array()
                .unwrap()
                .is_empty());
        }
        let outside = api
            .list_mentions(InboxFilter {
                after: Some("2026-10-01T00:00:00Z".into()),
                before: Some("2026-10-01T00:01:00Z".into()),
                ..filter
            })
            .await
            .unwrap();
        assert_eq!(outside["coverage"]["complete"], false);
        assert_eq!(outside["coverage"]["channels_checked"], 0);
        assert_eq!(outside["checked"]["channels_scanned"], 0);
        assert_eq!(outside["checked"]["channels_skipped"], 1);
        assert!(!outside["coverage"]["cached_history"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(
            outside["coverage"]["uncovered_ranges"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn inbox_includes_self_posts_and_replies_at_equal_inclusive_bounds() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let time = "2026-09-30T09:05:16.669Z";
        for raw in [
            json!({"id":"9","channel_id":"200","author":{"id":"7"},"timestamp":"2026-09-30T09:00:00Z"}),
            json!({"id":"10","channel_id":"200","author":{"id":"7"},"timestamp":time,"mentions":[{"id":"7"}],"message_reference":{"message_id":"9","type":0}}),
            json!({"id":"11","channel_id":"200","author":{"id":"7"},"timestamp":time,"mention_everyone":true}),
        ] {
            store
                .insert_message(&serde_json::from_value(raw).unwrap())
                .unwrap();
        }
        let filter = InboxFilter {
            channel_id: Some("200".into()),
            after: Some(time.into()),
            before: Some("2026-09-30T09:05:16.669+00:00".into()),
            limit: 5,
            ..Default::default()
        };
        let mentions = api.list_mentions(filter.clone()).await.unwrap();
        assert_eq!(mentions["mentions"].as_array().unwrap().len(), 2);
        assert_eq!(mentions["mentions"][0]["matched_by"], "everyone");
        let replies = api.list_replies(filter).await.unwrap();
        assert_eq!(replies["mentions"].as_array().unwrap().len(), 1);
        assert_eq!(replies["mentions"][0]["matched_by"], "reply");
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn changed_channels_is_a_cached_probe_with_actual_guild_and_unsynced_reason() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        for (id, last) in [("200", "300"), ("201", "100")] {
            store
                .upsert_channel(
                    &serde_json::from_value(
                        json!({"id":id,"guild_id":"42","type":0,"last_message_id":last}),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        store
            .record_coverage("200", "90", "100", "2026-10-07T11:00:00Z", false)
            .unwrap();
        for _ in 0..3 {
            let result = api
                .list_changed_channels(ChangedChannelsParams {
                    guild_id: None,
                    limit: 5,
                    cursor: None,
                })
                .await
                .unwrap();
            assert_eq!(result["freshness"]["source"], "cache");
            assert_eq!(result["freshness"]["live_checked"], false);
            assert_eq!(result["changed_channels"][0]["guild_id"], "42");
            assert_eq!(result["changed_channels"][0]["reason"], "newer_activity");
            assert_eq!(result["changed_channels"][1]["reason"], "never_synced");
        }
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn gateway_refresh_preserves_rest_inventory_generation_and_errors() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (_api, store) = api_for(&mock.base);
        let at = Utc::now().to_rfc3339();
        store
            .begin_account_inventory("7", "rest-generation", &at)
            .unwrap();
        let retained_thread =
            serde_json::from_value(json!({"id":"300","type":11,"guild_id":"42"})).unwrap();
        store
            .observe_account_targets("7", "rest-generation", &[retained_thread], &at)
            .unwrap();
        store
            .finish_account_inventory(
                "rest-generation",
                &at,
                &json!({"failures":[{"source":"threads","code":"forbidden"}]}),
            )
            .unwrap();
        let observation=serde_json::from_value(json!({"account_user_id":"7","observed_at":at,"version":"42","partial":false,"inventory_complete":false,"read_states":[],"channels":[{"id":"200","type":0,"guild_id":"42"}]})).unwrap();
        super::retain_account_observation(&store, &observation).unwrap();
        let inventory = store.account_inventory("7").unwrap().unwrap();
        assert_eq!(inventory.generation, "rest-generation");
        assert_eq!(inventory.discovery["failures"][0]["code"], "forbidden");
        assert!(store
            .account_targets("7")
            .unwrap()
            .iter()
            .all(|target| target.generation == inventory.generation));
    }

    #[tokio::test]
    async fn cached_read_state_distinguishes_observed_zero_and_unknown_targets() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let at = Utc::now().to_rfc3339();
        let observation=serde_json::from_value(json!({"account_user_id":"7","observed_at":at,"version":"42","partial":false,"inventory_complete":false,"channels":[],"read_states":[{"channel_id":"200","last_read_message_id":"100","discord_mention_count":0,"observed_at":at,"version":"42","availability":"available","reason":null}]})).unwrap();
        store.save_account_observation(&observation).unwrap();
        for (channel, expected) in [("200", json!(0)), ("201", Value::Null)] {
            let result = api
                .get_read_state(ReadStateParams {
                    pagination_mode: None,
                    channel_id: Some(channel.into()),
                    refresh: false,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(result["read_state"][0]["discord_mention_count"], expected);
            assert_eq!(result["coverage"]["complete"], false);
        }
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn account_job_reports_live_progress_and_persists_cursor_after_restart() {
        let mock=spawn_mock(VecDeque::from([(200,r#"[{"id":"100","channel_id":"200","author":{"id":"8"},"content":"old contact","timestamp":"2026-10-07T08:31:00Z","mentions":[{"id":"7"}]}]"#.into())])).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let at = discord_store::sqlite::now_iso();
        store.begin_account_inventory("7", "g", &at).unwrap();
        store
            .observe_account_targets(
                "7",
                "g",
                &[serde_json::from_value(json!({"id":"200","type":0,"guild_id":"42"})).unwrap()],
                &at,
            )
            .unwrap();
        let started = api
            .start_account_sync(AccountSyncParams {
                max_targets: Some(1),
                page_size: Some(1),
                refresh_inventory: false,
                ..Default::default()
            })
            .await
            .unwrap();
        let id = started["job_id"].as_str().unwrap().to_owned();
        let final_progress = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let p = api
                    .get_sync_progress(SyncProgressParams { job_id: id.clone() })
                    .await
                    .unwrap();
                assert_ne!(p["progress"]["status"], "interrupted");
                if p["progress"]["status"] == "finished" {
                    break p;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(final_progress["progress"]["complete"], false);
        let restarted = DaemonApi::new(
            Arc::clone(&api.client),
            Arc::clone(&store),
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            test_ledger(&store),
        );
        let resumed = restarted
            .get_sync_progress(SyncProgressParams { job_id: id })
            .await
            .unwrap();
        assert_eq!(resumed["progress"]["status"], "finished");
        assert_eq!(
            store.account_targets("7").unwrap()[0]
                .backfill_before
                .as_deref(),
            Some("100")
        );
        assert_eq!(
            store.account_targets("7").unwrap()[0].next_direction,
            "incremental"
        );
    }

    #[tokio::test]
    async fn capabilities_report_the_traffic_policy_and_quiet_defaults() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let value = api.get_capabilities().await.unwrap();
        assert_eq!(
            value["traffic_policy"],
            json!({"thread_discovery":"off","mentions_inbox":"off","inventory_refresh_interval_seconds":86400,"request_budget":{"enabled":false}})
        );
        let sync = &value["methods"]["start_account_sync"];
        assert_eq!(sync["defaults"]["max_targets"], 10);
        assert_eq!(sync["defaults"]["max_discovery_http_requests"], 100);
        assert_eq!(sync["defaults"]["max_duration_seconds"], 60);
        assert_eq!(
            sync["ceilings"],
            json!({"max_targets":25,"max_discovery_http_requests":100,"over_ceiling":"lowered_and_reported_in_budgets_clamped"})
        );
        assert_eq!(sync["thread_discovery"], "off");
        for method in ["list_mentions", "list_recent_mentions"] {
            assert_eq!(value["methods"][method]["mentions_inbox_polled"], false);
        }
        assert_eq!(
            value["methods"]["get_message_events"]["on_demand_only"],
            true
        );
        assert_eq!(
            value["methods"]["get_me"]["discord_requests"],
            "once_per_process"
        );

        let (api, _) = api_for(&mock.base);
        let api = api.with_traffic_policy(crate::TrafficPolicy {
            thread_discovery: crate::ThreadDiscovery::On,
            mentions_inbox: crate::MentionsInbox::On,
            inventory_refresh_interval: Duration::from_secs(3600),
        });
        *api.me_id.lock().unwrap() = Some("7".into());
        let value = api.get_capabilities().await.unwrap();
        assert_eq!(
            value["traffic_policy"],
            json!({"thread_discovery":"on","mentions_inbox":"on","inventory_refresh_interval_seconds":3600,"request_budget":{"enabled":false}})
        );
        assert_eq!(value["methods"]["list_dms"]["cache_within_seconds"], 3600);
        for method in ["list_mentions", "list_recent_mentions"] {
            assert_eq!(value["methods"][method]["mentions_inbox_polled"], true);
        }
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn capabilities_publish_current_cursor_and_sync_contracts() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let value = api.get_capabilities().await.unwrap();
        assert_eq!(value["tool_contract_revision"], 13);
        assert_eq!(
            value["methods"]["messages_after"]["continuation_argument"],
            "after_message_id"
        );
        assert_eq!(
            value["methods"]["messages_after"]["continuation_field"],
            "next_after_message_id"
        );
        assert_eq!(
            value["methods"]["start_sync"]["refetch"]["attempt_limit"]["default"],
            100
        );
        assert_eq!(
            value["methods"]["start_sync"]["refetch"]["resume_argument"],
            "refetch_before"
        );
        assert_eq!(value["methods"]["list_threads"]["requires"], "channel_id");
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn capabilities_state_the_presence_each_client_profile_declares() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (reader, store) = api_for(&mock.base);
        *reader.me_id.lock().unwrap() = Some("7".into());
        let value = reader.get_capabilities().await.unwrap();
        assert_eq!(value["client_profile"], "reader");
        assert_eq!(value["client_afk"]["presence_updates_sent"], false);
        assert_eq!(value["client_afk"]["identify_presence"], Value::Null);

        let fingerprint = discord_api::BrowserFingerprint::new(
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36",
            692_354,
            "en-US",
            "UTC",
            discord_api::LaunchIds::generate(),
        )
        .unwrap();
        let client = DiscordClient::with_options(
            Token::new(SECRET).unwrap(),
            TokenKind::User,
            mock.base.clone(),
            2,
        )
        .unwrap()
        .with_client_profile(discord_api::ClientProfile::Browser(fingerprint))
        .unwrap();
        let browser = DaemonApi::new(
            Arc::new(client),
            Arc::clone(&store),
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            test_ledger(&store),
        );
        *browser.me_id.lock().unwrap() = Some("7".into());
        let value = browser.get_capabilities().await.unwrap();
        assert_eq!(value["client_profile"], "browser");
        assert_eq!(value["client_afk"]["presence_updates_sent"], false);
        assert!(value["client_afk"]
            .get("presence_sent_only_in_identify")
            .is_none());
        assert_eq!(
            value["client_afk"]["identify_presence"],
            json!({"status":"unknown","since":0,"activities":[],"afk":true})
        );
        assert_eq!(value["client_afk"]["mobile_push_recovery_verified"], false);
        assert!(!value.to_string().contains(SECRET));
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn inbox_guild_only_inventory_is_unproven_even_with_complete_cached_channel_window() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        store
            .upsert_channel(
                &serde_json::from_value(json!({"id":"200","guild_id":"42","type":0})).unwrap(),
            )
            .unwrap();
        let time = DateTime::parse_from_rfc3339("2026-09-30T09:05:16.669Z").unwrap();
        let from = ((time.timestamp_millis() - 1_420_070_400_000) as u64) << 22;
        store
            .record_coverage(
                "200",
                &from.to_string(),
                &(from | ((1 << 22) - 1)).to_string(),
                "2026-10-07T11:00:00Z",
                true,
            )
            .unwrap();
        let result = api
            .list_mentions(InboxFilter {
                guild_id: Some("42".into()),
                after: Some(time.to_rfc3339()),
                before: Some(time.to_rfc3339()),
                limit: 5,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(result["coverage"]["complete"], false);
        assert_eq!(result["coverage"]["channels_checked"], 1);
        assert!(result["coverage"]["uncovered_ranges"]
            .as_array()
            .unwrap()
            .is_empty());
        assert!(result["coverage"]["reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("unknown_channel_inventory")));
    }

    #[tokio::test]
    async fn inbox_refresh_is_not_a_complete_requested_period_backfill() {
        let time = DateTime::parse_from_rfc3339("2026-09-30T09:05:16.669Z").unwrap();
        let id = (((time.timestamp_millis() - 1_420_070_400_000) as u64) << 22) + 100;
        let body=serde_json::to_string(&json!([{"id":id.to_string(),"channel_id":"200","timestamp":time.to_rfc3339(),"author":{"id":"99"},"mentions":[{"id":"7"}]}])).unwrap();
        let mock = spawn_mock(VecDeque::from([(200, body)])).await;
        let (api, _) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let result = api
            .list_mentions(InboxFilter {
                channel_id: Some("200".into()),
                after: Some("2026-09-30T09:05:16.660Z".into()),
                before: Some("2026-09-30T09:05:16.680Z".into()),
                limit: 5,
                refresh: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(result["mentions"].as_array().unwrap().len(), 1);
        assert_eq!(result["checked"]["messages_classified"], 1);
        assert_eq!(result["coverage"]["complete"], false);
        assert_eq!(
            result["coverage"]["checked_ranges"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            result["coverage"]["uncovered_ranges"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn channel_scoped_inbox_uses_cached_membership_for_role_mentions_without_network() {
        let mock = spawn_mock(VecDeque::from([(200, r#"{"roles":["555"]}"#.into())])).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        store.insert_message(&serde_json::from_value(json!({"id":"10","channel_id":"200","guild_id":"42", "author":{"id":"99"},"content":"mods","timestamp":"2026-10-07T08:30:00Z", "mention_roles":["555"]})).unwrap()).unwrap();
        let filter = InboxFilter {
            channel_id: Some("200".into()),
            limit: 5,
            ..InboxFilter::default()
        };
        let uncached = api.list_mentions(filter.clone()).await.unwrap();
        assert!(uncached["mentions"].as_array().unwrap().is_empty());
        assert_eq!(uncached["checked"]["messages_unresolved"], 1);
        assert_eq!(
            uncached["checked"]["unresolved_reasons"]["role_membership_not_cached"],
            1
        );
        assert_eq!(uncached["coverage"]["complete"], false);
        store
            .save_member_observation("7", "42", &["555".into()], "2026-10-01T00:00:00Z")
            .unwrap();
        let result = api.list_mentions(filter).await.unwrap();
        assert_eq!(result["mentions"][0]["matched_by"], "role");
        assert_eq!(result["mentions"][0]["matched_role_ids"][0], "555");
        assert_eq!(
            result["mentions"][0]["classification_evidence"]["role_membership_observed_at"],
            "2026-10-01T00:00:00Z"
        );
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn inbox_requires_cached_identity_unless_refreshing() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        for replies_only in [false, true] {
            let filter = InboxFilter {
                limit: 5,
                ..InboxFilter::default()
            };
            let error = if replies_only {
                api.list_replies(filter).await
            } else {
                api.list_mentions(filter).await
            }
            .unwrap_err();
            assert_eq!(
                error.data.unwrap()["error"]["code"],
                "IDENTITY_NOT_INITIALIZED"
            );
        }
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn inbox_refresh_requires_scope_and_records_channel_failures() {
        let mock = spawn_mock(VecDeque::from([
            (403, r#"{"message":"Missing Access","code":50001}"#.into()),
            (200, r#"[{"id":"11","channel_id":"201","guild_id":"42","author":{"id":"99"},"content":"hi","timestamp":"2026-10-07T08:31:00Z","mentions":[{"id":"7"}]}]"#.into()),
        ]))
        .await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let unscoped = api
            .list_mentions(InboxFilter {
                refresh: true,
                ..InboxFilter::default()
            })
            .await
            .unwrap_err();
        assert_eq!(unscoped.code, -32602);
        assert!(mock.requests.lock().unwrap().is_empty());
        for (id, last) in [("200", "900"), ("201", "800")] {
            store
                .upsert_channel(
                    &serde_json::from_value(
                        json!({"id":id,"type":0,"guild_id":"42","last_message_id":last}),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let result = api
            .list_mentions(InboxFilter {
                guild_id: Some("42".into()),
                refresh: true,
                limit: 5,
                ..InboxFilter::default()
            })
            .await
            .unwrap();
        assert_eq!(result["checked"]["refreshed_channels"], json!(["201"]));
        let failures = result["checked"]["refresh_failures"].as_array().unwrap();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0]["channel_id"], "200");
        assert_eq!(failures[0]["reason"], "request_failed");
        assert_eq!(failures[0]["attempted"], true);
        assert_eq!(result["mentions"][0]["message"]["id"], "11");
        assert!(result["coverage"]["reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("refresh_failed")));
        assert_eq!(mock.requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn inbox_refresh_stops_at_its_total_budget_and_records_untried_channels() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(Mutex::new(Vec::new()));
        let held = Arc::clone(&accepted);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                held.lock().unwrap().push(stream);
            }
        });
        let (api, store) = api_for(&base);
        for (id, last) in [("200", "900"), ("201", "800"), ("202", "700")] {
            store
                .upsert_channel(
                    &serde_json::from_value(
                        json!({"id":id,"type":0,"guild_id":"42","last_message_id":last}),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let started = std::time::Instant::now();
        let report = api
            .refresh_inbox_channels(
                "7",
                &InboxFilter {
                    guild_id: Some("42".into()),
                    ..InboxFilter::default()
                },
                std::time::Duration::from_millis(300),
            )
            .await
            .unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert!(report.refreshed_channels.is_empty());
        let failures: Vec<_> = report
            .failures
            .iter()
            .map(|failure| {
                (
                    failure["channel_id"].as_str().unwrap(),
                    failure["reason"].as_str().unwrap(),
                    failure["attempted"].as_bool().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            failures,
            [
                ("200", "refresh_budget_exhausted", true),
                ("201", "refresh_budget_exhausted", false),
                ("202", "refresh_budget_exhausted", false),
            ]
        );
        assert_eq!(accepted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn inbox_membership_failure_and_unknown_reply_are_unresolved() {
        let mock = spawn_mock(VecDeque::from([(
            403,
            r#"{"message":"Forbidden","code":50013}"#.into(),
        )]))
        .await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for value in [
            json!({"id":"10","channel_id":"200","guild_id":"42","mention_roles":["555"]}),
            json!({"id":"11","channel_id":"200","message_reference":{"message_id":"99"}}),
            json!({"id":"12","channel_id":"200","message_reference":{"message_id":"98"},"referenced_message":{"id":"98"}}),
        ] {
            let mut value = value;
            value["timestamp"] = json!("2026-10-07T08:30:00Z");
            store
                .insert_message(&serde_json::from_value(value).unwrap())
                .unwrap();
        }
        let result = api
            .list_mentions(InboxFilter {
                channel_id: Some("200".into()),
                ..InboxFilter::default()
            })
            .await
            .unwrap();
        assert!(result["mentions"].as_array().unwrap().is_empty());
        assert_eq!(result["checked"]["messages_unresolved"], 3);
        assert_eq!(result["checked"]["messages_classified"], 0);
        assert_eq!(result["coverage"]["complete"], false);
    }

    #[tokio::test]
    async fn inbox_confirmed_hits_and_deleted_replies_need_no_membership_lookup() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for value in [
            json!({"id":"10","mentions":[{"id":"7"}],"mention_roles":["555"]}),
            json!({"id":"11","message_reference":{"message_id":"99"},"referenced_message":{"id":"99","author":{"id":"7"}},"mention_roles":["555"]}),
            json!({"id":"12","mention_everyone":true}),
            json!({"id":"13","message_reference":{"message_id":"99"},"referenced_message_status":"deleted"}),
            json!({"id":"14","message_reference":{"message_id":"99"},"message_snapshots":[{"message":{"id":"99","content":"forwarded"}}]}),
        ] {
            let mut value = value;
            value["channel_id"] = json!("200");
            value["guild_id"] = json!("42");
            value["timestamp"] = json!("2026-10-07T08:30:00Z");
            store
                .insert_message(&serde_json::from_value(value).unwrap())
                .unwrap();
        }
        let result = api
            .list_mentions(InboxFilter {
                channel_id: Some("200".into()),
                limit: 5,
                ..InboxFilter::default()
            })
            .await
            .unwrap();
        assert_eq!(result["mentions"].as_array().unwrap().len(), 3);
        assert_eq!(result["checked"]["messages_classified"], 5);
        assert_eq!(result["checked"]["messages_unresolved"], 0);
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[test]
    fn schema_errors_are_nonretryable_cache_errors() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let sql_error = conn
            .execute("INSERT INTO missing VALUES (1)", [])
            .unwrap_err();
        let rpc = store_error(discord_store::StoreError::Sqlite(sql_error));
        assert_eq!(rpc.code, -32004);
        let payload: Value = serde_json::from_str(&rpc.message).unwrap();
        assert_eq!(payload["error"]["error_source"], "cache");
        assert_eq!(payload["error"]["code"], "CACHE_SCHEMA_MISMATCH");
        assert_eq!(payload["error"]["retryable"], false);
    }

    #[tokio::test]
    async fn coverage_schema_failure_is_reported_beside_the_live_page() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TABLE coverage")
            .unwrap();
        let mock = spawn_mock(VecDeque::from([(200, r#"[{"id":"11","channel_id":"200","author":{"id":"7"},"content":"new","timestamp":"2026-10-07T08:31:00Z"}]"#.into())])).await;
        let (base_api, _) = api_for(&mock.base);
        let api = DaemonApi::new(
            base_api.client,
            Arc::clone(&store),
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            test_ledger(&store),
        );
        let response = crate::rpc::dispatch(
            &api,
            crate::rpc::RpcRequest {
                id: Some(1),
                method: "messages_after".into(),
                params: json!({"channel_id":"200", "after_message_id":"10", "limit":5}),
            },
        )
        .await
        .unwrap();
        let result = response.result.unwrap();
        assert_eq!(result["messages"][0]["id"], "11");
        assert_eq!(result["next_after_message_id"], "11");
        assert_eq!(result["has_more"], false);
        assert_eq!(result["covered_from"], "11");
        assert_eq!(result["covered_to"], "11");
        assert_eq!(result["cache_write"]["code"], "CACHE_SCHEMA_MISMATCH");
        assert_eq!(result["coverage"]["error"]["code"], "CACHE_SCHEMA_MISMATCH");
        assert_eq!(result["coverage"]["error"]["retryable"], false);
    }

    #[tokio::test]
    async fn cache_schema_failure_is_returned_with_rpc_operation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("ALTER TABLE messages RENAME TO messages_moved")
            .unwrap();
        let mock = spawn_mock(VecDeque::new()).await;
        let (base_api, _) = api_for(&mock.base);
        let api = DaemonApi::new(
            base_api.client,
            Arc::clone(&store),
            crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
            test_ledger(&store),
        );
        let response = crate::rpc::dispatch(
            &api,
            crate::rpc::RpcRequest {
                id: Some(1),
                method: "search_messages".into(),
                params: json!({"query":"new"}),
            },
        )
        .await
        .unwrap();
        assert!(response.result.is_none());
        let error = response.error.unwrap();
        assert_eq!(error.code, -32004);
        let payload: Value = serde_json::from_str(&error.message).unwrap();
        assert_eq!(payload["error"]["operation"], "search_messages");
        assert_eq!(payload["error"]["retryable"], false);
        assert_eq!(payload["error"]["code"], "CACHE_SCHEMA_MISMATCH");
    }

    #[tokio::test]
    async fn inbox_snapshot_freezes_pages_and_checks_scope() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let message = |id: &str, content: &str| {
            serde_json::from_value::<Message>(json!({
                "id":id,"channel_id":"200","author":{"id":"99"},
                "content":content,"timestamp":"2026-10-07T08:30:00Z","mentions":[{"id":"7"}]
            }))
            .unwrap()
        };
        store
            .insert_messages(&[message("3", "first"), message("2", "original")])
            .unwrap();
        let filter = InboxFilter {
            channel_id: Some("200".into()),
            limit: 1,
            ..InboxFilter::default()
        };
        let first = api.list_mentions(filter.clone()).await.unwrap();
        assert!(first["snapshot_id"].is_string());
        let cursor = first["next_cursor"].as_str().unwrap().to_owned();
        store
            .insert_messages(&[message("2", "edited"), message("1", "newly cached")])
            .unwrap();
        let second = api
            .list_mentions(InboxFilter {
                next_cursor: Some(cursor.clone()),
                ..filter.clone()
            })
            .await
            .unwrap();
        assert_eq!(second["snapshot_id"], first["snapshot_id"]);
        assert_eq!(second["mentions"][0]["message"]["content"], "original");
        assert_eq!(second["has_more"], false);
        assert_eq!(second["coverage"], first["coverage"]);
        assert!(api
            .list_replies(InboxFilter {
                next_cursor: Some(cursor.clone()),
                ..filter.clone()
            })
            .await
            .is_err());
        assert!(api
            .list_mentions(InboxFilter {
                next_cursor: Some(cursor),
                refresh: true,
                ..filter
            })
            .await
            .is_err());
    }

    #[tokio::test]
    async fn inbox_distinguishes_confirmed_dms_from_unknown_channels() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for (channel_id, kind) in [("200", 1), ("201", 3)] {
            store
                .upsert_channel(
                    &serde_json::from_value(json!({"id":channel_id,"type":kind})).unwrap(),
                )
                .unwrap();
        }
        for (id, channel_id, author_id) in [
            ("1", "200", "99"),
            ("2", "201", "99"),
            ("3", "202", "99"),
            ("4", "200", "7"),
        ] {
            let message: Message = serde_json::from_value(json!({"id":id,"channel_id":channel_id,"author":{"id":author_id},"content":"hi","timestamp":"2026-10-07T08:30:00Z","mentions":[]})).unwrap();
            store.insert_messages(&[message]).unwrap();
        }
        let result = api
            .list_mentions(InboxFilter {
                limit: 10,
                ..InboxFilter::default()
            })
            .await
            .unwrap();
        let entries = result["mentions"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["matched_by"], "group_dm");
        assert_eq!(entries[1]["matched_by"], "dm");
        assert_eq!(
            entries[1]["message_url"],
            "https://discord.com/channels/@me/200/1"
        );
        assert!(
            api.list_replies(InboxFilter::default()).await.unwrap()["mentions"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn synthetic_direct_mention_has_unknown_read_state() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let message: Message = serde_json::from_value(json!({
            "id":"1500000000000000100","channel_id":"1500000000000000200",
            "guild_id":"1500000000000000300","author":{"id":"99","username":"fixture-author"},
            "content":"fixture","timestamp":"2026-10-07T08:30:00Z","mentions":[{"id":"7"}]
        }))
        .unwrap();
        store.insert_messages(&[message]).unwrap();
        let result = api
            .list_mentions(InboxFilter {
                channel_id: Some("1500000000000000200".into()),
                ..InboxFilter::default()
            })
            .await
            .unwrap();
        let entry = &result["mentions"][0];
        assert_eq!(entry["matched_by"], "direct");
        assert_eq!(entry["read_status"], "unknown");
        assert_eq!(entry["message_url"], "https://discord.com/channels/1500000000000000300/1500000000000000200/1500000000000000100");
        assert_eq!(entry["discord_mention_notification_count"], Value::Null);
    }

    #[tokio::test]
    async fn status_pages_are_scoped_bounded_and_do_not_repeat_targets() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let channels: Vec<Channel> = (1..=105)
            .map(|id| {
                serde_json::from_value(json!({"id":id.to_string(),"guild_id":"42","type":0}))
                    .unwrap()
            })
            .collect();
        store
            .begin_account_inventory("7", "fixture-generation", "2026-01-01T00:00:00Z")
            .unwrap();
        store
            .observe_account_targets("7", "fixture-generation", &channels, "2026-01-01T00:00:00Z")
            .unwrap();
        for channel in channels {
            store.upsert_channel(&channel).unwrap();
        }
        let summary = api.get_account_coverage().await.unwrap();
        assert_eq!(summary["coverage"]["targets_total"], 105);
        assert!(summary["coverage"]["targets"]
            .as_array()
            .unwrap()
            .is_empty());
        for mode in ["sync", "coverage"] {
            let mut cursor = None;
            let mut ids = std::collections::HashSet::new();
            loop {
                let params = StatusParams {
                    guild_id: Some("42".into()),
                    include_details: true,
                    limit: Some(20),
                    cursor: cursor.clone(),
                    ..Default::default()
                };
                let result = if mode == "sync" {
                    api.get_sync_status_page(params).await.unwrap()
                } else {
                    api.get_account_coverage_page(params).await.unwrap()
                };
                let report = if mode == "sync" {
                    assert_eq!(result["account_coverage"]["target_scope"]["guild_id"], "42");
                    &result
                } else {
                    &result["coverage"]
                };
                let rows = report[if mode == "sync" {
                    "coverage"
                } else {
                    "targets"
                }]
                .as_array()
                .unwrap();
                assert!(rows.len() <= 20);
                for row in rows {
                    assert!(ids.insert(row["channel_id"].as_str().unwrap().to_owned()));
                }
                cursor = report["next_cursor"].as_str().map(str::to_owned);
                if cursor.is_none() {
                    break;
                }
                let wrong = StatusParams {
                    guild_id: Some("43".into()),
                    cursor: cursor.clone(),
                    ..Default::default()
                };
                assert!(if mode == "sync" {
                    api.get_sync_status_page(wrong).await
                } else {
                    api.get_account_coverage_page(wrong).await
                }
                .is_err());
            }
            assert_eq!(ids.len(), 105);
        }
    }

    #[tokio::test]
    async fn live_read_state_page_sum_is_not_scope_total() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for id in ["200", "201"] {
            store
                .upsert_channel(
                    &serde_json::from_value(json!({"id":id,"guild_id":"42","type":0})).unwrap(),
                )
                .unwrap();
        }
        let at = Utc::now().to_rfc3339();
        let observation=serde_json::from_value(json!({"account_user_id":"7","observed_at":at,"version":"42","partial":false,"inventory_complete":false,"read_states":[{"channel_id":"200","discord_mention_count":3,"observed_at":at,"availability":"available","source":"discord_gateway_ready"}],"channels":[]})).unwrap();
        super::retain_account_observation(&store, &observation).unwrap();
        let result = api
            .get_read_state(ReadStateParams {
                pagination_mode: Some("live".into()),
                guild_id: Some("42".into()),
                limit: Some(1),
                refresh: false,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(result["counts"]["observed_mention_sum"], 3);
        assert!(result["has_more"].as_bool().unwrap());
        assert!(result["counts"]["discord_scope_mention_total"].is_null());
        assert_eq!(result["counts"]["basis"], "returned_live_page_at_as_of");
    }

    #[tokio::test]
    async fn status_defaults_to_summary_and_cached_guild_read_state_is_unknown() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        for id in 1..=100 {
            store
                .upsert_channel(
                    &serde_json::from_value(json!({"id":id.to_string(),"guild_id":"42","type":0}))
                        .unwrap(),
                )
                .unwrap();
        }
        let status = api.get_sync_status().await.unwrap();
        assert_eq!(status["channels_tracked"], 100);
        assert!(status["coverage"].as_array().unwrap().is_empty());
        let state = api
            .get_read_state(ReadStateParams {
                pagination_mode: Some("live".into()),
                guild_id: Some("42".into()),
                refresh: false,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(state["read_state"].as_array().unwrap().len(), 50);
        assert_eq!(state["read_state"][0]["availability"], "unobserved");
        assert!(state["has_more"].as_bool().unwrap());
        assert_eq!(state["complete"], false);
        let cursor = state["next_cursor"].as_str().unwrap().to_owned();
        store
            .begin_account_inventory("7", "fixture-generation", "2026-01-01T00:00:00Z")
            .unwrap();
        let channels: Vec<Channel> = (1..=100)
            .map(|id| {
                serde_json::from_value(json!({"id":id.to_string(),"guild_id":"42","type":0}))
                    .unwrap()
            })
            .collect();
        store
            .observe_account_targets("7", "fixture-generation", &channels, "2026-01-01T00:00:00Z")
            .unwrap();
        assert!(api
            .get_read_state(ReadStateParams {
                pagination_mode: Some("live".into()),
                guild_id: Some("42".into()),
                refresh: false,
                cursor: Some(cursor),
                ..Default::default()
            })
            .await
            .is_err());
    }

    #[tokio::test]
    async fn inbox_scans_beyond_200_rows_and_pages_without_claiming_zero() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        let messages: Vec<Message> = (1..=205)
            .map(|id| {
                serde_json::from_value(json!({
                    "id":id.to_string(), "channel_id":"200", "author":{"id":"99"},
                    "content":"hello", "timestamp":"2026-10-07T08:30:00Z",
                    "mentions": if id <= 2 { json!([{"id":"7"}]) } else { json!([]) }
                }))
                .unwrap()
            })
            .collect();
        store.insert_messages(&messages).unwrap();
        let filter = InboxFilter {
            guild_id: None,
            channel_id: Some("200".into()),
            after: Some("2026-10-07T08:00:00Z".into()),
            before: Some("2026-10-07T09:00:00Z".into()),
            limit: 1,
            refresh: false,
            next_cursor: None,
        };
        let first = api.list_mentions(filter.clone()).await.unwrap();
        assert_eq!(first["mentions"][0]["message"]["id"], "2");
        assert!(first["next_cursor"].as_str().unwrap().contains(':'));
        assert_eq!(first["checked"]["messages_classified"], 205);
        let second = api
            .list_mentions(InboxFilter {
                next_cursor: Some(first["next_cursor"].as_str().unwrap().into()),
                ..filter.clone()
            })
            .await
            .unwrap();
        assert_eq!(second["mentions"][0]["message"]["id"], "1");
        assert_eq!(second["has_more"], false);
        let outside = api
            .list_mentions(InboxFilter {
                after: Some("2026-10-07T09:00:00Z".into()),
                before: None,
                ..filter
            })
            .await
            .unwrap();
        assert_eq!(outside["checked"]["messages_classified"], 0);
        assert_eq!(outside["checked"]["messages_requiring_refetch"], 0);
        assert_eq!(outside["coverage"]["complete"], false);
    }

    #[tokio::test]
    async fn list_guilds_is_get_only_and_cached() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"42","name":"Example Guild"}]"#.to_string(),
        )]))
        .await;
        let (api, store) = api_for(&mock.base);

        let result = api.list_guilds().await.unwrap();
        let text = serde_json::to_string(&result).unwrap();
        assert!(text.contains("Example Guild"));
        assert!(
            !text.contains(SECRET),
            "response must not contain the token"
        );

        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0].starts_with("GET "),
            "only GET may reach Discord, got: {}",
            requests[0]
        );
        assert!(requests[0].contains("/users/@me/guilds"));

        let cached = store.guilds().unwrap();
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].name, "Example Guild");
    }

    /// A file cache next to an external connection that can sabotage its schema.
    fn sabotaged_cache(sql: &str) -> (tempfile::TempDir, Arc<discord_store::Store>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(discord_store::Store::open(&path).unwrap());
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
        (dir, store)
    }

    fn rejecting_inserts(table: &str, condition: &str) -> String {
        format!(
            "CREATE TRIGGER reject_{table} BEFORE INSERT ON {table} WHEN {condition} \
             BEGIN SELECT RAISE(ABORT, 'rejected'); END;"
        )
    }

    #[tokio::test]
    async fn live_reads_report_their_cache_writes() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"42","name":"Saved"},{"id":"43","name":"Rejected"}]"#.to_string(),
        )]))
        .await;
        let (_dir, store) = sabotaged_cache(&rejecting_inserts("guilds", "NEW.id = '43'"));
        let api = api_with_store(&mock.base, store);
        let result = api.list_guilds().await.unwrap();
        assert_eq!(result["guilds"].as_array().unwrap().len(), 2);
        assert_eq!(result["cache_write"]["status"], "partial");
        assert_eq!(result["cache_write"]["code"], "CACHE_SQLITE_ERROR");
        assert_eq!(result["cache_write"]["retryable"], false);
        assert_eq!(result["cache_write"]["saved"], 1);
        assert_eq!(result["cache_write"]["failed"], 1);

        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"42","name":"Saved"}]"#.to_string(),
        )]))
        .await;
        let (api, _store) = api_for(&mock.base);
        let result = api.list_guilds().await.unwrap();
        assert_eq!(
            result["cache_write"],
            json!({"status": "ok", "code": null, "retryable": false})
        );
    }

    #[tokio::test]
    async fn guilds_that_abort_their_batch_report_failed_and_leave_nothing_saved() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"42","name":"First"},{"id":"43","name":"Aborts"}]"#.to_string(),
        )]))
        .await;
        let (_dir, store) = sabotaged_cache(
            "CREATE TRIGGER overflow_guild BEFORE INSERT ON guilds WHEN NEW.id = '43' \
             BEGIN SELECT abs(-9223372036854775808); END;",
        );
        let api = api_with_store(&mock.base, Arc::clone(&store));
        let result = api.list_guilds().await.unwrap();
        assert_eq!(result["guilds"].as_array().unwrap().len(), 2);
        assert_eq!(result["cache_write"]["status"], "failed");
        assert!(store.guilds().unwrap().is_empty());
    }

    const THREAD_JSON: &str =
        r#"{"id":"300","type":11,"guild_id":"42","parent_id":"200","name":"t"}"#;
    const THREAD_PAGE: &str = r#"[{"id":"10","channel_id":"300","author":{"id":"7","username":"alice"},"content":"hi","timestamp":"2026-10-05T00:00:00.000000+00:00"}]"#;

    async fn read_thread_against(sabotage: &str) -> Value {
        let mock = spawn_mock(VecDeque::from([
            (200, THREAD_JSON.to_string()),
            (200, THREAD_PAGE.to_string()),
        ]))
        .await;
        let (_dir, store) = sabotaged_cache(sabotage);
        let api = api_with_store(&mock.base, store);
        api.read_thread(ThreadParams {
            thread_id: "300".into(),
            limit: 50,
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_thread_whose_messages_cannot_be_cached_is_still_returned() {
        for sabotage in [
            rejecting_inserts("messages", "1"),
            rejecting_inserts("coverage", "1"),
        ] {
            let result = read_thread_against(&sabotage).await;
            assert_eq!(result["thread"]["id"], "300");
            assert_eq!(result["messages"][0]["id"], "10", "{sabotage}");
            assert_eq!(
                result["cache_write"],
                json!({"status": "partial", "code": "CACHE_SQLITE_ERROR",
                    "retryable": false, "saved": 1, "failed": 1}),
                "{sabotage}"
            );
        }
        let nothing = format!(
            "{}{}",
            rejecting_inserts("channels", "1"),
            rejecting_inserts("messages", "1")
        );
        let result = read_thread_against(&nothing).await;
        assert_eq!(result["messages"][0]["id"], "10");
        assert_eq!(result["cache_write"]["status"], "failed");
        let result = read_thread_against("").await;
        assert_eq!(result["cache_write"]["status"], "ok");
    }

    const PAGE_200: &str = r#"[{"id":"10","channel_id":"200","author":{"id":"7","username":"alice"},"content":"live","timestamp":"2026-10-05T00:00:00.000000+00:00"}]"#;

    #[tokio::test]
    async fn live_pages_are_returned_when_caching_them_fails() {
        let mock = spawn_mock(VecDeque::from([(200, PAGE_200.to_string())])).await;
        let (_dir, store) = sabotaged_cache(&rejecting_inserts("messages", "1"));
        let api = api_with_store(&mock.base, store);
        let result = api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert_eq!(result["source"], "discord");
        assert_eq!(result["messages"][0]["content"], "live");
        assert_eq!(result["cache_write"]["status"], "failed");
        assert_eq!(result["cache_write"]["code"], "CACHE_SQLITE_ERROR");

        let mock = spawn_mock(VecDeque::from([(200, PAGE_200.to_string())])).await;
        let (_dir, store) = sabotaged_cache(&rejecting_inserts("coverage", "1"));
        let api = api_with_store(&mock.base, Arc::clone(&store));
        let result = api
            .messages_before(BeforeParams {
                channel_id: "200".into(),
                before_message_id: "11".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert_eq!(result["messages"][0]["content"], "live");
        assert_eq!(result["cache_write"]["status"], "failed");
        assert!(
            store.get_message("10").unwrap().is_none(),
            "page and coverage are saved together"
        );

        let mock = spawn_mock(VecDeque::from([(200, PAGE_200.to_string())])).await;
        let (api, _store) = api_for(&mock.base);
        let result = api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert_eq!(
            result["cache_write"],
            json!({"status": "ok", "code": null, "retryable": false})
        );
    }

    #[tokio::test]
    async fn messages_after_reports_unreadable_coverage_with_the_live_page() {
        let mock = spawn_mock(VecDeque::from([(200, "[]".to_string())])).await;
        let (_dir, store) = sabotaged_cache("ALTER TABLE coverage RENAME TO coverage_moved;");
        let api = api_with_store(&mock.base, store);
        let result = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "10".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert_eq!(result["source"], "discord");
        assert_eq!(result["next_after_message_id"], "10");
        assert_eq!(result["cache_write"]["status"], "ok");
        assert!(result["coverage"]["ranges"].is_null());
        assert_eq!(result["coverage"]["complete"], false);
        assert!(
            result["coverage"]["error"]["code"]
                .as_str()
                .is_some_and(|code| code.starts_with("CACHE_")),
            "{}",
            result["coverage"]
        );
    }

    #[tokio::test]
    async fn message_context_reports_the_cache_writes_of_each_part() {
        let message = r#"{"id":"100","channel_id":"200","author":{"id":"7","username":"alice"},"content":"target","timestamp":"2026-10-05T00:00:00.000000+00:00"}"#;
        let before = r#"[{"id":"99","channel_id":"200","author":{"id":"7","username":"alice"},"content":"older","timestamp":"2026-10-04T00:00:00.000000+00:00"}]"#;
        let after = r#"[{"id":"101","channel_id":"200","author":{"id":"7","username":"alice"},"content":"newer","timestamp":"2026-10-06T00:00:00.000000+00:00"}]"#;
        let mock = spawn_mock(VecDeque::from([
            (200, format!("[{message}]")),
            (200, before.to_string()),
            (200, after.to_string()),
        ]))
        .await;
        let (_dir, store) = sabotaged_cache(&rejecting_inserts("messages", "NEW.id = '101'"));
        let api = api_with_store(&mock.base, store);
        let result = api
            .message_context(ContextParams {
                channel_id: "200".into(),
                message_id: "100".into(),
                before: 5,
                after: 5,
            })
            .await
            .unwrap();
        assert_eq!(result["source"], "discord");
        assert_eq!(result["after"][0]["content"], "newer");
        assert_eq!(result["cache_write"]["status"], "partial");
        assert_eq!(result["cache_write"]["saved"], 2);
        assert_eq!(result["cache_write"]["failed"], 1);
    }

    #[tokio::test]
    async fn refreshing_search_reports_its_cache_write_instead_of_failing() {
        let mock = spawn_mock(VecDeque::from([(200, PAGE_200.to_string())])).await;
        let (_dir, store) = sabotaged_cache(&rejecting_inserts("messages", "NEW.id = '10'"));
        let cached: Message = serde_json::from_value(json!({"id":"5","channel_id":"200",
            "author":{"id":"7","username":"alice"},"content":"live earlier",
            "timestamp":"2026-10-04T00:00:00.000000+00:00"}))
        .unwrap();
        store.insert_message(&cached).unwrap();
        let api = api_with_store(&mock.base, store);
        let search: SearchParams =
            serde_json::from_value(json!({"query":"live","channel_id":"200","refresh":true}))
                .unwrap();
        let result = api.search_messages(search).await.unwrap();
        assert_eq!(result["source"], "local-fts");
        assert_eq!(result["cache_write"]["status"], "failed");
        let hits: Vec<&str> = result["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["message"]["id"].as_str().unwrap())
            .collect();
        assert_eq!(hits, ["5"]);

        let search: SearchParams =
            serde_json::from_value(json!({"query":"live","channel_id":"200"})).unwrap();
        let result = api.search_messages(search).await.unwrap();
        assert!(result["cache_write"].is_null());
    }

    #[tokio::test]
    async fn non_numeric_page_cursors_are_rejected_before_any_request() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _store) = api_for(&mock.base);
        let error = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "18446744073709551616".into(),
                limit: 50,
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, -32602);
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn live_pages_of_another_channel_are_invalid_responses() {
        let mock = spawn_mock(VecDeque::from([(200, PAGE_200.to_string())])).await;
        let (api, store) = api_for(&mock.base);
        let error = api
            .recent_messages(ChannelParams {
                channel_id: "201".into(),
                limit: 50,
            })
            .await
            .unwrap_err();
        assert_eq!(error.data.unwrap()["error"]["code"], "invalid_response");
        assert!(store.get_message("10").unwrap().is_none());
    }

    #[tokio::test]
    async fn a_thread_whose_channel_cannot_be_cached_is_still_returned() {
        let mock = spawn_mock(VecDeque::from([
            (
                200,
                r#"{"id":"300","type":11,"guild_id":"42","parent_id":"200","name":"t"}"#
                    .to_string(),
            ),
            (
                200,
                r#"[{"id":"10","channel_id":"300","author":{"id":"7","username":"alice"},"content":"hi","timestamp":"2026-10-05T00:00:00.000000+00:00"}]"#
                    .to_string(),
            ),
        ]))
        .await;
        let (_dir, store) = sabotaged_cache(&rejecting_inserts("channels", "1"));
        let api = api_with_store(&mock.base, store);
        let result = api
            .read_thread(ThreadParams {
                thread_id: "300".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert_eq!(result["thread"]["id"], "300");
        assert_eq!(result["messages"].as_array().unwrap().len(), 1);
        assert_eq!(result["cache_write"]["status"], "partial");
        assert_eq!(result["cache_write"]["code"], "CACHE_SQLITE_ERROR");
        assert_eq!(result["cache_write"]["saved"], 1);
        assert_eq!(result["cache_write"]["failed"], 1);
    }

    fn full_page(count: u64, below: u64) -> String {
        let messages: Vec<_> = (1..=count)
            .map(|n| json!({"id":(below - n).to_string(),"channel_id":"200","author":{"id":"7","username":"alice"},"content":"hi","timestamp":"2026-10-05T00:00:00.000000+00:00"}))
            .collect();
        serde_json::to_string(&messages).unwrap()
    }

    #[tokio::test]
    async fn live_message_reads_never_ask_for_more_than_fifty() {
        let mock = spawn_mock(VecDeque::from([
            (200, full_page(50, 1000)),
            (200, full_page(50, 950)),
            (200, "[]".into()),
            (200, "[]".into()),
            (200, "[]".into()),
        ]))
        .await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        api.recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 100,
        })
        .await
        .unwrap();
        api.messages_before(BeforeParams {
            channel_id: "200".into(),
            before_message_id: "951".into(),
            limit: 100,
        })
        .await
        .unwrap();
        // A full page of 50 for a caller who asked 100 is not the channel's start.
        assert_eq!(
            store.channel_sync("200").unwrap().unwrap().backfill,
            "partial"
        );
        let thread: ThreadParams = serde_json::from_value(json!({"thread_id":"200"})).unwrap();
        assert_eq!(thread.limit, 50);
        api.list_mentions(InboxFilter {
            channel_id: Some("200".into()),
            limit: 5,
            refresh: true,
            ..Default::default()
        })
        .await
        .unwrap();
        api.messages_after(AfterParams {
            channel_id: "200".into(),
            after_message_id: "900".into(),
            limit: 100,
        })
        .await
        .unwrap();
        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(
            requests,
            [
                "GET /channels/200/messages?limit=50 HTTP/1.1",
                "GET /channels/200/messages?before=951&limit=50 HTTP/1.1",
                "GET /channels/200/messages?limit=50 HTTP/1.1",
                "GET /channels/200/messages?after=900&limit=50 HTTP/1.1",
            ]
        );
    }

    fn search_hit(id: &str) -> String {
        format!(
            r#"{{"total_results":60,"messages":[[{{"id":"{id}","channel_id":"200","author":{{"id":"7","username":"alice"}},"content":"fixture","timestamp":"2026-10-05T00:00:00.000000+00:00"}}]]}}"#
        )
    }

    #[tokio::test]
    async fn server_channel_search_uses_the_guild_route_and_steps_by_pages_of_25() {
        let mock = spawn_mock(VecDeque::from([
            (200, search_hit("10")),
            (200, search_hit("9")),
        ]))
        .await;
        let (api, store) = api_for(&mock.base);
        store
            .upsert_channel(&Channel {
                id: "200".into(),
                guild_id: Some("42".into()),
                kind: 0,
                ..Default::default()
            })
            .unwrap();
        let search = |cursor: Option<&str>| -> SearchParams {
            serde_json::from_value(
                json!({"query":"fixture","channel_id":"200","limit":5,"next_cursor":cursor}),
            )
            .unwrap()
        };
        let first = api.search_server_side(search(None)).await.unwrap();
        assert_eq!(first["results"].as_array().unwrap().len(), 1);
        assert_eq!(first["next_cursor"], "25");
        assert_eq!(first["has_more"], true);
        let second = api.search_server_side(search(Some("25"))).await.unwrap();
        assert_eq!(second["next_cursor"], "50");
        assert_eq!(
            *mock.requests.lock().unwrap(),
            [
                "GET /guilds/42/messages/search?content=fixture&channel_id=200&sort_by=timestamp&sort_order=desc&offset=0 HTTP/1.1",
                "GET /guilds/42/messages/search?content=fixture&channel_id=200&sort_by=timestamp&sort_order=desc&offset=25 HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn private_channel_search_keeps_the_channel_route() {
        let mock = spawn_mock(VecDeque::from([(200, search_hit("10"))])).await;
        let (api, store) = api_for(&mock.base);
        store
            .upsert_channel(&Channel {
                id: "200".into(),
                kind: 1,
                ..Default::default()
            })
            .unwrap();
        let search: SearchParams = serde_json::from_value(
            json!({"query":"fixture","channel_id":"200","sort":"timestamp","sort_order":"asc"}),
        )
        .unwrap();
        api.search_server_side(search).await.unwrap();
        assert_eq!(
            *mock.requests.lock().unwrap(),
            ["GET /channels/200/messages/search?content=fixture&sort_by=timestamp&sort_order=asc&offset=0 HTTP/1.1"]
        );
    }

    #[tokio::test]
    async fn search_of_an_unknown_channel_looks_it_up_once_then_routes_it() {
        let mock = spawn_mock(VecDeque::from([
            (200, r#"{"id":"200","guild_id":"42","type":11}"#.into()),
            (200, search_hit("10")),
            (200, search_hit("10")),
        ]))
        .await;
        let (api, _) = api_for(&mock.base);
        let search: SearchParams =
            serde_json::from_value(json!({"query":"fixture","channel_id":"200"})).unwrap();
        api.search_server_side(search.clone()).await.unwrap();
        api.search_server_side(search).await.unwrap();
        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert_eq!(requests[0], "GET /channels/200 HTTP/1.1");
        for request in &requests[1..] {
            assert!(
                request.starts_with("GET /guilds/42/messages/search?"),
                "{request}"
            );
        }
    }

    #[tokio::test]
    async fn search_refuses_an_order_the_web_client_never_sends() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        for (sort, order) in [
            ("relevance", "asc"),
            ("author", "desc"),
            ("timestamp", "up"),
        ] {
            let search: SearchParams = serde_json::from_value(
                json!({"query":"fixture","channel_id":"200","sort":sort,"sort_order":order}),
            )
            .unwrap();
            let error = api.search_server_side(search).await.unwrap_err();
            assert_eq!(error.code, -32602, "{sort}/{order}");
        }
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn server_side_search_hits_are_returned_when_caching_them_fails() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"{"total_results":1,"messages":[[{"id":"10","channel_id":"200","author":{"id":"7","username":"alice"},"content":"fixture","timestamp":"2026-10-05T00:00:00.000000+00:00"}]]}"#
                .to_string(),
        )]))
        .await;
        let (_dir, store) = sabotaged_cache(&rejecting_inserts("messages", "1"));
        store
            .upsert_channel(&Channel {
                id: "200".into(),
                kind: 1,
                ..Default::default()
            })
            .unwrap();
        let api = api_with_store(&mock.base, store);
        let search: SearchParams =
            serde_json::from_value(json!({"query":"fixture","channel_id":"200"})).unwrap();
        let result = api.search_server_side(search).await.unwrap();
        assert_eq!(result["results"].as_array().unwrap().len(), 1);
        assert_eq!(result["cache_write"]["status"], "failed");
    }

    #[tokio::test]
    async fn scoped_local_search_reports_unreadable_coverage_instead_of_none() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (_dir, store) = sabotaged_cache("ALTER TABLE coverage RENAME TO coverage_moved;");
        let api = api_with_store(&mock.base, store);
        let search: SearchParams =
            serde_json::from_value(json!({"query":"fixture","channel_id":"200"})).unwrap();
        let result = api.search_messages(search).await.unwrap();
        assert!(result["coverage"]["from"].is_null());
        assert!(
            result["coverage"]["error"]["code"]
                .as_str()
                .is_some_and(|code| code.starts_with("CACHE_")),
            "{}",
            result["coverage"]
        );
        assert!(result["coverage"]["error"]["retryable"].is_boolean());

        let (api, _store) = api_for(&mock.base);
        let search: SearchParams =
            serde_json::from_value(json!({"query":"fixture","channel_id":"200"})).unwrap();
        let result = api.search_messages(search).await.unwrap();
        assert_eq!(result["coverage"], json!({"from": null, "to": null}));
    }

    #[tokio::test]
    async fn an_identical_page_read_within_the_window_sends_nothing() {
        let mock = spawn_routed_mock(Arc::new(|_line: String| {
            Box::pin(async {
                (
                    200,
                    r#"[{"id":"10","channel_id":"200","author":{"id":"7","username":"alice"},"content":"hi","timestamp":"2026-10-05T00:00:00.000000+00:00"}]"#
                        .to_string(),
                )
            })
        }))
        .await;
        let (api, _) = api_for(&mock.base);
        let sent = || mock.requests.lock().unwrap().len();
        let recent = || {
            api.recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 50,
            })
        };
        let first = recent().await.unwrap();
        assert_eq!(first["source"], "discord");
        let again = recent().await.unwrap();
        assert_eq!(sent(), 1);
        assert_eq!(again["source"], "cache", "{again}");
        assert_eq!(again["stale"], false);
        assert_eq!(again["cache_reason"], "answered_within_window");
        assert!(again["answered_ms_ago"].as_u64().unwrap() < 10_000);
        assert_eq!(again["messages"], first["messages"]);

        let smaller = api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 20,
            })
            .await
            .unwrap();
        assert_eq!(smaller["source"], "discord");
        assert_eq!(sent(), 2);
        for _ in 0..2 {
            api.messages_before(BeforeParams {
                channel_id: "200".into(),
                before_message_id: "11".into(),
                limit: 50,
            })
            .await
            .unwrap();
            api.messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "9".into(),
                limit: 50,
            })
            .await
            .unwrap();
        }
        assert_eq!(sent(), 4);
    }

    #[tokio::test]
    async fn recent_messages_are_cached_and_searchable() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"10","channel_id":"200","guild_id":"42","author":{"id":"7","username":"alice"},"content":"会議予定の準備をしています","timestamp":"2026-10-05T00:00:00.000000+00:00"}]"#
                .to_string(),
        )]))
        .await;
        let (api, _store) = api_for(&mock.base);

        let result = api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert!(serde_json::to_string(&result).unwrap().contains("会議予定"));

        let search = api
            .search_messages(SearchParams {
                query: "会議予定".into(),
                guild_id: Some("42".into()),
                channel_id: None,
                author_id: None,
                after: None,
                before: None,
                limit: 50,
                refresh: false,
                offset: 0,
                next_cursor: None,
                sort: None,
                sort_order: None,
            })
            .await
            .unwrap();
        let text = serde_json::to_string(&search).unwrap();
        assert!(text.contains("会議予定の準備"), "search must hit the cache");
        assert!(text.contains("local-fts"));
        assert!(!text.contains(SECRET));
    }

    #[tokio::test]
    async fn message_context_fetches_before_and_after() {
        let message = r#"{"id":"100","channel_id":"200","author":{"id":"7","username":"alice"},"content":"target","timestamp":"2026-10-05T00:00:00.000000+00:00"}"#;
        let before = r#"[{"id":"98","channel_id":"200","author":{"id":"7","username":"alice"},"content":"older two","timestamp":"2026-10-04T00:00:00.000000+00:00"},{"id":"99","channel_id":"200","author":{"id":"7","username":"alice"},"content":"older one","timestamp":"2026-10-04T01:00:00.000000+00:00"}]"#;
        let after = r#"[{"id":"101","channel_id":"200","author":{"id":"7","username":"alice"},"content":"newer one","timestamp":"2026-10-06T00:00:00.000000+00:00"}]"#;
        let mock = spawn_mock(VecDeque::from([
            (200, format!("[{message}]")),
            (200, before.to_string()),
            (200, after.to_string()),
        ]))
        .await;
        let (api, _store) = api_for(&mock.base);

        let context = api
            .message_context(ContextParams {
                channel_id: "200".into(),
                message_id: "100".into(),
                before: 20,
                after: 20,
            })
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::to_value(&context).unwrap();
        assert_eq!(value["message"]["content"], "target");
        assert_eq!(value["before"][0]["content"], "older two");
        assert_eq!(value["before"][1]["content"], "older one");
        assert_eq!(value["after"][0]["content"], "newer one");

        let requests = mock.requests.lock().unwrap().clone();
        assert!(requests.iter().all(|r| r.starts_with("GET ")));
        assert!(requests[0].contains("around=100"));
    }

    #[tokio::test]
    async fn messages_before_paging_uses_before_param() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"9","channel_id":"200","author":{"id":"7","username":"alice"},"content":"old","timestamp":"2026-10-04T00:00:00.000000+00:00"}]"#.to_string(),
        )]))
        .await;
        let (api, _store) = api_for(&mock.base);

        let result = api
            .messages_before(BeforeParams {
                channel_id: "200".into(),
                before_message_id: "10".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert!(serde_json::to_string(&result).unwrap().contains("old"));

        let requests = mock.requests.lock().unwrap().clone();
        assert!(requests[0].contains("before=10") || requests[0].contains("before=10&"));
    }

    #[tokio::test]
    async fn get_message_returns_normalized_view() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"10","channel_id":"200","guild_id":"42","author":{"id":"7","username":"alice"},"content":"hello","timestamp":"2026-10-05T00:00:00.000000+00:00","attachments":[{"id":"a","filename":"x.png","url":"https://cdn/x.png","size":10,"content_type":"image/png"}]}]"#.to_string(),
        )]))
        .await;
        let (api, _store) = api_for(&mock.base);

        let result = api
            .get_message(MessageParams {
                channel_id: "200".into(),
                message_id: "10".into(),
            })
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::to_value(&result).unwrap();
        assert_eq!(value["message"]["author"]["name"], "alice");
        assert_eq!(value["message"]["attachments"][0]["filename"], "x.png");
        assert!(!serde_json::to_string(&result).unwrap().contains(SECRET));
    }

    #[tokio::test]
    async fn get_message_errors_distinguish_bot_only_permissions_and_unobserved() {
        for (status, body, expected) in [
            (403, r#"{"code":20002,"message":"bot only"}"#, "bot_only"),
            (
                403,
                r#"{"code":50013,"message":"missing permissions"}"#,
                "forbidden",
            ),
            (200, "[]", "message_not_observed"),
        ] {
            let mock = spawn_mock(VecDeque::from([(status, body.into())])).await;
            let (api, store) = api_for(&mock.base);
            let error = api
                .get_message(MessageParams {
                    channel_id: "200".into(),
                    message_id: "10".into(),
                })
                .await
                .unwrap_err();
            assert_eq!(error.data.as_ref().unwrap()["error"]["code"], expected);
            assert_eq!(error.data.as_ref().unwrap()["error"]["retryable"], false);
            assert!(store.deletions_after("200", None, 100).unwrap().is_empty());
            assert!(mock
                .requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.starts_with("GET ")));
        }
    }

    #[tokio::test]
    async fn reply_lookup_distinguishes_bot_only_permissions_and_unobserved() {
        for (status, body, expected) in [
            (403, r#"{"code":20002,"message":"bot only"}"#, "bot_only"),
            (
                403,
                r#"{"code":50013,"message":"missing permissions"}"#,
                "forbidden",
            ),
            (200, "[]", "not_observed"),
        ] {
            let mock = spawn_mock(VecDeque::from([
                (200, r#"[{"id":"10","channel_id":"200","type":19,"timestamp":"2026-10-07T08:30:00Z","message_reference":{"message_id":"9","channel_id":"200"}}]"#.into()),
                (status, body.into()),
            ])).await;
            let (api, store) = api_for(&mock.base);
            let result = api
                .get_message(MessageParams {
                    channel_id: "200".into(),
                    message_id: "10".into(),
                })
                .await
                .unwrap();
            assert_eq!(result["message"]["reply_to"]["status"], expected);
            assert!(store.deletions_after("200", None, 100).unwrap().is_empty());
            assert!(mock.requests.lock().unwrap()[1].contains("around=9"));
        }
    }

    #[tokio::test]
    async fn explicit_null_reply_is_deleted_without_another_request() {
        let mock = spawn_mock(VecDeque::from([(200,
            r#"[{"id":"10","channel_id":"200","type":19,"timestamp":"2026-10-07T08:30:00Z","message_reference":{"message_id":"9","channel_id":"200"},"referenced_message":null}]"#.into())])).await;
        let (api, _) = api_for(&mock.base);
        let result = api
            .get_message(MessageParams {
                channel_id: "200".into(),
                message_id: "10".into(),
            })
            .await
            .unwrap();
        assert_eq!(result["message"]["reply_to"]["status"], "deleted");
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn debug_output_redacts_the_credential() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _store) = api_for(&mock.base);
        let dump = format!("{api:?}");
        assert!(!dump.contains(SECRET));
        assert!(dump.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn messages_after_uses_after_query_param() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"11","channel_id":"200","author":{"id":"7","username":"alice"},"content":"newer","timestamp":"2026-10-05T00:00:00.000000+00:00"}]"#.to_string(),
        )]))
        .await;
        let (api, _store) = api_for(&mock.base);

        let result = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "10".into(),
                limit: 50,
            })
            .await
            .unwrap();
        assert!(serde_json::to_string(&result).unwrap().contains("newer"));

        let requests = mock.requests.lock().unwrap().clone();
        assert!(
            requests[0].contains("after=10"),
            "must page with after=, got: {}",
            requests[0]
        );
        assert!(!requests[0].contains("before="));
    }

    #[tokio::test]
    async fn empty_after_page_does_not_loop_with_zero_direct_limit() {
        let mock = spawn_mock(VecDeque::from([(200, "[]".into())])).await;
        let (api, _) = api_for(&mock.base);
        let result = api
            .messages_after(AfterParams {
                channel_id: "200".into(),
                after_message_id: "10".into(),
                limit: 0,
            })
            .await
            .unwrap();
        assert_eq!(result["has_more"], false);
    }

    #[tokio::test]
    async fn recent_messages_records_coverage() {
        let mock = spawn_mock(VecDeque::from([(
            200,
            r#"[{"id":"10","channel_id":"200","author":{"id":"7","username":"alice"},"content":"one","timestamp":"2026-10-05T00:00:00.000000+00:00"},{"id":"20","channel_id":"200","author":{"id":"7","username":"alice"},"content":"two","timestamp":"2026-10-05T01:00:00.000000+00:00"}]"#.to_string(),
        )]))
        .await;
        let (api, store) = api_for(&mock.base);

        api.recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 50,
        })
        .await
        .unwrap();

        let coverage = store.coverage("200").unwrap();
        assert!(
            !coverage.is_empty(),
            "record_coverage must leave a coverage range"
        );
        assert_eq!(coverage[0].from_id, "10");
        assert_eq!(coverage[0].to_id, "20");
        let sync = store.channel_sync("200").unwrap().unwrap();
        assert_eq!(sync.last_synced_message_id.as_deref(), Some("20"));
    }

    #[tokio::test]
    async fn get_message_raw_returns_raw_and_normalized() {
        let raw = r#"{"id":"10","channel_id":"200","guild_id":"42","author":{"id":"7","username":"alice"},"content":"hello","timestamp":"2026-10-05T00:00:00.000000+00:00","custom_field":"kept"}"#;
        let mock = spawn_mock(VecDeque::from([(200, format!("[{raw}]"))])).await;
        let (api, _store) = api_for(&mock.base);

        let result = api
            .get_message_raw(MessageParams {
                channel_id: "200".into(),
                message_id: "10".into(),
            })
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::to_value(&result).unwrap();
        // Raw is verbatim: unknown fields survive.
        assert_eq!(value["raw"]["custom_field"], "kept");
        assert_eq!(value["raw"]["content"], "hello");
        // Normalized view is present and typed.
        assert_eq!(value["normalized"]["author"]["name"], "alice");
        assert_eq!(value["normalized"]["content_kind"], "text");
        assert!(value["fields_present"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "custom_field"));
        assert_eq!(
            value["operation"],
            "GET /channels/200/messages?limit=1&around=10"
        );
        assert!(!serde_json::to_string(&result).unwrap().contains(SECRET));
    }

    #[tokio::test]
    async fn list_threads_with_channel_id_hits_channel_threads_endpoint() {
        let thread = r#"{"threads":[{"id":"300","guild_id":"42","name":"topic-a","type":11,"parent_id":"200","message_count":3,"member_count":2,"thread_metadata":{"archived":false,"locked":false}}],"has_more":false}"#;
        let mock = spawn_mock(VecDeque::from([
            (200, r#"{"id":"200","guild_id":"42","type":0}"#.into()),
            (200, thread.to_string()),
        ]))
        .await;
        let (api, store) = api_for(&mock.base);

        let result = api
            .list_threads(ThreadsParams {
                guild_id: None,
                channel_id: Some("200".into()),
                filter: None,
                include_archived: None,
                limit: 1,
                cursor: None,
            })
            .await
            .unwrap();
        let text = serde_json::to_string(&result).unwrap();
        assert!(text.contains("topic-a"));
        assert_eq!(result["effective_limit"], 25);
        assert_eq!(
            result["coverage"]["reasons"],
            json!(["active_threads_not_listed"])
        );

        let requests = mock.requests.lock().unwrap().clone();
        assert!(
            requests[1].contains("/channels/200/threads/search"),
            "must hit the per-channel thread listing, got: {}",
            requests[1]
        );
        assert!(
            !requests[1].contains("/threads/active"),
            "must not use the bot-only active-threads endpoint, got: {}",
            requests[1]
        );
        assert_eq!(
            requests[1],
            "GET /channels/200/threads/search?archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset=0 HTTP/1.1"
        );
        // Threads are cached.
        let cached = store.channel_sync("300");
        assert!(cached.is_ok());
    }

    #[tokio::test]
    async fn list_threads_refuses_active_threads_without_a_request() {
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, _) = api_for(&mock.base);
        let error = api
            .list_threads(ThreadsParams {
                channel_id: Some("200".into()),
                filter: Some("active".into()),
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(error.data.unwrap()["error"]["code"], "unsupported_filter");
        assert!(mock.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn list_threads_reports_unsupported_parent_kind_before_search() {
        let mock = spawn_mock(VecDeque::from([(200, r#"{"id":"200","type":4}"#.into())])).await;
        let (api, _) = api_for(&mock.base);
        let error = api
            .list_threads(ThreadsParams {
                channel_id: Some("200".into()),
                filter: Some("archived".into()),
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(
            error.data.unwrap()["error"]["code"],
            "unsupported_channel_kind"
        );
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn list_threads_final_window_page_is_returned_with_incomplete_reason() {
        let mock=spawn_mock(VecDeque::from([
            (200,r#"{"id":"200","guild_id":"42","type":0}"#.into()),
            (200,r#"{"threads":[{"id":"300","type":11,"parent_id":"200","thread_metadata":{"archived":true}}],"has_more":true}"#.into()),
        ])).await;
        let (api, _) = api_for(&mock.base);
        let page = api
            .list_threads(ThreadsParams {
                channel_id: Some("200".into()),
                filter: Some("archived".into()),
                limit: 1,
                cursor: Some("archived_threads:200:archived:9975".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page["threads"][0]["id"], "300");
        assert_eq!(page["next_cursor"], Value::Null);
        assert_eq!(page["has_more"], true);
        assert_eq!(page["search_window_exhausted"], true);
        assert_eq!(page["coverage"]["complete"], false);
        assert_eq!(
            page["coverage"]["reasons"],
            json!(["search_window_exhausted"])
        );
        assert!(mock.requests.lock().unwrap()[1].contains("offset=9975"));
    }

    #[tokio::test]
    async fn list_threads_pages_by_consumed_offset_and_preserves_failures() {
        let metadata = r#"{"id":"200","guild_id":"42","type":0}"#;
        let mock = spawn_mock(VecDeque::from([
            (200, metadata.into()),
            (200,r#"{"threads":[{"id":"300","type":11,"parent_id":"200","thread_metadata":{"archived":true}}],"has_more":true}"#.into()),
            (200,r#"{"threads":[{"id":"299","type":11,"parent_id":"200","thread_metadata":{"archived":true}}],"has_more":false}"#.into()),
        ])).await;
        let (api, _) = api_for(&mock.base);
        let first = api
            .list_threads(ThreadsParams {
                channel_id: Some("200".into()),
                filter: Some("archived".into()),
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(first["next_cursor"], "archived_threads:200:archived:1");
        let second = api
            .list_threads(ThreadsParams {
                channel_id: Some("200".into()),
                filter: Some("archived".into()),
                limit: 1,
                cursor: Some(first["next_cursor"].as_str().unwrap().into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(first["threads"][0]["id"], "300");
        assert_eq!(second["threads"][0]["id"], "299");
        assert_eq!(second["has_more"], false);
        // The parent's metadata is fetched for the first page only.
        let requests = mock.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert!(requests[0].contains("/channels/200 "), "{requests:?}");
        assert!(requests[2].contains("offset=1"), "{requests:?}");

        for (status, body, expected) in [
            (403, r#"{"code":20002,"message":"bot only"}"#, "bot_only"),
            (
                403,
                r#"{"code":50013,"message":"missing permissions"}"#,
                "forbidden",
            ),
            (
                400,
                r#"{"code":50035,"message":"Invalid Form Body","errors":{"limit":{"_errors":[{"code":"NUMBER_TYPE_MAX","message":"Must be 25 or fewer"}]}}}"#,
                "invalid_request",
            ),
            (200, r#"{"code":110000,"retry_after":2}"#, "index_not_ready"),
            (202, r#"{"code":110000,"retry_after":2}"#, "index_not_ready"),
            (200, r#"{}"#, "invalid_response"),
        ] {
            let mock = spawn_mock(VecDeque::from([
                (200, metadata.into()),
                (status, body.into()),
            ]))
            .await;
            let (api, _) = api_for(&mock.base);
            let error = api
                .list_threads(ThreadsParams {
                    channel_id: Some("200".into()),
                    filter: Some("archived".into()),
                    limit: 1,
                    ..Default::default()
                })
                .await
                .unwrap_err();
            let error = error.data.unwrap()["error"].clone();
            assert_eq!(error["code"], expected);
            if matches!(status, 400 | 403) {
                assert_eq!(error["operation"],"GET /channels/200/threads/search?archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset=0");
                assert_eq!(error["retryable"], false);
            }
            if status == 202 {
                assert_eq!(error["retryable"], true);
                assert_eq!(error["discord_code"], 110000);
            }
            if status == 400 {
                assert_eq!(error["details"][0]["path"], "limit");
                assert_eq!(error["details"][0]["code"], "NUMBER_TYPE_MAX");
            }
            assert!(mock
                .requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.starts_with("GET ")));
        }
    }

    #[tokio::test]
    async fn list_mentions_classifies_direct_role_everyone_reply() {
        // Channel 200 messages from cache: one direct mention, one role
        // mention, one @everyone, one reply to me. Role membership comes from
        // the persisted member observation, never from a live request.
        let mock = spawn_mock(VecDeque::new()).await;
        let (api, store) = api_for(&mock.base);
        *api.me_id.lock().unwrap() = Some("7".into());
        store
            .save_member_observation("7", "42", &["555".into()], "2026-10-01T00:00:00Z")
            .unwrap();

        // Seed the cache directly (list_mentions reads cache when not refresh).
        let direct: Message = serde_json::from_value(json!({
            "id":"10","channel_id":"200","guild_id":"42",
            "author":{"id":"99","username":"bob"},
            "content":"hey @alice","timestamp":"2026-10-05T00:00:00.000000+00:00",
            "mentions":[{"id":"7","username":"alice"}]
        }))
        .unwrap();
        let role: Message = serde_json::from_value(json!({
            "id":"11","channel_id":"200","guild_id":"42",
            "author":{"id":"99","username":"bob"},
            "content":"@mods","timestamp":"2026-10-05T01:00:00.000000+00:00",
            "mention_roles":["555"]
        }))
        .unwrap();
        let everyone: Message = serde_json::from_value(json!({
            "id":"12","channel_id":"200","guild_id":"42",
            "author":{"id":"99","username":"bob"},
            "content":"@everyone","timestamp":"2026-10-05T02:00:00.000000+00:00",
            "mention_everyone":true
        }))
        .unwrap();
        let reply: Message = serde_json::from_value(json!({
            "id":"13","channel_id":"200","guild_id":"42",
            "author":{"id":"99","username":"bob"},
            "content":"agree","timestamp":"2026-10-05T03:00:00.000000+00:00",
            "message_reference":{"message_id":"100","channel_id":"200"}
        }))
        .unwrap();
        // The reply target (id 100) is authored by me.
        let target: Message = serde_json::from_value(json!({
            "id":"100","channel_id":"200","guild_id":"42",
            "author":{"id":"7","username":"alice"},
            "content":"original","timestamp":"2026-10-04T00:00:00.000000+00:00"
        }))
        .unwrap();
        for m in [&direct, &role, &everyone, &reply, &target] {
            store.insert_message(m).unwrap();
        }
        // Seed channel 200 so the guild's channel list is non-empty.
        store
            .upsert_channel(&Channel {
                id: "200".into(),
                guild_id: Some("42".into()),
                kind: 0,
                ..Channel::default()
            })
            .unwrap();
        // Cache my role 555 in guild 42.
        store
            .upsert_role(
                Some("42"),
                &Role {
                    id: "555".into(),
                    name: Some("mods".into()),
                    ..Role::default()
                },
            )
            .unwrap();

        let result = api
            .list_mentions(InboxFilter {
                guild_id: Some("42".into()),
                channel_id: None,
                after: None,
                before: None,
                limit: 50,
                refresh: false,
                next_cursor: None,
            })
            .await
            .unwrap();
        let text = serde_json::to_string(&result).unwrap();

        // Collect matched_by per message id.
        let value: serde_json::Value = serde_json::to_value(&result).unwrap();
        let mentions = value["mentions"].as_array().unwrap();
        let by_id = |id: &str| -> String {
            mentions
                .iter()
                .find(|m| m["message"]["id"] == id)
                .map(|m| m["matched_by"].as_str().unwrap().to_string())
                .unwrap_or_default()
        };
        assert_eq!(by_id("10"), "direct");
        assert_eq!(by_id("11"), "role");
        assert_eq!(by_id("12"), "everyone");
        assert_eq!(by_id("13"), "reply");
        // Role match carries the overlapping role id.
        let role_hit = mentions
            .iter()
            .find(|m| m["message"]["id"] == "11")
            .unwrap();
        assert_eq!(role_hit["matched_role_ids"][0], "555");
        assert!(!text.contains(SECRET));
        assert!(mock.requests.lock().unwrap().is_empty());
    }
}
