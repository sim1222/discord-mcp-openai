//! JSON-Lines RPC over a Unix domain socket.
//!
//! Wire format (one JSON object per line):
//!
//! ```json
//! {"id":1,"method":"recent_messages","params":{"channel_id":"123","limit":50}}
//! {"id":1,"result":{"messages":[]}}
//! {"id":2,"error":{"code":-32601,"message":"unknown method"}}
//! ```
//!
//! The protocol is read-only by construction: it only contains the methods of
//! [`ReaderApi`], and there is no method that can write to Discord.

use std::{path::Path, time::Duration};

use discord_api::endpoints::MAX_MESSAGES_PER_PAGE;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::{UnixListener, UnixStream};

mod server;

pub use server::{handle_connection, serve, ServerConfig};

/// Maximum accepted RPC request line (1 MiB).
const MAX_LINE_BYTES: usize = 1024 * 1024;

pub(crate) const CACHE_ERROR: i64 = -32004;
const METHOD_NOT_FOUND: i64 = -32601;
/// JSON-RPC code of `DAEMON_DEADLINE_EXCEEDED` errors.
pub const DEADLINE_EXCEEDED: i64 = -32008;

/// Socket file mode: owner + group read/write only.
#[cfg(unix)]
pub const SOCKET_MODE: u32 = 0o660;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RpcRequest {
    pub id: Option<u64>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, thiserror::Error)]
#[error("rpc error {code}: {message}")]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn method_not_found(method: &str) -> Self {
        Self::new(METHOD_NOT_FOUND, format!("unknown method: {method}"))
    }

    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(-32602, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(-32603, message)
    }

    /// Structured error data, mirrored in `message` for existing daemon clients.
    pub fn structured(code: i64, data: Value) -> Self {
        Self {
            code,
            message: data.to_string(),
            data: Some(data),
        }
    }

    /// The request ran out of its daemon-side time budget and was cancelled.
    pub fn deadline_exceeded(operation: &str, elapsed: Duration, deadline: Duration) -> Self {
        Self::structured(
            DEADLINE_EXCEEDED,
            serde_json::json!({"error": {
                "error_source": "daemon", "code": "DAEMON_DEADLINE_EXCEEDED", "stage": "rpc",
                "retryable": is_retry_safe(operation),
                "elapsed_ms": elapsed.as_millis() as u64, "deadline_ms": deadline.as_millis() as u64,
                "message": "daemon RPC deadline exceeded; the request was cancelled"
            }}),
        )
        .with_operation(operation)
    }

    /// Attach `value` under `key` beside the structured `error`, deriving
    /// that error from the code and message first when it is missing.
    pub(crate) fn with_detail(self, operation: &str, key: &str, value: Value) -> Self {
        let mut error = self.with_operation(operation);
        if let Some(data) = error.data.as_mut() {
            data[key] = value;
            error.message = data.to_string();
        }
        error
    }

    fn with_operation(mut self, operation: &str) -> Self {
        if !self
            .data
            .as_ref()
            .and_then(|data| data.get("error"))
            .is_some_and(Value::is_object)
        {
            let (code, source) = match self.code {
                -32602 => ("INVALID_PARAMS", "client"),
                -32601 => ("METHOD_NOT_FOUND", "client"),
                -32700 => ("PARSE_ERROR", "client"),
                -32600 => ("INVALID_REQUEST", "client"),
                -32603 => ("INTERNAL_ERROR", "daemon"),
                _ => ("UNKNOWN_ERROR", "unknown"),
            };
            self.data = Some(serde_json::json!({"error": {
                "error_source": source, "code": code, "operation": operation,
                "retryable": false, "message": self.message
            }}));
        }
        if let Some(data) = self.data.as_mut() {
            if data["error"]["code"] == "INVALID_PARAMS" {
                data["error"]["argument_code"] = Value::String("INVALID_ARGUMENT".into());
            }
            if data["error"].get("error_source").is_none() {
                data["error"]["error_source"] = Value::String("unknown".into());
            }
            if data["error"].get("code").is_none() {
                data["error"]["code"] = Value::String("UNKNOWN_ERROR".into());
            }
            if data["error"].get("retryable").is_none() {
                data["error"]["retryable"] = Value::Bool(false);
            }
            if let Some(request) = data["error"]["operation"]
                .as_str()
                .filter(|value| value.starts_with("GET "))
            {
                data["error"]["request_operation"] = Value::String(request.to_string());
            }
            data["error"]["operation"] = Value::String(operation.to_string());
            if data["error"].get("message").is_none() {
                data["error"]["message"] = Value::String("request failed".into());
            }
            self.message = data.to_string();
        }
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcResponse {
    pub id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl RpcResponse {
    pub fn ok(id: Option<u64>, result: Value) -> Self {
        Self {
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Option<u64>, error: RpcError) -> Self {
        Self {
            id,
            result: None,
            error: Some(error),
        }
    }
}

/* ----------------------------- request params ----------------------------- */

#[derive(Debug, Clone, Deserialize)]
pub struct GuildIdParams {
    pub guild_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChannelParams {
    pub channel_id: String,
    #[serde(default = "default_limit")]
    pub limit: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BeforeParams {
    pub channel_id: String,
    pub before_message_id: String,
    #[serde(default = "default_limit")]
    pub limit: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MessageParams {
    pub channel_id: String,
    pub message_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ContextParams {
    pub channel_id: String,
    pub message_id: String,
    #[serde(default = "default_context_window")]
    pub before: u32,
    #[serde(default = "default_context_window")]
    pub after: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SearchParams {
    pub query: String,
    #[serde(default)]
    pub guild_id: Option<String>,
    #[serde(default)]
    pub channel_id: Option<String>,
    #[serde(default)]
    pub author_id: Option<String>,
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default)]
    pub before: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: u32,
    /// When true, re-fetch the targeted channel's recent messages from Discord
    /// before searching. Opt-in on purpose: search never triggers surprise
    /// network traffic.
    #[serde(default)]
    pub refresh: bool,
    /// Offset into server-side search results (`search_server_side` only).
    #[serde(default)]
    pub offset: u32,
    /// Resume cursor returned by a previous `search_server_side` call.
    #[serde(default)]
    pub next_cursor: Option<String>,
    /// Server-side sort: `timestamp` or `relevance`.
    #[serde(default)]
    pub sort: Option<String>,
    /// `desc` (newest first) or `asc`.
    #[serde(default)]
    pub sort_order: Option<String>,
}

/// Filters for `list_mentions` / `list_replies`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct InboxFilter {
    #[serde(default)]
    pub guild_id: Option<String>,
    #[serde(default)]
    pub channel_id: Option<String>,
    /// ISO-8601 lower bound on message timestamp.
    #[serde(default)]
    pub after: Option<String>,
    /// ISO-8601 upper bound on message timestamp.
    #[serde(default)]
    pub before: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: u32,
    /// When true, refresh targeted channels from Discord first.
    #[serde(default)]
    pub refresh: bool,
    /// Server-side search cursor (`search_server_side` integration).
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// Parameters for `messages_after`.
#[derive(Debug, Clone, Deserialize)]
pub struct AfterParams {
    pub channel_id: String,
    /// Return messages newer than this message id (exclusive).
    pub after_message_id: String,
    #[serde(default = "default_limit")]
    pub limit: u32,
}

/// Parameters for `list_changed_channels`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ChangedChannelsParams {
    #[serde(default)]
    pub guild_id: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: u32,
    /// Resume cursor from a previous call.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Parameters for `get_message_raw`.
#[derive(Debug, Clone, Deserialize)]
pub struct MessageParams2 {
    pub channel_id: String,
    pub message_id: String,
}

/// Parameters for `get_message_events`.
#[derive(Debug, Clone, Deserialize)]
pub struct MessageEventsParams {
    pub channel_id: String,
    pub message_id: String,
}

/// Parameters for `get_member`.
#[derive(Debug, Clone, Deserialize)]
pub struct MemberParams {
    pub guild_id: String,
    #[serde(default)]
    pub user_id: Option<String>,
}

/// Parameters for `list_threads`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ThreadsParams {
    pub guild_id: Option<String>,
    #[serde(default)]
    pub channel_id: Option<String>,
    /// `active`, `archived` or `all`; `joined` returns an unsupported-filter error.
    #[serde(default)]
    pub filter: Option<String>,
    #[serde(default)]
    pub include_archived: Option<bool>,
    #[serde(default = "default_limit")]
    pub limit: u32,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Parameters for `start_sync`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncStartParams {
    /// `mentions`, `replies`, `changed_channels`, `all` or `refetch`.
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub guild_id: Option<String>,
    #[serde(default)]
    pub channel_ids: Option<Vec<String>>,
    /// Bound on metadata lookup attempts for `refetch`, defaults to 100.
    #[serde(default)]
    pub max_messages: Option<u32>,
    /// Exclusive per-channel boundaries from a previous refetch job.
    #[serde(default)]
    pub refetch_before: Option<std::collections::HashMap<String, String>>,
    /// Cap on selected channels, 1..=2000, defaults to 200; applied before policy checks.
    #[serde(default)]
    pub max_channels: Option<u32>,
}

/// Upper bound for `start_sync` `max_channels` and explicit `channel_ids`.
pub(crate) const MAX_SYNC_CHANNELS: u32 = 2000;

/// Scope for a read-state observation; IDs are Discord snowflake strings.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadStateParams {
    pub pagination_mode: Option<String>,
    pub guild_id: Option<String>,
    pub channel_id: Option<String>,
    #[serde(default = "default_true")]
    pub refresh: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

/// Bounded inspection of cached sync state or the account target ledger.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatusParams {
    pub guild_id: Option<String>,
    pub channel_id: Option<String>,
    #[serde(default)]
    pub include_details: bool,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}
fn default_true() -> bool {
    true
}

/// Explicit local notification/action state; replaces the previous state for this message.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InboxStateParams {
    pub channel_id: String,
    pub message_id: String,
    pub notified_at: Option<String>,
    pub snoozed_until: Option<String>,
    pub action_required: Option<bool>,
    pub action_evidence: Option<String>,
    pub completed_at: Option<String>,
    pub completion_evidence: Option<String>,
}

/// Bounds for one fair account synchronization round.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountSyncParams {
    pub guild_ids: Option<Vec<String>>,
    pub channel_ids: Option<Vec<String>>,
    pub exclude_guild_ids: Option<Vec<String>>,
    pub exclude_channel_ids: Option<Vec<String>>,
    pub include_dms: Option<bool>,
    pub include_threads: Option<bool>,
    pub dry_run: Option<bool>,
    pub max_discovery_http_requests: Option<u32>,
    pub max_body_http_requests: Option<u32>,
    pub max_messages: Option<u32>,
    pub max_duration_seconds: Option<u32>,
    pub concurrency: Option<u32>,

    pub max_targets: Option<u32>,
    pub page_size: Option<u8>,
    #[serde(default = "default_true")]
    pub refresh_inventory: bool,
}

/// Parameters for `get_sync_progress`.
#[derive(Debug, Clone, Deserialize)]
pub struct SyncProgressParams {
    pub job_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ThreadParams {
    pub thread_id: String,
    #[serde(default = "default_thread_limit")]
    pub limit: u32,
}

fn default_limit() -> u32 {
    50
}

fn default_thread_limit() -> u32 {
    u32::from(MAX_MESSAGES_PER_PAGE)
}

fn default_context_window() -> u32 {
    20
}

/* -------------------------------- API trait ------------------------------- */

/// The complete read-only surface of the daemon.
///
/// Implemented against Discord + SQLite by `api::DaemonApi`, and by fakes in
/// tests. Every method is read-only.
#[async_trait::async_trait]
pub trait ReaderApi: Send + Sync {
    async fn ping(&self) -> Result<Value, RpcError>;
    async fn get_me(&self) -> Result<Value, RpcError>;
    async fn get_capabilities(&self) -> Result<Value, RpcError>;
    async fn get_read_state(&self, _params: ReadStateParams) -> Result<Value, RpcError> {
        Err(RpcError::invalid_params("account observations unavailable"))
    }
    async fn record_inbox_state(&self, _params: InboxStateParams) -> Result<Value, RpcError> {
        Err(RpcError::invalid_params("local inbox workflow unavailable"))
    }
    async fn get_account_coverage(&self) -> Result<Value, RpcError> {
        Err(RpcError::invalid_params("account inventory unavailable"))
    }
    async fn get_account_coverage_page(&self, params: StatusParams) -> Result<Value, RpcError> {
        if params != StatusParams::default() {
            return Err(RpcError::invalid_params(
                "scoped coverage inspection unavailable",
            ));
        }
        self.get_account_coverage().await
    }
    async fn start_account_sync(&self, _params: AccountSyncParams) -> Result<Value, RpcError> {
        Err(RpcError::invalid_params(
            "account synchronization unavailable",
        ))
    }
    async fn get_inbox_state(
        &self,
        _params: crate::local_state::InboxItemParams,
    ) -> Result<Value, RpcError> {
        Err(RpcError::internal("local workflow operation unavailable"))
    }
    async fn patch_inbox_state(
        &self,
        _params: crate::local_state::InboxPatchParams,
    ) -> Result<Value, RpcError> {
        Err(RpcError::internal("local workflow operation unavailable"))
    }
    async fn get_account_gaps(
        &self,
        _params: crate::local_state::GapListParams,
    ) -> Result<Value, RpcError> {
        Err(RpcError::internal("local workflow operation unavailable"))
    }
    async fn record_account_gap(
        &self,
        _params: crate::local_state::GapRecordParams,
    ) -> Result<Value, RpcError> {
        Err(RpcError::internal("local workflow operation unavailable"))
    }
    async fn notification_outbox(
        &self,
        _params: crate::local_state::NotificationParams,
    ) -> Result<Value, RpcError> {
        Err(RpcError::internal("local workflow operation unavailable"))
    }
    async fn cancel_sync(&self, _params: SyncProgressParams) -> Result<Value, RpcError> {
        Err(RpcError::invalid_params("cancellation unavailable"))
    }
    async fn list_guilds(&self) -> Result<Value, RpcError>;
    async fn list_channels(&self, params: GuildIdParams) -> Result<Value, RpcError>;
    async fn list_dms(&self) -> Result<Value, RpcError>;
    async fn recent_messages(&self, params: ChannelParams) -> Result<Value, RpcError>;
    async fn messages_before(&self, params: BeforeParams) -> Result<Value, RpcError>;
    async fn messages_after(&self, params: AfterParams) -> Result<Value, RpcError>;
    async fn get_message(&self, params: MessageParams) -> Result<Value, RpcError>;
    async fn get_message_raw(&self, params: MessageParams) -> Result<Value, RpcError>;
    async fn message_context(&self, params: ContextParams) -> Result<Value, RpcError>;
    async fn search_messages(&self, params: SearchParams) -> Result<Value, RpcError>;
    async fn search_server_side(&self, params: SearchParams) -> Result<Value, RpcError>;
    async fn list_mentions(&self, params: InboxFilter) -> Result<Value, RpcError>;
    /// Query a bounded page of cached direct mentions and replies without network access.
    async fn list_recent_mentions(
        &self,
        _params: crate::recent_mentions::Request,
    ) -> Result<Value, RpcError> {
        Err(RpcError::method_not_found("list_recent_mentions"))
    }
    async fn list_replies(&self, params: InboxFilter) -> Result<Value, RpcError>;
    async fn read_thread(&self, params: ThreadParams) -> Result<Value, RpcError>;
    async fn list_threads(&self, params: ThreadsParams) -> Result<Value, RpcError>;
    async fn list_changed_channels(&self, params: ChangedChannelsParams)
        -> Result<Value, RpcError>;
    async fn get_sync_status(&self) -> Result<Value, RpcError>;
    async fn get_sync_status_page(&self, params: StatusParams) -> Result<Value, RpcError> {
        if params != StatusParams::default() {
            return Err(RpcError::invalid_params(
                "scoped sync inspection unavailable",
            ));
        }
        self.get_sync_status().await
    }
    async fn start_sync(&self, params: SyncStartParams) -> Result<Value, RpcError>;
    async fn get_sync_progress(&self, params: SyncProgressParams) -> Result<Value, RpcError>;
    async fn get_member(&self, params: MemberParams) -> Result<Value, RpcError>;
    async fn get_message_events(&self, params: MessageEventsParams) -> Result<Value, RpcError>;
    async fn get_attachment(&self, params: MessageParams) -> Result<Value, RpcError>;
}

/* -------------------------------- dispatch -------------------------------- */

fn check_limit(limit: u32, max: u32) -> Result<(), RpcError> {
    if (1..=max).contains(&limit) {
        Ok(())
    } else {
        Err(RpcError::invalid_params(format!(
            "limit must be between 1 and {max}"
        )))
    }
}

fn check_window(value: u32) -> Result<(), RpcError> {
    if value <= 50 {
        Ok(())
    } else {
        Err(RpcError::invalid_params(
            "before/after context must be between 0 and 50",
        ))
    }
}

fn parse<T: for<'de> Deserialize<'de>>(params: &Value) -> Result<T, RpcError> {
    serde_json::from_value(params.clone())
        .map_err(|e| RpcError::invalid_params(format!("invalid params: {e}")))
}

/// Reject `start_account_sync` arguments outside the RPC contract.
pub(crate) fn validate_account_sync(params: &AccountSyncParams) -> Result<(), RpcError> {
    use crate::account_sync::AccountSyncOptions;
    check_limit(
        params
            .max_targets
            .unwrap_or(AccountSyncOptions::DEFAULT_MAX_TARGETS),
        1000,
    )?;
    check_limit(
        u32::from(params.page_size.unwrap_or(MAX_MESSAGES_PER_PAGE)),
        100,
    )?;
    let valid = |id: &str| {
        !id.is_empty()
            && id.bytes().all(|b| b.is_ascii_digit())
            && id.parse::<u64>().is_ok_and(|id| id > 0)
    };
    for list in [
        &params.guild_ids,
        &params.channel_ids,
        &params.exclude_guild_ids,
        &params.exclude_channel_ids,
    ]
    .into_iter()
    .flatten()
    {
        if list.iter().any(|id| !valid(id)) {
            return Err(RpcError::invalid_params(
                "scope IDs must be positive Discord ID strings",
            ));
        }
    }
    if params.guild_ids.as_ref().is_some_and(Vec::is_empty)
        || params.channel_ids.as_ref().is_some_and(Vec::is_empty)
    {
        return Err(RpcError::invalid_params(
            "explicit allowlists must not be empty",
        ));
    }
    for (allow, exclude) in [
        (&params.guild_ids, &params.exclude_guild_ids),
        (&params.channel_ids, &params.exclude_channel_ids),
    ] {
        if allow.as_ref().is_some_and(|allow| {
            exclude
                .as_ref()
                .is_some_and(|exclude| allow.iter().any(|id| exclude.contains(id)))
        }) {
            return Err(RpcError::invalid_params(
                "allowlists and exclusions must not overlap",
            ));
        }
    }
    if params.concurrency.unwrap_or(1) != 1 {
        return Err(RpcError::invalid_params("only concurrency=1 is supported"));
    }
    if params
        .max_duration_seconds
        .is_some_and(|value| !(1..=3600).contains(&value))
        || params.max_messages.is_some_and(|value| value > 100000)
        || params
            .max_discovery_http_requests
            .is_some_and(|value| value > 100000)
        || params
            .max_body_http_requests
            .is_some_and(|value| value > 100000)
    {
        return Err(RpcError::invalid_params(
            "invalid account synchronization budget",
        ));
    }
    Ok(())
}

/// The options a `start_account_sync` request runs with under the daemon's
/// traffic `policy`. A caller budget above the policy's ceiling is lowered to
/// it, and the lowering is recorded in [`AccountSyncOptions::clamped`].
///
/// [`AccountSyncOptions::clamped`]: crate::account_sync::AccountSyncOptions
pub(crate) fn account_sync_options(
    params: &AccountSyncParams,
    policy: crate::traffic_policy::TrafficPolicy,
) -> Result<crate::account_sync::AccountSyncOptions, RpcError> {
    use crate::account_sync::{AccountSyncOptions, ClampedBudget};
    use crate::traffic_policy::TrafficPolicy;
    validate_account_sync(params)?;
    let mut clamped = Vec::new();
    let mut ceiling = |budget: &'static str, requested: u32, ceiling: u32| {
        let effective = requested.min(ceiling);
        if effective < requested {
            clamped.push(ClampedBudget {
                budget,
                requested,
                effective,
            });
        }
        effective
    };
    let max_targets = ceiling(
        "max_targets",
        params
            .max_targets
            .unwrap_or(AccountSyncOptions::DEFAULT_MAX_TARGETS),
        TrafficPolicy::MAX_TARGETS,
    );
    let max_discovery_http_requests = ceiling(
        "max_discovery_http_requests",
        params
            .max_discovery_http_requests
            .unwrap_or(AccountSyncOptions::DEFAULT_MAX_DISCOVERY_HTTP_REQUESTS),
        TrafficPolicy::MAX_DISCOVERY_HTTP_REQUESTS,
    );
    Ok(AccountSyncOptions {
        max_targets,
        page_size: params.page_size.unwrap_or(MAX_MESSAGES_PER_PAGE),
        refresh_inventory: params.refresh_inventory,
        scope: crate::account_sync::AccountScope {
            guild_ids: params.guild_ids.clone(),
            channel_ids: params.channel_ids.clone(),
            exclude_guild_ids: params.exclude_guild_ids.clone().unwrap_or_default(),
            exclude_channel_ids: params.exclude_channel_ids.clone().unwrap_or_default(),
            include_dms: params.include_dms.unwrap_or(true),
            include_threads: params.include_threads.unwrap_or(true),
        },
        max_discovery_http_requests,
        max_body_http_requests: params.max_body_http_requests.unwrap_or(3000),
        max_messages: params.max_messages.unwrap_or(100000),
        max_duration_seconds: params.max_duration_seconds.unwrap_or(60),
        identity_http_reservation: 0,
        execution_timeout: None,
        execution_deadline: None,
        traffic: policy,
        clamped,
        session_inventory: None,
        known_gone: None,
        mentions_inbox: None,
    })
}

pub(crate) fn validate_sync_start(params: &SyncStartParams) -> Result<(), RpcError> {
    let scope = params.scope.as_deref().unwrap_or("changed_channels");
    if !matches!(
        scope,
        "changed_channels" | "all" | "mentions" | "replies" | "refetch"
    ) {
        return Err(RpcError::invalid_params("unknown sync scope"));
    }
    check_limit(params.max_messages.unwrap_or(100), 1000)?;
    let valid_id = |value: &str| {
        !value.is_empty()
            && value.bytes().all(|b| b.is_ascii_digit())
            && value.parse::<u64>().is_ok_and(|id| id > 0)
    };
    if params.guild_id.as_deref().is_some_and(|id| !valid_id(id)) {
        return Err(RpcError::invalid_params(
            "guild_id must be a positive Discord ID string",
        ));
    }
    if let Some(channels) = &params.channel_ids {
        if channels.is_empty() || channels.iter().any(|id| !valid_id(id)) {
            return Err(RpcError::invalid_params(
                "channel_ids must be a nonempty list of positive Discord ID strings",
            ));
        }
        if channels.len() > MAX_SYNC_CHANNELS as usize {
            return Err(RpcError::invalid_params(format!(
                "channel_ids must contain at most {MAX_SYNC_CHANNELS} IDs"
            )));
        }
    }
    if params
        .max_channels
        .is_some_and(|max| !(1..=MAX_SYNC_CHANNELS).contains(&max))
    {
        return Err(RpcError::invalid_params(format!(
            "max_channels must be between 1 and {MAX_SYNC_CHANNELS}"
        )));
    }
    if let Some(boundaries) = &params.refetch_before {
        if scope != "refetch" {
            return Err(RpcError::invalid_params(
                "refetch_before is only valid for scope refetch",
            ));
        }
        if boundaries
            .iter()
            .any(|(channel, message)| !valid_id(channel) || !valid_id(message))
        {
            return Err(RpcError::invalid_params(
                "refetch_before must contain positive Discord ID strings",
            ));
        }
        if let Some(channels) = &params.channel_ids {
            if boundaries.keys().any(|channel| !channels.contains(channel)) {
                return Err(RpcError::invalid_params(
                    "refetch_before channels must belong to channel_ids",
                ));
            }
        }
    }
    Ok(())
}

/// Whether repeating a cancelled request cannot duplicate a side effect.
fn is_retry_safe(method: &str) -> bool {
    !matches!(
        method,
        "start_sync"
            | "start_account_sync"
            | "cancel_sync"
            | "record_inbox_state"
            | "patch_inbox_state"
            | "record_account_gap"
            | "notification_outbox"
    )
}

/// Dispatch one request. Returns `None` for notification-style requests (no
/// `id`), which get no response line.
pub async fn dispatch(api: &dyn ReaderApi, request: RpcRequest) -> Option<RpcResponse> {
    let RpcRequest { id, method, params } = request;
    let outcome: Result<Value, RpcError> = async {
        match method.as_str() {
            "ping" => api.ping().await,
            "get_me" => api.get_me().await,
            "list_recent_mentions" => api.list_recent_mentions(parse(&params)?).await,
            "get_capabilities" => api.get_capabilities().await,
            "get_read_state" => api.get_read_state(parse(&params)?).await,
            "record_inbox_state" => api.record_inbox_state(parse(&params)?).await,
            "get_inbox_state" => api.get_inbox_state(parse(&params)?).await,
            "patch_inbox_state" => api.patch_inbox_state(parse(&params)?).await,
            "get_account_gaps" => api.get_account_gaps(parse(&params)?).await,
            "record_account_gap" => api.record_account_gap(parse(&params)?).await,
            "notification_outbox" => api.notification_outbox(parse(&params)?).await,

            "get_account_coverage" => api.get_account_coverage_page(parse(&params)?).await,
            "start_account_sync" => {
                let p: AccountSyncParams = parse(&params)?;
                validate_account_sync(&p)?;
                api.start_account_sync(p).await
            }
            "cancel_sync" => api.cancel_sync(parse(&params)?).await,
            "list_guilds" => api.list_guilds().await,
            "list_channels" => {
                let p: GuildIdParams = parse(&params)?;
                api.list_channels(p).await
            }
            "list_dms" => api.list_dms().await,
            "recent_messages" => {
                let p: ChannelParams = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.recent_messages(p).await
            }
            "messages_before" => {
                let p: BeforeParams = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.messages_before(p).await
            }
            "messages_after" => {
                let p: AfterParams = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.messages_after(p).await
            }
            "get_message" => {
                let p: MessageParams = parse(&params)?;
                api.get_message(p).await
            }
            "get_message_raw" => {
                let p: MessageParams = parse(&params)?;
                api.get_message_raw(p).await
            }
            "message_context" => {
                let p: ContextParams = parse(&params)?;
                check_window(p.before)?;
                check_window(p.after)?;
                api.message_context(p).await
            }
            "search_messages" => {
                let p: SearchParams = parse(&params)?;
                check_limit(p.limit, 200)?;
                api.search_messages(p).await
            }
            "search_server_side" => {
                let p: SearchParams = parse(&params)?;
                check_limit(p.limit, 25)?;
                api.search_server_side(p).await
            }
            "list_mentions" => {
                let p: InboxFilter = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.list_mentions(p).await
            }
            "list_replies" => {
                let p: InboxFilter = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.list_replies(p).await
            }
            "read_thread" => {
                let p: ThreadParams = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.read_thread(p).await
            }
            "list_threads" => {
                let p: ThreadsParams = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.list_threads(p).await
            }
            "list_changed_channels" => {
                let p: ChangedChannelsParams = parse(&params)?;
                check_limit(p.limit, 100)?;
                api.list_changed_channels(p).await
            }
            "get_sync_status" => api.get_sync_status_page(parse(&params)?).await,
            "start_sync" => {
                let p: SyncStartParams = parse(&params)?;
                validate_sync_start(&p)?;
                api.start_sync(p).await
            }
            "get_sync_progress" => {
                let p: SyncProgressParams = parse(&params)?;
                api.get_sync_progress(p).await
            }
            "get_member" => {
                let p: MemberParams = parse(&params)?;
                api.get_member(p).await
            }
            "get_message_events" => {
                let p: MessageEventsParams = parse(&params)?;
                api.get_message_events(p).await
            }
            "get_attachment" => {
                let p: MessageParams = parse(&params)?;
                api.get_attachment(p).await
            }
            other => Err(RpcError::method_not_found(other)),
        }
    }
    .await;

    id.map(|id| match outcome {
        Ok(result) => RpcResponse::ok(Some(id), result),
        Err(error) => RpcResponse::err(Some(id), error.with_operation(&method)),
    })
}

/* --------------------------------- server --------------------------------- */

/// Create the listening socket at `path`, with `0660` permissions.
pub async fn bind_socket(path: impl AsRef<Path>) -> std::io::Result<UnixListener> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if let Ok(metadata) = tokio::fs::symlink_metadata(path).await {
        use std::os::unix::fs::FileTypeExt;
        if !metadata.file_type().is_socket() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "RPC path is not a socket",
            ));
        }
        match UnixStream::connect(path).await {
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    "RPC socket is already active",
                ))
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                ) =>
            {
                tokio::fs::remove_file(path).await?;
            }
            Err(error) => return Err(error),
        }
    }
    let listener = UnixListener::bind(path)?;
    set_socket_mode(path)?;
    Ok(listener)
}

#[cfg(unix)]
fn set_socket_mode(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(SOCKET_MODE))
}

#[cfg(not(unix))]
fn set_socket_mode(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn plain_rpc_errors_have_uniform_structured_fields() {
        for (error, code, source) in [
            (
                super::RpcError::invalid_params("invalid cursor"),
                "INVALID_PARAMS",
                "client",
            ),
            (
                super::RpcError::internal("unexpected payload"),
                "INTERNAL_ERROR",
                "daemon",
            ),
            (
                super::RpcError::method_not_found("unknown"),
                "METHOD_NOT_FOUND",
                "client",
            ),
        ] {
            let error = error.with_operation("list_changed_channels");
            let data = error.data.unwrap();
            assert_eq!(data["error"]["code"], code);
            if code == "INVALID_PARAMS" {
                assert_eq!(data["error"]["argument_code"], "INVALID_ARGUMENT");
            } else {
                assert!(data["error"]["argument_code"].is_null());
            }
            assert_eq!(data["error"]["error_source"], source);
            assert_eq!(data["error"]["operation"], "list_changed_channels");
            assert_eq!(data["error"]["retryable"], false);
            assert!(data["error"]["message"].is_string());
        }
    }
    #[test]
    fn rpc_operation_retains_actual_message_request() {
        let error = super::RpcError::structured(
            -32005,
            serde_json::json!({"error": {
                "code":"bot_only", "operation":"GET /channels/200/messages?limit=1&around=10"
            }}),
        )
        .with_operation("get_message");
        let data = error.data.unwrap();
        assert_eq!(data["error"]["operation"], "get_message");
        assert_eq!(
            data["error"]["request_operation"],
            "GET /channels/200/messages?limit=1&around=10"
        );
    }
    use super::*;
    use crate::traffic_policy::TrafficPolicy;
    use serde_json::json;
    use std::sync::Arc;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[derive(Default)]
    struct FakeApi {
        sync_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ReaderApi for FakeApi {
        async fn ping(&self) -> Result<Value, RpcError> {
            Ok(json!({"ok": true}))
        }
        async fn get_me(&self) -> Result<Value, RpcError> {
            Ok(json!({"me": null}))
        }
        async fn get_capabilities(&self) -> Result<Value, RpcError> {
            Ok(json!({}))
        }
        async fn list_guilds(&self) -> Result<Value, RpcError> {
            Ok(json!({"guilds": [{"id": "1", "name": "Example Guild"}]}))
        }
        async fn list_channels(&self, _p: GuildIdParams) -> Result<Value, RpcError> {
            Ok(json!({"channels": []}))
        }
        async fn list_dms(&self) -> Result<Value, RpcError> {
            Ok(json!({"dms": []}))
        }
        async fn recent_messages(&self, p: ChannelParams) -> Result<Value, RpcError> {
            Ok(json!({"messages": [], "channel_id": p.channel_id, "limit": p.limit}))
        }
        async fn messages_before(&self, _p: BeforeParams) -> Result<Value, RpcError> {
            Ok(json!({"messages": []}))
        }
        async fn messages_after(&self, _p: AfterParams) -> Result<Value, RpcError> {
            Ok(json!({"messages": []}))
        }
        async fn get_message(&self, _p: MessageParams) -> Result<Value, RpcError> {
            Ok(json!({"message": null}))
        }
        async fn get_message_raw(&self, _p: MessageParams) -> Result<Value, RpcError> {
            Ok(json!({"message": null}))
        }
        async fn message_context(&self, _p: ContextParams) -> Result<Value, RpcError> {
            Ok(json!({"before": [], "message": null, "after": []}))
        }
        async fn search_messages(&self, _p: SearchParams) -> Result<Value, RpcError> {
            Ok(json!({"results": [], "source": "local"}))
        }
        async fn search_server_side(&self, _p: SearchParams) -> Result<Value, RpcError> {
            Ok(json!({"results": []}))
        }
        async fn list_mentions(&self, _p: InboxFilter) -> Result<Value, RpcError> {
            Ok(json!({"mentions": []}))
        }
        async fn list_replies(&self, _p: InboxFilter) -> Result<Value, RpcError> {
            Ok(json!({"replies": []}))
        }
        async fn read_thread(&self, _p: ThreadParams) -> Result<Value, RpcError> {
            Ok(json!({"thread": null, "messages": []}))
        }
        async fn list_threads(&self, _p: ThreadsParams) -> Result<Value, RpcError> {
            Ok(json!({"threads": []}))
        }
        async fn list_changed_channels(
            &self,
            _p: ChangedChannelsParams,
        ) -> Result<Value, RpcError> {
            Ok(json!({"changed_channels": []}))
        }
        async fn get_sync_status(&self) -> Result<Value, RpcError> {
            Ok(json!({}))
        }
        async fn start_sync(&self, _p: SyncStartParams) -> Result<Value, RpcError> {
            self.sync_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(json!({"job_id": "1"}))
        }
        async fn start_account_sync(&self, _p: AccountSyncParams) -> Result<Value, RpcError> {
            self.sync_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(json!({"job_id": "2"}))
        }
        async fn get_sync_progress(&self, _p: SyncProgressParams) -> Result<Value, RpcError> {
            Ok(json!({"progress": null}))
        }
        async fn get_member(&self, _p: MemberParams) -> Result<Value, RpcError> {
            Ok(json!({"member": null}))
        }
        async fn get_message_events(&self, _p: MessageEventsParams) -> Result<Value, RpcError> {
            Ok(json!({"events": []}))
        }
        async fn get_attachment(&self, _p: MessageParams) -> Result<Value, RpcError> {
            Ok(json!({"attachments": []}))
        }
    }

    fn api() -> Arc<dyn ReaderApi> {
        Arc::new(FakeApi::default())
    }

    #[tokio::test]
    async fn local_workflow_routes_reject_unknown_fields_before_api() {
        for method in [
            "get_inbox_state",
            "patch_inbox_state",
            "get_account_gaps",
            "record_account_gap",
            "notification_outbox",
        ] {
            let result = dispatch(
                &FakeApi::default(),
                RpcRequest {
                    id: Some(1),
                    method: method.into(),
                    params: json!({"channel_id":"2","message_id":"3","unknown_control":true}),
                },
            )
            .await
            .unwrap();
            assert_eq!(result.error.unwrap().code, -32602, "{method}");
        }
    }

    #[test]
    fn account_scope_and_budget_contract_is_strict() {
        for params in [
            json!({"guild_ids":[]}),
            json!({"channel_ids":["invalid"]}),
            json!({"guild_ids":["10"],"exclude_guild_ids":["10"]}),
            json!({"channel_ids":["20"],"exclude_channel_ids":["20"]}),
            json!({"concurrency":2}),
            json!({"max_duration_seconds":0}),
        ] {
            let params: AccountSyncParams = serde_json::from_value(params).unwrap();
            assert!(validate_account_sync(&params).is_err());
        }
        let params:AccountSyncParams=serde_json::from_value(json!({"guild_ids":["10"],"exclude_channel_ids":["20"],"dry_run":true,"max_body_http_requests":0,"include_dms":false})).unwrap();
        let options = account_sync_options(&params, TrafficPolicy::default()).unwrap();
        assert_eq!(options.max_body_http_requests, 0);
        assert_eq!(options.scope.guild_ids, Some(vec!["10".into()]));
        assert!(!options.scope.include_dms);
        assert_eq!(options.page_size, MAX_MESSAGES_PER_PAGE);
        assert_eq!(
            account_sync_options(&AccountSyncParams::default(), TrafficPolicy::default())
                .unwrap()
                .page_size,
            MAX_MESSAGES_PER_PAGE
        );
    }

    #[test]
    fn account_sync_budgets_default_small_and_stop_at_the_daemon_ceilings() {
        use crate::traffic_policy::{ThreadDiscovery, TrafficPolicy};
        let policy = TrafficPolicy {
            thread_discovery: ThreadDiscovery::On,
            ..TrafficPolicy::default()
        };
        let options = account_sync_options(&AccountSyncParams::default(), policy).unwrap();
        assert_eq!(options.max_targets, 10);
        assert_eq!(options.max_discovery_http_requests, 100);
        assert_eq!(options.max_duration_seconds, 60);
        assert!(options.clamped.is_empty());
        assert_eq!(options.traffic, policy, "the daemon's policy, passed in");

        let params: AccountSyncParams = serde_json::from_value(
            json!({"max_targets":50,"max_discovery_http_requests":3000,"max_duration_seconds":600}),
        )
        .unwrap();
        let options = account_sync_options(&params, policy).unwrap();
        assert_eq!(options.max_targets, 25);
        assert_eq!(options.max_discovery_http_requests, 100);
        assert_eq!(options.max_duration_seconds, 600);
        assert_eq!(
            json!(options.clamped),
            json!([
                {"budget":"max_targets","requested":50,"effective":25},
                {"budget":"max_discovery_http_requests","requested":3000,"effective":100}
            ])
        );

        let params: AccountSyncParams =
            serde_json::from_value(json!({"max_targets":5,"max_discovery_http_requests":20}))
                .unwrap();
        let options = account_sync_options(&params, policy).unwrap();
        assert_eq!(
            (options.max_targets, options.max_discovery_http_requests),
            (5, 20)
        );
        assert!(options.clamped.is_empty());
    }

    #[tokio::test]
    async fn rejected_sync_arguments_never_invoke_job_api() {
        let api = FakeApi::default();
        for method in ["start_account_sync", "start_sync"] {
            for params in [
                json!({"exclude":["200"]}),
                json!({"dryrun":true}),
                json!({"safety":{"exclude":["200"]}}),
                json!({"max_target":1}),
            ] {
                let response = dispatch(
                    &api,
                    RpcRequest {
                        id: Some(1),
                        method: method.into(),
                        params,
                    },
                )
                .await
                .unwrap();
                assert_eq!(
                    response.error.as_ref().map(|error| error.code),
                    Some(-32602),
                    "{method}: {response:?}"
                );
            }
        }
        for params in [
            json!({"channel_ids":[]}),
            json!({"guild_id":"invalid"}),
            json!({"channel_ids":["0"]}),
            json!({"scope":"unknown"}),
            json!({"scope":"all","refetch_before":{}}),
            json!({"max_messages":0}),
            json!({"scope":"refetch","refetch_before":{"200":"invalid"}}),
        ] {
            let response = dispatch(
                &api,
                RpcRequest {
                    id: Some(1),
                    method: "start_sync".into(),
                    params,
                },
            )
            .await
            .unwrap();
            assert_eq!(
                response.error.as_ref().map(|error| error.code),
                Some(-32602)
            );
        }
        for params in [
            json!({"max_targets":0}),
            json!({"page_size":0}),
            json!({"page_size":101}),
        ] {
            let response = dispatch(
                &api,
                RpcRequest {
                    id: Some(1),
                    method: "start_account_sync".into(),
                    params,
                },
            )
            .await
            .unwrap();
            assert_eq!(
                response.error.as_ref().map(|error| error.code),
                Some(-32602)
            );
        }
        assert_eq!(api.sync_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        for method in ["start_sync", "start_account_sync"] {
            assert!(dispatch(
                &api,
                RpcRequest {
                    id: Some(1),
                    method: method.into(),
                    params: json!({})
                }
            )
            .await
            .unwrap()
            .error
            .is_none());
        }
        assert_eq!(api.sync_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn ping_round_trip() {
        let response = dispatch(
            api().as_ref(),
            RpcRequest {
                id: Some(7),
                method: "ping".into(),
                params: json!({}),
            },
        )
        .await
        .unwrap();
        assert_eq!(response.id, Some(7));
        assert_eq!(response.result.unwrap()["ok"], json!(true));
    }

    #[tokio::test]
    async fn unknown_method_is_rejected() {
        let response = dispatch(
            api().as_ref(),
            RpcRequest {
                id: Some(1),
                method: "send_message".into(),
                params: json!({}),
            },
        )
        .await
        .unwrap();
        let error = response.error.unwrap();
        assert_eq!(error.code, -32601);
    }

    #[tokio::test]
    async fn limits_are_validated() {
        for limit in [0, 101, 1000] {
            let response = dispatch(
                api().as_ref(),
                RpcRequest {
                    id: Some(1),
                    method: "recent_messages".into(),
                    params: json!({"channel_id": "1", "limit": limit}),
                },
            )
            .await
            .unwrap();
            let error = response.error.unwrap();
            assert_eq!(error.code, -32602, "limit {limit} must be rejected");
        }
    }

    #[tokio::test]
    async fn invalid_params_are_rejected() {
        let response = dispatch(
            api().as_ref(),
            RpcRequest {
                id: Some(1),
                method: "message_context".into(),
                params: json!({"channel_id": "1"}),
            },
        )
        .await
        .unwrap();
        assert_eq!(response.error.unwrap().code, -32602);
    }

    #[tokio::test]
    async fn socket_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("reader.sock");
        let listener = bind_socket(&socket_path).await.unwrap();
        let api = api();
        let server = tokio::spawn(serve(listener, api, ServerConfig::default()));

        let stream = UnixStream::connect(&socket_path).await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        let mut lines = BufReader::new(read_half).lines();

        let request = json!({"id": 1, "method": "list_guilds", "params": {}});
        let mut payload = serde_json::to_string(&request).unwrap();
        payload.push('\n');
        write_half.write_all(payload.as_bytes()).await.unwrap();
        write_half.flush().await.unwrap();

        let line = lines.next_line().await.unwrap().unwrap();
        let response: RpcResponse = serde_json::from_str(&line).unwrap();
        assert_eq!(response.id, Some(1));
        assert_eq!(
            response.result.unwrap()["guilds"][0]["name"],
            "Example Guild"
        );

        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn binding_again_does_not_unlink_an_active_daemon_socket() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("active.sock");
        let listener = bind_socket(&path).await.unwrap();
        assert!(bind_socket(&path).await.is_err());
        assert!(UnixStream::connect(&path).await.is_ok());
        drop(listener);
    }

    #[tokio::test]
    async fn socket_permissions_are_restricted() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("reader.sock");
        let _listener = bind_socket(&socket_path).await.unwrap();
        let mode = std::fs::metadata(&socket_path)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, SOCKET_MODE);
    }
}
