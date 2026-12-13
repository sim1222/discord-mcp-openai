//! Account observations and bounded retrieval, with explicit completeness limits.

use super::{limit_or, DiscordReaderTools};
use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router, ErrorData,
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReadStateArgs {
    /// Fixed snapshot by default; explicit live mode permits changing observations.
    pub pagination_mode: Option<String>,
    /// Restrict to a guild; with channel_id this is an intersection.
    pub guild_id: Option<String>,
    /// Restrict to one channel or thread ID.
    pub channel_id: Option<String>,
    /// Obtain a fresh Gateway READY observation; defaults to true. False reads local observations.
    /// When the operator disabled Gateway observation, or in on_demand mode a Gateway hold is on
    /// record, true also reads local observations and the result carries refresh_skipped.
    pub refresh: Option<bool>,
    /// Channel rows per page, 1..100, default 50.
    pub limit: Option<u32>,
    /// Continue the same scope with refresh=false.
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, serde::Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountSyncArgs {
    pub guild_ids: Option<Vec<String>>,
    pub channel_ids: Option<Vec<String>>,
    pub exclude_guild_ids: Option<Vec<String>>,
    pub exclude_channel_ids: Option<Vec<String>>,
    pub include_dms: Option<bool>,
    pub include_threads: Option<bool>,
    /// Cache-only preview; makes no network request and creates no job.
    pub dry_run: Option<bool>,
    /// HTTP attempt upper bounds; retries reserve the client maximum conservatively.
    /// Discovery defaults to 100 attempts, about 33 inventory requests per round, which is
    /// also the daemon's ceiling: a larger value is lowered to 100 and listed in
    /// budgets.clamped. A refresh split across rounds reports inventory_refresh_in_progress;
    /// that is normal progress, not a reason to raise the budget.
    pub max_discovery_http_requests: Option<u32>,
    pub max_body_http_requests: Option<u32>,
    pub max_messages: Option<u32>,
    pub max_duration_seconds: Option<u32>,
    /// Only 1 is supported.
    pub concurrency: Option<u32>,
    /// At most this many targets per fair round, 1..1000, default 10. The daemon reads at
    /// most 25: a larger value is lowered to 25 and listed in budgets.clamped.
    pub max_targets: Option<u32>,
    /// Messages per target page, 1..100, default 50. At most 50 are requested
    /// per page.
    pub page_size: Option<u32>,
    /// Refresh account inventory first, default true. The daemon reads the inventory from
    /// Discord at most once per refresh interval (operator setting, default 24h); within it
    /// the round uses the cached inventory and reports inventory_refresh_skipped with
    /// last_refreshed_at. False resumes known targets.
    pub refresh_inventory: Option<bool>,
}

/// Local confirmations only; this operation does not send a notification or modify Discord.
#[derive(Debug, Clone, Deserialize, serde::Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InboxStateArgs {
    pub channel_id: String,
    pub message_id: String,
    pub notified_at: Option<String>,
    pub snoozed_until: Option<String>,
    pub action_required: Option<bool>,
    pub action_evidence: Option<String>,
    pub completed_at: Option<String>,
    pub completion_evidence: Option<String>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct CancelSyncArgs {
    /// Persist cancellation for this local account synchronization job.
    pub job_id: String,
}

#[tool_router(vis = "pub(crate)", router = account_router)]
impl DiscordReaderTools {
    /// Observe Discord-origin channel mention counts and last-read positions.
    /// Missing counts/positions are null with reasons; verified zero remains 0.
    /// READY source, account ID, observation time/version and scope are included.
    /// Guild UI badge aggregation is unavailable; it is never a cache search count.
    /// This fresh observation authenticates and heartbeats only; no message ACK is sent.
    /// The operator can disable Gateway observation (DISCORD_GATEWAY_OBSERVATION=disabled;
    /// get_capabilities reports gateway_observation). Then refresh=true opens no Gateway session:
    /// it answers from the retained observation exactly as refresh=false, with
    /// refresh_skipped: {"reason":"gateway_observation_disabled"}. While disabled, values never
    /// become current: once the retained observation is older than five minutes every row is
    /// stale, the current discord_mention_count is null (unknown, never zero; observed_mention_sum
    /// then covers zero rows), and last_observed holds the last value seen at fetched_at.
    /// Retrying with refresh=true does not help; check get_capabilities.gateway_observation.
    /// In on_demand mode a Gateway hold on record (get_capabilities.gateway_session) also keeps
    /// refresh=true from opening a session: refresh_skipped.reason is credential_rejected_on_record,
    /// required_action_on_record or gateway_holds_unreadable until the operator clears it.
    /// In persistent mode the background session answers (source discord_gateway_session) and
    /// refresh opens nothing. A row the session saw change since Discord stated it (a DM message
    /// or a mention) has a null count with reason mention_count_changed_since_observation and
    /// mentions_observed_since_observation {count, basis, is_lower_bound}; when the session is
    /// not live, refresh_skipped: {"reason":"gateway_session_not_live","session_state":...}.
    #[tool(name = "get_read_state")]
    pub async fn get_read_state(
        &self,
        Parameters(args): Parameters<ReadStateArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        self.call_tool("get_read_state",json!({"pagination_mode":args.pagination_mode,"guild_id":args.guild_id,"channel_id":args.channel_id,"refresh":args.refresh.unwrap_or(args.cursor.is_none()),"limit":args.limit,"cursor":args.cursor})).await
    }

    /// Report aggregate account ledger counts, listing freshness, missing history and failures.
    /// Detail rows require include_details=true or channel_id, maximum 100 per page.
    /// complete=false includes unknown inventory and history permissions, even if all known targets were checked.
    /// With Gateway observation disabled, reasons include `active_threads_unobserved`: active threads
    /// are then found only from starter messages on fetched parent pages.
    #[tool(name = "get_account_coverage")]
    pub async fn get_account_coverage(
        &self,
        Parameters(args): Parameters<super::sync::StatusArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        self.call_tool(
            "get_account_coverage",
            serde_json::to_value(args)
                .map_err(|_| ErrorData::internal_error("invalid status arguments", None))?,
        )
        .await
    }

    /// Run one bounded fair account synchronization round with persisted checkpoints.
    /// Untouched quiet channels precede attempted targets; later rounds backfill older pages and poll
    /// new messages. Empty pages do not prove history permission. Targets with an unread mention
    /// of the account or reply to it are read first, before DMs and other unseen activity; the
    /// fair lane keeps its share of the round unless the mentions outnumber the priority turns.
    /// Role, @everyone and @here mentions are cached and read as other unseen activity. Public threads no round has read
    /// and the account shows no sign of following get no fair turn (a page read on request does
    /// not count; progress
    /// candidate_targets_outside_fair_lane counts them): a round reads them when a mention or other
    /// activity marks them, when channel_ids names them, or in a priority turn no other target takes,
    /// so repeated rounds need not give each of them an initial page.
    /// Refresh discovers current guilds, DMs and channels, at most once per inventory refresh interval;
    /// it crawls thread-search pages only when the operator sets DISCORD_THREAD_DISCOVERY=on
    /// (get_capabilities reports traffic_policy). list_threads still reads one channel's threads on demand.
    /// Use get_sync_progress(job_id); after restart start a new round from persisted checkpoints.
    /// While Discord requires an action of the account (get_capabilities
    /// gateway_session.background_paused_by_required_action), non-dry-run rounds fail with
    /// gateway_required_action until the operator resolves it and clears the record; retrying does not help.
    #[tool(name = "start_account_sync")]
    pub async fn start_account_sync(
        &self,
        Parameters(args): Parameters<AccountSyncArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        limit_or(args.max_targets, 10, 1000)?;
        limit_or(args.page_size, 50, 100)?;
        let mut value = serde_json::to_value(&args)
            .map_err(|_| ErrorData::internal_error("invalid sync arguments", None))?;
        value["refresh_inventory"] = json!(args.refresh_inventory.unwrap_or(true));
        self.call_tool("start_account_sync", value).await
    }

    /// Record explicit local notification, snooze, required action and completion confirmations.
    /// Replaces the entire previous local state for this message; omitted fields become unknown.
    /// Required action and completion need evidence; completion also needs an RFC3339 timestamp.
    /// Acknowledging Discord or posting another message never completes the action. This does not send notifications.
    #[tool(name = "record_inbox_state")]
    pub async fn record_inbox_state(
        &self,
        Parameters(args): Parameters<InboxStateArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        self.call_tool(
            "record_inbox_state",
            serde_json::to_value(args)
                .map_err(|_| ErrorData::internal_error("invalid local state", None))?,
        )
        .await
    }

    /// Cancel a local account sync job at the next page boundary, or a scoped `start_sync`
    /// job immediately (its in-flight request is abandoned), without changing Discord.
    /// Account-job cancellation persists across restart and never triggers an alternate
    /// acquisition route; a cancelled scoped job keeps its progress with status `cancelled`.
    #[tool(name = "cancel_sync")]
    pub async fn cancel_sync(
        &self,
        Parameters(args): Parameters<CancelSyncArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        self.call_tool("cancel_sync", json!({"job_id":args.job_id}))
            .await
    }
}
