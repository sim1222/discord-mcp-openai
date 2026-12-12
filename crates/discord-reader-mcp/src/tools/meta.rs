//! Meta tools: identity and capability discovery.

use rmcp::{model::CallToolResult, tool, tool_router, ErrorData};
use serde_json::json;

use super::DiscordReaderTools;

#[tool_router(vis = "pub(crate)", router = meta_router)]
impl DiscordReaderTools {
    /// Show the current account's identity.
    ///
    /// Returns JSON: `{"me": {"id", "username", "global_name", "bot",
    /// "discriminator", "avatar"}}`. Use the `id` to interpret `mentions`,
    /// `matched_by` and `author.id` fields instead of inferring identity from
    /// DM authors. Discord is asked once per daemon process; later calls
    /// answer from memory.
    #[tool(name = "get_me")]
    pub async fn get_me(&self) -> Result<CallToolResult, ErrorData> {
        self.call_tool("get_me", json!({})).await
    }

    /// Show what this server supports under the current credential kind.
    ///
    /// Returns JSON: `{"auth": "user"|"bot", "credential": {"status":
    /// "ok"|"rejected", "at", "via", "rotated", "rotated_at"},
    /// "authenticated_user_id", "identity_error", "client_profile":
    /// "reader"|"browser", "gateway_observation":
    /// "on_demand"|"disabled"|"persistent", "gateway_session": {"mode",
    /// "state", "live", "as_of", "required_action_present", ...},
    /// "client_afk": {"identify_presence": null|{...},
    /// "presence_updates_sent": false, ...}, "methods": {"<tool>":
    /// {"supported": bool|"partial", "notes": ...}}, "limitations": [...]}`.
    /// Discord restricts some endpoints to bot tokens (for example the
    /// guild-wide active-thread listing, error code 20002); this table says
    /// which tools work, which are partial, and
    /// what to use instead. Check this before assuming a tool is callable.
    /// When Discord rejected the credential, this still answers, with
    /// `credential.status: "rejected"`, `authenticated_user_id: null` and
    /// the `credential_rejected` error (with its `action`) in
    /// `identity_error`. Any other identity failure is returned as an error
    /// that carries `credential` beside it.
    /// `gateway_observation` is the operator's DISCORD_GATEWAY_OBSERVATION
    /// mode (revision 12 reports `on_demand` where it reported `enabled`):
    /// when `"disabled"`, `get_read_state` never opens a Gateway session and
    /// answers refresh requests from retained observations with
    /// `refresh_skipped`, as `"on_demand"` does while a credential rejection
    /// or a required action is on record. When `"persistent"`, one background session keeps
    /// the local cache current and `gateway_session` reports its state.
    /// A required action (`gateway_session.required_action_present` or
    /// `gateway_session.holds.required_action_on_record`) stops the session
    /// and pauses `start_account_sync` until the operator clears the record.
    /// `gateway_session.holds` only stops Gateway IDENTIFY (and, for a
    /// required action, background rounds); whether the token works over
    /// REST is `credential`.
    /// `traffic_policy` is the operator's limit on traffic the daemon starts
    /// by itself: `thread_discovery` ("off" or "on", DISCORD_THREAD_DISCOVERY)
    /// and `inventory_refresh_interval_seconds`
    /// (DISCORD_INVENTORY_REFRESH_INTERVAL), the time inventory answers from
    /// the cache before Discord is asked again. `traffic_policy.request_budget`
    /// is the most the daemon sends to Discord, whoever asks; a call beyond it
    /// gets a cached answer with `fallback_reason: "bridge_rate_limited"` or a
    /// retryable `bridge_rate_limited` error with `retry_after_ms`. A refused
    /// identity read appears in `identity_error` here.
    #[tool(name = "get_capabilities")]
    pub async fn get_capabilities(&self) -> Result<CallToolResult, ErrorData> {
        self.call_tool("get_capabilities", json!({})).await
    }
}
