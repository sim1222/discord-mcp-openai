//! Bounded, compact cache queries for connector polling.

use rmcp::{
    handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router, ErrorData,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

use super::{limit_or, remote_error, DiscordReaderTools};
use crate::protocol::RpcClientError;

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RecentMentionsArgs {
    /// Exclusive lower message ID. Retain the same lower bound while paging.
    pub since_message_id: String,
    /// Exclusive upper ID from next_before_message_id; omit on the first page.
    pub before_message_id: Option<String>,
    /// Restrict to this server's cached messages.
    pub guild_id: Option<String>,
    /// Restrict to this channel; intersects guild_id when both are supplied.
    pub channel_id: Option<String>,
    /// Maximum returned mentions, 1..50 (default 20). Scanning is also bounded.
    pub limit: Option<u32>,
}

#[tool_router(vis = "pub(crate)", router = recent_inbox_router)]
impl DiscordReaderTools {
    /// Quickly list cached direct mentions and replies after a message ID.
    /// No Discord requests, role/everyone mentions, DMs without mentions, or own posts.
    /// Scans at most 200 candidates. Empty pages can have has_more=true:
    /// continue using next_before_message_id with unchanged since_message_id and scope.
    /// Pages reflect a changing cache, not a fixed snapshot. Cache-only results never
    /// establish absence of new Discord notifications. Sync selected channels separately.
    /// Call get_me first if identity is not initialized. Preview text is truncated;
    /// get_message retrieves full content. Payload is at most 12 KiB of compact JSON;
    /// this call stops waiting after 3 seconds. Existing detailed list_mentions is slower.
    /// `mentions_inbox` says how far start_account_sync's reads of Discord's mentions
    /// inbox reached (`newest_mention_id`, `last_success_at`); mentions newer than
    /// that may be missing from the cache.
    #[tool(name = "list_recent_mentions")]
    pub async fn list_recent_mentions(
        &self,
        Parameters(args): Parameters<RecentMentionsArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let limit = limit_or(args.limit, 20, 50)?;
        let mut params = serde_json::to_value(args)
            .map_err(|_| ErrorData::invalid_params("invalid recent mention arguments", None))?;
        params["limit"] = serde_json::json!(limit);
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            self.client.call("list_recent_mentions", params),
        )
        .await;
        match result {
            Ok(Ok(value)) => compact_result(&value),
            Ok(Err(error)) => Ok(remote_error("list_recent_mentions", error)),
            Err(_) => Ok(remote_error(
                "list_recent_mentions",
                RpcClientError::Timeout,
            )),
        }
    }
}

fn compact_result(value: &Value) -> Result<CallToolResult, ErrorData> {
    let text = serde_json::to_string(value)
        .map_err(|_| ErrorData::internal_error("invalid recent mention response", None))?;
    if text.len() > 12 * 1024 {
        return Err(ErrorData::internal_error(
            "recent mention response exceeds byte budget",
            None,
        ));
    }
    Ok(CallToolResult::success(vec![
        rmcp::model::ContentBlock::text(text),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn escaped_mcp_response_stays_below_connector_budget() {
        let payload = json!({"content": "\"\\\n\u{0000}界".repeat(600)});
        let result = compact_result(&payload).unwrap();
        let response = json!({"jsonrpc":"2.0","id":1,"result":result});
        assert!(serde_json::to_vec(&response).unwrap().len() < 32 * 1024);
        assert!(compact_result(&json!({"content":"x".repeat(12*1024)})).is_err());
    }

    #[tokio::test]
    async fn recent_mentions_deadline_does_not_wait_for_daemon_rpc_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("daemon.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let daemon = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let tools =
            DiscordReaderTools::new(std::sync::Arc::new(crate::protocol::RpcClient::new(socket)));
        let start = std::time::Instant::now();
        let result = tools
            .list_recent_mentions(Parameters(RecentMentionsArgs {
                since_message_id: "1".into(),
                before_message_id: None,
                guild_id: None,
                channel_id: None,
                limit: None,
            }))
            .await
            .unwrap();
        daemon.abort();
        assert_eq!(result.is_error, Some(true));
        assert!(start.elapsed() < Duration::from_secs(5));
    }
}
