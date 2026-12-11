//! Parent-scoped thread search with explicit endpoint limitations.
//!
//! The search is sent only in the web client's archived-thread list form, so
//! it lists archived threads. The web client receives active threads over the
//! Gateway instead.

use discord_api::{
    endpoints::THREAD_SEARCH_PAGE, types::Channel, ApiError, DiscordRequest, RequestPriority,
    SharedDiscordClient,
};
use serde_json::{json, Value};

use crate::credential::CredentialFailure;

#[derive(Debug, thiserror::Error)]
#[error("thread listing failed: {data}")]
pub(crate) struct ThreadListingError {
    data: Value,
    credential: Option<CredentialFailure>,
}

impl ThreadListingError {
    pub(crate) fn payload(&self) -> Value {
        self.data.clone()
    }

    /// Whether the credential, rather than this listing, failed.
    pub(crate) fn credential_failure(&self) -> Option<CredentialFailure> {
        self.credential
    }

    fn local(code: &str, message: &str, context: Value) -> Self {
        Self {
            data: json!({"error_source":"thread_listing", "code":code,
            "operation":"list_threads", "retryable":false, "message":message, "context":context}),
            credential: None,
        }
    }

    fn api(mut error: ApiError, operation: String, context: Value) -> Self {
        error.operation = Some(operation);
        let mut data = crate::credential::discord_failure(&error);
        data["context"] = context;
        Self {
            data,
            credential: CredentialFailure::of(&error),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ThreadQuery {
    channel_id: String,
    guild_id: Option<String>,
    filter: String,
    offset: u32,
}

/// Tags the cursors of the archived-thread order (last message time).
/// Cursors of the earlier order (creation time, active and archived) had
/// the tag `threads` and are refused.
const CURSOR_TAG: &str = "archived_threads";

impl ThreadQuery {
    /// The search account discovery sends for `parent_id`, resuming at
    /// `cursor`. A cursor saved by an earlier build counted another order,
    /// so it restarts the parent at offset 0 instead of failing it.
    pub(crate) fn discovery(
        parent_id: &str,
        guild_id: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<Self, ThreadListingError> {
        let query = |cursor| {
            Self::new(
                Some(parent_id),
                guild_id,
                Some("all"),
                None,
                THREAD_SEARCH_PAGE,
                cursor,
            )
        };
        query(cursor).or_else(|error| match error.payload()["code"].as_str() {
            Some("invalid_cursor") => query(None),
            _ => Err(error),
        })
    }

    pub(crate) fn new(
        channel_id: Option<&str>,
        guild_id: Option<&str>,
        filter: Option<&str>,
        include_archived: Option<bool>,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Self, ThreadListingError> {
        let channel_id = channel_id.ok_or_else(|| ThreadListingError::local("unsupported_scope",
            "user-compatible thread search requires a parent channel_id; guild-wide search is not established",
            json!({"guild_id":guild_id,"required_argument":"channel_id"})))?;
        let filter = match (filter.unwrap_or("all"), include_archived) {
            ("all", Some(true)) => "archived",
            ("all", Some(false)) => "active",
            (filter, _) => filter,
        };
        match filter {
            "archived" | "all" => {}
            "active" => return Err(ThreadListingError::local(
                "unsupported_filter",
                "active threads are not listed: thread search is sent only in the web client's archived-thread form; use archived or all",
                json!({"filter":filter,"channel_id":channel_id}),
            )),
            "joined" => return Err(ThreadListingError::local(
                "unsupported_filter",
                "joined search is not supported by this endpoint; use archived or all",
                json!({"filter":filter,"channel_id":channel_id}),
            )),
            _ => {
                return Err(ThreadListingError::local(
                    "invalid_filter",
                    "filter must be archived or all",
                    json!({"filter":filter}),
                ))
            }
        }
        if !(1..=100).contains(&limit) {
            return Err(ThreadListingError::local(
                "invalid_limit",
                "limit must be between 1 and 100",
                json!({"limit":limit}),
            ));
        }
        let mut query = Self {
            channel_id: channel_id.into(),
            guild_id: guild_id.map(str::to_owned),
            filter: filter.into(),
            offset: 0,
        };
        if let Some(cursor) = cursor {
            let prefix = format!("{CURSOR_TAG}:{channel_id}:{filter}:");
            query.offset = cursor
                .strip_prefix(&prefix)
                .and_then(|value| value.parse::<u32>().ok())
                .filter(|offset| *offset <= 9975)
                .ok_or_else(|| {
                    ThreadListingError::local(
                        "invalid_cursor",
                        "cursor must come from the same channel and filter",
                        json!({"channel_id":channel_id,"filter":filter}),
                    )
                })?;
        }
        Ok(query)
    }

    /// The parent channel whose threads are searched.
    pub(crate) fn channel_id(&self) -> &str {
        &self.channel_id
    }

    /// The failure of a listing whose parent metadata Discord refused.
    pub(crate) fn parent_refused(&self, error: ApiError) -> ThreadListingError {
        let operation = DiscordRequest::GetChannel {
            channel_id: self.channel_id.clone(),
        }
        .path()
        .map(|path| format!("GET {path}"))
        .unwrap_or_else(|_| "GET channel metadata".into());
        ThreadListingError::api(error, operation, self.context())
    }

    /// The failure of a listing whose parent metadata was malformed.
    pub(crate) fn parent_malformed(&self) -> ThreadListingError {
        ThreadListingError::local(
            "invalid_response",
            "malformed parent channel",
            self.context(),
        )
    }

    fn context(&self) -> Value {
        json!({"channel_id":self.channel_id,"filter":self.filter,"offset":self.offset})
    }

    /// Whether the caller asked for active threads too, which this search
    /// cannot list.
    pub(crate) fn omits_active_threads(&self) -> bool {
        self.filter == "all"
    }

    fn search_request(&self) -> DiscordRequest {
        DiscordRequest::ListChannelThreads {
            channel_id: self.channel_id.clone(),
            offset: self.offset,
        }
    }

    fn search_operation(&self) -> String {
        let request = self.search_request();
        let path = request
            .path()
            .unwrap_or_else(|_| "/channels/{invalid}/threads/search".into());
        let query = request
            .query()
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join("&");
        format!("GET {path}?{query}")
    }

    fn validate_parent(&self, channel: &Channel) -> Result<(), ThreadListingError> {
        if channel.id != self.channel_id {
            return Err(ThreadListingError::local(
                "invalid_response",
                "channel metadata ID does not match target",
                self.context(),
            ));
        }
        if !matches!(channel.kind, 0 | 5 | 15 | 16) {
            let mut error = ThreadListingError::local(
                "unsupported_channel_kind",
                "thread search requires a text, announcement, forum or media parent channel",
                self.context(),
            );
            error.data["channel_kind"] = json!(channel.kind);
            return Err(error);
        }
        if self
            .guild_id
            .as_ref()
            .is_some_and(|guild| channel.guild_id.as_ref() != Some(guild))
        {
            return Err(ThreadListingError::local(
                "invalid_scope",
                "channel does not belong to requested guild",
                self.context(),
            ));
        }
        Ok(())
    }

    fn parse_page(&self, value: Value) -> Result<ThreadPage, ThreadListingError> {
        if value.get("code").and_then(Value::as_i64) == Some(110000) {
            return Err(ThreadListingError {
                data: json!({"error_source":"discord","code":"index_not_ready","discord_code":110000,
                "retryable":true,"retry_after_ms":value["retry_after"].as_f64().map(|seconds| (seconds*1000.0) as u64),
                "operation":self.search_operation(),"context":self.context(),"message":"Discord thread search index is not ready"}),
                credential: None,
            });
        }
        let rows = value
            .get("threads")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                ThreadListingError::local(
                    "invalid_response",
                    "expected threads array",
                    self.context(),
                )
            })?;
        let has_more = value
            .get("has_more")
            .and_then(Value::as_bool)
            .ok_or_else(|| {
                ThreadListingError::local(
                    "invalid_response",
                    "expected has_more boolean",
                    self.context(),
                )
            })?;
        if rows.len() > THREAD_SEARCH_PAGE as usize || (rows.is_empty() && has_more) {
            return Err(ThreadListingError::local(
                "invalid_response",
                "thread page cannot be consumed safely",
                self.context(),
            ));
        }
        let mut threads = Vec::new();
        for row in rows {
            let channel: Channel = serde_json::from_value(row.clone()).map_err(|_| {
                ThreadListingError::local(
                    "invalid_response",
                    "malformed thread entry",
                    self.context(),
                )
            })?;
            if !matches!(channel.kind, 10..=12)
                || channel.parent_id.is_none()
                || channel.thread_metadata.is_none()
            {
                return Err(ThreadListingError::local(
                    "invalid_response",
                    "thread entry lacks type, parent or metadata",
                    self.context(),
                ));
            }
            if channel.parent_id.as_deref() == Some(&self.channel_id) {
                if self.filter == "archived"
                    && channel
                        .thread_metadata
                        .as_ref()
                        .and_then(|meta| meta.archived)
                        != Some(true)
                {
                    return Err(ThreadListingError::local(
                        "invalid_response",
                        "thread entry does not match archived filter",
                        self.context(),
                    ));
                }
                threads.push(channel);
            }
        }
        let offset = self.offset + rows.len() as u32;
        let next_cursor = if has_more && offset <= 9975 {
            Some(format!(
                "{CURSOR_TAG}:{}:{}:{offset}",
                self.channel_id, self.filter
            ))
        } else {
            None
        };
        let search_window_exhausted = has_more && next_cursor.is_none();
        Ok(ThreadPage {
            threads,
            next_cursor,
            has_more,
            effective_limit: THREAD_SEARCH_PAGE,
            search_window_exhausted,
        })
    }
}

#[derive(Debug)]
pub(crate) struct ThreadPage {
    pub(crate) threads: Vec<Channel>,
    pub(crate) next_cursor: Option<String>,
    pub(crate) has_more: bool,
    pub(crate) effective_limit: u32,
    pub(crate) search_window_exhausted: bool,
}

#[async_trait::async_trait]
pub(crate) trait ThreadListing {
    /// One page of `query`'s thread search under `parent`, the caller's
    /// metadata of the parent channel; nothing else is requested.
    async fn list(
        &self,
        query: &ThreadQuery,
        parent: &Channel,
    ) -> Result<ThreadPage, ThreadListingError>;
}

pub(crate) struct DiscordThreadListing {
    client: SharedDiscordClient,
    priority: RequestPriority,
}

impl DiscordThreadListing {
    /// A listing for interactive tool calls.
    pub(crate) fn new(client: SharedDiscordClient) -> Self {
        Self {
            client,
            priority: RequestPriority::Interactive,
        }
    }

    /// A listing for background jobs, which yields the reserved interactive capacity.
    pub(crate) fn background(client: SharedDiscordClient) -> Self {
        Self {
            client,
            priority: RequestPriority::Background,
        }
    }

    #[allow(clippy::result_large_err)]
    async fn get(&self, request: &DiscordRequest) -> Result<Value, ApiError> {
        match self.priority {
            RequestPriority::Interactive => self.client.execute_for(request).await,
            RequestPriority::Background => self.client.execute_for_background(request).await,
        }
    }
}

#[async_trait::async_trait]
impl ThreadListing for DiscordThreadListing {
    async fn list(
        &self,
        query: &ThreadQuery,
        parent: &Channel,
    ) -> Result<ThreadPage, ThreadListingError> {
        query.validate_parent(parent)?;
        let value = self.get(&query.search_request()).await.map_err(|error| {
            ThreadListingError::api(error, query.search_operation(), query.context())
        })?;
        query.parse_page(value).map_err(|mut error| {
            error.data["operation"] = json!(query.search_operation());
            error
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Request lines received by a local Discord stub and the priorities recorded by the
    /// client's per-request span, both in order.
    async fn requests_of(
        listing: impl FnOnce(SharedDiscordClient) -> DiscordThreadListing,
    ) -> (Vec<String>, Vec<String>) {
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tracing_subscriber::{fmt::format::FmtSpan, layer::SubscriberExt};

        #[derive(Clone, Default)]
        struct Logs(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Logs {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let received = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&received);
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (read, mut write) = stream.into_split();
                let mut lines = BufReader::new(read).lines();
                let request_line = lines.next_line().await.unwrap().unwrap();
                recorded.lock().unwrap().push(request_line.clone());
                while let Some(line) = lines.next_line().await.unwrap() {
                    if line.is_empty() {
                        break;
                    }
                }
                let body = if request_line.contains("/threads/search") {
                    r#"{"threads":[],"has_more":false}"#
                } else {
                    r#"{"id":"200","type":0,"guild_id":"42"}"#
                };
                let response = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}", body.len());
                write.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = discord_api::DiscordClient::with_options(
            discord_api::Token::new("test-token").unwrap(),
            discord_api::TokenKind::User,
            base,
            4,
        )
        .unwrap();
        // A permanent level-less global dispatcher keeps tracing's cached max level and
        // callsite interest from being lowered by other tests' short-lived subscribers.
        let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_span_events(FmtSpan::NEW)
                .with_writer(move || writer.clone()),
        );
        let _guard = tracing::subscriber::set_default(subscriber);
        let query = ThreadQuery::new(Some("200"), None, Some("all"), None, 25, None).unwrap();
        let parent = Channel {
            id: "200".into(),
            guild_id: Some("42".into()),
            kind: 0,
            ..Channel::default()
        };
        listing(Arc::new(client))
            .list(&query, &parent)
            .await
            .unwrap();
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let priorities = text
            .lines()
            .filter(|line| line.ends_with("new"))
            .filter_map(|line| line.split("priority=").nth(1))
            .map(|rest| {
                rest.split(['}', ' '])
                    .next()
                    .unwrap()
                    .trim_matches('"')
                    .to_string()
            })
            .collect();
        let received = received.lock().unwrap().clone();
        (received, priorities)
    }

    #[tokio::test]
    async fn a_listing_sends_only_the_search_at_its_priority() {
        for (listing, priority) in [
            (DiscordThreadListing::background as fn(_) -> _, "background"),
            (DiscordThreadListing::new, "interactive"),
        ] {
            let (requests, priorities) = requests_of(listing).await;
            assert_eq!(priorities, vec![priority]);
            assert_eq!(
                requests.len(),
                1,
                "no parent metadata request: {requests:?}"
            );
            assert!(
                requests[0].contains("/channels/200/threads/search?"),
                "{requests:?}"
            );
        }
    }

    fn query(filter: &str, limit: u32, cursor: Option<&str>) -> ThreadQuery {
        ThreadQuery::new(Some("200"), None, Some(filter), None, limit, cursor).unwrap()
    }

    fn query_string(request: &DiscordRequest) -> String {
        request
            .query()
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join("&")
    }

    #[test]
    fn query_accepts_archived_and_rejects_unsupported_inputs() {
        let query = query("archived", 1, None);
        assert_eq!(query.offset, 0);
        for (channel, filter, include_archived, code) in [
            (None, "archived", None, "unsupported_scope"),
            (Some("200"), "joined", None, "unsupported_filter"),
            (Some("200"), "active", None, "unsupported_filter"),
            (Some("200"), "all", Some(false), "unsupported_filter"),
            (Some("200"), "nonsense", None, "invalid_filter"),
        ] {
            let error =
                ThreadQuery::new(channel, Some("42"), Some(filter), include_archived, 1, None)
                    .unwrap_err();
            assert_eq!(error.payload()["code"], code);
            assert_eq!(error.payload()["retryable"], false);
        }
        assert!(
            ThreadQuery::new(Some("200"), None, Some("archived"), None, 1, Some("300")).is_err()
        );
        assert!(ThreadQuery::new(
            Some("201"),
            None,
            Some("archived"),
            None,
            1,
            Some("archived_threads:200:archived:1")
        )
        .is_err());
    }

    #[test]
    fn cursors_counted_in_the_old_order_are_refused() {
        for cursor in ["threads:200:all:25", "threads:200:archived:25"] {
            let filter = cursor.split(':').nth(2).unwrap();
            let error = ThreadQuery::new(Some("200"), None, Some(filter), None, 25, Some(cursor))
                .unwrap_err();
            assert_eq!(error.payload()["code"], "invalid_cursor");
        }
    }

    #[test]
    fn discovery_restarts_a_parent_whose_saved_cursor_counted_the_old_order() {
        for (cursor, offset) in [
            (None, 0),
            (Some("archived_threads:200:all:50"), 50),
            (Some("threads:200:all:50"), 0),
        ] {
            let query = ThreadQuery::discovery("200", Some("42"), cursor).unwrap();
            assert_eq!(query.offset, offset, "{cursor:?}");
            assert_eq!(query.filter, "all");
            assert!(query.omits_active_threads());
        }
    }

    #[test]
    fn every_filter_sends_the_web_clients_archived_list_form() {
        for (filter, limit, cursor, offset) in [
            ("all", 1, None, 0),
            ("all", 100, Some("archived_threads:200:all:25"), 25),
            ("archived", 25, Some("archived_threads:200:archived:50"), 50),
        ] {
            let query = query(filter, limit, cursor);
            assert_eq!(
                query_string(&query.search_request()),
                format!(
                    "archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset={offset}"
                )
            );
        }
        let archived = ThreadQuery::new(Some("200"), None, None, Some(true), 1, None).unwrap();
        assert_eq!(archived.context()["filter"], "archived");
        assert!(query("all", 1, None).omits_active_threads());
        assert!(!query("archived", 1, None).omits_active_threads());
    }

    #[test]
    fn page_validates_shape_and_index_pending_instead_of_empty_success() {
        let query = query("archived", 1, None);
        assert_eq!(
            query.parse_page(json!({})).unwrap_err().payload()["code"],
            "invalid_response"
        );
        let pending = query
            .parse_page(json!({"code":110000,"message":"Index not available","retry_after":2}))
            .unwrap_err()
            .payload();
        assert_eq!(pending["code"], "index_not_ready");
        assert_eq!(pending["retryable"], true);
        assert_eq!(pending["discord_code"], 110000);
        assert_eq!(pending["operation"], "GET /channels/200/threads/search?archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset=0");
    }

    #[test]
    fn paging_advances_by_consumed_records_and_rejects_malformed_rows() {
        let query = query("all", 1, None);
        let page = query
            .parse_page(json!({"threads":[
            {"id":"300","type":11,"parent_id":"201","thread_metadata":{"archived":true}},
            {"id":"301","type":11,"parent_id":"200","thread_metadata":{"archived":true}}
        ],"has_more":true}))
            .unwrap();
        assert_eq!(page.threads.len(), 1);
        assert_eq!(page.effective_limit, 25);
        assert_eq!(
            page.next_cursor.as_deref(),
            Some("archived_threads:200:all:2")
        );
        assert!(query
            .parse_page(json!({"threads":[{"bad":"row"}],"has_more":false}))
            .is_err());
        assert!(query
            .parse_page(json!({"threads":[],"has_more":true}))
            .is_err());
        let rows: Vec<_> = (0..26)
            .map(|id| json!({"id":(300 + id).to_string(),"type":11,"parent_id":"200","thread_metadata":{"archived":true}}))
            .collect();
        assert!(query
            .parse_page(json!({"threads":rows,"has_more":true}))
            .is_err());
    }

    #[test]
    fn only_the_archived_filter_requires_archived_rows() {
        let active_row = json!({"threads":[{"id":"301","type":11,"parent_id":"200","thread_metadata":{"archived":false}}],"has_more":false});
        assert_eq!(
            query("archived", 25, None)
                .parse_page(active_row.clone())
                .unwrap_err()
                .payload()["code"],
            "invalid_response"
        );
        assert_eq!(
            query("all", 25, None)
                .parse_page(active_row)
                .unwrap()
                .threads
                .len(),
            1
        );
    }

    #[test]
    fn final_search_window_page_preserves_observations_and_marks_exhaustion() {
        let query = query("archived", 1, Some("archived_threads:200:archived:9975"));
        let page=query.parse_page(json!({"threads":[{"id":"300","type":11,"parent_id":"200","thread_metadata":{"archived":true}}],"has_more":true})).unwrap();
        assert_eq!(page.threads.len(), 1);
        assert_eq!(page.next_cursor, None);
        assert!(page.has_more);
        assert!(page.search_window_exhausted);
        assert!(ThreadQuery::new(
            Some("200"),
            None,
            Some("archived"),
            None,
            1,
            Some("archived_threads:200:archived:9976")
        )
        .is_err());
    }

    #[test]
    fn parent_kind_guard_explains_unsupported_channels() {
        let query = query("archived", 1, None);
        for kind in [1, 2, 3, 4, 10, 11, 12, 13] {
            let error = query
                .validate_parent(&Channel {
                    id: "200".into(),
                    kind,
                    ..Channel::default()
                })
                .unwrap_err();
            assert_eq!(error.payload()["code"], "unsupported_channel_kind");
            assert_eq!(error.payload()["channel_kind"], kind);
        }
        for kind in [0, 5, 15, 16] {
            query
                .validate_parent(&Channel {
                    id: "200".into(),
                    kind,
                    ..Channel::default()
                })
                .unwrap();
        }
    }
}
