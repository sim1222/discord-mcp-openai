//! Discord REST endpoint allowlist.
//!
//! Every Discord request the daemon can make is represented by a variant of
//! [`DiscordRequest`]. There is no way to express an arbitrary URL, an
//! arbitrary path, or any HTTP method other than `GET` in this API surface.
//! This is the primary write-prevention control: write endpoints simply do
//! not exist at the type level.

use crate::client::DiscordError;

/// Base URL of the Discord REST API. Requests are always built from this
/// constant; callers cannot supply their own host or scheme.
///
/// Version 9 is what the official web client uses for every REST call and
/// what the Gateway connection already uses.
pub const API_BASE: &str = "https://discord.com/api/v9";

/// Largest `limit` of one `GET /channels/{channel.id}/messages` read: the
/// web client's largest channel read (its notification inbox batch). A
/// larger page is refused before anything is sent.
pub const MAX_MESSAGES_PER_PAGE: u8 = 50;

/// Rows in one page of [`DiscordRequest::ListChannelThreads`]: the fixed
/// `limit` of the web client's archived-thread list.
pub const THREAD_SEARCH_PAGE: u32 = 25;

/// Results in one page of a message search. The web client sends no
/// `limit`; Discord's page is 25, and `offset` steps by it.
pub const MESSAGE_SEARCH_PAGE: u32 = 25;

/// Mentions in one page of [`DiscordRequest::GetRecentMentions`]: the fixed
/// `limit` of the web client's notification inbox. A shorter page is the last.
pub const RECENT_MENTIONS_PAGE: u8 = 25;

/// The only HTTP method this crate ever sends.
pub const READ_ONLY_METHOD: &str = "GET";

/// Every Discord REST operation the daemon supports.
///
/// All variants map to `GET`. Write operations (send/edit/delete message,
/// reactions, guild membership, profile edits, typing, webhooks, ...) are
/// deliberately not representable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscordRequest {
    /// `GET /users/@me`
    GetCurrentUser,
    /// `GET /users/@me/guilds`
    ListGuilds {
        limit: u8,
        before: Option<String>,
        after: Option<String>,
    },
    /// `GET /guilds/{guild.id}`
    GetGuild { guild_id: String },
    /// `GET /guilds/{guild.id}/channels`
    GetGuildChannels { guild_id: String },
    /// `GET /guilds/{guild.id}/threads/active`
    GetGuildActiveThreads { guild_id: String },
    /// `GET /channels/{channel.id}`
    GetChannel { channel_id: String },
    /// `GET /channels/{channel.id}/messages`
    GetMessages {
        channel_id: String,
        limit: u8,
        before: Option<String>,
        after: Option<String>,
        around: Option<String>,
    },
    /// `GET /channels/{channel.id}/messages/{message.id}`
    GetMessage {
        channel_id: String,
        message_id: String,
    },
    /// `GET /users/@me/channels` (DM / group DM listing)
    ListUserDmChannels,
    /// `GET /users/@me/guilds/{guild.id}/member` (own member in one guild)
    GetOwnGuildMember { guild_id: String },
    /// `GET /channels/{channel.id}/threads/search` in the web client's
    /// archived-thread list form: archived threads, most recent message
    /// first, [`THREAD_SEARCH_PAGE`] per page. Active threads are not listed.
    ListChannelThreads {
        channel_id: String,
        /// Number of search records already consumed.
        offset: u32,
    },
    /// `GET /channels/{channel.id}/messages/search`: how the web client
    /// searches a DM or group DM. Server channels use
    /// [`Self::SearchGuildMessages`].
    SearchChannelMessages {
        channel_id: String,
        content: Option<String>,
        sort: MessageSearchSort,
        /// Results already consumed, in steps of [`MESSAGE_SEARCH_PAGE`].
        offset: u32,
    },
    /// `GET /guilds/{guild.id}/messages/search?channel_id=…`: how the web
    /// client searches one server channel.
    SearchGuildMessages {
        guild_id: String,
        channel_id: String,
        content: Option<String>,
        sort: MessageSearchSort,
        /// Results already consumed, in steps of [`MESSAGE_SEARCH_PAGE`].
        offset: u32,
    },
    /// `GET /channels/{channel.id}/threads/{thread.id}` (one thread's metadata)
    GetThread { thread_id: String },
    /// `GET /channels/{channel.id}/messages/{message.id}/events`
    /// (message-linked scheduled events; user-account accessible)
    GetMessageEvents {
        channel_id: String,
        message_id: String,
    },
    /// `GET /channels/{channel.id}/threads/archived/public`
    ListPublicArchivedThreads {
        channel_id: String,
        /// ISO-8601 timestamp cursor: show threads archived before this.
        before: Option<String>,
        limit: u32,
    },
    /// `GET /channels/{channel.id}/threads/archived/private`
    ListPrivateArchivedThreads {
        channel_id: String,
        before: Option<String>,
        limit: u32,
    },
    /// `GET /channels/{channel.id}/users/@me/threads/archived/private`
    ListJoinedPrivateArchivedThreads {
        channel_id: String,
        before: Option<String>,
        limit: u32,
    },
    /// `GET /users/@me/mentions` in the web client's notification inbox
    /// form: [`RECENT_MENTIONS_PAGE`] mentions of the account in every guild
    /// and DM, role and `@everyone` mentions included, newest first, older
    /// than `before` when given.
    GetRecentMentions { before: Option<String> },
}

/// Result order of a message search: the three orders the web client offers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MessageSearchSort {
    /// `sort_by=timestamp&sort_order=desc`, the web client's default.
    #[default]
    Newest,
    /// `sort_by=timestamp&sort_order=asc`.
    Oldest,
    /// `sort_by=relevance&sort_order=desc`.
    Relevance,
}

impl MessageSearchSort {
    fn sort_by(self) -> &'static str {
        match self {
            Self::Newest | Self::Oldest => "timestamp",
            Self::Relevance => "relevance",
        }
    }

    fn sort_order(self) -> &'static str {
        match self {
            Self::Newest | Self::Relevance => "desc",
            Self::Oldest => "asc",
        }
    }
}

impl DiscordRequest {
    /// The HTTP method. This is always `GET`; kept as a method so the
    /// lowest layer can re-assert the invariant on every request.
    pub fn method(&self) -> &'static str {
        READ_ONLY_METHOD
    }

    /// Route template used as the rate limit bucket key.
    pub fn bucket_key(&self) -> String {
        match self {
            Self::GetCurrentUser => "GET /users/@me".to_string(),
            Self::ListGuilds { .. } => "GET /users/@me/guilds".to_string(),
            Self::GetGuild { .. } => "GET /guilds/{guild.id}".to_string(),
            Self::GetGuildChannels { .. } => "GET /guilds/{guild.id}/channels".to_string(),
            Self::GetGuildActiveThreads { .. } => {
                "GET /guilds/{guild.id}/threads/active".to_string()
            }
            Self::GetChannel { .. } => "GET /channels/{channel.id}".to_string(),
            Self::GetMessages { .. } => "GET /channels/{channel.id}/messages".to_string(),
            Self::GetMessage { .. } => {
                "GET /channels/{channel.id}/messages/{message.id}".to_string()
            }
            Self::ListUserDmChannels => "GET /users/@me/channels".to_string(),
            Self::GetOwnGuildMember { .. } => "GET /users/@me/guilds/{guild.id}/member".to_string(),
            Self::ListChannelThreads { .. } => {
                "GET /channels/{channel.id}/threads/search".to_string()
            }
            Self::SearchChannelMessages { .. } => {
                "GET /channels/{channel.id}/messages/search".to_string()
            }
            Self::SearchGuildMessages { .. } => {
                "GET /guilds/{guild.id}/messages/search".to_string()
            }
            Self::GetThread { .. } => "GET /channels/{channel.id}/threads/{thread.id}".to_string(),
            Self::GetMessageEvents { .. } => {
                "GET /channels/{channel.id}/messages/{message.id}/events".to_string()
            }
            Self::ListPublicArchivedThreads { .. } => {
                "GET /channels/{channel.id}/threads/archived/public".to_string()
            }
            Self::ListPrivateArchivedThreads { .. } => {
                "GET /channels/{channel.id}/threads/archived/private".to_string()
            }
            Self::ListJoinedPrivateArchivedThreads { .. } => {
                "GET /channels/{channel.id}/users/@me/threads/archived/private".to_string()
            }
            Self::GetRecentMentions { .. } => "GET /users/@me/mentions".to_string(),
        }
    }

    /// Key of the rate limit bucket this request counts against: the route
    /// template plus Discord's major parameter (channel or guild id), so a
    /// throttled channel does not block other channels. Routes without a
    /// major parameter (including `/users/@me/guilds/{guild.id}/member`)
    /// share one bucket.
    pub(crate) fn rate_limit_key(&self) -> String {
        match self.major_parameter() {
            Some(id) => format!("{}:{id}", self.bucket_key()),
            None => self.bucket_key(),
        }
    }

    fn major_parameter(&self) -> Option<&str> {
        match self {
            Self::GetCurrentUser
            | Self::ListGuilds { .. }
            | Self::ListUserDmChannels
            | Self::GetOwnGuildMember { .. }
            | Self::GetRecentMentions { .. } => None,
            Self::GetGuild { guild_id }
            | Self::GetGuildChannels { guild_id }
            | Self::GetGuildActiveThreads { guild_id }
            | Self::SearchGuildMessages { guild_id, .. } => Some(guild_id),
            Self::GetThread { thread_id } => Some(thread_id),
            Self::GetChannel { channel_id }
            | Self::GetMessages { channel_id, .. }
            | Self::GetMessage { channel_id, .. }
            | Self::ListChannelThreads { channel_id, .. }
            | Self::SearchChannelMessages { channel_id, .. }
            | Self::GetMessageEvents { channel_id, .. }
            | Self::ListPublicArchivedThreads { channel_id, .. }
            | Self::ListPrivateArchivedThreads { channel_id, .. }
            | Self::ListJoinedPrivateArchivedThreads { channel_id, .. } => Some(channel_id),
        }
    }

    /// Path (without query string) for this request.
    ///
    /// Identifiers in the path, the message and guild page cursors and the
    /// searched channel are validated as Discord snowflakes (ASCII digits)
    /// here, so a hostile or malformed identifier can never alter the
    /// request. The archived-thread routes' `before` is a timestamp and is
    /// sent as given. A message page larger than [`MAX_MESSAGES_PER_PAGE`] is
    /// refused here too.
    pub fn path(&self) -> Result<String, DiscordError> {
        let path = match self {
            Self::GetCurrentUser => "/users/@me".to_string(),
            Self::ListGuilds { before, after, .. } => {
                for cursor in [before, after].into_iter().flatten() {
                    snowflake(cursor)?;
                }
                "/users/@me/guilds".to_string()
            }
            Self::GetGuild { guild_id } => format!("/guilds/{}", snowflake(guild_id)?),
            Self::GetGuildChannels { guild_id } => {
                format!("/guilds/{}/channels", snowflake(guild_id)?)
            }
            Self::GetGuildActiveThreads { guild_id } => {
                format!("/guilds/{}/threads/active", snowflake(guild_id)?)
            }
            Self::GetChannel { channel_id } => format!("/channels/{}", snowflake(channel_id)?),
            Self::GetMessages {
                channel_id,
                limit,
                before,
                after,
                around,
            } => {
                if *limit > MAX_MESSAGES_PER_PAGE {
                    return Err(DiscordError::MessagePageTooLarge(*limit));
                }
                for cursor in [before, after, around].into_iter().flatten() {
                    snowflake(cursor)?;
                }
                format!("/channels/{}/messages", snowflake(channel_id)?)
            }
            Self::GetMessage {
                channel_id,
                message_id,
            } => format!(
                "/channels/{}/messages/{}",
                snowflake(channel_id)?,
                snowflake(message_id)?
            ),
            Self::ListUserDmChannels => "/users/@me/channels".to_string(),
            Self::GetOwnGuildMember { guild_id } => {
                format!("/users/@me/guilds/{}/member", snowflake(guild_id)?)
            }
            Self::ListChannelThreads { channel_id, .. } => {
                format!("/channels/{}/threads/search", snowflake(channel_id)?)
            }
            Self::SearchChannelMessages { channel_id, .. } => {
                format!("/channels/{}/messages/search", snowflake(channel_id)?)
            }
            Self::SearchGuildMessages {
                guild_id,
                channel_id,
                ..
            } => {
                snowflake(channel_id)?;
                format!("/guilds/{}/messages/search", snowflake(guild_id)?)
            }
            Self::GetThread { thread_id } => {
                format!(
                    "/channels/{}/threads/{}",
                    snowflake(thread_id)?,
                    snowflake(thread_id)?
                )
            }
            Self::GetMessageEvents {
                channel_id,
                message_id,
            } => format!(
                "/channels/{}/messages/{}/events",
                snowflake(channel_id)?,
                snowflake(message_id)?
            ),
            Self::ListPublicArchivedThreads { channel_id, .. } => {
                format!(
                    "/channels/{}/threads/archived/public",
                    snowflake(channel_id)?
                )
            }
            Self::ListPrivateArchivedThreads { channel_id, .. } => {
                format!(
                    "/channels/{}/threads/archived/private",
                    snowflake(channel_id)?
                )
            }
            Self::ListJoinedPrivateArchivedThreads { channel_id, .. } => {
                format!(
                    "/channels/{}/users/@me/threads/archived/private",
                    snowflake(channel_id)?
                )
            }
            Self::GetRecentMentions { before } => {
                if let Some(before) = before {
                    snowflake(before)?;
                }
                "/users/@me/mentions".to_string()
            }
        };
        Ok(path)
    }

    /// Query string parameters.
    pub fn query(&self) -> Vec<(String, String)> {
        let mut q = Vec::new();
        match self {
            Self::ListGuilds {
                limit,
                before,
                after,
            } => {
                q.push(("limit".into(), limit.to_string()));
                push_opt(&mut q, "before", before);
                push_opt(&mut q, "after", after);
            }
            // The web client's key order: before, after, limit, around.
            Self::GetMessages {
                limit,
                before,
                after,
                around,
                ..
            } => {
                push_opt(&mut q, "before", before);
                push_opt(&mut q, "after", after);
                q.push(("limit".into(), limit.to_string()));
                push_opt(&mut q, "around", around);
            }
            Self::ListChannelThreads { offset, .. } => {
                q.push(("archived".into(), "true".into()));
                q.push(("sort_by".into(), "last_message_time".into()));
                q.push(("sort_order".into(), "desc".into()));
                q.push(("limit".into(), THREAD_SEARCH_PAGE.to_string()));
                q.push(("offset".into(), offset.to_string()));
            }
            Self::SearchChannelMessages {
                content,
                sort,
                offset,
                ..
            } => {
                push_opt(&mut q, "content", content);
                push_search_page(&mut q, *sort, *offset);
            }
            Self::SearchGuildMessages {
                channel_id,
                content,
                sort,
                offset,
                ..
            } => {
                push_opt(&mut q, "content", content);
                q.push(("channel_id".into(), channel_id.clone()));
                push_search_page(&mut q, *sort, *offset);
            }
            Self::ListPublicArchivedThreads { before, limit, .. }
            | Self::ListPrivateArchivedThreads { before, limit, .. }
            | Self::ListJoinedPrivateArchivedThreads { before, limit, .. } => {
                push_opt(&mut q, "before", before);
                q.push(("limit".into(), limit.to_string()));
            }
            // The inbox's key order; it passes no guild_id, so none is sent.
            Self::GetRecentMentions { before } => {
                push_opt(&mut q, "before", before);
                q.push(("limit".into(), RECENT_MENTIONS_PAGE.to_string()));
                q.push(("roles".into(), "true".into()));
                q.push(("everyone".into(), "true".into()));
                q.push(("feature".into(), "notifications-inbox".into()));
            }
            _ => {}
        }
        q
    }
}

/// The order and page position of a message search, after its filters, as
/// the web client sends them. It sends no `limit`.
fn push_search_page(q: &mut Vec<(String, String)>, sort: MessageSearchSort, offset: u32) {
    q.push(("sort_by".into(), sort.sort_by().into()));
    q.push(("sort_order".into(), sort.sort_order().into()));
    q.push(("offset".into(), offset.to_string()));
}

fn push_opt(q: &mut Vec<(String, String)>, key: &str, value: &Option<String>) {
    if let Some(v) = value {
        q.push((key.to_string(), v.clone()));
    }
}

/// Validate a Discord snowflake: non-empty, ASCII digits only, bounded length.
fn snowflake(id: &str) -> Result<&str, DiscordError> {
    if id.is_empty() || id.len() > 20 || !id.bytes().all(|b| b.is_ascii_digit()) {
        return Err(DiscordError::InvalidIdentifier(id.to_string()));
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all_requests() -> Vec<DiscordRequest> {
        vec![
            DiscordRequest::GetCurrentUser,
            DiscordRequest::ListGuilds {
                limit: 50,
                before: None,
                after: None,
            },
            DiscordRequest::GetGuild {
                guild_id: "1".into(),
            },
            DiscordRequest::GetGuildChannels {
                guild_id: "1".into(),
            },
            DiscordRequest::GetGuildActiveThreads {
                guild_id: "1".into(),
            },
            DiscordRequest::GetChannel {
                channel_id: "2".into(),
            },
            DiscordRequest::GetMessages {
                channel_id: "2".into(),
                limit: 50,
                before: None,
                after: None,
                around: None,
            },
            DiscordRequest::GetMessage {
                channel_id: "2".into(),
                message_id: "3".into(),
            },
            DiscordRequest::ListUserDmChannels,
            DiscordRequest::GetOwnGuildMember {
                guild_id: "1".into(),
            },
            DiscordRequest::ListChannelThreads {
                channel_id: "2".into(),
                offset: 0,
            },
            DiscordRequest::SearchChannelMessages {
                channel_id: "2".into(),
                content: Some("hello".into()),
                sort: MessageSearchSort::Newest,
                offset: 0,
            },
            DiscordRequest::SearchGuildMessages {
                guild_id: "1".into(),
                channel_id: "2".into(),
                content: Some("hello".into()),
                sort: MessageSearchSort::Newest,
                offset: 0,
            },
            DiscordRequest::GetThread {
                thread_id: "5".into(),
            },
            DiscordRequest::GetMessageEvents {
                channel_id: "2".into(),
                message_id: "3".into(),
            },
            DiscordRequest::ListPublicArchivedThreads {
                channel_id: "2".into(),
                before: None,
                limit: 50,
            },
            DiscordRequest::ListPrivateArchivedThreads {
                channel_id: "2".into(),
                before: None,
                limit: 50,
            },
            DiscordRequest::ListJoinedPrivateArchivedThreads {
                channel_id: "2".into(),
                before: None,
                limit: 50,
            },
            DiscordRequest::GetRecentMentions { before: None },
        ]
    }

    fn query_string(req: &DiscordRequest) -> String {
        req.query()
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join("&")
    }

    fn messages(
        limit: u8,
        before: Option<&str>,
        after: Option<&str>,
        around: Option<&str>,
    ) -> DiscordRequest {
        DiscordRequest::GetMessages {
            channel_id: "2".into(),
            limit,
            before: before.map(Into::into),
            after: after.map(Into::into),
            around: around.map(Into::into),
        }
    }

    #[test]
    fn rest_requests_use_the_web_clients_api_version() {
        assert_eq!(API_BASE, "https://discord.com/api/v9");
    }

    #[test]
    fn message_pages_keep_the_web_clients_parameter_order() {
        assert_eq!(query_string(&messages(50, None, None, None)), "limit=50");
        assert_eq!(
            query_string(&messages(30, Some("9"), None, None)),
            "before=9&limit=30"
        );
        assert_eq!(
            query_string(&messages(50, None, Some("9"), None)),
            "after=9&limit=50"
        );
        assert_eq!(
            query_string(&messages(1, None, None, Some("9"))),
            "limit=1&around=9"
        );
    }

    #[test]
    fn message_pages_above_the_web_clients_largest_read_are_refused() {
        assert_eq!(MAX_MESSAGES_PER_PAGE, 50);
        assert!(messages(MAX_MESSAGES_PER_PAGE, None, None, None)
            .path()
            .is_ok());
        for limit in [MAX_MESSAGES_PER_PAGE + 1, 100, u8::MAX] {
            assert!(
                matches!(
                    messages(limit, None, None, None).path(),
                    Err(DiscordError::MessagePageTooLarge(refused)) if refused == limit
                ),
                "limit {limit} must be refused"
            );
        }
    }

    #[test]
    fn thread_search_uses_the_web_clients_archived_list_form() {
        let request = DiscordRequest::ListChannelThreads {
            channel_id: "2".into(),
            offset: 50,
        };
        assert_eq!(request.path().unwrap(), "/channels/2/threads/search");
        assert_eq!(
            query_string(&request),
            "archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset=50"
        );
        assert_eq!(THREAD_SEARCH_PAGE, 25);
    }

    #[test]
    fn server_channel_search_uses_the_guild_route_restricted_to_the_channel() {
        let request = DiscordRequest::SearchGuildMessages {
            guild_id: "1".into(),
            channel_id: "2".into(),
            content: Some("hello world".into()),
            sort: MessageSearchSort::default(),
            offset: 25,
        };
        assert_eq!(request.path().unwrap(), "/guilds/1/messages/search");
        assert_eq!(
            request.query(),
            [
                ("content", "hello world"),
                ("channel_id", "2"),
                ("sort_by", "timestamp"),
                ("sort_order", "desc"),
                ("offset", "25"),
            ]
            .map(|(key, value)| (key.to_string(), value.to_string()))
        );
        assert_eq!(
            request.bucket_key(),
            "GET /guilds/{guild.id}/messages/search"
        );
        assert_eq!(
            request.rate_limit_key(),
            "GET /guilds/{guild.id}/messages/search:1"
        );
    }

    #[test]
    fn private_channel_search_sends_no_limit() {
        let request = DiscordRequest::SearchChannelMessages {
            channel_id: "2".into(),
            content: Some("hi".into()),
            sort: MessageSearchSort::default(),
            offset: 0,
        };
        assert_eq!(request.path().unwrap(), "/channels/2/messages/search");
        assert_eq!(
            query_string(&request),
            "content=hi&sort_by=timestamp&sort_order=desc&offset=0"
        );
        assert_eq!(MESSAGE_SEARCH_PAGE, 25);
    }

    #[test]
    fn search_sorts_are_the_web_clients_pairs() {
        let sorts = [
            (
                MessageSearchSort::Newest,
                "sort_by=timestamp&sort_order=desc",
            ),
            (
                MessageSearchSort::Oldest,
                "sort_by=timestamp&sort_order=asc",
            ),
            (
                MessageSearchSort::Relevance,
                "sort_by=relevance&sort_order=desc",
            ),
        ];
        assert_eq!(MessageSearchSort::default(), MessageSearchSort::Newest);
        for (sort, expected) in sorts {
            let request = DiscordRequest::SearchChannelMessages {
                channel_id: "2".into(),
                content: None,
                sort,
                offset: 0,
            };
            assert_eq!(query_string(&request), format!("{expected}&offset=0"));
        }
    }

    #[test]
    fn guild_search_rejects_hostile_guild_and_channel_ids() {
        for id in ["", "../users/@me", "1/../../guilds", "abc", "1%2f2"] {
            for (guild_id, channel_id) in [(id, "2"), ("1", id)] {
                let request = DiscordRequest::SearchGuildMessages {
                    guild_id: guild_id.into(),
                    channel_id: channel_id.into(),
                    content: None,
                    sort: MessageSearchSort::Newest,
                    offset: 0,
                };
                assert!(
                    matches!(request.path(), Err(DiscordError::InvalidIdentifier(_))),
                    "{guild_id:?}/{channel_id:?} must be rejected"
                );
            }
        }
    }

    #[test]
    fn message_and_guild_page_cursors_must_be_snowflakes() {
        for id in ["", "1&limit=100", "abc", "1%262"] {
            let cursor = |slot: usize| (slot == 0).then(|| id.to_string());
            for slot in 0..3 {
                let request = DiscordRequest::GetMessages {
                    channel_id: "1".into(),
                    limit: 50,
                    before: cursor(slot),
                    after: cursor((slot + 2) % 3),
                    around: cursor((slot + 1) % 3),
                };
                assert!(
                    matches!(request.path(), Err(DiscordError::InvalidIdentifier(_))),
                    "{request:?} must be rejected"
                );
            }
            for (before, after) in [(Some(id.to_string()), None), (None, Some(id.to_string()))] {
                let request = DiscordRequest::ListGuilds {
                    limit: 200,
                    before,
                    after,
                };
                assert!(
                    matches!(request.path(), Err(DiscordError::InvalidIdentifier(_))),
                    "{request:?} must be rejected"
                );
            }
        }
    }

    #[test]
    fn recent_mentions_use_the_notification_inbox_form() {
        let newest = DiscordRequest::GetRecentMentions { before: None };
        assert_eq!(newest.path().unwrap(), "/users/@me/mentions");
        assert_eq!(
            query_string(&newest),
            "limit=25&roles=true&everyone=true&feature=notifications-inbox"
        );
        let older = DiscordRequest::GetRecentMentions {
            before: Some("9".into()),
        };
        assert_eq!(
            query_string(&older),
            "before=9&limit=25&roles=true&everyone=true&feature=notifications-inbox"
        );
        assert_eq!(older.bucket_key(), "GET /users/@me/mentions");
        assert_eq!(older.rate_limit_key(), "GET /users/@me/mentions");
        assert_eq!(RECENT_MENTIONS_PAGE, 25);
        assert!(matches!(
            DiscordRequest::GetRecentMentions {
                before: Some("../x".into())
            }
            .path(),
            Err(DiscordError::InvalidIdentifier(_))
        ));
    }

    #[test]
    fn every_request_uses_get() {
        for req in all_requests() {
            assert_eq!(req.method(), "GET");
        }
    }

    #[test]
    fn every_request_path_is_relative_and_clean() {
        for req in all_requests() {
            let path = req.path().unwrap();
            assert!(path.starts_with('/'), "path must be relative: {path}");
            assert!(
                !path.contains("://"),
                "path must not contain a scheme: {path}"
            );
            assert!(!path.contains(".."), "path must not traverse: {path}");
            assert!(!path.contains('?'), "query belongs in query(): {path}");
        }
    }

    #[test]
    fn hostile_identifiers_are_rejected() {
        let hostile = [
            "",
            "../users/@me",
            "1/../../guilds",
            "123456789012345678901",
            "abc",
            "1;DROP",
            "1%2f2",
            "١٢٣",
        ];
        for id in hostile {
            let req = DiscordRequest::GetChannel {
                channel_id: id.to_string(),
            };
            assert!(
                matches!(req.path(), Err(DiscordError::InvalidIdentifier(_))),
                "identifier {id:?} must be rejected"
            );
        }
    }

    #[test]
    fn bucket_keys_are_stable_route_templates() {
        assert_eq!(
            DiscordRequest::GetMessages {
                channel_id: "2".into(),
                limit: 1,
                before: None,
                after: None,
                around: None,
            }
            .bucket_key(),
            "GET /channels/{channel.id}/messages"
        );
    }

    #[test]
    fn rate_limit_keys_split_by_major_parameter() {
        let messages = |channel_id: &str| DiscordRequest::GetMessages {
            channel_id: channel_id.into(),
            limit: 1,
            before: None,
            after: None,
            around: None,
        };
        assert_eq!(
            messages("1").rate_limit_key(),
            "GET /channels/{channel.id}/messages:1"
        );
        assert_ne!(
            messages("1").rate_limit_key(),
            messages("2").rate_limit_key()
        );
        assert_eq!(
            DiscordRequest::GetGuildChannels {
                guild_id: "7".into()
            }
            .rate_limit_key(),
            "GET /guilds/{guild.id}/channels:7"
        );
        assert_eq!(
            DiscordRequest::ListJoinedPrivateArchivedThreads {
                channel_id: "2".into(),
                before: None,
                limit: 50,
            }
            .rate_limit_key(),
            "GET /channels/{channel.id}/users/@me/threads/archived/private:2"
        );
    }

    #[test]
    fn user_scoped_routes_share_one_rate_limit_bucket() {
        let member = |guild_id: &str| DiscordRequest::GetOwnGuildMember {
            guild_id: guild_id.into(),
        };
        assert_eq!(member("1").rate_limit_key(), member("2").rate_limit_key());
        assert_eq!(member("1").rate_limit_key(), member("1").bucket_key());
        assert_eq!(
            DiscordRequest::GetCurrentUser.rate_limit_key(),
            "GET /users/@me"
        );
    }

    #[test]
    fn every_channel_or_guild_route_has_a_major_parameter() {
        for req in all_requests() {
            let template = req.bucket_key();
            let expects_major =
                template.starts_with("GET /channels/") || template.starts_with("GET /guilds/");
            assert_eq!(
                req.rate_limit_key() != template,
                expects_major,
                "{template}"
            );
        }
    }
}
