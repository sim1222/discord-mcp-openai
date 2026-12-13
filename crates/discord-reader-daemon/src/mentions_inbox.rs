//! The notification inbox's mentions read, made as a person reopening the
//! web client makes it: the newest page of `GET /users/@me/mentions`, then
//! older pages only until the newest mention an earlier poll held.
//!
//! Mentions are saved to the cache, and their channels are marked as having
//! unseen activity, so the next account round reads around them. A channel
//! the cache does not know, typically a thread, is looked up once and
//! enrolled as a target. Excluded guilds and channels are never saved.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use discord_api::endpoints::RECENT_MENTIONS_PAGE;
use discord_api::types::{Channel, Message};
use discord_api::{ApiError, DiscordRequest, RequestPriority, SharedDiscordClient};
use discord_store::{Store, StoreError};
use serde_json::{json, Value};

use crate::channel_metadata::{ChannelDirectory, ChannelLookupError};
use crate::credential::discord_failure;
use crate::job_cache::JobCache;

/// How often one account's inbox is read, and how far one poll reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MentionsInboxPolicy {
    /// Least time between two polls that send a request.
    pub(crate) interval: Duration,
    /// Most pages one poll reads.
    pub(crate) max_pages: u32,
    /// Pause between two pages of one poll: the inbox's scroll throttle.
    pub(crate) page_spacing: Duration,
    /// Most unknown channels one poll looks up.
    pub(crate) max_channel_lookups: usize,
}

impl Default for MentionsInboxPolicy {
    /// At most once per 30-minute round, as someone reopening the app would;
    /// at most 4 pages (100 mentions) 1.5 s apart, and 5 channel lookups.
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(25 * 60),
            max_pages: 4,
            page_spacing: Duration::from_millis(1500),
            max_channel_lookups: 5,
        }
    }
}

/// Why a mentions page is not available.
#[derive(Debug, thiserror::Error)]
pub(crate) enum MentionsPageError {
    #[error("Discord refused the mentions page ({})", .0.code)]
    Discord(Box<ApiError>),
    #[error("the mentions page is not a list of messages")]
    InvalidResponse,
}

impl MentionsPageError {
    fn payload(&self) -> Value {
        match self {
            Self::Discord(api) => discord_failure(api),
            Self::InvalidResponse => {
                json!({"error_source":"daemon","code":"invalid_response","retryable":false,"operation":"GET /users/@me/mentions"})
            }
        }
    }
}

/// One page of the mentions inbox.
#[derive(Debug)]
pub(crate) struct InboxPage {
    messages: Vec<Message>,
    /// How many of them came without a `mentions` field at all.
    without_mentions_field: usize,
}

impl InboxPage {
    /// The page as Discord sent it, or `None` when it is not a list of
    /// messages.
    fn parse(raw: Value) -> Option<Self> {
        let without_mentions_field = raw
            .as_array()?
            .iter()
            .filter(|message| message.get("mentions").is_none())
            .count();
        Some(Self {
            messages: serde_json::from_value(raw).ok()?,
            without_mentions_field,
        })
    }
}

/// Messages that each carry a `mentions` field.
impl From<Vec<Message>> for InboxPage {
    fn from(messages: Vec<Message>) -> Self {
        Self {
            messages,
            without_mentions_field: 0,
        }
    }
}

/// Where mentions and unknown channels' metadata come from.
#[async_trait::async_trait]
pub(crate) trait MentionsSource: Send + Sync {
    /// One page of mentions, newest first, older than `before` when given.
    async fn page(&self, before: Option<&str>) -> Result<InboxPage, MentionsPageError>;

    /// Metadata of a channel the cache does not know.
    async fn channel(&self, channel_id: &str) -> Result<Channel, ChannelLookupError>;

    /// The wait after which the request budget would admit a page, when a
    /// page asked for now would be refused unsent.
    fn budget_refusal(&self) -> Option<Duration>;
}

/// [`MentionsSource`] over Discord, at background priority.
pub(crate) struct DiscordMentions {
    client: SharedDiscordClient,
    channels: Arc<ChannelDirectory>,
}

impl DiscordMentions {
    pub(crate) fn new(client: SharedDiscordClient, channels: Arc<ChannelDirectory>) -> Self {
        Self { client, channels }
    }
}

#[async_trait::async_trait]
impl MentionsSource for DiscordMentions {
    async fn page(&self, before: Option<&str>) -> Result<InboxPage, MentionsPageError> {
        let request = DiscordRequest::GetRecentMentions {
            before: before.map(str::to_owned),
        };
        let raw = self
            .client
            .execute_for_background(&request)
            .await
            .map_err(|error| MentionsPageError::Discord(Box::new(error)))?;
        InboxPage::parse(raw).ok_or(MentionsPageError::InvalidResponse)
    }

    async fn channel(&self, channel_id: &str) -> Result<Channel, ChannelLookupError> {
        Ok(self
            .channels
            .channel(channel_id, RequestPriority::Background)
            .await?
            .channel)
    }

    fn budget_refusal(&self) -> Option<Duration> {
        self.client.background_budget_refusal()
    }
}

/// Discord rejected the credential during a poll: the caller's job stops.
#[derive(Debug)]
pub(crate) struct CredentialRejected(pub(crate) Value);

/// What the poll keeps between runs.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
struct PollState {
    /// Every mention up to this id has been read by a poll.
    newest_id: Option<String>,
    /// Coverage is continuous from this mention up to `newest_id`.
    covered_from_id: Option<String>,
    /// A short page was reached: no mention is older than `covered_from_id`.
    covers_oldest: bool,
    /// When the last poll that sent a request started.
    last_attempt_at: Option<String>,
    /// When a poll last read a page.
    last_success_at: Option<String>,
    last_report: Option<Value>,
}

/// Whether a poll at `at` (RFC 3339) is less than `interval` from `now`,
/// either way: after a clock is set back, a poll that looks up to one
/// interval ahead still counts. An unreadable time never does.
fn polled_within(at: &str, now: chrono::DateTime<Utc>, interval: Duration) -> bool {
    chrono::DateTime::parse_from_rfc3339(at).is_ok_and(|at| {
        (now - at.with_timezone(&Utc))
            .abs()
            .to_std()
            .is_ok_and(|gap| gap < interval)
    })
}

fn snowflake(id: &str) -> u64 {
    id.parse().unwrap_or(0)
}

/// Read the inbox when the last poll is at least `policy.interval` old.
///
/// The report says what was read and saved. Only a rejected credential is an
/// error; any other failure is in the report and leaves the round to go on.
pub(crate) async fn poll(
    source: &dyn MentionsSource,
    cache: &JobCache,
    user: &str,
    policy: &MentionsInboxPolicy,
) -> Result<Value, CredentialRejected> {
    match run_poll(source, cache, user, policy).await {
        Ok(report) => Ok(report),
        Err(PollError::Credential(payload)) => Err(CredentialRejected(payload)),
        Err(PollError::Cache(error)) => Ok(json!({"status":"failed","error":{
            "error_source":"cache","code":error.code(),"retryable":error.retryable()}})),
    }
}

enum PollError {
    Credential(Value),
    Cache(StoreError),
}

impl From<StoreError> for PollError {
    fn from(error: StoreError) -> Self {
        Self::Cache(error)
    }
}

async fn load_state(cache: &JobCache, user: &str) -> Result<PollState, StoreError> {
    let owner = user.to_owned();
    let retained = cache
        .read(move |store| store.mentions_inbox_state(&owner))
        .await?;
    Ok(retained
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default())
}

async fn save_state(cache: &JobCache, user: &str, state: &PollState) -> Result<(), StoreError> {
    let (owner, value) = (user.to_owned(), json!(state));
    cache
        .write(move |store| {
            store.save_mentions_inbox_state(&owner, &value, &discord_store::sqlite::now_iso())
        })
        .await
}

async fn run_poll(
    source: &dyn MentionsSource,
    cache: &JobCache,
    user: &str,
    policy: &MentionsInboxPolicy,
) -> Result<Value, PollError> {
    let mut state = load_state(cache, user).await?;
    let now = Utc::now();
    if let Some(at) = state
        .last_attempt_at
        .as_deref()
        .filter(|at| polled_within(at, now, policy.interval))
    {
        return Ok(
            json!({"status":"skipped","reason":"polled_within_interval","last_attempt_at":at,"interval_seconds":policy.interval.as_secs()}),
        );
    }
    if let Some(retry_after) = source.budget_refusal() {
        return Ok(paused(retry_after));
    }
    let previous_attempt = state.last_attempt_at.clone();
    // Written before the send, so neither a restart nor the next job polls sooner.
    state.last_attempt_at = Some(discord_store::sqlite::now_iso());
    save_state(cache, user, &state).await?;

    let mark = state.newest_id.as_deref().map(snowflake);
    let mut fetched: Vec<Message> = Vec::new();
    let mut pages = 0_u32;
    let mut before: Option<String> = None;
    let mut oldest_read: Option<String> = None;
    let (mut reached_mark, mut short_page, mut capped) = (false, false, false);
    let mut error = None;
    let (mut pages_without_mentions_field, mut messages_without_mentions_field) = (0_u32, 0_usize);
    loop {
        if pages > 0 {
            tokio::time::sleep(policy.page_spacing).await;
        }
        let InboxPage {
            messages: mut page,
            without_mentions_field,
        } = match source.page(before.as_deref()).await {
            Ok(page) => page,
            Err(MentionsPageError::Discord(api)) if api.is_credential_rejected() => {
                return Err(PollError::Credential(discord_failure(&api)));
            }
            Err(MentionsPageError::Discord(api)) if api.is_bridge_rate_limited() && pages == 0 => {
                // Never sent (a refused retry after a 429 ends as `rate_limited`):
                // the interval is not spent.
                state.last_attempt_at = previous_attempt;
                save_state(cache, user, &state).await?;
                let retry_after = api.retry_after_ms.unwrap_or(0);
                return Ok(paused(Duration::from_millis(retry_after)));
            }
            Err(failure) => {
                error = Some(failure.payload());
                break;
            }
        };
        if let Some(invalid) = invalid_page(&page) {
            error = Some(invalid);
            break;
        }
        pages += 1;
        if !page.is_empty() && without_mentions_field == page.len() {
            pages_without_mentions_field += 1;
            messages_without_mentions_field += page.len();
        }
        page.sort_by_key(|message| std::cmp::Reverse(snowflake(&message.id)));
        reached_mark = mark.is_some_and(|mark| page.iter().any(|m| snowflake(&m.id) <= mark));
        short_page = page.len() < usize::from(RECENT_MENTIONS_PAGE);
        oldest_read = page
            .last()
            .map(|message| message.id.clone())
            .or(oldest_read);
        fetched.extend(
            page.into_iter()
                .filter(|message| mark.is_none_or(|mark| snowflake(&message.id) > mark)),
        );
        if mark.is_none() || reached_mark || short_page {
            break;
        }
        if pages >= policy.max_pages {
            capped = true;
            break;
        }
        before = oldest_read.clone();
    }

    if pages_without_mentions_field > 0 {
        // Without the field only a reply to the account can lead; whether
        // Discord sends it on this route is not verified.
        tracing::warn!(
            pages,
            pages_without_mentions_field,
            messages_without_mentions_field,
            "mentions inbox pages without a mentions field"
        );
    }
    let saved = save_mentions(source, cache, user, policy, &fetched).await?;
    // A poll that stopped short of the mark leaves the mentions between unread.
    let read_through = mark.is_none() || reached_mark || short_page || capped;
    if pages > 0 && read_through {
        let newest_fetched = fetched.iter().map(|m| snowflake(&m.id)).max();
        // Mentions waiting for a channel lookup are read again by the next poll.
        let held_to = match saved.deferred.iter().map(|id| snowflake(id)).min() {
            Some(deferred) => Some(deferred - 1),
            None => newest_fetched,
        };
        let newest = mark.into_iter().chain(held_to).max();
        state.newest_id = newest.filter(|id| *id > 0).map(|id| id.to_string());
        if mark.is_none() || capped {
            state.covered_from_id = oldest_read.clone();
            state.covers_oldest = short_page;
        }
    }
    if pages > 0 {
        state.last_success_at = Some(discord_store::sqlite::now_iso());
    }
    let status = match (&error, pages) {
        (Some(_), 0) => "failed",
        (Some(_), _) => "partial",
        (None, _) => "done",
    };
    let report = json!({
        "status":status,
        "pages":pages,
        "mentions_new":fetched.len(),
        "stored":saved.stored,
        "withheld":saved.withheld,
        "deferred":saved.deferred.len(),
        "channels_marked":saved.channels_marked,
        "channels_enrolled":saved.channels_enrolled,
        "channel_lookups":saved.lookups,
        "unresolved_channels":saved.unresolved.iter().take(20).collect::<Vec<_>>(),
        "reached_held_mark":reached_mark,
        "page_cap_reached":capped,
        "newest_id":state.newest_id,
        "covered_from_id":state.covered_from_id,
        "error":error,
    });
    state.last_report = Some(report.clone());
    save_state(cache, user, &state).await?;
    Ok(report)
}

fn paused(retry_after: Duration) -> Value {
    let refusal = discord_api::DiscordError::BridgeRateLimited { retry_after };
    json!({"status":"paused","pause_reason":discord_failure(&ApiError::from_discord_error(&refusal, None))})
}

/// A page whose ids are not distinct positive snowflakes, or too long.
fn invalid_page(page: &[Message]) -> Option<Value> {
    let mut seen = std::collections::HashSet::new();
    let invalid = page.len() > usize::from(RECENT_MENTIONS_PAGE)
        || page
            .iter()
            .any(|message| snowflake(&message.id) == 0 || !seen.insert(&message.id));
    invalid.then(|| {
        json!({"error_source":"daemon","code":"invalid_response","retryable":false,"operation":"GET /users/@me/mentions"})
    })
}

#[derive(Default)]
struct SaveOutcome {
    stored: usize,
    withheld: usize,
    /// Mention ids not saved because their channel's lookup must wait.
    deferred: Vec<String>,
    channels_marked: usize,
    channels_enrolled: usize,
    lookups: usize,
    unresolved: Vec<String>,
}

/// Save new mentions channel by channel under the account's exclusions,
/// enrolling unknown channels the lookups resolve, and mark the activity.
async fn save_mentions(
    source: &dyn MentionsSource,
    cache: &JobCache,
    user: &str,
    policy: &MentionsInboxPolicy,
    fetched: &[Message],
) -> Result<SaveOutcome, PollError> {
    let mut outcome = SaveOutcome::default();
    if fetched.is_empty() {
        return Ok(outcome);
    }
    let mut by_channel: BTreeMap<&str, Vec<&Message>> = BTreeMap::new();
    for message in fetched {
        by_channel
            .entry(message.channel_id.as_str())
            .or_default()
            .push(message);
    }
    // Channels with the newest mention first take the lookups.
    let mut by_channel: Vec<(&str, Vec<&Message>)> = by_channel.into_iter().collect();
    by_channel.sort_by_key(|(_, messages)| {
        std::cmp::Reverse(messages.iter().map(|m| snowflake(&m.id)).max())
    });
    let owner = user.to_owned();
    let (excluded_guilds, excluded_channels) = cache
        .read(move |store| store.account_exclusions(&owner))
        .await?;
    let mut lookups_open = true;
    for (channel_id, messages) in by_channel {
        let excluded = excluded_channels.iter().any(|id| id == channel_id)
            || messages.iter().any(|message| {
                message
                    .guild_id
                    .as_ref()
                    .is_some_and(|guild| excluded_guilds.contains(guild))
            });
        if excluded {
            outcome.withheld += messages.len();
            continue;
        }
        // Messages may omit their guild: the channel's own guild and parent decide.
        let excludes = |channel: &Channel| {
            channel
                .guild_id
                .as_ref()
                .is_some_and(|guild| excluded_guilds.contains(guild))
                || channel
                    .parent_id
                    .as_ref()
                    .is_some_and(|parent| excluded_channels.contains(parent))
        };
        let (owner, id) = (user.to_owned(), channel_id.to_owned());
        let (known, targeted, excluded, withheld) = cache
            .read(move |store| {
                Ok((
                    store.cached_channel(&id)?,
                    store.has_account_target(&owner, &id)?,
                    store.target_sync_withheld(&owner, &id)?,
                    policy_withholds(store, &owner, &id)?,
                ))
            })
            .await?;
        if known.as_ref().is_some_and(excludes) {
            outcome.withheld += messages.len();
            continue;
        }
        // Only a channel the cache lacks is looked up, which is how its scope
        // becomes known; not one an exclusion, gap or block already withholds.
        // The cache enrolls a channel outside the ledger unless the policy
        // withholds it; a cached thread without its parent is not enrolled,
        // its activity only raised.
        let needs_lookup = known.is_none() && !excluded;
        let enrollable = |channel: &Channel| {
            !targeted
                && !withheld
                && (!matches!(channel.kind, 10..=12) || channel.parent_id.is_some())
        };
        // A lookup that may succeed later: mentions it leaves withheld wait.
        let mut lookup_may_succeed = false;
        if let Some(channel) = known.filter(enrollable) {
            let owner = user.to_owned();
            outcome.channels_enrolled += cache
                .write(move |store| {
                    store.observe_session_channels(
                        &owner,
                        &[channel],
                        &discord_store::sqlite::now_iso(),
                    )
                })
                .await?;
        }
        if needs_lookup {
            if !lookups_open || outcome.lookups >= policy.max_channel_lookups {
                outcome
                    .deferred
                    .extend(messages.iter().map(|message| message.id.clone()));
                continue;
            }
            outcome.lookups += 1;
            match source.channel(channel_id).await {
                Ok(channel) if excludes(&channel) => {
                    outcome.withheld += messages.len();
                    continue;
                }
                Ok(channel) => {
                    let owner = user.to_owned();
                    outcome.channels_enrolled += cache
                        .write(move |store| {
                            store.observe_session_channels(
                                &owner,
                                &[channel],
                                &discord_store::sqlite::now_iso(),
                            )
                        })
                        .await?;
                }
                Err(ChannelLookupError::Discord(api)) if api.is_credential_rejected() => {
                    return Err(PollError::Credential(discord_failure(&api)));
                }
                Err(ChannelLookupError::Discord(api)) if api.is_bridge_rate_limited() => {
                    lookups_open = false;
                    outcome
                        .deferred
                        .extend(messages.iter().map(|message| message.id.clone()));
                    continue;
                }
                Err(failure) => {
                    lookup_may_succeed =
                        matches!(&failure, ChannelLookupError::Discord(api) if api.retryable);
                    outcome.unresolved.push(channel_id.to_owned());
                }
            }
        }
        let (owner, channel) = (user.to_owned(), channel_id.to_owned());
        let rows: Vec<Message> = messages.iter().map(|message| (*message).clone()).collect();
        let newest = rows
            .iter()
            .map(|message| message.id.clone())
            .max_by_key(|id| snowflake(id))
            .unwrap_or_default();
        let saved = cache
            .write(move |store| save_channel_mentions(store, &owner, &channel, &rows, &newest))
            .await?;
        match saved {
            ChannelSave::Withheld(_) if lookup_may_succeed => outcome
                .deferred
                .extend(messages.iter().map(|message| message.id.clone())),
            ChannelSave::Withheld(count) => outcome.withheld += count,
            ChannelSave::Stored { count, marked } => {
                outcome.stored += count;
                outcome.channels_marked += usize::from(marked);
            }
        }
    }
    Ok(outcome)
}

/// Whether the account's policy withholds `channel`: an exclusion, gap or
/// block on it or an ancestor, or, while any is on record, an unknown scope.
fn policy_withholds(store: &Store, user: &str, channel: &str) -> Result<bool, StoreError> {
    Ok(store.target_sync_withheld(user, channel)?
        || (store.has_execution_restrictions()?
            && !store.target_execution_scope_known(user, channel)?))
}

enum ChannelSave {
    Withheld(usize),
    Stored { count: usize, marked: bool },
}

/// Whether `message` is addressed to the account itself: it mentions `user`,
/// or it replies to, and does not forward, a message of `user`. A role,
/// `@everyone` or `@here` mention is not.
fn addresses_account(message: &Message, user: &str) -> bool {
    let replies_to_account = message
        .message_reference
        .as_ref()
        .is_none_or(|reference| reference.kind != Some(1))
        && message
            .referenced_message
            .as_ref()
            .and_then(|target| target.author.as_ref())
            .is_some_and(|author| author.id == user);
    message
        .mentions
        .iter()
        .any(|mentioned| mentioned.id == user)
        || replies_to_account
}

/// One channel's mentions, saved when the account's policy allows reading
/// the channel, and its activity raised to the newest of them. The newest
/// one addressed to the account itself ([`addresses_account`]) is recorded,
/// so the round reads the channel's target first, only when the cache did
/// not already hold it: a poll that reads it again does not give the target
/// its lead back.
fn save_channel_mentions(
    store: &Store,
    user: &str,
    channel: &str,
    messages: &[Message],
    newest: &str,
) -> Result<ChannelSave, StoreError> {
    if policy_withholds(store, user, channel)? {
        return Ok(ChannelSave::Withheld(messages.len()));
    }
    let lead = messages
        .iter()
        .filter(|message| addresses_account(message, user))
        .map(|message| message.id.as_str())
        .max_by_key(|id| snowflake(id));
    let unread = match lead {
        Some(id) => store.get_message(id)?.is_none(),
        None => false,
    };
    store.insert_messages(messages)?;
    let at = discord_store::sqlite::now_iso();
    let skipped =
        store.raise_channel_activity(user, &[(channel.to_owned(), newest.to_owned())], &at)?;
    if let Some(lead) = lead.filter(|_| skipped == 0 && unread) {
        store.mark_mentioned(user, channel, lead, &at)?;
    }
    Ok(ChannelSave::Stored {
        count: messages.len(),
        marked: skipped == 0,
    })
}

/// The `mentions_inbox` coverage object of the mention tools; `policy` is
/// the poll's while account rounds poll the inbox. Mentions an earlier poll
/// read stay reported after the poll is turned off.
pub(crate) fn coverage(
    store: &Store,
    user: &str,
    policy: Option<&MentionsInboxPolicy>,
) -> Result<Value, StoreError> {
    let state: PollState = store
        .mentions_inbox_state(user)?
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default();
    Ok(json!({
        "enabled":policy.is_some(),
        "source":"GET /users/@me/mentions",
        "interval_seconds":policy.map(|policy| policy.interval.as_secs()),
        "polled_by":"start_account_sync",
        "last_attempt_at":state.last_attempt_at,
        "last_success_at":state.last_success_at,
        "newest_mention_id":state.newest_id,
        "covered_from_id":state.covered_from_id,
        "covers_oldest":state.covers_oldest,
        "last_status":state.last_report.as_ref().map(|report| report["status"].clone()),
        "includes":["direct","role","everyone"],
    }))
}

#[cfg(test)]
mod tests;
