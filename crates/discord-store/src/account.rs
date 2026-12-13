//! Persistent account inventory and resumable retrieval scheduling.

use super::{merge_coverage, persist_message, CoverageRange, Store, StoreError};
use discord_api::types::{Channel, Message};
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use serde_json::Value;

/// One observed account-wide discovery generation, including incomplete sources.
#[derive(Debug, Clone, Serialize)]
pub struct AccountInventory {
    pub generation: String,
    pub account_user_id: String,
    pub started_at: String,
    pub refreshed_at: Option<String>,
    pub status: String,
    pub discovery: Value,
}

/// A discovered channel and its independently persisted retrieval checkpoint.
#[derive(Debug, Clone, Serialize)]
pub struct AccountTarget {
    pub account_user_id: String,
    pub channel_id: String,
    pub guild_id: Option<String>,
    pub parent_id: Option<String>,
    pub kind: i32,
    pub generation: String,
    pub first_discovered_at: String,
    pub last_seen_at: String,
    pub last_attempt_at: Option<String>,
    pub last_checked_at: Option<String>,
    pub next_check_at: Option<String>,
    pub backfill_before: Option<String>,
    pub increment_after: Option<String>,
    pub history_status: String,
    pub next_direction: String,
    pub last_error: Option<Value>,
    /// The channel's last message id known when the schedule was built; set
    /// only on scheduled targets.
    #[serde(skip)]
    pub known_activity_id: Option<String>,
}

/// Retrieval progress committed only after saving every message in a page.
pub struct TargetCheckpoint {
    pub backfill_before: Option<String>,
    pub increment_after: Option<String>,
    pub checked_at: String,
    pub next_check_at: Option<String>,
    pub history_status: String,
    pub next_direction: String,
    /// Inclusive interval established by a nonempty successful request and its cursor.
    pub page_interval: Option<(String, String)>,
    /// Known activity this page proves was looked for: the target's
    /// [`AccountTarget::known_activity_id`] when the page reached the newest
    /// message. Activity at or below it no longer counts as unseen, even when
    /// the message it names no longer exists.
    pub activity_checked_through: Option<String>,
}

/// Durable progress and cancellation for a bounded synchronization job.
#[derive(Debug, Clone, Serialize)]
pub struct AccountJob {
    pub job_id: String,
    pub account_user_id: String,
    pub generation: String,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
    pub cancel_requested: bool,
    pub progress: Value,
}

/// Durable evidence of a failed or explicitly withheld target observation.
#[derive(Debug, Clone, Serialize)]
pub struct AccountGap {
    pub gap_id: u64,
    pub channel_id: String,
    pub layer: String,
    pub status: String,
    pub reason: String,
    pub observed_at: String,
    pub resolved_at: Option<String>,
    pub last_success_at: Option<String>,
    pub last_success_cursor: Option<String>,
    pub evidence: Value,
}

/// An explicit observed outcome; caller authorization is never inferred from Discord responses.
pub struct AccountGapOutcome<'a> {
    pub account_user_id: &'a str,
    pub channel_id: &'a str,
    pub layer: &'a str,
    pub status: &'a str,
    pub reason: &'a str,
    pub observed_at: &'a str,
    pub evidence: &'a Value,
}

/// Counts of retained targets within an explicit account, guild, and channel scope.
#[derive(Debug, Clone, Serialize)]
pub struct AccountTargetCounts {
    pub total: u64,
    pub synced: u64,
    pub unfetched: u64,
    pub failed: u64,
    pub blocked: u64,
    pub due: u64,
}

/// How a bounded scoped synchronization chooses cached channels.
#[derive(Debug, Clone, Copy)]
pub enum SyncTargetSelection<'a> {
    /// Caller-named channels, checked individually without enumerating the cache.
    Explicit(&'a [String]),
    /// Listed channels whose activity is newer than the local sync cursor, most recent first.
    Changed,
    /// Every cached channel, most recently active first.
    Cached,
    /// Channels holding retained messages whose metadata still requires a refetch.
    RefetchPending,
    /// Channels whose retained messages newer than `since_message_id` may notify the account:
    /// direct messages, mentions and replies to the account (only replies when `replies_only`).
    InboxCandidates {
        since_message_id: &'a str,
        replies_only: bool,
    },
}

/// A bounded target request; persisted exclusions of `account_user_id` are applied before `limit`.
#[derive(Debug, Clone, Copy)]
pub struct SyncTargetQuery<'a> {
    pub account_user_id: Option<&'a str>,
    pub guild_id: Option<&'a str>,
    pub selection: SyncTargetSelection<'a>,
    pub limit: u32,
}

/// Selected channel IDs and whether more matching channels exist beyond the limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncTargets {
    pub channel_ids: Vec<String>,
    pub truncated: bool,
}

/// `NOT EXISTS` guard over persisted channel/guild exclusions; `?1` binds the account.
fn not_excluded(channel: &str, guild: &str) -> String {
    format!("NOT EXISTS(SELECT 1 FROM account_exclusions e WHERE e.account_user_id=?1 AND ((e.id_kind='channel' AND e.id={channel}) OR (e.id_kind='guild' AND e.id={guild})))")
}

const PAD: &str = "'00000000000000000000'";

impl SyncTargetSelection<'_> {
    /// SQL returning `channel_id` rows; binds `?1` account, `?2` guild, `?3` limit, `?4` selector.
    fn sql(&self) -> String {
        match self {
            Self::Explicit(_) => format!(
                "SELECT DISTINCT j.value FROM json_each(?4) j
                 WHERE (?2 IS NULL OR EXISTS(SELECT 1 FROM channels c WHERE c.id=j.value AND c.guild_id=?2)
                        OR EXISTS(SELECT 1 FROM messages m INDEXED BY messages_channel_idx WHERE m.channel_id=j.value AND m.guild_id=?2))
                   AND {}
                 ORDER BY j.value LIMIT ?3",
                not_excluded(
                    "j.value",
                    "COALESCE((SELECT guild_id FROM channels WHERE id=j.value),
                      (SELECT MAX(guild_id) FROM messages INDEXED BY messages_channel_idx WHERE channel_id=j.value))"
                )
            ),
            Self::Changed => format!(
                "SELECT c.id FROM channels c LEFT JOIN channel_sync s ON s.channel_id=c.id
                 WHERE c.last_message_id IS NOT NULL AND (?2 IS NULL OR c.guild_id=?2)
                   AND (s.last_synced_message_id IS NULL
                        OR CAST(c.last_message_id AS INTEGER) > CAST(s.last_synced_message_id AS INTEGER))
                   AND {} AND ?4 IS NULL
                 ORDER BY CAST(c.last_message_id AS INTEGER) DESC, c.id LIMIT ?3",
                not_excluded("c.id", "c.guild_id")
            ),
            Self::Cached => format!(
                "WITH known(channel_id,guild_id,activity) AS (
                    SELECT c.id,c.guild_id,CAST(c.last_message_id AS INTEGER) FROM channels c
                    UNION ALL SELECT s.channel_id,NULL,CAST(s.last_message_id AS INTEGER) FROM channel_sync s
                    UNION ALL SELECT m.channel_id,MAX(m.guild_id),MAX(CAST(m.id AS INTEGER))
                      FROM messages m INDEXED BY messages_channel_idx GROUP BY m.channel_id
                 ), targets AS (
                    SELECT channel_id,MAX(guild_id) AS guild_id,MAX(activity) AS activity FROM known GROUP BY channel_id
                 )
                 SELECT channel_id FROM targets
                 WHERE (?2 IS NULL OR guild_id=?2) AND {} AND ?4 IS NULL
                 ORDER BY activity IS NULL, activity DESC, channel_id LIMIT ?3",
                not_excluded("channel_id", "guild_id")
            ),
            Self::RefetchPending => format!(
                "SELECT m.channel_id FROM messages m LEFT JOIN channels c ON c.id=m.channel_id
                 WHERE CASE WHEN json_valid(m.message_json)
                       THEN COALESCE(json_extract(m.message_json,'$.metadata_state'),'requires_refetch')!='available'
                       ELSE 1 END
                   AND (?2 IS NULL OR COALESCE(m.guild_id,c.guild_id)=?2)
                   AND {} AND ?4 IS NULL
                 GROUP BY m.channel_id
                 ORDER BY MAX(CAST(m.id AS INTEGER)) DESC, m.channel_id LIMIT ?3",
                not_excluded("m.channel_id", "COALESCE(m.guild_id,c.guild_id)")
            ),
            Self::InboxCandidates { replies_only, .. } => {
                let notifying = if *replies_only {
                    "0"
                } else {
                    "json_extract(r.body,'$.mention_everyone')=1
                     OR json_array_length(r.body,'$.mention_roles')>0
                     OR EXISTS(SELECT 1 FROM json_each(r.body,'$.mentions') j WHERE j.type='object' AND json_extract(j.value,'$.id')=?1)"
                };
                let direct = if *replies_only { "0" } else { "r.kind IN (1,3)" };
                format!(
                    "WITH recent AS (
                        SELECT m.id,m.channel_id,m.author_id,COALESCE(m.guild_id,c.guild_id) AS guild_id,c.kind AS kind,
                          CASE WHEN length(CAST(m.message_json AS BLOB))<=65536 AND json_valid(m.message_json)
                               THEN m.message_json END AS body
                        FROM messages m INDEXED BY messages_recent_idx LEFT JOIN channels c ON c.id=m.channel_id
                        WHERE substr({PAD}||m.id,-20)>substr({PAD}||?4,-20)
                     )
                     SELECT r.channel_id FROM recent r
                     WHERE (?2 IS NULL OR r.guild_id=?2) AND {}
                       AND ({direct} OR (r.author_id IS NOT ?1 AND r.body IS NOT NULL AND (
                         (COALESCE(json_extract(r.body,'$.reply_to.reference_type'),0)=0
                          AND json_type(r.body,'$.reply_to.message_id')='text')
                         AND COALESCE(json_extract(r.body,'$.reply_to.referenced.author.id'),
                           (SELECT p.author_id FROM messages p WHERE p.id=json_extract(r.body,'$.reply_to.message_id') AND p.channel_id=r.channel_id))=?1
                         OR {notifying})))
                     GROUP BY r.channel_id
                     ORDER BY MAX(substr({PAD}||r.id,-20)) DESC, r.channel_id LIMIT ?3",
                    not_excluded("r.channel_id", "r.guild_id")
                )
            }
        }
    }

    fn selector(&self) -> Result<Option<String>, StoreError> {
        Ok(match self {
            Self::Explicit(ids) => Some(
                serde_json::to_string(ids)
                    .map_err(|_| StoreError::Data("invalid explicit sync targets".into()))?,
            ),
            Self::Changed | Self::Cached | Self::RefetchPending => None,
            Self::InboxCandidates {
                since_message_id, ..
            } => Some((*since_message_id).to_owned()),
        })
    }
}

fn decode(value: String) -> rusqlite::Result<Value> {
    serde_json::from_str(&value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn target(row: &rusqlite::Row<'_>) -> rusqlite::Result<AccountTarget> {
    Ok(AccountTarget {
        account_user_id: row.get(0)?,
        channel_id: row.get(1)?,
        guild_id: row.get(2)?,
        parent_id: row.get(3)?,
        kind: row.get(4)?,
        generation: row.get(5)?,
        first_discovered_at: row.get(6)?,
        last_seen_at: row.get(7)?,
        last_attempt_at: row.get(8)?,
        last_checked_at: row.get(9)?,
        next_check_at: row.get(10)?,
        backfill_before: row.get(11)?,
        increment_after: row.get(12)?,
        history_status: row.get(13)?,
        last_error: row.get::<_, Option<String>>(14)?.map(decode).transpose()?,
        next_direction: row.get(15)?,
        known_activity_id: None,
    })
}

/// Keep the activity a page looked for above the target's held cursor; an
/// entry the held cursor has passed is dropped, so the map stays small.
fn settle_checked_activity(
    conn: &rusqlite::Connection,
    user: &str,
    channel: &str,
    checkpoint: &TargetCheckpoint,
) -> Result<(), StoreError> {
    let id = |value: Option<&str>| value.and_then(|id| id.parse::<u64>().ok()).unwrap_or(0);
    let held = id(checkpoint.increment_after.as_deref());
    let through = id(checkpoint.activity_checked_through.as_deref());
    let retained: Option<String> = conn
        .query_row(
            "SELECT state_json FROM account_discovery_checkpoints WHERE account_user_id=?1 AND scope_key=?2",
            params![user, CHECKED_ACTIVITY_KEY],
            |row| row.get(0),
        )
        .optional()?;
    // Unreadable checks are rebuilt: losing them only lets known activity look unseen again.
    let rebuilt = || {
        tracing::warn!("retained activity checks were unreadable and are rebuilt");
        serde_json::Map::new()
    };
    let mut checked = match retained {
        Some(encoded) => match serde_json::from_str::<Value>(&encoded) {
            Ok(Value::Object(mut state)) => match state.remove("checked") {
                Some(Value::Object(checked)) => checked,
                _ => rebuilt(),
            },
            _ => rebuilt(),
        },
        None if through > held => serde_json::Map::new(),
        None => return Ok(()),
    };
    let previous = id(checked.get(channel).and_then(Value::as_str));
    let settled = previous.max(through);
    let entry = (settled > held).then(|| settled.to_string());
    if entry.as_deref() == checked.get(channel).and_then(Value::as_str) {
        return Ok(());
    }
    match entry {
        Some(entry) => checked.insert(channel.to_owned(), Value::String(entry)),
        None => checked.remove(channel),
    };
    let state = serde_json::json!({ "checked": checked });
    conn.execute(
        "INSERT INTO account_discovery_checkpoints(account_user_id,scope_key,state_json,updated_at) VALUES(?1,?2,?3,?4) ON CONFLICT(account_user_id,scope_key) DO UPDATE SET state_json=excluded.state_json,updated_at=excluded.updated_at",
        params![user, CHECKED_ACTIVITY_KEY, state.to_string(), checkpoint.checked_at],
    )?;
    Ok(())
}

/// Due account targets: unread mentions first, then drawn alternately from a
/// priority lane and a fair lane.
///
/// Each accepted draw counts as a turn of its lane, a mention as the priority
/// lane's. The next turn goes to the lane that has had fewer, the leading lane
/// on a tie, so the fair lane takes back the turns the mentions used before the
/// lanes alternate again. A caller that may reject candidates uses
/// [`AccountSchedule::next_in_turn`] and passes the turn only after accepting
/// one, so a rejected candidate is replaced from the same lane (a mention by
/// the next mention).
#[derive(Debug)]
pub struct AccountSchedule {
    slots: Vec<Option<AccountTarget>>,
    mentioned: std::vec::IntoIter<usize>,
    priority: std::vec::IntoIter<usize>,
    fair: std::vec::IntoIter<usize>,
    priority_leads: bool,
    priority_turn: bool,
    turns: LaneTurns,
    outside_fair_lane: usize,
}

/// Draws accepted for each lane so far.
#[derive(Debug, Default)]
struct LaneTurns {
    priority: usize,
    fair: usize,
}

impl AccountSchedule {
    fn new(
        targets: Vec<AccountTarget>,
        mentioned: Vec<usize>,
        priority: Vec<usize>,
        fair: Vec<usize>,
        priority_first: bool,
    ) -> Self {
        Self {
            outside_fair_lane: targets.len().saturating_sub(fair.len()),
            slots: targets.into_iter().map(Some).collect(),
            mentioned: mentioned.into_iter(),
            priority: priority.into_iter(),
            fair: fair.into_iter(),
            priority_leads: priority_first,
            priority_turn: priority_first,
            turns: LaneTurns::default(),
        }
    }

    /// Number of candidates in the schedule, including ones already drawn.
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Whether the schedule has no candidates at all.
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Number of candidates the fair lane leaves out: unfollowed threads,
    /// which only the priority lane holds.
    pub fn outside_fair_lane(&self) -> usize {
        self.outside_fair_lane
    }

    /// Next undrawn target: an unread mention while any is left, otherwise
    /// from the lane whose turn it is; the turn stays put. A lane with nothing
    /// left lends the turn to the other one.
    pub fn next_in_turn(&mut self) -> Option<AccountTarget> {
        let slots = &mut self.slots;
        if let Some(target) = self.mentioned.find_map(|index| slots[index].take()) {
            self.priority_turn = true;
            return Some(target);
        }
        self.priority_turn = match self.turns.priority.cmp(&self.turns.fair) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Equal => self.priority_leads,
            std::cmp::Ordering::Greater => false,
        };
        // Neither lane holds every target: the priority lane leaves quiet DMs to
        // the fair lane, and the fair lane leaves unfollowed threads to it.
        let (lane, other) = if self.priority_turn {
            (&mut self.priority, &mut self.fair)
        } else {
            (&mut self.fair, &mut self.priority)
        };
        lane.find_map(|index| slots[index].take())
            .or_else(|| other.find_map(|index| slots[index].take()))
    }

    /// Count the accepted draw as its lane's turn: the next draw goes to the
    /// lane that has had fewer.
    pub fn pass_turn(&mut self) {
        if self.priority_turn {
            self.turns.priority += 1;
        } else {
            self.turns.fair += 1;
        }
    }
}

/// One order for both lanes, for callers that already hold a schedule order.
impl From<Vec<AccountTarget>> for AccountSchedule {
    fn from(targets: Vec<AccountTarget>) -> Self {
        let order: Vec<usize> = (0..targets.len()).collect();
        Self::new(targets, Vec::new(), order.clone(), order, true)
    }
}

impl Iterator for AccountSchedule {
    type Item = AccountTarget;

    fn next(&mut self) -> Option<AccountTarget> {
        let target = self.next_in_turn();
        self.pass_turn();
        target
    }
}

/// Where a due target stands in the priority lane; see [`Store::due_account_schedule`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PriorityStanding {
    /// A target with an unread mention, direct messages included.
    Mentioned,
    /// A direct message with unseen activity, or activity within the window.
    Dm,
    /// Another target with unseen activity.
    Unseen,
    /// Any other target, most recently active first, unfollowed threads last.
    Rest,
    /// Attempted within the last 15 minutes: after every other target.
    Recent,
    /// A direct message without activity within the window: fair lane only.
    FairOnly,
}

impl PriorityStanding {
    fn from_code(code: i64) -> Self {
        match code {
            0 => Self::Mentioned,
            1 => Self::Dm,
            2 => Self::Unseen,
            3 => Self::Rest,
            4 => Self::Recent,
            _ => Self::FairOnly,
        }
    }
}

/// One due target as the ranking query places it.
struct RankedTarget {
    target: AccountTarget,
    fair_rank: i64,
    standing: PriorityStanding,
    /// A public or announcement thread no round attempted, with no Gateway
    /// sign that the account follows it; the fair lane leaves it out.
    unfollowed: bool,
}

/// The priority lane over `ranked`, which is in priority order within each
/// standing: unread mentions first; then direct messages and other unseen
/// activity take turns, so direct messages hold at most half of any prefix
/// after the mentions, rounded up, while other unseen activity waits.
/// Whichever runs out first leaves its turns to the other; the rest and then
/// recent attempts follow. Fair-only targets are left out.
fn priority_order(ranked: &[RankedTarget]) -> Vec<usize> {
    let of = |standing: PriorityStanding| {
        ranked
            .iter()
            .enumerate()
            .filter(move |(_, item)| item.standing == standing)
            .map(|(index, _)| index)
    };
    let (mut dms, mut unseen) = (of(PriorityStanding::Dm), of(PriorityStanding::Unseen));
    let mut order = Vec::with_capacity(ranked.len());
    order.extend(of(PriorityStanding::Mentioned));
    loop {
        let pair = [dms.next(), unseen.next()];
        if pair.iter().all(Option::is_none) {
            break;
        }
        order.extend(pair.into_iter().flatten());
    }
    order.extend(of(PriorityStanding::Rest));
    order.extend(of(PriorityStanding::Recent));
    order
}

const TARGET_COLUMN_COUNT: usize = 16;
const TARGET_COLUMNS: &str = "account_user_id,channel_id,guild_id,parent_id,kind,generation,first_discovered_at,last_seen_at,last_attempt_at,last_checked_at,next_check_at,backfill_before,increment_after,history_status,last_error_json,next_direction";

/// Retained per-account key of the mentions inbox poll's state in the
/// generic account-scoped JSON store; it never collides with inventory scopes.
const MENTIONS_INBOX_KEY: &str = "mentions-inbox-v1";

/// Retained per-account key of the checked activity in [`ACTIVITY_MARKS`],
/// in the generic account-scoped JSON store; it never collides with
/// inventory scopes.
const CHECKED_ACTIVITY_KEY: &str = "activity-checked-v1";

/// Retained per-account key of the unread mentions in [`ACTIVITY_MARKS`], in
/// the generic account-scoped JSON store; it never collides with inventory
/// scopes.
const MENTIONED_KEY: &str = "mentioned-v1";

/// `marks(channel_id,through,mention)`: per target, the known activity a page
/// that reached the newest message has already looked for (`through`), and
/// the unread mention of the account the mentions inbox saved there
/// (`mention`); 0 when absent; `?1` binds the account. One CTE keeps the
/// ranking's join on it a keyed search: a second one made SQLite scan the
/// first for every target.
const ACTIVITY_MARKS: &str = "marks(channel_id,through,mention) AS (
    SELECT key,MAX(through),MAX(mention) FROM (
        SELECT j.key AS key,CAST(j.value AS INTEGER) AS through,0 AS mention FROM account_discovery_checkpoints d,
            json_each(CASE WHEN json_valid(d.state_json) THEN d.state_json ELSE '{}' END,'$.checked') j
            WHERE d.account_user_id=?1 AND d.scope_key='activity-checked-v1'
        UNION ALL SELECT j.key,0,CAST(j.value AS INTEGER) FROM account_discovery_checkpoints d,
            json_each(CASE WHEN json_valid(d.state_json) THEN d.state_json ELSE '{}' END,'$.mentioned') j
            WHERE d.account_user_id=?1 AND d.scope_key='mentioned-v1')
    GROUP BY key)";

/// The unread mention per target, as [`ACTIVITY_MARKS`] reads it; an unreadable
/// record reads as none, which only lets its mentions rank as other activity.
fn retained_mentions(
    conn: &rusqlite::Connection,
    user: &str,
) -> Result<serde_json::Map<String, Value>, StoreError> {
    let retained: Option<String> = conn
        .query_row(
            "SELECT state_json FROM account_discovery_checkpoints WHERE account_user_id=?1 AND scope_key=?2",
            params![user, MENTIONED_KEY],
            |row| row.get(0),
        )
        .optional()?;
    let mentioned = retained
        .and_then(|encoded| serde_json::from_str::<Value>(&encoded).ok())
        .and_then(|mut state| state.get_mut("mentioned").map(Value::take));
    Ok(match mentioned {
        Some(Value::Object(mentioned)) => mentioned,
        _ => serde_json::Map::new(),
    })
}

/// Whether `channel` is a target of `user` a round may still read: in the
/// ledger and not blocked.
fn mentionable_target(
    conn: &rusqlite::Connection,
    user: &str,
    channel: &str,
) -> Result<bool, StoreError> {
    Ok(conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM account_targets WHERE account_user_id=?1 AND channel_id=?2 AND history_status!='blocked')",
    )?
    .query_row(params![user, channel], |row| row.get(0))?)
}

/// Write the unread mentions back, keeping only those of targets a round
/// may still read.
fn retain_mentions(
    conn: &rusqlite::Connection,
    user: &str,
    mentioned: serde_json::Map<String, Value>,
    at: &str,
) -> Result<(), StoreError> {
    let mut kept = serde_json::Map::new();
    for (channel, message) in mentioned {
        if mentionable_target(conn, user, &channel)? {
            kept.insert(channel, message);
        }
    }
    let state = serde_json::json!({ "mentioned": kept });
    conn.execute(
        "INSERT INTO account_discovery_checkpoints(account_user_id,scope_key,state_json,updated_at) VALUES(?1,?2,?3,?4) ON CONFLICT(account_user_id,scope_key) DO UPDATE SET state_json=excluded.state_json,updated_at=excluded.updated_at",
        params![user, MENTIONED_KEY, state.to_string(), at],
    )?;
    Ok(())
}

/// Drop the unread mentions of `channels`; writes nothing when none of them
/// has one.
fn drop_mentions<S: AsRef<str>>(
    conn: &rusqlite::Connection,
    user: &str,
    channels: &[S],
    at: &str,
) -> Result<(), StoreError> {
    let mut mentioned = retained_mentions(conn, user)?;
    let before = mentioned.len();
    for channel in channels {
        mentioned.remove(channel.as_ref());
    }
    if mentioned.len() == before {
        return Ok(());
    }
    retain_mentions(conn, user, mentioned, at)
}

/// `followed(channel_id)`: channels the account's Gateway observations show it
/// follows: those whose read state holds an ack position (it acknowledged a
/// message there), in the saved READY observation or in the rows saved since,
/// and threads READY listed with the account's own thread member; `?1` binds
/// the account.
const FOLLOWED_CHANNELS: &str = "followed(channel_id) AS (SELECT id FROM (
        SELECT json_extract(e.value,'$.channel_id') AS id FROM account_observations a,
            json_each(CASE WHEN json_valid(a.observation_json) THEN a.observation_json ELSE '{}' END,'$.read_states') e
        WHERE a.account_user_id=?1 AND e.type='object' AND json_extract(e.value,'$.last_read_message_id') IS NOT NULL
        UNION SELECT json_extract(e.value,'$.id') FROM account_observations a,
            json_each(CASE WHEN json_valid(a.observation_json) THEN a.observation_json ELSE '{}' END,'$.channels') e
        WHERE a.account_user_id=?1 AND e.type='object' AND json_type(e.value,'$.member')='object'
        UNION SELECT channel_id FROM gateway_read_states WHERE account_user_id=?1
            AND CASE WHEN json_valid(row_json) THEN json_extract(row_json,'$.last_read_message_id') END IS NOT NULL)
    WHERE typeof(id)='text')";

const WITHHELD_ACCOUNT_TARGETS: &str = "WITH RECURSIVE lineage(root,id,guild_id,parent_id) AS (
    SELECT t.channel_id,t.channel_id,COALESCE(t.guild_id,c.guild_id),COALESCE(t.parent_id,c.parent_id) FROM account_targets t LEFT JOIN channels c ON c.id=t.channel_id WHERE t.account_user_id=?1
    UNION SELECT l.root,l.parent_id,COALESCE(t.guild_id,c.guild_id,l.guild_id),COALESCE(t.parent_id,c.parent_id) FROM lineage l LEFT JOIN account_targets t ON t.account_user_id=?1 AND t.channel_id=l.parent_id LEFT JOIN channels c ON c.id=l.parent_id WHERE l.parent_id IS NOT NULL
), withheld AS (SELECT DISTINCT l.root FROM lineage l WHERE
    EXISTS(SELECT 1 FROM account_exclusions e WHERE e.account_user_id=?1 AND ((e.id_kind='channel' AND e.id=l.id) OR (e.id_kind='guild' AND e.id=l.guild_id)))
    OR EXISTS(SELECT 1 FROM account_gaps g WHERE g.account_user_id=?1 AND g.channel_id=l.id AND g.resolved_at IS NULL AND (g.layer='orchestration_approval' OR g.status IN ('excluded','cancelled')))
    OR EXISTS(SELECT 1 FROM account_targets t WHERE t.account_user_id=?1 AND t.channel_id=l.id AND t.history_status='blocked')) ";

/// The ranking of [`Store::ranked_due_account_targets`]: `?1` binds the
/// account, `?2` the ranking time and `?3` the direct-message active window in
/// seconds. A snowflake's top bits are milliseconds since the Discord epoch
/// (2015). A direct message's activity is its newest held message, or its
/// known one if none is held yet.
fn ranking_query() -> String {
    format!(
        "{WITHHELD_ACCOUNT_TARGETS}, {ACTIVITY_MARKS}, {FOLLOWED_CHANNELS}, due AS (
            SELECT t.*,COALESCE(c.last_message_id,s.last_message_id) AS known_id,
                COALESCE(CAST(COALESCE(c.last_message_id,s.last_message_id) AS INTEGER),0) AS known,
                MAX(COALESCE(CAST(t.increment_after AS INTEGER),0),COALESCE(CAST(s.last_synced_message_id AS INTEGER),0)) AS held,
                COALESCE(k.through,0) AS checked_through,
                COALESCE(CAST(g.last_message_id AS INTEGER),0) AS observed,
                COALESCE(k.mention,0) AS mention
            FROM account_targets t LEFT JOIN channels c ON c.id=t.channel_id
            LEFT JOIN channel_sync s ON s.channel_id=t.channel_id
            LEFT JOIN marks k ON k.channel_id=t.channel_id
            LEFT JOIN gateway_channel_activity g ON g.account_user_id=t.account_user_id AND g.channel_id=t.channel_id
            WHERE t.account_user_id=?1 AND t.history_status!='blocked'
                AND NOT EXISTS(SELECT 1 FROM withheld w WHERE w.root=t.channel_id)
                AND (t.next_check_at IS NULL OR t.next_check_at<=?2)),
         classified AS (SELECT *,(held>0 AND known>MAX(held,checked_through)) OR (held=0 AND observed>checked_through) OR mentioned AS unseen,
                kind IN (1,3) AS dm,
                COALESCE(last_attempt_at>strftime('%Y-%m-%dT%H:%M:%SZ',?2,'-15 minutes'),0) AS recent,
                COALESCE(activity>0 AND (activity>>22)+1420070400000>=(CAST(strftime('%s',?2) AS INTEGER)-?3)*1000,0) AS active,
                kind IN (10,11) AND last_attempt_at IS NULL
                    AND channel_id NOT IN (SELECT channel_id FROM followed) AS unfollowed
            FROM (SELECT *,CASE WHEN held>0 THEN held ELSE known END AS activity,
                mention>MAX(held,checked_through) AS mentioned FROM due))
         SELECT {TARGET_COLUMNS},ROW_NUMBER() OVER (ORDER BY last_attempt_at IS NOT NULL,attempt_sequence,channel_id),known_id,
            CASE WHEN dm AND NOT (unseen OR active) THEN 5 WHEN recent THEN 4 WHEN mentioned THEN 0 WHEN dm THEN 1 WHEN unseen THEN 2 ELSE 3 END,
            unfollowed
         FROM classified
         ORDER BY recent,NOT dm,unseen DESC,mentioned DESC,
            CASE WHEN dm AND NOT unseen THEN last_attempt_at IS NOT NULL END,
            CASE WHEN dm AND NOT unseen THEN attempt_sequence END,
            NOT unseen AND unfollowed,
            known_id IS NULL,known DESC,
            last_attempt_at IS NOT NULL,attempt_sequence,channel_id"
    )
}

impl Store {
    /// Detect retained execution restrictions before requiring an account identity lookup.
    pub fn has_execution_restrictions(&self) -> Result<bool, StoreError> {
        Ok(self.reader()?.query_row("SELECT EXISTS(SELECT 1 FROM account_exclusions) OR EXISTS(SELECT 1 FROM account_targets WHERE history_status='blocked') OR EXISTS(SELECT 1 FROM account_gaps WHERE resolved_at IS NULL AND (layer='orchestration_approval' OR status IN ('excluded','cancelled')))",[],|r|r.get(0))?)
    }

    /// Count retained targets excluded by explicit policy, separately from approval or cancellation gaps.
    pub fn account_excluded_target_count(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
    ) -> Result<u64, StoreError> {
        Ok(self.reader()?.query_row("WITH RECURSIVE lineage(root,id,guild_id,parent_id) AS (
            SELECT t.channel_id,t.channel_id,COALESCE(t.guild_id,c.guild_id),COALESCE(t.parent_id,c.parent_id) FROM account_targets t LEFT JOIN channels c ON c.id=t.channel_id WHERE t.account_user_id=?1 AND (?2 IS NULL OR t.guild_id=?2) AND (?3 IS NULL OR t.channel_id=?3)
            UNION SELECT l.root,l.parent_id,COALESCE(t.guild_id,c.guild_id,l.guild_id),COALESCE(t.parent_id,c.parent_id) FROM lineage l LEFT JOIN account_targets t ON t.account_user_id=?1 AND t.channel_id=l.parent_id LEFT JOIN channels c ON c.id=l.parent_id WHERE l.parent_id IS NOT NULL
        ) SELECT COUNT(DISTINCT l.root) FROM lineage l WHERE EXISTS(SELECT 1 FROM account_exclusions e WHERE e.account_user_id=?1 AND ((e.id_kind='channel' AND e.id=l.id) OR (e.id_kind='guild' AND e.id=l.guild_id))) OR EXISTS(SELECT 1 FROM account_gaps g WHERE g.account_user_id=?1 AND g.channel_id=l.id AND g.resolved_at IS NULL AND g.status='excluded')",params![user,guild,channel],|r|Ok(r.get::<_,i64>(0)? as u64))?)
    }

    /// Prove a target's guild and parent scope from retained metadata before restricted body access.
    pub fn target_execution_scope_known(
        &self,
        user: &str,
        channel: &str,
    ) -> Result<bool, StoreError> {
        Ok(self.reader()?.query_row("WITH RECURSIVE lineage(id,guild_id,parent_id,kind,known) AS (
            SELECT ?2,COALESCE(t.guild_id,c.guild_id),COALESCE(t.parent_id,c.parent_id),COALESCE(t.kind,c.kind),((t.channel_id IS NOT NULL OR c.id IS NOT NULL) AND (t.guild_id IS NULL OR c.guild_id IS NULL OR t.guild_id=c.guild_id) AND (t.kind IS NULL OR c.kind IS NULL OR t.kind=c.kind) AND (t.parent_id IS NULL OR c.parent_id IS NULL OR t.parent_id=c.parent_id))
            FROM (SELECT 1) LEFT JOIN account_targets t ON t.account_user_id=?1 AND t.channel_id=?2 LEFT JOIN channels c ON c.id=?2
            UNION SELECT l.parent_id,COALESCE(t.guild_id,c.guild_id),COALESCE(t.parent_id,c.parent_id),COALESCE(t.kind,c.kind),((t.channel_id IS NOT NULL OR c.id IS NOT NULL) AND (t.guild_id IS NULL OR c.guild_id IS NULL OR t.guild_id=c.guild_id) AND (t.kind IS NULL OR c.kind IS NULL OR t.kind=c.kind) AND (t.parent_id IS NULL OR c.parent_id IS NULL OR t.parent_id=c.parent_id))
            FROM lineage l LEFT JOIN account_targets t ON t.account_user_id=?1 AND t.channel_id=l.parent_id LEFT JOIN channels c ON c.id=l.parent_id WHERE l.parent_id IS NOT NULL
        ) SELECT CASE WHEN a.known=0 THEN 0 WHEN a.kind IN (1,3) THEN a.guild_id IS NULL AND a.parent_id IS NULL
          ELSE a.guild_id IS NOT NULL AND EXISTS(SELECT 1 FROM lineage WHERE parent_id IS NULL)
          AND NOT EXISTS(SELECT 1 FROM lineage l WHERE l.known=0 OR l.guild_id IS NULL OR l.guild_id!=a.guild_id OR l.kind IS NULL OR l.kind NOT IN (0,2,4,5,10,11,12,13,15,16) OR (l.kind IN (10,11,12) AND l.parent_id IS NULL)) END
        FROM lineage a WHERE a.id=?2 LIMIT 1",params![user,channel],|r|r.get(0))?)
    }

    /// Check durable withholding policy before every body-reading route, including thread descendants.
    pub fn target_sync_withheld(&self, user: &str, channel: &str) -> Result<bool, StoreError> {
        Ok(self.reader()?.query_row("WITH RECURSIVE lineage(id,guild_id,parent_id) AS (
            SELECT ?2,COALESCE(t.guild_id,c.guild_id,(SELECT guild_id FROM messages WHERE channel_id=?2 AND guild_id IS NOT NULL LIMIT 1)),COALESCE(t.parent_id,c.parent_id)
            FROM (SELECT 1) LEFT JOIN account_targets t ON t.account_user_id=?1 AND t.channel_id=?2 LEFT JOIN channels c ON c.id=?2
            UNION SELECT l.parent_id,COALESCE(t.guild_id,c.guild_id,l.guild_id),COALESCE(t.parent_id,c.parent_id)
            FROM lineage l LEFT JOIN account_targets t ON t.account_user_id=?1 AND t.channel_id=l.parent_id LEFT JOIN channels c ON c.id=l.parent_id WHERE l.parent_id IS NOT NULL
        ) SELECT EXISTS(SELECT 1 FROM account_exclusions e JOIN lineage l ON (e.id_kind='channel' AND e.id=l.id) OR (e.id_kind='guild' AND e.id=l.guild_id) WHERE e.account_user_id=?1)
        OR EXISTS(SELECT 1 FROM account_gaps g JOIN lineage l ON l.id=g.channel_id WHERE g.account_user_id=?1 AND g.resolved_at IS NULL AND (g.layer='orchestration_approval' OR g.status IN ('excluded','cancelled'))) OR EXISTS(SELECT 1 FROM account_targets t JOIN lineage l ON l.id=t.channel_id WHERE t.account_user_id=?1 AND t.history_status='blocked')",params![user,channel],|r|r.get(0))?)
    }

    /// Whether `channel` is in `user`'s target ledger.
    pub fn has_account_target(&self, user: &str, channel: &str) -> Result<bool, StoreError> {
        Ok(self.reader()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM account_targets WHERE account_user_id=?1 AND channel_id=?2)",
            params![user, channel],
            |row| row.get(0),
        )?)
    }

    /// Load resumable discovery work for one account and immutable scope policy.
    pub fn account_discovery_checkpoint(
        &self,
        user: &str,
        key: &str,
    ) -> Result<Option<Value>, StoreError> {
        let encoded:Option<String>=self.reader()?.query_row("SELECT state_json FROM account_discovery_checkpoints WHERE account_user_id=?1 AND scope_key=?2",params![user,key],|r|r.get(0)).optional()?;
        encoded
            .map(|value| {
                serde_json::from_str(&value)
                    .map_err(|_| StoreError::Data("invalid retained discovery checkpoint".into()))
            })
            .transpose()
    }

    /// Retain denied discovery resources across scope changes without treating malformed state as unblocked.
    pub fn account_discovery_blocked_operations(
        &self,
        user: &str,
    ) -> Result<Vec<String>, StoreError> {
        let conn = self.reader()?;
        // The retained activity checks and mentions hold no blocks, and may be rebuilt when corrupt.
        let mut stmt = conn.prepare(
            "SELECT state_json FROM account_discovery_checkpoints WHERE account_user_id=?1 AND scope_key NOT IN (?2,?3)",
        )?;
        let mut blocked = std::collections::BTreeSet::new();
        for encoded in stmt
            .query_map(params![user, CHECKED_ACTIVITY_KEY, MENTIONED_KEY], |row| {
                row.get::<_, String>(0)
            })?
        {
            let state: Value = serde_json::from_str(&encoded?)
                .map_err(|_| StoreError::Data("invalid retained discovery checkpoint".into()))?;
            let state = state.as_object().ok_or_else(|| {
                StoreError::Data("retained discovery checkpoint must be an object".into())
            })?;
            if let Some(value) = state.get("blocked") {
                let entries = value
                    .as_array()
                    .ok_or_else(|| StoreError::Data("invalid retained discovery blocks".into()))?;
                for entry in entries {
                    let key = entry
                        .as_str()
                        .filter(|key| !key.is_empty() && key.len() <= 1024)
                        .ok_or_else(|| {
                            StoreError::Data("invalid retained discovery block key".into())
                        })?;
                    blocked.insert(key.to_owned());
                }
            }
        }
        Ok(blocked.into_iter().collect())
    }

    /// Persist remaining discovery work only after its processed observations are saved.
    pub fn save_account_discovery_checkpoint(
        &self,
        user: &str,
        key: &str,
        state: &Value,
        at: &str,
    ) -> Result<(), StoreError> {
        self.writer()?.execute("INSERT INTO account_discovery_checkpoints(account_user_id,scope_key,state_json,updated_at) VALUES(?1,?2,?3,?4) ON CONFLICT(account_user_id,scope_key) DO UPDATE SET state_json=excluded.state_json,updated_at=excluded.updated_at",params![user,key,state.to_string(),at])?;
        Ok(())
    }

    /// The retained state of `user`'s mentions inbox poll, if it ever ran.
    pub fn mentions_inbox_state(&self, user: &str) -> Result<Option<Value>, StoreError> {
        self.account_discovery_checkpoint(user, MENTIONS_INBOX_KEY)
    }

    /// Retain `user`'s mentions inbox poll state: a JSON object, never one
    /// with `blocked`, which discovery reads from every retained state.
    pub fn save_mentions_inbox_state(
        &self,
        user: &str,
        state: &Value,
        at: &str,
    ) -> Result<(), StoreError> {
        if !state.is_object() || state.get("blocked").is_some() {
            return Err(StoreError::Data(
                "mentions inbox state must be an object without blocked".into(),
            ));
        }
        self.save_account_discovery_checkpoint(user, MENTIONS_INBOX_KEY, state, at)
    }

    /// Record that the mentions inbox saved `message`, which mentions `user`,
    /// in `channel`: the channel's target is then drawn before either lane's
    /// turn (see [`Store::due_account_schedule`]), until a round reads one page
    /// of it, fails it or skips it as withheld (see [`Store::forget_mentions`]),
    /// or a read holds the mention. Only a target a round may read is marked;
    /// an older mention than the one recorded changes nothing. Rewriting the
    /// record drops the mentions of channels no longer in the ledger or blocked.
    pub fn mark_mentioned(
        &self,
        user: &str,
        channel: &str,
        message: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        let id = |value: Option<&str>| value.and_then(|id| id.parse::<u64>().ok()).unwrap_or(0);
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        if !mentionable_target(&tx, user, channel)? {
            return Ok(());
        }
        let mut mentioned = retained_mentions(&tx, user)?;
        if id(Some(message)) <= id(mentioned.get(channel).and_then(Value::as_str)) {
            return Ok(());
        }
        mentioned.insert(channel.to_owned(), Value::String(message.to_owned()));
        retain_mentions(&tx, user, mentioned, at)?;
        tx.commit()?;
        Ok(())
    }

    /// End the lead of `channels`' unread mentions: a round skipped them as
    /// withheld, or a live source proves them gone. Their messages stay
    /// cached; a page and a failure end the lead by themselves.
    pub fn forget_mentions(
        &self,
        user: &str,
        channels: &[String],
        at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        drop_mentions(&tx, user, channels, at)?;
        tx.commit()?;
        Ok(())
    }

    /// Retain explicit exclusions across future discovery and synchronization rounds.
    pub fn persist_account_exclusions(
        &self,
        user: &str,
        guilds: &[String],
        channels: &[String],
        at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        for (kind, ids) in [("guild", guilds), ("channel", channels)] {
            for id in ids {
                tx.execute("INSERT INTO account_exclusions(account_user_id,id_kind,id,created_at) VALUES(?1,?2,?3,?4) ON CONFLICT(account_user_id,id_kind,id) DO NOTHING",params![user,kind,id,at])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Read account-scoped guild and channel exclusions without clearing earlier policy.
    pub fn account_exclusions(&self, user: &str) -> Result<(Vec<String>, Vec<String>), StoreError> {
        let conn = self.reader()?;
        let mut stmt=conn.prepare("SELECT id_kind,id FROM account_exclusions WHERE account_user_id=?1 ORDER BY id_kind,id")?;
        let rows = stmt
            .query_map([user], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let (mut guilds, mut channels) = (Vec::new(), Vec::new());
        for (kind, id) in rows {
            match kind.as_str() {
                "guild" => guilds.push(id),
                "channel" => channels.push(id),
                _ => return Err(StoreError::Data("unknown retained exclusion kind".into())),
            }
        }
        Ok((guilds, channels))
    }

    /// Begin discovery without discarding previously observed targets.
    pub fn begin_account_inventory(
        &self,
        user: &str,
        generation: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        self.writer()?.execute("INSERT INTO account_inventory(generation,account_user_id,started_at,status) VALUES(?1,?2,?3,'running')", params![generation,user,at])?;
        Ok(())
    }

    /// Persist discovered message-bearing channels while retaining checkpoints.
    pub fn observe_account_targets(
        &self,
        user: &str,
        generation: &str,
        channels: &[Channel],
        at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        for channel in channels {
            enroll_target(&tx, user, generation, channel, at)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Finish discovery with explicit evidence; incomplete sources remain visible.
    pub fn finish_account_inventory(
        &self,
        generation: &str,
        at: &str,
        report: &Value,
    ) -> Result<(), StoreError> {
        self.writer()?.execute("UPDATE account_inventory SET refreshed_at=?2,status='partial',discovery_json=?3 WHERE generation=?1",params![generation,at,report.to_string()])?;
        Ok(())
    }

    /// Mark the account's latest inventory as current at `at`: a source that
    /// keeps the inventory up to date (a live Gateway session) vouches for it
    /// without a discovery cycle. `refreshed_at` never moves back. Returns
    /// whether the account has an inventory.
    pub fn touch_account_inventory(&self, user: &str, at: &str) -> Result<bool, StoreError> {
        let conn = self.writer()?;
        let generation: Option<String> = conn
            .query_row(
                "SELECT generation FROM account_inventory WHERE account_user_id=?1 ORDER BY started_at DESC,rowid DESC LIMIT 1",
                [user],
                |row| row.get(0),
            )
            .optional()?;
        let Some(generation) = generation else {
            return Ok(false);
        };
        conn.execute(
            "UPDATE account_inventory SET refreshed_at=?2 WHERE generation=?1 AND (refreshed_at IS NULL OR refreshed_at<?2)",
            params![generation, at],
        )?;
        Ok(true)
    }

    /// Return the latest generation observed for this account.
    pub fn account_inventory(&self, user: &str) -> Result<Option<AccountInventory>, StoreError> {
        Ok(self.reader()?.query_row("SELECT generation,account_user_id,started_at,refreshed_at,status,discovery_json FROM account_inventory WHERE account_user_id=?1 ORDER BY started_at DESC,rowid DESC LIMIT 1",[user],|r|Ok(AccountInventory{generation:r.get(0)?,account_user_id:r.get(1)?,started_at:r.get(2)?,refreshed_at:r.get(3)?,status:r.get(4)?,discovery:decode(r.get(5)?)?})).optional()?)
    }

    /// Select at most `query.limit` cached channels for a scoped synchronization.
    ///
    /// Exclusions are applied in SQL before the limit, so excluded channels never consume it.
    /// Individual withholding and scope checks remain the caller's responsibility.
    pub fn scoped_sync_targets(
        &self,
        query: &SyncTargetQuery<'_>,
    ) -> Result<SyncTargets, StoreError> {
        if matches!(query.selection, SyncTargetSelection::InboxCandidates { .. })
            && query.account_user_id.is_none()
        {
            return Err(StoreError::Data(
                "inbox candidate targets require the account identity".into(),
            ));
        }
        let selector = query.selection.selector()?;
        let fetch = i64::from(query.limit) + 1;
        let conn = self.reader()?;
        let mut stmt = conn.prepare(&query.selection.sql())?;
        let mut channel_ids = stmt
            .query_map(
                params![query.account_user_id, query.guild_id, fetch, selector],
                |row| row.get::<_, String>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let truncated = channel_ids.len() > query.limit as usize;
        channel_ids.truncate(query.limit as usize);
        Ok(SyncTargets {
            channel_ids,
            truncated,
        })
    }

    /// Mark one unfinished discovery generation as interrupted, keeping its observed targets.
    pub fn interrupt_account_inventory(
        &self,
        generation: &str,
        at: &str,
        reason: &str,
    ) -> Result<bool, StoreError> {
        Ok(self.interrupt_inventory(Some(generation), at, reason)? > 0)
    }

    /// Mark every unfinished discovery generation interrupted at process restart.
    pub fn interrupt_account_inventories(&self, at: &str) -> Result<usize, StoreError> {
        self.interrupt_inventory(None, at, "daemon_restart")
    }

    fn interrupt_inventory(
        &self,
        generation: Option<&str>,
        at: &str,
        reason: &str,
    ) -> Result<usize, StoreError> {
        Ok(self.writer()?.execute("UPDATE account_inventory SET status='interrupted',discovery_json=json_patch(CASE WHEN json_valid(discovery_json) THEN discovery_json ELSE '{}' END,json_object('complete',json('false'),'interruption',?3,'interrupted_at',?2,'reasons',json_array('inventory_discovery_interrupted','inventory_discovery_not_proven_exhaustive'))) WHERE status='running' AND (?1 IS NULL OR generation=?1)",params![generation,at,reason])?)
    }

    /// Return all retained targets, including blocked and previously seen targets.
    pub fn account_targets(&self, user: &str) -> Result<Vec<AccountTarget>, StoreError> {
        let conn = self.reader()?;
        let mut stmt=conn.prepare(&format!("SELECT {TARGET_COLUMNS} FROM account_targets WHERE account_user_id=?1 ORDER BY channel_id"))?;
        let targets = stmt
            .query_map([user], target)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(targets)
    }

    /// Aggregate retained retrieval evidence without loading target rows.
    pub fn account_target_counts(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
        at: &str,
    ) -> Result<AccountTargetCounts, StoreError> {
        Ok(self.reader()?.query_row(&format!("{WITHHELD_ACCOUNT_TARGETS} SELECT COUNT(*),COALESCE(SUM(s.body_last_success_at IS NOT NULL),0),COALESCE(SUM(s.body_last_success_at IS NULL),0),COALESCE(SUM(t.last_error_json IS NOT NULL),0),COALESCE(SUM(t.history_status='blocked'),0),COALESCE(SUM(t.history_status!='blocked' AND NOT EXISTS(SELECT 1 FROM withheld w WHERE w.root=t.channel_id) AND (t.next_check_at IS NULL OR t.next_check_at<=?4)),0) FROM account_targets t LEFT JOIN channel_sync s ON s.channel_id=t.channel_id WHERE t.account_user_id=?1 AND (?2 IS NULL OR t.guild_id=?2) AND (?3 IS NULL OR t.channel_id=?3)"),params![user,guild,channel,at],|row|Ok(AccountTargetCounts{total:row.get::<_,i64>(0)? as u64,synced:row.get::<_,i64>(1)? as u64,unfetched:row.get::<_,i64>(2)? as u64,failed:row.get::<_,i64>(3)? as u64,blocked:row.get::<_,i64>(4)? as u64,due:row.get::<_,i64>(5)? as u64}))?)
    }

    /// Read at most one bounded keyset page plus one continuation witness.
    pub fn account_target_page(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<AccountTarget>, StoreError> {
        let conn = self.reader()?;
        let mut stmt=conn.prepare(&format!("SELECT {TARGET_COLUMNS} FROM account_targets WHERE account_user_id=?1 AND (?2 IS NULL OR guild_id=?2) AND (?3 IS NULL OR channel_id=?3) AND (?4 IS NULL OR channel_id>?4) ORDER BY channel_id LIMIT ?5"))?;
        let page = stmt
            .query_map(
                params![user, guild, channel, after, limit.clamp(1, 100) + 1],
                target,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(page)
    }

    /// Append observation evidence while retaining the successful checkpoint at that time.
    pub fn record_account_gap(&self, outcome: &AccountGapOutcome<'_>) -> Result<(), StoreError> {
        self.writer()?.execute("INSERT INTO account_gaps(account_user_id,channel_id,layer,status,reason,observed_at,last_success_at,last_success_cursor,error_json) VALUES(?1,?2,?3,?4,?5,?6,COALESCE((SELECT body_last_success_at FROM channel_sync WHERE channel_id=?2),(SELECT last_checked_at FROM account_targets WHERE account_user_id=?1 AND channel_id=?2)),COALESCE((SELECT increment_after FROM account_targets WHERE account_user_id=?1 AND channel_id=?2),(SELECT last_synced_message_id FROM channel_sync WHERE channel_id=?2)),?7)", params![outcome.account_user_id,outcome.channel_id,outcome.layer,outcome.status,outcome.reason,outcome.observed_at,outcome.evidence.to_string()])?;
        Ok(())
    }

    /// Count retained and unresolved gap evidence in the same explicit scope.
    pub fn account_gap_counts(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
    ) -> Result<(u64, u64), StoreError> {
        Ok(self.reader()?.query_row("SELECT COUNT(*),COALESCE(SUM(g.resolved_at IS NULL),0) FROM account_gaps g LEFT JOIN account_targets t ON t.account_user_id=g.account_user_id AND t.channel_id=g.channel_id WHERE g.account_user_id=?1 AND (?2 IS NULL OR t.guild_id=?2) AND (?3 IS NULL OR g.channel_id=?3)", params![user,guild,channel], |r|Ok((r.get::<_,i64>(0)? as u64,r.get::<_,i64>(1)? as u64)))?)
    }

    /// Read bounded chronological gap evidence, including subsequently resolved observations.
    pub fn account_gap_page(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Vec<AccountGap>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare("SELECT g.gap_id,g.channel_id,g.layer,g.status,g.reason,g.observed_at,g.resolved_at,g.last_success_at,g.last_success_cursor,g.error_json FROM account_gaps g LEFT JOIN account_targets t ON t.account_user_id=g.account_user_id AND t.channel_id=g.channel_id WHERE g.account_user_id=?1 AND (?2 IS NULL OR t.guild_id=?2) AND (?3 IS NULL OR g.channel_id=?3) AND (?4 IS NULL OR g.gap_id>?4) ORDER BY g.gap_id LIMIT ?5")?;
        let rows = stmt
            .query_map(
                params![
                    user,
                    guild,
                    channel,
                    after
                        .map(|id| i64::try_from(id)
                            .map_err(|_| StoreError::Data("invalid gap cursor".into())))
                        .transpose()?,
                    limit.clamp(1, 100) + 1
                ],
                |r| {
                    Ok(AccountGap {
                        gap_id: r.get::<_, i64>(0)? as u64,
                        channel_id: r.get(1)?,
                        layer: r.get(2)?,
                        status: r.get(3)?,
                        reason: r.get(4)?,
                        observed_at: r.get(5)?,
                        resolved_at: r.get(6)?,
                        last_success_at: r.get(7)?,
                        last_success_cursor: r.get(8)?,
                        evidence: decode(r.get(9)?)?,
                    })
                },
            )?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Read a bounded coverage-range sample plus one truncation witness.
    pub fn account_target_ranges(
        &self,
        channel: &str,
        limit: u32,
    ) -> Result<Vec<CoverageRange>, StoreError> {
        let conn = self.reader()?;
        let mut stmt=conn.prepare("SELECT channel_id,from_id,to_id FROM coverage WHERE channel_id=?1 ORDER BY CAST(from_id AS INTEGER) LIMIT ?2")?;
        let ranges = stmt
            .query_map(params![channel, limit.clamp(1, 100) + 1], |row| {
                Ok(CoverageRange {
                    channel_id: row.get(0)?,
                    from_id: row.get(1)?,
                    to_id: row.get(2)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ranges)
    }

    /// The first `limit` due targets in schedule order; see [`Store::due_account_schedule`].
    pub fn due_account_targets(
        &self,
        user: &str,
        at: &str,
        dm_active_window: std::time::Duration,
        limit: u32,
    ) -> Result<Vec<AccountTarget>, StoreError> {
        Ok(self
            .due_account_schedule(user, at, dm_active_window, |_| true)?
            .take(limit as usize)
            .collect())
    }

    /// Due targets accepted by `include`: unread mentions first, then two
    /// alternating lanes.
    ///
    /// * Mentions: a target holding a mention the mentions inbox saved (see
    ///   [`Store::mark_mentioned`]) above both the newest message held and the
    ///   activity a page reaching the newest message looked for, direct
    ///   messages included. Every one is drawn before either lane's turn, each
    ///   counted as a priority turn; the fair lane then takes the turns it
    ///   missed. So the fair lane keeps its share of a round unless the
    ///   mentions outnumber the priority lane's, and then gets the turns the
    ///   mentions leave. An attempt within the last 15 minutes still yields.
    /// * Priority lane: direct messages and targets with unseen activity take
    ///   turns, so direct messages hold at most half of the lane's leading turns,
    ///   rounded up, while unseen activity elsewhere waits; whichever runs out
    ///   leaves its turns to the other. Then the most recently active targets.
    ///   - Unseen activity: a target already read whose known last message is
    ///     newer than both the newest message held and the activity a page
    ///     reaching the newest message looked for. A target never read counts as
    ///     unseen only when a Gateway session event (or the mentions inbox poll)
    ///     reported activity on it above the activity a page already looked for;
    ///     other never-read targets are left to the fair lane's
    ///     never-attempted-first order.
    ///   - Direct messages: unseen ones lead, then those whose newest held message
    ///     (known last message, if none is held yet) is within `dm_active_window`
    ///     of `at`, by oldest attempt, because their known activity may not change
    ///     between inventory listings. Other direct messages get no priority turn
    ///     and wait for the fair lane.
    ///   - Targets attempted within the last 15 minutes yield to all others.
    ///   - Among the most recently active, unfollowed threads (below) come last.
    /// * Fair lane: never-attempted targets first, then the oldest attempts. It
    ///   leaves out unfollowed threads: public and announcement threads no
    ///   round attempted, with neither an acknowledged read state nor an own
    ///   thread member in the account's Gateway observations. A page saved on
    ///   request or by a crawl does not count as following.
    ///   Only the priority lane holds them: they are drawn there when they show
    ///   unseen activity, or once nothing ahead of them in that lane is left;
    ///   an attempt then brings them into the fair lane.
    ///
    /// The leading lane flips with every recorded attempt, so even one-target rounds
    /// alternate and priority cannot starve quiet targets. Mentions take fair
    /// turns only while new ones keep coming: each leads until one page of it.
    /// A lane with nothing left lends its turns to the other. `include` is
    /// applied before the lanes are built, so a caller's scope does not skew the
    /// alternation; it runs without the store lock held. Blocked and withheld
    /// targets are never due.
    pub fn due_account_schedule(
        &self,
        user: &str,
        at: &str,
        dm_active_window: std::time::Duration,
        include: impl Fn(&AccountTarget) -> bool,
    ) -> Result<AccountSchedule, StoreError> {
        let (attempts, ranked) = self.ranked_due_account_targets(user, at, dm_active_window)?;
        let ranked: Vec<_> = ranked
            .into_iter()
            .filter(|item| include(&item.target))
            .collect();
        let mut mentioned = priority_order(&ranked);
        let mentions = mentioned
            .iter()
            .take_while(|&&index| ranked[index].standing == PriorityStanding::Mentioned)
            .count();
        let priority = mentioned.split_off(mentions);
        let mut fair: Vec<usize> = (0..ranked.len())
            .filter(|&index| !ranked[index].unfollowed)
            .collect();
        fair.sort_by_key(|&index| ranked[index].fair_rank);
        let targets = ranked.into_iter().map(|item| item.target).collect();
        Ok(AccountSchedule::new(
            targets,
            mentioned,
            priority,
            fair,
            attempts % 2 == 0,
        ))
    }

    /// The account's attempt counter and its due targets, in priority order within
    /// each priority standing, each with its fair-lane rank.
    fn ranked_due_account_targets(
        &self,
        user: &str,
        at: &str,
        dm_active_window: std::time::Duration,
    ) -> Result<(i64, Vec<RankedTarget>), StoreError> {
        let conn = self.reader()?;
        let attempts: i64 = conn.query_row(
            "SELECT COALESCE(MAX(attempt_sequence),0) FROM account_targets WHERE account_user_id=?1",
            params![user],
            |row| row.get(0),
        )?;
        let window = i64::try_from(dm_active_window.as_secs()).unwrap_or(i64::MAX);
        let mut stmt = conn.prepare(&ranking_query())?;
        let ranked = stmt
            .query_map(params![user, at, window], |row| {
                let mut target = target(row)?;
                target.known_activity_id = row.get(TARGET_COLUMN_COUNT + 1)?;
                Ok(RankedTarget {
                    target,
                    fair_rank: row.get(TARGET_COLUMN_COUNT)?,
                    standing: PriorityStanding::from_code(row.get(TARGET_COLUMN_COUNT + 2)?),
                    unfollowed: row.get(TARGET_COLUMN_COUNT + 3)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok((attempts, ranked))
    }

    /// Rotate a target in the fair schedule before attempting network retrieval.
    pub fn record_account_attempt(
        &self,
        user: &str,
        channel: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        let changed = tx.execute("UPDATE account_targets SET last_attempt_at=?3,attempt_sequence=(SELECT COALESCE(MAX(attempt_sequence),0)+1 FROM account_targets WHERE account_user_id=?1) WHERE account_user_id=?1 AND channel_id=?2",params![user,channel,at])?;
        if changed == 1 {
            tx.execute("INSERT INTO channel_sync(channel_id,body_fetch_attempted_at) VALUES(?1,?2) ON CONFLICT(channel_id) DO UPDATE SET body_fetch_attempted_at=excluded.body_fetch_attempted_at", params![channel, at])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Commit a saved page's resume state without declaring unknown history complete.
    pub fn advance_account_target(
        &self,
        user: &str,
        channel: &str,
        checkpoint: &TargetCheckpoint,
    ) -> Result<(), StoreError> {
        self.save_account_page(user, channel, &[], checkpoint)
    }

    /// Atomically save messages, retained coverage, and the account resume checkpoint.
    pub fn save_account_page(
        &self,
        user: &str,
        channel: &str,
        messages: &[Message],
        checkpoint: &TargetCheckpoint,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        for message in messages {
            if message.channel_id != channel {
                return Err(StoreError::Data("account page channel mismatch".into()));
            }
            persist_message(&tx, message, &checkpoint.checked_at)?;
        }
        super::started_threads::record_started_threads(
            &tx,
            channel,
            messages,
            &checkpoint.checked_at,
        )?;
        if let (Some(oldest), Some(newest)) = (messages.last(), messages.first()) {
            let (lower, upper) = checkpoint
                .page_interval
                .as_ref()
                .map(|(lower, upper)| (lower.as_str(), upper.as_str()))
                .unwrap_or((&oldest.id, &newest.id));
            let low = lower
                .parse::<u64>()
                .map_err(|_| StoreError::Data("invalid account page lower boundary".into()))?;
            let high = upper
                .parse::<u64>()
                .map_err(|_| StoreError::Data("invalid account page upper boundary".into()))?;
            if u128::from(low) > super::snowflake_num(&oldest.id)
                || u128::from(high) < super::snowflake_num(&newest.id)
                || low > high
            {
                return Err(StoreError::Data(
                    "account page interval does not contain observed messages".into(),
                ));
            }
            tx.execute("INSERT INTO coverage(channel_id,from_id,to_id) VALUES(?1,?2,?3) ON CONFLICT(channel_id,from_id) DO UPDATE SET to_id=MAX(CAST(coverage.to_id AS INTEGER),CAST(excluded.to_id AS INTEGER))",params![channel,lower,upper])?;
            merge_coverage(&tx, channel)?;
            tx.execute("INSERT INTO channel_sync(channel_id,last_synced_message_id,oldest_synced_message_id,last_fetched_at,backfill) VALUES(?1,?2,?3,?4,'partial') ON CONFLICT(channel_id) DO UPDATE SET last_synced_message_id=CASE WHEN channel_sync.last_synced_message_id IS NULL OR CAST(excluded.last_synced_message_id AS INTEGER)>CAST(channel_sync.last_synced_message_id AS INTEGER) THEN excluded.last_synced_message_id ELSE channel_sync.last_synced_message_id END, oldest_synced_message_id=CASE WHEN channel_sync.oldest_synced_message_id IS NULL OR CAST(excluded.oldest_synced_message_id AS INTEGER)<CAST(channel_sync.oldest_synced_message_id AS INTEGER) THEN excluded.oldest_synced_message_id ELSE channel_sync.oldest_synced_message_id END,last_fetched_at=excluded.last_fetched_at",params![channel,newest.id,oldest.id,checkpoint.checked_at])?;
        }
        tx.execute("INSERT INTO channel_sync(channel_id,body_last_success_at,last_fetched_at) VALUES(?1,?2,?2) ON CONFLICT(channel_id) DO UPDATE SET body_last_success_at=excluded.body_last_success_at,last_fetched_at=excluded.last_fetched_at", params![channel, checkpoint.checked_at])?;
        let changed=tx.execute("UPDATE account_targets SET backfill_before=?3,increment_after=?4,last_checked_at=?5,next_check_at=?6,history_status=?7,next_direction=?8,last_error_json=NULL WHERE account_user_id=?1 AND channel_id=?2",params![user,channel,checkpoint.backfill_before,checkpoint.increment_after,checkpoint.checked_at,checkpoint.next_check_at,checkpoint.history_status,checkpoint.next_direction])?;
        if changed != 1 {
            return Err(StoreError::Data("account page target missing".into()));
        }
        settle_checked_activity(&tx, user, channel, checkpoint)?;
        drop_mentions(&tx, user, &[channel], &checkpoint.checked_at)?;
        tx.execute("UPDATE account_gaps SET resolved_at=?3 WHERE account_user_id=?1 AND channel_id=?2 AND resolved_at IS NULL AND layer!='orchestration_approval' AND status!='excluded'", params![user,channel,checkpoint.checked_at])?;
        tx.commit()?;
        Ok(())
    }

    /// Suspend targets Discord denied or does not know; schedule other
    /// failures without changing their retrieval lane.
    ///
    /// A `403` suspends only with a resource-scoped Discord code
    /// ([`discord_api::error::denies_resource`]): a `403` without one, for
    /// example from a proxy, says nothing about the resource.
    pub fn fail_account_target(
        &self,
        user: &str,
        channel: &str,
        at: &str,
        error: &Value,
    ) -> Result<(), StoreError> {
        let blocked = error["http_status"].as_u64() == Some(404)
            || matches!(error["code"].as_str(), Some("not_found" | "bot_only"))
            || discord_api::error::denies_resource(error);
        let delay_seconds = error["retry_after_ms"]
            .as_u64()
            .unwrap_or(0)
            .saturating_add(999)
            .saturating_div(1000)
            .max(300);
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        let next_check: Option<String> = tx.query_row(
            "SELECT strftime('%Y-%m-%dT%H:%M:%SZ',?1,?2)",
            params![at, format!("+{delay_seconds} seconds")],
            |row| row.get(0),
        )?;
        let next_check =
            next_check.ok_or_else(|| StoreError::Data("invalid account retry deadline".into()))?;
        tx.execute("UPDATE account_targets SET last_attempt_at=?3,last_error_json=?4,history_status=CASE WHEN ?5 THEN 'blocked' ELSE history_status END,next_check_at=CASE WHEN ?5 THEN next_check_at ELSE ?6 END WHERE account_user_id=?1 AND channel_id=?2",params![user,channel,at,error.to_string(),blocked,next_check])?;
        let layer = if error["http_status"].is_number() {
            "discord_api"
        } else {
            match error["error_source"].as_str() {
                Some("transport") => "transport",
                Some("cache") => "storage",
                _ => "unknown",
            }
        };
        tx.execute("INSERT INTO account_gaps(account_user_id,channel_id,layer,status,reason,observed_at,last_success_at,last_success_cursor,error_json) SELECT ?1,?2,?3,?4,?5,?6,COALESCE((SELECT body_last_success_at FROM channel_sync WHERE channel_id=?2),last_checked_at),COALESCE(increment_after,(SELECT last_synced_message_id FROM channel_sync WHERE channel_id=?2)),?7 FROM account_targets WHERE account_user_id=?1 AND channel_id=?2", params![user,channel,layer,if blocked {"denied"}else{"failed"},error["code"].as_str().unwrap_or("unknown"),at,error.to_string()])?;
        drop_mentions(&tx, user, &[channel], at)?;
        tx.commit()?;
        Ok(())
    }

    /// Save progress while preserving cancellation requested by another task.
    pub fn save_account_job(&self, job: &AccountJob) -> Result<(), StoreError> {
        self.writer()?.execute("INSERT INTO account_sync_jobs(job_id,account_user_id,generation,status,created_at,updated_at,cancel_requested,progress_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(job_id) DO UPDATE SET generation=excluded.generation,status=excluded.status,updated_at=excluded.updated_at,cancel_requested=MAX(account_sync_jobs.cancel_requested,excluded.cancel_requested),progress_json=excluded.progress_json",params![job.job_id,job.account_user_id,job.generation,job.status,job.created_at,job.updated_at,job.cancel_requested,job.progress.to_string()])?;
        Ok(())
    }

    /// Read durable progress, including cancellation and interruption state.
    pub fn account_job(&self, id: &str) -> Result<Option<AccountJob>, StoreError> {
        Ok(self.reader()?.query_row("SELECT job_id,account_user_id,generation,status,created_at,updated_at,cancel_requested,progress_json FROM account_sync_jobs WHERE job_id=?1",[id],|r|Ok(AccountJob{job_id:r.get(0)?,account_user_id:r.get(1)?,generation:r.get(2)?,status:r.get(3)?,created_at:r.get(4)?,updated_at:r.get(5)?,cancel_requested:r.get(6)?,progress:decode(r.get(7)?)?})).optional()?)
    }

    /// Request cancellation without discarding successful page checkpoints.
    pub fn request_account_cancel(&self, id: &str, at: &str) -> Result<bool, StoreError> {
        Ok(self.writer()?.execute("UPDATE account_sync_jobs SET cancel_requested=1,updated_at=?2 WHERE job_id=?1 AND status IN ('pending','running')",params![id,at])?>0)
    }

    /// Observe the persistent cancellation flag.
    pub fn account_cancel_requested(&self, id: &str) -> Result<bool, StoreError> {
        Ok(self.account_job(id)?.is_some_and(|j| j.cancel_requested))
    }

    /// Mark jobs interrupted at process restart; their target cursors remain resumable.
    pub fn interrupt_account_jobs(&self, at: &str) -> Result<usize, StoreError> {
        Ok(self.writer()?.execute("UPDATE account_sync_jobs SET status='interrupted',updated_at=?1 WHERE status IN ('pending','running')",[at])?)
    }
}

/// Enroll `channel` as a target of `user` in `generation`, keeping its
/// checkpoints, when its kind carries messages. Returns whether it was.
pub(crate) fn enroll_target(
    conn: &rusqlite::Connection,
    user: &str,
    generation: &str,
    channel: &Channel,
    at: &str,
) -> Result<bool, StoreError> {
    if !matches!(channel.kind, 0 | 1 | 2 | 3 | 5 | 10 | 11 | 12 | 13) {
        return Ok(false);
    }
    conn.execute(
        "INSERT INTO account_targets(account_user_id,channel_id,guild_id,parent_id,kind,generation,first_discovered_at,last_seen_at,next_check_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?7)
         ON CONFLICT(account_user_id,channel_id) DO UPDATE SET guild_id=excluded.guild_id,parent_id=excluded.parent_id,kind=excluded.kind,generation=excluded.generation,last_seen_at=excluded.last_seen_at",
        params![user, channel.id, channel.guild_id, channel.parent_id, channel.kind, generation, at],
    )?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::Store;
    use discord_api::account_observation::{AccountObservation, ReadStateObservation};
    use discord_api::types::{Channel, ThreadMember};

    fn channel(id: &str) -> Channel {
        serde_json::from_value(serde_json::json!({"id":id,"type":0,"guild_id":"42"})).unwrap()
    }

    #[test]
    fn the_mentions_inbox_state_round_trips_beside_discovery_without_blocking_anything() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.mentions_inbox_state("1").unwrap(), None);
        let state = serde_json::json!({"newest_id":"9","last_attempt_at":"2026-12-13T00:00:00Z"});
        store
            .save_mentions_inbox_state("1", &state, "2026-12-13T00:00:00Z")
            .unwrap();
        assert_eq!(store.mentions_inbox_state("1").unwrap(), Some(state));
        assert_eq!(store.mentions_inbox_state("2").unwrap(), None);
        assert!(store
            .account_discovery_blocked_operations("1")
            .unwrap()
            .is_empty());
        for refused in [serde_json::json!([1]), serde_json::json!({"blocked":[]})] {
            assert!(matches!(
                store.save_mentions_inbox_state("1", &refused, "2026-12-13T00:00:00Z"),
                Err(StoreError::Data(_))
            ));
        }
    }

    #[test]
    fn malformed_discovery_block_state_fails_closed() {
        let store = Store::open_in_memory().unwrap();
        store
            .save_account_discovery_checkpoint(
                "1",
                "scope",
                &serde_json::json!({"blocked":[false]}),
                "2026-01-01",
            )
            .unwrap();
        assert!(matches!(
            store.account_discovery_blocked_operations("1"),
            Err(StoreError::Data(_))
        ));
    }

    #[test]
    fn discovery_blocks_survive_scope_changes_and_account_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("discovery-blocks.sqlite");
        {
            let store = Store::open(&path).unwrap();
            store
                .save_account_discovery_checkpoint(
                    "1",
                    "scope-a",
                    &serde_json::json!({"blocked":["guild:2","thread:3"]}),
                    "2026-01-01",
                )
                .unwrap();
            store
                .save_account_discovery_checkpoint(
                    "1",
                    "scope-b",
                    &serde_json::json!({"blocked":["guild:2","thread:4"]}),
                    "2026-01-02",
                )
                .unwrap();
            store
                .save_account_discovery_checkpoint(
                    "5",
                    "scope-a",
                    &serde_json::json!({"blocked":["guild:6"]}),
                    "2026-01-01",
                )
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store.account_discovery_blocked_operations("1").unwrap(),
            vec!["guild:2", "thread:3", "thread:4"]
        );
        assert_eq!(
            store.account_discovery_blocked_operations("5").unwrap(),
            vec!["guild:6"]
        );
        assert!(store
            .account_discovery_blocked_operations("7")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn discovery_checkpoint_survives_reopening_and_is_bound_to_scope() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("discovery.sqlite");
        {
            let store = Store::open(&path).unwrap();
            store
                .save_account_discovery_checkpoint(
                    "1",
                    "scope-a",
                    &serde_json::json!({"phase":"channels","pending":["2"]}),
                    "2026-01-01",
                )
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store
                .account_discovery_checkpoint("1", "scope-a")
                .unwrap()
                .unwrap()["pending"],
            serde_json::json!(["2"])
        );
        assert!(store
            .account_discovery_checkpoint("1", "scope-b")
            .unwrap()
            .is_none());
        assert!(store
            .account_discovery_checkpoint("9", "scope-a")
            .unwrap()
            .is_none());
    }

    #[test]
    fn execution_scope_rejects_null_kind_and_conflicting_parent_metadata() {
        let store = Store::open_in_memory().unwrap();
        store.conn.lock().unwrap().execute_batch("DROP TABLE channels; CREATE TABLE channels(id TEXT PRIMARY KEY,guild_id TEXT,name TEXT,kind INTEGER,parent_id TEXT,topic TEXT,last_message_id TEXT); INSERT INTO channels(id,guild_id,kind) VALUES('9','6',NULL);").unwrap();
        assert!(!store.target_execution_scope_known("7", "9").unwrap());
        store
            .begin_account_inventory("7", "g", "2026-01-01")
            .unwrap();
        let mut parent = channel("1");
        parent.guild_id = Some("6".into());
        let mut child = channel("2");
        child.guild_id = Some("6".into());
        child.kind = 11;
        child.parent_id = Some("1".into());
        store.upsert_channel(&child).unwrap();
        store
            .observe_account_targets("7", "g", &[parent, child], "2026-01-01")
            .unwrap();
        let changed = store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE channels SET parent_id='4' WHERE id='2'", [])
            .unwrap();
        assert_eq!(changed, 1);
        assert!(!store.target_execution_scope_known("7", "2").unwrap());
    }

    #[test]
    fn restricted_execution_requires_known_guild_and_complete_thread_ancestry() {
        let store = Store::open_in_memory().unwrap();
        store
            .persist_account_exclusions("7", &["5".into()], &[], "2026-01-01")
            .unwrap();
        assert!(!store.target_execution_scope_known("7", "9").unwrap());
        let mut thread = channel("2");
        thread.kind = 11;
        thread.guild_id = Some("6".into());
        thread.parent_id = Some("1".into());
        store.upsert_channel(&thread).unwrap();
        assert!(!store.target_execution_scope_known("7", "2").unwrap());
        let mut parent = channel("1");
        parent.guild_id = Some("6".into());
        store.upsert_channel(&parent).unwrap();
        assert!(store.target_execution_scope_known("7", "2").unwrap());
        let mut dm = channel("3");
        dm.kind = 1;
        dm.guild_id = None;
        store.upsert_channel(&dm).unwrap();
        assert!(store.target_execution_scope_known("7", "3").unwrap());
        parent.parent_id = Some("2".into());
        store.upsert_channel(&parent).unwrap();
        assert!(!store.target_execution_scope_known("7", "2").unwrap());
    }

    #[test]
    fn withholding_policy_blocks_direct_guild_and_thread_descendant_routes() {
        let store = Store::open_in_memory().unwrap();
        assert!(!store.has_execution_restrictions().unwrap());
        let mut child = channel("2");
        child.parent_id = Some("1".into());
        child.guild_id = Some("5".into());
        store.upsert_channel(&child).unwrap();
        store
            .persist_account_exclusions("7", &[], &["1".into()], "2026-01-01")
            .unwrap();
        assert!(store.has_execution_restrictions().unwrap());
        store
            .begin_account_inventory("7", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("7", "g", &[child.clone()], "2026-01-01")
            .unwrap();
        assert_eq!(
            store
                .account_excluded_target_count("7", None, None)
                .unwrap(),
            1
        );
        assert!(store.target_sync_withheld("7", "1").unwrap());
        assert!(store.target_sync_withheld("7", "2").unwrap());
        assert!(!store.target_sync_withheld("8", "2").unwrap());
        store
            .persist_account_exclusions("8", &["5".into()], &[], "2026-01-01")
            .unwrap();
        assert!(store.target_sync_withheld("8", "2").unwrap());
        assert!(!store.target_sync_withheld("7", "9").unwrap());
    }

    #[test]
    fn account_writes_that_outlived_their_limit_waiting_for_the_writer_never_commit() {
        let store = Store::open_in_memory().unwrap();
        let bounded = store.bounded(crate::sqlite::AccessLimit::until(
            std::time::Instant::now() + std::time::Duration::from_millis(50),
        ));
        let job = AccountJob {
            job_id: "j".into(),
            account_user_id: "1".into(),
            generation: "g".into(),
            status: "running".into(),
            created_at: "2026-01-01".into(),
            updated_at: "2026-01-01".into(),
            cancel_requested: false,
            progress: serde_json::json!({}),
        };
        let results = super::super::access::while_writer_held(
            &store,
            std::time::Duration::from_millis(200),
            || {
                [
                    bounded.persist_account_exclusions(
                        "1",
                        &["2".into()],
                        &["3".into()],
                        "2026-01-01",
                    ),
                    bounded.save_account_job(&job),
                    bounded.begin_account_inventory("1", "g", "2026-01-01"),
                ]
            },
        );
        for result in results {
            assert!(result.unwrap_err().retryable());
        }
        assert_eq!(
            store.account_exclusions("1").unwrap(),
            (Vec::new(), Vec::new())
        );
        assert!(store.account_job("j").unwrap().is_none());
    }

    #[test]
    fn exclusions_persist_and_remain_account_scoped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("excluded.sqlite");
        {
            let store = Store::open(&path).unwrap();
            store
                .persist_account_exclusions("1", &["2".into()], &["3".into()], "2026-01-01")
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store.account_exclusions("1").unwrap(),
            (vec!["2".into()], vec!["3".into()])
        );
        assert_eq!(
            store.account_exclusions("4").unwrap(),
            (Vec::new(), Vec::new())
        );
    }

    #[test]
    fn due_summary_and_schedule_share_ancestor_and_cancel_withholding() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("7", "g", "2026-01-01")
            .unwrap();
        let parent = channel("1");
        let mut child = channel("2");
        child.parent_id = Some("1".into());
        let cancelled = channel("3");
        store
            .observe_account_targets("7", "g", &[parent, child, cancelled], "2026-01-01")
            .unwrap();
        store
            .fail_account_target(
                "7",
                "1",
                "2026-01-02",
                &serde_json::json!({"error_source":"discord","http_status":403,"discord_code":50001,"code":"forbidden"}),
            )
            .unwrap();
        store
            .record_account_gap(&AccountGapOutcome {
                account_user_id: "7",
                channel_id: "3",
                layer: "unknown",
                status: "cancelled",
                reason: "observed_cancel",
                observed_at: "2026-01-02",
                evidence: &serde_json::json!({}),
            })
            .unwrap();
        assert!(store
            .due_account_targets("7", "2026-01-03", DM_ACTIVE_WINDOW, 10)
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .account_target_counts("7", None, None, "2026-01-03")
                .unwrap()
                .due,
            0
        );
    }

    #[test]
    fn unknown_target_approval_gap_is_persisted_without_fabricating_inventory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("unknown-gap.sqlite");
        {
            let store = Store::open(&path).unwrap();
            store
                .record_account_gap(&AccountGapOutcome {
                    account_user_id: "1",
                    channel_id: "2",
                    layer: "orchestration_approval",
                    status: "denied",
                    reason: "caller_reported",
                    observed_at: "2026-01-01T00:00:00Z",
                    evidence: &serde_json::json!({"http_status":null}),
                })
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert!(store.account_targets("1").unwrap().is_empty());
        assert!(store.target_sync_withheld("1", "2").unwrap());
        assert_eq!(
            store.account_gap_counts("1", None, Some("2")).unwrap(),
            (1, 1)
        );
    }

    #[test]
    fn withheld_gap_survives_reopen_and_is_not_cleared_by_success() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gaps.sqlite");
        {
            let store = Store::open(&path).unwrap();
            store
                .begin_account_inventory("me", "g", "2026-01-01")
                .unwrap();
            store
                .observe_account_targets("me", "g", &[channel("1")], "2026-01-01")
                .unwrap();
            store
                .record_account_gap(&AccountGapOutcome {
                    account_user_id: "me",
                    channel_id: "1",
                    layer: "orchestration_approval",
                    status: "denied",
                    reason: "caller_reported_denial",
                    observed_at: "2026-01-02",
                    evidence: &serde_json::json!({"http_status":null,"discord_code":null}),
                })
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        assert!(store
            .due_account_targets("me", "2026-01-03", DM_ACTIVE_WINDOW, 10)
            .unwrap()
            .is_empty());
        assert_eq!(
            store.account_gap_counts("me", None, Some("1")).unwrap(),
            (1, 1)
        );
        let gap = &store
            .account_gap_page("me", None, Some("1"), None, 10)
            .unwrap()[0];
        assert_eq!(gap.layer, "orchestration_approval");
        assert!(gap.evidence["http_status"].is_null());
    }

    #[test]
    fn only_resource_scoped_discord_codes_suspend_a_target() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = ["1", "2", "3", "4", "5", "6"]
            .into_iter()
            .map(channel)
            .collect();
        store
            .observe_account_targets("me", "g", &channels, "2026-01-01")
            .unwrap();
        for (target, error) in [
            (
                "1",
                serde_json::json!({"error_source":"discord","http_status":403,"code":"forbidden","retryable":false}),
            ),
            (
                "2",
                serde_json::json!({"error_source":"discord","http_status":403,"discord_code":40333,"code":"forbidden","retryable":false}),
            ),
            (
                "3",
                serde_json::json!({"error_source":"discord","http_status":401,"discord_code":0,"code":"discord_error","retryable":false}),
            ),
            (
                "4",
                serde_json::json!({"error_source":"discord","http_status":403,"discord_code":50001,"code":"forbidden","retryable":false}),
            ),
            (
                "5",
                serde_json::json!({"error_source":"discord","http_status":403,"discord_code":20002,"code":"bot_only","retryable":false}),
            ),
            (
                "6",
                serde_json::json!({"error_source":"discord","http_status":404,"discord_code":10003,"code":"not_found","retryable":false}),
            ),
        ] {
            store
                .fail_account_target("me", target, "2026-01-02T00:00:00Z", &error)
                .unwrap();
        }
        for (target, suspended) in [
            ("1", false),
            ("2", false),
            ("3", false),
            ("4", true),
            ("5", true),
            ("6", true),
        ] {
            assert_eq!(
                store.target_sync_withheld("me", target).unwrap(),
                suspended,
                "target {target}"
            );
        }
    }

    #[test]
    fn failure_gap_survives_success_with_its_original_checkpoint() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1")], "2026-01-01")
            .unwrap();
        store.fail_account_target("me", "1", "2026-01-02", &serde_json::json!({"error_source":"discord","http_status":403,"discord_code":50001,"code":"forbidden","retryable":false})).unwrap();
        let gaps = store
            .account_gap_page("me", None, Some("1"), None, 10)
            .unwrap();
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0].layer, "discord_api");
        assert!(gaps[0].resolved_at.is_none());
        let checkpoint = TargetCheckpoint {
            backfill_before: None,
            increment_after: None,
            checked_at: "2026-01-03".into(),
            next_check_at: None,
            history_status: "history_access_unknown".into(),
            next_direction: "incremental".into(),
            page_interval: None,
            activity_checked_through: None,
        };
        store
            .save_account_page("me", "1", &[], &checkpoint)
            .unwrap();
        let gaps = store
            .account_gap_page("me", None, Some("1"), None, 10)
            .unwrap();
        assert_eq!(gaps[0].resolved_at.as_deref(), Some("2026-01-03"));
        assert!(gaps[0].last_success_at.is_none());
    }

    #[test]
    fn legacy_body_success_matches_account_body_counts() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1")], "2026-01-01")
            .unwrap();
        store
            .save_body_page("1", &[], None, "2026-01-02", false)
            .unwrap();
        assert_eq!(
            store.sync_status_summary(None, Some("1")).unwrap().synced,
            1
        );
        assert_eq!(
            store
                .account_target_counts("me", None, Some("1"), "2026-01-03")
                .unwrap()
                .synced,
            1
        );
        store
            .fail_account_target(
                "me",
                "1",
                "2026-01-03",
                &serde_json::json!({"error_source":"transport","code":"timeout"}),
            )
            .unwrap();
        assert_eq!(
            store
                .account_gap_page("me", None, Some("1"), None, 10)
                .unwrap()[0]
                .last_success_at
                .as_deref(),
            Some("2026-01-02")
        );
    }

    #[test]
    fn empty_account_page_updates_both_body_summaries_atomically() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1")], "2026-01-01")
            .unwrap();
        store
            .record_account_attempt("me", "1", "2026-01-02")
            .unwrap();
        let checkpoint = TargetCheckpoint {
            backfill_before: None,
            increment_after: None,
            checked_at: "2026-01-02".into(),
            next_check_at: None,
            history_status: "history_access_unknown".into(),
            next_direction: "incremental".into(),
            page_interval: None,
            activity_checked_through: None,
        };
        store
            .save_account_page("me", "1", &[], &checkpoint)
            .unwrap();
        let row = store.channel_sync("1").unwrap().unwrap();
        assert_eq!(row.body_last_success_at.as_deref(), Some("2026-01-02"));
        assert_eq!(row.body_fetch_attempted_at.as_deref(), Some("2026-01-02"));
        assert!(row.last_synced_message_id.is_none());
        assert_eq!(store.sync_status_summary(None, None).unwrap().synced, 1);
        assert_eq!(
            store
                .account_target_counts("me", None, None, "2026-01-03")
                .unwrap()
                .synced,
            1
        );
        let mut missing = checkpoint;
        missing.checked_at = "2026-01-04".into();
        assert!(store.save_account_page("me", "2", &[], &missing).is_err());
        assert!(store.channel_sync("2").unwrap().is_none());
    }

    #[test]
    fn untouched_targets_precede_attempted_targets_and_blocked_targets_stay_blocked() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1"), channel("2")], "2026-01-01")
            .unwrap();
        assert_eq!(
            store.account_targets("me").unwrap()[0]
                .next_check_at
                .as_deref(),
            Some("2026-01-01")
        );
        store
            .record_account_attempt("me", "1", "2026-01-02")
            .unwrap();
        assert_eq!(
            store
                .due_account_targets("me", "2026-01-03", DM_ACTIVE_WINDOW, 1)
                .unwrap()[0]
                .channel_id,
            "2"
        );
        store
            .fail_account_target(
                "me",
                "2",
                "2026-01-03",
                &serde_json::json!({"error_source":"discord","retryable":false,"discord_code":50013,"code":"forbidden"}),
            )
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("2")], "2026-01-04")
            .unwrap();
        assert_eq!(
            store
                .due_account_targets("me", "2026-01-05", DM_ACTIVE_WINDOW, 10)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn repeated_attempts_with_identical_clock_values_still_rotate() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1"), channel("2")], "2026-01-01")
            .unwrap();
        for id in ["1", "2", "1"] {
            store
                .record_account_attempt("me", id, "2026-01-02")
                .unwrap();
        }
        assert_eq!(
            store
                .due_account_targets("me", "2026-01-03", DM_ACTIVE_WINDOW, 1)
                .unwrap()[0]
                .channel_id,
            "2"
        );
    }

    #[test]
    fn non_denial_failures_preserve_lane_and_respect_retry_delay() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1")], "2026-01-01T00:00:00Z")
            .unwrap();
        store.fail_account_target("me","1","2026-01-01T00:00:00Z",&serde_json::json!({"code":"invalid_response","retryable":false,"retry_after_ms":1200000})).unwrap();
        let target = &store.account_targets("me").unwrap()[0];
        assert_eq!(target.history_status, "unfetched");
        assert_eq!(target.next_direction, "backfill");
        assert_eq!(
            target.next_check_at.as_deref(),
            Some("2026-01-01T00:20:00Z")
        );
        assert!(store
            .due_account_targets("me", "2026-01-01T00:19:00Z", DM_ACTIVE_WINDOW, 10)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn proven_request_boundaries_bridge_snowflake_pages() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1")], "2026-01-01")
            .unwrap();
        let mut checkpoint = TargetCheckpoint {
            backfill_before: Some("100000".into()),
            increment_after: Some("100000".into()),
            checked_at: "2026-01-02".into(),
            next_check_at: None,
            history_status: "partial".into(),
            next_direction: "backfill".into(),
            page_interval: None,
            activity_checked_through: None,
        };
        let message = |id: &str| {
            serde_json::from_value(serde_json::json!({"id":id,"channel_id":"1","timestamp":"2026-01-01T00:00:00Z","content":"test"})).unwrap()
        };
        store
            .save_account_page("me", "1", &[message("100000")], &checkpoint)
            .unwrap();
        checkpoint.page_interval = Some(("50000".into(), "99999".into()));
        checkpoint.backfill_before = Some("50000".into());
        store
            .save_account_page("me", "1", &[message("50000")], &checkpoint)
            .unwrap();
        checkpoint.page_interval = Some(("100001".into(), "150000".into()));
        checkpoint.increment_after = Some("150000".into());
        checkpoint.next_direction = "backfill".into();
        store
            .save_account_page("me", "1", &[message("150000")], &checkpoint)
            .unwrap();
        let ranges = store.coverage("1").unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].from_id, "50000");
        assert_eq!(ranges[0].to_id, "150000");
        checkpoint.page_interval = None;
        store
            .save_account_page("me", "1", &[], &checkpoint)
            .unwrap();
        assert_eq!(store.coverage("1").unwrap(), ranges);
    }

    #[test]
    fn aggregate_and_keyset_pages_handle_large_inventory_without_scope_leaks() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let channels: Vec<_> = (1..=13000).map(|id| channel(&id.to_string())).collect();
        store
            .observe_account_targets("me", "g", &channels, "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("other", "g", &[channel("99999")], "2026-01-01")
            .unwrap();
        let counts = store
            .account_target_counts("me", Some("42"), None, "2026-01-02")
            .unwrap();
        assert_eq!(counts.total, 13000);
        assert_eq!(counts.unfetched, 13000);
        assert_eq!(
            store
                .account_target_counts("me", Some("43"), None, "2026-01-02")
                .unwrap()
                .total,
            0
        );
        let mut cursor = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let page = store
                .account_target_page("me", Some("42"), None, cursor.as_deref(), 100)
                .unwrap();
            assert!(page.len() <= 101);
            let has_more = page.len() > 100;
            for target in page.iter().take(100) {
                assert!(seen.insert(target.channel_id.clone()));
                cursor = Some(target.channel_id.clone());
            }
            if !has_more {
                break;
            }
        }
        assert_eq!(seen.len(), 13000);
        assert!(!seen.contains("99999"));
    }

    #[test]
    fn page_storage_failure_rolls_back_messages_and_checkpoint_together() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "g", &[channel("1")], "2026-01-01")
            .unwrap();
        store.conn.lock().unwrap().execute_batch("CREATE TRIGGER fail_coverage BEFORE INSERT ON coverage BEGIN SELECT RAISE(ABORT,'coverage failure'); END;").unwrap();
        let message:Message=serde_json::from_value(serde_json::json!({"id":"10","channel_id":"1","timestamp":"2026-01-01T00:00:00Z","content":"test"})).unwrap();
        let checkpoint = TargetCheckpoint {
            backfill_before: Some("10".into()),
            increment_after: Some("10".into()),
            checked_at: "2026-01-02".into(),
            next_check_at: None,
            history_status: "partial".into(),
            next_direction: "backfill".into(),
            page_interval: None,
            activity_checked_through: None,
        };
        assert!(store
            .save_account_page("me", "1", &[message], &checkpoint)
            .is_err());
        assert!(store.get_message("10").unwrap().is_none());
        assert!(store.account_targets("me").unwrap()[0]
            .backfill_before
            .is_none());
    }

    #[test]
    fn cancellation_and_checkpoints_survive_reopening() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        {
            let store = Store::open(&path).unwrap();
            store
                .begin_account_inventory("me", "g", "2026-01-01")
                .unwrap();
            store
                .observe_account_targets("me", "g", &[channel("1")], "2026-01-01")
                .unwrap();
            store
                .advance_account_target(
                    "me",
                    "1",
                    &TargetCheckpoint {
                        backfill_before: Some("10".into()),
                        increment_after: Some("20".into()),
                        checked_at: "2026-01-02".into(),
                        next_check_at: None,
                        history_status: "partial".into(),
                        next_direction: "incremental".into(),
                        page_interval: None,
                        activity_checked_through: None,
                    },
                )
                .unwrap();
            store
                .save_account_job(&AccountJob {
                    job_id: "j".into(),
                    account_user_id: "me".into(),
                    generation: "g".into(),
                    status: "running".into(),
                    created_at: "2026-01-01".into(),
                    updated_at: "2026-01-01".into(),
                    cancel_requested: false,
                    progress: serde_json::json!({}),
                })
                .unwrap();
            assert!(store.request_account_cancel("j", "2026-01-02").unwrap());
        }
        let store = Store::open(&path).unwrap();
        assert!(store.account_cancel_requested("j").unwrap());
        assert_eq!(
            store.account_targets("me").unwrap()[0].next_direction,
            "incremental"
        );
        assert_eq!(
            store.account_targets("me").unwrap()[0]
                .backfill_before
                .as_deref(),
            Some("10")
        );
    }

    fn listed(id: &str, guild: Option<&str>, kind: i32, last: Option<&str>) -> Channel {
        Channel {
            id: id.into(),
            guild_id: guild.map(Into::into),
            kind,
            last_message_id: last.map(Into::into),
            ..Channel::default()
        }
    }

    fn cached(
        store: &Store,
        id: &str,
        channel: &str,
        guild: Option<&str>,
        extra: serde_json::Value,
    ) {
        let mut value = serde_json::json!({
            "id": id, "channel_id": channel, "guild_id": guild,
            "author": {"id": "8"}, "content": "x", "timestamp": "2026-11-01T00:00:00Z"
        });
        for (key, field) in extra.as_object().unwrap() {
            value[key] = field.clone();
        }
        store
            .insert_message(&serde_json::from_value(value).unwrap())
            .unwrap();
    }

    fn select(store: &Store, query: SyncTargetQuery<'_>) -> SyncTargets {
        store.scoped_sync_targets(&query).unwrap()
    }

    #[test]
    fn inbox_candidate_targets_skip_unrelated_old_and_excluded_channels() {
        let store = Store::open_in_memory().unwrap();
        for channel in [
            listed("100", Some("1"), 0, None),
            listed("101", Some("1"), 0, None),
            listed("102", None, 1, None),
            listed("103", Some("1"), 0, None),
            listed("104", Some("1"), 0, None),
            listed("105", Some("9"), 0, None),
        ] {
            store.upsert_channel(&channel).unwrap();
        }
        cached(
            &store,
            "5001",
            "100",
            Some("1"),
            serde_json::json!({"mentions":[{"id":"7"}]}),
        );
        cached(
            &store,
            "5002",
            "101",
            Some("1"),
            serde_json::json!({"mentions":[{"id":"6"}]}),
        );
        cached(&store, "5003", "102", None, serde_json::json!({}));
        cached(
            &store,
            "4000",
            "103",
            Some("1"),
            serde_json::json!({"author":{"id":"7"}}),
        );
        cached(
            &store,
            "5004",
            "103",
            Some("1"),
            serde_json::json!({"type":19,"message_reference":{"message_id":"4000","channel_id":"103"}}),
        );
        cached(
            &store,
            "500",
            "104",
            Some("1"),
            serde_json::json!({"mentions":[{"id":"7"}]}),
        );
        cached(
            &store,
            "5005",
            "105",
            Some("9"),
            serde_json::json!({"mention_everyone":true}),
        );
        cached(
            &store,
            "5006",
            "106",
            Some("1"),
            serde_json::json!({"message_reference":{"type":1,"message_id":"4000","channel_id":"103"}}),
        );
        cached(&store, "5007", "107", Some("1"), serde_json::json!({}));
        store.conn.lock().unwrap().execute("UPDATE messages SET message_json=json_set(message_json,'$.mentions',json_array('legacy')) WHERE id='5007'",[]).unwrap();
        store
            .persist_account_exclusions("7", &["9".into()], &[], "2026-01-01")
            .unwrap();
        let query = |replies_only| SyncTargetQuery {
            account_user_id: Some("7"),
            guild_id: None,
            selection: SyncTargetSelection::InboxCandidates {
                since_message_id: "1000",
                replies_only,
            },
            limit: 10,
        };
        let mentions = select(&store, query(false));
        assert_eq!(mentions.channel_ids, vec!["103", "102", "100"]);
        assert!(!mentions.truncated);
        assert_eq!(select(&store, query(true)).channel_ids, vec!["103"]);
    }

    #[test]
    fn scoped_targets_truncate_in_sql_and_apply_persisted_exclusions() {
        let store = Store::open_in_memory().unwrap();
        for channel in [
            listed("1", Some("5"), 0, Some("10")),
            listed("2", Some("5"), 0, Some("30")),
            listed("3", Some("5"), 0, Some("20")),
            listed("4", Some("6"), 0, Some("40")),
        ] {
            store.upsert_channel(&channel).unwrap();
        }
        cached(&store, "50", "8", Some("5"), serde_json::json!({}));
        store
            .persist_account_exclusions("7", &["6".into()], &["2".into()], "2026-01-01")
            .unwrap();
        let cached_page = select(
            &store,
            SyncTargetQuery {
                account_user_id: Some("7"),
                guild_id: None,
                selection: SyncTargetSelection::Cached,
                limit: 2,
            },
        );
        assert_eq!(cached_page.channel_ids, vec!["8", "3"]);
        assert!(cached_page.truncated);
        let changed = select(
            &store,
            SyncTargetQuery {
                account_user_id: Some("7"),
                guild_id: Some("5"),
                selection: SyncTargetSelection::Changed,
                limit: 2,
            },
        );
        assert_eq!(changed.channel_ids, vec!["3", "1"]);
        assert!(!changed.truncated);
        let unrestricted = select(
            &store,
            SyncTargetQuery {
                account_user_id: None,
                guild_id: None,
                selection: SyncTargetSelection::Changed,
                limit: 10,
            },
        );
        assert_eq!(unrestricted.channel_ids, vec!["4", "2", "3", "1"]);
    }

    #[test]
    fn explicit_targets_are_filtered_individually_by_guild_and_exclusion() {
        let store = Store::open_in_memory().unwrap();
        store
            .upsert_channel(&listed("1", Some("5"), 0, None))
            .unwrap();
        store
            .upsert_channel(&listed("2", Some("5"), 0, None))
            .unwrap();
        cached(&store, "50", "3", Some("5"), serde_json::json!({}));
        store
            .persist_account_exclusions("7", &[], &["2".into()], "2026-01-01")
            .unwrap();
        let ids: Vec<String> = ["3", "1", "2", "1", "999"].map(String::from).to_vec();
        let explicit = |guild_id, limit| SyncTargetQuery {
            account_user_id: Some("7"),
            guild_id,
            selection: SyncTargetSelection::Explicit(&ids),
            limit,
        };
        assert_eq!(
            select(&store, explicit(Some("5"), 10)).channel_ids,
            vec!["1", "3"]
        );
        let unscoped = select(&store, explicit(None, 2));
        assert_eq!(unscoped.channel_ids, vec!["1", "3"]);
        assert!(unscoped.truncated);
    }

    /// Mark `channel` read through `message`.
    fn hold_through(store: &Store, channel: &str, message: &str) {
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE account_targets SET increment_after=?2 WHERE channel_id=?1",
                params![channel, message],
            )
            .unwrap();
    }

    #[test]
    fn due_targets_prefer_direct_messages_then_recent_activity() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let targets = [
            listed("1", Some("42"), 0, None),
            listed("2", Some("42"), 0, Some("50")),
            listed("3", Some("42"), 0, Some("90")),
            listed("4", None, 1, Some("10")),
            listed("5", Some("42"), 0, None),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01")
            .unwrap();
        store
            .record_account_attempt("me", "1", "2026-01-02")
            .unwrap();
        let due: Vec<_> = store
            .due_account_targets("me", "2026-01-03", ANY_TIME, 10)
            .unwrap()
            .into_iter()
            .map(|target| target.channel_id)
            .collect();
        // One attempt recorded: this round leads with the fair lane.
        assert_eq!(due, vec!["2", "4", "3", "5", "1"]);
        store
            .record_account_attempt("me", "4", "2026-01-03T00:00:00Z")
            .unwrap();
        let rotated = store
            .due_account_targets("me", "2026-01-03T00:05:00Z", ANY_TIME, 10)
            .unwrap();
        assert_eq!(rotated.last().unwrap().channel_id, "4");
        assert_eq!(rotated[0].channel_id, "3");
    }

    #[test]
    fn single_target_rounds_alternate_priority_and_fair_lanes_without_starvation() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        let targets = [
            listed("10", None, 1, Some("900")),
            listed("20", Some("42"), 0, Some("800")),
            listed("30", Some("42"), 0, Some("5")),
            listed("40", Some("42"), 0, None),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01T00:00:00Z")
            .unwrap();
        // Rounds 20 minutes apart: every target is due and none counts as recently attempted.
        let mut picked = Vec::new();
        for round in 0..6 {
            let at = format!(
                "2026-01-01T{:02}:{:02}:00Z",
                round * 20 / 60 + 1,
                round * 20 % 60
            );
            let due = store.due_account_targets("me", &at, ANY_TIME, 1).unwrap();
            let channel = due[0].channel_id.clone();
            store.record_account_attempt("me", &channel, &at).unwrap();
            picked.push(channel);
        }
        assert_eq!(picked, vec!["10", "20", "10", "30", "10", "40"]);
    }

    /// Wide enough that every direct message with a held message counts as active.
    const ANY_TIME: std::time::Duration = std::time::Duration::from_secs(20 * 365 * 24 * 60 * 60);

    /// The priority lane at `at`: channel ids with their known activity.
    fn priority_lane(
        store: &Store,
        at: &str,
        dm_active_window: std::time::Duration,
    ) -> Vec<(String, Option<String>)> {
        let (_, ranked) = store
            .ranked_due_account_targets("me", at, dm_active_window)
            .unwrap();
        priority_order(&ranked)
            .into_iter()
            .map(|index| {
                let target = &ranked[index].target;
                (target.channel_id.clone(), target.known_activity_id.clone())
            })
            .collect()
    }

    fn priority_ids(store: &Store, at: &str, dm_active_window: std::time::Duration) -> Vec<String> {
        priority_lane(store, at, dm_active_window)
            .into_iter()
            .map(|(id, _)| id)
            .collect()
    }

    #[test]
    fn priority_lane_alternates_dms_with_unseen_activity_of_channels_already_read() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        let targets = [
            listed("10", None, 1, Some("900")),
            listed("11", None, 1, Some("950")),
            listed("20", Some("42"), 0, Some("800")),
            listed("30", Some("42"), 0, Some("500")),
            listed("40", Some("42"), 0, Some("300")),
            listed("50", Some("42"), 0, Some("700")),
            listed("60", Some("42"), 0, None),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01T00:00:00Z")
            .unwrap();
        {
            let conn = store.conn.lock().unwrap();
            // Held: the DM 10 and 20 up to their newest activity, the DM 11 and 30
            // only up to 100, and 50 through another sync path. 40 was never read.
            for (channel, held) in [("10", "900"), ("11", "100"), ("20", "800"), ("30", "100")] {
                conn.execute(
                    "UPDATE account_targets SET increment_after=?2 WHERE channel_id=?1",
                    params![channel, held],
                )
                .unwrap();
            }
            conn.execute("INSERT INTO channel_sync(channel_id,last_synced_message_id) VALUES('50','700') ON CONFLICT(channel_id) DO UPDATE SET last_synced_message_id='700'", []).unwrap();
        }
        let lane = priority_lane(&store, "2026-01-02T00:00:00Z", ANY_TIME);
        let expected = [
            ("11", Some("950")),
            ("30", Some("500")),
            ("10", Some("900")),
            ("20", Some("800")),
            ("50", Some("700")),
            ("40", Some("300")),
            ("60", None),
        ];
        assert_eq!(
            lane,
            expected
                .map(|(id, known)| (id.to_owned(), known.map(str::to_owned)))
                .to_vec()
        );
    }

    #[test]
    fn never_read_targets_with_session_event_activity_are_unseen() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        let backlog = [
            listed("40", Some("42"), 0, Some("900")),
            listed("41", Some("42"), 0, Some("800")),
        ];
        for channel in &backlog {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &backlog, "2026-01-01T00:00:00Z")
            .unwrap();
        let thread = Channel {
            parent_id: Some("41".into()),
            ..listed("70", Some("42"), 11, None)
        };
        store
            .observe_session_channels("me", &[thread], "2026-01-01T00:00:00Z")
            .unwrap();
        let lane = |store: &Store| -> Vec<String> {
            priority_lane(store, "2026-01-02T00:00:00Z", ANY_TIME)
                .into_iter()
                .map(|(id, _)| id)
                .collect()
        };
        assert_eq!(
            lane(&store),
            ["40", "41", "70"],
            "READY activity alone is not unseen"
        );
        store
            .raise_channel_activity("me", &[("70".into(), "500".into())], "2026-01-01T00:01:00Z")
            .unwrap();
        assert_eq!(lane(&store), ["70", "40", "41"]);
        store
            .raise_channel_activity(
                "other",
                &[("41".into(), "990".into())],
                "2026-01-01T00:01:00Z",
            )
            .unwrap();
        assert_eq!(
            lane(&store)[0],
            "70",
            "another account's events do not count"
        );
    }

    #[test]
    fn dms_without_unseen_activity_take_turns_in_the_priority_lane() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        // All held through their known activity, so none looks unseen; without
        // a Gateway their known activity does not change between inventories.
        let targets = [
            listed("10", None, 1, Some("900")),
            listed("20", None, 1, Some("800")),
            listed("30", None, 1, Some("700")),
            listed("40", None, 1, Some("600")),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01T00:00:00Z")
            .unwrap();
        {
            let conn = store.conn.lock().unwrap();
            for (channel, held) in [("10", "900"), ("20", "800"), ("30", "700"), ("40", "500")] {
                conn.execute(
                    "UPDATE account_targets SET increment_after=?2 WHERE channel_id=?1",
                    params![channel, held],
                )
                .unwrap();
            }
        }
        for channel in ["20", "10"] {
            store
                .record_account_attempt("me", channel, "2026-01-01T00:00:00Z")
                .unwrap();
        }
        // The unseen DM, then the rest by turn: never attempted, then oldest attempt.
        assert_eq!(
            priority_ids(&store, "2026-01-02T00:00:00Z", ANY_TIME),
            ["40", "30", "20", "10"]
        );
    }

    const DM_ACTIVE_WINDOW: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);

    /// A message id created `minutes` before `at`.
    fn id_before(at: &str, minutes: i64) -> String {
        let at =
            chrono::DateTime::parse_from_rfc3339(at).unwrap() - chrono::Duration::minutes(minutes);
        ((at.timestamp_millis() - 1_420_070_400_000) as u64)
            .checked_shl(22)
            .unwrap()
            .to_string()
    }

    #[test]
    fn active_dms_share_the_priority_lane_with_unseen_activity_and_quiet_dms_wait_for_the_fair_lane(
    ) {
        const DAY: i64 = 24 * 60;
        let store = Store::open_in_memory().unwrap();
        let start = "2026-03-01T00:00:00Z";
        store.begin_account_inventory("me", "g", start).unwrap();
        // Production's shape: 151 DM channels, 19 active within the week and
        // 132 quiet, one of which has a message beyond what is held.
        let mut channels = Vec::new();
        let mut held = Vec::new();
        for n in 0..132_i64 {
            let id = format!("1{n:03}");
            let last = id_before(start, (30 + n) * DAY);
            let known = if n == 0 {
                id_before(start, 60)
            } else {
                last.clone()
            };
            channels.push(listed(
                &id,
                None,
                if n % 4 == 0 { 3 } else { 1 },
                Some(&known),
            ));
            held.push((id, last));
        }
        for n in 0..19_i64 {
            let id = format!("2{n:03}");
            let last = id_before(start, (1 + n) * 6 * 60);
            channels.push(listed(&id, None, 1, Some(&last)));
            held.push((id, last));
        }
        for n in 0..4_i64 {
            let id = format!("9{n:03}");
            channels.push(listed(&id, Some("42"), 0, Some(&id_before(start, 60 + n))));
            held.push((id, id_before(start, 10 * DAY)));
        }
        for n in 0..20_i64 {
            let id = format!("5{n:03}");
            let last = id_before(start, (2 + n) * DAY);
            channels.push(listed(&id, Some("42"), 0, Some(&last)));
            held.push((id, last));
        }
        for channel in &channels {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &channels, start)
            .unwrap();
        let hold = |store: &Store, channel: &str, through: &str| {
            store
                .conn
                .lock()
                .unwrap()
                .execute(
                    "UPDATE account_targets SET increment_after=?2 WHERE channel_id=?1",
                    params![channel, through],
                )
                .unwrap();
        };
        for (channel, through) in &held {
            hold(&store, channel, through);
        }

        let quiet = |id: &str| id.starts_with('1') && id != "1000";
        let is_dm = |id: &str| id.starts_with('1') || id.starts_with('2');
        // Ten targets a round, every half hour; each read reaches the newest message.
        let mut rounds = Vec::new();
        for round in 0..6_i64 {
            let at = (chrono::DateTime::parse_from_rfc3339(start).unwrap()
                + chrono::Duration::minutes(30 * round))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let mut schedule = store
                .due_account_schedule("me", &at, DM_ACTIVE_WINDOW, |_| true)
                .unwrap();
            let mut draws = Vec::new();
            for _ in 0..10 {
                let target = schedule.next_in_turn().unwrap();
                let from_priority = schedule.priority_turn;
                store
                    .record_account_attempt("me", &target.channel_id, &at)
                    .unwrap();
                schedule.pass_turn();
                let known = store.cached_channel(&target.channel_id).unwrap().unwrap();
                hold(
                    &store,
                    &target.channel_id,
                    known.last_message_id.as_deref().unwrap(),
                );
                draws.push((from_priority, target.channel_id));
            }
            rounds.push(draws);
        }
        let priority = |round: &[(bool, String)]| -> Vec<String> {
            round
                .iter()
                .filter(|(from_priority, _)| *from_priority)
                .map(|(_, id)| id.clone())
                .collect()
        };

        // The unseen DM leads; unseen guild activity takes every other priority turn.
        assert_eq!(
            priority(&rounds[0]),
            ["1000", "9000", "2000", "9001", "2001"]
        );
        assert_eq!(
            priority(&rounds[1]),
            ["2002", "9002", "2003", "9003", "2004"]
        );
        // Without unseen activity elsewhere, active DMs use the free turns.
        assert!(
            priority(&rounds[2]).iter().all(|id| is_dm(id)),
            "{rounds:?}"
        );

        // Active DMs take turns: all 20 before any comes again.
        let dm_turns: Vec<String> = rounds
            .iter()
            .flat_map(|round| priority(round))
            .filter(|id| is_dm(id))
            .collect();
        let first_pass: std::collections::HashSet<_> = dm_turns[..20].iter().collect();
        assert_eq!(first_pass.len(), 20, "{dm_turns:?}");
        assert!(first_pass.iter().all(|id| !quiet(id)), "{dm_turns:?}");
        assert_eq!(dm_turns[20], dm_turns[0], "{dm_turns:?}");

        // Quiet DMs are read, but only on the fair lane's turns.
        let quiet_draws: Vec<_> = rounds
            .iter()
            .flatten()
            .filter(|(_, id)| quiet(id))
            .collect();
        assert_eq!(quiet_draws.len(), 30, "{rounds:?}");
        assert!(quiet_draws.iter().all(|(from_priority, _)| !from_priority));
    }

    #[test]
    fn a_thread_found_in_a_starter_message_waits_behind_unseen_activity() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        let targets = [
            listed("100", Some("42"), 0, Some("600")),
            listed("200", Some("42"), 0, Some("995")),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01T00:00:00Z")
            .unwrap();
        let read = |increment_after: &str| TargetCheckpoint {
            backfill_before: Some("1".into()),
            increment_after: Some(increment_after.into()),
            checked_at: "2026-01-01T00:00:00Z".into(),
            next_check_at: None,
            history_status: "partial".into(),
            next_direction: "incremental".into(),
            page_interval: None,
            activity_checked_through: None,
        };
        store
            .save_account_page("me", "200", &[], &read("995"))
            .unwrap();
        // 100 is read up to its starter message; its known activity is newer.
        let starter: Message = serde_json::from_value(serde_json::json!({
            "id": "550", "channel_id": "100",
            "author": {"id": "7", "username": "alice"},
            "content": "starts a thread", "timestamp": "2026-01-01T00:00:00.000000+00:00",
            "thread": {"id": "700", "type": 11, "parent_id": "100", "last_message_id": "990",
                "thread_metadata": {"archived": true}},
        }))
        .unwrap();
        store
            .save_account_page("me", "100", &[starter], &read("550"))
            .unwrap();
        assert_eq!(
            priority_ids(&store, "2026-01-02T00:00:00Z", DM_ACTIVE_WINDOW),
            ["100", "200", "700"]
        );
    }

    #[test]
    fn a_page_that_reached_the_newest_message_settles_activity_it_could_not_find() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        // 30 knows activity at 900, but the message is gone: Discord's last
        // message id may point at a deleted message.
        let targets = [
            listed("20", Some("42"), 0, Some("600")),
            listed("30", Some("42"), 0, Some("900")),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01T00:00:00Z")
            .unwrap();
        let checked = |increment_after: &str, through: Option<&str>| TargetCheckpoint {
            backfill_before: Some("1".into()),
            increment_after: Some(increment_after.into()),
            checked_at: "2026-01-01T00:00:00Z".into(),
            next_check_at: None,
            history_status: "partial".into(),
            next_direction: "incremental".into(),
            page_interval: None,
            activity_checked_through: through.map(Into::into),
        };
        let order = |store: &Store| priority_ids(store, "2026-01-02T00:00:00Z", DM_ACTIVE_WINDOW);
        store
            .save_account_page("me", "20", &[], &checked("500", None))
            .unwrap();
        store
            .save_account_page("me", "30", &[], &checked("500", None))
            .unwrap();
        assert_eq!(
            order(&store),
            vec!["30", "20"],
            "both look unseen; 30 is newer"
        );

        store
            .save_account_page("me", "30", &[], &checked("500", Some("900")))
            .unwrap();
        assert_eq!(order(&store), vec!["20", "30"], "30 no longer looks unseen");
        let retained = store
            .account_discovery_checkpoint("me", "activity-checked-v1")
            .unwrap()
            .unwrap();
        assert_eq!(retained["checked"]["30"], "900");

        store
            .upsert_channel(&listed("30", Some("42"), 0, Some("950")))
            .unwrap();
        assert_eq!(
            order(&store),
            vec!["30", "20"],
            "newer activity is unseen again"
        );

        store
            .save_account_page("me", "30", &[], &checked("950", None))
            .unwrap();
        let retained = store
            .account_discovery_checkpoint("me", "activity-checked-v1")
            .unwrap()
            .unwrap();
        assert!(
            retained["checked"].get("30").is_none(),
            "the held cursor passed the entry: {retained}"
        );
        assert!(store
            .account_discovery_blocked_operations("me")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn a_corrupt_activity_check_map_is_rebuilt_instead_of_stopping_the_round() {
        for corrupt in ["not json", r#"{"checked":5}"#, "[]", r#"{"checked":[1,2]}"#] {
            let store = Store::open_in_memory().unwrap();
            store
                .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
                .unwrap();
            let targets = [
                listed("20", Some("42"), 0, Some("600")),
                listed("30", Some("42"), 0, Some("900")),
            ];
            for channel in &targets {
                store.upsert_channel(channel).unwrap();
            }
            store
                .observe_account_targets("me", "g", &targets, "2026-01-01T00:00:00Z")
                .unwrap();
            hold_through(&store, "20", "500");
            hold_through(&store, "30", "500");
            store
                .conn
                .lock()
                .unwrap()
                .execute(
                    "INSERT INTO account_discovery_checkpoints(account_user_id,scope_key,state_json,updated_at) VALUES('me','activity-checked-v1',?1,'2026-01-01T00:00:00Z')",
                    params![corrupt],
                )
                .unwrap();
            let order =
                |store: &Store| priority_ids(store, "2026-01-02T00:00:00Z", DM_ACTIVE_WINDOW);
            assert_eq!(order(&store), ["30", "20"], "{corrupt}: both look unseen");

            let checked = TargetCheckpoint {
                backfill_before: Some("1".into()),
                increment_after: Some("500".into()),
                checked_at: "2026-01-01T00:00:00Z".into(),
                next_check_at: None,
                history_status: "partial".into(),
                next_direction: "incremental".into(),
                page_interval: None,
                activity_checked_through: Some("900".into()),
            };
            store.save_account_page("me", "30", &[], &checked).unwrap();
            let retained = store
                .account_discovery_checkpoint("me", "activity-checked-v1")
                .unwrap()
                .unwrap();
            assert_eq!(
                retained,
                serde_json::json!({"checked": {"30": "900"}}),
                "{corrupt}"
            );
            assert_eq!(order(&store), ["20", "30"], "{corrupt}");
            assert!(store
                .account_discovery_blocked_operations("me")
                .unwrap()
                .is_empty());
        }
    }

    #[test]
    fn lanes_alternate_after_the_caller_filter_is_applied() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let targets = [
            listed("10", None, 1, Some("900")),
            listed("20", Some("42"), 0, Some("800")),
            listed("30", Some("41"), 0, Some("5")),
            listed("40", Some("41"), 0, None),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01")
            .unwrap();
        store
            .record_account_attempt("me", "30", "2026-01-01")
            .unwrap();
        let in_guild = |target: &AccountTarget| target.guild_id.as_deref() == Some("41");
        let due: Vec<_> = store
            .due_account_schedule("me", "2026-01-03", DM_ACTIVE_WINDOW, in_guild)
            .unwrap()
            .map(|target| target.channel_id)
            .collect();
        assert_eq!(due, vec!["40", "30"]);
        let mut none = store
            .due_account_schedule("me", "2026-01-03", DM_ACTIVE_WINDOW, |_| false)
            .unwrap();
        assert!(none.is_empty());
        assert!(none.next().is_none());
    }

    #[test]
    fn a_dm_never_read_takes_priority_turns_only_with_recent_known_activity() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        store.begin_account_inventory("me", "g", at).unwrap();
        let targets = [
            listed("10", None, 1, Some(&id_before(at, 60))),
            listed("20", None, 3, Some(&id_before(at, 30 * 24 * 60))),
            listed("30", None, 1, None),
            listed("40", Some("42"), 0, Some(&id_before(at, 30 * 24 * 60))),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, at)
            .unwrap();
        assert_eq!(priority_ids(&store, at, DM_ACTIVE_WINDOW), ["10", "40"]);
    }

    #[test]
    fn once_the_priority_lane_runs_out_its_turns_draw_from_the_fair_lane() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        store.begin_account_inventory("me", "g", at).unwrap();
        let quiet = id_before(at, 30 * 24 * 60);
        let targets = [
            listed("10", None, 1, Some(&quiet)),
            listed("20", None, 3, Some(&quiet)),
            listed("30", Some("42"), 0, Some(&quiet)),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, at)
            .unwrap();
        for channel in ["10", "20", "30"] {
            hold_through(&store, channel, &quiet);
        }
        assert_eq!(priority_ids(&store, at, DM_ACTIVE_WINDOW), ["30"]);
        let drawn: Vec<_> = store
            .due_account_schedule("me", at, DM_ACTIVE_WINDOW, |_| true)
            .unwrap()
            .map(|target| target.channel_id)
            .collect();
        // Priority, fair, then the exhausted priority lane's turn from the fair lane.
        assert_eq!(drawn, ["30", "10", "20"]);
    }

    #[test]
    fn rejected_candidate_is_replaced_from_the_same_lane() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "g", "2026-01-01")
            .unwrap();
        let targets = [
            listed("10", None, 1, Some("900")),
            listed("20", Some("42"), 0, Some("800")),
            listed("30", Some("42"), 0, Some("5")),
            listed("40", Some("42"), 0, None),
        ];
        for channel in &targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", &targets, "2026-01-01")
            .unwrap();
        store
            .record_account_attempt("me", "20", "2026-01-01")
            .unwrap();
        // Odd attempt count: the fair lane leads with the untouched 10, 30, 40.
        let mut schedule = store
            .due_account_schedule("me", "2026-01-03", DM_ACTIVE_WINDOW, |_| true)
            .unwrap();
        assert_eq!(schedule.len(), 4);
        assert_eq!(schedule.next_in_turn().unwrap().channel_id, "10");
        assert_eq!(schedule.next_in_turn().unwrap().channel_id, "30");
        schedule.pass_turn();
        assert_eq!(schedule.next_in_turn().unwrap().channel_id, "20");
        schedule.pass_turn();
        assert_eq!(schedule.next_in_turn().unwrap().channel_id, "40");
        assert!(schedule.next_in_turn().is_none());
    }

    /// The fair lane at `at`, in order.
    fn fair_ids(store: &Store, at: &str) -> Vec<String> {
        let schedule = store
            .due_account_schedule("me", at, ANY_TIME, |_| true)
            .unwrap();
        schedule
            .fair
            .clone()
            .map(|index| schedule.slots[index].as_ref().unwrap().channel_id.clone())
            .collect()
    }

    fn thread(id: &str, kind: i32, parent: &str) -> Channel {
        Channel {
            parent_id: Some(parent.into()),
            ..listed(id, Some("42"), kind, Some("900"))
        }
    }

    fn enroll(store: &Store, at: &str, targets: &[Channel]) {
        store.begin_account_inventory("me", "g", at).unwrap();
        for channel in targets {
            store.upsert_channel(channel).unwrap();
        }
        store
            .observe_account_targets("me", "g", targets, at)
            .unwrap();
    }

    #[test]
    fn never_read_public_threads_nobody_follows_are_left_out_of_the_fair_lane() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("500")),
                listed("11", Some("42"), 2, None),
                listed("12", Some("42"), 5, None),
                listed("13", Some("42"), 13, None),
                listed("14", None, 1, None),
                listed("15", None, 3, None),
                thread("20", 11, "10"),
                thread("21", 10, "12"),
                thread("22", 12, "10"),
            ],
        );
        // Text, voice, announcement, stage, DM, group DM and the private thread.
        assert_eq!(
            fair_ids(&store, at),
            ["10", "11", "12", "13", "14", "15", "22"]
        );
        // Out of the fair lane, not out of the ledger or the round's candidates.
        assert_eq!(store.account_targets("me").unwrap().len(), 9);
        let schedule = store
            .due_account_schedule("me", at, ANY_TIME, |_| true)
            .unwrap();
        assert_eq!(schedule.len(), 9);
        assert_eq!(schedule.outside_fair_lane(), 2);
    }

    #[test]
    fn a_rounds_attempt_keeps_a_thread_in_the_fair_lane_and_a_saved_page_alone_does_not() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("500")),
                thread("20", 11, "10"),
                Channel {
                    last_message_id: Some("600".into()),
                    ..thread("21", 11, "10")
                },
                thread("22", 10, "10"),
                thread("23", 11, "10"),
            ],
        );
        // 20 by an account round; 21 and 22 on request (`read_thread`,
        // `start_sync`), which save a page, empty or not. A bulk crawl saves
        // pages too, so a saved page says nothing about following.
        store
            .record_account_attempt("me", "20", "2026-02-01T00:00:00Z")
            .unwrap();
        let message: Message = serde_json::from_value(serde_json::json!({
            "id": "600", "channel_id": "21", "author": {"id": "8"},
            "content": "x", "timestamp": "2026-02-01T00:00:00Z"
        }))
        .unwrap();
        store
            .save_body_page("21", &[message], None, "2026-02-01T00:00:00Z", false)
            .unwrap();
        store
            .save_body_page("22", &[], None, "2026-02-01T00:00:00Z", false)
            .unwrap();
        assert_eq!(fair_ids(&store, at), ["10", "20"]);
        // A mention brings one read on request back through the priority lane.
        assert_ne!(priority_ids(&store, at, DM_ACTIVE_WINDOW)[0], "21");
        store
            .raise_channel_activity("me", &[("21".into(), "950".into())], at)
            .unwrap();
        assert_eq!(priority_ids(&store, at, DM_ACTIVE_WINDOW)[0], "21");
        assert_eq!(fair_ids(&store, at), ["10", "20"]);
    }

    fn read_state(id: &str, at: &str) -> ReadStateObservation {
        ReadStateObservation {
            channel_id: id.into(),
            last_read_message_id: Some("1".into()),
            discord_mention_count: Some(0),
            observed_at: at.into(),
            version: None,
            availability: "available".into(),
            reason: None,
        }
    }

    fn ready(user: &str, at: &str, read: &[&str], channels: Vec<Channel>) -> AccountObservation {
        AccountObservation {
            account_user_id: user.into(),
            observed_at: at.into(),
            version: None,
            partial: false,
            read_states: read.iter().map(|id| read_state(id, at)).collect(),
            channels,
            inventory_complete: false,
            inventory_errors: Vec::new(),
        }
    }

    #[test]
    fn threads_the_gateway_shows_the_account_follows_stay_in_the_fair_lane() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("500")),
                thread("20", 11, "10"),
                thread("21", 11, "10"),
                thread("22", 10, "10"),
                thread("23", 11, "10"),
                thread("24", 11, "10"),
                thread("25", 11, "10"),
                thread("26", 11, "10"),
                thread("27", 11, "10"),
            ],
        );
        let joined = Channel {
            member: Some(ThreadMember {
                user_id: Some("me".into()),
                join_timestamp: Some("2026-01-01T00:00:00Z".into()),
                ..ThreadMember::default()
            }),
            ..thread("22", 10, "10")
        };
        // 20: a READY read state. 22: READY lists it with the account's own
        // thread member; 23 only as a thread READY lists. 26: a READY read
        // state without an ack position, as a mention alone leaves one.
        let mut observation = ready(
            "me",
            "2026-02-01T00:00:00Z",
            &["20", "26"],
            vec![joined, thread("23", 11, "10")],
        );
        observation.read_states[1].last_read_message_id = None;
        store.save_account_observation(&observation).unwrap();
        // 21: a read state saved since READY, beside it; 27 without an ack position.
        let unacked = ReadStateObservation {
            last_read_message_id: None,
            ..read_state("27", "2026-02-02T00:00:00Z")
        };
        store
            .save_read_state_rows(
                "me",
                &[read_state("21", "2026-02-02T00:00:00Z"), unacked],
                "2026-02-02T00:00:00Z",
            )
            .unwrap();
        // 24: another account's read state.
        store
            .save_account_observation(&ready("other", "2026-02-01T00:00:00Z", &["24"], vec![]))
            .unwrap();
        assert_eq!(fair_ids(&store, at), ["10", "20", "21", "22"]);
    }

    #[test]
    fn an_unreadable_observation_shows_nothing_followed_and_stops_nothing() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("500")),
                thread("20", 11, "10"),
            ],
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO account_observations(account_user_id,observed_at,observation_json) VALUES('me',?1,'not json')",
                [at],
            )
            .unwrap();
        assert_eq!(fair_ids(&store, at), ["10"]);
    }

    #[test]
    fn a_thread_found_in_a_starter_message_stays_out_of_the_fair_lane() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(&store, at, &[listed("100", Some("42"), 0, Some("600"))]);
        let starter: Message = serde_json::from_value(serde_json::json!({
            "id": "550", "channel_id": "100",
            "author": {"id": "7", "username": "alice"},
            "content": "starts a thread", "timestamp": "2026-01-01T00:00:00.000000+00:00",
            "thread": {"id": "700", "type": 11, "parent_id": "100", "last_message_id": "990"},
        }))
        .unwrap();
        store
            .save_account_page(
                "me",
                "100",
                &[starter],
                &TargetCheckpoint {
                    backfill_before: Some("550".into()),
                    increment_after: Some("600".into()),
                    checked_at: "2026-02-01T00:00:00Z".into(),
                    next_check_at: None,
                    history_status: "partial".into(),
                    next_direction: "incremental".into(),
                    page_interval: None,
                    activity_checked_through: None,
                },
            )
            .unwrap();
        assert!(store
            .account_targets("me")
            .unwrap()
            .iter()
            .any(|target| target.channel_id == "700"));
        assert!(store.get_message("550").unwrap().is_some());
        assert_eq!(fair_ids(&store, at), ["100"]);
        // Without unseen activity, it follows every other target of the priority lane.
        assert_eq!(priority_ids(&store, at, DM_ACTIVE_WINDOW), ["100", "700"]);
    }

    #[test]
    fn an_unfollowed_thread_with_unseen_activity_is_drawn_in_the_next_round_at_either_parity() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        let mut targets = vec![thread("20", 11, "10")];
        targets.extend((30..40).map(|id| listed(&id.to_string(), Some("42"), 0, Some("990"))));
        enroll(&store, at, &targets);
        // The mentions inbox poll raised it.
        store
            .raise_channel_activity("me", &[("20".into(), "950".into())], at)
            .unwrap();
        assert!(!fair_ids(&store, at).contains(&"20".to_owned()));
        let first_two = |store: &Store| -> Vec<String> {
            store
                .due_account_schedule("me", at, ANY_TIME, |_| true)
                .unwrap()
                .take(2)
                .map(|target| target.channel_id)
                .collect()
        };
        assert_eq!(first_two(&store), ["20", "30"]);
        store
            .record_account_attempt("me", "39", "2026-02-01T00:00:00Z")
            .unwrap();
        assert_eq!(first_two(&store), ["30", "20"]);
    }

    #[test]
    fn a_lane_with_nothing_left_lends_its_turn_to_the_other() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("500")),
                thread("20", 11, "10"),
            ],
        );
        // A round scoped to the thread alone, as `channel_ids` asks.
        let scoped = |store: &Store| -> Vec<String> {
            store
                .due_account_schedule("me", at, ANY_TIME, |target| target.channel_id == "20")
                .unwrap()
                .map(|target| target.channel_id)
                .collect()
        };
        assert_eq!(scoped(&store), ["20"], "a priority turn");
        store
            .record_account_attempt("me", "10", "2026-02-01T00:00:00Z")
            .unwrap();
        assert_eq!(
            scoped(&store),
            ["20"],
            "a fair turn the fair lane cannot use"
        );
    }

    #[test]
    fn a_thread_a_free_priority_turn_or_a_lent_turn_reads_joins_the_fair_lane() {
        for fair_leads in [false, true] {
            let store = Store::open_in_memory().unwrap();
            let at = "2026-03-01T00:00:00Z";
            enroll(
                &store,
                at,
                &[
                    listed("10", Some("42"), 0, Some("500")),
                    thread("20", 11, "10"),
                ],
            );
            if fair_leads {
                store
                    .record_account_attempt("me", "10", "2026-02-01T00:00:00Z")
                    .unwrap();
            }
            assert_eq!(fair_ids(&store, at), ["10"]);
            // Priority leading, the fair lane lends its turn; fair leading,
            // the priority lane's next turn reaches the thread.
            let drawn: Vec<String> = store
                .due_account_schedule("me", at, ANY_TIME, |_| true)
                .unwrap()
                .take(2)
                .map(|target| target.channel_id)
                .collect();
            assert_eq!(drawn, ["10", "20"], "fair leads: {fair_leads}");
            for channel in &drawn {
                store
                    .record_account_attempt("me", channel, "2026-02-02T00:00:00Z")
                    .unwrap();
            }
            let mut fair = fair_ids(&store, at);
            fair.sort();
            assert_eq!(fair, ["10", "20"], "fair leads: {fair_leads}");
        }
    }

    #[test]
    fn unfollowed_threads_follow_every_other_target_in_the_rest_of_the_priority_lane() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("500")),
                listed("30", Some("42"), 0, None),
                thread("20", 11, "10"),
                Channel {
                    last_message_id: Some("800".into()),
                    ..thread("21", 11, "10")
                },
                thread("22", 10, "10"),
                Channel {
                    last_message_id: Some("950".into()),
                    ..thread("23", 12, "10")
                },
            ],
        );
        store
            .record_account_attempt("me", "21", "2026-02-01T00:00:00Z")
            .unwrap();
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW),
            ["23", "21", "10", "30", "20", "22"]
        );
    }

    #[test]
    fn the_ranking_reaches_each_targets_activity_marks_by_key() {
        let store = Store::open_in_memory().unwrap();
        let conn = store.reader().unwrap();
        let mut stmt = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", ranking_query()))
            .unwrap();
        let plan: Vec<String> = stmt
            .query_map(params!["me", "2026-03-01T00:00:00Z", 0], |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let plan = plan.join("\n");
        // A full scan per target cost about 5 ms per entry at 139,000 targets.
        assert!(
            !plan.lines().any(|line| line.starts_with("SCAN k")),
            "{plan}"
        );
        assert!(
            plan.lines().any(|line| line.starts_with("SEARCH k")),
            "{plan}"
        );
    }

    #[test]
    fn a_mention_leads_the_dms_and_the_unseen_until_a_round_reads_one_page() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        // A DM active an hour ago; five channels read through 500 hold newer
        // messages; a thread no round read and a channel read through 500 are
        // mentioned below.
        let mut targets: Vec<Channel> = (10..15)
            .map(|id| listed(&id.to_string(), Some("42"), 0, Some("990")))
            .collect();
        targets.push(listed("5", None, 1, Some(&id_before(at, 60))));
        targets.push(Channel {
            last_message_id: None,
            ..thread("20", 11, "10")
        });
        targets.push(listed("30", Some("42"), 0, Some("500")));
        enroll(&store, at, &targets);
        for id in ["10", "11", "12", "13", "14", "30"] {
            hold_through(&store, id, "500");
        }
        let activity = [("20", "600"), ("30", "700")];
        for (channel, message) in activity {
            store
                .raise_channel_activity("me", &[(channel.into(), message.into())], at)
                .unwrap();
        }
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW)[..6],
            ["5", "10", "11", "12", "13", "14"],
            "activity alone ranks by its age"
        );
        for (channel, message) in activity {
            store.mark_mentioned("me", channel, message, at).unwrap();
        }
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW)[..4],
            ["30", "20", "5", "10"]
        );
        let read = |channel: &str, held: Option<&str>, checked: Option<&str>| {
            store
                .save_account_page(
                    "me",
                    channel,
                    &[],
                    &TargetCheckpoint {
                        backfill_before: None,
                        increment_after: held.map(Into::into),
                        checked_at: "2026-02-01T00:00:00Z".into(),
                        next_check_at: None,
                        history_status: "partial".into(),
                        next_direction: "incremental".into(),
                        page_interval: None,
                        activity_checked_through: checked.map(Into::into),
                    },
                )
                .unwrap();
        };
        let retained = |store: &Store| {
            store
                .account_discovery_checkpoint("me", MENTIONED_KEY)
                .unwrap()
                .unwrap()
        };
        // One page short of the mention ends its lead: the DM leads again,
        // and the channel still has unseen activity, ranked by its age.
        read("30", Some("650"), None);
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW)[..8],
            ["20", "5", "10", "11", "12", "13", "14", "30"]
        );
        assert_eq!(
            retained(&store),
            serde_json::json!({"mentioned":{"20":"600"}})
        );
        // An empty page (no history permission, or the mention deleted)
        // records the known activity as checked: nothing is unseen there.
        read("20", None, Some("600"));
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW)[..7],
            ["5", "10", "11", "12", "13", "14", "30"]
        );
        assert_eq!(retained(&store), serde_json::json!({"mentioned":{}}));
        assert!(store
            .account_discovery_blocked_operations("me")
            .unwrap()
            .is_empty());
    }

    /// Channels 10..15 read through 500 with newer messages (990), and
    /// channels 30..34 read through 500, of which 30, 31 and 33 the mentions
    /// inbox raised to 700 and marked.
    fn mentioned_beside_competing_activity(store: &Store, at: &str) {
        let mut targets: Vec<Channel> = (10..15)
            .map(|id| listed(&id.to_string(), Some("42"), 0, Some("990")))
            .collect();
        targets.extend((30..34).map(|id| listed(&id.to_string(), Some("42"), 0, Some("500"))));
        enroll(store, at, &targets);
        for target in &targets {
            hold_through(store, &target.id, "500");
        }
        for channel in ["30", "31", "33"] {
            store
                .raise_channel_activity("me", &[(channel.into(), "700".into())], at)
                .unwrap();
            store.mark_mentioned("me", channel, "700", at).unwrap();
        }
    }

    #[test]
    fn a_failed_page_ends_a_mentions_lead_and_leaves_the_target_unseen() {
        let store = Store::open_in_memory().unwrap();
        mentioned_beside_competing_activity(&store, "2026-03-01T00:00:00Z");
        let failed_at = "2026-03-01T00:00:00Z";
        store
            .fail_account_target(
                "me",
                "30",
                failed_at,
                &serde_json::json!({"http_status": 502, "code": "upstream", "retryable": true}),
            )
            .unwrap();
        // Past the retry delay and the recent-attempt window.
        let later = "2026-03-01T01:00:00Z";
        let lane = priority_ids(&store, later, DM_ACTIVE_WINDOW);
        assert_eq!(lane[..2], ["31", "33"]);
        let position = |id: &str| lane.iter().position(|item| item == id).unwrap();
        assert!(position("30") > position("14"), "{lane:?}");
        assert!(position("30") < position("32"), "still unseen: {lane:?}");
        assert_eq!(
            store
                .account_discovery_checkpoint("me", MENTIONED_KEY)
                .unwrap()
                .unwrap(),
            serde_json::json!({"mentioned":{"31":"700","33":"700"}})
        );
    }

    #[test]
    fn rewriting_the_mentions_keeps_only_ledger_targets_not_blocked() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        mentioned_beside_competing_activity(&store, at);
        // A channel outside the ledger is never marked.
        store
            .upsert_channel(&listed("40", Some("42"), 0, Some("500")))
            .unwrap();
        store.mark_mentioned("me", "40", "700", at).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch(
                "UPDATE account_targets SET history_status='blocked' WHERE channel_id='31';
                 DELETE FROM account_targets WHERE channel_id='33';",
            )
            .unwrap();
        store.mark_mentioned("me", "31", "800", at).unwrap();
        store.mark_mentioned("me", "32", "700", at).unwrap();
        assert_eq!(
            store
                .account_discovery_checkpoint("me", MENTIONED_KEY)
                .unwrap()
                .unwrap(),
            serde_json::json!({"mentioned":{"30":"700","32":"700"}})
        );
        // Forgetting a channel rewrites the record the same way.
        store.forget_mentions("me", &["32".to_owned()], at).unwrap();
        assert_eq!(
            store
                .account_discovery_checkpoint("me", MENTIONED_KEY)
                .unwrap()
                .unwrap(),
            serde_json::json!({"mentioned":{"30":"700"}})
        );
    }

    #[test]
    fn a_mention_alone_puts_its_target_at_the_head_of_the_priority_lane() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        let mut targets: Vec<Channel> = (10..15)
            .map(|id| listed(&id.to_string(), Some("42"), 0, Some("990")))
            .collect();
        targets.push(thread("20", 11, "10"));
        targets.push(listed("30", Some("42"), 0, Some("900")));
        enroll(&store, at, &targets);
        for id in ["10", "11", "12", "13", "14"] {
            hold_through(&store, id, "500");
        }
        hold_through(&store, "30", "900");
        // Neither is unseen: 20 has no observed activity, 30 holds its newest.
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW)[5..],
            ["30", "20"]
        );
        // An older mention, or one already held, changes nothing.
        store.mark_mentioned("me", "30", "800", at).unwrap();
        store.mark_mentioned("me", "30", "900", at).unwrap();
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW)[5..],
            ["30", "20"]
        );
        store.mark_mentioned("me", "20", "950", at).unwrap();
        store.mark_mentioned("me", "30", "950", at).unwrap();
        store.mark_mentioned("me", "30", "940", at).unwrap();
        let (_, ranked) = store
            .ranked_due_account_targets("me", at, DM_ACTIVE_WINDOW)
            .unwrap();
        let standing = |id: &str| {
            ranked
                .iter()
                .find(|item| item.target.channel_id == id)
                .unwrap()
                .standing
        };
        assert_eq!(standing("20"), PriorityStanding::Mentioned);
        assert_eq!(standing("30"), PriorityStanding::Mentioned);
        assert_eq!(
            store
                .account_discovery_checkpoint("me", MENTIONED_KEY)
                .unwrap()
                .unwrap(),
            serde_json::json!({"mentioned":{"20":"950","30":"950"}})
        );
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW)[..3],
            ["20", "30", "10"]
        );
    }

    #[test]
    fn mentions_beyond_the_priority_lanes_share_take_the_fair_lanes_turns() {
        for priority_leads in [false, true] {
            let store = Store::open_in_memory().unwrap();
            let at = "2026-03-01T00:00:00Z";
            // Quiet channels lead the fair lane. Channel 20, attempted long ago
            // and holding unseen activity, leads the priority lane after the
            // mentions and comes last in the fair lane. Seven channels read
            // through 500 are mentioned.
            let mut targets: Vec<Channel> = (10..15)
                .map(|id| listed(&id.to_string(), Some("42"), 0, None))
                .collect();
            targets.push(listed("20", Some("42"), 0, Some("990")));
            targets.extend((31..38).map(|id| listed(&id.to_string(), Some("42"), 0, Some("500"))));
            targets.push(listed("90", Some("42"), 0, None));
            enroll(&store, at, &targets);
            hold_through(&store, "20", "500");
            for id in 31..38 {
                let id = id.to_string();
                hold_through(&store, &id, "500");
                store.mark_mentioned("me", &id, "700", at).unwrap();
            }
            let long_ago = "2026-02-01T00:00:00Z";
            store.record_account_attempt("me", "20", long_ago).unwrap();
            if priority_leads {
                store.record_account_attempt("me", "90", long_ago).unwrap();
            }
            let schedule = || {
                store
                    .due_account_schedule("me", at, DM_ACTIVE_WINDOW, |_| true)
                    .unwrap()
            };
            let ids = |schedule: AccountSchedule, count: usize| -> Vec<String> {
                schedule
                    .take(count)
                    .map(|target| target.channel_id)
                    .collect()
            };
            // The turns past the priority lane's share go to the fair lane.
            assert_eq!(
                ids(schedule(), 10),
                ["31", "32", "33", "34", "35", "36", "37", "10", "11", "12"],
                "priority leads: {priority_leads}"
            );
            let mut rejecting = schedule();
            assert_eq!(rejecting.next_in_turn().unwrap().channel_id, "31");
            assert_eq!(
                rejecting.next_in_turn().unwrap().channel_id,
                "32",
                "a rejected mention is replaced by the next mention"
            );

            // A round of 5 reads one page of 31..35; 36 and 37 keep their
            // lead, then the fair lane takes back the 2 turns they use and
            // the lanes alternate from the next round's leader.
            for id in 31..36 {
                let id = id.to_string();
                store.record_account_attempt("me", &id, at).unwrap();
                store
                    .save_account_page(
                        "me",
                        &id,
                        &[],
                        &TargetCheckpoint {
                            backfill_before: None,
                            increment_after: Some("500".into()),
                            checked_at: at.into(),
                            next_check_at: None,
                            history_status: "partial".into(),
                            next_direction: "incremental".into(),
                            page_interval: None,
                            activity_checked_through: None,
                        },
                    )
                    .unwrap();
            }
            let next_leader_is_priority = !priority_leads;
            let expected = if next_leader_is_priority {
                ["36", "37", "10", "11", "20", "12"]
            } else {
                ["36", "37", "10", "11", "12", "20"]
            };
            assert_eq!(
                ids(schedule(), 6),
                expected,
                "priority leads: {priority_leads}"
            );
        }
    }

    #[test]
    fn a_mentioned_dm_ranks_with_the_mentions_and_a_recent_attempt_still_yields() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("5", None, 1, Some(&id_before(at, 60))),
                listed("30", Some("42"), 0, Some("500")),
                listed("31", Some("42"), 0, Some("500")),
            ],
        );
        store
            .mark_mentioned("me", "5", &id_before(at, 30), at)
            .unwrap();
        for channel in ["30", "31"] {
            store.mark_mentioned("me", channel, "700", at).unwrap();
        }
        // An attempt whose page never saved or failed, five minutes ago.
        store
            .record_account_attempt("me", "31", "2026-02-28T23:55:00Z")
            .unwrap();
        let (_, ranked) = store
            .ranked_due_account_targets("me", at, DM_ACTIVE_WINDOW)
            .unwrap();
        let standing = |id: &str| {
            ranked
                .iter()
                .find(|item| item.target.channel_id == id)
                .unwrap()
                .standing
        };
        assert_eq!(standing("5"), PriorityStanding::Mentioned);
        assert_eq!(standing("30"), PriorityStanding::Mentioned);
        assert_eq!(standing("31"), PriorityStanding::Recent);
        assert_eq!(
            priority_ids(&store, at, DM_ACTIVE_WINDOW),
            ["5", "30", "31"]
        );
    }

    #[test]
    fn an_unreadable_mention_record_is_rebuilt_and_ranks_nothing() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("990")),
                listed("30", Some("42"), 0, Some("900")),
            ],
        );
        for garbled in ["not json", r#"{"mentioned":"30"}"#] {
            store
                .conn
                .lock()
                .unwrap()
                .execute(
                    "INSERT INTO account_discovery_checkpoints(account_user_id,scope_key,state_json,updated_at) VALUES('me',?1,?2,?3)
                     ON CONFLICT(account_user_id,scope_key) DO UPDATE SET state_json=excluded.state_json",
                    params![MENTIONED_KEY, garbled, at],
                )
                .unwrap();
            assert_eq!(priority_ids(&store, at, DM_ACTIVE_WINDOW), ["10", "30"]);
            assert!(store
                .account_discovery_blocked_operations("me")
                .unwrap()
                .is_empty());
        }
        store.mark_mentioned("me", "30", "950", at).unwrap();
        assert_eq!(priority_ids(&store, at, DM_ACTIVE_WINDOW), ["30", "10"]);
    }

    #[test]
    fn an_unreadable_gateway_read_state_shows_nothing_followed_and_stops_nothing() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-03-01T00:00:00Z";
        enroll(
            &store,
            at,
            &[
                listed("10", Some("42"), 0, Some("500")),
                thread("20", 11, "10"),
                thread("21", 11, "10"),
            ],
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO gateway_read_states(account_user_id,channel_id,observed_at,row_json) VALUES('me','20',?1,'not json'),('me','21',?1,'{\"last_read_message_id\":\"5\"}')",
                [at],
            )
            .unwrap();
        assert_eq!(fair_ids(&store, at), ["10", "21"]);
    }

    #[test]
    fn refetch_targets_only_include_channels_with_pending_metadata() {
        let store = Store::open_in_memory().unwrap();
        cached(&store, "10", "1", Some("5"), serde_json::json!({}));
        cached(&store, "20", "2", Some("5"), serde_json::json!({}));
        cached(&store, "30", "3", Some("6"), serde_json::json!({}));
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE messages SET message_json=NULL WHERE id IN ('10','30')",
                [],
            )
            .unwrap();
        let page = select(
            &store,
            SyncTargetQuery {
                account_user_id: None,
                guild_id: Some("5"),
                selection: SyncTargetSelection::RefetchPending,
                limit: 10,
            },
        );
        assert_eq!(page.channel_ids, vec!["1"]);
    }

    #[test]
    fn touching_the_inventory_only_moves_refreshed_at_forward() {
        let store = Store::open_in_memory().unwrap();
        assert!(!store
            .touch_account_inventory("me", "2026-01-02T00:00:00Z")
            .unwrap());
        store
            .begin_account_inventory("me", "g", "2026-01-01T00:00:00Z")
            .unwrap();
        store
            .finish_account_inventory(
                "g",
                "2026-01-01T01:00:00Z",
                &serde_json::json!({"partial":true}),
            )
            .unwrap();
        assert!(store
            .touch_account_inventory("me", "2026-01-03T00:00:00Z")
            .unwrap());
        assert!(store
            .touch_account_inventory("me", "2026-01-02T00:00:00Z")
            .unwrap());
        let inventory = store.account_inventory("me").unwrap().unwrap();
        assert_eq!(
            inventory.refreshed_at.as_deref(),
            Some("2026-01-03T00:00:00Z")
        );
        assert_eq!(inventory.status, "partial");
        assert_eq!(inventory.discovery["partial"], true);
    }

    #[test]
    fn interrupted_inventory_is_no_longer_reported_running() {
        let store = Store::open_in_memory().unwrap();
        store
            .begin_account_inventory("me", "done", "2026-01-01")
            .unwrap();
        store
            .finish_account_inventory("done", "2026-01-01", &serde_json::json!({}))
            .unwrap();
        store
            .begin_account_inventory("me", "inventory:j", "2026-01-02")
            .unwrap();
        assert!(store
            .interrupt_account_inventory("inventory:j", "2026-01-03", "budget_timeout")
            .unwrap());
        assert!(!store
            .interrupt_account_inventory("done", "2026-01-03", "budget_timeout")
            .unwrap());
        let inventory = store.account_inventory("me").unwrap().unwrap();
        assert_eq!(inventory.generation, "inventory:j");
        assert_eq!(inventory.status, "interrupted");
        assert_eq!(inventory.discovery["interruption"], "budget_timeout");
        assert_eq!(inventory.discovery["complete"], false);
        store
            .begin_account_inventory("me", "inventory:k", "2026-01-04")
            .unwrap();
        assert_eq!(
            store.interrupt_account_inventories("2026-01-05").unwrap(),
            1
        );
        let restarted = store.account_inventory("me").unwrap().unwrap();
        assert_eq!(restarted.status, "interrupted");
        assert_eq!(restarted.discovery["interruption"], "daemon_restart");
    }
}
