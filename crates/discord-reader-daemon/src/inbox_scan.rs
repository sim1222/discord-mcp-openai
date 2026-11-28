//! Cache-only, budgeted classification of retained messages for `list_mentions` / `list_replies`.
//!
//! The scan never touches the network: role membership comes from persisted member
//! observations, reply targets from cached rows, and the walk itself from bounded
//! newest-first store batches.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use chrono::{DateTime, FixedOffset, Utc};
use discord_api::account_observation::ReadStateObservation;
use discord_api::types::MessageView;
use discord_store::sqlite::inbox_candidates::{
    InboxCandidateReader, InboxCandidateRow, InboxCandidateScan, InboxRowContent, InboxScanQuery,
};
use discord_store::{Store, StoreError};
use serde_json::{json, Value};

use crate::rpc::InboxFilter;

const GUILD_EVIDENCE_CHANNELS: u32 = 2_000;
const REFETCH_CHANNELS_LISTED: usize = 100;

/// Limits that keep one scan bounded in rows, parsed bytes, hits and wall clock.
#[derive(Debug, Clone)]
pub(crate) struct Budgets {
    /// Non-excluded rows read from the cache.
    pub rows_examined: u64,
    /// Non-excluded index entries visited, including rows outside the window.
    pub rows_visited: u64,
    /// Total metadata JSON bytes parsed.
    pub metadata_bytes: u64,
    pub hits: usize,
    /// Wall clock for the cached walk.
    pub time: Duration,
    /// Wall clock for the whole list path; per-hit enrichment stops once it is spent.
    pub total_time: Duration,
    /// Serialized snapshot size; the oldest hits are dropped to fit.
    pub max_response_bytes: usize,
    pub batch_rows: u32,
    /// Larger rows are reported as requiring refetch instead of being parsed.
    pub max_row_metadata_bytes: u32,
}

impl Default for Budgets {
    fn default() -> Self {
        Self {
            rows_examined: 50_000,
            rows_visited: 2_000_000,
            metadata_bytes: 64 * 1024 * 1024,
            hits: 1_000,
            time: Duration::from_secs(15),
            total_time: Duration::from_secs(20),
            max_response_bytes: 2 * 1024 * 1024,
            batch_rows: 1_000,
            max_row_metadata_bytes: 256 * 1024,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ScanError {
    #[error("{0}")]
    InvalidParams(String),
    #[error(transparent)]
    Cache(#[from] StoreError),
}

fn invalid_data(message: &str) -> ScanError {
    ScanError::Cache(StoreError::Data(message.into()))
}

/// Inclusive RFC3339 window over message timestamps.
pub(crate) struct InboxWindow {
    pub(crate) after: Option<DateTime<FixedOffset>>,
    pub(crate) before: Option<DateTime<FixedOffset>>,
}

impl InboxWindow {
    pub(crate) fn from_filter(filter: &InboxFilter) -> Result<Self, ScanError> {
        let parse = |value: Option<&str>, name: &str| {
            value
                .map(DateTime::parse_from_rfc3339)
                .transpose()
                .map_err(|_| ScanError::InvalidParams(format!("{name} must be RFC3339")))
        };
        let window = Self {
            after: parse(filter.after.as_deref(), "after")?,
            before: parse(filter.before.as_deref(), "before")?,
        };
        if let (Some(after), Some(before)) = (window.after, window.before) {
            if after > before {
                return Err(ScanError::InvalidParams(
                    "after must not be later than before".into(),
                ));
            }
        }
        Ok(window)
    }

    pub(crate) fn contains(&self, timestamp: &str) -> Result<bool, ScanError> {
        let instant = DateTime::parse_from_rfc3339(timestamp)
            .map_err(|_| invalid_data("invalid cached message timestamp"))?;
        Ok(self.after.is_none_or(|after| instant >= after)
            && self.before.is_none_or(|before| instant <= before))
    }

    fn utc(&self) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
        (
            self.after.map(|time| time.with_timezone(&Utc)),
            self.before.map(|time| time.with_timezone(&Utc)),
        )
    }
}

/// Channels refreshed from Discord before the cached scan, with per-channel failures.
#[derive(Debug, Default)]
pub(crate) struct RefreshReport {
    pub refreshed_channels: Vec<String>,
    pub failures: Vec<Value>,
}

/// One cache-only inbox scan.
pub(crate) struct ListRequest {
    pub account_user_id: String,
    pub filter: InboxFilter,
    pub replies_only: bool,
    /// Cached channel metadata already places `filter.channel_id` in `filter.guild_id`.
    pub channel_guild_confirmed: bool,
    pub refresh: Option<RefreshReport>,
}

/// Snapshot query identity; resuming requires the same account and query.
pub(crate) fn snapshot_query(filter: &InboxFilter, replies_only: bool) -> String {
    json!({"guild_id":filter.guild_id,"channel_id":filter.channel_id,
        "after":filter.after,"before":filter.before,"replies_only":replies_only})
    .to_string()
}

fn snapshot_page(
    mut response: Value,
    snapshot_id: &str,
    offset: usize,
    limit: u32,
) -> Result<Value, ScanError> {
    let entries = response["mentions"]
        .as_array()
        .ok_or_else(|| invalid_data("invalid inbox snapshot"))?;
    if offset > entries.len() {
        return Err(ScanError::InvalidParams(
            "inbox cursor offset out of range".into(),
        ));
    }
    let end = offset
        .saturating_add(limit.clamp(1, 100) as usize)
        .min(entries.len());
    let has_more = end < entries.len();
    let page = entries[offset..end].to_vec();
    response["mentions"] = json!(page);
    response["snapshot_id"] = json!(snapshot_id);
    response["has_more"] = json!(has_more);
    response["next_cursor"] = if has_more {
        json!(format!("{snapshot_id}:{end}"))
    } else {
        Value::Null
    };
    Ok(response)
}

/// Persisted exclusions are only ever added, so their count identifies the set a scan used.
fn exclusions_generation(store: &Store, account_user_id: &str) -> Result<u64, ScanError> {
    let (guilds, channels) = store.account_exclusions(account_user_id)?;
    Ok((guilds.len() + channels.len()) as u64)
}

/// Return a later page of a frozen inbox snapshot.
pub(crate) fn resume(
    store: &Store,
    account_user_id: &str,
    filter: &InboxFilter,
    replies_only: bool,
    cursor: &str,
) -> Result<Value, ScanError> {
    let (snapshot_id, offset) = cursor
        .split_once(':')
        .ok_or_else(|| ScanError::InvalidParams("invalid inbox snapshot cursor".into()))?;
    let offset = offset
        .parse::<usize>()
        .map_err(|_| ScanError::InvalidParams("invalid inbox snapshot offset".into()))?;
    let snapshot = store.load_inbox_snapshot(snapshot_id)?.ok_or_else(|| {
        ScanError::InvalidParams("inbox snapshot is unavailable; start a new scan".into())
    })?;
    if snapshot.account_user_id != account_user_id
        || snapshot.query_json != snapshot_query(filter, replies_only)
    {
        return Err(ScanError::InvalidParams(
            "inbox cursor account or query scope mismatch".into(),
        ));
    }
    let mut response: Value = serde_json::from_str(&snapshot.response_json)
        .map_err(|_| invalid_data("invalid inbox snapshot"))?;
    if response["checked"]["account_exclusions_generation"].as_u64()
        != Some(exclusions_generation(store, account_user_id)?)
    {
        return Err(ScanError::InvalidParams(
            "account exclusions changed since this inbox snapshot; start a new scan".into(),
        ));
    }
    response["snapshot_created_at"] = json!(snapshot.created_at);
    snapshot_page(response, snapshot_id, offset, filter.limit)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Truncation {
    Rows,
    Time,
    Hits,
    Metadata,
}

impl Truncation {
    fn reason(self) -> &'static str {
        match self {
            Self::Rows => "rows_budget",
            Self::Time => "time_budget",
            Self::Hits => "hits_budget",
            Self::Metadata => "metadata_budget",
        }
    }
}

#[derive(Default)]
struct ChannelTally {
    known_metadata: u64,
    classified: u64,
    requiring_refetch: u64,
    unresolved: u64,
    scope_unverified: u64,
    scope_confirmed: bool,
}

struct Hit {
    view: MessageView,
    matched_by: &'static str,
    matched_role_ids: Vec<String>,
    role_observed_at: Option<String>,
    guild_id: Option<String>,
    channel_id: String,
    channel_kind: Option<u8>,
    key: u64,
    /// The reply target's author and where it came from, for reply hits.
    reply_author: Option<(String, &'static str)>,
}

#[derive(Default)]
struct Tally {
    rows_examined: u64,
    rows_visited: u64,
    metadata_bytes: u64,
    excluded: u64,
    prefiltered: u64,
    classified: u64,
    known_metadata: u64,
    out_of_scope: u64,
    scope_unverified: u64,
    unresolved: u64,
    requiring_refetch: u64,
    unresolved_reasons: BTreeMap<&'static str, u64>,
    channels: BTreeMap<String, ChannelTally>,
    oldest_examined: Option<String>,
    truncated: Option<Truncation>,
    hits: Vec<Hit>,
    store_time: Duration,
}

enum Membership {
    Observed {
        role_ids: Vec<String>,
        observed_at: String,
    },
    NotCached,
}

struct Classification {
    matched: Option<(&'static str, Vec<String>)>,
    unresolved: Option<&'static str>,
    role_observed_at: Option<String>,
    reply_author: Option<(String, &'static str)>,
}

struct Scanner<'a> {
    store: &'a Store,
    request: &'a ListRequest,
    window: &'a InboxWindow,
    budgets: &'a Budgets,
    started: Instant,
    memberships: HashMap<String, Membership>,
    tally: Tally,
}

fn parse_known(json: &str) -> Option<MessageView> {
    let view: MessageView = serde_json::from_str(json).ok()?;
    (view.metadata_state == "available").then_some(view)
}

impl Scanner<'_> {
    fn me(&self) -> &str {
        &self.request.account_user_id
    }

    fn membership(&mut self, guild: &str) -> Result<&Membership, ScanError> {
        if !self.memberships.contains_key(guild) {
            let started = Instant::now();
            let observed = self.store.member_observation(self.me(), guild)?;
            self.tally.store_time += started.elapsed();
            let membership = match observed {
                Some(observation) => Membership::Observed {
                    role_ids: observation.role_ids,
                    observed_at: observation.observed_at,
                },
                None => Membership::NotCached,
            };
            self.memberships.insert(guild.to_owned(), membership);
        }
        Ok(&self.memberships[guild])
    }

    fn classify(
        &mut self,
        view: &MessageView,
        reply_author_id: Option<&str>,
        guild: Option<&str>,
        channel_kind: Option<u8>,
    ) -> Result<Classification, ScanError> {
        let replies_only = self.request.replies_only;
        let me = self.request.account_user_id.clone();
        let mut outcome = Classification {
            matched: None,
            unresolved: None,
            role_observed_at: None,
            reply_author: None,
        };
        if !replies_only && view.mentions.iter().any(|user| user.id == me) {
            outcome.matched = Some(("direct", Vec::new()));
            return Ok(outcome);
        }
        if let Some(reference) = view.reply_to.as_ref().filter(|reference| {
            reference.reference_type != Some(1)
                && view.message_snapshots.is_empty()
                && reference.status != "deleted"
        }) {
            let same_channel = reference
                .channel_id
                .as_deref()
                .is_none_or(|channel| channel == view.channel_id);
            let embedded = reference.referenced.as_deref().filter(|target| {
                target.id == reference.message_id
                    && (target.channel_id.is_empty() || target.channel_id == view.channel_id)
            });
            let author = match embedded {
                Some(target) => Some((target.author.id.as_str(), "embedded_reference")),
                None => reply_author_id.map(|id| (id, "cached_target_row")),
            }
            .filter(|(id, _)| same_channel && !id.is_empty());
            if let Some((id, source)) = author.filter(|(id, _)| *id == me) {
                outcome.matched = Some(("reply", Vec::new()));
                outcome.reply_author = Some((id.to_owned(), source));
                return Ok(outcome);
            }
            if author.is_none() {
                outcome.unresolved = Some("reply_target_not_cached");
            }
        }
        if !replies_only {
            if !view.mention_roles.is_empty() {
                let membership = match guild {
                    Some(guild) => Some(self.membership(guild)?),
                    None => None,
                };
                match membership {
                    Some(Membership::Observed {
                        role_ids,
                        observed_at,
                    }) => {
                        let overlap: Vec<String> = view
                            .mention_roles
                            .iter()
                            .filter(|role| role_ids.contains(role))
                            .cloned()
                            .collect();
                        if !overlap.is_empty() {
                            outcome.matched = Some(("role", overlap));
                            outcome.unresolved = None;
                            outcome.role_observed_at = Some(observed_at.clone());
                            return Ok(outcome);
                        }
                    }
                    Some(Membership::NotCached) => {
                        outcome.unresolved = Some("role_membership_not_cached");
                    }
                    None => outcome.unresolved = Some("role_guild_unknown"),
                }
            }
            if view.mention_everyone == Some(true) {
                outcome.matched = Some(("everyone", Vec::new()));
                outcome.unresolved = None;
                return Ok(outcome);
            }
            if view.author.id != me {
                outcome.matched = match channel_kind {
                    Some(1) => Some(("dm", Vec::new())),
                    Some(3) => Some(("group_dm", Vec::new())),
                    _ => None,
                };
            }
        }
        Ok(outcome)
    }

    fn budget_exhausted(&self) -> Option<Truncation> {
        if self.started.elapsed() >= self.budgets.time {
            Some(Truncation::Time)
        } else if self.tally.rows_examined >= self.budgets.rows_examined
            || self.tally.rows_visited >= self.budgets.rows_visited
        {
            Some(Truncation::Rows)
        } else if self.tally.hits.len() >= self.budgets.hits {
            Some(Truncation::Hits)
        } else if self.tally.metadata_bytes >= self.budgets.metadata_bytes {
            Some(Truncation::Metadata)
        } else {
            None
        }
    }

    fn run(mut self) -> Result<Tally, ScanError> {
        let (after, before) = self.window.utc();
        let filter = &self.request.filter;
        let mut walk = InboxCandidateScan::new(InboxScanQuery {
            account_user_id: self.request.account_user_id.clone(),
            guild_id: filter.guild_id.clone(),
            channel_id: filter.channel_id.clone(),
            replies_only: self.request.replies_only,
            after,
            before,
            max_metadata_bytes: self.budgets.max_row_metadata_bytes,
        })?;
        'walk: while !walk.is_finished() {
            if let Some(reason) = self.budget_exhausted() {
                self.tally.truncated = Some(reason);
                break;
            }
            let remaining = self
                .budgets
                .rows_examined
                .saturating_sub(self.tally.rows_examined)
                .clamp(1, u64::from(self.budgets.batch_rows)) as u32;
            let started = Instant::now();
            let batch = self.store.next_inbox_batch(&mut walk, remaining)?;
            self.tally.store_time += started.elapsed();
            self.tally.rows_visited += batch.visited as u64;
            self.tally.excluded += batch.excluded as u64;
            let mut rows = batch.rows.into_iter().peekable();
            while let Some(row) = rows.next() {
                self.consume(row)?;
                if let Some(reason) = self.budget_exhausted() {
                    if rows.peek().is_some() || !walk.is_finished() {
                        self.tally.truncated = Some(reason);
                        break 'walk;
                    }
                }
            }
        }
        Ok(self.tally)
    }

    fn consume(&mut self, row: InboxCandidateRow) -> Result<(), ScanError> {
        self.tally.rows_examined += 1;
        self.tally.oldest_examined = Some(row.id.clone());
        if !self.window.contains(&row.timestamp)? {
            return Ok(());
        }
        let (view, reply_author_id) = match &row.content {
            InboxRowContent::Metadata {
                json,
                reply_author_id,
            } => {
                self.tally.metadata_bytes += json.len() as u64;
                (parse_known(json), reply_author_id.clone())
            }
            _ => (None, None),
        };
        let actual_guild = row
            .guild_id
            .clone()
            .or_else(|| view.as_ref().and_then(|view| view.guild_id.clone()));
        let wanted = self.request.filter.guild_id.clone();
        let channel = self
            .tally
            .channels
            .entry(row.channel_id.clone())
            .or_default();
        if let Some(wanted) = wanted {
            match actual_guild.as_deref() {
                Some(actual) if actual != wanted => {
                    self.tally.out_of_scope += 1;
                    return Ok(());
                }
                None => {
                    self.tally.scope_unverified += 1;
                    channel.scope_unverified += 1;
                    return Ok(());
                }
                _ => channel.scope_confirmed = true,
            }
        }
        let mut view = match (row.content, view) {
            (InboxRowContent::NoMatchPossible, _) => {
                channel.known_metadata += 1;
                channel.classified += 1;
                self.tally.known_metadata += 1;
                self.tally.classified += 1;
                self.tally.prefiltered += 1;
                return Ok(());
            }
            (InboxRowContent::Metadata { .. }, Some(view)) => view,
            _ => {
                channel.requiring_refetch += 1;
                self.tally.requiring_refetch += 1;
                return Ok(());
            }
        };
        channel.known_metadata += 1;
        self.tally.known_metadata += 1;
        let outcome = self.classify(
            &view,
            reply_author_id.as_deref(),
            actual_guild.as_deref(),
            row.channel_kind,
        )?;
        let channel = self
            .tally
            .channels
            .entry(row.channel_id.clone())
            .or_default();
        if let Some(reason) = outcome.unresolved {
            channel.unresolved += 1;
            self.tally.unresolved += 1;
            *self.tally.unresolved_reasons.entry(reason).or_default() += 1;
        } else {
            channel.classified += 1;
            self.tally.classified += 1;
        }
        if let Some((matched_by, matched_role_ids)) = outcome.matched {
            view.guild_id = actual_guild.clone();
            self.tally.hits.push(Hit {
                key: row.id.parse().unwrap_or(0),
                view,
                matched_by,
                matched_role_ids,
                role_observed_at: outcome.role_observed_at,
                guild_id: actual_guild,
                channel_id: row.channel_id,
                channel_kind: row.channel_kind,
                reply_author: outcome.reply_author,
            });
        }
        Ok(())
    }
}

/// The classification part of a hit entry, which needs no further cache reads.
fn hit_entry(me: &str, hit: &Hit) -> Value {
    let message_url = hit
        .guild_id
        .as_deref()
        .or_else(|| matches!(hit.channel_kind, Some(1 | 3)).then_some("@me"))
        .map(|guild| {
            format!(
                "https://discord.com/channels/{}/{}/{}",
                guild, hit.channel_id, hit.view.id
            )
        });
    json!({
        "message": hit.view,
        "matched_by": hit.matched_by,
        "matched_role_ids": hit.matched_role_ids,
        "guild_id": hit.guild_id,
        "channel_id": hit.channel_id,
        "message_url": message_url,
        "attention_candidates": crate::attention::candidates(&hit.view),
        "workflow_source": "explicit_local_confirmation",
        "discord_mention_notification_count": null,
        "reply_notification_status": "unknown",
        "reply_notification_reason": "notification_settings_and_delivery_not_observed",
        "reply_mentions_authenticated_user": hit.view.reply_to.as_ref().map(|_| hit.view.mentions.iter().any(|user| user.id == me)),
        "deletion_status": "unknown",
        "deletion_status_reason": "retained_message_without_current_deletion_verification",
        "classification_evidence": {
            "authenticated_user_id": me,
            "matched_user_ids": hit.view.mentions.iter().filter(|user| user.id == me).map(|user| user.id.clone()).collect::<Vec<_>>(),
            "matched_role_ids": hit.matched_role_ids,
            "role_membership_observed_at": hit.role_observed_at,
            "role_membership_source": hit.role_observed_at.as_ref().map(|_| "member_observation_cache"),
            "reply_target_author_id": hit.reply_author.as_ref().map(|(id, _)| id),
            "reply_target_author_source": hit.reply_author.as_ref().map(|(_, source)| source),
        },
    })
}

/// Hits rendered with read, workflow and delivery evidence until `deadline`.
struct RenderedHits {
    entries: Vec<Value>,
    unenriched: usize,
}

fn render_hits(
    store: &Store,
    me: &str,
    hits: &[Hit],
    deadline: Instant,
) -> Result<RenderedHits, ScanError> {
    let observation = store.load_account_observation(me)?;
    let read_states: HashMap<&str, &ReadStateObservation> = observation
        .iter()
        .flat_map(|snapshot| snapshot.read_states.iter())
        .map(|state| (state.channel_id.as_str(), state))
        .collect();
    let as_of = Utc::now();
    let mut rendered = RenderedHits {
        entries: Vec::with_capacity(hits.len()),
        unenriched: 0,
    };
    for hit in hits {
        let mut entry = hit_entry(me, hit);
        let fields = if Instant::now() >= deadline {
            rendered.unenriched += 1;
            let read = json!({"status":"unknown","reason":"enrichment_time_budget"});
            json!({
                "enriched": false,
                "read_status": read["status"],
                "read_status_reason": read["reason"],
                "read_evidence": read,
                "notification_status": "unknown",
                "notification_delivery_evidence": null,
                "action_required": null,
                "action_evidence": null,
                "completion_status": "unknown",
                "workflow": null,
                "workflow_version": null,
            })
        } else {
            let revision = store.inbox_workflow_revision(me, &hit.channel_id, &hit.view.id)?;
            let workflow = revision.as_ref().map(|state| &state.workflow);
            let delivery =
                store.notification_delivery_summary(me, &hit.channel_id, &hit.view.id)?;
            let read = match &observation {
                Some(snapshot) => crate::read_state::classify_observed_read(
                    &snapshot.observed_at,
                    read_states.get(hit.channel_id.as_str()).copied(),
                    &hit.view.id,
                    as_of,
                ),
                None => json!({"status":"unknown","reason":"read_state_not_observed"}),
            };
            json!({
                "enriched": true,
                "read_status": read["status"],
                "read_status_reason": read["reason"],
                "read_evidence": read,
                "notification_status": if workflow.and_then(|state| state.notified_at.as_ref()).is_some() {"notified"} else {delivery.notification_status},
                "notification_delivery_evidence": delivery,
                "action_required": workflow.and_then(|state| state.action_required),
                "action_evidence": workflow.and_then(|state| state.action_evidence.as_deref()),
                "completion_status": if workflow.and_then(|state| state.completed_at.as_ref()).is_some() {"confirmed_complete"} else {"not_confirmed"},
                "workflow": workflow,
                "workflow_version": revision.as_ref().map_or(0, |state| state.version),
            })
        };
        if let (Some(entry), Value::Object(fields)) = (entry.as_object_mut(), fields) {
            entry.extend(fields);
        }
        rendered.entries.push(entry);
    }
    Ok(rendered)
}

/// Room for the truncation markers and the paging fields added after fitting.
const RESPONSE_RESERVE_BYTES: usize = 512;

/// Drop the oldest hits until the serialized response, with room for the paging fields,
/// fits `max_bytes`; returns how many were dropped.
fn fit_response(response: &mut Value, max_bytes: usize) -> Result<usize, ScanError> {
    let size = |value: &Value| serde_json::to_vec(value).map(|bytes| bytes.len());
    let serialization = |_| invalid_data("inbox response serialization failed");
    let max_bytes = max_bytes.saturating_sub(RESPONSE_RESERVE_BYTES);
    if size(response).map_err(serialization)? <= max_bytes {
        return Ok(0);
    }
    let entries = std::mem::take(
        response["mentions"]
            .as_array_mut()
            .ok_or_else(|| invalid_data("invalid inbox response"))?,
    );
    let total = entries.len();
    let mut used = size(response).map_err(serialization)?;
    if used > max_bytes {
        return Err(invalid_data("inbox evidence exceeds the response budget"));
    }
    let mut kept = Vec::new();
    for entry in entries {
        let entry_size = size(&entry).map_err(serialization)? + 1;
        if used + entry_size > max_bytes {
            break;
        }
        used += entry_size;
        kept.push(entry);
    }
    let dropped = total - kept.len();
    response["mentions"] = Value::Array(kept);
    Ok(dropped)
}

fn coverage(
    store: &Store,
    request: &ListRequest,
    window: &InboxWindow,
    tally: &Tally,
    scan_reasons: &[&'static str],
) -> Result<Value, ScanError> {
    let filter = &request.filter;
    let mut channels: BTreeSet<String> = tally.channels.keys().cloned().collect();
    let mut listed_in_guild = BTreeSet::new();
    if let Some(channel) = &filter.channel_id {
        channels.insert(channel.clone());
    } else if let Some(guild) = &filter.guild_id {
        listed_in_guild.extend(store.inbox_guild_channels(
            &request.account_user_id,
            guild,
            GUILD_EVIDENCE_CHANNELS,
        )?);
        channels.extend(listed_in_guild.iter().cloned());
    }
    let channels: Vec<String> = channels.into_iter().collect();
    let mut ranges = store.inbox_coverage_ranges(&channels)?;
    let empty = ChannelTally::default();
    let evidence: Vec<_> = channels
        .iter()
        .map(|channel_id| {
            let tally = tally.channels.get(channel_id).unwrap_or(&empty);
            let confirmed = filter.guild_id.is_none()
                || tally.scope_confirmed
                || listed_in_guild.contains(channel_id)
                || (filter.channel_id.as_ref() == Some(channel_id)
                    && request.channel_guild_confirmed);
            crate::inbox_coverage::ChannelEvidence {
                channel_id: channel_id.clone(),
                ranges: ranges.remove(channel_id).unwrap_or_default(),
                messages_classified: tally.classified,
                messages_requiring_refetch: tally.requiring_refetch,
                messages_unresolved: tally.unresolved,
                guild_unverified: !confirmed || tally.scope_unverified > 0,
            }
        })
        .collect();
    let (after, before) = window.utc();
    crate::inbox_coverage::evaluate(
        after,
        before,
        &evidence,
        filter.channel_id.is_some(),
        scan_reasons,
    )
    .map_err(|error| match error {
        crate::inbox_coverage::CoverageError::InvalidWindow => {
            ScanError::InvalidParams(error.to_string())
        }
        crate::inbox_coverage::CoverageError::InvalidRange => invalid_data(&error.to_string()),
    })
}

fn elapsed_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

/// Classify retained messages for one account and return the first page of a frozen snapshot.
pub(crate) fn list(
    store: &Store,
    request: &ListRequest,
    budgets: &Budgets,
) -> Result<Value, ScanError> {
    let started = Instant::now();
    let filter = &request.filter;
    let window = InboxWindow::from_filter(filter)?;
    // Read before any row so an exclusion added during the scan invalidates its cursors.
    let generation = exclusions_generation(store, &request.account_user_id)?;
    let scope_excluded = store.inbox_scope_excluded(
        &request.account_user_id,
        filter.guild_id.as_deref(),
        filter.channel_id.as_deref(),
    )?;
    let mut tally = if scope_excluded {
        Tally::default()
    } else {
        Scanner {
            store,
            request,
            window: &window,
            budgets,
            started,
            memberships: HashMap::new(),
            tally: Tally::default(),
        }
        .run()?
    };
    let scanned_at = Instant::now();
    tally.hits.sort_by_key(|hit| std::cmp::Reverse(hit.key));
    let rendered = render_hits(
        store,
        &request.account_user_id,
        &tally.hits,
        started + budgets.total_time,
    )?;
    let mut scan_reasons = Vec::new();
    if scope_excluded {
        scan_reasons.push("scope_excluded");
    }
    if tally.truncated.is_some() {
        scan_reasons.push("scan_budget_exhausted");
    }
    if tally.excluded > 0 {
        scan_reasons.push("account_exclusions_applied");
    }
    if request
        .refresh
        .as_ref()
        .is_some_and(|refresh| !refresh.failures.is_empty())
    {
        scan_reasons.push("refresh_failed");
    }
    let coverage = coverage(store, request, &window, &tally, &scan_reasons)?;
    let enriched_at = Instant::now();
    let refetch_channels: Vec<Value> = tally
        .channels
        .iter()
        .filter(|(_, channel)| channel.requiring_refetch > 0)
        .map(|(channel_id, channel)| {
            json!({"channel_id": channel_id, "messages_requiring_refetch": channel.requiring_refetch})
        })
        .collect();
    let evidence_channels = coverage["cached_history_total"].as_u64().unwrap_or(0) as usize;
    let channels_scanned = tally
        .channels
        .values()
        .filter(|channel| channel.known_metadata > 0)
        .count();
    let mut response = json!({
        "mentions": rendered.entries,
        "checked": {
            "channels_scanned": channels_scanned,
            "channels_skipped": evidence_channels.saturating_sub(channels_scanned),
            "source": if request.refresh.is_some() {"discord+cache"} else {"cache"},
            "messages_classified": tally.classified,
            "messages_with_known_metadata": tally.known_metadata,
            "messages_out_of_scope": tally.out_of_scope,
            "messages_scope_unverified": tally.scope_unverified,
            "messages_unresolved": tally.unresolved,
            "unresolved_reasons": tally.unresolved_reasons,
            "messages_requiring_refetch": tally.requiring_refetch,
            "refetch_channels_total": refetch_channels.len(),
            "refetch_channels": refetch_channels.into_iter().take(REFETCH_CHANNELS_LISTED).collect::<Vec<_>>(),
            "messages_prefiltered": tally.prefiltered,
            "messages_excluded": tally.excluded,
            "scope_excluded": scope_excluded,
            "account_exclusions_generation": generation,
            "rows_examined": tally.rows_examined,
            "rows_visited": tally.rows_visited,
            "scan_truncated": tally.truncated.is_some(),
            "truncated_reason": tally.truncated.map(Truncation::reason),
            "oldest_examined_message_id": tally.oldest_examined,
            "enrichment_truncated": rendered.unenriched > 0,
            "mentions_unenriched": rendered.unenriched,
            "response_truncated": false,
            "mentions_dropped": 0,
            "budgets": {
                "rows_examined": budgets.rows_examined,
                "rows_visited": budgets.rows_visited,
                "hits": budgets.hits,
                "time_ms": elapsed_ms(budgets.time),
                "total_time_ms": elapsed_ms(budgets.total_time),
                "response_bytes": budgets.max_response_bytes,
            },
            "refreshed_channels": request.refresh.as_ref().map(|refresh| &refresh.refreshed_channels),
            "refresh_failures": request.refresh.as_ref().map(|refresh| &refresh.failures),
        },
        "coverage": coverage,
        "snapshot_observed_at": discord_store::sqlite::now_iso(),
    });
    let dropped = fit_response(&mut response, budgets.max_response_bytes)?;
    if dropped > 0 {
        response["checked"]["response_truncated"] = json!(true);
        response["checked"]["mentions_dropped"] = json!(dropped);
        response["coverage"]["complete"] = json!(false);
        if let Some(reasons) = response["coverage"]["reasons"].as_array_mut() {
            reasons.push(json!("response_size_budget"));
        }
    }
    let snapshot_id = store.save_inbox_snapshot(
        &request.account_user_id,
        &snapshot_query(filter, request.replies_only),
        &response.to_string(),
    )?;
    response["snapshot_created_at"] = json!(store
        .inbox_snapshot_created_at(&snapshot_id)?
        .ok_or_else(|| invalid_data("saved inbox snapshot missing"))?);
    let page = snapshot_page(response, &snapshot_id, 0, filter.limit)?;
    let classify_time = scanned_at.duration_since(started);
    tracing::info!(
        kind = if request.replies_only {
            "replies"
        } else {
            "mentions"
        },
        rows_examined = tally.rows_examined,
        rows_visited = tally.rows_visited,
        hits = tally.hits.len(),
        unenriched = rendered.unenriched,
        dropped,
        truncated_reason = tally.truncated.map(Truncation::reason).unwrap_or("none"),
        candidates_ms = elapsed_ms(tally.store_time),
        classify_ms = elapsed_ms(classify_time.saturating_sub(tally.store_time)),
        enrich_ms = elapsed_ms(enriched_at.duration_since(scanned_at)),
        snapshot_ms = elapsed_ms(enriched_at.elapsed()),
        "inbox scan finished"
    );
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::types::Message;

    const BASE: u64 = 1_500_000_000_000_000_000;

    fn store() -> Store {
        Store::open_in_memory().unwrap()
    }

    fn insert(store: &Store, id: u64, extra: Value) {
        let mut value = json!({
            "id": id.to_string(), "channel_id": "200", "guild_id": "42",
            "author": {"id": "99"}, "content": "hello",
            "timestamp": "2026-10-07T08:30:00Z",
        });
        for (key, field) in extra.as_object().unwrap() {
            value[key] = field.clone();
        }
        let message: Message = serde_json::from_value(value).unwrap();
        store.insert_message(&message).unwrap();
    }

    fn request(filter: InboxFilter) -> ListRequest {
        ListRequest {
            account_user_id: "7".into(),
            filter: InboxFilter {
                limit: 100,
                ..filter
            },
            replies_only: false,
            channel_guild_confirmed: false,
            refresh: None,
        }
    }

    fn hit_ids(response: &Value) -> Vec<String> {
        response["mentions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["message"]["id"].as_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn cached_member_observation_enables_role_classification() {
        let store = store();
        insert(&store, BASE + 2, json!({"mention_roles": ["555"]}));
        insert(
            &store,
            BASE + 1,
            json!({"guild_id": "43", "mention_roles": ["556"]}),
        );
        store
            .save_member_observation("7", "42", &["555".into()], "2026-10-01T00:00:00Z")
            .unwrap();
        let response = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets::default(),
        )
        .unwrap();
        assert_eq!(hit_ids(&response), [(BASE + 2).to_string()]);
        let hit = &response["mentions"][0];
        assert_eq!(hit["matched_by"], "role");
        assert_eq!(hit["matched_role_ids"], json!(["555"]));
        assert_eq!(
            hit["classification_evidence"]["role_membership_observed_at"],
            "2026-10-01T00:00:00Z"
        );
        assert_eq!(response["checked"]["messages_unresolved"], 1);
        assert_eq!(
            response["checked"]["unresolved_reasons"]["role_membership_not_cached"],
            1
        );
    }

    #[test]
    fn known_empty_role_set_classifies_without_unresolved() {
        let store = store();
        insert(&store, BASE, json!({"mention_roles": ["555"]}));
        store
            .save_member_observation("7", "42", &[], "2026-10-01T00:00:00Z")
            .unwrap();
        let response = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets::default(),
        )
        .unwrap();
        assert!(hit_ids(&response).is_empty());
        assert_eq!(response["checked"]["messages_unresolved"], 0);
        assert_eq!(response["checked"]["messages_classified"], 1);
    }

    #[test]
    fn exclusions_remove_a_guilds_rows_and_are_reported() {
        let store = store();
        insert(
            &store,
            BASE + 3,
            json!({"guild_id": "66", "mentions": [{"id": "7"}]}),
        );
        insert(&store, BASE + 2, json!({"mentions": [{"id": "7"}]}));
        store
            .persist_account_exclusions("7", &["66".into()], &[], "2026-01-01")
            .unwrap();
        let response = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets::default(),
        )
        .unwrap();
        assert_eq!(hit_ids(&response), [(BASE + 2).to_string()]);
        assert_eq!(response["checked"]["messages_excluded"], 1);
        assert_eq!(response["checked"]["rows_examined"], 1);
        assert!(response["coverage"]["reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("account_exclusions_applied")));
        let scoped = list(
            &store,
            &request(InboxFilter {
                guild_id: Some("66".into()),
                ..InboxFilter::default()
            }),
            &Budgets::default(),
        )
        .unwrap();
        assert!(hit_ids(&scoped).is_empty());
        assert_eq!(scoped["checked"]["scope_excluded"], true);
        assert_eq!(scoped["checked"]["rows_visited"], 0);
        assert_eq!(scoped["coverage"]["complete"], false);
    }

    #[test]
    fn row_budget_truncates_with_newest_hits_and_honest_counters() {
        let store = store();
        for offset in 0..10 {
            insert(&store, BASE + offset, json!({"mentions": [{"id": "7"}]}));
        }
        let budgets = Budgets {
            rows_examined: 4,
            batch_rows: 3,
            ..Budgets::default()
        };
        let response = list(&store, &request(InboxFilter::default()), &budgets).unwrap();
        assert_eq!(
            hit_ids(&response),
            (6..10)
                .rev()
                .map(|offset| (BASE + offset).to_string())
                .collect::<Vec<_>>()
        );
        let checked = &response["checked"];
        assert_eq!(checked["scan_truncated"], true);
        assert_eq!(checked["truncated_reason"], "rows_budget");
        assert_eq!(checked["rows_examined"], 4);
        assert_eq!(checked["messages_classified"], 4);
        assert_eq!(
            checked["oldest_examined_message_id"],
            (BASE + 6).to_string()
        );
        assert_eq!(response["coverage"]["complete"], false);
        assert!(response["coverage"]["reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("scan_budget_exhausted")));
    }

    #[test]
    fn hits_and_time_budgets_truncate() {
        let store = store();
        for offset in 0..5 {
            insert(&store, BASE + offset, json!({"mentions": [{"id": "7"}]}));
        }
        let hits = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets {
                hits: 2,
                ..Budgets::default()
            },
        )
        .unwrap();
        assert_eq!(hit_ids(&hits).len(), 2);
        assert_eq!(hits["checked"]["truncated_reason"], "hits_budget");
        let exact = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets {
                hits: 5,
                ..Budgets::default()
            },
        )
        .unwrap();
        assert_eq!(exact["checked"]["scan_truncated"], false);
        let time = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets {
                time: Duration::ZERO,
                ..Budgets::default()
            },
        )
        .unwrap();
        assert_eq!(time["checked"]["truncated_reason"], "time_budget");
        assert_eq!(time["checked"]["messages_classified"], 0);
    }

    #[test]
    fn prefiltered_noise_counts_as_classified_without_parsing() {
        let store = store();
        insert(&store, BASE + 1, json!({}));
        insert(&store, BASE, json!({"mentions": [{"id": "7"}]}));
        let response = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets::default(),
        )
        .unwrap();
        assert_eq!(hit_ids(&response), [BASE.to_string()]);
        assert_eq!(response["checked"]["messages_prefiltered"], 1);
        assert_eq!(response["checked"]["messages_classified"], 2);
        assert_eq!(response["checked"]["messages_with_known_metadata"], 2);
    }

    #[test]
    fn window_boundaries_stay_inclusive_and_exact_with_real_snowflakes() {
        let store = store();
        let at = |text: &str| {
            let millis = DateTime::parse_from_rfc3339(text)
                .unwrap()
                .timestamp_millis();
            ((millis - 1_420_070_400_000) as u64) << 22
        };
        for text in [
            "2026-09-30T09:05:16.668Z",
            "2026-09-30T09:05:16.669Z",
            "2026-09-30T09:05:17.000Z",
            "2026-09-30T09:05:17.001Z",
        ] {
            insert(
                &store,
                at(text) + 1,
                json!({"timestamp": text, "mentions": [{"id": "7"}]}),
            );
        }
        let response = list(
            &store,
            &request(InboxFilter {
                after: Some("2026-09-30T09:05:16.669Z".into()),
                before: Some("2026-09-30T18:05:17+09:00".into()),
                ..InboxFilter::default()
            }),
            &Budgets::default(),
        )
        .unwrap();
        assert_eq!(
            hit_ids(&response),
            [
                (at("2026-09-30T09:05:17.000Z") + 1).to_string(),
                (at("2026-09-30T09:05:16.669Z") + 1).to_string()
            ]
        );
        assert_eq!(response["checked"]["messages_classified"], 2);
    }

    #[test]
    fn excluded_rows_use_neither_the_visit_budget_nor_hide_older_hits() {
        let store = store();
        insert(&store, BASE, json!({"mentions": [{"id": "7"}]}));
        for offset in 1..=300 {
            insert(
                &store,
                BASE + offset,
                json!({"guild_id": "66", "mentions": [{"id": "7"}]}),
            );
        }
        store
            .persist_account_exclusions("7", &["66".into()], &[], "2026-01-01")
            .unwrap();
        let budgets = Budgets {
            rows_visited: 10,
            batch_rows: 5,
            ..Budgets::default()
        };
        let response = list(&store, &request(InboxFilter::default()), &budgets).unwrap();
        assert_eq!(hit_ids(&response), [BASE.to_string()]);
        assert_eq!(response["checked"]["scan_truncated"], false);
        assert_eq!(response["checked"]["rows_visited"], 1);
        assert_eq!(response["checked"]["messages_excluded"], 300);
    }

    #[test]
    fn cursors_saved_before_a_new_exclusion_are_rejected() {
        let store = store();
        for offset in 0..3 {
            insert(&store, BASE + offset, json!({"mentions": [{"id": "7"}]}));
        }
        let filter = InboxFilter {
            limit: 1,
            ..InboxFilter::default()
        };
        let mut first_request = request(InboxFilter::default());
        first_request.filter.limit = 1;
        let first = list(&store, &first_request, &Budgets::default()).unwrap();
        let cursor = first["next_cursor"].as_str().unwrap().to_owned();
        assert!(resume(&store, "7", &filter, false, &cursor).is_ok());
        store
            .persist_account_exclusions("7", &["42".into()], &[], "2026-01-01")
            .unwrap();
        match resume(&store, "7", &filter, false, &cursor) {
            Err(ScanError::InvalidParams(message)) => {
                assert!(message.contains("exclusions"), "{message}")
            }
            other => panic!("stale cursor accepted: {other:?}"),
        }
    }

    #[test]
    fn enrichment_stops_at_the_total_deadline_and_is_reported() {
        let store = store();
        for offset in 0..3 {
            insert(&store, BASE + offset, json!({"mentions": [{"id": "7"}]}));
        }
        let response = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets {
                total_time: Duration::ZERO,
                ..Budgets::default()
            },
        )
        .unwrap();
        assert_eq!(hit_ids(&response).len(), 3);
        assert_eq!(response["checked"]["scan_truncated"], false);
        assert_eq!(response["checked"]["enrichment_truncated"], true);
        assert_eq!(response["checked"]["mentions_unenriched"], 3);
        let hit = &response["mentions"][0];
        assert_eq!(hit["enriched"], false);
        assert_eq!(hit["matched_by"], "direct");
        assert_eq!(hit["read_status"], "unknown");
        assert_eq!(hit["read_status_reason"], "enrichment_time_budget");
        assert!(hit["workflow"].is_null());
        let complete = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets::default(),
        )
        .unwrap();
        assert_eq!(complete["checked"]["enrichment_truncated"], false);
        assert_eq!(complete["mentions"][0]["enriched"], true);
    }

    #[test]
    fn oversized_responses_drop_the_oldest_hits_and_report_it() {
        let store = store();
        for offset in 0..20 {
            insert(
                &store,
                BASE + offset,
                json!({"content": "x".repeat(1_000), "mentions": [{"id": "7"}]}),
            );
        }
        let budgets = Budgets {
            max_response_bytes: 16 * 1024,
            ..Budgets::default()
        };
        let mut paged = request(InboxFilter::default());
        paged.filter.limit = 100;
        let response = list(&store, &paged, &budgets).unwrap();
        let kept = hit_ids(&response);
        assert!(!kept.is_empty() && kept.len() < 20, "{}", kept.len());
        assert_eq!(kept[0], (BASE + 19).to_string());
        let checked = &response["checked"];
        assert_eq!(checked["response_truncated"], true);
        assert_eq!(
            checked["mentions_dropped"].as_u64().unwrap() as usize + kept.len(),
            20
        );
        assert_eq!(response["coverage"]["complete"], false);
        assert!(response["coverage"]["reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("response_size_budget")));
        let snapshot = store
            .load_inbox_snapshot(response["snapshot_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert!(snapshot.response_json.len() <= 16 * 1024);
    }

    #[test]
    fn replies_proven_by_the_cached_target_report_that_evidence() {
        let store = store();
        insert(&store, BASE, json!({"author": {"id": "7"}}));
        insert(
            &store,
            BASE + 1,
            json!({"message_reference": {"message_id": BASE.to_string()}}),
        );
        let mut replies = request(InboxFilter::default());
        replies.replies_only = true;
        let response = list(&store, &replies, &Budgets::default()).unwrap();
        assert_eq!(hit_ids(&response), [(BASE + 1).to_string()]);
        let hit = &response["mentions"][0];
        assert!(hit["message"]["reply_to"]["referenced"].is_null());
        let evidence = &hit["classification_evidence"];
        assert_eq!(evidence["reply_target_author_id"], "7");
        assert_eq!(evidence["reply_target_author_source"], "cached_target_row");
    }

    #[test]
    fn reply_targets_must_match_the_reference_and_its_channel() {
        let store = store();
        insert(&store, BASE, json!({"author": {"id": "7"}}));
        insert(
            &store,
            BASE + 1,
            json!({"message_reference": {"message_id": BASE.to_string(), "channel_id": "201"}}),
        );
        insert(
            &store,
            BASE + 2,
            json!({
                "message_reference": {"message_id": "404"},
                "referenced_message": {
                    "id": "405", "channel_id": "200", "author": {"id": "7"},
                    "content": "", "timestamp": "2026-10-07T08:00:00Z"
                }
            }),
        );
        let mut replies = request(InboxFilter::default());
        replies.replies_only = true;
        let response = list(&store, &replies, &Budgets::default()).unwrap();
        assert!(hit_ids(&response).is_empty());
        assert_eq!(
            response["checked"]["unresolved_reasons"]["reply_target_not_cached"],
            2
        );
    }

    #[test]
    fn page_fields_stay_within_the_response_budget() {
        let store = store();
        for offset in 0..20 {
            insert(
                &store,
                BASE + offset,
                json!({"content": "x".repeat(1_000), "mentions": [{"id": "7"}]}),
            );
        }
        let max = 16 * 1024;
        let response = list(
            &store,
            &request(InboxFilter::default()),
            &Budgets {
                max_response_bytes: max,
                ..Budgets::default()
            },
        )
        .unwrap();
        assert!(serde_json::to_vec(&response).unwrap().len() <= max);
        assert!(
            response["checked"]["channels_skipped"].as_u64().is_some(),
            "{}",
            response["checked"]
        );
    }
}
