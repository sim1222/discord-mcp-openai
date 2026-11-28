//! Bounded newest-first walks over cached messages that may belong to an account's inbox.
//!
//! A walk visits every retained row whose timestamp may lie inside the requested window,
//! in descending message-ID order, a bounded batch at a time. Rows excluded for the account
//! are skipped in SQL before any limit applies, and the remaining rows are labelled in SQL
//! so callers only parse metadata that can possibly match the account.

use std::collections::HashMap;

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rusqlite::{params, types::ValueRef};

use super::{Store, StoreError};

const DISCORD_EPOCH_MILLIS: i64 = 1_420_070_400_000;
const SEQUENCE_BITS: u64 = (1 << 22) - 1;
const KEY_CEILING: &str = "99999999999999999999";
const KEY: &str = "substr('00000000000000000000'||m.id,-20)";
/// Separate guild and channel probes so each uses the whole `account_exclusions` key.
const NOT_EXCLUDED: &str =
    "(NOT EXISTS(SELECT 1 FROM account_exclusions e WHERE e.account_user_id=?5
    AND e.id_kind='guild' AND e.id=COALESCE(m.guild_id,c.guild_id))
  AND NOT EXISTS(SELECT 1 FROM account_exclusions e WHERE e.account_user_id=?5
    AND e.id_kind='channel' AND e.id IN (m.channel_id,c.parent_id)))";
/// Excluded index entries one batch call may skip before returning to its caller.
const MAX_SKIPPED_PER_BATCH: usize = 50_000;
/// Chunk statements one batch call may issue before returning to its caller.
const MAX_CHUNKS_PER_BATCH: usize = 64;

/// What an inbox walk should visit.
#[derive(Debug, Clone)]
pub struct InboxScanQuery {
    /// The account whose exclusions apply and whose ID marks direct mentions.
    pub account_user_id: String,
    /// Restrict the walk to one server (ignored when `channel_id` is set).
    pub guild_id: Option<String>,
    /// Restrict the walk to one channel.
    pub channel_id: Option<String>,
    /// Only rows carrying a reply reference can match.
    pub replies_only: bool,
    /// Inclusive window; returned rows may still fall outside and must be rechecked.
    pub after: Option<DateTime<Utc>>,
    pub before: Option<DateTime<Utc>>,
    /// Larger metadata documents are reported as unavailable instead of returned.
    pub max_metadata_bytes: u32,
}

/// The cached evidence for one visited row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboxRowContent {
    /// Well-formed available metadata without any marker that could classify it.
    NoMatchPossible,
    /// Metadata is missing or too large to evaluate; the message needs a refetch.
    MetadataUnavailable,
    /// Metadata to classify, with the cached author of the referenced message if any.
    Metadata {
        json: String,
        reply_author_id: Option<String>,
    },
}

/// One visited row that may lie inside the window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxCandidateRow {
    pub id: String,
    pub channel_id: String,
    pub guild_id: Option<String>,
    pub channel_kind: Option<u8>,
    pub timestamp: String,
    pub content: InboxRowContent,
}

/// One bounded step of a walk.
#[derive(Debug, Default)]
pub struct InboxBatch {
    pub rows: Vec<InboxCandidateRow>,
    /// Non-excluded index entries read, including rows provably outside the window.
    pub visited: usize,
    /// Excluded rows skipped inside the window's snowflake ID range or in the residual
    /// timestamp walk; a lower bound once one call has skipped 50,000.
    pub excluded: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// IDs above the window whose timestamps may still fall inside it.
    Newer,
    /// IDs inside the window's snowflake range.
    Window,
    /// IDs below the window whose timestamps may still fall inside it.
    Older,
    Done,
}

/// Resumable position of a newest-first inbox walk.
#[derive(Debug, Clone)]
pub struct InboxCandidateScan {
    query: InboxScanQuery,
    lower_key: Option<String>,
    upper_key: Option<String>,
    phase: Phase,
    cursor: String,
}

fn key(id: u64) -> String {
    format!("{id:020}")
}

fn snowflake_millis(time: DateTime<Utc>) -> Option<u64> {
    let millis = time.timestamp_millis().checked_sub(DISCORD_EPOCH_MILLIS)?;
    u64::try_from(millis)
        .ok()
        .filter(|millis| *millis <= u64::MAX >> 22)
}

fn canonical(id: &str) -> bool {
    id.parse::<u64>()
        .is_ok_and(|number| number > 0 && number.to_string() == id)
}

impl InboxCandidateScan {
    /// Start a walk at the newest row that may lie inside the window.
    pub fn new(query: InboxScanQuery) -> Result<Self, StoreError> {
        for id in std::iter::once(query.account_user_id.as_str())
            .chain(query.guild_id.as_deref())
            .chain(query.channel_id.as_deref())
        {
            if !canonical(id) {
                return Err(StoreError::Data(
                    "inbox scan IDs must be canonical positive snowflakes".into(),
                ));
            }
        }
        let lower_key = match query.after {
            None => None,
            Some(after) => match snowflake_millis(after) {
                Some(millis) => Some(key(millis << 22)),
                None if after.timestamp_millis() < DISCORD_EPOCH_MILLIS => None,
                None => Some(KEY_CEILING.to_owned()),
            },
        };
        let upper_key = match query.before {
            None => None,
            Some(before) => match snowflake_millis(before) {
                Some(millis) => Some(key((millis << 22) | SEQUENCE_BITS)),
                None if before.timestamp_millis() < DISCORD_EPOCH_MILLIS => Some(key(0)),
                None => None,
            },
        };
        let (phase, cursor) = match &upper_key {
            Some(_) => (Phase::Newer, KEY_CEILING.to_owned()),
            None => (Phase::Window, KEY_CEILING.to_owned()),
        };
        Ok(Self {
            query,
            lower_key,
            upper_key,
            phase,
            cursor,
        })
    }

    /// True once every row that may lie inside the window has been returned.
    pub fn is_finished(&self) -> bool {
        self.phase == Phase::Done
    }

    fn advance(&mut self) {
        let (phase, cursor) = match self.phase {
            Phase::Newer => (
                Phase::Window,
                self.upper_key
                    .as_deref()
                    .map(|upper| {
                        upper
                            .parse::<u64>()
                            .ok()
                            .and_then(|upper| upper.checked_add(1))
                            .map_or_else(|| KEY_CEILING.to_owned(), key)
                    })
                    .unwrap_or_else(|| KEY_CEILING.to_owned()),
            ),
            Phase::Window => match &self.lower_key {
                Some(lower) if lower.as_str() > key(0).as_str() => (Phase::Older, lower.clone()),
                _ => (Phase::Done, String::new()),
            },
            Phase::Older | Phase::Done => (Phase::Done, String::new()),
        };
        self.phase = phase;
        self.cursor = cursor;
    }

    fn scope_sql(&self) -> (&'static str, &'static str) {
        if self.query.channel_id.is_some() {
            ("messages_channel_recent_idx", " AND m.channel_id=?4")
        } else if self.query.guild_id.is_some() {
            ("messages_guild_recent_idx", " AND m.guild_id=?4")
        } else {
            ("messages_recent_idx", "")
        }
    }

    /// Count and oldest key of the next `?3` index entries of a key-ordered phase, index only.
    fn chunk_sql(&self) -> String {
        let (index, scope) = self.scope_sql();
        let floor = if self.phase == Phase::Newer {
            ">"
        } else {
            ">="
        };
        format!(
            "SELECT count(*),min(k) FROM (SELECT {KEY} AS k FROM messages m INDEXED BY {index}
             WHERE {KEY}<?1 AND {KEY}{floor}?2{scope} ORDER BY {KEY} DESC LIMIT ?3)"
        )
    }

    fn sql(&self) -> String {
        let markers = if self.query.replies_only {
            "instr(m.message_json,'\"reply_to\":')=0".to_owned()
        } else {
            "instr(m.message_json,'\"id\":\"'||?5||'\"')=0
             AND instr(m.message_json,'\"mention_everyone\":true')=0
             AND instr(m.message_json,'\"mention_roles\":')=0
             AND instr(m.message_json,'\"reply_to\":')=0
             AND COALESCE(w.kind,-1) NOT IN (1,3)"
                .to_owned()
        };
        let (index, scope) = self.scope_sql();
        // Every phase skips excluded rows before the limit: key-ordered phases count them from
        // the index, the residual walk with a separate bounded count.
        let (in_window, source) = match self.phase {
            // Key-ordered phases read `[?2, ?1)`, where `?2` is the oldest key of the chunk.
            Phase::Newer => (
                "julianday(m.timestamp) IS NULL OR julianday(m.timestamp)<=julianday(?7)+1.0/86400",
                format!(
                    "messages m INDEXED BY {index} LEFT JOIN channels c ON c.id=m.channel_id
                 WHERE {KEY}<?1 AND {KEY}>=?2{scope} AND {NOT_EXCLUDED}"
                ),
            ),
            Phase::Window => (
                "1",
                format!(
                    "messages m INDEXED BY {index} LEFT JOIN channels c ON c.id=m.channel_id
                 WHERE {KEY}<?1 AND {KEY}>=?2{scope} AND {NOT_EXCLUDED}"
                ),
            ),
            Phase::Older => ("1", self.residual_source(scope, NOT_EXCLUDED)),
            Phase::Done => return String::new(),
        };
        // The walk is not flattened (it has a LIMIT), so each flag is computed once per row
        // and rows outside the window never have their metadata read.
        format!(
            "WITH walk AS (
               SELECT m.rowid AS rid, COALESCE(m.guild_id,c.guild_id) AS guild_id, c.kind AS kind,
                 ({in_window}) AS in_window
               FROM {source} ORDER BY {KEY} DESC LIMIT ?3)
             SELECT m.id,m.channel_id,w.guild_id,w.kind,m.timestamp,w.in_window,
               CASE WHEN NOT w.in_window THEN 3
                 WHEN m.message_json IS NULL OR length(CAST(m.message_json AS BLOB))>?6 THEN 2
                 WHEN substr(m.message_json,instr(m.message_json,'\"metadata_state\":'),28)='\"metadata_state\":\"available\"'
                   AND {markers} THEN 0
                 ELSE 1 END AS disposition,
               CASE WHEN w.in_window THEN m.message_json END,
               CASE WHEN w.in_window AND instr(m.message_json,'\"reply_to\":')>0
                 AND length(CAST(m.message_json AS BLOB))<=?6 AND json_valid(m.message_json)
                 THEN (SELECT r.author_id FROM messages r WHERE r.id=json_extract(m.message_json,'$.reply_to.message_id')
                   AND r.channel_id=m.channel_id) END
             FROM walk w JOIN messages m ON m.rowid=w.rid"
        )
    }

    /// Rows below the window's key range whose timestamps may still fall inside it, in `[?2, ?1)`
    /// when `?2` is bound, filtered by `exclusion`.
    fn residual_source(&self, scope: &str, exclusion: &str) -> String {
        format!(
            "messages m INDEXED BY messages_timestamp_idx LEFT JOIN channels c ON c.id=m.channel_id
             WHERE m.timestamp>=?9 AND {KEY}<?1 AND (?2 IS NULL OR {KEY}>=?2){scope}
               AND (julianday(m.timestamp) IS NULL OR julianday(m.timestamp)>=julianday(?8)-1.0/86400)
               AND {exclusion}"
        )
    }

    /// Excluded residual rows in `[?2, ?1)`, counted up to `?3`.
    fn residual_excluded_sql(&self) -> String {
        let (_, scope) = self.scope_sql();
        let source = self.residual_source(scope, &format!("NOT {NOT_EXCLUDED}"));
        format!("SELECT count(*) FROM (SELECT 1 FROM {source} LIMIT ?3)")
    }
}

fn rfc3339(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

/// One row read by a walk statement.
struct Visited {
    in_window: bool,
    row: InboxCandidateRow,
}

fn decode_row(row: &rusqlite::Row<'_>) -> Result<Visited, StoreError> {
    let kind: Option<i64> = row.get(3)?;
    let in_window: bool = row.get(5)?;
    let disposition: i64 = row.get(6)?;
    let content = match disposition {
        0 => InboxRowContent::NoMatchPossible,
        2 => InboxRowContent::MetadataUnavailable,
        _ => match row.get_ref(7)? {
            ValueRef::Text(text) => InboxRowContent::Metadata {
                json: String::from_utf8_lossy(text).into_owned(),
                reply_author_id: row.get(8)?,
            },
            _ => InboxRowContent::MetadataUnavailable,
        },
    };
    Ok(Visited {
        in_window,
        row: InboxCandidateRow {
            id: row.get(0)?,
            channel_id: row.get(1)?,
            guild_id: row.get(2)?,
            channel_kind: kind.and_then(|kind| u8::try_from(kind).ok()),
            timestamp: row.get(4)?,
            content,
        },
    })
}

/// Newest-first bounded reads of rows that may match an account's inbox.
pub trait InboxCandidateReader {
    /// Return the next batch of at most `limit` visited rows and advance `scan`.
    fn next_inbox_batch(
        &self,
        scan: &mut InboxCandidateScan,
        limit: u32,
    ) -> Result<InboxBatch, StoreError>;
}

/// One chunk of a key-ordered phase: how many index entries it holds and its oldest key.
struct Chunk {
    entries: usize,
    oldest: String,
}

impl InboxCandidateScan {
    fn phase_floor(&self) -> String {
        match self.phase {
            Phase::Newer => self.upper_key.clone(),
            _ => self.lower_key.clone(),
        }
        .unwrap_or_else(|| key(0))
    }

    fn scope_value(&self) -> Option<String> {
        self.query
            .channel_id
            .clone()
            .or_else(|| self.query.guild_id.clone())
    }

    fn next_chunk(
        &self,
        conn: &rusqlite::Connection,
        limit: u32,
    ) -> Result<Option<Chunk>, StoreError> {
        let mut statement = conn.prepare_cached(&self.chunk_sql())?;
        statement.raw_bind_parameter(1, &self.cursor)?;
        statement.raw_bind_parameter(2, self.phase_floor())?;
        statement.raw_bind_parameter(3, i64::from(limit))?;
        if let Some(scope) = self.scope_value() {
            statement.raw_bind_parameter(4, scope)?;
        }
        let mut rows = statement.raw_query();
        let row = rows
            .next()?
            .ok_or_else(|| StoreError::Data("inbox chunk query returned no row".into()))?;
        let entries: i64 = row.get(0)?;
        let oldest: Option<String> = row.get(1)?;
        Ok(oldest.filter(|_| entries > 0).map(|oldest| Chunk {
            entries: entries as usize,
            oldest,
        }))
    }

    /// Visit the rows between `floor` and the cursor, or (residual phase) the next `limit` rows.
    fn read_rows(
        &self,
        conn: &rusqlite::Connection,
        floor: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Visited>, StoreError> {
        let mut statement = conn.prepare_cached(&self.sql())?;
        self.bind(&mut statement, floor, limit)?;
        let mut rows = statement.raw_query();
        let mut visited = Vec::new();
        while let Some(row) = rows.next()? {
            visited.push(decode_row(row)?);
        }
        visited.sort_by_key(|visited| std::cmp::Reverse(key_of(&visited.row.id)));
        Ok(visited)
    }

    /// Excluded residual rows between `floor` (or the bottom) and the cursor, up to `cap`.
    fn residual_excluded(
        &self,
        conn: &rusqlite::Connection,
        floor: Option<&str>,
        cap: usize,
    ) -> Result<usize, StoreError> {
        let mut statement = conn.prepare_cached(&self.residual_excluded_sql())?;
        self.bind(&mut statement, floor, cap as u32)?;
        let mut rows = statement.raw_query();
        let row = rows
            .next()?
            .ok_or_else(|| StoreError::Data("inbox exclusion count returned no row".into()))?;
        Ok(row.get::<_, i64>(0)? as usize)
    }

    fn bind(
        &self,
        statement: &mut rusqlite::CachedStatement<'_>,
        floor: Option<&str>,
        limit: u32,
    ) -> Result<(), StoreError> {
        let bindings: [(usize, Option<rusqlite::types::Value>); 9] = [
            (1, Some(self.cursor.clone().into())),
            (2, floor.map(|floor| floor.to_owned().into())),
            (3, Some(i64::from(limit).into())),
            (4, self.scope_value().map(Into::into)),
            (5, Some(self.query.account_user_id.clone().into())),
            (6, Some(i64::from(self.query.max_metadata_bytes).into())),
            (7, self.query.before.map(|before| rfc3339(before).into())),
            (8, self.query.after.map(|after| rfc3339(after).into())),
            (
                9,
                self.query.after.map(|after| {
                    (after - Duration::days(2))
                        .format("%Y-%m-%d")
                        .to_string()
                        .into()
                }),
            ),
        ];
        let used = statement.parameter_count();
        for (index, value) in bindings {
            if let Some(value) = value.filter(|_| index <= used) {
                statement.raw_bind_parameter(index, value)?;
            }
        }
        Ok(())
    }
}

impl InboxCandidateReader for Store {
    fn next_inbox_batch(
        &self,
        scan: &mut InboxCandidateScan,
        limit: u32,
    ) -> Result<InboxBatch, StoreError> {
        let limit = limit.clamp(1, 10_000);
        let mut batch = InboxBatch::default();
        let (mut skipped, mut chunks) = (0, 0);
        while batch.visited == 0
            && skipped < MAX_SKIPPED_PER_BATCH
            && chunks < MAX_CHUNKS_PER_BATCH
            && !scan.is_finished()
        {
            chunks += 1;
            // A read lease is one read transaction, so counting a chunk and reading its rows
            // observe the same database state.
            let conn = self.reader()?;
            let read: &rusqlite::Connection = &conn;
            let visited = if scan.phase == Phase::Older {
                let visited = scan.read_rows(read, None, limit)?;
                let floor = visited
                    .last()
                    .filter(|_| visited.len() == limit as usize)
                    .map(|oldest| key_of(&oldest.row.id));
                let excluded = scan.residual_excluded(
                    read,
                    floor.as_deref(),
                    MAX_SKIPPED_PER_BATCH - skipped,
                )?;
                skipped += excluded;
                batch.excluded += excluded;
                match floor {
                    Some(floor) => scan.cursor = floor,
                    None => scan.advance(),
                }
                visited
            } else {
                let Some(chunk) = scan.next_chunk(read, limit)? else {
                    scan.advance();
                    continue;
                };
                let visited = scan.read_rows(read, Some(&chunk.oldest), limit)?;
                let excluded = chunk.entries.saturating_sub(visited.len());
                skipped += excluded;
                if scan.phase == Phase::Window {
                    batch.excluded += excluded;
                }
                if chunk.entries < limit as usize {
                    scan.advance();
                } else {
                    scan.cursor = chunk.oldest;
                }
                visited
            };
            drop(conn);
            for visited in visited {
                batch.visited += 1;
                if visited.in_window {
                    batch.rows.push(visited.row);
                }
            }
        }
        Ok(batch)
    }
}

fn key_of(id: &str) -> String {
    format!("{id:0>20}")
}

impl Store {
    /// True when the requested guild or channel (or the channel's parent or guild) is excluded.
    pub fn inbox_scope_excluded(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
    ) -> Result<bool, StoreError> {
        Ok(self.reader()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM account_exclusions e LEFT JOIN channels c ON c.id=?3
             WHERE e.account_user_id=?1 AND (
               (e.id_kind='guild' AND (e.id=?2 OR e.id=c.guild_id))
               OR (e.id_kind='channel' AND (e.id=?3 OR e.id=c.parent_id))))",
            params![user, guild, channel],
            |row| row.get(0),
        )?)
    }

    /// Confirmed coverage intervals for each requested channel, in one cache read that stops
    /// at this handle's limit.
    pub fn inbox_coverage_ranges(
        &self,
        channels: &[String],
    ) -> Result<HashMap<String, Vec<(String, String)>>, StoreError> {
        let conn = self.reader()?;
        let mut statement = conn.prepare_cached(
            "SELECT from_id,to_id FROM coverage WHERE channel_id=?1 ORDER BY CAST(from_id AS INTEGER)",
        )?;
        let mut ranges = HashMap::with_capacity(channels.len());
        for channel in channels {
            // Each statement is too short for the interrupt check inside SQLite.
            if self.limit().exceeded() {
                return Err(StoreError::DeadlineExceeded);
            }
            let rows = statement
                .query_map([channel], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?;
            ranges.insert(channel.clone(), rows);
        }
        Ok(ranges)
    }

    /// Listed channels of a guild that are not excluded, most recently active first.
    pub fn inbox_guild_channels(
        &self,
        user: &str,
        guild: &str,
        limit: u32,
    ) -> Result<Vec<String>, StoreError> {
        let conn = self.reader()?;
        let mut statement = conn.prepare(
            "SELECT c.id FROM channels c LEFT JOIN channel_sync s ON s.channel_id=c.id
             WHERE c.guild_id=?2 AND NOT EXISTS(SELECT 1 FROM account_exclusions e
               WHERE e.account_user_id=?1 AND ((e.id_kind='guild' AND e.id=c.guild_id)
                 OR (e.id_kind='channel' AND (e.id=c.id OR e.id=c.parent_id))))
             ORDER BY substr('00000000000000000000'||COALESCE(s.last_message_id,c.last_message_id,'0'),-20) DESC,
               substr('00000000000000000000'||c.id,-20) DESC
             LIMIT ?3",
        )?;
        let rows = statement
            .query_map(params![user, guild, limit], |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::types::{Channel, Message};
    use serde_json::json;

    fn time(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text).unwrap().to_utc()
    }

    fn snowflake(text: &str) -> u64 {
        ((time(text).timestamp_millis() - DISCORD_EPOCH_MILLIS) as u64) << 22
    }

    fn query() -> InboxScanQuery {
        InboxScanQuery {
            account_user_id: "7".into(),
            guild_id: None,
            channel_id: None,
            replies_only: false,
            after: None,
            before: None,
            max_metadata_bytes: 65_536,
        }
    }

    fn insert(store: &Store, value: serde_json::Value) {
        let mut value = value;
        if value.get("channel_id").is_none() {
            value["channel_id"] = json!("200");
        }
        if value.get("author").is_none() {
            value["author"] = json!({"id":"99"});
        }
        if value.get("timestamp").is_none() {
            value["timestamp"] = json!("2026-10-07T08:30:00Z");
        }
        let message: Message = serde_json::from_value(value).unwrap();
        store.insert_message(&message).unwrap();
    }

    fn walk(store: &Store, query: InboxScanQuery, limit: u32) -> Vec<InboxCandidateRow> {
        walk_counting(store, query, limit).0
    }

    /// Visited rows and the total excluded rows skipped by the walk.
    fn walk_counting(
        store: &Store,
        query: InboxScanQuery,
        limit: u32,
    ) -> (Vec<InboxCandidateRow>, usize) {
        let mut scan = InboxCandidateScan::new(query).unwrap();
        let mut rows = Vec::new();
        let mut excluded = 0;
        while !scan.is_finished() {
            let batch = store.next_inbox_batch(&mut scan, limit).unwrap();
            assert!(batch.visited <= limit as usize);
            rows.extend(batch.rows);
            excluded += batch.excluded;
        }
        (rows, excluded)
    }

    fn plan(store: &Store, sql: &str) -> Vec<String> {
        let conn = store.conn.lock().unwrap();
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let mut rows = statement.raw_query();
        let mut plan = Vec::new();
        while let Some(row) = rows.next().unwrap() {
            plan.push(row.get::<_, String>(3).unwrap());
        }
        plan
    }

    fn ids(rows: &[InboxCandidateRow]) -> Vec<&str> {
        rows.iter().map(|row| row.id.as_str()).collect()
    }

    #[test]
    fn walk_is_newest_first_across_batches_and_numeric_id_lengths() {
        let store = Store::open_in_memory().unwrap();
        for id in ["9", "10", "100", "18446744073709551615"] {
            insert(&store, json!({"id":id}));
        }
        let rows = walk(&store, query(), 1);
        assert_eq!(ids(&rows), ["18446744073709551615", "100", "10", "9"]);
    }

    #[test]
    fn prefilter_labels_noise_markers_and_unavailable_metadata() {
        let store = Store::open_in_memory().unwrap();
        insert(
            &store,
            json!({"id":"1","content":"noise mentioning \"id\":\"7\""}),
        );
        insert(&store, json!({"id":"2","mentions":[{"id":"7"}]}));
        insert(&store, json!({"id":"3","mention_everyone":true}));
        insert(&store, json!({"id":"4","mention_everyone":false}));
        insert(&store, json!({"id":"5","mention_roles":["555"]}));
        insert(
            &store,
            json!({"id":"6","message_reference":{"message_id":"1"}}),
        );
        insert(&store, json!({"id":"8","author":{"id":"7"}}));
        insert(&store, json!({"id":"9","channel_id":"300"}));
        insert(&store, json!({"id":"11"}));
        insert(&store, json!({"id":"12"}));
        store
            .upsert_channel(
                &serde_json::from_value::<Channel>(json!({"id":"300","type":1})).unwrap(),
            )
            .unwrap();
        {
            let conn = store.conn.lock().unwrap();
            conn.execute("UPDATE messages SET message_json=NULL WHERE id='11'", [])
                .unwrap();
            conn.execute(
                "UPDATE messages SET message_json=?1 WHERE id='12'",
                [format!(r#"{{"content":"{}"}}"#, "x".repeat(70_000))],
            )
            .unwrap();
        }
        let rows = walk(&store, query(), 100);
        let label = |id: &str| match &rows.iter().find(|row| row.id == id).unwrap().content {
            InboxRowContent::NoMatchPossible => "noise",
            InboxRowContent::MetadataUnavailable => "unavailable",
            InboxRowContent::Metadata { .. } => "metadata",
        };
        for (id, expected) in [
            ("1", "noise"),
            ("2", "metadata"),
            ("3", "metadata"),
            ("4", "noise"),
            ("5", "metadata"),
            ("6", "metadata"),
            ("8", "metadata"),
            ("9", "metadata"),
            ("11", "unavailable"),
            ("12", "unavailable"),
        ] {
            assert_eq!(label(id), expected, "row {id}");
        }
        let replies = walk(
            &store,
            InboxScanQuery {
                replies_only: true,
                ..query()
            },
            100,
        );
        let metadata: Vec<_> = replies
            .iter()
            .filter(|row| matches!(row.content, InboxRowContent::Metadata { .. }))
            .map(|row| row.id.as_str())
            .collect();
        assert_eq!(metadata, ["6"]);
    }

    #[test]
    fn reply_author_comes_from_the_cached_target_in_the_same_channel() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, json!({"id":"1","author":{"id":"7"}}));
        insert(
            &store,
            json!({"id":"5","channel_id":"201","author":{"id":"7"}}),
        );
        insert(
            &store,
            json!({"id":"2","message_reference":{"message_id":"1"}}),
        );
        insert(
            &store,
            json!({"id":"3","message_reference":{"message_id":"404"}}),
        );
        insert(
            &store,
            json!({"id":"6","message_reference":{"message_id":"5"}}),
        );
        let rows = walk(&store, query(), 10);
        let author = |id: &str| match &rows.iter().find(|row| row.id == id).unwrap().content {
            InboxRowContent::Metadata {
                reply_author_id, ..
            } => reply_author_id.clone(),
            _ => panic!("row {id} not metadata"),
        };
        assert_eq!(author("2").as_deref(), Some("7"));
        assert_eq!(author("3"), None);
        assert_eq!(author("6"), None);
    }

    #[test]
    fn exclusions_cover_guilds_channels_and_thread_parents() {
        let store = Store::open_in_memory().unwrap();
        store
            .upsert_channel(
                &serde_json::from_value::<Channel>(
                    json!({"id":"301","type":11,"guild_id":"40","parent_id":"300"}),
                )
                .unwrap(),
            )
            .unwrap();
        insert(
            &store,
            json!({"id":"1","guild_id":"41","mentions":[{"id":"7"}]}),
        );
        insert(&store, json!({"id":"2","channel_id":"300","guild_id":"40"}));
        insert(&store, json!({"id":"3","channel_id":"301","guild_id":"40"}));
        insert(&store, json!({"id":"4","channel_id":"302","guild_id":"40"}));
        store
            .persist_account_exclusions("7", &["41".into()], &["300".into()], "2026-01-01")
            .unwrap();
        let (rows, excluded) = walk_counting(&store, query(), 10);
        assert_eq!(ids(&rows), ["4"]);
        assert_eq!(excluded, 3);
        let (other, excluded) = walk_counting(
            &store,
            InboxScanQuery {
                account_user_id: "8".into(),
                ..query()
            },
            10,
        );
        assert_eq!(ids(&other), ["4", "3", "2", "1"]);
        assert_eq!(excluded, 0);
        assert!(store.inbox_scope_excluded("7", Some("41"), None).unwrap());
        assert!(store.inbox_scope_excluded("7", None, Some("301")).unwrap());
        assert!(!store.inbox_scope_excluded("7", None, Some("302")).unwrap());
        assert!(!store.inbox_scope_excluded("8", Some("41"), None).unwrap());
    }

    #[test]
    fn residual_walk_counts_excluded_rows_with_inconsistent_ids() {
        let store = Store::open_in_memory().unwrap();
        let inside = "2026-10-07T08:30:00Z";
        insert(
            &store,
            json!({"id":"3","guild_id":"41","timestamp":inside,"mentions":[{"id":"7"}]}),
        );
        insert(
            &store,
            json!({"id":"4","guild_id":"40","timestamp":inside,"mentions":[{"id":"7"}]}),
        );
        store
            .persist_account_exclusions("7", &["41".into()], &[], "2026-01-01")
            .unwrap();
        let (rows, excluded) = walk_counting(
            &store,
            InboxScanQuery {
                after: Some(time("2026-10-07T08:00:00Z")),
                before: Some(time("2026-10-07T09:00:00Z")),
                ..query()
            },
            10,
        );
        assert_eq!(ids(&rows), ["4"]);
        assert_eq!(excluded, 1);
    }

    #[test]
    fn residual_walk_skips_excluded_rows_before_its_limit_and_counts_them() {
        let store = Store::open_in_memory().unwrap();
        let inside = "2026-10-07T08:30:00Z";
        insert(
            &store,
            json!({"id":"5","guild_id":"40","timestamp":inside,"mentions":[{"id":"7"}]}),
        );
        for id in 10..310 {
            insert(
                &store,
                json!({"id":id.to_string(),"guild_id":"41","timestamp":inside,"mentions":[{"id":"7"}]}),
            );
        }
        store
            .persist_account_exclusions("7", &["41".into()], &[], "2026-01-01")
            .unwrap();
        let mut scan = InboxCandidateScan::new(InboxScanQuery {
            after: Some(time("2026-10-07T08:00:00Z")),
            before: Some(time("2026-10-07T09:00:00Z")),
            ..query()
        })
        .unwrap();
        let batch = store.next_inbox_batch(&mut scan, 3).unwrap();
        assert_eq!(ids(&batch.rows), ["5"]);
        assert_eq!(batch.visited, 1);
        assert_eq!(batch.excluded, 300);
        assert!(scan.is_finished());
    }

    #[test]
    fn excluded_rows_do_not_use_the_batch_limit_or_visited_count() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, json!({"id":"100","mentions":[{"id":"7"}]}));
        for id in 1_000..1_300 {
            insert(
                &store,
                json!({"id":id.to_string(),"guild_id":"41","mentions":[{"id":"7"}]}),
            );
        }
        store
            .persist_account_exclusions("7", &["41".into()], &[], "2026-01-01")
            .unwrap();
        let mut scan = InboxCandidateScan::new(query()).unwrap();
        let batch = store.next_inbox_batch(&mut scan, 10).unwrap();
        assert_eq!(ids(&batch.rows), ["100"]);
        assert_eq!(batch.visited, 1);
        assert_eq!(batch.excluded, 300);
    }

    #[test]
    fn window_bounds_skip_far_rows_but_keep_rows_with_inconsistent_ids() {
        let store = Store::open_in_memory().unwrap();
        let inside = "2026-10-07T08:30:00Z";
        let real_inside = snowflake(inside) + 5;
        let real_newer = snowflake("2026-10-20T00:00:00Z");
        let real_older = snowflake("2026-09-01T00:00:00Z");
        insert(
            &store,
            json!({"id":real_inside.to_string(),"timestamp":inside}),
        );
        insert(
            &store,
            json!({"id":real_newer.to_string(),"timestamp":"2026-10-20T00:00:00Z"}),
        );
        insert(
            &store,
            json!({"id":real_older.to_string(),"timestamp":"2026-09-01T00:00:00Z"}),
        );
        insert(
            &store,
            json!({"id":"3","timestamp":"2026-10-07T17:30:00+09:00"}),
        );
        insert(
            &store,
            json!({"id":"18446744073709551615","timestamp":inside}),
        );
        let rows = walk(
            &store,
            InboxScanQuery {
                after: Some(time("2026-10-07T08:00:00Z")),
                before: Some(time("2026-10-07T09:00:00Z")),
                ..query()
            },
            2,
        );
        assert_eq!(
            ids(&rows),
            [
                "18446744073709551615".to_owned(),
                real_inside.to_string(),
                "3".to_owned()
            ]
        );
        let open_after = walk(
            &store,
            InboxScanQuery {
                after: Some(time("2026-10-07T08:00:00Z")),
                ..query()
            },
            10,
        );
        assert_eq!(open_after.len(), 4);
        assert!(!ids(&open_after).contains(&real_older.to_string().as_str()));
    }

    #[test]
    fn scoped_walks_use_their_index_and_scope() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, json!({"id":"1","channel_id":"200","guild_id":"40"}));
        insert(&store, json!({"id":"2","channel_id":"201","guild_id":"41"}));
        insert(&store, json!({"id":"3","channel_id":"200","guild_id":"40"}));
        let guild = walk(
            &store,
            InboxScanQuery {
                guild_id: Some("41".into()),
                ..query()
            },
            10,
        );
        assert_eq!(ids(&guild), ["2"]);
        let channel = walk(
            &store,
            InboxScanQuery {
                channel_id: Some("200".into()),
                guild_id: Some("41".into()),
                ..query()
            },
            10,
        );
        assert_eq!(ids(&channel), ["3", "1"]);
        for phase in [Phase::Newer, Phase::Window] {
            let mut scan = InboxCandidateScan::new(InboxScanQuery {
                guild_id: Some("41".into()),
                ..query()
            })
            .unwrap();
            scan.phase = phase;
            for (sql, search) in [
                (
                    scan.chunk_sql(),
                    "SEARCH m USING COVERING INDEX messages_guild_recent_idx",
                ),
                (scan.sql(), "SEARCH m USING INDEX messages_guild_recent_idx"),
            ] {
                let plan = plan(&store, &sql);
                assert!(plan.iter().any(|row| row.contains(search)), "{plan:?}");
                assert!(
                    plan.iter()
                        .filter(|row| row.contains(" e USING"))
                        .all(|row| row.contains("id_kind=? AND id=?")),
                    "{plan:?}"
                );
                assert!(
                    !plan.iter().any(|row| row.starts_with("SCAN m")
                        || row.starts_with("SCAN e")
                        || row.contains("TEMP B-TREE")),
                    "{plan:?}"
                );
            }
        }
    }

    #[test]
    fn older_residual_walk_uses_the_timestamp_index() {
        let store = Store::open_in_memory().unwrap();
        let mut scan = InboxCandidateScan::new(InboxScanQuery {
            after: Some(time("2026-10-07T08:00:00Z")),
            ..query()
        })
        .unwrap();
        scan.phase = Phase::Older;
        for sql in [scan.sql(), scan.residual_excluded_sql()] {
            let plan = plan(&store, &sql);
            assert!(
                plan.iter()
                    .any(|row| row.contains("INDEX messages_timestamp_idx (timestamp>?)")),
                "{plan:?}"
            );
            assert!(
                !plan.iter().any(|row| row.starts_with("SCAN m")),
                "{plan:?}"
            );
        }
    }

    #[test]
    fn guild_channels_are_most_recent_first_without_excluded_ones() {
        let store = Store::open_in_memory().unwrap();
        for (id, last) in [("200", "5"), ("201", "50"), ("202", "500")] {
            store
                .upsert_channel(
                    &serde_json::from_value::<Channel>(
                        json!({"id":id,"type":0,"guild_id":"40","last_message_id":last}),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        store
            .persist_account_exclusions("7", &[], &["202".into()], "2026-01-01")
            .unwrap();
        assert_eq!(
            store.inbox_guild_channels("7", "40", 10).unwrap(),
            ["201", "200"]
        );
        assert_eq!(store.inbox_guild_channels("7", "40", 1).unwrap(), ["201"]);
    }

    #[test]
    fn invalid_scan_ids_are_rejected() {
        for bad in ["0", "01", "x", "1 OR 1=1"] {
            assert!(InboxCandidateScan::new(InboxScanQuery {
                account_user_id: bad.into(),
                ..query()
            })
            .is_err());
        }
    }
}
