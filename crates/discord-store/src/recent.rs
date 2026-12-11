//! Bounded indexed reads of recent cached message candidates.

use std::time::Duration;

use rusqlite::Connection;

use super::{row_to_message, MessageRow, Store, StoreError};

const KEY: &str = "substr('00000000000000000000'||m.id,-20)";
const KEY_CEILING: &str = "99999999999999999999";
/// Index entries read per statement, so one statement stays short however many rows are excluded.
const CHUNK_ENTRIES: u32 = 4_096;
const MAX_VISITED: u32 = 1_000_000;

/// An exclusive message-ID window over cached candidates, with at most 201 rows.
pub struct RecentMessageQuery {
    /// The account whose persisted guild and channel exclusions remove candidates.
    pub account_user_id: String,
    pub since_message_id: String,
    pub before_message_id: Option<String>,
    pub guild_id: Option<String>,
    pub channel_id: Option<String>,
    /// Maximum non-excluded candidates returned, 1..=201.
    pub limit: u32,
    /// Maximum index entries walked, excluded rows included, 1..=1,000,000.
    pub max_visited: u32,
}

/// One bounded cached observation and optional same-channel reply-author evidence.
#[derive(Debug)]
pub struct RecentMessageCandidate {
    pub row: MessageRow,
    pub reply_author_id: Option<String>,
}

/// Non-excluded candidates of one bounded walk, newest first.
#[derive(Debug, Default)]
pub struct RecentCandidates {
    pub candidates: Vec<RecentMessageCandidate>,
    /// Set when `max_visited` stopped the walk before `limit` candidates were found:
    /// every row with this ID or newer was visited, so continue strictly below it.
    pub visited_floor: Option<String>,
    /// The newest row visited, excluded rows included; a polling checkpoint candidate.
    pub newest_visited: Option<String>,
}

/// Read recent cache candidates without network access or waiting for the cache lock.
pub trait RecentMessageReader {
    fn recent_candidates(&self, query: &RecentMessageQuery)
        -> Result<RecentCandidates, StoreError>;
}

fn padded(id: &str) -> String {
    format!("{id:0>20}")
}

fn unpadded(key: &str) -> String {
    key.trim_start_matches('0').to_owned()
}

impl RecentMessageQuery {
    fn index_and_scope(&self) -> (&'static str, &'static str) {
        if self.channel_id.is_some() {
            ("messages_channel_recent_idx", " AND m.channel_id=?4")
        } else if self.guild_id.is_some() {
            ("messages_guild_recent_idx", " AND m.guild_id=?4")
        } else {
            ("messages_recent_idx", "")
        }
    }

    /// Count, oldest and newest key of the next `?3` index entries in `(?1, ?2)`, read from the index only.
    fn chunk_sql(&self) -> String {
        let (index, scope) = self.index_and_scope();
        format!(
            "SELECT count(*),min(k),max(k) FROM (SELECT {KEY} AS k FROM messages m INDEXED BY {index}
             WHERE {KEY}>?1 AND {KEY}<?2{scope} ORDER BY {KEY} DESC LIMIT ?3)"
        )
    }

    /// Non-excluded rows in `[?1, ?2)`, newest first; exclusions apply before the limit.
    fn sql(&self) -> String {
        let (index, scope) = self.index_and_scope();
        format!(
            "SELECT m.id,m.channel_id,COALESCE(m.guild_id,c.guild_id),m.author_id,m.timestamp,
             m.edited_timestamp,substr(m.content,1,512),NULL,NULL,
             CASE WHEN length(CAST(m.message_json AS BLOB))<=65536 THEN m.message_json END,
             m.fetched_at,reply.author_id
             FROM messages m INDEXED BY {index}
             LEFT JOIN channels c ON c.id=m.channel_id
             LEFT JOIN messages reply ON reply.id=CASE
               WHEN length(CAST(m.message_json AS BLOB))<=65536 AND json_valid(m.message_json)
               THEN json_extract(m.message_json,'$.reply_to.message_id') END
               AND reply.channel_id=m.channel_id
             WHERE {KEY}>=?1 AND {KEY}<?2{scope}
               AND NOT EXISTS(SELECT 1 FROM account_exclusions e WHERE e.account_user_id=?5
                 AND e.id_kind='guild' AND e.id=COALESCE(m.guild_id,c.guild_id))
               AND NOT EXISTS(SELECT 1 FROM account_exclusions e WHERE e.account_user_id=?5
                 AND e.id_kind='channel' AND e.id IN (m.channel_id,c.parent_id))
             ORDER BY {KEY} DESC LIMIT ?3"
        )
    }

    fn validate(&self) -> Result<(), StoreError> {
        if !(1..=201).contains(&self.limit) {
            return Err(StoreError::Data(
                "recent candidate limit must be 1..201".into(),
            ));
        }
        if !(1..=MAX_VISITED).contains(&self.max_visited) {
            return Err(StoreError::Data(
                "recent candidate visit budget must be 1..1000000".into(),
            ));
        }
        for id in [
            self.account_user_id.as_str(),
            self.since_message_id.as_str(),
        ]
        .into_iter()
        .chain(self.before_message_id.as_deref())
        .chain(self.guild_id.as_deref())
        .chain(self.channel_id.as_deref())
        {
            if !id
                .parse::<u64>()
                .ok()
                .is_some_and(|number| number > 0 && number.to_string() == id)
            {
                return Err(StoreError::Data(
                    "recent message IDs must be canonical positive snowflakes".into(),
                ));
            }
        }
        Ok(())
    }

    fn scope(&self) -> Option<&str> {
        self.channel_id.as_deref().or(self.guild_id.as_deref())
    }

    /// Walk index chunks newest-first until `limit` candidates, the window end or `max_visited`.
    fn walk(&self, conn: &Connection) -> Result<RecentCandidates, StoreError> {
        let since = padded(&self.since_message_id);
        let mut cursor = self
            .before_message_id
            .as_deref()
            .map_or_else(|| KEY_CEILING.to_owned(), padded);
        let mut chunks = conn.prepare(&self.chunk_sql())?;
        let mut rows = conn.prepare(&self.sql())?;
        let mut page = RecentCandidates::default();
        let mut visited = 0;
        loop {
            let entries = CHUNK_ENTRIES.min(self.max_visited - visited);
            chunks.raw_bind_parameter(1, &since)?;
            chunks.raw_bind_parameter(2, &cursor)?;
            chunks.raw_bind_parameter(3, entries)?;
            if let Some(scope) = self.scope() {
                chunks.raw_bind_parameter(4, scope)?;
            }
            let (count, floor, newest): (u32, Option<String>, Option<String>) = {
                let mut result = chunks.raw_query();
                let row = result
                    .next()?
                    .ok_or_else(|| StoreError::Data("recent chunk query returned no row".into()))?;
                (row.get(0)?, row.get(1)?, row.get(2)?)
            };
            if page.newest_visited.is_none() {
                page.newest_visited = newest.as_deref().map(unpadded);
            }
            let Some(floor) = floor.filter(|_| count > 0) else {
                return Ok(page);
            };
            rows.raw_bind_parameter(1, &floor)?;
            rows.raw_bind_parameter(2, &cursor)?;
            rows.raw_bind_parameter(3, self.limit - page.candidates.len() as u32)?;
            if let Some(scope) = self.scope() {
                rows.raw_bind_parameter(4, scope)?;
            }
            rows.raw_bind_parameter(5, &self.account_user_id)?;
            let mut result = rows.raw_query();
            while let Some(row) = result.next()? {
                page.candidates.push(RecentMessageCandidate {
                    row: row_to_message(row)?,
                    reply_author_id: row.get(11)?,
                });
            }
            visited += count;
            if page.candidates.len() == self.limit as usize || count < entries {
                return Ok(page);
            }
            if visited >= self.max_visited {
                page.visited_floor = Some(unpadded(&floor));
                return Ok(page);
            }
            cursor = floor;
        }
    }
}

impl RecentMessageReader for Store {
    fn recent_candidates(
        &self,
        query: &RecentMessageQuery,
    ) -> Result<RecentCandidates, StoreError> {
        query.validate()?;
        let conn = self.try_reader()?;
        let timeout_ms: u32 = conn.query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
        conn.busy_timeout(Duration::ZERO)?;
        // A read lease is one read transaction, so counting a chunk and reading its rows
        // observe the same database state.
        let result = query.walk(&conn);
        conn.busy_timeout(Duration::from_millis(u64::from(timeout_ms)))?;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;
    use discord_api::types::Channel;
    use rusqlite::{params, Connection};

    fn query() -> RecentMessageQuery {
        RecentMessageQuery {
            account_user_id: "7".into(),
            since_message_id: "1".into(),
            before_message_id: None,
            guild_id: None,
            channel_id: None,
            limit: 201,
            max_visited: 100_000,
        }
    }

    fn insert(store: &Store, id: &str, channel: &str, guild: &str, metadata: Option<&str>) {
        store.conn.lock().unwrap().execute(
            "INSERT INTO messages(id,channel_id,guild_id,author_id,timestamp,content,message_json) VALUES(?1,?2,?3,'7','2026-10-30T00:00:00Z','preview',?4)",
            params![id, channel, guild, metadata],
        ).unwrap();
    }

    fn ids(rows: Vec<RecentMessageCandidate>) -> Vec<String> {
        rows.into_iter().map(|candidate| candidate.row.id).collect()
    }

    fn fetch(store: &Store, request: &RecentMessageQuery) -> Vec<RecentMessageCandidate> {
        store.recent_candidates(request).unwrap().candidates
    }

    #[test]
    fn learning_channel_guild_makes_older_messages_visible_to_indexed_guild_queries() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, "10", "20", "30", None);
        insert(&store, "11", "20", "31", None);
        store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE messages SET guild_id=NULL WHERE id='10'", [])
            .unwrap();
        let mut request = query();
        request.guild_id = Some("30".into());
        assert!(fetch(&store, &request).is_empty());
        store
            .upsert_channel(&Channel {
                id: "20".into(),
                guild_id: Some("30".into()),
                ..Channel::default()
            })
            .unwrap();
        let rows = fetch(&store, &request);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].row.id, "10");
        assert_eq!(rows[0].row.guild_id.as_deref(), Some("30"));
        request.channel_id = Some("20".into());
        let channel_rows = fetch(&store, &request);
        assert_eq!(channel_rows[1].row, rows[0].row);
        assert_eq!(channel_rows[0].row.guild_id.as_deref(), Some("31"));
    }

    #[test]
    fn channel_association_and_message_guild_reconciliation_are_atomic() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, "10", "20", "30", None);
        store.conn.lock().unwrap().execute_batch("UPDATE messages SET guild_id=NULL; CREATE TRIGGER reject_guild_reconciliation BEFORE UPDATE OF guild_id ON messages BEGIN SELECT RAISE(ABORT,'test reconciliation failed'); END;").unwrap();
        assert!(store
            .upsert_channel(&Channel {
                id: "20".into(),
                guild_id: Some("30".into()),
                ..Channel::default()
            })
            .is_err());
        let count: u32 = store
            .conn
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM channels WHERE id='20'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn authentic_version_five_upgrade_backfills_known_guild_without_overwriting_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("known-guild-v5.sqlite3");
        let conn = Connection::open(&path).unwrap();
        let old_schema = super::super::SCHEMA
            .split(';')
            .filter(|statement| !statement.contains("_recent_idx"))
            .collect::<Vec<_>>()
            .join(";");
        conn.execute_batch(&old_schema).unwrap();
        conn.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY,applied_at TEXT NOT NULL,backup_path TEXT); INSERT INTO schema_migrations(version,applied_at) VALUES(5,'2026-01-01'); PRAGMA user_version=5; INSERT INTO channels(id,guild_id,kind) VALUES('20','30',0); INSERT INTO messages(id,channel_id,guild_id,timestamp,content) VALUES('10','20',NULL,'2026-01-01T00:00:00Z','cached'),('11','20','31','2026-01-01T00:00:00Z','conflicting');").unwrap();
        drop(conn);
        let store = Store::open(&path).unwrap();
        let mut request = query();
        request.guild_id = Some("30".into());
        assert_eq!(ids(fetch(&store, &request)), ["10"]);
        request.guild_id = Some("31".into());
        assert_eq!(ids(fetch(&store, &request)), ["11"]);
        let backup_path = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .find(|entry| entry.file_name().to_string_lossy().contains("backup"))
            .unwrap()
            .path();
        let backup = Connection::open(backup_path).unwrap();
        let original_guild: Option<String> = backup
            .query_row("SELECT guild_id FROM messages WHERE id='10'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert!(original_guild.is_none());
        let backup_version: u32 = backup
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(backup_version, 5);
    }

    #[test]
    fn recent_candidates_seek_unsigned_numeric_boundaries_without_overlap() {
        let store = Store::open_in_memory().unwrap();
        for id in [
            "9",
            "10",
            "100",
            "9223372036854775808",
            "18446744073709551615",
        ] {
            insert(&store, id, "2", "3", None);
        }
        let mut request = query();
        request.limit = 2;
        assert_eq!(
            ids(fetch(&store, &request)),
            ["18446744073709551615", "9223372036854775808"]
        );
        request.before_message_id = Some("9223372036854775808".into());
        request.since_message_id = "9".into();
        assert_eq!(ids(fetch(&store, &request)), ["100", "10"]);
        request.before_message_id = Some("10".into());
        assert!(fetch(&store, &request).is_empty());
    }

    #[test]
    fn candidate_scopes_and_scan_limit_do_not_read_unbounded_other_guild_rows() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, "1", "20", "30", None);
        insert(&store, "2", "21", "31", None);
        insert(&store, "3", "20", "30", None);
        let mut request = query();
        request.guild_id = Some("31".into());
        assert_eq!(ids(fetch(&store, &request)), ["2"]);
        request.channel_id = Some("20".into());
        request.limit = 1;
        assert_eq!(ids(fetch(&store, &request)), ["3"]);
        request.channel_id = None;
        request.guild_id = None;
        request.limit = 1;
        assert_eq!(ids(fetch(&store, &request)), ["3"]);
        request.limit = 202;
        assert!(store.recent_candidates(&request).is_err());
    }

    #[test]
    fn candidate_payloads_are_bounded_and_reply_evidence_is_local() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, "1", "20", "30", None);
        insert(
            &store,
            "2",
            "20",
            "30",
            Some(r#"{"reply_to":{"message_id":"1"}}"#),
        );
        insert(&store, "3", "20", "30", Some("malformed"));
        let oversized = format!(r#"{{"content":"{}"}}"#, "あ".repeat(30_000));
        insert(&store, "4", "20", "30", Some(&oversized));
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE messages SET content=?1 WHERE id='4'",
                ["x".repeat(100_000)],
            )
            .unwrap();
        let rows = fetch(&store, &query());
        assert!(rows[0].row.message_json.is_none());
        assert_eq!(rows[0].row.content.chars().count(), 512);
        assert_eq!(rows[1].reply_author_id, None);
        assert_eq!(rows[2].reply_author_id.as_deref(), Some("7"));
    }

    #[test]
    fn excluded_guild_channel_and_thread_parent_rows_are_skipped_before_the_limit() {
        let store = Store::open_in_memory().unwrap();
        store
            .upsert_channel(&Channel {
                id: "22".into(),
                guild_id: Some("30".into()),
                parent_id: Some("21".into()),
                kind: 11,
                ..Channel::default()
            })
            .unwrap();
        insert(&store, "2", "20", "30", None);
        insert(&store, "3", "20", "31", None);
        insert(&store, "4", "21", "30", None);
        insert(&store, "5", "22", "30", None);
        insert(&store, "6", "20", "30", None);
        store
            .persist_account_exclusions("7", &["31".into()], &["21".into()], "2026-01-01")
            .unwrap();
        let mut request = query();
        request.limit = 2;
        let page = store.recent_candidates(&request).unwrap();
        assert_eq!(ids(page.candidates), ["6", "2"]);
        assert!(page.visited_floor.is_none());
        request.account_user_id = "8".into();
        assert_eq!(
            ids(store.recent_candidates(&request).unwrap().candidates),
            ["6", "5"]
        );
    }

    #[test]
    fn many_newer_excluded_rows_do_not_hide_an_older_candidate() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, "1000", "20", "30", None);
        for id in 2000..2300 {
            insert(&store, &id.to_string(), "21", "31", None);
        }
        store
            .persist_account_exclusions("7", &["31".into()], &[], "2026-01-01")
            .unwrap();
        let page = store.recent_candidates(&query()).unwrap();
        assert_eq!(page.newest_visited.as_deref(), Some("2299"));
        assert_eq!(ids(page.candidates), ["1000"]);
        assert!(page.visited_floor.is_none());
    }

    #[test]
    fn visit_budget_reports_a_resumable_floor_without_skipping_rows() {
        let store = Store::open_in_memory().unwrap();
        insert(&store, "1000", "20", "30", None);
        for id in 2000..2300 {
            insert(&store, &id.to_string(), "21", "31", None);
        }
        store
            .persist_account_exclusions("7", &["31".into()], &[], "2026-01-01")
            .unwrap();
        let mut request = query();
        request.max_visited = 120;
        let mut floors = Vec::new();
        loop {
            let page = store.recent_candidates(&request).unwrap();
            if !page.candidates.is_empty() {
                assert_eq!(ids(page.candidates), ["1000"]);
                assert!(page.visited_floor.is_none());
                break;
            }
            let floor = page
                .visited_floor
                .expect("an empty capped page has a floor");
            floors.push(floor.clone());
            request.before_message_id = Some(floor);
        }
        assert_eq!(floors, ["2180", "2060"]);
        request.max_visited = 0;
        assert!(store.recent_candidates(&request).is_err());
    }

    #[test]
    fn recent_reader_returns_busy_without_waiting_for_another_cache_operation() {
        let store = Store::open_in_memory().unwrap();
        let _guard = store.conn.lock().unwrap();
        let error = store.recent_candidates(&query()).unwrap_err();
        assert_eq!(error.code(), "CACHE_BUSY");
        assert!(error.retryable());
    }

    #[test]
    fn each_recent_scope_uses_an_index_range_search() {
        let store = Store::open_in_memory().unwrap();
        for id in 1..=1000 {
            insert(&store, &id.to_string(), "20", "30", None);
        }
        let mut request = query();
        request.since_message_id = "1001".into();
        for (guild, channel, index) in [
            (None, None, "messages_recent_idx"),
            (Some("30"), None, "messages_guild_recent_idx"),
            (None, Some("20"), "messages_channel_recent_idx"),
        ] {
            request.guild_id = guild.map(str::to_owned);
            request.channel_id = channel.map(str::to_owned);
            assert!(fetch(&store, &request).is_empty());
            let conn = store.conn.lock().unwrap();
            for (sql, search) in [
                (request.chunk_sql(), "SEARCH m USING COVERING INDEX"),
                (request.sql(), "SEARCH m USING INDEX"),
            ] {
                let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
                let mut rows = statement.raw_query();
                let mut plan = Vec::new();
                while let Some(row) = rows.next().unwrap() {
                    plan.push(row.get::<_, String>(3).unwrap());
                }
                assert!(
                    plan.iter()
                        .any(|row| row.contains(search) && row.contains(index)),
                    "{plan:?}"
                );
                assert!(
                    !plan.iter().any(|row| row.contains("USE TEMP B-TREE")
                        || row.starts_with("SCAN m")
                        || row.starts_with("SCAN e")),
                    "{plan:?}"
                );
                assert!(
                    plan.iter()
                        .filter(|row| row.contains(" e USING"))
                        .all(|row| row.contains("id_kind=? AND id=?")),
                    "{plan:?}"
                );
            }
        }
    }

    #[test]
    fn recent_query_rejects_noncanonical_snowflakes_and_zero_budget() {
        let store = Store::open_in_memory().unwrap();
        for id in ["0", "01", "-1", "18446744073709551616", "1 OR 1=1"] {
            let mut request = query();
            request.since_message_id = id.into();
            assert!(store.recent_candidates(&request).is_err());
        }
        let mut request = query();
        request.limit = 0;
        assert!(store.recent_candidates(&request).is_err());
    }

    #[test]
    fn wal_reads_ignore_other_writers_but_fail_fast_when_every_reader_is_leased() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("busy.sqlite3");
        let store = Store::open(&path).unwrap();
        insert(&store, "10", "20", "30", None);
        let conn = Connection::open(path).unwrap();
        conn.execute_batch("BEGIN EXCLUSIVE; DELETE FROM messages;")
            .unwrap();
        assert_eq!(
            ids(store.recent_candidates(&query()).unwrap().candidates),
            ["10"]
        );
        conn.execute_batch("ROLLBACK").unwrap();
        let leases = (store.reader().unwrap(), store.reader().unwrap());
        let error = store.recent_candidates(&query()).unwrap_err();
        assert_eq!(error.code(), "CACHE_BUSY");
        assert!(error.retryable());
        drop(leases);
        let timeout: u32 = store
            .reader()
            .unwrap()
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(timeout, 5000);
        assert_eq!(ids(fetch(&store, &query())), ["10"]);
    }

    #[test]
    fn current_schema_rejects_missing_recent_index_without_silent_repair() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("drift.sqlite3");
        drop(Store::open(&path).unwrap());
        Connection::open(&path)
            .unwrap()
            .execute_batch("DROP INDEX messages_recent_idx")
            .unwrap();
        assert!(Store::open(path).is_err());
    }

    #[test]
    fn version_five_upgrade_preserves_messages_and_builds_recent_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v5.sqlite3");
        {
            let store = Store::open(&path).unwrap();
            insert(&store, "10", "20", "30", None);
        }
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("DROP INDEX messages_recent_idx; DROP INDEX messages_guild_recent_idx; DROP INDEX messages_channel_recent_idx; DELETE FROM schema_migrations WHERE version>=6; INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(5,'2026-01-01'); PRAGMA user_version=5;").unwrap();
        drop(conn);
        for _ in 0..2 {
            let store = Store::open(&path).unwrap();
            assert_eq!(store.schema_version().unwrap(), 7);
            assert_eq!(ids(fetch(&store, &query())), ["10"]);
        }
        let backups = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains("backup"))
            .count();
        assert_eq!(backups, 1);
    }

    #[test]
    fn a_cancelled_walk_is_interrupted_and_returns_its_reader() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("cache.sqlite3")).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch(
                "INSERT INTO messages(id,channel_id,guild_id,author_id,timestamp,content)
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<200000)
             SELECT CAST(1000000+i AS TEXT),'20','66','9','2026-10-30T00:00:00Z','x' FROM n;
             INSERT INTO account_exclusions(account_user_id,id_kind,id,created_at)
             VALUES('7','guild','66','2026-01-01');",
            )
            .unwrap();
        let request = RecentMessageQuery {
            max_visited: MAX_VISITED,
            ..query()
        };
        let started = std::time::Instant::now();
        store.recent_candidates(&request).unwrap();
        let full = started.elapsed();
        let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let bounded = store.bounded(
            crate::sqlite::AccessLimit::default().cancelled_by(std::sync::Arc::clone(&flag)),
        );
        let cancel = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(5));
            flag.store(true, std::sync::atomic::Ordering::Relaxed);
        });
        let started = std::time::Instant::now();
        let error = bounded.recent_candidates(&request).unwrap_err();
        assert_eq!(error.code(), "CACHE_DEADLINE_EXCEEDED");
        assert!(
            started.elapsed() < full / 2,
            "{:?} vs {full:?}",
            started.elapsed()
        );
        cancel.join().unwrap();
        let _first = store.try_reader().unwrap();
        let _second = store.try_reader().unwrap();
    }
}
