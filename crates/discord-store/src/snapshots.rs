//! Immutable inbox observations retained across page requests and restarts.

use rusqlite::{params, OptionalExtension, TransactionBehavior};

use super::{Store, StoreError};

/// Persisted account-scoped inbox observation.
pub struct InboxSnapshot {
    pub account_user_id: String,
    pub query_json: String,
    pub created_at: String,
    pub response_json: String,
}

/// Outcome of saving an observation that is only valid for one exclusion generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboxSnapshotSave {
    Saved {
        snapshot_id: String,
        created_at: String,
    },
    /// The account's exclusions changed after the observation started; nothing was saved.
    ExclusionsChanged,
}

const NEW_SNAPSHOT_ID: &str = "SELECT lower(hex(randomblob(16)))";
const INSERT_SNAPSHOT: &str = "INSERT INTO inbox_snapshots(snapshot_id,account_user_id,query_json,created_at,response_json) VALUES(?1,?2,?3,?4,?5)";
/// Exclusions are only ever added, so their count identifies the set in force.
const EXCLUSIONS_GENERATION: &str =
    "SELECT COUNT(*) FROM account_exclusions WHERE account_user_id=?1";

impl Store {
    /// Capture a complete inbox response without replacing earlier observations.
    pub fn save_inbox_snapshot(
        &self,
        account_user_id: &str,
        query_json: &str,
        response_json: &str,
    ) -> Result<String, StoreError> {
        let conn = self.writer()?;
        let snapshot_id: String = conn.query_row(NEW_SNAPSHOT_ID, [], |r| r.get(0))?;
        conn.execute(
            INSERT_SNAPSHOT,
            params![
                snapshot_id,
                account_user_id,
                query_json,
                super::now_iso(),
                response_json
            ],
        )?;
        Ok(snapshot_id)
    }

    /// Identifies the account's persisted exclusion set; it changes whenever an exclusion is added.
    pub fn inbox_exclusions_generation(&self, account_user_id: &str) -> Result<u64, StoreError> {
        let count: i64 =
            self.reader()?
                .query_row(EXCLUSIONS_GENERATION, [account_user_id], |row| row.get(0))?;
        Ok(count as u64)
    }

    /// Capture an inbox response observed under exclusion `generation`, checking in the same
    /// write transaction that the account's exclusions are still that generation.
    ///
    /// Work cancelled through this handle's limit never commits.
    pub fn save_inbox_snapshot_for_generation(
        &self,
        account_user_id: &str,
        query_json: &str,
        response_json: &str,
        generation: u64,
    ) -> Result<InboxSnapshotSave, StoreError> {
        let mut conn = self.writer()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current: i64 =
            tx.query_row(EXCLUSIONS_GENERATION, [account_user_id], |row| row.get(0))?;
        if current as u64 != generation {
            return Ok(InboxSnapshotSave::ExclusionsChanged);
        }
        let snapshot_id: String = tx.query_row(NEW_SNAPSHOT_ID, [], |r| r.get(0))?;
        let created_at = super::now_iso();
        tx.execute(
            INSERT_SNAPSHOT,
            params![
                snapshot_id,
                account_user_id,
                query_json,
                created_at,
                response_json
            ],
        )?;
        // A limit exceeded after the last statement turns the commit into a rollback.
        let limit = self.limit().clone();
        tx.commit_hook(Some(move || limit.exceeded()))?;
        let committed = tx.commit();
        conn.commit_hook(None::<fn() -> bool>)?;
        committed.map_err(|error| {
            if self.limit().exceeded() {
                StoreError::DeadlineExceeded
            } else {
                error.into()
            }
        })?;
        Ok(InboxSnapshotSave::Saved {
            snapshot_id,
            created_at,
        })
    }

    /// Load an immutable observation, or `None` when its cursor is no longer available.
    pub fn load_inbox_snapshot(
        &self,
        snapshot_id: &str,
    ) -> Result<Option<InboxSnapshot>, StoreError> {
        let conn = self.reader()?;
        Ok(conn.query_row(
            "SELECT account_user_id,query_json,created_at,response_json FROM inbox_snapshots WHERE snapshot_id=?1",
            params![snapshot_id],
            |row| Ok(InboxSnapshot {account_user_id:row.get(0)?,query_json:row.get(1)?,created_at:row.get(2)?,response_json:row.get(3)?}),
        ).optional()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::AccessLimit;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    fn snapshot_count(store: &Store) -> i64 {
        store
            .conn
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM inbox_snapshots", [], |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn snapshot_payload_survives_restart_without_being_replaced() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snapshot.sqlite3");
        let id = {
            let store = Store::open(&path).unwrap();
            let id = store
                .save_inbox_snapshot("7", "{\"channel_id\":\"200\"}", "{\"mentions\":[1]}")
                .unwrap();
            let other = store
                .save_inbox_snapshot("7", "{\"channel_id\":\"200\"}", "{\"mentions\":[2]}")
                .unwrap();
            assert_ne!(id, other);
            id
        };
        let store = Store::open(&path).unwrap();
        let snapshot = store.load_inbox_snapshot(&id).unwrap().unwrap();
        assert_eq!(snapshot.account_user_id, "7");
        assert_eq!(snapshot.response_json, "{\"mentions\":[1]}");
        assert!(!snapshot.created_at.is_empty());
        assert!(store.load_inbox_snapshot("missing").unwrap().is_none());
    }

    #[test]
    fn generation_checked_saves_refuse_snapshots_of_an_older_exclusion_set() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.inbox_exclusions_generation("7").unwrap(), 0);
        let saved = store
            .save_inbox_snapshot_for_generation("7", "{}", "{\"mentions\":[]}", 0)
            .unwrap();
        let InboxSnapshotSave::Saved {
            snapshot_id,
            created_at,
        } = saved
        else {
            panic!("unchanged exclusions must save: {saved:?}");
        };
        let loaded = store.load_inbox_snapshot(&snapshot_id).unwrap().unwrap();
        assert_eq!(loaded.created_at, created_at);
        store
            .persist_account_exclusions("7", &["66".into()], &["300".into()], "2026-01-01")
            .unwrap();
        store
            .persist_account_exclusions("8", &["67".into()], &[], "2026-01-01")
            .unwrap();
        assert_eq!(store.inbox_exclusions_generation("7").unwrap(), 2);
        assert_eq!(
            store
                .save_inbox_snapshot_for_generation("7", "{}", "{}", 0)
                .unwrap(),
            InboxSnapshotSave::ExclusionsChanged
        );
        assert_eq!(snapshot_count(&store), 1);
    }

    #[test]
    fn cancelled_or_blocked_saves_write_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Store::open(&path).unwrap();
        let cancelled =
            store.bounded(AccessLimit::default().cancelled_by(Arc::new(AtomicBool::new(true))));
        assert!(cancelled
            .save_inbox_snapshot_for_generation("7", "{}", "{}", 0)
            .is_err());
        let external = rusqlite::Connection::open(&path).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        let started = Instant::now();
        let blocked = store
            .bounded(AccessLimit::until(
                Instant::now() + Duration::from_millis(100),
            ))
            .save_inbox_snapshot_for_generation("7", "{}", "{}", 0)
            .unwrap_err();
        assert_eq!(blocked.code(), "CACHE_BUSY");
        assert!(started.elapsed() < Duration::from_secs(2));
        external.execute_batch("ROLLBACK").unwrap();
        assert_eq!(snapshot_count(&store), 0);
    }
}
