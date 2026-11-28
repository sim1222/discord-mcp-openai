//! Inbox requests answer before their absolute deadline and leave nothing behind once dropped.
//!
//! These tests use a current-thread runtime, so cache work that blocked the async thread
//! would also stall the timers that must end the request.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use discord_api::types::{Guild, Message};
use discord_store::Store;
use serde_json::json;

use super::tests::{api_with_store, spawn_mock};
use super::DaemonApi;
use crate::inbox_scan::{Budgets, RequestBudget};
use crate::rpc::{InboxFilter, ReaderApi};

const BASE: u64 = 1_500_000_000_000_000_000;

fn mention(id: u64) -> Message {
    serde_json::from_value(json!({
        "id": id.to_string(), "channel_id": "200", "guild_id": "42",
        "author": {"id": "99"}, "content": "hello", "mentions": [{"id": "7"}],
        "timestamp": "2026-10-07T08:30:00Z",
    }))
    .unwrap()
}

/// A file cache with three cached mentions whose writer connection is held by a write
/// waiting on an external SQLite write transaction until [`HeldWriter::release`].
struct HeldWriter {
    _dir: tempfile::TempDir,
    path: PathBuf,
    store: Arc<Store>,
    external: rusqlite::Connection,
    holder: std::thread::JoinHandle<()>,
}

impl HeldWriter {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        for offset in 0..3 {
            store.insert_message(&mention(BASE + offset)).unwrap();
        }
        let external = rusqlite::Connection::open(&path).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        let holder = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let guild: Guild = serde_json::from_value(json!({"id": "1", "name": "g"})).unwrap();
                let _ = store.upsert_guild(&guild);
            })
        };
        std::thread::sleep(Duration::from_millis(100));
        Self {
            _dir: dir,
            path,
            store,
            external,
            holder,
        }
    }

    fn release(self) -> (tempfile::TempDir, PathBuf) {
        self.external.execute_batch("ROLLBACK").unwrap();
        self.holder.join().unwrap();
        (self._dir, self.path)
    }
}

fn snapshot_rows(path: &Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM inbox_snapshots", [], |row| row.get(0))
        .unwrap()
}

async fn api_as_account(store: Arc<Store>) -> DaemonApi {
    let mock = spawn_mock(VecDeque::new()).await;
    let api = api_with_store(&mock.base, store);
    *api.me_id.lock().unwrap() = Some("7".into());
    api
}

#[tokio::test]
async fn list_mentions_returns_a_partial_page_before_its_deadline_while_the_writer_is_held() {
    let held = HeldWriter::start();
    let api = api_as_account(Arc::clone(&held.store)).await;
    let budget = RequestBudget {
        total: Duration::from_secs(2),
        list_reserve: Duration::from_secs(1),
        scan: Budgets {
            scan_reserve: Duration::from_millis(1_000),
            evidence_reserve: Duration::from_millis(600),
            save_reserve: Duration::from_millis(300),
            ..Budgets::default()
        },
    };
    let filter = InboxFilter {
        limit: 2,
        ..InboxFilter::default()
    };
    let started = Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        api.inbox_scan_within(&filter, false, budget),
    )
    .await
    .expect("the inbox request must answer before its deadline")
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(response["mentions"].as_array().unwrap().len(), 2);
    assert_eq!(response["mentions"][0]["enriched"], true);
    assert_eq!(response["snapshot_unavailable"], true);
    assert_eq!(response["has_more"], false);
    assert!(response["next_cursor"].is_null());
    assert_eq!(response["checked"]["mentions_withheld"], 1);
    let (_dir, path) = held.release();
    assert_eq!(snapshot_rows(&path), 0);
}

#[tokio::test]
async fn a_dropped_inbox_request_never_writes_its_snapshot() {
    let held = HeldWriter::start();
    let api = api_as_account(Arc::clone(&held.store)).await;
    let outcome = tokio::time::timeout(
        Duration::from_millis(300),
        api.list_mentions(InboxFilter::default()),
    )
    .await;
    assert!(
        outcome.is_err(),
        "the snapshot cannot be saved while the writer is held"
    );
    drop(api);
    let (_dir, path) = held.release();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(snapshot_rows(&path), 0);
}

#[tokio::test]
async fn a_timed_out_recent_mentions_page_returns_its_cache_connection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.sqlite3");
    let store = Arc::new(Store::open(&path).unwrap());
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "INSERT INTO messages(id,channel_id,guild_id,author_id,timestamp,content)
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<250000)
             SELECT CAST(1000000+i AS TEXT),'300','66','9','2026-10-30T00:00:00Z','x' FROM n;
             INSERT INTO account_exclusions(account_user_id,id_kind,id,created_at)
             VALUES('7','guild','66','2026-01-01');",
        )
        .unwrap();
    let api = api_as_account(Arc::clone(&store)).await;
    let request = |channel_id: Option<&str>| crate::recent_mentions::Request {
        since_message_id: "1".into(),
        before_message_id: None,
        guild_id: None,
        channel_id: channel_id.map(Into::into),
        limit: 20,
    };
    for _ in 0..2 {
        let error = api
            .recent_mentions_within("7".into(), request(None), Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(
            error.data.unwrap()["error"]["code"],
            "RECENT_MENTIONS_TIMEOUT"
        );
    }
    let retry_until = Instant::now() + Duration::from_millis(200);
    loop {
        let page = api
            .recent_mentions_within("7".into(), request(Some("400")), Duration::from_secs(2))
            .await;
        match page {
            Ok(page) => {
                assert!(page["mentions"].as_array().unwrap().is_empty());
                break;
            }
            Err(error) if Instant::now() < retry_until => {
                assert_eq!(error.data.unwrap()["error"]["code"], "CACHE_BUSY");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(error) => panic!("cache connections were not returned: {error:?}"),
        }
    }
}
