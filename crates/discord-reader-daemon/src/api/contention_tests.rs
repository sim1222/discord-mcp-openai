//! Interactive reads stay within their deadlines while other work holds the cache.
//!
//! These tests use a current-thread runtime: blocking on a store lock inside an
//! async handler would also stall the timer that must end the request.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use discord_api::types::{Guild, Message};
use discord_store::Store;
use serde_json::json;

use super::tests::{api_with_ledger, api_with_store, spawn_mock, test_ledger};
use crate::rpc::{ChangedChannelsParams, ChannelParams, GuildIdParams, ReaderApi, SearchParams};

fn wire(id: &str) -> serde_json::Value {
    json!({
        "id": id, "channel_id": "200", "author": {"id": "7", "username": "alice"},
        "content": format!("body {id}"), "timestamp": "2026-10-05T00:00:00.000000+00:00",
    })
}

/// A file cache whose writer connection is held by a write that waits on an
/// external SQLite write transaction until [`BusyWriter::release`].
struct BusyWriter {
    _dir: tempfile::TempDir,
    store: Arc<Store>,
    external: rusqlite::Connection,
    holder: std::thread::JoinHandle<()>,
}

impl BusyWriter {
    fn start(seed: &[&str]) -> Self {
        let (dir, store) = seeded_cache(seed);
        let path = dir.path().join("cache.sqlite3");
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
            store,
            external,
            holder,
        }
    }

    fn release(self) -> Arc<Store> {
        self.external.execute_batch("ROLLBACK").unwrap();
        self.holder.join().unwrap();
        self.store
    }
}

/// A file cache holding the `seed` messages of channel 200.
fn seeded_cache(seed: &[&str]) -> (tempfile::TempDir, Arc<Store>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path().join("cache.sqlite3")).unwrap());
    if !seed.is_empty() {
        let messages: Vec<Message> = seed
            .iter()
            .map(|id| serde_json::from_value(wire(id)).unwrap())
            .collect();
        store
            .save_body_page("200", &messages, None, "2026-10-05T01:00:00Z", false)
            .unwrap();
    }
    (dir, store)
}

/// A file cache whose every pooled read connection is leased by another
/// thread until [`BusyReaders::release`] (or at most `hold`).
struct BusyReaders {
    _dir: tempfile::TempDir,
    store: Arc<Store>,
    ledger: Arc<crate::StoreSessionLedger>,
    release: std::sync::mpsc::Sender<()>,
    holder: std::thread::JoinHandle<()>,
}

impl BusyReaders {
    fn start(seed: &[&str], hold: Duration) -> Self {
        let (dir, store) = seeded_cache(seed);
        // The ledger reads the holds on record, so it is built before the leases.
        let ledger = test_ledger(&store);
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (leased_tx, leased) = std::sync::mpsc::channel();
        let holder = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let first = store.lease_reader_for_test().unwrap();
                let second = store.lease_reader_for_test().unwrap();
                leased_tx.send(()).unwrap();
                let _ = released.recv_timeout(hold);
                drop((first, second));
            })
        };
        leased.recv().unwrap();
        Self {
            _dir: dir,
            store,
            ledger,
            release,
            holder,
        }
    }

    fn release(self) {
        let _ = self.release.send(());
        self.holder.join().unwrap();
    }
}

/// Run `request` under a short `deadline` while counting ticks of another
/// task, proving the runtime kept running while the request waited.
async fn assert_deadline_fires<T: std::fmt::Debug>(
    deadline: Duration,
    request: impl Future<Output = T>,
) {
    let ticks = Arc::new(AtomicUsize::new(0));
    let ticker = {
        let ticks = Arc::clone(&ticks);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                ticks.fetch_add(1, Ordering::Relaxed);
            }
        })
    };
    let started = Instant::now();
    let outcome = tokio::time::timeout(deadline, request).await;
    let elapsed = started.elapsed();
    ticker.abort();
    assert!(outcome.is_err(), "request must not finish: {outcome:?}");
    assert!(
        elapsed < deadline + Duration::from_millis(700),
        "deadline fired late: {elapsed:?}"
    );
    assert!(ticks.load(Ordering::Relaxed) >= 3, "runtime stalled");
}

#[tokio::test]
async fn cached_fallback_is_served_while_a_long_write_holds_the_cache() {
    let mock = spawn_mock(VecDeque::from([(
        503,
        r#"{"message":"unavailable"}"#.to_owned(),
    )]))
    .await;
    let busy = BusyWriter::start(&["10", "11"]);
    let api = api_with_store(&mock.base, Arc::clone(&busy.store));
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        api.recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 2,
        }),
    )
    .await
    .expect("the fallback must not wait for the writer")
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(result["source"], "cache");
    assert_eq!(result["messages"].as_array().unwrap().len(), 2);
    busy.release();
}

#[tokio::test]
async fn request_deadline_fires_and_cancels_a_save_waiting_for_the_writer() {
    let page = serde_json::to_string(&json!([wire("10")])).unwrap();
    let mock = spawn_mock(VecDeque::from([(200, page)])).await;
    let busy = BusyWriter::start(&[]);
    let api = api_with_store(&mock.base, Arc::clone(&busy.store));
    let started = Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_millis(1500),
        api.recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 1,
        }),
    )
    .await;
    assert!(
        outcome.is_err(),
        "the save cannot finish while the writer is held"
    );
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
    let store = busy.release();
    std::thread::sleep(Duration::from_millis(100));
    assert!(store.coverage("200").unwrap().is_empty());
    assert!(store.get_message("10").unwrap().is_none());
}

#[tokio::test]
async fn list_channels_deadline_fires_while_a_long_write_holds_the_cache() {
    let channels = json!([{"id": "300", "type": 0, "guild_id": "1", "name": "general"}]);
    let mock = spawn_mock(VecDeque::from([(200, channels.to_string())])).await;
    let busy = BusyWriter::start(&[]);
    let api = api_with_store(&mock.base, Arc::clone(&busy.store));
    let request = api.list_channels(GuildIdParams {
        guild_id: "1".into(),
    });
    assert_deadline_fires(Duration::from_millis(500), request).await;
    let store = busy.release();
    std::thread::sleep(Duration::from_millis(100));
    assert!(store.channels("1").unwrap().is_empty());
}

#[tokio::test]
async fn search_deadline_fires_while_every_reader_is_leased() {
    let busy = BusyReaders::start(&["10"], Duration::from_secs(4));
    let api = api_with_ledger(
        "http://127.0.0.1:9",
        Arc::clone(&busy.store),
        Arc::clone(&busy.ledger),
    );
    let params: SearchParams = serde_json::from_value(json!({"query": "body"})).unwrap();
    assert_deadline_fires(Duration::from_millis(500), api.search_messages(params)).await;
    busy.release();
}

#[tokio::test]
async fn changed_channels_deadline_fires_while_every_reader_is_leased() {
    let busy = BusyReaders::start(&["10"], Duration::from_secs(4));
    let api = api_with_ledger(
        "http://127.0.0.1:9",
        Arc::clone(&busy.store),
        Arc::clone(&busy.ledger),
    );
    let params: ChangedChannelsParams = serde_json::from_value(json!({})).unwrap();
    assert_deadline_fires(
        Duration::from_millis(500),
        api.list_changed_channels(params),
    )
    .await;
    busy.release();
}

#[tokio::test]
async fn local_state_deadline_fires_while_every_reader_is_leased() {
    let busy = BusyReaders::start(&[], Duration::from_secs(4));
    let api = api_with_ledger(
        "http://127.0.0.1:9",
        Arc::clone(&busy.store),
        Arc::clone(&busy.ledger),
    );
    *api.me_id.lock().unwrap() = Some("7".into());
    let params: crate::local_state::GapListParams = serde_json::from_value(json!({})).unwrap();
    assert_deadline_fires(Duration::from_millis(500), api.get_account_gaps(params)).await;
    busy.release();
}

#[tokio::test]
async fn an_expired_cache_budget_is_a_retryable_cache_error() {
    let busy = BusyReaders::start(&[], Duration::from_secs(4));
    let api = api_with_ledger(
        "http://127.0.0.1:9",
        Arc::clone(&busy.store),
        Arc::clone(&busy.ledger),
    );
    let error = api
        .on_cache(Duration::from_millis(100), |store| {
            store.guilds().map_err(super::store_error)
        })
        .await
        .unwrap_err();
    let detail = &error.data.as_ref().unwrap()["error"];
    assert_eq!(error.code, crate::rpc::CACHE_ERROR);
    assert_eq!(detail["code"], "CACHE_BUSY");
    assert_eq!(detail["retryable"], true);
    busy.release();
}
