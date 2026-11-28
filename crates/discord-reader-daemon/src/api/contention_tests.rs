//! Interactive reads stay within their deadlines while other work holds the cache.
//!
//! These tests use a current-thread runtime: blocking on a store lock inside an
//! async handler would also stall the timer that must end the request.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use discord_api::types::{Guild, Message};
use discord_store::Store;
use serde_json::json;

use super::tests::{api_with_store, spawn_mock};
use crate::rpc::{ChannelParams, ReaderApi};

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
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        if !seed.is_empty() {
            let messages: Vec<Message> = seed
                .iter()
                .map(|id| serde_json::from_value(wire(id)).unwrap())
                .collect();
            store
                .save_body_page("200", &messages, None, "2026-10-05T01:00:00Z", false)
                .unwrap();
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
