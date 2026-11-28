//! Cache work of one request, run off the async runtime under a deadline.
//!
//! Store calls block on SQLite and on connection locks. Running them on the
//! blocking pool keeps the request's own deadline and disconnect watcher
//! responsive; the bounded store handle stops the work once the caller has
//! given up, so abandoned queries do not keep running in the background.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use discord_store::sqlite::AccessLimit;
use discord_store::{Store, StoreError};

/// Budget for cache reads and policy checks on an interactive request path.
pub(crate) const INTERACTIVE_BUDGET: Duration = Duration::from_secs(5);
/// Budget for persisting what an interactive request fetched from Discord.
pub(crate) const PERSIST_BUDGET: Duration = Duration::from_secs(10);
/// Budget for caller-driven queries that may read large parts of the cache:
/// local search, coverage and read-state inspection, sync target selection.
pub(crate) const QUERY_BUDGET: Duration = Duration::from_secs(20);
/// Budget for best-effort bookkeeping that must not delay the request itself.
pub(crate) const BOOKKEEPING_BUDGET: Duration = Duration::from_secs(1);

/// Run `work` on the blocking pool against `store` bounded by `budget`.
///
/// Returns `CACHE_DEADLINE_EXCEEDED` when the budget elapses first. Dropping
/// the returned future (request deadline, client disconnect) cancels the work:
/// its running read is interrupted and pending lock waits give up.
pub(crate) async fn run<T, F>(
    store: &Arc<Store>,
    budget: Duration,
    work: F,
) -> Result<T, StoreError>
where
    T: Send + 'static,
    F: FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
{
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel = CancelOnDrop(Arc::clone(&cancelled));
    let bounded =
        store.bounded(AccessLimit::until(Instant::now() + budget).cancelled_by(cancelled));
    let task = tokio::task::spawn_blocking(move || {
        if bounded.limit().exceeded() {
            return Err(StoreError::DeadlineExceeded);
        }
        work(&bounded)
    });
    match tokio::time::timeout(budget, task).await {
        Ok(Ok(result)) => result,
        Ok(Err(join)) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
        Ok(Err(_)) => Err(StoreError::Busy),
        Err(_) => Err(StoreError::DeadlineExceeded),
    }
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::types::Guild;

    fn guild(id: &str) -> Guild {
        serde_json::from_value(serde_json::json!({"id": id, "name": "g"})).unwrap()
    }

    #[tokio::test]
    async fn interactive_work_returns_while_a_write_holds_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        store.upsert_guild(&guild("1")).unwrap();
        let external = rusqlite::Connection::open(&path).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        let writer = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.upsert_guild(&guild("2")))
        };
        std::thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        let read = run(&store, INTERACTIVE_BUDGET, |store| store.guilds()).await;
        assert_eq!(read.unwrap().len(), 1);
        let write = run(&store, Duration::from_millis(100), |store| {
            store.upsert_guild(&guild("3"))
        })
        .await;
        assert_eq!(write.unwrap_err().code(), "CACHE_BUSY");
        assert!(started.elapsed() < Duration::from_secs(2));
        external.execute_batch("ROLLBACK").unwrap();
        writer.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn the_budget_bounds_work_that_never_yields() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let started = Instant::now();
        let outcome = run(&store, Duration::from_millis(50), |store| {
            while !store.limit().exceeded() {
                std::thread::sleep(Duration::from_millis(500));
            }
            Ok(())
        })
        .await;
        assert_eq!(outcome.unwrap_err().code(), "CACHE_DEADLINE_EXCEEDED");
        assert!(started.elapsed() < Duration::from_millis(400));
    }

    #[tokio::test]
    async fn dropping_the_request_cancels_its_store_work() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (stopped_tx, stopped_rx) = std::sync::mpsc::channel();
        let request = run(&store, Duration::from_secs(60), move |store| {
            let _ = started_tx.send(());
            while !store.limit().exceeded() {
                std::thread::sleep(Duration::from_millis(5));
            }
            let _ = stopped_tx.send(());
            Ok(())
        });
        tokio::select! {
            _ = request => panic!("work only stops once cancelled"),
            _ = started_rx => {}
        }
        let stopped =
            tokio::task::spawn_blocking(move || stopped_rx.recv_timeout(Duration::from_secs(5)))
                .await
                .unwrap();
        assert!(stopped.is_ok());
    }
}
