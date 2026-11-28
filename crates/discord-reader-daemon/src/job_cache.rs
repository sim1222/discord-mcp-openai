//! Cache access of background sync jobs, kept off the async runtime.
//!
//! Every call runs on the blocking pool under its own budget (see
//! [`crate::cache_task::run`]), so a contended cache stalls only the job that
//! waits for it, never the runtime's other tasks. An expired budget surfaces
//! as a retryable `CACHE_BUSY` or `CACHE_DEADLINE_EXCEEDED` error that the job
//! records as a pause instead of blocking.

use std::sync::Arc;
use std::time::Duration;

use discord_store::{Store, StoreError};

/// Per-call budgets of one job's cache work.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JobCacheBudgets {
    /// Policy checks, cursors and one bounded chunk of retained rows.
    pub(crate) read: Duration,
    /// Persisting one fetched page, checkpoint or job record.
    pub(crate) write: Duration,
    /// Total time a finished job keeps retrying its terminal record.
    pub(crate) settle: Duration,
}

impl Default for JobCacheBudgets {
    fn default() -> Self {
        Self {
            read: Duration::from_secs(5),
            write: Duration::from_secs(10),
            settle: Duration::from_secs(60),
        }
    }
}

/// The cache as seen by one background job.
#[derive(Clone)]
pub(crate) struct JobCache {
    store: Arc<Store>,
    budgets: JobCacheBudgets,
}

impl JobCache {
    pub(crate) fn new(store: Arc<Store>) -> Self {
        Self::with_budgets(store, JobCacheBudgets::default())
    }

    pub(crate) fn with_budgets(store: Arc<Store>, budgets: JobCacheBudgets) -> Self {
        Self { store, budgets }
    }

    /// How long a finished job keeps retrying its terminal record.
    pub(crate) fn settle_window(&self) -> Duration {
        self.budgets.settle
    }

    /// Run a read-only query within the read budget.
    pub(crate) async fn read<T, F>(&self, work: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
    {
        self.within(self.budgets.read, work).await
    }

    /// Run a write within the write budget; an expired budget commits nothing.
    pub(crate) async fn write<T, F>(&self, work: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
    {
        self.within(self.budgets.write, work).await
    }

    /// Run work whose budget the job derives itself, such as its remaining time.
    pub(crate) async fn within<T, F>(&self, budget: Duration, work: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
    {
        crate::cache_task::run(&self.store, budget, work).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    #[tokio::test(flavor = "current_thread")]
    async fn contended_reads_and_writes_expire_without_stalling_the_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        let readers = (
            store.lease_reader_for_test().unwrap(),
            store.lease_reader_for_test().unwrap(),
        );
        let external = rusqlite::Connection::open(&path).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticker = {
            let ticks = Arc::clone(&ticks);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    ticks.fetch_add(1, Ordering::Relaxed);
                }
            })
        };
        let cache = JobCache::with_budgets(
            Arc::clone(&store),
            JobCacheBudgets {
                read: Duration::from_millis(100),
                write: Duration::from_millis(200),
                ..JobCacheBudgets::default()
            },
        );
        let started = Instant::now();
        let read = cache.read(|store| store.guilds()).await.unwrap_err();
        let read_elapsed = started.elapsed();
        let guild: discord_api::types::Guild =
            serde_json::from_value(serde_json::json!({"id": "1", "name": "g"})).unwrap();
        let write_started = Instant::now();
        let blocked_write = cache
            .write(move |store| store.upsert_guild(&guild))
            .await
            .unwrap_err();
        let write_elapsed = write_started.elapsed();
        ticker.abort();
        assert!(read.retryable(), "{read}");
        assert!(read_elapsed < Duration::from_secs(1));
        assert!(blocked_write.retryable(), "{blocked_write}");
        assert!(write_elapsed >= Duration::from_millis(150));
        assert!(write_elapsed < Duration::from_secs(2));
        assert!(ticks.load(Ordering::Relaxed) >= 10, "runtime stalled");
        external.execute_batch("ROLLBACK").unwrap();
        drop(readers);
    }
}
