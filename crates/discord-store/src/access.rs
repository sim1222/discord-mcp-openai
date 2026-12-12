//! Concurrent access to one cache database: a single writer connection plus a
//! small pool of read-only connections whose queries stop at an [`AccessLimit`].
//!
//! Every read lease is one read transaction, so a store method observes a
//! single snapshot as it did when all access was serialized on one connection.

use std::cell::RefCell;
use std::ops::{Deref, DerefMut};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};

use super::StoreError;

/// SQLite virtual-machine steps between two limit checks of a running query.
const PROGRESS_STEPS: i32 = 1_000;
/// Longest single sleep while polling for a contended lock under a limit.
const POLL_CEILING: Duration = Duration::from_millis(20);
/// SQLite file-lock wait of an unbounded connection (rusqlite's default).
const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a caller about to take the writer lets callers that already wait
/// for it go first: longer than their poll, so one of them finds it free.
const HANDOVER: Duration = Duration::from_millis(2 * POLL_CEILING.as_millis() as u64);

/// Bound on the cache work of one caller.
///
/// Once the absolute deadline passes or the cancellation flag is set, running
/// read queries are interrupted (`CACHE_DEADLINE_EXCEEDED`) and connection or
/// lock waits give up (`CACHE_BUSY`). The default is unbounded.
#[derive(Debug, Clone, Default)]
pub struct AccessLimit {
    deadline: Option<Instant>,
    cancelled: Option<Arc<AtomicBool>>,
}

impl AccessLimit {
    /// Stop at `deadline`.
    pub fn until(deadline: Instant) -> Self {
        Self {
            deadline: Some(deadline),
            cancelled: None,
        }
    }

    /// Also stop as soon as `flag` becomes true.
    pub fn cancelled_by(mut self, flag: Arc<AtomicBool>) -> Self {
        self.cancelled = Some(flag);
        self
    }

    /// This limit, tightened to stop no later than `deadline`.
    pub fn at_most(&self, deadline: Instant) -> Self {
        Self {
            deadline: Some(self.deadline.map_or(deadline, |own| own.min(deadline))),
            cancelled: self.cancelled.clone(),
        }
    }

    /// Whether the work this limit bounds must stop now.
    pub fn exceeded(&self) -> bool {
        self.cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
            || self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
    }

    fn is_bounded(&self) -> bool {
        self.deadline.is_some() || self.cancelled.is_some()
    }

    /// SQLite file-lock wait allowed under this limit.
    fn busy_timeout(&self) -> Duration {
        self.deadline.map_or(DEFAULT_BUSY_TIMEOUT, |deadline| {
            deadline
                .saturating_duration_since(Instant::now())
                .min(DEFAULT_BUSY_TIMEOUT)
        })
    }

    /// How long to let earlier waiters take the writer first; none with less
    /// than that left, so a caller about to run out tries the writer at once
    /// instead of sleeping out its limit.
    fn handover(&self) -> Option<Duration> {
        let left = self.deadline.map_or(HANDOVER, |deadline| {
            deadline.saturating_duration_since(Instant::now())
        });
        (left >= HANDOVER).then_some(HANDOVER)
    }

    /// Time to sleep before re-checking a contended resource.
    fn poll_interval(&self) -> Duration {
        self.deadline.map_or(POLL_CEILING, |deadline| {
            deadline
                .saturating_duration_since(Instant::now())
                .min(POLL_CEILING)
        })
    }
}

/// The callers waiting for the writer of one database. A caller about to
/// take the writer while others wait lets them go first, so a caller that
/// takes it again and again (a bulk write of many short transactions) cannot
/// starve a bounded waiter, which only polls for it.
#[derive(Debug, Default)]
pub(crate) struct WriterWaiters(AtomicUsize);

impl WriterWaiters {
    fn any(&self) -> bool {
        self.0.load(Ordering::Acquire) > 0
    }

    fn enter(&self) -> Waiting<'_> {
        self.0.fetch_add(1, Ordering::AcqRel);
        Waiting(self)
    }
}

/// Counts one caller among the writer's waiters until dropped.
struct Waiting<'a>(&'a WriterWaiters);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0 .0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Idle read-only connections of a file database; empty for in-memory stores.
pub(crate) struct Readers {
    idle: Mutex<Vec<Connection>>,
    returned: Condvar,
    size: usize,
}

impl Readers {
    pub(crate) fn none() -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            returned: Condvar::new(),
            size: 0,
        }
    }

    pub(crate) fn open(path: &Path, size: usize) -> Result<Self, StoreError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let idle = (0..size)
            .map(|_| {
                let conn = Connection::open_with_flags(path, flags)?;
                // Fail at startup, not on the first request, when WAL files are unusable.
                conn.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| {
                    row.get::<_, i64>(0)
                })?;
                Ok(conn)
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        Ok(Self {
            idle: Mutex::new(idle),
            returned: Condvar::new(),
            size,
        })
    }

    fn take(&self, limit: &AccessLimit, wait: bool) -> Result<Connection, StoreError> {
        let mut idle = self.idle.lock().map_err(|_| poisoned())?;
        loop {
            if let Some(conn) = idle.pop() {
                return Ok(conn);
            }
            if !wait || limit.exceeded() {
                return Err(StoreError::Busy);
            }
            idle = if limit.is_bounded() {
                self.returned
                    .wait_timeout(idle, limit.poll_interval())
                    .map_err(|_| poisoned())?
                    .0
            } else {
                self.returned.wait(idle).map_err(|_| poisoned())?
            };
        }
    }

    fn give_back(&self, conn: Connection) {
        if !conn.is_autocommit() {
            let _ = conn.execute_batch("ROLLBACK");
        }
        if let Ok(mut idle) = self.idle.lock() {
            idle.push(conn);
            self.returned.notify_one();
        }
    }
}

/// How long to wait for a connection that is in use.
#[derive(Clone, Copy)]
pub(crate) enum Wait {
    UpToLimit,
    Never,
}

/// A connection leased for read-only queries, interrupted at its limit.
pub(crate) struct ReadGuard<'a> {
    lease: Lease<'a>,
}

enum Lease<'a> {
    Pooled {
        readers: &'a Readers,
        conn: Option<Connection>,
    },
    Writer(MutexGuard<'a, Connection>),
}

impl<'a> ReadGuard<'a> {
    /// Lease a pooled reader, or the writer when the database has no readers.
    pub(crate) fn acquire(
        readers: &'a Readers,
        writer: &'a Mutex<Connection>,
        waiters: &WriterWaiters,
        limit: &AccessLimit,
        wait: Wait,
    ) -> Result<Self, StoreError> {
        let wait_allowed = matches!(wait, Wait::UpToLimit);
        let lease = if readers.size == 0 {
            let conn = lock_writer(writer, waiters, limit, wait_allowed)?;
            // Shared with writes: enforce the read-only contract the pool gets from its open flags.
            conn.pragma_update(None, "query_only", true)?;
            Lease::Writer(conn)
        } else {
            Lease::Pooled {
                readers,
                conn: Some(readers.take(limit, wait_allowed)?),
            }
        };
        let guard = Self { lease };
        if limit.is_bounded() {
            if limit.exceeded() {
                return Err(StoreError::DeadlineExceeded);
            }
            if matches!(guard.lease, Lease::Pooled { .. }) {
                guard.busy_timeout(limit.busy_timeout())?;
            }
            let limit = limit.clone();
            guard.progress_handler(PROGRESS_STEPS, Some(move || limit.exceeded()))?;
        }
        guard.execute_batch("BEGIN")?;
        Ok(guard)
    }
}

impl Deref for ReadGuard<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        match &self.lease {
            Lease::Pooled { conn, .. } => conn.as_ref().expect("leased reader"),
            Lease::Writer(conn) => conn,
        }
    }
}

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        let _ = self.progress_handler(0, None::<fn() -> bool>);
        match &mut self.lease {
            Lease::Pooled { readers, conn } => {
                if let Some(conn) = conn.take() {
                    let _ = conn.busy_timeout(DEFAULT_BUSY_TIMEOUT);
                    readers.give_back(conn);
                }
            }
            Lease::Writer(conn) => {
                if !conn.is_autocommit() {
                    let _ = conn.execute_batch("ROLLBACK");
                }
                let _ = conn.pragma_update(None, "query_only", false);
            }
        }
    }
}

thread_local! {
    /// Limit of the bounded write running on this thread, read by [`wait_within_limit`].
    static WRITE_LIMIT: RefCell<Option<AccessLimit>> = const { RefCell::new(None) };
}

/// SQLite busy handler of bounded writes: keep waiting for another process's
/// lock only while the write's limit allows it.
fn wait_within_limit(_attempt: i32) -> bool {
    WRITE_LIMIT.with(|limit| match limit.borrow().as_ref() {
        Some(limit) if !limit.exceeded() => {
            std::thread::sleep(limit.poll_interval().min(Duration::from_millis(5)));
            true
        }
        _ => false,
    })
}

/// The writer connection. Under a bounded limit, waits for another process's
/// lock stop at the limit, a running statement is interrupted (and its
/// transaction rolled back) once the limit is exceeded, and a commit — explicit
/// or of a single autocommit statement — attempted after the limit was exceeded
/// becomes a rollback that fails with `CACHE_DEADLINE_EXCEEDED`. A caller that
/// already gave up therefore never leaves behind a state change whose result
/// (a claim token, a new revision) it could not receive.
pub(crate) struct WriteGuard<'a> {
    conn: MutexGuard<'a, Connection>,
    bounded: bool,
}

impl<'a> WriteGuard<'a> {
    pub(crate) fn acquire(
        writer: &'a Mutex<Connection>,
        waiters: &WriterWaiters,
        limit: &AccessLimit,
    ) -> Result<Self, StoreError> {
        let conn = lock_writer(writer, waiters, limit, true)?;
        let bounded = limit.is_bounded();
        let guard = Self { conn, bounded };
        if bounded {
            WRITE_LIMIT.with(|slot| *slot.borrow_mut() = Some(limit.clone()));
            guard.conn.busy_handler(Some(wait_within_limit))?;
            let interrupt = limit.clone();
            guard
                .conn
                .progress_handler(PROGRESS_STEPS, Some(move || interrupt.exceeded()))?;
            let refuse_commit = limit.clone();
            guard
                .conn
                .commit_hook(Some(move || refuse_commit.exceeded()))?;
        }
        Ok(guard)
    }
}

impl Deref for WriteGuard<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.conn
    }
}

impl DerefMut for WriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        if self.bounded {
            let _ = self.conn.commit_hook(None::<fn() -> bool>);
            let _ = self.conn.progress_handler(0, None::<fn() -> bool>);
            let _ = self.conn.busy_timeout(DEFAULT_BUSY_TIMEOUT);
            WRITE_LIMIT.with(|slot| *slot.borrow_mut() = None);
        }
    }
}

/// Lock the writer, giving up with `CACHE_BUSY` once a bounded `limit` is
/// exceeded; work whose limit expired while waiting never starts. A caller
/// that may wait lets the callers already among `waiters` go first, and
/// counts among them while it waits.
fn lock_writer<'a>(
    writer: &'a Mutex<Connection>,
    waiters: &WriterWaiters,
    limit: &AccessLimit,
    wait: bool,
) -> Result<MutexGuard<'a, Connection>, StoreError> {
    if let Some(pause) = limit.handover().filter(|_| wait && waiters.any()) {
        std::thread::sleep(pause);
    }
    let mut waiting = None;
    loop {
        match writer.try_lock() {
            Ok(_) if limit.exceeded() => return Err(StoreError::DeadlineExceeded),
            Ok(conn) => return Ok(conn),
            Err(TryLockError::Poisoned(_)) => return Err(poisoned()),
            Err(TryLockError::WouldBlock) if !wait || limit.exceeded() => {
                return Err(StoreError::Busy)
            }
            Err(TryLockError::WouldBlock) if !limit.is_bounded() => {
                let _waiting = waiters.enter();
                return writer.lock().map_err(|_| poisoned());
            }
            Err(TryLockError::WouldBlock) => {
                waiting.get_or_insert_with(|| waiters.enter());
                std::thread::sleep(limit.poll_interval());
            }
        }
    }
}

fn poisoned() -> StoreError {
    StoreError::Data("cache lock poisoned".into())
}

/// Run `work` on another thread while this thread holds `store`'s writer for `hold`.
#[cfg(test)]
pub(crate) fn while_writer_held<T: Send>(
    store: &crate::sqlite::Store,
    hold: Duration,
    work: impl FnOnce() -> T + Send,
) -> T {
    let writer = store.writer().expect("writer");
    std::thread::scope(|scope| {
        let worker = scope.spawn(work);
        std::thread::sleep(hold);
        drop(writer);
        worker.join().expect("work under a held writer")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::Store;

    const ENDLESS: &str =
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT COUNT(*) FROM n";

    fn file_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("cache.sqlite3")).unwrap();
        (dir, store)
    }

    fn within(budget: Duration) -> AccessLimit {
        AccessLimit::until(Instant::now() + budget)
    }

    fn endless(conn: &Connection) -> StoreError {
        conn.query_row(ENDLESS, [], |row| row.get::<_, i64>(0))
            .map(|_| ())
            .map_err(StoreError::from)
            .unwrap_err()
    }

    #[test]
    fn file_databases_use_wal_with_read_only_readers() {
        let (_dir, store) = file_store();
        let writer = store.writer().unwrap();
        let mode: String = writer
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        let synchronous: i64 = writer
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .unwrap();
        drop(writer);
        assert_eq!(mode, "wal");
        assert_eq!(synchronous, 1);
        let reader = store.reader().unwrap();
        assert!(reader
            .execute("INSERT INTO guilds(id,name) VALUES('1','g')", [])
            .is_err());
    }

    #[test]
    fn in_memory_reads_share_the_writer_but_cannot_write() {
        let store = Store::open_in_memory().unwrap();
        let reader = store.reader().unwrap();
        assert!(reader
            .execute("INSERT INTO guilds(id,name) VALUES('1','g')", [])
            .is_err());
        drop(reader);
        store
            .writer()
            .unwrap()
            .execute("INSERT INTO guilds(id,name) VALUES('1','g')", [])
            .unwrap();
    }

    #[test]
    fn a_deadline_interrupts_a_running_read_and_returns_the_reader() {
        let (_dir, store) = file_store();
        let bounded = store.bounded(within(Duration::from_millis(50)));
        let started = Instant::now();
        let error = endless(&bounded.reader().unwrap());
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(error.code(), "CACHE_DEADLINE_EXCEEDED");
        assert!(error.retryable());
        for _ in 0..3 {
            let count: i64 = store
                .reader()
                .unwrap()
                .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
                .unwrap();
            assert_eq!(count, 0);
        }
    }

    #[test]
    fn cancellation_interrupts_a_running_read() {
        let store = Store::open_in_memory().unwrap();
        let flag = Arc::new(AtomicBool::new(false));
        let bounded = store.bounded(AccessLimit::default().cancelled_by(Arc::clone(&flag)));
        let cancel = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            flag.store(true, Ordering::Relaxed);
        });
        let error = endless(&bounded.reader().unwrap());
        cancel.join().unwrap();
        assert_eq!(error.code(), "CACHE_DEADLINE_EXCEEDED");
    }

    #[test]
    fn reads_proceed_while_a_long_write_transaction_holds_the_writer() {
        let (_dir, store) = file_store();
        let writer = store.writer().unwrap();
        writer
            .execute_batch("BEGIN IMMEDIATE; INSERT INTO guilds(id,name) VALUES('1','pending');")
            .unwrap();
        let bounded = store.bounded(within(Duration::from_millis(200)));
        let started = Instant::now();
        assert!(bounded.guilds().unwrap().is_empty());
        assert_eq!(bounded.writer().err().unwrap().code(), "CACHE_BUSY");
        assert!(started.elapsed() < Duration::from_secs(5));
        writer.execute_batch("COMMIT").unwrap();
        drop(writer);
        assert_eq!(store.guilds().unwrap().len(), 1);
        while !bounded.limit().exceeded() {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            bounded.guilds().unwrap_err().code(),
            "CACHE_DEADLINE_EXCEEDED"
        );
        assert_eq!(
            bounded.writer().err().unwrap().code(),
            "CACHE_DEADLINE_EXCEEDED"
        );
    }

    #[test]
    fn bounded_writes_stop_waiting_for_another_process_lock_at_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Store::open(&path).unwrap();
        let external = Connection::open(&path).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        let bounded = store.bounded(within(Duration::from_millis(150)));
        let started = Instant::now();
        let error = bounded
            .writer()
            .unwrap()
            .execute("INSERT INTO guilds(id,name) VALUES('1','g')", [])
            .map_err(StoreError::from)
            .unwrap_err();
        assert_eq!(error.code(), "CACHE_BUSY");
        assert!(started.elapsed() < Duration::from_secs(2));
        external.execute_batch("ROLLBACK").unwrap();
        let timeout: u32 = store
            .writer()
            .unwrap()
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(timeout, 5000);
    }

    #[test]
    fn a_write_cancelled_while_waiting_for_another_process_never_commits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Arc::new(Store::open(&path).unwrap());
        let external = Connection::open(&path).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        let flag = Arc::new(AtomicBool::new(false));
        let bounded =
            store.bounded(within(Duration::from_secs(30)).cancelled_by(Arc::clone(&flag)));
        let write = std::thread::spawn(move || {
            bounded
                .writer()?
                .execute("INSERT INTO guilds(id,name) VALUES('1','late')", [])
                .map_err(StoreError::from)
        });
        std::thread::sleep(Duration::from_millis(100));
        flag.store(true, Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(100));
        external.execute_batch("ROLLBACK").unwrap();
        let error = write.join().unwrap().unwrap_err();
        assert_eq!(error.code(), "CACHE_BUSY");
        assert!(store.guilds().unwrap().is_empty());
    }

    #[test]
    fn reads_of_one_lease_share_a_snapshot() {
        let (_dir, store) = file_store();
        let reader = store.reader().unwrap();
        let count = |conn: &Connection| -> i64 {
            conn.query_row("SELECT COUNT(*) FROM guilds", [], |row| row.get(0))
                .unwrap()
        };
        assert_eq!(count(&reader), 0);
        store
            .writer()
            .unwrap()
            .execute("INSERT INTO guilds(id,name) VALUES('1','g')", [])
            .unwrap();
        assert_eq!(count(&reader), 0);
        drop(reader);
        assert_eq!(count(&store.reader().unwrap()), 1);
    }

    #[test]
    fn bounded_waits_for_a_leased_connection_give_up_as_busy() {
        let (_dir, store) = file_store();
        let leases: Vec<_> = (0..2).map(|_| store.reader().unwrap()).collect();
        assert_eq!(store.try_reader().err().unwrap().code(), "CACHE_BUSY");
        let bounded = store.bounded(within(Duration::from_millis(50)));
        let started = Instant::now();
        assert_eq!(bounded.reader().err().unwrap().code(), "CACHE_BUSY");
        assert!(started.elapsed() >= Duration::from_millis(40));
        assert!(started.elapsed() < Duration::from_secs(5));
        drop(leases);
        assert!(bounded.limit().exceeded());
        assert!(store.reader().is_ok());
    }

    #[test]
    fn released_readers_wake_a_waiting_caller() {
        let (_dir, store) = file_store();
        let store = Arc::new(store);
        let leases: Vec<_> = (0..2).map(|_| store.reader().unwrap()).collect();
        let waiter = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                store
                    .bounded(within(Duration::from_secs(5)))
                    .reader()
                    .map(|_| ())
            })
        };
        std::thread::sleep(Duration::from_millis(30));
        drop(leases);
        assert!(waiter.join().unwrap().is_ok());
    }

    #[test]
    fn a_bounded_write_never_commits_after_its_limit_was_exceeded() {
        let (_dir, store) = file_store();
        let flag = Arc::new(AtomicBool::new(false));
        let bounded = store.bounded(AccessLimit::default().cancelled_by(Arc::clone(&flag)));
        let mut writer = bounded.writer().unwrap();
        let tx = writer.transaction().unwrap();
        tx.execute("INSERT INTO guilds(id,name) VALUES('1','late')", [])
            .unwrap();
        flag.store(true, Ordering::Relaxed);
        let error = StoreError::from(tx.commit().unwrap_err());
        assert_eq!(error.code(), "CACHE_DEADLINE_EXCEEDED");
        assert!(writer.is_autocommit());
        let error = writer
            .execute("INSERT INTO guilds(id,name) VALUES('2','late')", [])
            .map_err(StoreError::from)
            .unwrap_err();
        assert_eq!(error.code(), "CACHE_DEADLINE_EXCEEDED");
        drop(writer);
        assert!(store.guilds().unwrap().is_empty());
        store
            .writer()
            .unwrap()
            .execute("INSERT INTO guilds(id,name) VALUES('1','unbounded')", [])
            .unwrap();
        assert_eq!(store.guilds().unwrap().len(), 1);
    }

    /// A caller of one thread that takes the writer again as soon as it
    /// released it, through a bounded handle or not, must not starve a
    /// bounded caller that waits for it (the ledger during a READY flush).
    #[test]
    fn a_waiting_caller_gets_the_writer_between_back_to_back_holds() {
        for bounded_holder in [false, true] {
            let store = Store::open_in_memory().unwrap();
            let stop = AtomicBool::new(false);
            let got = std::thread::scope(|scope| {
                scope.spawn(|| {
                    let holder = if bounded_holder {
                        store.bounded(within(Duration::from_secs(60)))
                    } else {
                        store.bounded(AccessLimit::default())
                    };
                    while !stop.load(Ordering::Relaxed) {
                        let writer = holder.writer().unwrap();
                        std::thread::sleep(Duration::from_millis(5));
                        drop(writer);
                    }
                });
                std::thread::sleep(Duration::from_millis(20));
                let got = store
                    .bounded(within(Duration::from_millis(500)))
                    .writer()
                    .map(drop);
                stop.store(true, Ordering::Relaxed);
                got
            });
            assert!(
                got.is_ok(),
                "bounded holder {bounded_holder}: {:?}",
                got.err().map(|error| error.code())
            );
        }
    }

    /// A caller blocked on the writer without a limit (the ledger's ready,
    /// stable, hold and release writes) counts as waiting too, so a caller
    /// taking the writer back to back lets it in.
    #[test]
    fn an_unbounded_waiter_gets_the_writer_between_back_to_back_holds() {
        for bounded_holder in [false, true] {
            let store = Store::open_in_memory().unwrap();
            let stop = AtomicBool::new(false);
            let waited = std::thread::scope(|scope| {
                scope.spawn(|| {
                    let holder = if bounded_holder {
                        store.bounded(within(Duration::from_secs(60)))
                    } else {
                        store.bounded(AccessLimit::default())
                    };
                    // Bounded, so a waiter that is never let in fails the
                    // test instead of hanging it.
                    let until = Instant::now() + Duration::from_secs(3);
                    while !stop.load(Ordering::Relaxed) && Instant::now() < until {
                        let writer = holder.writer().unwrap();
                        std::thread::sleep(Duration::from_millis(5));
                        drop(writer);
                    }
                });
                std::thread::sleep(Duration::from_millis(20));
                let unbounded = store.bounded(AccessLimit::default());
                let started = Instant::now();
                let writer = unbounded.writer().unwrap();
                let waited = started.elapsed();
                drop(writer);
                stop.store(true, Ordering::Relaxed);
                waited
            });
            assert!(
                waited < Duration::from_secs(1),
                "bounded holder {bounded_holder}: waited {waited:?}"
            );
        }
    }

    /// With less than a handover left, a caller does not pause for the
    /// waiters: it would sleep out its limit and then not even try.
    #[test]
    fn a_caller_with_less_than_a_handover_left_tries_the_writer_at_once() {
        let writer = Mutex::new(Connection::open_in_memory().unwrap());
        let waiters = WriterWaiters::default();
        let _someone = waiters.enter();
        let started = Instant::now();
        let got = lock_writer(&writer, &waiters, &within(HANDOVER / 2), true).map(drop);
        assert!(got.is_ok(), "{:?}", got.err().map(|error| error.code()));
        assert!(started.elapsed() < HANDOVER / 2, "{:?}", started.elapsed());
    }

    #[test]
    fn a_bounded_write_waiting_for_another_lease_gives_up_as_busy() {
        let store = Store::open_in_memory().unwrap();
        let bounded = store.bounded(within(Duration::from_millis(50)));
        let error = while_writer_held(&store, Duration::from_millis(200), || {
            bounded
                .writer()
                .map(|conn| conn.execute("INSERT INTO guilds(id,name) VALUES('1','g')", []))
                .map(|_| ())
        })
        .unwrap_err();
        assert_eq!(error.code(), "CACHE_BUSY");
        assert!(store.guilds().unwrap().is_empty());
    }
}
