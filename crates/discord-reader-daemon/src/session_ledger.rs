//! The Gateway ledger, kept in the store: IDENTIFY spacing, caps and holds
//! survive restarts, and one process at a time runs a persistent session
//! over the database. Short sessions and REST 401s record their holds here too.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use discord_api::gateway_session::{
    Admission, Deferral, Hold, HoldLedger, LedgerError, LoggedIdentify, SessionLedger,
};
use discord_store::sqlite::gateway_records::{GatewayAdmission, GatewayHold, GatewaySessionLock};
use discord_store::sqlite::AccessLimit;
use discord_store::Store;
use sha2::{Digest, Sha256};

/// A short one-way fingerprint of `token` as the client sends it: it tells
/// tokens apart without keeping them, and whitespace around a token file's
/// content does not change it. Never log it next to anything that
/// identifies the account.
pub fn token_fingerprint(token: &discord_api::Token) -> String {
    Sha256::digest(token.expose().as_bytes())[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// How long an admission may take, lock included. It stays below the
/// session's [`LEDGER_TIMEOUT`](discord_api::gateway_session::LEDGER_TIMEOUT):
/// an admission the session gave up on rolls back instead of logging an
/// IDENTIFY that was never sent.
const ADMISSION_LIMIT: Duration = Duration::from_secs(4);

/// [`SessionLedger`] over the store. It admits IDENTIFYs only while this
/// process holds the database's Gateway session lock, and never while a
/// hold is on record, whatever the token.
pub struct StoreSessionLedger {
    store: Arc<Store>,
    fingerprint: String,
    holds: Arc<HoldsOnRecord>,
    lock: Mutex<Option<GatewaySessionLock>>,
    admission_limit: Duration,
}

impl StoreSessionLedger {
    /// A ledger for the token with `fingerprint`, from [`token_fingerprint`]
    /// of the token as configured. Reads the holds on record.
    pub fn new(store: Arc<Store>, fingerprint: String) -> Self {
        let holds = Arc::new(HoldsOnRecord::read(&store, &fingerprint));
        Self {
            store,
            fingerprint,
            holds,
            lock: Mutex::new(None),
            admission_limit: ADMISSION_LIMIT,
        }
    }

    /// Bound admissions by `limit` instead of the default, below the
    /// session's ledger timeout.
    pub fn with_admission_limit(mut self, limit: Duration) -> Self {
        self.admission_limit = limit;
        self
    }

    /// The holds on record as this ledger last read or wrote them.
    pub fn holds_on_record(&self) -> Arc<HoldsOnRecord> {
        Arc::clone(&self.holds)
    }

    /// Take the database's Gateway session lock now if it is free, as the
    /// persistent session starts. Best effort: another holder or a store
    /// error is logged, and each admission tries again.
    pub(crate) fn take_session_lock(&self) {
        let store = self
            .store
            .bounded(AccessLimit::until(Instant::now() + self.admission_limit));
        let _ = self.holds_lock(&store);
    }

    /// Whether this process holds the session lock, taking it through
    /// `store` if free.
    fn holds_lock(&self, store: &Store) -> Result<bool, LedgerError> {
        let mut lock = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        if lock.is_none() {
            *lock = store.try_gateway_session_lock().map_err(unavailable)?;
            if lock.is_none() {
                tracing::warn!("another process runs the gateway session over this database");
            }
        }
        Ok(lock.is_some())
    }
}

/// The Gateway holds on record, read at startup and kept current by what
/// this process learned, so `ping` reports them without touching the
/// store. A hold this process learned counts here even when recording it
/// failed (fail closed).
#[derive(Debug, Default)]
pub struct HoldsOnRecord {
    holds: Mutex<Holds>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Holds {
    required_action: bool,
    credential_rejected: bool,
    rejection_matches_current_token: Option<bool>,
    /// A hold could not be read; both count as on record.
    unreadable: bool,
}

impl HoldsOnRecord {
    /// The holds in `store`, a rejection compared with the token whose
    /// fingerprint is `fingerprint`. An unreadable hold counts as on record.
    pub fn read(store: &Store, fingerprint: &str) -> Self {
        let unreadable = std::cell::Cell::new(false);
        let read = |hold| {
            store.gateway_hold(hold).map_err(|error| {
                unreadable.set(true);
                tracing::warn!(
                    code = error.code(),
                    "gateway hold on record unreadable; counting it as on record"
                );
            })
        };
        let required_action = read(GatewayHold::RequiredAction).map_or(true, |hold| hold.is_some());
        let (credential_rejected, rejection_matches_current_token) =
            match read(GatewayHold::CredentialRejected) {
                Ok(None) => (false, None),
                Ok(Some(hold)) => (
                    true,
                    hold.token_fingerprint
                        .map(|recorded| recorded == fingerprint),
                ),
                Err(()) => (true, None),
            };
        Self {
            holds: Mutex::new(Holds {
                required_action,
                credential_rejected,
                rejection_matches_current_token,
                unreadable: unreadable.get(),
            }),
        }
    }

    /// Discord required an action of the account, in this process or an
    /// earlier one, and no operator cleared it since.
    pub fn required_action(&self) -> bool {
        self.get().required_action
    }

    /// A credential rejection is on record: no IDENTIFY until it is cleared.
    pub fn credential_rejected(&self) -> bool {
        self.get().credential_rejected
    }

    /// Whether the rejection on record was of the token configured now;
    /// `None` without a rejection or without its fingerprint. Information
    /// only: the hold blocks every token.
    pub fn rejection_matches_current_token(&self) -> Option<bool> {
        self.get().rejection_matches_current_token
    }

    /// Why no IDENTIFY may be sent, naming the hold; `None` when nothing is
    /// on record. A short session asks here; the persistent session's
    /// admission asks here too, then reads the holds in the store.
    pub fn identify_refusal(&self) -> Option<&'static str> {
        let holds = self.get();
        if holds.unreadable {
            Some("gateway_holds_unreadable")
        } else if holds.credential_rejected {
            Some("credential_rejected_on_record")
        } else if holds.required_action {
            Some("required_action_on_record")
        } else {
            None
        }
    }

    fn get(&self) -> Holds {
        *self.holds.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update(&self, change: impl FnOnce(&mut Holds)) {
        change(&mut self.holds.lock().unwrap_or_else(PoisonError::into_inner));
    }
}

fn unavailable(error: discord_store::StoreError) -> LedgerError {
    tracing::warn!(code = error.code(), "gateway session ledger unavailable");
    LedgerError
}

impl SessionLedger for StoreSessionLedger {
    fn admit_identify(
        &self,
        since: DateTime<Utc>,
        at: DateTime<Utc>,
        policy: &mut dyn FnMut(&[LoggedIdentify]) -> Option<Deferral>,
    ) -> Result<Admission, LedgerError> {
        let store = self
            .store
            .bounded(AccessLimit::until(Instant::now() + self.admission_limit));
        if !self.holds_lock(&store)? {
            return Ok(Admission::Held("session_lock_held"));
        }
        // What `ping` reports holds too: holds unreadable at startup, or one
        // learned here whose write failed.
        if let Some(refusal) = self.holds.identify_refusal() {
            return Ok(Admission::Held(refusal));
        }
        let admission = store
            .admit_gateway_identify(since, at, |logged| {
                let logged: Vec<LoggedIdentify> = logged
                    .iter()
                    .map(|entry| LoggedIdentify {
                        at: entry.at,
                        ready: entry.ready,
                        stable: entry.stable,
                        waived: entry.waived,
                    })
                    .collect();
                policy(&logged)
            })
            .map_err(unavailable)?;
        Ok(match admission {
            GatewayAdmission::Admitted => Admission::Admitted,
            GatewayAdmission::Deferred(deferral) => Admission::Deferred(deferral),
            GatewayAdmission::Held(GatewayHold::CredentialRejected) => {
                Admission::Held("credential_rejected_on_record")
            }
            GatewayAdmission::Held(GatewayHold::RequiredAction) => {
                Admission::Held("required_action_on_record")
            }
        })
    }

    fn release_identify(&self, at: DateTime<Utc>) -> Result<(), LedgerError> {
        self.store.release_gateway_identify(at).map_err(unavailable)
    }

    fn mark_ready(&self, at: DateTime<Utc>) -> Result<(), LedgerError> {
        self.store
            .mark_gateway_identify_ready(at)
            .map_err(unavailable)
    }

    fn mark_stable(&self, at: DateTime<Utc>) -> Result<(), LedgerError> {
        self.store
            .mark_gateway_identify_stable(at)
            .map_err(unavailable)
    }
}

impl HoldLedger for StoreSessionLedger {
    /// Counts in the in-memory view of the holds on record.
    fn note_hold(&self, hold: Hold) {
        match hold {
            Hold::CredentialRejected => self.holds.update(|holds| {
                holds.credential_rejected = true;
                holds.rejection_matches_current_token = Some(true);
            }),
            Hold::RequiredAction => self.holds.update(|holds| holds.required_action = true),
        }
    }

    /// Counts in this process at once, also when noted before, then is
    /// written; a rejection is written with the configured token's
    /// fingerprint, for information.
    fn record_hold(&self, hold: Hold, at: DateTime<Utc>) -> Result<(), LedgerError> {
        self.note_hold(hold);
        let (record, fingerprint) = match hold {
            Hold::CredentialRejected => (
                GatewayHold::CredentialRejected,
                Some(self.fingerprint.as_str()),
            ),
            Hold::RequiredAction => (GatewayHold::RequiredAction, None),
        };
        self.store
            .record_gateway_hold(record, fingerprint, at)
            .map_err(unavailable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::gateway_session::{Hold, HoldLedger};

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    /// The fingerprint of the token `raw` configures.
    fn fingerprint(raw: &str) -> String {
        token_fingerprint(&discord_api::Token::new(raw).unwrap())
    }

    fn admit(ledger: &StoreSessionLedger, now: DateTime<Utc>) -> Admission {
        ledger
            .admit_identify(now - chrono::Duration::hours(24), now, &mut |_| None)
            .unwrap()
    }

    #[test]
    fn identifies_round_trip_through_the_store() {
        let ledger =
            StoreSessionLedger::new(Arc::new(Store::open_in_memory().unwrap()), "fp".into());
        let first = at("2026-12-12T00:00:00.123Z");
        let second = at("2026-12-12T00:01:00.000Z");
        assert_eq!(admit(&ledger, first), Admission::Admitted);
        ledger.mark_ready(first).unwrap();
        ledger.mark_stable(first).unwrap();
        assert_eq!(admit(&ledger, second), Admission::Admitted);
        ledger.release_identify(second).unwrap();
        let mut seen = Vec::new();
        ledger
            .admit_identify(second - chrono::Duration::hours(1), second, &mut |logged| {
                seen = logged.to_vec();
                None
            })
            .unwrap();
        assert_eq!(
            seen,
            [LoggedIdentify {
                at: first,
                ready: true,
                stable: true,
                waived: false
            }]
        );
    }

    #[test]
    fn waived_identifies_reach_the_policy_as_waived() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let ledger = StoreSessionLedger::new(Arc::clone(&store), "fp".into());
        let first = at("2026-12-12T00:00:00Z");
        let second = at("2026-12-12T00:10:00Z");
        assert_eq!(admit(&ledger, first), Admission::Admitted);
        assert_eq!(admit(&ledger, second), Admission::Admitted);
        let since = first - chrono::Duration::hours(1);
        assert_eq!(store.waive_unready_gateway_identifies(since).unwrap(), 2);
        let mut seen = Vec::new();
        let now = at("2026-12-12T01:00:00Z");
        ledger
            .admit_identify(since, now, &mut |logged| {
                seen = logged.to_vec();
                None
            })
            .unwrap();
        assert_eq!(
            seen.iter().map(|e| (e.at, e.waived)).collect::<Vec<_>>(),
            [(first, true), (second, true)]
        );
    }

    #[test]
    fn a_rejection_on_record_holds_every_token_until_an_operator_clears_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let now = at("2026-12-12T00:00:00Z");
        {
            let store = Arc::new(Store::open(&path).unwrap());
            let ledger = StoreSessionLedger::new(store, fingerprint("FAKE-TOKEN-a"));
            assert_eq!(admit(&ledger, now), Admission::Admitted);
            ledger.record_hold(Hold::CredentialRejected, now).unwrap();
            let holds = ledger.holds_on_record();
            assert!(holds.credential_rejected());
            assert_eq!(holds.rejection_matches_current_token(), Some(true));
        }
        let store = Arc::new(Store::open(&path).unwrap());
        let restarted = StoreSessionLedger::new(Arc::clone(&store), fingerprint("FAKE-TOKEN-a"));
        assert_eq!(
            admit(&restarted, now + chrono::Duration::hours(1)),
            Admission::Held("credential_rejected_on_record")
        );
        assert_eq!(
            restarted
                .holds_on_record()
                .rejection_matches_current_token(),
            Some(true)
        );
        drop(restarted);
        let changed = StoreSessionLedger::new(Arc::clone(&store), fingerprint("FAKE-TOKEN-b"));
        assert_eq!(
            admit(&changed, now + chrono::Duration::hours(2)),
            Admission::Held("credential_rejected_on_record"),
            "a new token file does not lift the hold"
        );
        let holds = changed.holds_on_record();
        assert!(holds.credential_rejected());
        assert_eq!(holds.rejection_matches_current_token(), Some(false));
        drop(changed);
        store
            .clear_gateway_hold(GatewayHold::CredentialRejected)
            .unwrap();
        let cleared = StoreSessionLedger::new(store, fingerprint("FAKE-TOKEN-b"));
        assert!(!cleared.holds_on_record().credential_rejected());
        assert_eq!(
            cleared.holds_on_record().rejection_matches_current_token(),
            None
        );
        assert_eq!(
            admit(&cleared, now + chrono::Duration::hours(3)),
            Admission::Admitted
        );
    }

    #[test]
    fn a_rejection_without_a_fingerprint_matches_no_token() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .record_gateway_hold(
                GatewayHold::CredentialRejected,
                None,
                at("2026-12-12T00:00:00Z"),
            )
            .unwrap();
        let holds = StoreSessionLedger::new(store, "fp".into()).holds_on_record();
        assert!(holds.credential_rejected());
        assert_eq!(holds.rejection_matches_current_token(), None);
    }

    #[test]
    fn unreadable_holds_count_as_on_record() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .execute_batch_for_test("DROP TABLE gateway_holds")
            .unwrap();
        let holds = StoreSessionLedger::new(store, "fp".into()).holds_on_record();
        assert!(holds.required_action());
        assert!(holds.credential_rejected());
        assert_eq!(holds.rejection_matches_current_token(), None);
    }

    /// The session gives up on a ledger call after its timeout and never
    /// sends that IDENTIFY: an admission still running then must not log
    /// one, or it would count against the cap.
    #[test]
    fn an_admission_past_its_limit_logs_no_identify() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path().join("cache.sqlite3")).unwrap());
        let ledger = StoreSessionLedger::new(Arc::clone(&store), "fp".into())
            .with_admission_limit(std::time::Duration::from_millis(300));
        let now = at("2026-12-12T00:00:00Z");
        let since = now - chrono::Duration::hours(24);
        let slow = ledger.admit_identify(since, now, &mut |_| {
            std::thread::sleep(std::time::Duration::from_millis(600));
            None
        });
        assert_eq!(slow, Err(LedgerError));
        assert!(store.gateway_identifies_since(since).unwrap().is_empty());
        assert_eq!(
            admit(&ledger, now + chrono::Duration::minutes(1)),
            Admission::Admitted,
            "the next admission starts a fresh limit"
        );
    }

    #[test]
    fn an_admission_ends_before_the_session_gives_up_on_it() {
        assert!(ADMISSION_LIMIT < discord_api::gateway_session::LEDGER_TIMEOUT);
    }

    #[test]
    fn a_hold_or_an_unreadable_record_refuses_any_identify() {
        let store = Store::open_in_memory().unwrap();
        let now = at("2026-12-12T00:00:00Z");
        assert_eq!(HoldsOnRecord::read(&store, "fp").identify_refusal(), None);
        store
            .record_gateway_hold(GatewayHold::RequiredAction, None, now)
            .unwrap();
        assert_eq!(
            HoldsOnRecord::read(&store, "fp").identify_refusal(),
            Some("required_action_on_record")
        );
        store
            .record_gateway_hold(GatewayHold::CredentialRejected, Some("other"), now)
            .unwrap();
        assert_eq!(
            HoldsOnRecord::read(&store, "fp").identify_refusal(),
            Some("credential_rejected_on_record"),
            "the rejection is named first"
        );
        store
            .execute_batch_for_test("DROP TABLE gateway_holds")
            .unwrap();
        assert_eq!(
            HoldsOnRecord::read(&store, "fp").identify_refusal(),
            Some("gateway_holds_unreadable")
        );
        let holds = HoldsOnRecord::default();
        holds.update(|holds| holds.required_action = true);
        assert_eq!(
            holds.identify_refusal(),
            Some("required_action_on_record"),
            "a hold this process recorded counts at once"
        );
    }

    /// The CACHE_BUSY of 2026-12-12: an admission while a READY flush takes
    /// the writer back to back, one step after the other, still gets it.
    #[test]
    fn an_admission_gets_the_writer_between_back_to_back_writes() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let store = Arc::new(Store::open_in_memory().unwrap());
        let ledger = StoreSessionLedger::new(Arc::clone(&store), "fp".into())
            .with_admission_limit(Duration::from_millis(500));
        let now = at("2026-12-12T17:38:48Z");
        let stop = AtomicBool::new(false);
        let admitted = std::thread::scope(|scope| {
            scope.spawn(|| {
                let flush =
                    store.bounded(AccessLimit::until(Instant::now() + Duration::from_secs(60)));
                while !stop.load(Ordering::Relaxed) {
                    let step = flush.lease_reader_for_test().unwrap();
                    std::thread::sleep(Duration::from_millis(5));
                    drop(step);
                }
            });
            std::thread::sleep(Duration::from_millis(20));
            let admitted =
                ledger.admit_identify(now - chrono::Duration::hours(24), now, &mut |_| None);
            stop.store(true, Ordering::Relaxed);
            admitted
        });
        assert_eq!(admitted, Ok(Admission::Admitted));
    }

    #[test]
    fn a_second_daemon_on_the_same_database_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let now = at("2026-12-12T00:00:00Z");
        let first = StoreSessionLedger::new(Arc::new(Store::open(&path).unwrap()), "fp".into());
        let second = StoreSessionLedger::new(Arc::new(Store::open(&path).unwrap()), "fp".into());
        assert_eq!(admit(&first, now), Admission::Admitted);
        assert_eq!(
            admit(&second, now + chrono::Duration::minutes(10)),
            Admission::Held("session_lock_held")
        );
        drop(first);
        assert_eq!(
            admit(&second, now + chrono::Duration::minutes(20)),
            Admission::Admitted,
            "the lock is free once the first process is gone"
        );
    }

    #[test]
    fn a_broken_table_makes_the_ledger_unavailable() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .execute_batch_for_test("DROP TABLE gateway_identifies")
            .unwrap();
        let ledger = StoreSessionLedger::new(store, "fp".into());
        let now = at("2026-12-12T00:00:00Z");
        assert_eq!(
            ledger.admit_identify(now, now, &mut |_| None),
            Err(LedgerError)
        );
        assert_eq!(ledger.mark_ready(now), Err(LedgerError));
    }

    #[test]
    fn a_required_action_holds_every_identify_across_restarts_until_an_operator_clears_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let now = at("2026-12-12T00:00:00Z");
        {
            let ledger =
                StoreSessionLedger::new(Arc::new(Store::open(&path).unwrap()), "fp".into());
            let holds = ledger.holds_on_record();
            assert!(!holds.required_action());
            assert_eq!(admit(&ledger, now), Admission::Admitted);
            ledger.record_hold(Hold::RequiredAction, now).unwrap();
            assert!(holds.required_action(), "ping sees the write at once");
            assert_eq!(
                admit(&ledger, now + chrono::Duration::minutes(10)),
                Admission::Held("required_action_on_record")
            );
        }
        let store = Arc::new(Store::open(&path).unwrap());
        let restarted = StoreSessionLedger::new(Arc::clone(&store), "fp".into());
        assert!(restarted.holds_on_record().required_action());
        assert_eq!(
            admit(&restarted, now + chrono::Duration::hours(1)),
            Admission::Held("required_action_on_record")
        );
        drop(restarted);
        store
            .clear_gateway_hold(GatewayHold::RequiredAction)
            .unwrap();
        let cleared = StoreSessionLedger::new(store, "fp".into());
        assert!(!cleared.holds_on_record().required_action());
        assert_eq!(
            admit(&cleared, now + chrono::Duration::hours(2)),
            Admission::Admitted
        );
    }

    #[test]
    fn a_hold_learned_counts_in_this_process_even_when_recording_it_failed() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let ledger = StoreSessionLedger::new(Arc::clone(&store), "fp".into());
        let holds = ledger.holds_on_record();
        store
            .execute_batch_for_test("DROP TABLE gateway_holds")
            .unwrap();
        let now = at("2026-12-12T00:00:00Z");
        assert_eq!(
            ledger.record_hold(Hold::RequiredAction, now),
            Err(LedgerError)
        );
        assert_eq!(
            ledger.record_hold(Hold::CredentialRejected, now),
            Err(LedgerError)
        );
        assert!(holds.required_action());
        assert!(holds.credential_rejected());
        assert_eq!(
            holds.identify_refusal(),
            Some("credential_rejected_on_record")
        );
    }

    /// The admission agrees with `ping`: holds unreadable at startup, or a
    /// hold this process learned but could not write, hold it although the
    /// store shows none.
    #[test]
    fn the_holds_this_process_counts_hold_the_admission_too() {
        let now = at("2026-12-12T00:00:00Z");
        let store = Arc::new(Store::open_in_memory().unwrap());
        store
            .execute_batch_for_test("ALTER TABLE gateway_holds RENAME TO gateway_holds_away")
            .unwrap();
        let unreadable = StoreSessionLedger::new(Arc::clone(&store), "fp".into());
        store
            .execute_batch_for_test("ALTER TABLE gateway_holds_away RENAME TO gateway_holds")
            .unwrap();
        assert_eq!(
            admit(&unreadable, now),
            Admission::Held("gateway_holds_unreadable")
        );
        let learned = StoreSessionLedger::new(Arc::clone(&store), "fp".into());
        learned.note_hold(Hold::RequiredAction);
        assert_eq!(
            admit(&learned, now),
            Admission::Held("required_action_on_record")
        );
        assert!(store
            .gateway_identifies_since(now - chrono::Duration::hours(24))
            .unwrap()
            .is_empty());
        let restarted = StoreSessionLedger::new(store, "fp".into());
        assert_eq!(admit(&restarted, now), Admission::Admitted);
    }

    #[test]
    fn a_noted_hold_counts_at_once_and_writes_nothing() {
        for (hold, reason) in [
            (Hold::RequiredAction, "required_action_on_record"),
            (Hold::CredentialRejected, "credential_rejected_on_record"),
        ] {
            let store = Arc::new(Store::open_in_memory().unwrap());
            let ledger = StoreSessionLedger::new(Arc::clone(&store), "fp".into());
            ledger.note_hold(hold);
            assert_eq!(ledger.holds_on_record().identify_refusal(), Some(reason));
            assert_eq!(HoldsOnRecord::read(&store, "fp").identify_refusal(), None);
        }
    }

    #[test]
    fn a_rejection_is_recorded_with_the_configured_tokens_fingerprint() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let ledger = StoreSessionLedger::new(Arc::clone(&store), fingerprint("FAKE-TOKEN-a"));
        ledger
            .record_hold(Hold::CredentialRejected, at("2026-12-12T00:00:00Z"))
            .unwrap();
        let record = store
            .gateway_hold(GatewayHold::CredentialRejected)
            .unwrap()
            .unwrap();
        assert_eq!(record.token_fingerprint, Some(fingerprint("FAKE-TOKEN-a")));
    }

    #[test]
    fn fingerprints_tell_tokens_apart_without_containing_them() {
        let a = fingerprint("FAKE-TOKEN-a");
        assert_eq!(a.len(), 16);
        assert_eq!(a, fingerprint("FAKE-TOKEN-a"));
        assert_ne!(a, fingerprint("FAKE-TOKEN-b"));
        assert!(!a.contains("FAKE"));
    }

    #[test]
    fn a_resaved_token_file_keeps_its_fingerprint() {
        assert_eq!(
            fingerprint("FAKE-TOKEN-a\n"),
            fingerprint("FAKE-TOKEN-a"),
            "whitespace around the token must not change what ping compares"
        );
        assert_eq!(
            fingerprint("  FAKE-TOKEN-a\r\n"),
            fingerprint("FAKE-TOKEN-a")
        );
    }
}
