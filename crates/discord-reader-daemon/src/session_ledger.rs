//! The persistent session's ledger, kept in the store: IDENTIFY spacing,
//! caps and holds survive restarts, and one process at a time runs a
//! session over the database.

use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use discord_api::gateway_session::{
    Admission, Deferral, LedgerError, LoggedIdentify, SessionLedger,
};
use discord_store::sqlite::gateway_records::{GatewayAdmission, GatewayHold, GatewaySessionLock};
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

/// [`SessionLedger`] over the store. It admits IDENTIFYs only while this
/// process holds the database's Gateway session lock, and never for a
/// token whose rejection is on record.
pub struct StoreSessionLedger {
    store: Arc<Store>,
    fingerprint: String,
    lock: Mutex<Option<GatewaySessionLock>>,
}

impl StoreSessionLedger {
    /// A ledger for the token with `fingerprint`, from [`token_fingerprint`]
    /// of the token as configured.
    pub fn new(store: Arc<Store>, fingerprint: String) -> Self {
        Self {
            store,
            fingerprint,
            lock: Mutex::new(None),
        }
    }

    /// Whether this process holds the session lock, taking it if free.
    fn holds_lock(&self) -> Result<bool, LedgerError> {
        let mut lock = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        if lock.is_none() {
            *lock = self.store.try_gateway_session_lock().map_err(unavailable)?;
            if lock.is_none() {
                tracing::warn!("another process runs the gateway session over this database");
            }
        }
        Ok(lock.is_some())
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
        if !self.holds_lock()? {
            return Ok(Admission::Held("session_lock_held"));
        }
        let admission = self
            .store
            .admit_gateway_identify(&self.fingerprint, since, at, |logged| {
                let logged: Vec<LoggedIdentify> = logged
                    .iter()
                    .map(|entry| LoggedIdentify {
                        at: entry.at,
                        ready: entry.ready,
                        stable: entry.stable,
                    })
                    .collect();
                policy(&logged)
            })
            .map_err(unavailable)?;
        Ok(match admission {
            GatewayAdmission::Admitted => Admission::Admitted,
            GatewayAdmission::Deferred(deferral) => Admission::Deferred(deferral),
            GatewayAdmission::CredentialRejected => {
                Admission::Held("credential_rejected_on_record")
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

    fn record_rejection(&self, at: DateTime<Utc>) -> Result<(), LedgerError> {
        self.store
            .record_gateway_hold(GatewayHold::CredentialRejected, Some(&self.fingerprint), at)
            .map_err(unavailable)
    }

    fn record_required_action(&self, present: bool, at: DateTime<Utc>) -> Result<(), LedgerError> {
        if present {
            self.store
                .record_gateway_hold(GatewayHold::RequiredAction, None, at)
        } else {
            self.store.clear_gateway_hold(GatewayHold::RequiredAction)
        }
        .map_err(unavailable)
    }
}

/// Whether Discord required an action of the account when a session last
/// said so. Unknown counts as required: background work stays paused.
pub fn required_action_on_record(store: &Store) -> bool {
    store
        .gateway_hold(GatewayHold::RequiredAction)
        .map(|hold| hold.is_some())
        .unwrap_or_else(|error| {
            tracing::warn!(
                code = error.code(),
                "required action on record unreadable; pausing background rounds"
            );
            true
        })
}

#[cfg(test)]
mod tests {
    use super::*;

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
                stable: true
            }]
        );
    }

    #[test]
    fn a_rejection_on_record_holds_the_same_token_after_a_restart_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let now = at("2026-12-12T00:00:00Z");
        {
            let store = Arc::new(Store::open(&path).unwrap());
            let ledger = StoreSessionLedger::new(store, fingerprint("FAKE-TOKEN-a"));
            assert_eq!(admit(&ledger, now), Admission::Admitted);
            ledger.record_rejection(now).unwrap();
        }
        let store = Arc::new(Store::open(&path).unwrap());
        let restarted = StoreSessionLedger::new(Arc::clone(&store), fingerprint("FAKE-TOKEN-a"));
        assert_eq!(
            admit(&restarted, now + chrono::Duration::hours(1)),
            Admission::Held("credential_rejected_on_record")
        );
        drop(restarted);
        let changed = StoreSessionLedger::new(store, fingerprint("FAKE-TOKEN-b"));
        assert_eq!(
            admit(&changed, now + chrono::Duration::hours(2)),
            Admission::Admitted,
            "a new token file clears the hold"
        );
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
    fn required_action_is_kept_across_restarts_until_a_session_clears_it() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let ledger = StoreSessionLedger::new(Arc::clone(&store), "fp".into());
        let now = at("2026-12-12T00:00:00Z");
        assert!(!required_action_on_record(&store));
        ledger.record_required_action(true, now).unwrap();
        assert!(required_action_on_record(&store));
        ledger.record_required_action(false, now).unwrap();
        assert!(!required_action_on_record(&store));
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
            "whitespace around the token must not clear a rejection on record"
        );
        assert_eq!(
            fingerprint("  FAKE-TOKEN-a\r\n"),
            fingerprint("FAKE-TOKEN-a")
        );
    }
}
