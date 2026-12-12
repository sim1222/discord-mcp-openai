//! What a persistent Gateway session keeps across restarts: the log of its
//! IDENTIFYs, which spaces and caps them; holds that keep every IDENTIFY off
//! and background work paused (a credential Discord rejected, an action
//! Discord requires); a per-account session record saying when the session
//! was last live; and a lock that lets one process at a time run a session
//! over the database.
//!
//! Times are RFC 3339 UTC strings with millisecond precision and a `Z`
//! suffix, so they compare as text.

use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, ErrorCode, OptionalExtension, TransactionBehavior};
use serde_json::Value;

use super::{Store, StoreError};

/// IDENTIFYs older than this are pruned when a new one is logged.
const IDENTIFY_RETENTION_DAYS: i64 = 7;

/// One logged IDENTIFY.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GatewayIdentify {
    pub at: DateTime<Utc>,
    /// READY arrived for it.
    pub ready: bool,
    /// Its session stayed ready long enough to count as stable.
    pub stable: bool,
    /// An operator waived it for the rule on IDENTIFYs without READY; it was
    /// sent, so the cap and the spacing still count it.
    pub waived: bool,
}

/// A hold kept across restarts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayHold {
    /// Discord rejected a credential: no IDENTIFY with any token until an
    /// operator clears it. The fingerprint is kept for information only.
    CredentialRejected,
    /// Discord requires an action of the account: no IDENTIFY and no
    /// background work until an operator clears it.
    RequiredAction,
}

impl GatewayHold {
    fn key(self) -> &'static str {
        match self {
            Self::CredentialRejected => "credential_rejected",
            Self::RequiredAction => "required_action",
        }
    }
}

/// A recorded hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayHoldRecord {
    pub token_fingerprint: Option<String>,
    pub recorded_at: String,
}

/// What [`Store::admit_gateway_identify`] decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayAdmission<T> {
    /// The IDENTIFY is logged.
    Admitted,
    /// The policy deferred it.
    Deferred(T),
    /// A hold on record forbids it.
    Held(GatewayHold),
}

/// Held for the life of a process, it keeps other processes from running a
/// Gateway session over the same database. Released on drop or exit.
pub struct GatewaySessionLock {
    _held: Connection,
}

impl std::fmt::Debug for GatewaySessionLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatewaySessionLock")
    }
}

fn text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn identify(
    at: String,
    ready: bool,
    stable: bool,
    waived: bool,
) -> Result<GatewayIdentify, StoreError> {
    let at = DateTime::parse_from_rfc3339(&at)
        .map_err(|_| StoreError::Data("invalid gateway identify time".into()))?;
    Ok(GatewayIdentify {
        at: at.with_timezone(&Utc),
        ready,
        stable,
        waived,
    })
}

fn identifies_since(
    conn: &Connection,
    since: DateTime<Utc>,
) -> Result<Vec<GatewayIdentify>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT identified_at,ready,stable,waived FROM gateway_identifies WHERE identified_at>=?1 ORDER BY identified_at",
    )?;
    let rows = stmt
        .query_map([text(since)], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, bool>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(at, ready, stable, waived)| identify(at, ready, stable, waived))
        .collect()
}

/// The IDENTIFYs at or after `?1` and after the newest one that reached
/// READY, not READY themselves and not waived. Timestamps are stored in a
/// sortable form.
const TRAILING_UNREADY: &str = "ready=0 AND waived=0 AND identified_at>=?1 AND identified_at > \
     COALESCE((SELECT MAX(identified_at) FROM gateway_identifies WHERE ready=1), '')";

impl Store {
    /// Atomically: unless a hold is on record, run `policy` over the
    /// IDENTIFYs logged at or after `since`, and when it defers nothing, log
    /// an IDENTIFY at `at` and prune entries older than a week. A hold holds
    /// every token until it is cleared; a rejection is named first.
    pub fn admit_gateway_identify<T>(
        &self,
        since: DateTime<Utc>,
        at: DateTime<Utc>,
        policy: impl FnOnce(&[GatewayIdentify]) -> Option<T>,
    ) -> Result<GatewayAdmission<T>, StoreError> {
        let conn = self.writer()?;
        let tx = rusqlite::Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        for hold in [GatewayHold::CredentialRejected, GatewayHold::RequiredAction] {
            let on_record = tx
                .query_row(
                    "SELECT 1 FROM gateway_holds WHERE hold=?1",
                    [hold.key()],
                    |_| Ok(()),
                )
                .optional()?;
            if on_record.is_some() {
                return Ok(GatewayAdmission::Held(hold));
            }
        }
        let logged = identifies_since(&tx, since)?;
        if let Some(deferral) = policy(&logged) {
            tx.commit()?;
            return Ok(GatewayAdmission::Deferred(deferral));
        }
        tx.execute(
            "INSERT INTO gateway_identifies(identified_at,stable,ready) VALUES(?1,0,0)",
            [text(at)],
        )?;
        tx.execute(
            "DELETE FROM gateway_identifies WHERE identified_at<?1",
            [text(at - chrono::Duration::days(IDENTIFY_RETENTION_DAYS))],
        )?;
        tx.commit()?;
        Ok(GatewayAdmission::Admitted)
    }

    /// Forget the IDENTIFY logged at `at`: it was never sent.
    pub fn release_gateway_identify(&self, at: DateTime<Utc>) -> Result<(), StoreError> {
        self.writer()?.execute(
            "DELETE FROM gateway_identifies WHERE identified_at=?1",
            [text(at)],
        )?;
        Ok(())
    }

    /// IDENTIFYs logged at or after `since`. An entry dated in the future (the
    /// clock was stepped back) is included.
    pub fn gateway_identifies_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<GatewayIdentify>, StoreError> {
        let reader = self.reader()?;
        identifies_since(&reader, since)
    }

    /// How many IDENTIFYs logged at or after `since`, and after the newest
    /// one that reached READY, never reached READY themselves and are not
    /// waived.
    pub fn unready_gateway_identifies(&self, since: DateTime<Utc>) -> Result<usize, StoreError> {
        let count: i64 = self.reader()?.query_row(
            &format!("SELECT COUNT(*) FROM gateway_identifies WHERE {TRAILING_UNREADY}"),
            [text(since)],
            |row| row.get(0),
        )?;
        Ok(usize::try_from(count).unwrap_or(0))
    }

    /// Waive the IDENTIFYs [`Store::unready_gateway_identifies`] counts, so
    /// they no longer defer the session by the rule on IDENTIFYs without
    /// READY; they stay logged, and the cap and the spacing still count
    /// them. Returns how many.
    pub fn waive_unready_gateway_identifies(
        &self,
        since: DateTime<Utc>,
    ) -> Result<usize, StoreError> {
        Ok(self.writer()?.execute(
            &format!("UPDATE gateway_identifies SET waived=1 WHERE {TRAILING_UNREADY}"),
            [text(since)],
        )?)
    }

    /// Mark the IDENTIFY logged at `at` answered by READY.
    pub fn mark_gateway_identify_ready(&self, at: DateTime<Utc>) -> Result<(), StoreError> {
        self.writer()?.execute(
            "UPDATE gateway_identifies SET ready=1 WHERE identified_at=?1",
            [text(at)],
        )?;
        Ok(())
    }

    /// Mark the IDENTIFY logged at `at` stable.
    pub fn mark_gateway_identify_stable(&self, at: DateTime<Utc>) -> Result<(), StoreError> {
        self.writer()?.execute(
            "UPDATE gateway_identifies SET stable=1 WHERE identified_at=?1",
            [text(at)],
        )?;
        Ok(())
    }

    /// Record `hold`, for the token with `fingerprint` where it applies to
    /// one.
    pub fn record_gateway_hold(
        &self,
        hold: GatewayHold,
        fingerprint: Option<&str>,
        at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.writer()?.execute(
            "INSERT INTO gateway_holds(hold,token_fingerprint,recorded_at) VALUES(?1,?2,?3)
             ON CONFLICT(hold) DO UPDATE SET token_fingerprint=excluded.token_fingerprint,recorded_at=excluded.recorded_at",
            params![hold.key(), fingerprint, text(at)],
        )?;
        Ok(())
    }

    /// Clear `hold`.
    pub fn clear_gateway_hold(&self, hold: GatewayHold) -> Result<(), StoreError> {
        self.writer()?
            .execute("DELETE FROM gateway_holds WHERE hold=?1", [hold.key()])?;
        Ok(())
    }

    /// `hold`, if recorded.
    pub fn gateway_hold(&self, hold: GatewayHold) -> Result<Option<GatewayHoldRecord>, StoreError> {
        Ok(self
            .reader()?
            .query_row(
                "SELECT token_fingerprint,recorded_at FROM gateway_holds WHERE hold=?1",
                [hold.key()],
                |row| {
                    Ok(GatewayHoldRecord {
                        token_fingerprint: row.get(0)?,
                        recorded_at: row.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    /// The Gateway session lock of this database, unless another process
    /// or holder has it. The lock is an exclusive transaction on the
    /// database's `.gateway-session.lock` sidecar file; an in-memory store
    /// has nothing to share and always gets it.
    pub fn try_gateway_session_lock(&self) -> Result<Option<GatewaySessionLock>, StoreError> {
        let path = self
            .writer()?
            .path()
            .filter(|path| !path.is_empty())
            .map(|path| format!("{path}.gateway-session.lock"));
        let Some(path) = path else {
            return Ok(Some(GatewaySessionLock {
                _held: Connection::open_in_memory()?,
            }));
        };
        let held = Connection::open(&path)?;
        held.busy_timeout(Duration::ZERO)?;
        match held.execute_batch("BEGIN EXCLUSIVE") {
            Ok(()) => Ok(Some(GatewaySessionLock { _held: held })),
            Err(rusqlite::Error::SqliteFailure(failure, _))
                if matches!(
                    failure.code,
                    ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked
                ) =>
            {
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Replace the account's session record.
    pub fn save_gateway_session_record(
        &self,
        user: &str,
        record: &Value,
        at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.writer()?.execute(
            "INSERT INTO gateway_sessions(account_user_id,record_json,updated_at) VALUES(?1,?2,?3)
             ON CONFLICT(account_user_id) DO UPDATE SET record_json=excluded.record_json,updated_at=excluded.updated_at",
            params![user, record.to_string(), text(at)],
        )?;
        Ok(())
    }

    /// The account's session record, if one was saved.
    pub fn gateway_session_record(&self, user: &str) -> Result<Option<Value>, StoreError> {
        let encoded: Option<String> = self
            .reader()?
            .query_row(
                "SELECT record_json FROM gateway_sessions WHERE account_user_id=?1",
                [user],
                |row| row.get(0),
            )
            .optional()?;
        encoded
            .map(|value| {
                serde_json::from_str(&value)
                    .map_err(|_| StoreError::Data("invalid gateway session record".into()))
            })
            .transpose()
    }

    /// The account whose session record was saved last, with that record.
    pub fn latest_gateway_session_record(&self) -> Result<Option<(String, Value)>, StoreError> {
        let row: Option<(String, String)> = self
            .reader()?
            .query_row(
                "SELECT account_user_id,record_json FROM gateway_sessions ORDER BY updated_at DESC LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        row.map(|(user, value)| {
            serde_json::from_str(&value)
                .map(|record| (user, record))
                .map_err(|_| StoreError::Data("invalid gateway session record".into()))
        })
        .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    fn admit(store: &Store, at: DateTime<Utc>) -> GatewayAdmission<()> {
        store
            .admit_gateway_identify(at - chrono::Duration::days(1), at, |_| None)
            .unwrap()
    }

    #[test]
    fn identifies_without_ready_since_the_last_ready_one_are_counted_and_waived() {
        let store = Store::open_in_memory().unwrap();
        let since = at("2026-12-11T12:00:00Z");
        assert_eq!(store.unready_gateway_identifies(since).unwrap(), 0);
        for time in [
            "2026-12-10T00:00:00Z",
            "2026-12-12T00:00:00Z",
            "2026-12-12T01:00:00Z",
            "2026-12-12T02:00:00Z",
            "2026-12-12T03:00:00Z",
        ] {
            assert_eq!(admit(&store, at(time)), GatewayAdmission::Admitted);
        }
        assert_eq!(
            store.unready_gateway_identifies(since).unwrap(),
            4,
            "none in the window reached READY; the older one is outside it"
        );
        store
            .mark_gateway_identify_ready(at("2026-12-12T01:00:00Z"))
            .unwrap();
        assert_eq!(store.unready_gateway_identifies(since).unwrap(), 2);
        assert_eq!(store.waive_unready_gateway_identifies(since).unwrap(), 2);
        assert_eq!(store.unready_gateway_identifies(since).unwrap(), 0);
        let kept: Vec<_> = store
            .gateway_identifies_since(at("2026-12-01T00:00:00Z"))
            .unwrap()
            .into_iter()
            .map(|entry| (entry.at, entry.ready, entry.waived))
            .collect();
        assert_eq!(
            kept,
            [
                (at("2026-12-10T00:00:00Z"), false, false),
                (at("2026-12-12T00:00:00Z"), false, false),
                (at("2026-12-12T01:00:00Z"), true, false),
                (at("2026-12-12T02:00:00Z"), false, true),
                (at("2026-12-12T03:00:00Z"), false, true)
            ],
            "only the trailing IDENTIFYs without READY in the window are waived, and all stay"
        );
        assert_eq!(store.waive_unready_gateway_identifies(since).unwrap(), 0);
        assert_eq!(
            admit(&store, at("2026-12-12T04:00:00Z")),
            GatewayAdmission::Admitted
        );
        assert_eq!(
            store.unready_gateway_identifies(since).unwrap(),
            1,
            "a later one without READY counts again"
        );
    }

    #[test]
    fn the_identify_log_keeps_a_week_and_marks_ready_and_stable_sessions() {
        let store = Store::open_in_memory().unwrap();
        for time in [
            "2026-12-01T00:00:00Z",
            "2026-12-12T00:00:00Z",
            "2026-12-12T01:00:00Z",
            "2026-12-12T02:00:00Z",
        ] {
            assert_eq!(admit(&store, at(time)), GatewayAdmission::Admitted);
        }
        store
            .mark_gateway_identify_ready(at("2026-12-12T00:00:00Z"))
            .unwrap();
        store
            .mark_gateway_identify_stable(at("2026-12-12T00:00:00Z"))
            .unwrap();
        store
            .release_gateway_identify(at("2026-12-12T02:00:00Z"))
            .unwrap();
        let all = store
            .gateway_identifies_since(at("2026-11-01T00:00:00Z"))
            .unwrap();
        assert_eq!(
            all,
            [
                GatewayIdentify {
                    at: at("2026-12-12T00:00:00Z"),
                    ready: true,
                    stable: true,
                    waived: false
                },
                GatewayIdentify {
                    at: at("2026-12-12T01:00:00Z"),
                    ready: false,
                    stable: false,
                    waived: false
                },
            ],
            "older than a week is pruned, a released one is gone"
        );
        assert_eq!(
            store
                .gateway_identifies_since(at("2026-12-12T00:30:00Z"))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn the_policy_sees_the_window_and_a_deferral_logs_nothing() {
        let store = Store::open_in_memory().unwrap();
        admit(&store, at("2026-12-11T00:00:00Z"));
        admit(&store, at("2026-12-12T00:00:00Z"));
        let mut seen = Vec::new();
        let decided = store
            .admit_gateway_identify(
                at("2026-12-11T12:00:00Z"),
                at("2026-12-12T01:00:00Z"),
                |logged| {
                    seen = logged.to_vec();
                    Some("later")
                },
            )
            .unwrap();
        assert_eq!(decided, GatewayAdmission::Deferred("later"));
        assert_eq!(seen.len(), 1, "only the window");
        assert_eq!(
            store
                .gateway_identifies_since(at("2026-12-01T00:00:00Z"))
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn a_rejection_on_record_holds_every_token_until_cleared() {
        let store = Store::open_in_memory().unwrap();
        store
            .record_gateway_hold(
                GatewayHold::CredentialRejected,
                Some("fp"),
                at("2026-12-12T00:00:00Z"),
            )
            .unwrap();
        assert_eq!(
            admit(&store, at("2026-12-12T01:00:00Z")),
            GatewayAdmission::Held(GatewayHold::CredentialRejected)
        );
        assert!(store
            .gateway_identifies_since(at("2026-12-01T00:00:00Z"))
            .unwrap()
            .is_empty());
        assert!(
            store
                .gateway_hold(GatewayHold::CredentialRejected)
                .unwrap()
                .is_some(),
            "an admission never clears the hold, whatever the token"
        );
        store
            .clear_gateway_hold(GatewayHold::CredentialRejected)
            .unwrap();
        assert_eq!(
            admit(&store, at("2026-12-12T02:00:00Z")),
            GatewayAdmission::Admitted
        );
    }

    #[test]
    fn a_required_action_on_record_holds_every_identify_until_cleared() {
        let store = Store::open_in_memory().unwrap();
        store
            .record_gateway_hold(
                GatewayHold::RequiredAction,
                None,
                at("2026-12-12T00:00:00Z"),
            )
            .unwrap();
        assert_eq!(
            admit(&store, at("2026-12-12T01:00:00Z")),
            GatewayAdmission::Held(GatewayHold::RequiredAction)
        );
        assert!(store
            .gateway_identifies_since(at("2026-12-01T00:00:00Z"))
            .unwrap()
            .is_empty());
        store
            .record_gateway_hold(
                GatewayHold::CredentialRejected,
                Some("fp"),
                at("2026-12-12T01:30:00Z"),
            )
            .unwrap();
        assert_eq!(
            admit(&store, at("2026-12-12T02:00:00Z")),
            GatewayAdmission::Held(GatewayHold::CredentialRejected),
            "the rejection is named first"
        );
        store
            .clear_gateway_hold(GatewayHold::CredentialRejected)
            .unwrap();
        assert_eq!(
            admit(&store, at("2026-12-12T03:00:00Z")),
            GatewayAdmission::Held(GatewayHold::RequiredAction)
        );
        store
            .clear_gateway_hold(GatewayHold::RequiredAction)
            .unwrap();
        assert_eq!(
            admit(&store, at("2026-12-12T04:00:00Z")),
            GatewayAdmission::Admitted
        );
    }

    #[test]
    fn holds_are_recorded_and_cleared() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(
            store.gateway_hold(GatewayHold::RequiredAction).unwrap(),
            None
        );
        store
            .record_gateway_hold(
                GatewayHold::RequiredAction,
                None,
                at("2026-12-12T00:00:00Z"),
            )
            .unwrap();
        assert_eq!(
            store.gateway_hold(GatewayHold::RequiredAction).unwrap(),
            Some(GatewayHoldRecord {
                token_fingerprint: None,
                recorded_at: "2026-12-12T00:00:00.000Z".into()
            })
        );
        store
            .clear_gateway_hold(GatewayHold::RequiredAction)
            .unwrap();
        assert_eq!(
            store.gateway_hold(GatewayHold::RequiredAction).unwrap(),
            None
        );
    }

    #[test]
    fn one_holder_of_the_session_lock_per_database_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let first = Store::open(&path).unwrap();
        let second = Store::open(&path).unwrap();
        let held = first.try_gateway_session_lock().unwrap();
        assert!(held.is_some());
        assert!(second.try_gateway_session_lock().unwrap().is_none());
        assert!(first.try_gateway_session_lock().unwrap().is_none());
        drop(held);
        assert!(second.try_gateway_session_lock().unwrap().is_some());
        let memory = Store::open_in_memory().unwrap();
        assert!(memory.try_gateway_session_lock().unwrap().is_some());
    }

    #[test]
    fn session_records_are_per_account() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.gateway_session_record("7").unwrap(), None);
        store
            .save_gateway_session_record(
                "7",
                &json!({"last_live_at":"a"}),
                at("2026-12-12T00:00:00Z"),
            )
            .unwrap();
        store
            .save_gateway_session_record(
                "7",
                &json!({"last_live_at":"b"}),
                at("2026-12-12T00:10:00Z"),
            )
            .unwrap();
        assert_eq!(
            store.gateway_session_record("7").unwrap(),
            Some(json!({"last_live_at":"b"}))
        );
        assert_eq!(
            store.latest_gateway_session_record().unwrap(),
            Some(("7".into(), json!({"last_live_at":"b"})))
        );
        // Discovery readers never see it.
        assert!(store
            .account_discovery_blocked_operations("7")
            .unwrap()
            .is_empty());
    }
}
