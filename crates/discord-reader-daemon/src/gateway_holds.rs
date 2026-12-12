//! The operator's view of the Gateway holds a cache database keeps, and their
//! clearing: `discord-reader-daemon gateway-holds`. It never loads the
//! credential and never talks to Discord.

use std::path::Path;

use chrono::{DateTime, Utc};
use discord_api::gateway_session::SessionConfig;
use discord_store::sqlite::gateway_records::GatewayHold;
use discord_store::{Store, StoreError};

/// A hold an operator can clear.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorHold {
    /// Discord required an action of the account.
    RequiredAction,
    /// Discord rejected a credential; no IDENTIFY is sent in any mode, with
    /// any token, until it is cleared.
    CredentialRejected,
    /// IDENTIFYs in the window that never reached READY keep the session
    /// from identifying.
    IdentifyWithoutReady,
}

impl std::str::FromStr for OperatorHold {
    type Err = UnknownHold;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "required_action" => Ok(Self::RequiredAction),
            "credential_rejected" => Ok(Self::CredentialRejected),
            "identify_without_ready" => Ok(Self::IdentifyWithoutReady),
            other => Err(UnknownHold(other.to_owned())),
        }
    }
}

/// A hold name that is none of [`OperatorHold`]'s.
#[derive(Debug, thiserror::Error)]
#[error(
    "unknown hold {0:?}; expected required_action, credential_rejected or identify_without_ready"
)]
pub struct UnknownHold(String);

/// What `gateway-holds` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldsCommand {
    List,
    Clear(OperatorHold),
}

/// Why `gateway-holds` did nothing.
#[derive(Debug, thiserror::Error)]
pub enum HoldsCommandError {
    #[error("no cache database at {0}")]
    NoDatabase(String),
    #[error(
        "a running daemon holds the gateway session lock of this database; stop the service first"
    )]
    DaemonRunning,
    #[error("cache database: {0}")]
    Store(#[from] StoreError),
}

/// Run `command` at `now` over the existing database at `database` while
/// holding its Gateway session lock, so no daemon in `persistent` mode runs
/// meanwhile. Returns the text to print.
pub fn run_holds_command(
    database: &Path,
    command: HoldsCommand,
    now: DateTime<Utc>,
) -> Result<String, HoldsCommandError> {
    if !database.is_file() {
        return Err(HoldsCommandError::NoDatabase(
            database.display().to_string(),
        ));
    }
    let store = Store::open_existing(database)?;
    let Some(_lock) = store.try_gateway_session_lock()? else {
        return Err(HoldsCommandError::DaemonRunning);
    };
    // The window the session counts IDENTIFYs in; older ones defer nothing.
    let since = chrono::Duration::from_std(SessionConfig::default().identify_window)
        .ok()
        .and_then(|window| now.checked_sub_signed(window))
        .unwrap_or(DateTime::<Utc>::MIN_UTC);
    match command {
        HoldsCommand::List => list(&store, since),
        HoldsCommand::Clear(hold) => clear(&store, hold, since),
    }
}

fn list(store: &Store, since: DateTime<Utc>) -> Result<String, HoldsCommandError> {
    let on_record = |hold| -> Result<String, StoreError> {
        Ok(match store.gateway_hold(hold)? {
            Some(record) => format!("on record since {}", record.recorded_at),
            None => "none".to_owned(),
        })
    };
    Ok(format!(
        "required_action: {}\n\
         credential_rejected: {}\n\
         identify_without_ready: {} IDENTIFYs without READY since the last READY in the last 24 h\n",
        on_record(GatewayHold::RequiredAction)?,
        on_record(GatewayHold::CredentialRejected)?,
        store.unready_gateway_identifies(since)?,
    ))
}

fn clear(
    store: &Store,
    hold: OperatorHold,
    since: DateTime<Utc>,
) -> Result<String, HoldsCommandError> {
    const APPLY: &str = "start the daemon again to apply";
    let record = match hold {
        OperatorHold::RequiredAction => GatewayHold::RequiredAction,
        OperatorHold::CredentialRejected => GatewayHold::CredentialRejected,
        OperatorHold::IdentifyWithoutReady => {
            let waived = store.waive_unready_gateway_identifies(since)?;
            return Ok(format!(
                "waived {waived} IDENTIFYs without READY; they still count for the daily cap \
                 and the spacing; {APPLY}\n"
            ));
        }
    };
    let name = match hold {
        OperatorHold::RequiredAction => "required_action",
        _ => "credential_rejected",
    };
    if store.gateway_hold(record)?.is_none() {
        return Ok(format!("{name} was not on record\n"));
    }
    store.clear_gateway_hold(record)?;
    Ok(format!("cleared {name}; {APPLY}\n"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::{DateTime, Utc};
    use discord_api::gateway_session::{Admission, SessionLedger};

    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    fn run(path: &Path, command: HoldsCommand) -> Result<String, HoldsCommandError> {
        run_holds_command(path, command, at("2026-12-12T06:00:00Z"))
    }

    /// A database with both holds and two IDENTIFYs without READY after a
    /// READY one in the last 24 h, one older without READY, closed again.
    fn held_database(dir: &tempfile::TempDir) -> std::path::PathBuf {
        let path = dir.path().join("cache.sqlite3");
        let store = Store::open(&path).unwrap();
        for time in [
            "2026-12-10T00:00:00Z",
            "2026-12-12T00:00:00Z",
            "2026-12-12T01:00:00Z",
            "2026-12-12T02:00:00Z",
        ] {
            let time = at(time);
            store
                .admit_gateway_identify(time - chrono::Duration::days(1), time, |_| None::<()>)
                .unwrap();
        }
        store
            .mark_gateway_identify_ready(at("2026-12-12T00:00:00Z"))
            .unwrap();
        store
            .record_gateway_hold(
                GatewayHold::CredentialRejected,
                Some("0123456789abcdef"),
                at("2026-12-12T03:00:00Z"),
            )
            .unwrap();
        store
            .record_gateway_hold(
                GatewayHold::RequiredAction,
                None,
                at("2026-12-12T04:00:00Z"),
            )
            .unwrap();
        path
    }

    #[test]
    fn hold_names_parse_and_unknown_ones_are_refused() {
        assert_eq!(
            "identify_without_ready".parse::<OperatorHold>().unwrap(),
            OperatorHold::IdentifyWithoutReady
        );
        assert_eq!(
            "credential_rejected".parse::<OperatorHold>().unwrap(),
            OperatorHold::CredentialRejected
        );
        assert!("session_lock".parse::<OperatorHold>().is_err());
    }

    #[test]
    fn list_names_every_hold_without_the_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let path = held_database(&dir);
        let text = run(&path, HoldsCommand::List).unwrap();
        assert!(
            text.contains("required_action: on record since 2026-12-12T04:00:00"),
            "{text}"
        );
        assert!(
            text.contains("credential_rejected: on record since 2026-12-12T03:00:00"),
            "{text}"
        );
        assert!(
            text.contains("identify_without_ready: 2 IDENTIFYs"),
            "{text}"
        );
        assert!(!text.contains("0123456789abcdef"), "{text}");

        let empty = dir.path().join("empty.sqlite3");
        drop(Store::open(&empty).unwrap());
        let text = run(&empty, HoldsCommand::List).unwrap();
        assert_eq!(
            text,
            "required_action: none\ncredential_rejected: none\n\
             identify_without_ready: 0 IDENTIFYs without READY since the last READY in the last 24 h\n"
        );
    }

    #[test]
    fn clear_removes_only_the_named_hold() {
        let dir = tempfile::tempdir().unwrap();
        let path = held_database(&dir);
        let text = run(&path, HoldsCommand::Clear(OperatorHold::CredentialRejected)).unwrap();
        assert!(text.starts_with("cleared credential_rejected"), "{text}");
        let store = Store::open(&path).unwrap();
        assert!(store
            .gateway_hold(GatewayHold::CredentialRejected)
            .unwrap()
            .is_none());
        assert!(store
            .gateway_hold(GatewayHold::RequiredAction)
            .unwrap()
            .is_some());
        assert_eq!(
            store
                .unready_gateway_identifies(at("2026-12-11T06:00:00Z"))
                .unwrap(),
            2
        );
        drop(store);

        run(&path, HoldsCommand::Clear(OperatorHold::RequiredAction)).unwrap();
        let text = run(
            &path,
            HoldsCommand::Clear(OperatorHold::IdentifyWithoutReady),
        )
        .unwrap();
        assert!(
            text.starts_with("waived 2 IDENTIFYs without READY"),
            "{text}"
        );
        let store = Store::open(&path).unwrap();
        assert!(store
            .gateway_hold(GatewayHold::RequiredAction)
            .unwrap()
            .is_none());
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
                (at("2026-12-12T00:00:00Z"), true, false),
                (at("2026-12-12T01:00:00Z"), false, true),
                (at("2026-12-12T02:00:00Z"), false, true)
            ],
            "waived IDENTIFYs stay and still count for the cap and the spacing; \
             one outside the window defers nothing and is left as it was"
        );
        drop(store);
        let again = run(&path, HoldsCommand::Clear(OperatorHold::RequiredAction)).unwrap();
        assert_eq!(again, "required_action was not on record\n");
    }

    #[test]
    fn a_running_persistent_daemon_keeps_the_command_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = held_database(&dir);
        let daemon =
            crate::StoreSessionLedger::new(Arc::new(Store::open(&path).unwrap()), "fp".into());
        let now = at("2026-12-12T05:00:00Z");
        assert_eq!(
            daemon.admit_identify(now, now, &mut |_| None).unwrap(),
            Admission::Held("credential_rejected_on_record"),
            "the ledger took the session lock"
        );
        let refused =
            run(&path, HoldsCommand::Clear(OperatorHold::CredentialRejected)).unwrap_err();
        assert!(
            matches!(refused, HoldsCommandError::DaemonRunning),
            "{refused}"
        );
        assert!(matches!(
            run(&path, HoldsCommand::List),
            Err(HoldsCommandError::DaemonRunning)
        ));
        drop(daemon);
        let store = Store::open(&path).unwrap();
        assert!(store
            .gateway_hold(GatewayHold::CredentialRejected)
            .unwrap()
            .is_some());
    }

    #[test]
    fn a_missing_database_is_refused_and_not_created() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.sqlite3");
        assert!(matches!(
            run(&path, HoldsCommand::List),
            Err(HoldsCommandError::NoDatabase(_))
        ));
        assert!(!path.exists());
    }
}
