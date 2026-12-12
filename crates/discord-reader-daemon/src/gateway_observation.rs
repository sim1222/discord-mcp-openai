//! The operator's switch deciding whether and how the daemon may open Discord Gateway sessions.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use discord_api::account_observation::{AccountObservation, AccountObserver, ObservationError};
use discord_api::gateway_session::{
    GatewaySessionStarter, HoldLedger, SessionConfig, SessionHandle, SessionLedger,
    SessionStartError,
};

use crate::StoreSessionLedger;

/// How the daemon may use the Discord Gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayMode {
    /// Never.
    Disabled,
    /// `get_read_state(refresh=true)` opens one short session.
    OnDemand,
    /// One long-lived session per process, started at startup; never a short one.
    Persistent,
}

impl GatewayMode {
    /// `"disabled"`, `"on_demand"` or `"persistent"`, as logged and reported.
    pub fn name(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::OnDemand => "on_demand",
            Self::Persistent => "persistent",
        }
    }
}

/// What a request for a short Gateway observation got.
#[derive(Debug)]
pub(crate) enum ShortObservation {
    /// A short session ran; its answer.
    Observed(Result<AccountObservation, ObservationError>),
    /// No session was opened; the reason names why: the mode, or a hold on
    /// record.
    Refused(&'static str),
}

/// The single gate every Gateway session of the daemon goes through.
///
/// [`GatewayObservation::observe`] opens short sessions (`on_demand` only) and
/// [`GatewayObservation::start_session`] starts the persistent one
/// (`persistent` only, at most once per gate). Clippy enforces that nothing
/// else does: the daemon denies `disallowed_methods` on both underlying calls
/// (see the crate's `clippy.toml`), and only these two methods allow them.
#[derive(Debug)]
pub struct GatewayObservation {
    mode: GatewayMode,
    session_started: AtomicBool,
}

impl GatewayObservation {
    pub fn new(mode: GatewayMode) -> Self {
        Self {
            mode,
            session_started: AtomicBool::new(false),
        }
    }

    pub fn mode(&self) -> GatewayMode {
        self.mode
    }

    /// The canonical mode name, as configured, logged and reported.
    pub fn name(&self) -> &'static str {
        self.mode.name()
    }

    /// Observe the account through `observer` in `on_demand` mode while
    /// `ledger` has no hold on record; otherwise refuse without touching
    /// `observer`, so no IDENTIFY is sent. A hold the short session meets
    /// is recorded in `ledger`.
    #[allow(clippy::disallowed_methods)]
    pub(crate) async fn observe<O: AccountObserver>(
        &self,
        observer: &O,
        ledger: &Arc<StoreSessionLedger>,
    ) -> ShortObservation {
        if self.mode != GatewayMode::OnDemand {
            return ShortObservation::Refused("gateway_observation_disabled");
        }
        if let Some(hold) = ledger.holds_on_record().identify_refusal() {
            return ShortObservation::Refused(hold);
        }
        let holds: Arc<dyn HoldLedger> = Arc::clone(ledger) as _;
        ShortObservation::Observed(observer.observe_account(holds).await)
    }

    /// Start the persistent session through `starter` in `persistent` mode,
    /// the first time only; otherwise return `None` without touching
    /// `starter`.
    #[allow(clippy::disallowed_methods)]
    pub fn start_session<S: GatewaySessionStarter>(
        &self,
        starter: &S,
        ledger: Arc<dyn SessionLedger>,
        config: SessionConfig,
    ) -> Option<Result<SessionHandle, SessionStartError>> {
        if self.mode != GatewayMode::Persistent || self.session_started.swap(true, Ordering::SeqCst)
        {
            return None;
        }
        Some(starter.start_gateway_session(ledger, config))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HoldsOnRecord;
    use discord_api::gateway_session::Hold;
    use std::future::Future;
    use std::sync::atomic::AtomicUsize;

    /// Counts calls when `observe_account` is called, before any polling,
    /// and records `learns` in the holds it is given, as a short session
    /// that met it does.
    #[derive(Default)]
    struct CountingObserver {
        calls: AtomicUsize,
        learns: Option<Hold>,
    }

    impl AccountObserver for CountingObserver {
        fn observe_account(
            &self,
            holds: Arc<dyn HoldLedger>,
        ) -> impl Future<Output = Result<AccountObservation, ObservationError>> + Send {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(hold) = self.learns {
                holds.record_hold(hold, chrono::Utc::now()).unwrap();
            }
            async { Err(ObservationError::Timeout) }
        }
    }

    #[derive(Default)]
    struct CountingStarter {
        calls: AtomicUsize,
    }

    impl GatewaySessionStarter for CountingStarter {
        fn start_gateway_session(
            &self,
            _ledger: Arc<dyn SessionLedger>,
            _config: SessionConfig,
        ) -> Result<SessionHandle, SessionStartError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(SessionStartError::Unsupported)
        }
    }

    fn start(gate: &GatewayObservation, starter: &CountingStarter) -> bool {
        let ledger = crate::StoreSessionLedger::new(
            Arc::new(discord_store::Store::open_in_memory().unwrap()),
            "fp".into(),
        );
        gate.start_session(starter, Arc::new(ledger), SessionConfig::default())
            .is_some()
    }

    fn no_holds() -> Arc<StoreSessionLedger> {
        holds_after("SELECT 1")
    }

    /// The ledger of a database where `setup` ran.
    fn holds_after(setup: &str) -> Arc<StoreSessionLedger> {
        let store = discord_store::Store::open_in_memory().unwrap();
        store.execute_batch_for_test(setup).unwrap();
        Arc::new(StoreSessionLedger::new(Arc::new(store), "fp".into()))
    }

    #[tokio::test]
    async fn only_on_demand_calls_the_observer() {
        for (mode, calls) in [
            (GatewayMode::OnDemand, 1),
            (GatewayMode::Disabled, 0),
            (GatewayMode::Persistent, 0),
        ] {
            let observer = CountingObserver::default();
            let answer = GatewayObservation::new(mode)
                .observe(&observer, &no_holds())
                .await;
            match answer {
                ShortObservation::Observed(_) => assert_eq!(calls, 1, "{mode:?}"),
                ShortObservation::Refused(reason) => {
                    assert_eq!(calls, 0, "{mode:?}");
                    assert_eq!(reason, "gateway_observation_disabled", "{mode:?}");
                }
            }
            assert_eq!(observer.calls.load(Ordering::SeqCst), calls, "{mode:?}");
        }
    }

    #[tokio::test]
    async fn on_demand_passes_the_observers_answer_through() {
        let answer = GatewayObservation::new(GatewayMode::OnDemand)
            .observe(&CountingObserver::default(), &no_holds())
            .await;
        assert!(matches!(
            answer,
            ShortObservation::Observed(Err(ObservationError::Timeout))
        ));
    }

    /// Option A: a hold on record keeps every IDENTIFY of the process off,
    /// the short session's too; an unreadable record counts as one.
    #[tokio::test]
    async fn a_hold_on_record_keeps_the_short_session_off() {
        for (setup, reason) in [
            (
                "INSERT INTO gateway_holds(hold,token_fingerprint,recorded_at)
                 VALUES('credential_rejected','other','2026-12-12T00:00:00Z')",
                "credential_rejected_on_record",
            ),
            (
                "INSERT INTO gateway_holds(hold,token_fingerprint,recorded_at)
                 VALUES('required_action',NULL,'2026-12-12T00:00:00Z')",
                "required_action_on_record",
            ),
            ("DROP TABLE gateway_holds", "gateway_holds_unreadable"),
        ] {
            let observer = CountingObserver::default();
            let answer = GatewayObservation::new(GatewayMode::OnDemand)
                .observe(&observer, &holds_after(setup))
                .await;
            assert!(
                matches!(answer, ShortObservation::Refused(refused) if refused == reason),
                "{reason}"
            );
            assert_eq!(
                observer.calls.load(Ordering::SeqCst),
                0,
                "no connection: {reason}"
            );
        }
        let observer = CountingObserver::default();
        let answer = GatewayObservation::new(GatewayMode::OnDemand)
            .observe(&observer, &holds_after("SELECT 1"))
            .await;
        assert!(matches!(answer, ShortObservation::Observed(_)));
        assert_eq!(
            observer.calls.load(Ordering::SeqCst),
            1,
            "nothing on record"
        );
    }

    /// What a short session learns is recorded through the ledger the gate
    /// hands it, and keeps the next one off.
    #[tokio::test]
    async fn what_a_short_session_learns_keeps_the_next_one_off() {
        for (hold, reason) in [
            (Hold::CredentialRejected, "credential_rejected_on_record"),
            (Hold::RequiredAction, "required_action_on_record"),
        ] {
            let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
            let ledger = Arc::new(StoreSessionLedger::new(Arc::clone(&store), "fp".into()));
            let gate = GatewayObservation::new(GatewayMode::OnDemand);
            let observer = CountingObserver {
                learns: Some(hold),
                ..Default::default()
            };
            assert!(matches!(
                gate.observe(&observer, &ledger).await,
                ShortObservation::Observed(_)
            ));
            assert!(
                matches!(gate.observe(&observer, &ledger).await, ShortObservation::Refused(refused) if refused == reason),
                "{reason}"
            );
            assert_eq!(observer.calls.load(Ordering::SeqCst), 1, "{reason}");
            assert_eq!(
                HoldsOnRecord::read(&store, "fp").identify_refusal(),
                Some(reason),
                "kept for a restart: {reason}"
            );
        }
    }

    #[test]
    fn persistent_starts_one_session_per_gate() {
        let starter = CountingStarter::default();
        let gate = GatewayObservation::new(GatewayMode::Persistent);
        assert!(start(&gate, &starter));
        assert!(!start(&gate, &starter), "a second start is refused");
        assert_eq!(starter.calls.load(Ordering::SeqCst), 1);
        let other = GatewayObservation::new(GatewayMode::Persistent);
        assert!(start(&other, &starter), "gates do not share the flag");
    }

    #[test]
    fn other_modes_never_start_a_session() {
        let starter = CountingStarter::default();
        for mode in [GatewayMode::OnDemand, GatewayMode::Disabled] {
            assert!(!start(&GatewayObservation::new(mode), &starter));
        }
        assert_eq!(starter.calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn names_are_the_canonical_values() {
        assert_eq!(GatewayMode::OnDemand.name(), "on_demand");
        assert_eq!(GatewayMode::Disabled.name(), "disabled");
        assert_eq!(GatewayMode::Persistent.name(), "persistent");
    }
}
