//! The operator's switch deciding whether and how the daemon may open Discord Gateway sessions.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use discord_api::account_observation::{AccountObservation, AccountObserver, ObservationError};
use discord_api::gateway_session::{
    GatewaySessionStarter, SessionConfig, SessionHandle, SessionLedger, SessionStartError,
};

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

    /// Observe the account through `observer` in `on_demand` mode; otherwise
    /// return `None` without touching `observer`.
    #[allow(clippy::disallowed_methods)]
    pub(crate) async fn observe<O: AccountObserver>(
        &self,
        observer: &O,
    ) -> Option<Result<AccountObservation, ObservationError>> {
        match self.mode {
            GatewayMode::OnDemand => Some(observer.observe_account().await),
            GatewayMode::Disabled | GatewayMode::Persistent => None,
        }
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
    use std::future::Future;
    use std::sync::atomic::AtomicUsize;

    /// Counts calls when `observe_account` is called, before any polling.
    #[derive(Default)]
    struct CountingObserver {
        calls: AtomicUsize,
    }

    impl AccountObserver for CountingObserver {
        fn observe_account(
            &self,
        ) -> impl Future<Output = Result<AccountObservation, ObservationError>> + Send {
            self.calls.fetch_add(1, Ordering::SeqCst);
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

    #[tokio::test]
    async fn only_on_demand_calls_the_observer() {
        for (mode, calls) in [
            (GatewayMode::OnDemand, 1),
            (GatewayMode::Disabled, 0),
            (GatewayMode::Persistent, 0),
        ] {
            let observer = CountingObserver::default();
            let answer = GatewayObservation::new(mode).observe(&observer).await;
            assert_eq!(answer.is_some(), calls == 1, "{mode:?}");
            assert_eq!(observer.calls.load(Ordering::SeqCst), calls, "{mode:?}");
        }
    }

    #[tokio::test]
    async fn on_demand_passes_the_observers_answer_through() {
        let answer = GatewayObservation::new(GatewayMode::OnDemand)
            .observe(&CountingObserver::default())
            .await;
        assert!(matches!(answer, Some(Err(ObservationError::Timeout))));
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
