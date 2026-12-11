//! The operator's switch deciding whether the daemon may open a Discord Gateway session.

use discord_api::account_observation::{AccountObservation, AccountObserver, ObservationError};

/// Whether the daemon may open a Discord Gateway session to observe the account.
///
/// Every account observation in the daemon goes through
/// [`GatewayObservation::observe`], so `Disabled` guarantees that no Gateway
/// session is opened, whatever a caller asks for. Clippy enforces this: the
/// daemon denies `disallowed_methods` on `AccountObserver::observe_account`
/// (see the crate's `clippy.toml`), and only `observe` allows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayObservation {
    Enabled,
    Disabled,
}

impl GatewayObservation {
    /// `"enabled"` or `"disabled"`, as configured, logged and reported.
    pub fn name(self) -> &'static str {
        match self {
            Self::Enabled => "enabled",
            Self::Disabled => "disabled",
        }
    }

    /// Observe the account through `observer`, or return `None` without
    /// touching `observer` when observation is disabled.
    #[allow(clippy::disallowed_methods)]
    pub(crate) async fn observe<O: AccountObserver>(
        self,
        observer: &O,
    ) -> Option<Result<AccountObservation, ObservationError>> {
        match self {
            Self::Enabled => Some(observer.observe_account().await),
            Self::Disabled => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};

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

    #[tokio::test]
    async fn disabled_never_calls_the_observer() {
        let observer = CountingObserver::default();
        assert!(GatewayObservation::Disabled
            .observe(&observer)
            .await
            .is_none());
        assert_eq!(observer.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn enabled_calls_the_observer_once_and_passes_its_answer_through() {
        let observer = CountingObserver::default();
        let answer = GatewayObservation::Enabled.observe(&observer).await;
        assert!(matches!(answer, Some(Err(ObservationError::Timeout))));
        assert_eq!(observer.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn names_are_the_configured_values() {
        assert_eq!(GatewayObservation::Enabled.name(), "enabled");
        assert_eq!(GatewayObservation::Disabled.name(), "disabled");
    }
}
