//! What became of saving a response's live Discord data to the cache.

use discord_store::StoreError;
use serde_json::{json, Value};

/// Outcome of persisting the live data behind one response; the live data is served either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheWrite {
    Saved,
    /// `saved` items were saved and `failed` were not; `code` is the first failure.
    Partial {
        code: &'static str,
        retryable: bool,
        saved: usize,
        failed: usize,
    },
    Failed {
        code: &'static str,
        retryable: bool,
    },
}

impl CacheWrite {
    /// Outcome of a save that stores everything or nothing.
    pub(crate) fn of<T>(result: &Result<T, StoreError>) -> Self {
        match result {
            Ok(_) => Self::Saved,
            Err(error) => Self::Failed {
                code: error.code(),
                retryable: error.retryable(),
            },
        }
    }

    /// The `cache_write` field of a response: `{status, code, retryable}`.
    pub(crate) fn to_json(self) -> Value {
        match self {
            Self::Saved => json!({"status": "ok", "code": null, "retryable": false}),
            Self::Partial {
                code,
                retryable,
                saved,
                failed,
            } => json!({
                "status": "partial", "code": code, "retryable": retryable,
                "saved": saved, "failed": failed,
            }),
            Self::Failed { code, retryable } => {
                json!({"status": "failed", "code": code, "retryable": retryable})
            }
        }
    }

    /// Warn once when the live data of `operation` was not fully cached.
    pub(crate) fn log(self, operation: &'static str) {
        if let Self::Partial { code, .. } | Self::Failed { code, .. } = self {
            tracing::warn!(operation, code, "live data not fully cached");
        }
    }
}

/// Outcomes of the separately saved units behind one response (a guild, a
/// thread's metadata, a message page), combined into one [`CacheWrite`].
#[derive(Debug, Default)]
pub(crate) struct CacheWriteTally {
    saved: usize,
    failed: usize,
    first_failure: Option<(&'static str, bool)>,
}

impl CacheWriteTally {
    pub(crate) fn record<T>(&mut self, result: &Result<T, StoreError>) {
        match result {
            Ok(_) => self.saved += 1,
            Err(error) => {
                self.failed += 1;
                self.first_failure
                    .get_or_insert((error.code(), error.retryable()));
            }
        }
    }

    pub(crate) fn outcome(&self) -> CacheWrite {
        match self.first_failure {
            None => CacheWrite::Saved,
            Some((code, retryable)) if self.saved > 0 => CacheWrite::Partial {
                code,
                retryable,
                saved: self.saved,
                failed: self.failed,
            },
            Some((code, retryable)) => CacheWrite::Failed { code, retryable },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_saves_report_ok_or_the_failure_code() {
        assert_eq!(CacheWrite::of(&Ok::<_, StoreError>(())), CacheWrite::Saved);
        let busy = CacheWrite::of(&Err::<(), _>(StoreError::Busy));
        assert_eq!(
            busy.to_json(),
            json!({"status": "failed", "code": "CACHE_BUSY", "retryable": true})
        );
        assert_eq!(
            CacheWrite::Saved.to_json(),
            json!({"status": "ok", "code": null, "retryable": false})
        );
    }

    #[test]
    fn per_item_failures_aggregate_into_partial_or_failed() {
        let mut tally = CacheWriteTally::default();
        assert_eq!(tally.outcome(), CacheWrite::Saved);
        tally.record(&Ok::<_, StoreError>(()));
        tally.record(&Err::<(), _>(StoreError::DeadlineExceeded));
        tally.record(&Err::<(), _>(StoreError::Busy));
        assert_eq!(
            tally.outcome().to_json(),
            json!({"status": "partial", "code": "CACHE_DEADLINE_EXCEEDED", "retryable": true,
                "saved": 1, "failed": 2})
        );
        let mut all_failed = CacheWriteTally::default();
        all_failed.record(&Err::<(), _>(StoreError::Busy));
        assert_eq!(
            all_failed.outcome(),
            CacheWrite::Failed {
                code: "CACHE_BUSY",
                retryable: true
            }
        );
    }
}
