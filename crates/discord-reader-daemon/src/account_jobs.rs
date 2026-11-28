//! In-process lifecycle of the account sync jobs this daemon started.
//!
//! A worker settles its job here before it persists the terminal record, so
//! progress and cancellation reflect a finished worker even while the durable
//! row still waits for the cache writer.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

const RETAINED_SETTLED_JOBS: usize = 32;

/// What this process knows about one of the account jobs it started.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum LocalAccountJob {
    Running,
    /// The worker's final progress; its `status` is terminal.
    Settled(Value),
}

/// Registry of account jobs started by this process.
#[derive(Debug, Default)]
pub(crate) struct AccountJobs {
    registry: Mutex<Registry>,
}

#[derive(Debug, Default)]
struct Registry {
    jobs: HashMap<String, LocalAccountJob>,
    settled: VecDeque<String>,
}

impl AccountJobs {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Register a job whose worker is about to start.
    pub(crate) fn start(self: &Arc<Self>, job_id: &str) -> AccountJobHandle {
        self.lock()
            .jobs
            .insert(job_id.to_owned(), LocalAccountJob::Running);
        AccountJobHandle {
            jobs: Arc::clone(self),
            job_id: job_id.to_owned(),
            settled: false,
        }
    }

    pub(crate) fn get(&self, job_id: &str) -> Option<LocalAccountJob> {
        self.lock().jobs.get(job_id).cloned()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.lock().jobs.is_empty()
    }

    fn settle(&self, job_id: &str, progress: Value) {
        let mut registry = self.lock();
        registry
            .jobs
            .insert(job_id.to_owned(), LocalAccountJob::Settled(progress));
        registry.settled.push_back(job_id.to_owned());
        while registry.settled.len() > RETAINED_SETTLED_JOBS {
            if let Some(oldest) = registry.settled.pop_front() {
                registry.jobs.remove(&oldest);
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry.lock().expect("account job registry lock")
    }
}

/// The worker's side of one job; dropping it unsettled settles the job as failed.
#[derive(Debug)]
pub(crate) struct AccountJobHandle {
    jobs: Arc<AccountJobs>,
    job_id: String,
    settled: bool,
}

impl AccountJobHandle {
    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    /// Record the worker's final progress; later calls are ignored.
    pub(crate) fn settle(&mut self, progress: Value) {
        if !self.settled {
            self.settled = true;
            self.jobs.settle(&self.job_id, progress);
        }
    }
}

impl Drop for AccountJobHandle {
    fn drop(&mut self) {
        self.settle(json!({
            "job_id": self.job_id,
            "scope": "account",
            "status": "failed",
            "error": {"code":"job_task_ended","error_source":"daemon","retryable":true},
            "complete": false,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settled_outcome_replaces_running_and_is_kept_once() {
        let jobs = AccountJobs::new();
        let mut job = jobs.start("a");
        assert_eq!(jobs.get("a"), Some(LocalAccountJob::Running));
        job.settle(json!({"status":"paused"}));
        job.settle(json!({"status":"finished"}));
        drop(job);
        assert_eq!(
            jobs.get("a"),
            Some(LocalAccountJob::Settled(json!({"status":"paused"})))
        );
        assert_eq!(jobs.get("b"), None);
    }

    #[test]
    fn a_worker_that_ends_without_settling_is_failed() {
        let jobs = AccountJobs::new();
        drop(jobs.start("a"));
        let Some(LocalAccountJob::Settled(progress)) = jobs.get("a") else {
            panic!("unsettled");
        };
        assert_eq!(progress["status"], "failed");
        assert_eq!(progress["error"]["code"], "job_task_ended");
    }

    #[test]
    fn only_recent_settled_jobs_are_retained() {
        let jobs = AccountJobs::new();
        let running = jobs.start("running");
        for index in 0..=RETAINED_SETTLED_JOBS {
            jobs.start(&index.to_string())
                .settle(json!({"status":"finished"}));
        }
        assert_eq!(jobs.get("0"), None);
        assert!(jobs.get("1").is_some());
        assert_eq!(jobs.get("running"), Some(LocalAccountJob::Running));
        drop(running);
    }
}
