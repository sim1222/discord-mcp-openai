//! Test support: capture the formatted log output of the current thread.

use std::sync::{Arc, Mutex};

/// Formatted log lines, without colour codes.
#[derive(Clone, Default)]
pub(crate) struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Captured {
    /// Capture this thread's events at `level` and above until the guard
    /// drops. A level-less global dispatcher keeps tracing's cached interest
    /// from being lowered by other tests' short-lived subscribers.
    pub(crate) fn install(&self, level: tracing::Level) -> tracing::subscriber::DefaultGuard {
        let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(level)
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    /// Whether a captured line ends with `tail`.
    pub(crate) fn has_line_ending(&self, tail: &str) -> bool {
        self.text().lines().any(|line| line.ends_with(tail))
    }
}
