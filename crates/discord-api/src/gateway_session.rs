//! One persistent, client-like Gateway session of a user account.
//!
//! The session IDENTIFYs once, RESUMEs on reconnects while Discord keeps
//! the session valid and the last heartbeat ACK is recent, and IDENTIFYs
//! again otherwise. It sends heartbeats, IDENTIFY and RESUME and nothing
//! else ([`crate::gateway_protocol`]). Every IDENTIFY is admitted by a
//! persisted [`SessionLedger`] before the session connects for it, so
//! spacing, caps and holds survive restarts. A fatal close, a rejected
//! credential, a required action, an unparsable READY or a panic stops it
//! for the life of the process.
//!
//! The session folds every dispatch into an [`AccountState`] on its own task
//! and publishes it: readers take a snapshot through a [`SessionMonitor`],
//! and a store follows it through the coalesced [`AccountChanges`]. No
//! caller code ever runs on the session's task.

use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::Serialize;
use serde_json::Value;
use tokio::{
    sync::{watch, Notify},
    time::Instant,
};
use tokio_tungstenite::{
    tungstenite::{protocol::WebSocketConfig, Message as Frame},
    WebSocketStream,
};
use tracing::{debug, error, info, warn};

use crate::{
    account_events::{self, AccountEvent, MalformedDispatch},
    account_observation::{GatewayCredential, ReadyCredential, MAX_CLOSE_REASON_CHARS},
    account_state::{AccountChanges, AccountState},
    client_profile::ClientProfile,
    gateway_protocol::{
        self, close_action, CloseAction, GatewayOperation, HeartbeatDialect, IdentifyPresence,
    },
};

/// One logged IDENTIFY.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoggedIdentify {
    pub at: DateTime<Utc>,
    /// READY arrived for it and parsed.
    pub ready: bool,
    /// Its session stayed ready for 10 minutes.
    pub stable: bool,
    /// An operator waived it for the rule on IDENTIFYs without READY. It was
    /// sent, so the daily cap and the spacing still count it.
    pub waived: bool,
}

/// Why the next IDENTIFY has to wait, as the session's policy decided it
/// from the logged IDENTIFYs. A ledger passes it through unread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deferral {
    until: DateTime<Utc>,
    state: SessionState,
    reason: &'static str,
}

/// What a [`SessionLedger`] decided about an IDENTIFY.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admission {
    /// The IDENTIFY is logged; the session may connect and send it.
    Admitted,
    /// The session's policy defers it.
    Deferred(Deferral),
    /// A hold the ledger keeps forbids IDENTIFYs, e.g. a credential rejected
    /// on record or a session of another process. The reason names it.
    Held(&'static str),
}

/// What Discord said that keeps every IDENTIFY off, in every mode and with
/// any token, until an operator clears it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    /// Discord rejected the credential.
    CredentialRejected,
    /// Discord requires an action of the account.
    RequiredAction,
}

impl Hold {
    /// The hold's name in logs and status.
    pub fn name(self) -> &'static str {
        match self {
            Self::CredentialRejected => "credential_rejected",
            Self::RequiredAction => "required_action",
        }
    }
}

/// Keeps [`Hold`]s across restarts. A persistent session and a short
/// observation both record what they learn here.
pub trait HoldLedger: Send + Sync {
    /// Count `hold` in this process at once. Never blocks; called before the
    /// hold is recorded.
    fn note_hold(&self, hold: Hold);

    /// Record `hold`, learned at `at`. Blocking; callers make it off their
    /// task, bounded.
    fn record_hold(&self, hold: Hold, at: DateTime<Utc>) -> Result<(), LedgerError>;
}

/// Keeps what bounds a session's IDENTIFYs across restarts: the IDENTIFY
/// log and the holds.
///
/// Calls are blocking; the session makes them off its task, bounded, and
/// does not wait for them at shutdown.
pub trait SessionLedger: HoldLedger {
    /// Atomically: unless a hold forbids IDENTIFYs, run `policy` over the
    /// IDENTIFYs logged at or after `since`, and when it defers nothing, log
    /// an IDENTIFY at `at`.
    fn admit_identify(
        &self,
        since: DateTime<Utc>,
        at: DateTime<Utc>,
        policy: &mut dyn FnMut(&[LoggedIdentify]) -> Option<Deferral>,
    ) -> Result<Admission, LedgerError>;
    /// The IDENTIFY admitted at `at` was certainly not sent: forget it.
    fn release_identify(&self, at: DateTime<Utc>) -> Result<(), LedgerError>;
    /// READY arrived and parsed for the IDENTIFY logged at `at`.
    fn mark_ready(&self, at: DateTime<Utc>) -> Result<(), LedgerError>;
    /// The session of the IDENTIFY logged at `at` stayed ready.
    fn mark_stable(&self, at: DateTime<Utc>) -> Result<(), LedgerError>;
}

/// The session ledger could not be read or written in time. The session
/// then does not connect for an IDENTIFY.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the gateway session ledger is unavailable")]
pub struct LedgerError;

/// Limits of a persistent session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionConfig {
    /// Most IDENTIFYs per `identify_window`.
    pub identify_cap: u32,
    pub identify_window: Duration,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            identify_cap: 6,
            identify_window: Duration::from_secs(24 * 60 * 60),
        }
    }
}

/// Where the session is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    /// Connecting, or IDENTIFY sent and READY not yet received.
    Connecting,
    /// READY or RESUMED received; dispatches flow.
    Ready,
    /// Reconnecting to RESUME, or RESUME sent and RESUMED not yet received.
    Resuming,
    /// Waiting before the next connect.
    BackingOff,
    /// The next step would IDENTIFY, but a cap defers it: the daily cap, or
    /// too many IDENTIFYs without READY.
    Capped,
    /// The ledger holds IDENTIFYs off; the session looks again later.
    Held,
    /// Stopped by a fatal close, a rejected credential, an unparsable READY
    /// or an internal error.
    StoppedFatal,
    /// Shut down.
    Stopped,
}

/// The last close Discord sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CloseRecord {
    pub code: Option<u16>,
    /// Discord's close reason, at most 100 characters.
    pub reason: String,
    pub at: DateTime<Utc>,
}

/// Heartbeat facts of the current connection.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct HeartbeatStatus {
    /// The heartbeat opcode the profile sends: 1, or 40 for the browser.
    pub opcode: u8,
    pub interval_ms: Option<u64>,
    pub last_ack_at: Option<DateTime<Utc>>,
}

/// What the session reports about itself. Never carries tokens or payloads.
#[derive(Debug, Clone, Serialize)]
pub struct SessionStatus {
    pub state: SessionState,
    pub state_reason: Option<String>,
    pub state_since: DateTime<Utc>,
    /// READY of the current session; RESUMEs keep it.
    pub session_started_at: Option<DateTime<Utc>>,
    /// The last frame received from Discord while ready: what the session's
    /// facts are as of.
    pub last_frame_at: Option<DateTime<Utc>>,
    pub resumes: u64,
    /// IDENTIFYs logged in the window ending now, as far as the session saw
    /// the log.
    pub identifies_last_24h: u32,
    pub identify_cap_per_24h: u32,
    pub next_attempt_at: Option<DateTime<Utc>>,
    pub last_close: Option<CloseRecord>,
    pub heartbeat: HeartbeatStatus,
    /// Whether Discord requires an action of the account; `None` while this
    /// session does not know. Never the action.
    pub required_action_present: Option<bool>,
    pub last_event_at: Option<DateTime<Utc>>,
    /// Dispatches received, by a fixed set of names plus `other`.
    pub events: BTreeMap<&'static str, u64>,
    pub malformed_events: u64,
}

impl SessionStatus {
    fn new(at: DateTime<Utc>, identify_cap: u32, opcode: u8) -> Self {
        Self {
            state: SessionState::Connecting,
            state_reason: None,
            state_since: at,
            session_started_at: None,
            last_frame_at: None,
            resumes: 0,
            identifies_last_24h: 0,
            identify_cap_per_24h: identify_cap,
            next_attempt_at: None,
            last_close: None,
            heartbeat: HeartbeatStatus {
                opcode,
                ..HeartbeatStatus::default()
            },
            required_action_present: None,
            last_event_at: None,
            events: BTreeMap::new(),
            malformed_events: 0,
        }
    }

    /// Whether the session is ready and still hearing from Discord at `now`:
    /// the last frame is at most two heartbeat intervals and 5 s old.
    pub fn live(&self, now: DateTime<Utc>) -> bool {
        let Some(interval) = self.heartbeat.interval_ms else {
            return false;
        };
        let allowance = chrono::Duration::milliseconds(
            i64::try_from(interval.saturating_mul(2)).unwrap_or(i64::MAX / 2) + 5_000,
        );
        self.state == SessionState::Ready
            && self
                .last_frame_at
                .is_some_and(|at| now.signed_duration_since(at) <= allowance)
    }
}

/// State shared by the session task and its monitors.
struct Shared {
    status: Mutex<SessionStatus>,
    account: watch::Sender<Option<Arc<AccountState>>>,
    pending: Mutex<AccountChanges>,
    changed: Notify,
    /// Times of the IDENTIFYs the session last saw logged.
    identifies: Mutex<Vec<DateTime<Utc>>>,
    identify_window: chrono::Duration,
    clock: Arc<dyn Clock>,
}

impl Shared {
    /// The state of a session not yet started, beating with `opcode`.
    fn new(clock: Arc<dyn Clock>, config: &SessionConfig, opcode: u8) -> Self {
        Self {
            status: Mutex::new(SessionStatus::new(clock.now(), config.identify_cap, opcode)),
            account: watch::Sender::new(None),
            pending: Mutex::new(AccountChanges::default()),
            changed: Notify::new(),
            identifies: Mutex::new(Vec::new()),
            identify_window: chrono::Duration::from_std(config.identify_window)
                .unwrap_or(chrono::Duration::MAX),
            clock,
        }
    }

    fn update(&self, change: impl FnOnce(&mut SessionStatus)) {
        change(&mut self.status.lock().unwrap_or_else(PoisonError::into_inner));
    }

    fn update_identifies(&self, change: impl FnOnce(&mut Vec<DateTime<Utc>>)) {
        change(
            &mut self
                .identifies
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
    }

    fn publish(&self, changes: AccountChanges) {
        if changes.is_empty() {
            return;
        }
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .merge(changes);
        self.changed.notify_one();
    }
}

/// Reads a running session: its status, its account state and the changes
/// a store has yet to follow. Cheap to clone.
#[derive(Clone)]
pub struct SessionMonitor {
    shared: Arc<Shared>,
}

impl SessionMonitor {
    /// The current status.
    pub fn status(&self) -> SessionStatus {
        let mut status = self
            .shared
            .status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let since = self
            .shared
            .clock
            .now()
            .checked_sub_signed(self.shared.identify_window)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        let count = self
            .shared
            .identifies
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|at| **at >= since)
            .count();
        status.identifies_last_24h = u32::try_from(count).unwrap_or(u32::MAX);
        status
    }

    /// Run `read` on a snapshot of the account state, if the session has
    /// one. The session never waits for a reader.
    pub fn read<R>(&self, read: impl FnOnce(&AccountState) -> R) -> Option<R> {
        let snapshot = self.shared.account.borrow().clone();
        snapshot.as_deref().map(read)
    }

    /// Wait for changes, then take them all.
    pub async fn next_changes(&self) -> AccountChanges {
        loop {
            let taken = self.take_changes();
            if !taken.is_empty() {
                return taken;
            }
            self.shared.changed.notified().await;
        }
    }

    /// Take the changes pending now, possibly none.
    pub fn take_changes(&self) -> AccountChanges {
        std::mem::take(
            &mut *self
                .shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Put back changes that could not be written; later ones are kept.
    pub fn restore(&self, mut changes: AccountChanges) {
        let mut pending = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        changes.merge(std::mem::take(&mut *pending));
        *pending = changes;
    }
}

/// The running session; unique. Dropping it stops the session too.
pub struct SessionHandle {
    monitor: SessionMonitor,
    shutdown: watch::Sender<bool>,
    supervisor: tokio::task::JoinHandle<()>,
    runner: tokio::task::AbortHandle,
    /// Kept for the handle's life, also after a stop for good: a ledger may
    /// hold what keeps other processes off, such as a session lock.
    _ledger: Arc<dyn SessionLedger>,
}

/// How long [`SessionHandle::shutdown`] waits for the session task before
/// it aborts it: past a close handshake and a bounded ledger write.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

impl SessionHandle {
    /// A reader of the session.
    pub fn monitor(&self) -> SessionMonitor {
        self.monitor.clone()
    }

    /// Close the session with code 1000 and wait, bounded, for its task;
    /// past the bound, abort it, which drops any socket it holds.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown.send(true);
        if tokio::time::timeout(SHUTDOWN_GRACE, &mut self.supervisor)
            .await
            .is_err()
        {
            warn!("gateway session did not stop in time; aborting it");
            self.runner.abort();
            if tokio::time::timeout(CLEANUP_TIMEOUT, &mut self.supervisor)
                .await
                .is_err()
            {
                self.supervisor.abort();
            }
        }
    }
}

/// Starts the one persistent session of a client.
pub trait GatewaySessionStarter {
    /// Start the session on the current tokio runtime. IDENTIFYs are
    /// admitted by `ledger`.
    fn start_gateway_session(
        &self,
        ledger: Arc<dyn SessionLedger>,
        config: SessionConfig,
    ) -> Result<SessionHandle, SessionStartError>;
}

/// Why a session did not start.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SessionStartError {
    #[error("a persistent gateway session requires user authentication")]
    Unsupported,
    #[error("discord rejected the credential")]
    CredentialRejected,
    #[error("this client already started its persistent gateway session")]
    AlreadyStarted,
}

/// Opens Gateway sockets.
pub(crate) trait Connector: Send + Sync + 'static {
    type Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static;
    fn connect(
        &self,
        url: &str,
    ) -> impl Future<Output = Result<WebSocketStream<Self::Io>, ConnectFailure>> + Send;
}

/// A connect that did not give a socket.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ConnectFailure {
    pub(crate) http_status: Option<u16>,
}

/// A source of jitter in [0, 1).
pub(crate) trait Jitter: Send + Sync {
    fn sample(&self) -> f64;
}

/// Wall time, for the ledger and the status.
pub(crate) trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// The largest Gateway message and frame accepted. The session asks for no
/// compression, and READY of a large account runs to tens of MiB; anything
/// beyond this ends the connection rather than memory.
pub(crate) const MAX_MESSAGE_BYTES: usize = 128 << 20;

/// The WebSocket limits of every Gateway socket, at most `max_bytes` per
/// message and frame.
pub(crate) fn websocket_config(max_bytes: usize) -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(max_bytes))
        .max_frame_size(Some(max_bytes))
}

/// Connects with tokio-tungstenite, presented as a client profile.
pub(crate) struct TungsteniteConnector {
    pub(crate) profile: ClientProfile,
}

impl Connector for TungsteniteConnector {
    type Io = tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>;

    async fn connect(&self, url: &str) -> Result<WebSocketStream<Self::Io>, ConnectFailure> {
        let failure = ConnectFailure { http_status: None };
        let request = gateway_protocol::gateway_request(url, &self.profile).ok_or(failure)?;
        let connect = tokio_tungstenite::connect_async_with_config(
            request,
            Some(websocket_config(MAX_MESSAGE_BYTES)),
            false,
        );
        match tokio::time::timeout(CONNECT_TIMEOUT, connect).await {
            Ok(Ok((socket, _))) => Ok(socket),
            Ok(Err(tokio_tungstenite::tungstenite::Error::Http(response))) => Err(ConnectFailure {
                http_status: Some(response.status().as_u16()),
            }),
            _ => Err(failure),
        }
    }
}

/// Jitter from the random bits of v4 UUIDs.
pub(crate) struct RandomJitter;

impl Jitter for RandomJitter {
    fn sample(&self) -> f64 {
        const BITS: u32 = 53;
        let random = uuid::Uuid::new_v4().as_u128() as u64 & ((1 << BITS) - 1);
        random as f64 / (1u64 << BITS) as f64
    }
}

/// The system clock.
pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

const HELLO_TIMEOUT: Duration = Duration::from_secs(30);
/// HELLO heartbeat intervals the session accepts, in ms.
const HELLO_INTERVALS: std::ops::RangeInclusive<u64> = 1_000..=600_000;
const SEND_TIMEOUT: Duration = Duration::from_secs(10);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(1);
/// Bound of a ledger call: the session treats a call that takes longer as
/// unavailable. A [`SessionLedger`] should finish or roll back its own work
/// within it, so that a result the session gave up on leaves no trace.
pub const LEDGER_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound of a ledger write that settles a connection: a release or a
/// rejection. It runs also during shutdown, within [`SHUTDOWN_GRACE`].
const SETTLE_TIMEOUT: Duration = Duration::from_secs(1);
/// How often a waiting session looks again at a ledger hold.
const HELD_RECHECK: Duration = Duration::from_secs(600);
/// A waiting session looks at the credential at least this often.
const LATCH_CHECK: Duration = Duration::from_secs(60);
/// Ready this long, a connection resets the transport backoff.
const STABLE_CONNECTION: Duration = Duration::from_secs(60);
/// Ready this long after READY, an IDENTIFY is logged stable.
const STABLE_SESSION: Duration = Duration::from_secs(600);
/// Without an ACK for this long, a reconnect IDENTIFIES instead of resuming.
const RESUME_WINDOW: Duration = Duration::from_secs(180);
const MIN_DELAY: Duration = Duration::from_secs(1);
const MAX_TRANSPORT_DELAY: Duration = Duration::from_secs(300);
const RATE_LIMITED_DELAY: Duration = Duration::from_secs(60);
/// Waits after the last IDENTIFY, by the number of unstable IDENTIFYs in
/// the window.
const IDENTIFY_SPACING_SECS: [u64; 6] = [0, 30, 120, 480, 1920, 7200];
/// When this many of the newest IDENTIFYs in the window got no READY, the
/// next waits until the oldest of them leaves the window.
pub(crate) const MAX_IDENTIFIES_WITHOUT_READY: usize = 2;
/// A 4003 or an op 9 `d:false` this soon after READY stops the session for
/// the life of the process: Discord ended a session it had just opened.
const CLOSED_AFTER_READY: Duration = Duration::from_secs(60);
/// A client close that keeps the Gateway session resumable.
const RESUMABLE_CLOSE: u16 = 4000;
/// The persistent session heartbeats with op 1 under every profile. The
/// browser profile's op 40 is kept to its short observation until what
/// Discord requires around op 40 is known (persistent-gateway.md §3.4).
const HEARTBEAT_DIALECT: HeartbeatDialect = HeartbeatDialect::Plain;
const NORMAL_CLOSE: u16 = 1000;

/// Wait before reconnect `failures` (1-based) of a row: full jitter over
/// `min(1 s × 2^(failures − 1), 5 min)`, never under 1 s.
pub(crate) fn transport_delay(failures: u32, jitter: f64) -> Duration {
    let doublings = failures.saturating_sub(1).min(16);
    MIN_DELAY
        .saturating_mul(1 << doublings)
        .min(MAX_TRANSPORT_DELAY)
        .mul_f64(jitter.clamp(0.0, 1.0))
        .max(MIN_DELAY)
}

/// When the next IDENTIFY may be sent, from the IDENTIFYs `logged` in the
/// window: after the last one, by a spacing that grows with the unstable
/// ones, plus up to half of it as jitter.
pub(crate) fn identify_not_before(logged: &[LoggedIdentify], jitter: f64) -> Option<DateTime<Utc>> {
    let last = logged.iter().map(|entry| entry.at).max()?;
    let unstable = logged.iter().filter(|entry| !entry.stable).count();
    let spacing = Duration::from_secs(IDENTIFY_SPACING_SECS[unstable.min(5)])
        .mul_f64(1.0 + jitter.clamp(0.0, 1.0) / 2.0);
    last.checked_add_signed(chrono::Duration::from_std(spacing).ok()?)
}

/// The IDENTIFY policy: whether the IDENTIFYs `logged` in the `window`
/// ending at `now` defer the next one. The daily cap and the IDENTIFYs
/// without READY defer it until an entry leaves the window; otherwise the
/// spacing after the last one applies. Waived entries count for the cap
/// and the spacing, not for the rule on IDENTIFYs without READY.
pub(crate) fn identify_deferral(
    logged: &[LoggedIdentify],
    now: DateTime<Utc>,
    window: chrono::Duration,
    cap: u32,
    jitter: f64,
) -> Option<Deferral> {
    // An entry leaves the window just after `at + window`.
    let leaves = |at: DateTime<Utc>| {
        at.checked_add_signed(window + chrono::Duration::seconds(1))
            .unwrap_or(DateTime::<Utc>::MAX_UTC)
            .max(now)
    };
    let mut newest_first: Vec<&LoggedIdentify> = logged.iter().collect();
    newest_first.sort_by_key(|entry| std::cmp::Reverse(entry.at));
    if u32::try_from(newest_first.len()).unwrap_or(u32::MAX) >= cap {
        let oldest = newest_first.last().map_or(now, |entry| entry.at);
        return Some(Deferral {
            until: leaves(oldest),
            state: SessionState::Capped,
            reason: "identify_cap_reached",
        });
    }
    let counted: Vec<&LoggedIdentify> = newest_first
        .iter()
        .copied()
        .filter(|entry| !entry.waived)
        .collect();
    let unready = &counted[..MAX_IDENTIFIES_WITHOUT_READY.min(counted.len())];
    if unready.len() == MAX_IDENTIFIES_WITHOUT_READY && unready.iter().all(|entry| !entry.ready) {
        return Some(Deferral {
            until: leaves(unready[MAX_IDENTIFIES_WITHOUT_READY - 1].at),
            state: SessionState::Capped,
            reason: "identify_without_ready",
        });
    }
    match identify_not_before(logged, jitter) {
        Some(until) if until > now => Some(Deferral {
            until,
            state: SessionState::BackingOff,
            reason: "identify_spacing",
        }),
        _ => None,
    }
}

/// Start a session on the current runtime with the given seams.
pub(crate) fn spawn<C: Connector>(
    credential: Arc<dyn GatewayCredential>,
    profile: ClientProfile,
    ledger: Arc<dyn SessionLedger>,
    config: SessionConfig,
    seams: Seams<C>,
) -> SessionHandle {
    let dialect = HEARTBEAT_DIALECT;
    let opcode = match dialect {
        HeartbeatDialect::Plain => 1,
        HeartbeatDialect::Qos => 40,
    };
    let shared = Arc::new(Shared::new(Arc::clone(&seams.clock), &config, opcode));
    let (shutdown, stop) = watch::channel(false);
    let runner = Runner {
        credential,
        profile,
        dialect,
        ledger: Arc::clone(&ledger),
        config,
        connector: seams.connector,
        jitter: seams.jitter,
        clock: Arc::clone(&seams.clock),
        shared: Arc::clone(&shared),
        stop,
        session: None,
        seq: None,
        me: None,
        transport_failures: 0,
        identify_jitter: None,
        last_ack: None,
        last_ready: None,
        late_admission: None,
    };
    supervise(runner.run(), shared, shutdown, ledger)
}

/// Run `runner` as the session's task, with a supervisor that records how
/// it ended. The handle stops it: by `shutdown`, else by aborting it; it
/// keeps `ledger` until then.
fn supervise(
    runner: impl Future<Output = ()> + Send + 'static,
    shared: Arc<Shared>,
    shutdown: watch::Sender<bool>,
    ledger: Arc<dyn SessionLedger>,
) -> SessionHandle {
    let task = tokio::spawn(runner);
    let runner = task.abort_handle();
    let supervised = Arc::clone(&shared);
    let clock = Arc::clone(&shared.clock);
    let supervisor = tokio::spawn(async move {
        let Err(failure) = task.await else {
            return;
        };
        let at = clock.now();
        if failure.is_panic() {
            error!("gateway session task panicked; stopped for the life of the process");
            supervised.account.send_replace(None);
            supervised.update(|status| {
                status.state = SessionState::StoppedFatal;
                status.state_reason = Some("internal_error".into());
                status.state_since = at;
                status.next_attempt_at = None;
            });
        } else {
            supervised.update(|status| {
                status.state = SessionState::Stopped;
                status.state_reason = Some("shutdown".into());
                status.state_since = at;
                status.next_attempt_at = None;
            });
        }
    });
    SessionHandle {
        monitor: SessionMonitor { shared },
        shutdown,
        supervisor,
        runner,
        _ledger: ledger,
    }
}

/// The session's replaceable collaborators.
pub(crate) struct Seams<C> {
    pub(crate) connector: C,
    pub(crate) jitter: Box<dyn Jitter>,
    pub(crate) clock: Arc<dyn Clock>,
}

/// Why a bounded ledger call has no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unanswered {
    /// The ledger failed it.
    Failed,
    /// It outlived its bound; it keeps running and may still land.
    Slow,
}

/// Run a blocking ledger call off the session task, bounded by `limit`.
async fn with_ledger<T: Send + 'static>(
    ledger: &Arc<dyn SessionLedger>,
    limit: Duration,
    call: impl FnOnce(&dyn SessionLedger) -> Result<T, LedgerError> + Send + 'static,
) -> Result<T, Unanswered> {
    let ledger = Arc::clone(ledger);
    match tokio::time::timeout(limit, tokio::task::spawn_blocking(move || call(&*ledger))).await {
        Ok(Ok(Ok(answer))) => Ok(answer),
        Ok(_) => Err(Unanswered::Failed),
        Err(_) => Err(Unanswered::Slow),
    }
}

/// An admission's answer, with the IDENTIFYs its policy saw.
type AdmissionResult = Result<(Admission, Option<Vec<DateTime<Utc>>>), LedgerError>;

/// An admission the session gave up on while the ledger still runs it. If
/// it lands, its IDENTIFY was never sent and is released: by the session
/// before it asks for another, or by a task of its own once the session is
/// gone.
struct LateAdmission {
    task: Option<tokio::task::JoinHandle<AdmissionResult>>,
    at: DateTime<Utc>,
    ledger: Arc<dyn SessionLedger>,
}

impl LateAdmission {
    /// Wait up to `limit` for the admission to land, releasing it if it was
    /// admitted; still running, it is handed back.
    async fn settle(mut self, limit: Duration) -> Result<(), Self> {
        let Some(task) = self.task.as_mut() else {
            return Ok(());
        };
        let Ok(landed) = tokio::time::timeout(limit, task).await else {
            return Err(self);
        };
        self.task = None;
        if matches!(landed, Ok(Ok((Admission::Admitted, _)))) {
            release_late_admission(&self.ledger, self.at).await;
        }
        Ok(())
    }
}

impl Drop for LateAdmission {
    fn drop(&mut self) {
        let Some(task) = self.task.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let ledger = Arc::clone(&self.ledger);
        let at = self.at;
        runtime.spawn(async move {
            if let Ok(Ok((Admission::Admitted, _))) = task.await {
                release_late_admission(&ledger, at).await;
            }
        });
    }
}

async fn release_late_admission(ledger: &Arc<dyn SessionLedger>, at: DateTime<Utc>) {
    let call = move |ledger: &dyn SessionLedger| ledger.release_identify(at);
    match with_ledger(ledger, SETTLE_TIMEOUT, call).await {
        Ok(()) => debug!("gateway IDENTIFY admitted after the session gave up on it; released"),
        Err(Unanswered::Slow) => warn!(
            "gateway IDENTIFY admitted after the session gave up on it is still being released; \
             it counts against the cap until that lands"
        ),
        Err(Unanswered::Failed) => warn!(
            "gateway IDENTIFY admitted after the session gave up on it could not be released; \
             it counts against the cap"
        ),
    }
}

/// Note `hold` in `ledger` at once, then record it, learned at `at`: the
/// returned future waits up to [`SETTLE_TIMEOUT`] for the write. A write
/// past that keeps running and lands unless the store fails or the process
/// exits first.
pub(crate) fn record_hold(
    ledger: Arc<dyn HoldLedger>,
    hold: Hold,
    at: DateTime<Utc>,
) -> impl Future<Output = ()> + Send {
    ledger.note_hold(hold);
    async move { settle_hold(ledger, hold, at).await }
}

async fn settle_hold(ledger: Arc<dyn HoldLedger>, hold: Hold, at: DateTime<Utc>) {
    let write = tokio::task::spawn_blocking(move || ledger.record_hold(hold, at));
    match tokio::time::timeout(SETTLE_TIMEOUT, write).await {
        Ok(Ok(Ok(()))) => info!(hold = hold.name(), "gateway hold recorded"),
        Err(_) => warn!(
            hold = hold.name(),
            "gateway hold is still being recorded; \
             if the process exits or the store fails first, a restart would IDENTIFY again"
        ),
        Ok(_) => error!(
            hold = hold.name(),
            "gateway hold could not be recorded; a restart would IDENTIFY again"
        ),
    }
}

/// What the session sends to open a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// IDENTIFY, admitted by the ledger at `admitted_at`.
    Identify {
        admitted_at: DateTime<Utc>,
    },
    Resume,
}

/// How one connection ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Ending {
    /// The socket failed, or Discord broke the protocol; closed with 4000
    /// where it was still open.
    Transport,
    /// A heartbeat went unacknowledged; closed with 4000.
    Zombie,
    /// op 7; closed with 4000.
    Reconnect,
    /// op 9; closed with 4000.
    Invalid {
        resumable: bool,
    },
    Closed {
        code: u16,
    },
    CredentialRejected,
    /// READY did not parse; closed with 1000.
    ReadyUnparsable,
    /// Discord requires an action of the account; closed with 1000.
    RequiredAction,
    Shutdown,
}

impl Ending {
    fn reason(&self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::Zombie => "heartbeat_unacknowledged",
            Self::Reconnect => "reconnect_requested",
            Self::Invalid { resumable: true } => "session_invalidated_resumable",
            Self::Invalid { resumable: false } => "session_invalidated",
            Self::Closed { .. } => "closed",
            Self::CredentialRejected => "credential_rejected",
            Self::ReadyUnparsable => "ready_unparsable",
            Self::RequiredAction => "required_action",
            Self::Shutdown => "shutdown",
        }
    }
}

/// What one connection did.
#[derive(Debug, Default)]
struct Connection {
    /// Generation of the token the connection holds: sent by IDENTIFY or
    /// RESUME, or adopted from READY.
    generation: Option<u64>,
    /// The IDENTIFY may have reached Discord: its send started.
    identify_sent: bool,
    ready_at: Option<Instant>,
    /// Discord said the account has to act.
    required_action: bool,
}

struct Resumable {
    id: String,
    url: String,
    /// When the IDENTIFY of this session was logged, until it is marked
    /// stable.
    unstable_identify: Option<DateTime<Utc>>,
    /// The same, until the session's first heartbeat ACK after READY or
    /// RESUMED marks it ready: a session Discord ends before that counts as
    /// an IDENTIFY without READY, one that lives on through a RESUME does not.
    unacknowledged_identify: Option<DateTime<Utc>>,
    ready_at: Instant,
}

enum Next {
    Wait(Duration, &'static str),
    Stop(String),
    Shutdown,
}

/// What the ledger said about the next IDENTIFY.
enum Gate {
    Admitted(DateTime<Utc>),
    Wait(DateTime<Utc>, SessionState, &'static str),
    Unavailable,
    Shutdown,
}

/// Why a wait ended.
enum Woke {
    Elapsed,
    Shutdown,
    CredentialRejected,
}

struct Runner<C: Connector> {
    credential: Arc<dyn GatewayCredential>,
    profile: ClientProfile,
    dialect: HeartbeatDialect,
    ledger: Arc<dyn SessionLedger>,
    config: SessionConfig,
    connector: C,
    jitter: Box<dyn Jitter>,
    clock: Arc<dyn Clock>,
    shared: Arc<Shared>,
    stop: watch::Receiver<bool>,
    session: Option<Resumable>,
    seq: Option<u64>,
    /// The account's user id, from READY.
    me: Option<String>,
    transport_failures: u32,
    /// Jitter of the spacing before the pending IDENTIFY, drawn once for it.
    identify_jitter: Option<f64>,
    /// The last op 11, READY or RESUMED.
    last_ack: Option<Instant>,
    /// The last READY that parsed.
    last_ready: Option<Instant>,
    /// An admission that outlived its timeout, settled before the next.
    late_admission: Option<LateAdmission>,
}

impl<C: Connector> Runner<C> {
    async fn run(mut self) {
        let mut wait: Option<(Duration, &'static str)> = None;
        loop {
            if let Some((delay, reason)) = wait.take() {
                let next = self.clock.now() + delay;
                self.enter(SessionState::BackingOff, Some(reason), Some(next));
                match self.sleep(delay).await {
                    Woke::Elapsed => {}
                    Woke::Shutdown => return self.stopped(),
                    Woke::CredentialRejected => return self.rejected().await,
                }
            }
            if self.credential.identify_token().is_err() {
                return self.rejected().await;
            }
            if self.session.is_some()
                && self
                    .last_ack
                    .is_none_or(|ack| ack.elapsed() > RESUME_WINDOW)
            {
                debug!("gateway session ACK too old to resume; identifying");
                self.session = None;
                self.seq = None;
            }
            let (step, state, url) = match &self.session {
                Some(session) => (Step::Resume, SessionState::Resuming, session.url.clone()),
                None => match self.admit().await {
                    Gate::Admitted(admitted_at) => (
                        Step::Identify { admitted_at },
                        SessionState::Connecting,
                        self.profile.gateway_url().to_owned(),
                    ),
                    Gate::Wait(until, state, reason) => {
                        if state != SessionState::BackingOff {
                            warn!(
                                reason,
                                next_attempt_at = %until.to_rfc3339(),
                                "gateway IDENTIFY deferred; staying disconnected"
                            );
                        }
                        self.enter(state, Some(reason), Some(until));
                        let delay = (until - self.clock.now())
                            .to_std()
                            .unwrap_or_default()
                            .max(MIN_DELAY);
                        match self.sleep(delay).await {
                            Woke::Elapsed => continue,
                            Woke::Shutdown => return self.stopped(),
                            Woke::CredentialRejected => return self.rejected().await,
                        }
                    }
                    Gate::Unavailable => {
                        warn!("gateway session ledger unavailable; not connecting");
                        self.transport_failures += 1;
                        let delay = transport_delay(self.transport_failures, self.jitter.sample());
                        wait = Some((delay, "identify_log_unavailable"));
                        continue;
                    }
                    Gate::Shutdown => return self.stopped(),
                },
            };
            self.enter(state, None, None);
            let mut stop = self.stop.clone();
            let connected = tokio::select! {
                _ = stop.wait_for(|stop| *stop) => None,
                connected = self.connector.connect(&url) => Some(connected),
            };
            let socket = match connected {
                None => {
                    self.release(step).await;
                    return self.stopped();
                }
                Some(Ok(socket)) => socket,
                Some(Err(failure)) => {
                    warn!(http_status = failure.http_status, "gateway connect failed");
                    self.release(step).await;
                    self.transport_failures += 1;
                    let delay = transport_delay(self.transport_failures, self.jitter.sample());
                    wait = Some((delay, "connect_failed"));
                    continue;
                }
            };
            let (ending, connection) = self.drive(socket, step).await;
            if !connection.identify_sent {
                self.release(step).await;
            }
            if connection.required_action {
                let ledger: Arc<dyn HoldLedger> = Arc::clone(&self.ledger) as _;
                record_hold(ledger, Hold::RequiredAction, self.clock.now()).await;
            }
            if ending == Ending::CredentialRejected {
                return self.rejected().await;
            }
            match self.next_after(ending, connection) {
                Next::Wait(delay, reason) => wait = Some((delay, reason)),
                Next::Stop(reason) => return self.stop_fatal(reason),
                Next::Shutdown => return self.stopped(),
            }
        }
    }

    /// Ask the ledger to admit an IDENTIFY now; gives up at shutdown. An
    /// earlier admission still running is settled first; until it is, the
    /// ledger counts as unavailable.
    async fn admit(&mut self) -> Gate {
        let mut stop = self.stop.clone();
        if let Some(late) = self.late_admission.take() {
            let settled = tokio::select! {
                _ = stop.wait_for(|stop| *stop) => return Gate::Shutdown,
                settled = late.settle(LEDGER_TIMEOUT) => settled,
            };
            if let Err(late) = settled {
                self.late_admission = Some(late);
                return Gate::Unavailable;
            }
        }
        let now = self.clock.now();
        let window = self.shared.identify_window;
        let since = now
            .checked_sub_signed(window)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        let jitter = *self
            .identify_jitter
            .get_or_insert_with(|| self.jitter.sample());
        let cap = self.config.identify_cap;
        let call = move |ledger: &dyn SessionLedger| {
            let mut seen = None;
            let admission = ledger.admit_identify(since, now, &mut |logged| {
                seen = Some(logged.iter().map(|entry| entry.at).collect::<Vec<_>>());
                identify_deferral(logged, now, window, cap, jitter)
            })?;
            Ok((admission, seen))
        };
        let ledger = Arc::clone(&self.ledger);
        let mut task = tokio::task::spawn_blocking(move || call(&*ledger));
        let late = |task| LateAdmission {
            task: Some(task),
            at: now,
            ledger: Arc::clone(&self.ledger),
        };
        let decided = tokio::select! {
            _ = stop.wait_for(|stop| *stop) => {
                drop(late(task));
                return Gate::Shutdown;
            }
            decided = tokio::time::timeout(LEDGER_TIMEOUT, &mut task) => decided,
        };
        let (admission, seen) = match decided {
            Ok(Ok(Ok(decided))) => decided,
            Err(_elapsed) => {
                self.late_admission = Some(late(task));
                return Gate::Unavailable;
            }
            Ok(_) => return Gate::Unavailable,
        };
        if let Some(mut seen) = seen {
            if admission == Admission::Admitted {
                seen.push(now);
            }
            self.shared.update_identifies(|times| *times = seen);
        }
        match admission {
            Admission::Admitted => {
                self.identify_jitter = None;
                Gate::Admitted(now)
            }
            Admission::Deferred(deferral) => {
                Gate::Wait(deferral.until, deferral.state, deferral.reason)
            }
            Admission::Held(reason) => {
                let until = now + chrono::Duration::from_std(HELD_RECHECK).unwrap_or_default();
                Gate::Wait(until, SessionState::Held, reason)
            }
        }
    }

    /// Forget the IDENTIFY of `step`: it was certainly not sent.
    async fn release(&self, step: Step) {
        let Step::Identify { admitted_at } = step else {
            return;
        };
        let call = move |ledger: &dyn SessionLedger| ledger.release_identify(admitted_at);
        match with_ledger(&self.ledger, SETTLE_TIMEOUT, call).await {
            Ok(()) => self
                .shared
                .update_identifies(|times| times.retain(|at| *at != admitted_at)),
            Err(Unanswered::Slow) => warn!(
                "gateway IDENTIFY not sent; its release is still running, \
                 and it counts against the cap until that lands"
            ),
            Err(Unanswered::Failed) => {
                warn!("gateway IDENTIFY not sent but still logged; it counts against the cap")
            }
        }
    }

    /// The credential is rejected: record it for later processes, and stop.
    async fn rejected(&self) {
        let ledger: Arc<dyn HoldLedger> = Arc::clone(&self.ledger) as _;
        record_hold(ledger, Hold::CredentialRejected, self.clock.now()).await;
        self.stop_fatal("credential_rejected".into());
    }

    /// Run one connection to its end; on shutdown, close it with 1000.
    async fn drive<S>(&mut self, mut socket: WebSocketStream<S>, step: Step) -> (Ending, Connection)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let mut connection = Connection::default();
        let mut stop = self.stop.clone();
        let ending = tokio::select! {
            _ = stop.wait_for(|stop| *stop) => None,
            ending = self.converse(&mut socket, step, &mut connection) => Some(ending),
        };
        let ending = match ending {
            Some(ending) => ending,
            None => {
                close(&mut socket, NORMAL_CLOSE).await;
                Ending::Shutdown
            }
        };
        (ending, connection)
    }

    async fn converse<S>(
        &mut self,
        socket: &mut WebSocketStream<S>,
        step: Step,
        connection: &mut Connection,
    ) -> Ending
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let hello = match tokio::time::timeout(HELLO_TIMEOUT, socket.next()).await {
            Ok(Some(Ok(Frame::Text(text)))) => serde_json::from_str::<Value>(&text).ok(),
            Ok(Some(Ok(Frame::Close(frame)))) => {
                return self.closed_by_gateway(socket, frame, connection).await
            }
            _ => None,
        };
        let interval = hello
            .as_ref()
            .filter(|hello| hello["op"] == 10)
            .and_then(|hello| hello["d"]["heartbeat_interval"].as_u64())
            .filter(|interval| HELLO_INTERVALS.contains(interval));
        let Some(interval) = interval else {
            if let Some(frame) = &hello {
                log_received(frame);
            }
            warn!("gateway HELLO missing or invalid; reconnecting");
            close(socket, RESUMABLE_CLOSE).await;
            return Ending::Transport;
        };
        info!(
            op = 10,
            heartbeat_interval_ms = interval,
            "gateway op received"
        );
        self.shared
            .update(|status| status.heartbeat.interval_ms = Some(interval));
        let interval = Duration::from_millis(interval);
        let mut next_beat = Instant::now() + interval.mul_f64(self.jitter.sample());
        let mut beat_unacknowledged = false;

        // Taken now: a rejection while connecting keeps the token off the wire.
        let Ok((generation, token)) = self.credential.identify_token() else {
            close(socket, NORMAL_CLOSE).await;
            return Ending::CredentialRejected;
        };
        let (opening, identified_at) = match (step, &self.session) {
            (Step::Resume, Some(session)) => (
                GatewayOperation::Resume {
                    token: &token,
                    session_id: &session.id,
                    seq: self.seq,
                },
                None,
            ),
            (Step::Identify { admitted_at }, _) => (
                GatewayOperation::Identify {
                    token: &token,
                    profile: &self.profile,
                    presence: IdentifyPresence::Away {
                        since_ms: admitted_at.timestamp_millis(),
                    },
                },
                Some(admitted_at),
            ),
            (Step::Resume, None) => {
                close(socket, NORMAL_CLOSE).await;
                return Ending::Transport;
            }
        };
        connection.generation = Some(generation);
        connection.identify_sent = identified_at.is_some();
        let sent = send(socket, &opening, &self.profile).await;
        drop(token);
        if !sent {
            return Ending::Transport;
        }
        loop {
            let frame = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(next_beat) => {
                    if self.credential.identify_token().is_err() {
                        warn!("credential rejected while the gateway session is open; closing");
                        close(socket, NORMAL_CLOSE).await;
                        return Ending::CredentialRejected;
                    }
                    if beat_unacknowledged {
                        warn!("gateway heartbeat unacknowledged; reconnecting");
                        close(socket, RESUMABLE_CLOSE).await;
                        return Ending::Zombie;
                    }
                    if !send(socket, &self.heartbeat(), &self.profile).await {
                        return Ending::Transport;
                    }
                    beat_unacknowledged = true;
                    next_beat = Instant::now() + interval;
                    self.mark_stable_when_due();
                    continue;
                }
                frame = socket.next() => frame,
            };
            let text = match frame {
                Some(Ok(Frame::Text(text))) => text,
                Some(Ok(Frame::Close(frame))) => {
                    return self.closed_by_gateway(socket, frame, connection).await
                }
                Some(Ok(_)) => continue,
                None | Some(Err(_)) => return Ending::Transport,
            };
            let Ok(payload) = serde_json::from_str::<Value>(&text) else {
                warn!("gateway sent a frame that is not JSON; reconnecting");
                close(socket, RESUMABLE_CLOSE).await;
                return Ending::Transport;
            };
            if let Some(seq) = payload["s"].as_u64() {
                self.seq = Some(seq);
            }
            log_received(&payload);
            match payload["op"].as_u64() {
                Some(0) => {
                    if let Some(ending) = self.dispatch(&payload, connection, identified_at) {
                        close(socket, NORMAL_CLOSE).await;
                        return ending;
                    }
                }
                Some(1) => {
                    if !send(socket, &self.heartbeat(), &self.profile).await {
                        return Ending::Transport;
                    }
                    beat_unacknowledged = true;
                    next_beat = Instant::now() + interval;
                }
                Some(11) => {
                    beat_unacknowledged = false;
                    self.last_ack = Some(Instant::now());
                    let pending = self
                        .session
                        .as_mut()
                        .filter(|_| connection.ready_at.is_some())
                        .and_then(|session| session.unacknowledged_identify.take());
                    if let Some(identified_at) = pending {
                        self.detach(move |ledger| ledger.mark_ready(identified_at), "ready");
                    }
                    let at = self.clock.now();
                    let ready = connection.ready_at.is_some();
                    self.shared.update(|status| {
                        status.heartbeat.last_ack_at = Some(at);
                        if ready {
                            status.last_frame_at = Some(at);
                        }
                    });
                }
                Some(7) => {
                    close(socket, RESUMABLE_CLOSE).await;
                    return Ending::Reconnect;
                }
                Some(9) => {
                    close(socket, RESUMABLE_CLOSE).await;
                    return Ending::Invalid {
                        resumable: payload["d"] == true,
                    };
                }
                _ => {}
            }
        }
    }

    fn heartbeat(&self) -> GatewayOperation<'static> {
        GatewayOperation::Heartbeat {
            seq: self.seq,
            dialect: self.dialect,
        }
    }

    /// Log the session's IDENTIFY stable once it stayed ready long enough.
    fn mark_stable_when_due(&mut self) {
        let Some(session) = self.session.as_mut() else {
            return;
        };
        if session.ready_at.elapsed() < STABLE_SESSION {
            return;
        }
        if let Some(at) = session.unstable_identify.take() {
            self.detach(move |ledger| ledger.mark_stable(at), "stable");
        }
    }

    /// Make a ledger write in the background; it only logs a failure.
    fn detach(
        &self,
        call: impl FnOnce(&dyn SessionLedger) -> Result<(), LedgerError> + Send + 'static,
        what: &'static str,
    ) {
        let ledger = Arc::clone(&self.ledger);
        tokio::spawn(async move {
            if with_ledger(&ledger, LEDGER_TIMEOUT, call).await.is_err() {
                debug!(what, "gateway IDENTIFY could not be marked");
            }
        });
    }

    /// Discord closed the connection: answer the close, record it, and let
    /// the credential decide whether it rejected the token the connection
    /// holds.
    async fn closed_by_gateway<S>(
        &self,
        socket: &mut WebSocketStream<S>,
        frame: Option<tokio_tungstenite::tungstenite::protocol::CloseFrame>,
        connection: &Connection,
    ) -> Ending
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let (code, reason) = match frame {
            Some(frame) => (
                Some(u16::from(frame.code)),
                frame.reason.chars().take(MAX_CLOSE_REASON_CHARS).collect(),
            ),
            None => (None, String::new()),
        };
        warn!(close_code = code, reason = %reason, "gateway closed the session");
        close(socket, NORMAL_CLOSE).await;
        let at = self.clock.now();
        self.shared
            .update(|status| status.last_close = Some(CloseRecord { code, reason, at }));
        let Some(code) = code else {
            return Ending::Transport;
        };
        if let Some(generation) = connection.generation {
            if self.credential.on_close(generation, code).is_some() {
                return Ending::CredentialRejected;
            }
        }
        Ending::Closed { code }
    }

    /// Fold one dispatch; returns the ending it forces, if any.
    fn dispatch(
        &mut self,
        payload: &Value,
        connection: &mut Connection,
        identified_at: Option<DateTime<Utc>>,
    ) -> Option<Ending> {
        let name = payload["t"].as_str().unwrap_or_default();
        let at = self.clock.now();
        // READY counts as a frame of the session only once it parsed.
        let ready_frame = connection.ready_at.is_some() || name == "RESUMED";
        self.shared.update(|status| {
            *status
                .events
                .entry(account_events::counter_key(name))
                .or_default() += 1;
            status.last_event_at = Some(at);
            if ready_frame {
                status.last_frame_at = Some(at);
            }
        });
        let d = &payload["d"];
        #[cfg(test)]
        if name == "TEST_PANIC_IN_FOLD" {
            panic!("fold panicked");
        }
        if name == "READY" {
            return self.ready(d, at, connection, identified_at);
        }
        match account_events::parse(name, d, &at.to_rfc3339(), self.me.as_deref()) {
            Ok(Some(event)) => {
                if matches!(event, AccountEvent::ChannelUnparsed { .. }) {
                    self.malformed(name);
                }
                let required_action =
                    matches!(event, AccountEvent::RequiredActionUpdated { present: true });
                self.fold(event);
                if required_action {
                    warn!(
                        "Discord requires an action of the account; stopping the gateway session"
                    );
                    connection.required_action = true;
                    return Some(Ending::RequiredAction);
                }
            }
            Ok(None) => {}
            Err(MalformedDispatch(event)) => self.malformed(event),
        }
        if name == "RESUMED" {
            let now = Instant::now();
            self.last_ack = Some(now);
            connection.ready_at = Some(now);
            self.shared.update(|status| status.resumes += 1);
            self.enter(SessionState::Ready, None, None);
        }
        None
    }

    fn malformed(&self, event: &str) {
        debug!(event, "gateway dispatch malformed; skipped");
        self.shared.update(|status| status.malformed_events += 1);
    }

    /// READY: adopt its credential facts, then its state. A READY that does
    /// not parse clears the state and ends the session: serving the previous
    /// session's state as this one's would be wrong.
    fn ready(
        &mut self,
        d: &Value,
        at: DateTime<Utc>,
        connection: &mut Connection,
        identified_at: Option<DateTime<Utc>>,
    ) -> Option<Ending> {
        let credential = ReadyCredential::from_ready(d);
        info!(
            auth_token_present = credential.auth_token_present,
            auth_token_rejected =
                credential.auth_token_present && credential.replacement.is_none(),
            required_action_present = ?credential.required_action,
            "gateway READY received"
        );
        if let Some(generation) = connection.generation {
            connection.generation =
                Some(self.credential.on_ready(generation, credential.replacement));
        }
        let ready = match account_events::parse("READY", d, &at.to_rfc3339(), None) {
            Ok(Some(AccountEvent::Ready(ready))) => ready,
            _ => {
                error!("gateway READY could not be parsed; stopping the session");
                self.malformed("READY");
                self.shared.account.send_replace(None);
                self.session = None;
                self.seq = None;
                // Unknown, unless READY plainly carried an action.
                self.learn_required_action(credential.required_action.filter(|present| *present));
                connection.required_action = credential.required_action == Some(true);
                return Some(Ending::ReadyUnparsable);
            }
        };
        self.me = Some(ready.me.id.clone());
        self.learn_required_action(credential.required_action);
        self.fold(AccountEvent::Ready(ready));
        if credential.required_action == Some(true) {
            warn!("Discord requires an action of the account; stopping the gateway session");
            if let Some(identified_at) = identified_at {
                self.detach(move |ledger| ledger.mark_ready(identified_at), "ready");
            }
            connection.required_action = true;
            return Some(Ending::RequiredAction);
        }
        let default_url = self.profile.gateway_url();
        let url = match d["resume_gateway_url"].as_str() {
            Some(url) => gateway_protocol::resume_url(url, &self.profile).unwrap_or_else(|| {
                warn!("gateway resume URL refused; resuming through the default URL");
                default_url.to_owned()
            }),
            None => default_url.to_owned(),
        };
        let now = Instant::now();
        self.session = d["session_id"].as_str().map(|id| Resumable {
            id: id.to_owned(),
            url,
            unstable_identify: identified_at,
            unacknowledged_identify: identified_at,
            ready_at: now,
        });
        self.last_ack = Some(now);
        self.last_ready = Some(now);
        connection.ready_at = Some(now);
        self.shared.update(|status| {
            status.session_started_at = Some(at);
            status.last_frame_at = Some(at);
        });
        self.enter(SessionState::Ready, None, None);
        None
    }

    /// What the session knows about a required action now.
    fn learn_required_action(&self, present: Option<bool>) {
        self.shared
            .update(|status| status.required_action_present = present);
    }

    /// Fold `event` into the published state and queue its changes.
    fn fold(&self, event: AccountEvent) {
        if let AccountEvent::RequiredActionUpdated { present } = &event {
            self.learn_required_action(Some(*present));
        }
        let mut changes = AccountChanges::default();
        self.shared.account.send_modify(|state| match &event {
            AccountEvent::Ready(ready) => {
                *state = Some(Arc::new(AccountState::from_ready(ready)));
                changes.replaced = true;
            }
            _ => {
                if let Some(state) = state.as_mut() {
                    changes = Arc::make_mut(state).apply(&event);
                }
            }
        });
        self.shared.publish(changes);
    }

    /// The step after a connection ended, and the wait before it.
    fn next_after(&mut self, ending: Ending, connection: Connection) -> Next {
        let jitter = self.jitter.sample();
        if connection
            .ready_at
            .is_some_and(|at| at.elapsed() >= STABLE_CONNECTION)
        {
            self.transport_failures = 0;
        }
        let reidentify = match &ending {
            Ending::Shutdown => return Next::Shutdown,
            Ending::CredentialRejected => return Next::Stop("credential_rejected".into()),
            Ending::ReadyUnparsable => return Next::Stop("ready_unparsable".into()),
            Ending::RequiredAction => return Next::Stop("required_action".into()),
            Ending::Closed { code: 4003 } | Ending::Invalid { resumable: false }
                if self
                    .last_ready
                    .is_some_and(|at| at.elapsed() < CLOSED_AFTER_READY) =>
            {
                warn!("Discord ended the gateway session within a minute of READY");
                return Next::Stop("closed_after_ready".into());
            }
            Ending::Closed { code } => match close_action(Some(*code)) {
                CloseAction::Stop => return Next::Stop(format!("close_{code}")),
                CloseAction::Reidentify => true,
                CloseAction::Resume => false,
            },
            Ending::Invalid { resumable } => !resumable,
            Ending::Transport | Ending::Zombie | Ending::Reconnect => false,
        };
        if reidentify {
            self.session = None;
            self.seq = None;
        }
        self.transport_failures += 1;
        let mut delay = transport_delay(self.transport_failures, jitter);
        match ending {
            Ending::Invalid { resumable: true } => {
                delay = delay.max(MIN_DELAY + Duration::from_secs(4).mul_f64(jitter));
            }
            Ending::Closed { code: 4008 } => delay = delay.max(RATE_LIMITED_DELAY),
            _ => {}
        }
        Next::Wait(delay, ending.reason())
    }

    fn stop_fatal(&self, reason: String) {
        error!(reason = %reason, "gateway session stopped for the life of the process");
        self.enter(SessionState::StoppedFatal, Some(&reason), None);
    }

    fn stopped(&self) {
        self.enter(SessionState::Stopped, Some("shutdown"), None);
    }

    /// Wait `delay`, looking at the credential at least every minute.
    async fn sleep(&mut self, delay: Duration) -> Woke {
        let deadline = Instant::now() + delay;
        let mut stop = self.stop.clone();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Woke::Elapsed;
            }
            tokio::select! {
                _ = tokio::time::sleep(left.min(LATCH_CHECK)) => {}
                _ = stop.wait_for(|stop| *stop) => return Woke::Shutdown,
            }
            if self.credential.identify_token().is_err() {
                return Woke::CredentialRejected;
            }
        }
    }

    fn enter(
        &self,
        state: SessionState,
        reason: Option<&str>,
        next_attempt_at: Option<DateTime<Utc>>,
    ) {
        let at = self.clock.now();
        let mut previous = state;
        self.shared.update(|status| {
            previous = status.state;
            if previous != state {
                status.state_since = at;
            }
            status.state = state;
            status.state_reason = reason.map(str::to_owned);
            status.next_attempt_at = next_attempt_at;
        });
        if previous != state {
            info!(state = ?state, reason, "gateway session state");
        }
    }
}

/// Log a frame received from Discord by its opcode, unless it is a
/// dispatch: never its payload, only whether an op 9 is resumable.
fn log_received(payload: &Value) {
    match payload["op"].as_u64() {
        Some(0) => {}
        Some(9) => info!(
            op = 9,
            resumable = payload["d"] == true,
            "gateway op received"
        ),
        Some(op) => info!(op, "gateway op received"),
        None => info!("gateway frame without an op received"),
    }
}

/// Send `operation`, bounded: a send that does not complete in time is a
/// transport failure.
async fn send<S>(
    socket: &mut WebSocketStream<S>,
    operation: &GatewayOperation<'_>,
    profile: &ClientProfile,
) -> bool
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    matches!(
        tokio::time::timeout(
            SEND_TIMEOUT,
            gateway_protocol::send(socket, operation, profile)
        )
        .await,
        Ok(Ok(()))
    )
}

/// Close `socket` with `code`, bounded.
async fn close<S>(socket: &mut WebSocketStream<S>, code: u16)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let _ = tokio::time::timeout(
        CLEANUP_TIMEOUT,
        gateway_protocol::close_socket(socket, code),
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        account_observation::test_gateway::{self, Socket},
        credential::{Credential, RejectionEvidence},
        Token, TokenKind,
    };
    use futures::SinkExt;
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
    use tokio::sync::mpsc;

    struct FakeGateway {
        accepted: mpsc::UnboundedSender<(String, Socket)>,
        refuse: Arc<AtomicU32>,
        attempts: Arc<Mutex<Vec<Instant>>>,
        buffer: Arc<AtomicUsize>,
        max_message: Arc<AtomicUsize>,
    }

    impl Connector for FakeGateway {
        type Io = tokio::io::DuplexStream;

        async fn connect(&self, url: &str) -> Result<WebSocketStream<Self::Io>, ConnectFailure> {
            use tokio_tungstenite::tungstenite::protocol::Role;
            self.attempts.lock().unwrap().push(Instant::now());
            if self
                .refuse
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(ConnectFailure { http_status: None });
            }
            let (client_io, server_io) = tokio::io::duplex(self.buffer.load(Ordering::SeqCst));
            let config = websocket_config(self.max_message.load(Ordering::SeqCst));
            let client =
                WebSocketStream::from_raw_socket(client_io, Role::Client, Some(config)).await;
            let server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
            let _ = self.accepted.send((url.to_owned(), server));
            Ok(client)
        }
    }

    #[derive(Default)]
    struct MemoryLedger {
        entries: Mutex<Vec<LoggedIdentify>>,
        unavailable: AtomicBool,
        /// A credential rejected on record.
        rejected: AtomicBool,
        /// Another process's session holds the lock.
        locked: AtomicBool,
        released: AtomicUsize,
        /// A required action on record.
        required_action: AtomicBool,
        /// The holds recorded, in order.
        holds: Mutex<Vec<Hold>>,
        /// While set, admissions wait for a message on it.
        gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        /// An admission started.
        entered: AtomicBool,
        /// While set, hold writes wait for a message on it.
        hold_gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        /// Hold writes started.
        hold_calls: AtomicUsize,
    }

    impl MemoryLedger {
        fn times(&self) -> Vec<DateTime<Utc>> {
            self.entries.lock().unwrap().iter().map(|e| e.at).collect()
        }
        fn entries(&self) -> Vec<LoggedIdentify> {
            self.entries.lock().unwrap().clone()
        }
        fn holds(&self) -> Vec<Hold> {
            self.holds.lock().unwrap().clone()
        }
        fn fail_if_unavailable(&self) -> Result<(), LedgerError> {
            if self.unavailable.load(Ordering::SeqCst) {
                return Err(LedgerError);
            }
            Ok(())
        }
        fn mark(&self, at: DateTime<Utc>, mark: impl Fn(&mut LoggedIdentify)) {
            for entry in self
                .entries
                .lock()
                .unwrap()
                .iter_mut()
                .filter(|e| e.at == at)
            {
                mark(entry);
            }
        }
    }

    impl SessionLedger for MemoryLedger {
        fn admit_identify(
            &self,
            since: DateTime<Utc>,
            at: DateTime<Utc>,
            policy: &mut dyn FnMut(&[LoggedIdentify]) -> Option<Deferral>,
        ) -> Result<Admission, LedgerError> {
            self.entered.store(true, Ordering::SeqCst);
            if let Some(gate) = self.gate.lock().unwrap().as_ref() {
                let _ = gate.recv();
            }
            self.fail_if_unavailable()?;
            if self.rejected.load(Ordering::SeqCst) {
                return Ok(Admission::Held("credential_rejected_on_record"));
            }
            if self.required_action.load(Ordering::SeqCst) {
                return Ok(Admission::Held("required_action_on_record"));
            }
            if self.locked.load(Ordering::SeqCst) {
                return Ok(Admission::Held("session_lock_held"));
            }
            let mut entries = self.entries.lock().unwrap();
            let logged: Vec<LoggedIdentify> =
                entries.iter().copied().filter(|e| e.at >= since).collect();
            if let Some(deferral) = policy(&logged) {
                return Ok(Admission::Deferred(deferral));
            }
            entries.push(LoggedIdentify {
                at,
                ready: false,
                stable: false,
                waived: false,
            });
            Ok(Admission::Admitted)
        }
        fn release_identify(&self, at: DateTime<Utc>) -> Result<(), LedgerError> {
            self.fail_if_unavailable()?;
            self.entries.lock().unwrap().retain(|e| e.at != at);
            self.released.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn mark_ready(&self, at: DateTime<Utc>) -> Result<(), LedgerError> {
            self.mark(at, |entry| entry.ready = true);
            Ok(())
        }
        fn mark_stable(&self, at: DateTime<Utc>) -> Result<(), LedgerError> {
            self.mark(at, |entry| entry.stable = true);
            Ok(())
        }
    }

    impl HoldLedger for MemoryLedger {
        fn note_hold(&self, _hold: Hold) {}

        fn record_hold(&self, hold: Hold, _at: DateTime<Utc>) -> Result<(), LedgerError> {
            self.hold_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = self.hold_gate.lock().unwrap().as_ref() {
                let _ = gate.recv();
            }
            self.fail_if_unavailable()?;
            match hold {
                Hold::CredentialRejected => self.rejected.store(true, Ordering::SeqCst),
                Hold::RequiredAction => self.required_action.store(true, Ordering::SeqCst),
            }
            self.holds.lock().unwrap().push(hold);
            Ok(())
        }
    }

    /// Wall time that follows the (paused) tokio clock.
    struct TokioClock {
        base: DateTime<Utc>,
        start: Instant,
    }

    impl Clock for TokioClock {
        fn now(&self) -> DateTime<Utc> {
            self.base + chrono::Duration::from_std(self.start.elapsed()).unwrap()
        }
    }

    fn clock() -> Arc<TokioClock> {
        Arc::new(TokioClock {
            base: BASE.parse().unwrap(),
            start: Instant::now(),
        })
    }

    struct Fixed(f64);

    impl Jitter for Fixed {
        fn sample(&self) -> f64 {
            self.0
        }
    }

    /// Yields its values in turn, then the last one for ever.
    struct Sequence(Mutex<Vec<f64>>);

    impl Jitter for Sequence {
        fn sample(&self) -> f64 {
            let mut values = self.0.lock().unwrap();
            if values.len() > 1 {
                values.remove(0)
            } else {
                values[0]
            }
        }
    }

    const BASE: &str = "2026-12-12T00:00:00Z";
    const BASE_MS: i64 = 1_797_033_600_000;
    const TOKEN: &str = "FAKE-TOKEN-persistent-DO-NOT-LOG";
    const ROTATED: &str = "FAKE-ROTATED-token-DO-NOT-LOG";
    const RESUME_URL: &str = "wss://gateway-us-east1-b.discord.gg";

    struct Harness {
        handle: Option<SessionHandle>,
        monitor: SessionMonitor,
        gateway: mpsc::UnboundedReceiver<(String, Socket)>,
        log: Arc<MemoryLedger>,
        credential: Arc<Credential>,
        refuse: Arc<AtomicU32>,
        attempts: Arc<Mutex<Vec<Instant>>>,
        buffer: Arc<AtomicUsize>,
        max_message: Arc<AtomicUsize>,
        clock: Arc<TokioClock>,
    }

    fn start_with(
        log: Arc<MemoryLedger>,
        profile: ClientProfile,
        clock: Arc<TokioClock>,
    ) -> Harness {
        start_jittered(log, profile, clock, Box::new(Fixed(0.5)))
    }

    fn start_jittered(
        log: Arc<MemoryLedger>,
        profile: ClientProfile,
        clock: Arc<TokioClock>,
        jitter: Box<dyn Jitter>,
    ) -> Harness {
        let (accepted, gateway) = mpsc::unbounded_channel();
        let refuse = Arc::new(AtomicU32::new(0));
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let buffer = Arc::new(AtomicUsize::new(65_536));
        let max_message = Arc::new(AtomicUsize::new(MAX_MESSAGE_BYTES));
        let credential = Arc::new(Credential::new(Token::new(TOKEN).unwrap(), TokenKind::User));
        let handle = spawn(
            Arc::clone(&credential) as _,
            profile,
            Arc::clone(&log) as _,
            SessionConfig::default(),
            Seams {
                connector: FakeGateway {
                    accepted,
                    refuse: Arc::clone(&refuse),
                    attempts: Arc::clone(&attempts),
                    buffer: Arc::clone(&buffer),
                    max_message: Arc::clone(&max_message),
                },
                jitter,
                clock: Arc::clone(&clock) as _,
            },
        );
        Harness {
            monitor: handle.monitor(),
            handle: Some(handle),
            gateway,
            log,
            credential,
            refuse,
            attempts,
            buffer,
            max_message,
            clock,
        }
    }

    fn start() -> Harness {
        start_with(Arc::default(), ClientProfile::Reader, clock())
    }

    impl Harness {
        async fn accept(&mut self) -> (String, Socket) {
            self.gateway.recv().await.expect("session connects")
        }
        /// No connection within `within`, or the session is gone.
        async fn no_connection(&mut self, within: Duration) {
            let next = tokio::time::timeout(within, self.gateway.recv()).await;
            assert!(matches!(next, Err(_) | Ok(None)), "unexpected connection");
        }
        fn state(&self) -> SessionState {
            self.monitor.status().state
        }
        async fn shutdown(&mut self) {
            self.handle.take().unwrap().shutdown().await;
        }
    }

    #[derive(Debug, PartialEq)]
    enum Seen {
        Op(Value),
        Close(Option<u16>),
        End,
    }

    /// The client's next frame.
    async fn next(server: &mut Socket) -> Seen {
        loop {
            match server.next().await {
                Some(Ok(Frame::Text(text))) => {
                    return Seen::Op(serde_json::from_str(&text).unwrap())
                }
                Some(Ok(Frame::Close(frame))) => {
                    return Seen::Close(frame.map(|f| u16::from(f.code)))
                }
                Some(Ok(_)) => {}
                _ => return Seen::End,
            }
        }
    }

    fn is_beat(op: &Value) -> bool {
        op["op"] == 1 || op["op"] == 40
    }

    /// The client's next frame that is not a heartbeat.
    async fn next_non_beat(server: &mut Socket) -> Seen {
        loop {
            match next(server).await {
                Seen::Op(op) if is_beat(&op) => {}
                other => return other,
            }
        }
    }

    async fn send(server: &mut Socket, payload: Value) {
        server
            .send(Frame::Text(payload.to_string().into()))
            .await
            .unwrap();
    }

    async fn hello(server: &mut Socket, interval: u64) -> Value {
        send(server, json!({"op":10,"d":{"heartbeat_interval":interval}})).await;
        match next(server).await {
            Seen::Op(op) => op,
            other => panic!("expected IDENTIFY or RESUME, got {other:?}"),
        }
    }

    async fn ready(server: &mut Socket, session: &str, extra: Value) {
        let mut d = json!({
            "user":{"id":"7"},"session_id":session,"resume_gateway_url":RESUME_URL,
            "read_state":{"partial":false,"entries":[]},"guilds":[],"private_channels":[]
        });
        for (key, value) in extra.as_object().unwrap() {
            d[key] = value.clone();
        }
        send(server, json!({"op":0,"t":"READY","s":1,"d":d})).await;
    }

    /// Answer every heartbeat with an ACK until the client closes.
    fn ack_beats(mut server: Socket) -> tokio::task::JoinHandle<(Socket, Vec<u64>)> {
        tokio::spawn(async move {
            let mut ops = Vec::new();
            loop {
                match next(&mut server).await {
                    Seen::Op(op) => {
                        ops.push(op["op"].as_u64().unwrap());
                        if is_beat(&op) {
                            send(&mut server, json!({"op":11})).await;
                        }
                    }
                    _ => return (server, ops),
                }
            }
        })
    }

    /// Answer the client's heartbeats for `period`; any other frame fails.
    /// Returns the heartbeats' opcodes.
    async fn ack_beats_for(server: &mut Socket, period: Duration) -> Vec<u64> {
        let until = Instant::now() + period;
        let mut ops = Vec::new();
        while let Ok(seen) = tokio::time::timeout_at(until, next(server)).await {
            match seen {
                Seen::Op(op) if is_beat(&op) => {
                    ops.push(op["op"].as_u64().unwrap());
                    send(server, json!({"op":11})).await;
                }
                other => panic!("expected a heartbeat, got {other:?}"),
            }
        }
        ops
    }

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
    }

    fn logged(at: DateTime<Utc>, stable: bool) -> LoggedIdentify {
        LoggedIdentify {
            at,
            ready: true,
            stable,
            waived: false,
        }
    }

    #[test]
    fn backoff_and_identify_spacing_grow_to_their_ceilings() {
        assert_eq!(transport_delay(1, 0.0), MIN_DELAY);
        assert_eq!(transport_delay(4, 1.0), Duration::from_secs(8));
        assert_eq!(transport_delay(40, 1.0), MAX_TRANSPORT_DELAY);
        assert_eq!(transport_delay(40, 0.0), MIN_DELAY);
        let t0: DateTime<Utc> = BASE.parse().unwrap();
        assert_eq!(identify_not_before(&[], 0.0), None);
        let spaced = |entries: &[LoggedIdentify]| {
            (identify_not_before(entries, 0.0).unwrap() - t0).num_seconds()
        };
        assert_eq!(
            spaced(&[logged(t0, true)]),
            0,
            "a stable session needs no spacing"
        );
        assert_eq!(spaced(&[logged(t0, false)]), 30);
        assert_eq!(spaced(&[logged(t0, false), logged(t0, false)]), 120);
        assert_eq!(spaced(&[logged(t0, false); 9]), 7200);
        assert_eq!(
            (identify_not_before(&[logged(t0, false)], 1.0).unwrap() - t0).num_seconds(),
            45,
            "jitter adds up to half"
        );
    }

    #[test]
    fn liveness_needs_ready_and_a_recent_frame() {
        let t0: DateTime<Utc> = BASE.parse().unwrap();
        let mut status = SessionStatus::new(t0, 6, 1);
        status.state = SessionState::Ready;
        assert!(!status.live(t0), "no interval yet");
        status.heartbeat.interval_ms = Some(1_000);
        status.last_frame_at = Some(t0);
        assert!(status.live(t0 + chrono::Duration::seconds(7)));
        assert!(!status.live(t0 + chrono::Duration::milliseconds(7_001)));
        status.state = SessionState::Resuming;
        assert!(!status.live(t0));
    }

    #[tokio::test(start_paused = true)]
    async fn identifies_once_away_then_resumes_and_publishes_the_state() {
        let mut h = start();
        let (url, mut server) = h.accept().await;
        assert_eq!(url, ClientProfile::Reader.gateway_url());
        let identify = hello(&mut server, 41_250).await;
        assert_eq!(identify["op"], 2);
        assert_eq!(identify["d"]["token"], TOKEN);
        assert_eq!(
            identify["d"]["presence"],
            json!({"status":"idle","since":BASE_MS,"activities":[],"afk":true})
        );
        ready(
            &mut server,
            "s1",
            json!({"private_channels":[{"id":"300","type":1,"recipient_ids":["8"]}]}),
        )
        .await;
        send(&mut server, json!({"op":0,"t":"MESSAGE_CREATE","s":5,"d":{"id":"9","channel_id":"300","author":{"id":"2"},"content":"x"}})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(h.state(), SessionState::Ready);
        assert_eq!(
            h.monitor.read(|state| state.me().id.clone()).as_deref(),
            Some("7")
        );
        let changes = h.monitor.next_changes().await;
        assert!(changes.replaced);
        assert_eq!(changes.activity.get("300").map(String::as_str), Some("9"));
        test_gateway::close(&mut server, 4000).await;

        let (url, mut server) = h.accept().await;
        assert_eq!(url, format!("{RESUME_URL}/?v=9&encoding=json"));
        let resume = hello(&mut server, 41_250).await;
        assert_eq!(
            resume,
            json!({"op":6,"d":{"token":TOKEN,"session_id":"s1","seq":5}})
        );
        send(&mut server, json!({"op":0,"t":"RESUMED","s":6,"d":{}})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::Ready);
        assert_eq!(status.resumes, 1);
        assert_eq!(status.identifies_last_24h, 1);
        assert_eq!(h.log.times().len(), 1);
        assert_eq!(status.events.get("MESSAGE_CREATE"), Some(&1));
        assert!(status.live(h.clock.now()));
    }

    #[tokio::test(start_paused = true)]
    async fn the_browser_profile_identifies_away_and_heartbeats_with_op_1() {
        let profile = crate::gateway_protocol::tests::browser_profile();
        let mut h = start_with(Arc::default(), profile, clock());
        let (_, mut server) = h.accept().await;
        let identify = hello(&mut server, 1_000).await;
        assert_eq!(
            identify["d"]["presence"],
            json!({"status":"idle","since":BASE_MS,"activities":[],"afk":true})
        );
        ready(&mut server, "s1", json!({})).await;
        let Seen::Op(beat) = next(&mut server).await else {
            panic!()
        };
        assert_eq!(beat, json!({"op":1,"d":1}));
        send(&mut server, json!({"op":11})).await;
        send(&mut server, json!({"op":1})).await;
        let Seen::Op(answer) = next(&mut server).await else {
            panic!()
        };
        assert_eq!(answer, json!({"op":1,"d":1}));
        assert_eq!(h.monitor.status().heartbeat.opcode, 1);
    }

    /// Sessions that reach READY and their first ACK, then end in a close
    /// that asks for a new IDENTIFY (4009), re-IDENTIFY spaced until the cap.
    #[tokio::test(start_paused = true)]
    async fn ready_sessions_reidentify_spaced_from_the_log_until_the_cap() {
        let mut h = start();
        for n in 0..6 {
            let (_, mut server) = h.accept().await;
            assert_eq!(hello(&mut server, 41_250).await["op"], 2, "attempt {n}");
            ready(&mut server, &format!("s{n}"), json!({})).await;
            assert_eq!(next(&mut server).await, Seen::Op(json!({"op":1,"d":1})));
            send(&mut server, json!({"op":11})).await;
            test_gateway::close(&mut server, 4009).await;
            assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4009)));
        }
        settle().await;
        assert!(h.log.entries().iter().all(|entry| entry.ready));
        let times = h.log.times();
        let gaps: Vec<f64> = times
            .windows(2)
            .map(|w| (w[1] - w[0]).num_milliseconds() as f64 / 1000.0)
            .collect();
        // spacing × 1.25 (jitter 0.5): 30 s, 2 min, 8 min, 32 min, 2 h.
        assert_eq!(gaps, [37.5, 150.0, 600.0, 2400.0, 9000.0]);
        tokio::time::sleep(Duration::from_secs(9_500)).await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::Capped);
        assert_eq!(status.identifies_last_24h, 6);
        assert_eq!(
            status.next_attempt_at,
            Some(times[0] + chrono::Duration::hours(24) + chrono::Duration::seconds(1))
        );
        h.no_connection(Duration::from_secs(60 * 60)).await;
        let (_, mut server) = h.accept().await;
        assert!(h.clock.now() >= times[0] + chrono::Duration::hours(24));
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        assert_eq!(h.log.times().len(), 7);
    }

    #[tokio::test(start_paused = true)]
    async fn restarts_keep_the_spacing_and_the_cap_of_the_persisted_log() {
        let log = Arc::new(MemoryLedger::default());
        let clock = clock();
        for restart in 0..6 {
            let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, Arc::clone(&clock));
            let (_, mut server) = h.accept().await;
            assert_eq!(
                hello(&mut server, 41_250).await["op"],
                2,
                "restart {restart}"
            );
            ready(&mut server, "s", json!({})).await;
            // Its first ACK after READY counts the IDENTIFY as ready.
            assert_eq!(next(&mut server).await, Seen::Op(json!({"op":1,"d":1})));
            send(&mut server, json!({"op":11})).await;
            settle().await;
            h.shutdown().await;
        }
        assert!(log.entries().iter().all(|entry| entry.ready));
        let times = log.times();
        let span = (times[5] - times[0]).num_seconds();
        assert!(span >= 30 + 120 + 480 + 1920 + 7200, "{span}");
        assert!(span < 24 * 60 * 60, "{span}");
        let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, Arc::clone(&clock));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(h.state(), SessionState::Capped);
        assert_eq!(
            h.monitor.status().state_reason.as_deref(),
            Some("identify_cap_reached")
        );
        h.no_connection(Duration::from_secs(60)).await;
    }

    /// The 17:38 incident at every start: each start stops at the 4003, and
    /// its IDENTIFY counts as one without READY, so the third start is
    /// capped for 24 h without connecting.
    #[tokio::test(start_paused = true)]
    async fn restarts_after_sessions_ended_right_after_ready_cap_at_the_third() {
        let log = Arc::new(MemoryLedger::default());
        let clock = clock();
        for restart in 0..2 {
            let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, Arc::clone(&clock));
            let (_, mut server) = h.accept().await;
            assert_eq!(
                hello(&mut server, 41_250).await["op"],
                2,
                "restart {restart}"
            );
            ready(&mut server, "s", json!({})).await;
            test_gateway::close(&mut server, 4003).await;
            assert_eq!(next(&mut server).await, Seen::Close(Some(4003)));
            settle().await;
            assert_eq!(
                h.monitor.status().state_reason.as_deref(),
                Some("closed_after_ready"),
                "restart {restart}"
            );
            h.shutdown().await;
        }
        let times = log.times();
        assert_eq!(times.len(), 2);
        assert_eq!((times[1] - times[0]).num_milliseconds(), 37_500);
        assert!(log.entries().iter().all(|entry| !entry.ready));
        let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, Arc::clone(&clock));
        tokio::time::sleep(Duration::from_secs(1)).await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::Capped);
        assert_eq!(
            status.state_reason.as_deref(),
            Some("identify_without_ready")
        );
        assert_eq!(
            status.next_attempt_at,
            Some(times[0] + chrono::Duration::hours(24) + chrono::Duration::seconds(1))
        );
        h.no_connection(Duration::from_secs(23 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_that_stayed_ready_is_logged_stable() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s", json!({})).await;
        let acks = ack_beats(server);
        tokio::time::sleep(Duration::from_secs(11 * 60)).await;
        assert!(h.log.entries.lock().unwrap()[0].stable);
        acks.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_persisted_full_log_caps_at_startup_without_connecting() {
        let log = Arc::new(MemoryLedger::default());
        let base: DateTime<Utc> = BASE.parse().unwrap();
        for hours in 1..=6 {
            log.entries
                .lock()
                .unwrap()
                .push(logged(base - chrono::Duration::hours(hours), true));
        }
        let mut h = start_with(log, ClientProfile::Reader, clock());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(h.state(), SessionState::Capped);
        assert_eq!(
            h.monitor.status().next_attempt_at,
            Some(base + chrono::Duration::hours(18) + chrono::Duration::seconds(1))
        );
        h.no_connection(Duration::from_secs(17 * 60 * 60)).await;
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unavailable_ledger_never_connects_and_backs_off() {
        let log = Arc::new(MemoryLedger::default());
        log.unavailable.store(true, Ordering::SeqCst);
        let mut h = start_with(log, ClientProfile::Reader, clock());
        h.no_connection(Duration::from_secs(24 * 60 * 60)).await;
        assert!(h.attempts.lock().unwrap().is_empty(), "no connect at all");
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::BackingOff);
        assert_eq!(
            status.state_reason.as_deref(),
            Some("identify_log_unavailable")
        );
        let next = status.next_attempt_at.expect("a visible next attempt");
        assert!(
            next - h.clock.now() >= chrono::Duration::seconds(60),
            "backed off"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeats_start_jittered_answer_op1_at_once_and_a_zombie_is_resumed() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        let started = Instant::now();
        hello(&mut server, 1_000).await;
        ready(&mut server, "s1", json!({})).await;
        let Seen::Op(beat) = next(&mut server).await else {
            panic!()
        };
        assert_eq!(beat, json!({"op":1,"d":1}));
        assert_eq!(
            (Instant::now() - started).as_millis(),
            500,
            "interval × jitter"
        );
        send(&mut server, json!({"op":11})).await;
        send(&mut server, json!({"op":1})).await;
        let Seen::Op(answer) = next(&mut server).await else {
            panic!()
        };
        assert_eq!(answer["op"], 1);
        assert_eq!(
            (Instant::now() - started).as_millis(),
            500,
            "answered at once"
        );
        assert_eq!(next(&mut server).await, Seen::Close(Some(4000)));
        assert_eq!((Instant::now() - started).as_millis(), 1_500);
        let (url, mut server) = h.accept().await;
        assert!(url.starts_with(RESUME_URL));
        assert_eq!(hello(&mut server, 1_000).await["op"], 6);
        assert_eq!(h.log.times().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_gateway_freezes_the_as_of_and_ends_liveness() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 1_000).await;
        ready(&mut server, "s1", json!({})).await;
        let Seen::Op(beat) = next(&mut server).await else {
            panic!()
        };
        assert_eq!(beat["op"], 1);
        let status = h.monitor.status();
        let as_of = status.last_frame_at.expect("READY is a frame");
        assert!(as_of < h.clock.now(), "a beat sent is not a frame heard");
        assert!(status.live(h.clock.now()));
        assert!(!status.live(as_of + chrono::Duration::milliseconds(2 * 1_000 + 5_000 + 1)));
        assert_eq!(next(&mut server).await, Seen::Close(Some(4000)));
        let _resume = h.accept().await;
        let status = h.monitor.status();
        assert_eq!(status.last_frame_at, Some(as_of));
        assert!(!status.live(h.clock.now()));
    }

    #[tokio::test(start_paused = true)]
    async fn logs_carry_neither_the_token_nor_message_content() {
        const BODY: &str = "FAKE-BODY-must-not-be-logged";
        const NAME: &str = "FAKE-CHANNEL-NAME-must-not-be-logged";
        let captured = crate::test_log::Captured::default();
        let _default = captured.install(tracing::Level::TRACE);
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(
            &mut server,
            "s1",
            json!({"private_channels":[{"id":"300","type":3,"name":NAME,"recipient_ids":["8"]}]}),
        )
        .await;
        send(&mut server, json!({"op":0,"t":"MESSAGE_CREATE","s":2,"d":{"id":"9","channel_id":"300","author":{"id":"8"},"content":BODY}})).await;
        send(
            &mut server,
            json!({"op":0,"t":"MESSAGE_CREATE","s":3,"d":{"content":BODY}}),
        )
        .await;
        send(
            &mut server,
            json!({"op":0,"t":"CHANNEL_UPDATE","s":4,"d":{"id":"300","type":3,"name":NAME}}),
        )
        .await;
        send(
            &mut server,
            json!({"op":0,"t":"SOMETHING_NEW","s":5,"d":{"content":BODY}}),
        )
        .await;
        test_gateway::close(&mut server, 4000).await;
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        test_gateway::close(&mut server, 4004).await;
        settle().await;
        assert_eq!(h.monitor.status().malformed_events, 1);
        let logs = captured.text();
        for sent in [
            "gateway op sent op=2 kind=\"identify\"",
            "gateway op sent op=6 kind=\"resume\"",
        ] {
            assert!(captured.has_line_ending(sent), "{sent} missing: {logs}");
        }
        for secret in [TOKEN, BODY, NAME] {
            assert!(!logs.contains(secret), "{secret} leaked: {logs}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn every_frame_sent_and_every_op_received_is_logged_at_info() {
        let captured = crate::test_log::Captured::default();
        let _default = captured.install(tracing::Level::INFO);
        let mut h = start();
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 1_000).await["op"], 2);
        ready(&mut server, "s1", json!({})).await;
        assert_eq!(next(&mut server).await, Seen::Op(json!({"op":1,"d":1})));
        send(&mut server, json!({"op":11})).await;
        send(&mut server, json!({"op":1})).await;
        assert_eq!(next(&mut server).await, Seen::Op(json!({"op":1,"d":1})));
        send(&mut server, json!({"op":7,"d":null})).await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4000)));
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 1_000).await["op"], 6);
        send(&mut server, json!({"op":9,"d":false})).await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4000)));
        settle().await;
        let logs = captured.text();
        for line in [
            "gateway op received op=10 heartbeat_interval_ms=1000",
            "gateway op sent op=2 kind=\"identify\"",
            "gateway op sent op=1 kind=\"heartbeat\"",
            "gateway op received op=11",
            "gateway op received op=1",
            "gateway op received op=7",
            "gateway close sent close_code=4000",
            "gateway op sent op=6 kind=\"resume\"",
            "gateway op received op=9 resumable=false",
        ] {
            assert!(captured.has_line_ending(line), "{line} missing: {logs}");
        }
        assert!(
            !logs.contains("op=0"),
            "dispatches are not logged as ops: {logs}"
        );
        assert!(!logs.contains(TOKEN), "token leaked: {logs}");
    }

    /// The close lines of `captured`, without their prefix.
    fn close_lines(captured: &crate::test_log::Captured) -> Vec<String> {
        captured
            .text()
            .lines()
            .filter(|line| line.contains("gateway close"))
            .map(|line| line.split_once(": ").map_or(line, |(_, message)| message))
            .map(str::to_owned)
            .collect()
    }

    /// The 2026-12-12 17:38 sequence, scripted in full: READY, close 4003
    /// 162 ms later, then a RESUME that Discord answered with op 9
    /// `d:false`. The session stops at the 4003, so the RESUME is never
    /// reached: one IDENTIFY, which never counts as ready, and no reconnect.
    #[tokio::test(start_paused = true)]
    async fn the_17_38_incident_ends_with_one_identify_and_no_reconnect() {
        let captured = crate::test_log::Captured::default();
        let _default = captured.install(tracing::Level::INFO);
        let mut h = start();
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        ready(&mut server, "s1", json!({})).await;
        tokio::time::sleep(Duration::from_millis(162)).await;
        test_gateway::close(&mut server, 4003).await;
        assert_eq!(next(&mut server).await, Seen::Close(Some(4003)));
        assert_eq!(next(&mut server).await, Seen::End);
        settle().await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("closed_after_ready"));
        assert_eq!(status.next_attempt_at, None);
        assert_eq!(status.last_close.map(|close| close.code), Some(Some(4003)));
        // Next in the script: a RESUME, answered by op 9 `d:false`.
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
        let entries = h.log.entries();
        assert_eq!(entries.len(), 1, "exactly one IDENTIFY");
        assert!(!entries[0].ready, "no ACK came after READY");
        assert_eq!(
            close_lines(&captured),
            [
                "gateway closed the session close_code=4003 reason=",
                "gateway close echoed",
            ]
        );
        assert!(
            captured.has_line_ending(
                "gateway session stopped for the life of the process reason=closed_after_ready"
            ),
            "{}",
            captured.text()
        );
    }

    /// Past the first minute after READY, a 4003 is resumed as the web
    /// client does, and an op 9 `d:false` in answer leads to an IDENTIFY.
    /// The log tells the echo of Discord's 4003 from a close of our own.
    #[tokio::test(start_paused = true)]
    async fn a_4003_past_the_first_minute_resumes_and_an_invalid_session_reidentifies() {
        let captured = crate::test_log::Captured::default();
        let _default = captured.install(tracing::Level::INFO);
        let mut h = start();
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        ready(&mut server, "s1", json!({})).await;
        ack_beats_for(&mut server, CLOSED_AFTER_READY + Duration::from_secs(1)).await;
        test_gateway::close(&mut server, 4003).await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4003)));
        let (url, mut server) = h.accept().await;
        assert!(url.starts_with(RESUME_URL), "{url}");
        assert_eq!(
            hello(&mut server, 41_250).await,
            json!({"op":6,"d":{"token":TOKEN,"session_id":"s1","seq":1}})
        );
        send(&mut server, json!({"op":9,"d":false})).await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4000)));
        let (url, mut server) = h.accept().await;
        assert_eq!(url, ClientProfile::Reader.gateway_url());
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        let entries = h.log.entries();
        assert_eq!(entries.len(), 2);
        assert!(entries[0].ready, "its first ACK after READY marked it");
        assert_eq!(
            close_lines(&captured),
            [
                "gateway closed the session close_code=4003 reason=",
                "gateway close echoed",
                "gateway close sent close_code=4000",
            ]
        );
    }

    /// op 9 `d:false` within the first minute after READY stops the session,
    /// on the READY's own connection or in answer to a RESUME.
    #[tokio::test(start_paused = true)]
    async fn an_invalid_session_within_a_minute_of_ready_stops_the_session() {
        for resumed in [false, true] {
            let mut h = start();
            let (_, mut server) = h.accept().await;
            assert_eq!(hello(&mut server, 41_250).await["op"], 2);
            ready(&mut server, "s1", json!({})).await;
            if resumed {
                send(&mut server, json!({"op":7,"d":null})).await;
                assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4000)));
                server = h.accept().await.1;
                assert_eq!(hello(&mut server, 41_250).await["op"], 6);
            }
            send(&mut server, json!({"op":9,"d":false})).await;
            assert_eq!(
                next_non_beat(&mut server).await,
                Seen::Close(Some(4000)),
                "resumed {resumed}"
            );
            settle().await;
            let status = h.monitor.status();
            assert_eq!(
                status.state,
                SessionState::StoppedFatal,
                "resumed {resumed}"
            );
            assert_eq!(status.state_reason.as_deref(), Some("closed_after_ready"));
            h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
            assert_eq!(h.log.entries().len(), 1, "resumed {resumed}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_identify_counts_as_ready_only_after_its_first_ack() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        // An ACK before READY does not count.
        send(&mut server, json!({"op":11})).await;
        ready(&mut server, "s1", json!({})).await;
        settle().await;
        assert_eq!(h.state(), SessionState::Ready);
        assert!(!h.log.entries()[0].ready, "READY alone does not count");
        assert_eq!(next(&mut server).await, Seen::Op(json!({"op":1,"d":1})));
        send(&mut server, json!({"op":11})).await;
        settle().await;
        assert!(h.log.entries()[0].ready);
    }

    /// A session that lives on through a RESUME before its first ACK counts
    /// as ready at the first ACK after RESUMED, whether op 7 or a dropped
    /// socket ended the READY's connection.
    #[tokio::test(start_paused = true)]
    async fn an_identify_resumed_before_its_first_ack_counts_as_ready_at_the_resumed_ack() {
        for dropped in [false, true] {
            let mut h = start();
            let (_, mut server) = h.accept().await;
            assert_eq!(hello(&mut server, 41_250).await["op"], 2);
            ready(&mut server, "s1", json!({})).await;
            if dropped {
                drop(server);
            } else {
                send(&mut server, json!({"op":7,"d":null})).await;
                assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4000)));
            }
            let (_, mut server) = h.accept().await;
            assert_eq!(
                hello(&mut server, 41_250).await["op"],
                6,
                "dropped {dropped}"
            );
            // An ACK before RESUMED does not count: the RESUME may still fail.
            send(&mut server, json!({"op":11})).await;
            send(&mut server, json!({"op":0,"t":"RESUMED","s":2,"d":{}})).await;
            settle().await;
            assert_eq!(h.state(), SessionState::Ready, "dropped {dropped}");
            assert!(!h.log.entries()[0].ready, "dropped {dropped}");
            assert_eq!(next(&mut server).await, Seen::Op(json!({"op":1,"d":2})));
            send(&mut server, json!({"op":11})).await;
            settle().await;
            assert!(h.log.entries()[0].ready, "dropped {dropped}");
            assert_eq!(h.log.entries().len(), 1);
        }
    }

    /// Sessions that Discord ends after READY but before their first ACK
    /// count as IDENTIFYs without READY: after two, the session is capped.
    #[tokio::test(start_paused = true)]
    async fn sessions_ended_after_ready_before_their_first_ack_cap_after_two() {
        let mut h = start();
        for n in 0..2 {
            let (_, mut server) = h.accept().await;
            assert_eq!(hello(&mut server, 41_250).await["op"], 2, "attempt {n}");
            ready(&mut server, &format!("s{n}"), json!({})).await;
            // 4009 asks for a new IDENTIFY, and does not stop the session.
            test_gateway::close(&mut server, 4009).await;
            assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4009)));
        }
        settle().await;
        let times = h.log.times();
        assert_eq!(times.len(), 2);
        assert!(h.log.entries().iter().all(|entry| !entry.ready));
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::Capped);
        assert_eq!(
            status.state_reason.as_deref(),
            Some("identify_without_ready")
        );
        assert_eq!(
            status.next_attempt_at,
            Some(times[0] + chrono::Duration::hours(24) + chrono::Duration::seconds(1))
        );
        h.no_connection(Duration::from_secs(23 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_frame_that_is_not_a_valid_hello_is_logged_by_its_op() {
        for (first, line) in [
            (json!({"op":11}), "gateway op received op=11"),
            (
                json!({"op":9,"d":false}),
                "gateway op received op=9 resumable=false",
            ),
            (
                json!({"op":10,"d":{"heartbeat_interval":0}}),
                "gateway op received op=10",
            ),
        ] {
            let captured = crate::test_log::Captured::default();
            let _default = captured.install(tracing::Level::INFO);
            let mut h = start();
            let (_, mut server) = h.accept().await;
            send(&mut server, first.clone()).await;
            assert_eq!(next(&mut server).await, Seen::Close(Some(4000)), "{first}");
            settle().await;
            let logs = captured.text();
            assert!(captured.has_line_ending(line), "{first}: {logs}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn close_4004_latches_the_credential_and_stops() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        test_gateway::close(&mut server, 4004).await;
        settle().await;
        assert!(h.credential.rejection().is_some());
        assert!(
            h.log.rejected.load(Ordering::SeqCst),
            "recorded for later processes"
        );
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("credential_rejected"));
        assert_eq!(status.last_close.unwrap().code, Some(4004));
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    /// The ledger keeps the database's session lock: a session stopped for
    /// good keeps it until the process shuts the session down, so no other
    /// process (and no operator tool) takes over meanwhile.
    #[tokio::test(start_paused = true)]
    async fn a_session_stopped_for_good_keeps_its_ledger_until_shutdown() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        test_gateway::close(&mut server, 4004).await;
        settle().await;
        assert_eq!(h.state(), SessionState::StoppedFatal);
        assert!(
            Arc::strong_count(&h.log) > 1,
            "the handle still holds the ledger"
        );
        h.shutdown().await;
        settle().await;
        assert_eq!(Arc::strong_count(&h.log), 1, "released at shutdown");
    }

    #[tokio::test(start_paused = true)]
    async fn a_4004_after_a_rotation_and_a_resume_latches_the_rotated_token() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({"auth_token": ROTATED})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(h.credential.identify_token().unwrap().1.expose(), ROTATED);
        test_gateway::close(&mut server, 4000).await;
        let (_, mut server) = h.accept().await;
        let resume = hello(&mut server, 41_250).await;
        assert_eq!(
            (resume["op"].as_u64(), resume["d"]["token"].as_str()),
            (Some(6), Some(ROTATED))
        );
        test_gateway::close(&mut server, 4004).await;
        settle().await;
        assert!(h.credential.rejection().is_some());
        assert_eq!(h.state(), SessionState::StoppedFatal);
    }

    #[tokio::test(start_paused = true)]
    async fn a_rest_latch_closes_the_live_session() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 1_000).await;
        ready(&mut server, "s1", json!({})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        h.credential.reject(
            0,
            RejectionEvidence::Rest {
                route: "GET /users/@me".into(),
                http_status: 401,
                discord_code: None,
            },
        );
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(1000)));
        settle().await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("credential_rejected"));
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn closes_4010_to_4015_stop_without_latching() {
        for code in 4010..=4015 {
            let mut h = start();
            let (_, mut server) = h.accept().await;
            hello(&mut server, 41_250).await;
            ready(&mut server, "s1", json!({})).await;
            test_gateway::close(&mut server, code).await;
            settle().await;
            assert!(h.credential.rejection().is_none(), "{code}");
            let status = h.monitor.status();
            assert_eq!(status.state, SessionState::StoppedFatal, "{code}");
            assert_eq!(status.state_reason, Some(format!("close_{code}")));
            h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn session_ending_closes_reidentify_and_the_rest_resume() {
        for (code, op) in [(4007, 2), (4009, 2), (4008, 6), (4001, 6), (1001, 6)] {
            let mut h = start();
            let (_, mut server) = h.accept().await;
            hello(&mut server, 41_250).await;
            ready(&mut server, "s1", json!({})).await;
            test_gateway::close(&mut server, code).await;
            let closed_at = Instant::now();
            let (_, mut server) = h.accept().await;
            assert_eq!(hello(&mut server, 41_250).await["op"], op, "{code}");
            if code == 4008 {
                assert!(Instant::now() - closed_at >= RATE_LIMITED_DELAY);
            }
            if op == 2 {
                assert_eq!(h.log.times().len(), 2, "counted against the cap");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn op7_and_resumable_op9_resume() {
        for payload in [json!({"op":7,"d":null}), json!({"op":9,"d":true})] {
            let mut h = start();
            let (_, mut server) = h.accept().await;
            hello(&mut server, 41_250).await;
            ready(&mut server, "s1", json!({})).await;
            send(&mut server, payload.clone()).await;
            assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4000)));
            let closed_at = Instant::now();
            let (_, mut server) = h.accept().await;
            assert!(Instant::now() - closed_at >= MIN_DELAY, "{payload}");
            assert_eq!(hello(&mut server, 41_250).await["op"], 6, "{payload}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn resumes_without_acks_turn_into_an_identify_after_three_minutes() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        let ready_at = Instant::now();
        test_gateway::close(&mut server, 4000).await;
        loop {
            let (_, mut server) = h.accept().await;
            let op = hello(&mut server, 41_250).await;
            if Instant::now() - ready_at > RESUME_WINDOW {
                assert_eq!(op["op"], 2);
                break;
            }
            assert_eq!(op["op"], 6);
            test_gateway::close(&mut server, 4000).await;
        }
        assert_eq!(h.log.times().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_resume_url_off_discord_is_not_used_and_its_query_is_replaced() {
        for (given, used) in [
            ("wss://evil.example.com", None),
            ("ws://gateway.discord.gg", None),
            ("https://gateway.discord.gg", None),
            (
                "wss://gateway-x.discord.gg/?v=9&encoding=json&compress=zlib-stream",
                Some("wss://gateway-x.discord.gg/?v=9&encoding=json"),
            ),
        ] {
            let mut h = start();
            let (_, mut server) = h.accept().await;
            hello(&mut server, 41_250).await;
            ready(&mut server, "s1", json!({"resume_gateway_url": given})).await;
            test_gateway::close(&mut server, 4000).await;
            let (url, mut server) = h.accept().await;
            assert_eq!(
                url,
                used.unwrap_or(ClientProfile::Reader.gateway_url()),
                "{given}"
            );
            assert_eq!(hello(&mut server, 41_250).await["op"], 6);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn immediate_transport_failures_never_loop_tighter_than_a_second() {
        let mut h = start();
        h.refuse.store(20, Ordering::SeqCst);
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        let attempts = h.attempts.lock().unwrap().clone();
        assert_eq!(attempts.len(), 21);
        for pair in attempts.windows(2) {
            assert!(pair[1] - pair[0] >= MIN_DELAY);
        }
        assert!(attempts[20] - attempts[19] >= MAX_TRANSPORT_DELAY / 2);
        assert_eq!(h.log.times().len(), 1, "failed connects send no IDENTIFY");
    }

    #[tokio::test(start_paused = true)]
    async fn a_send_that_never_completes_is_a_transport_failure() {
        let mut h = start();
        h.buffer.store(64, Ordering::SeqCst);
        let (_, mut server) = h.accept().await;
        send(
            &mut server,
            json!({"op":10,"d":{"heartbeat_interval":41_250}}),
        )
        .await;
        tokio::time::sleep(SEND_TIMEOUT - Duration::from_secs(1)).await;
        assert_eq!(
            h.state(),
            SessionState::Connecting,
            "the IDENTIFY send is stuck"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::BackingOff);
        assert_eq!(status.state_reason.as_deref(), Some("transport"));
        drop(server);
    }

    #[tokio::test(start_paused = true)]
    async fn a_panic_in_the_fold_stops_the_session_for_good() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        send(
            &mut server,
            json!({"op":0,"t":"TEST_PANIC_IN_FOLD","s":2,"d":{}}),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("internal_error"));
        assert!(!status.live(h.clock.now()));
        assert!(h.monitor.read(|_| ()).is_none());
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    /// A required-action write that outlives its bound does not keep the
    /// session from stopping; it lands later.
    #[tokio::test(start_paused = true)]
    async fn a_slow_required_action_write_lands_after_the_stop() {
        let log = Arc::new(MemoryLedger::default());
        let (release, gate) = std::sync::mpsc::channel::<()>();
        *log.hold_gate.lock().unwrap() = Some(gate);
        let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, clock());
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(
            &mut server,
            "s1",
            json!({"required_action":"REQUIRE_VERIFIED_PHONE"}),
        )
        .await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(1000)));
        // Paused time does not advance by itself while a blocking task runs.
        for _ in 0..30 {
            tokio::time::advance(Duration::from_millis(100)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(h.monitor.status().state, SessionState::StoppedFatal);
        assert!(log.holds().is_empty(), "still being written");
        drop(release);
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.holds().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the write lands");
        assert_eq!(log.holds(), [Hold::RequiredAction]);
        assert_eq!(log.hold_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_required_action_in_ready_stops_the_session_and_is_recorded() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(
            &mut server,
            "s1",
            json!({"required_action":"REQUIRE_VERIFIED_PHONE"}),
        )
        .await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(1000)));
        settle().await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("required_action"));
        assert_eq!(status.required_action_present, Some(true));
        assert!(!status.live(h.clock.now()));
        assert_eq!(h.log.holds(), [Hold::RequiredAction]);
        assert!(
            h.log.entries()[0].ready,
            "READY arrived: the IDENTIFY does not count as one without READY"
        );
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_required_action_update_stops_the_session_and_is_recorded() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        settle().await;
        assert_eq!(h.monitor.status().required_action_present, Some(false));
        send(
            &mut server,
            json!({"op":0,"t":"USER_REQUIRED_ACTION_UPDATE","s":2,"d":{}}),
        )
        .await;
        settle().await;
        let status = h.monitor.status();
        assert_eq!(
            status.required_action_present,
            Some(false),
            "an update without the key says nothing"
        );
        assert_eq!(status.malformed_events, 1);
        send(
            &mut server,
            json!({"op":0,"t":"USER_REQUIRED_ACTION_UPDATE","s":3,"d":{"required_action":null}}),
        )
        .await;
        settle().await;
        assert_eq!(h.monitor.status().state, SessionState::Ready);
        assert!(h.log.holds().is_empty(), "no action, nothing recorded");
        send(
            &mut server,
            json!({"op":0,"t":"USER_REQUIRED_ACTION_UPDATE","s":4,
                "d":{"required_action":"REQUIRE_VERIFIED_PHONE"}}),
        )
        .await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(1000)));
        settle().await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("required_action"));
        assert_eq!(status.required_action_present, Some(true));
        assert_eq!(status.events.get("USER_REQUIRED_ACTION_UPDATE"), Some(&3));
        assert_eq!(h.log.holds(), [Hold::RequiredAction]);
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_wire_carries_only_the_profiles_opcodes() {
        for profile in [
            ClientProfile::Reader,
            crate::gateway_protocol::tests::browser_profile(),
        ] {
            // The persistent session heartbeats with op 1 under every profile.
            let allowed = [1, 2, 6];
            let profiles = crate::gateway_protocol::tests::allowed_opcodes(&profile);
            assert!(allowed.iter().all(|op| profiles.contains(op)));
            let mut h = start_with(Arc::default(), profile, clock());
            let mut ops = Vec::new();
            // IDENTIFY, beats, op 1, a zombie, RESUME, beats, op 9 false,
            // re-IDENTIFY.
            let (_, mut server) = h.accept().await;
            ops.push(hello(&mut server, 1_000).await["op"].as_u64().unwrap());
            ready(&mut server, "s1", json!({})).await;
            send(&mut server, json!({"op":1})).await;
            while let Seen::Op(op) = next(&mut server).await {
                ops.push(op["op"].as_u64().unwrap());
            }
            let (_, mut server) = h.accept().await;
            ops.push(hello(&mut server, 41_250).await["op"].as_u64().unwrap());
            // Past the first minute after READY, op 9 `d:false` re-IDENTIFIES.
            ops.extend(ack_beats_for(&mut server, CLOSED_AFTER_READY).await);
            send(&mut server, json!({"op":9,"d":false})).await;
            let _ = next_non_beat(&mut server).await;
            let (_, mut server) = h.accept().await;
            ops.push(hello(&mut server, 41_250).await["op"].as_u64().unwrap());
            for op in &allowed {
                assert!(ops.contains(op), "{ops:?}");
            }
            assert!(ops.iter().all(|op| allowed.contains(op)), "{ops:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_dispatch_flood_does_not_delay_heartbeats() {
        let mut h = start();
        let (_, server) = h.accept().await;
        let (mut sink, mut stream) = server.split();
        sink.send(Frame::Text(
            json!({"op":10,"d":{"heartbeat_interval":1_000}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let _identify = stream.next().await;
        let started = Instant::now();
        let (acks, mut ack_requests) = mpsc::unbounded_channel::<()>();
        let flood = tokio::spawn(async move {
            let ready = json!({"op":0,"t":"READY","s":1,"d":{"user":{"id":"7"},"session_id":"s","read_state":{"partial":false,"entries":[]},"guilds":[],"private_channels":[]}});
            sink.send(Frame::Text(ready.to_string().into()))
                .await
                .unwrap();
            for seq in 2..40_000u64 {
                while ack_requests.try_recv().is_ok() {
                    sink.send(Frame::Text(json!({"op":11}).to_string().into()))
                        .await
                        .unwrap();
                }
                let message = json!({"op":0,"t":"MESSAGE_CREATE","s":seq,"d":{"id":"9","channel_id":"8","author":{"id":"2"}}});
                if sink
                    .send(Frame::Text(message.to_string().into()))
                    .await
                    .is_err()
                {
                    return;
                }
                if seq % 200 == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        });
        let mut beats = Vec::new();
        while beats.len() < 3 {
            match stream.next().await {
                Some(Ok(Frame::Text(text))) => {
                    if serde_json::from_str::<Value>(&text).unwrap()["op"] == 1 {
                        beats.push((Instant::now() - started).as_millis());
                        let _ = acks.send(());
                    }
                }
                Some(Ok(_)) => {}
                _ => panic!("the session closed during the flood"),
            }
        }
        flood.abort();
        assert_eq!(beats, [500, 1_500, 2_500]);
        assert!(h.monitor.status().events["MESSAGE_CREATE"] > 1_000);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_closes_with_1000_and_never_reconnects() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let reader = tokio::spawn(async move { next_non_beat(&mut server).await });
        h.shutdown().await;
        assert_eq!(reader.await.unwrap(), Seen::Close(Some(1000)));
        assert_eq!(h.state(), SessionState::Stopped);
        assert!(h.gateway.recv().await.is_none(), "the runner is gone");
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_while_backing_off_stops_at_once() {
        let mut h = start();
        h.refuse.store(100, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(h.state(), SessionState::BackingOff);
        h.shutdown().await;
        assert_eq!(h.state(), SessionState::Stopped);
        assert!(h.gateway.recv().await.is_none(), "the runner is gone");
    }

    #[tokio::test(start_paused = true)]
    async fn restored_changes_are_kept_with_later_ones() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        let taken = h.monitor.next_changes().await;
        assert!(taken.replaced);
        send(&mut server, json!({"op":0,"t":"PASSIVE_UPDATE_V2","s":2,"d":{"updated_channels":[{"id":"5","last_message_id":"9"}]}})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        h.monitor.restore(taken);
        let merged = h.monitor.take_changes();
        assert!(merged.replaced);
        assert_eq!(merged.activity.get("5").map(String::as_str), Some("9"));
    }

    #[test]
    fn identifies_without_ready_defer_until_the_older_leaves_the_window() {
        let t0: DateTime<Utc> = BASE.parse().unwrap();
        let day = chrono::Duration::hours(24);
        let unready = |minutes: i64| LoggedIdentify {
            at: t0 + chrono::Duration::minutes(minutes),
            ready: false,
            stable: false,
            waived: false,
        };
        let now = t0 + chrono::Duration::hours(1);
        assert_eq!(
            identify_deferral(&[unready(0)], now, day, 6, 0.0),
            None,
            "one failure is spacing only"
        );
        let deferral = identify_deferral(&[unready(0), unready(1)], now, day, 6, 0.0).unwrap();
        assert_eq!(deferral.state, SessionState::Capped);
        assert_eq!(deferral.reason, "identify_without_ready");
        assert_eq!(deferral.until, t0 + day + chrono::Duration::seconds(1));
        let mut answered = unready(1);
        answered.ready = true;
        assert_eq!(
            identify_deferral(&[unready(0), answered], now, day, 6, 0.0),
            None,
            "a READY in between resets it"
        );
    }

    /// An operator waived two IDENTIFYs without READY: they no longer defer
    /// the next one by that rule, but they were sent, so the daily cap and
    /// the spacing still count them.
    #[test]
    fn waived_identifies_skip_the_without_ready_rule_but_count_for_cap_and_spacing() {
        let t0: DateTime<Utc> = BASE.parse().unwrap();
        let day = chrono::Duration::hours(24);
        let entry = |minutes: i64, waived: bool| LoggedIdentify {
            at: t0 + chrono::Duration::minutes(minutes),
            ready: false,
            stable: false,
            waived,
        };
        let later = t0 + chrono::Duration::hours(1);
        assert_eq!(
            identify_deferral(&[entry(0, true), entry(1, true)], later, day, 6, 0.0),
            None
        );
        assert_eq!(
            identify_deferral(
                &[entry(0, true), entry(1, true), entry(2, false)],
                later,
                day,
                6,
                0.0
            ),
            None,
            "one new failure after the waived ones is spacing only"
        );
        let again = identify_deferral(
            &[
                entry(0, true),
                entry(1, true),
                entry(2, false),
                entry(3, false),
            ],
            later,
            day,
            6,
            0.0,
        )
        .unwrap();
        assert_eq!(again.reason, "identify_without_ready");
        assert_eq!(
            again.until,
            t0 + chrono::Duration::minutes(2) + day + chrono::Duration::seconds(1)
        );

        let soon = t0 + chrono::Duration::minutes(2);
        let spaced =
            identify_deferral(&[entry(0, true), entry(1, true)], soon, day, 6, 0.0).unwrap();
        assert_eq!(spaced.reason, "identify_spacing");
        assert_eq!(
            spaced.until,
            t0 + chrono::Duration::minutes(1) + chrono::Duration::seconds(120)
        );

        let mut six: Vec<_> = (0..6).map(|minutes| entry(minutes, minutes < 2)).collect();
        for answered in &mut six[2..] {
            answered.ready = true;
        }
        let capped = identify_deferral(&six, later, day, 6, 0.0).unwrap();
        assert_eq!(capped.reason, "identify_cap_reached");
        assert_eq!(capped.until, t0 + day + chrono::Duration::seconds(1));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unparsable_first_ready_stops_and_keeps_a_present_action() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        send(
            &mut server,
            json!({"op":0,"t":"READY","s":1,"d":{"user":{"id":"7"},"session_id":"s1",
                "required_action":"REQUIRE_VERIFIED_PHONE"}}),
        )
        .await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(1000)));
        settle().await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("ready_unparsable"));
        assert_eq!(status.required_action_present, Some(true));
        assert_eq!(
            status.last_frame_at, None,
            "an unparsable READY is no frame"
        );
        assert!(h.monitor.read(|_| ()).is_none());
        assert_eq!(h.log.holds(), [Hold::RequiredAction]);
        assert!(!h.log.entries()[0].ready, "logged without READY");
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_unparsable_ready_after_a_good_one_clears_the_state() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        settle().await;
        let as_of = h.monitor.status().last_frame_at.unwrap();
        assert!(h.monitor.read(|_| ()).is_some());
        assert_eq!(h.monitor.status().required_action_present, Some(false));
        // 4009 asks for a new IDENTIFY without stopping the session.
        test_gateway::close(&mut server, 4009).await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4009)));
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        send(
            &mut server,
            json!({"op":0,"t":"READY","s":1,"d":{"user":{"id":"7"},"session_id":"s2",
                "read_state":{"entries":"not a list"}}}),
        )
        .await;
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(1000)));
        settle().await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("ready_unparsable"));
        assert_eq!(status.required_action_present, None, "unknown, not false");
        assert_eq!(status.last_frame_at, Some(as_of));
        assert!(
            h.monitor.read(|_| ()).is_none(),
            "the previous session's state is not served"
        );
        assert!(!status.live(h.clock.now()));
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_duplicated_read_state_does_not_fail_ready() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(
            &mut server,
            "s1",
            json!({"read_state":{"partial":false,"entries":[
                {"id":"300","mention_count":1},{"id":"300","mention_count":2},{"id":"301","mention_count":0}
            ]}}),
        )
        .await;
        settle().await;
        assert_eq!(h.state(), SessionState::Ready);
        let ids = h.monitor.read(|state| {
            state
                .read_states()
                .map(|facts| facts.stated.channel_id.clone())
                .collect::<Vec<_>>()
        });
        assert_eq!(ids.unwrap(), ["301"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_4004_on_the_socket_whose_ready_rotated_the_token_latches_it() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({"auth_token": ROTATED})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(h.credential.identify_token().unwrap().1.expose(), ROTATED);
        test_gateway::close(&mut server, 4004).await;
        settle().await;
        assert!(
            h.credential.rejection().is_some(),
            "the rotated token is latched"
        );
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("credential_rejected"));
        assert!(h.log.rejected.load(Ordering::SeqCst));
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn identifies_without_ready_stop_after_two_until_the_next_day() {
        let mut h = start();
        let (_, server) = h.accept().await;
        let mut server = server;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        drop(server);
        h.max_message.store(4_096, Ordering::SeqCst);
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
        let users: Vec<Value> = (0..200)
            .map(|n| json!({"id": (1_000 + n).to_string(), "username": "padding-user"}))
            .collect();
        ready(&mut server, "big", json!({ "users": users })).await;
        settle().await;
        let entries = h.log.entries();
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|entry| !entry.ready));
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::Capped);
        assert_eq!(
            status.state_reason.as_deref(),
            Some("identify_without_ready")
        );
        assert_eq!(
            status.next_attempt_at,
            Some(entries[0].at + chrono::Duration::hours(24) + chrono::Duration::seconds(1))
        );
        h.no_connection(Duration::from_secs(23 * 60 * 60)).await;
        let (_, mut server) = h.accept().await;
        assert!(h.clock.now() >= entries[0].at + chrono::Duration::hours(24));
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_latch_between_connect_and_identify_sends_no_identify_and_releases_it() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        h.credential.reject(
            0,
            RejectionEvidence::Rest {
                route: "GET /users/@me".into(),
                http_status: 401,
                discord_code: None,
            },
        );
        send(
            &mut server,
            json!({"op":10,"d":{"heartbeat_interval":41_250}}),
        )
        .await;
        assert_eq!(next(&mut server).await, Seen::Close(Some(1000)));
        settle().await;
        assert!(h.log.entries().is_empty(), "released: never sent");
        assert_eq!(h.log.released.load(Ordering::SeqCst), 1);
        assert!(h.log.rejected.load(Ordering::SeqCst));
        assert_eq!(h.state(), SessionState::StoppedFatal);
        h.no_connection(Duration::from_secs(48 * 60 * 60)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_or_invalid_hello_sends_nothing_and_logs_nothing() {
        for hello_frame in [
            Some(json!({"op":11})),
            Some(json!({"op":10,"d":{"heartbeat_interval":0}})),
            Some(json!({"op":10,"d":{"heartbeat_interval":999}})),
            Some(json!({"op":10,"d":{"heartbeat_interval":600_001}})),
            Some(json!({"op":10,"d":{}})),
            None,
        ] {
            let mut h = start();
            let (_, mut server) = h.accept().await;
            match &hello_frame {
                Some(frame) => send(&mut server, frame.clone()).await,
                None => tokio::time::sleep(HELLO_TIMEOUT).await,
            }
            assert_eq!(
                next(&mut server).await,
                Seen::Close(Some(4000)),
                "{hello_frame:?}"
            );
            settle().await;
            assert!(h.log.entries().is_empty(), "{hello_frame:?}");
            assert_eq!(h.state(), SessionState::BackingOff, "{hello_frame:?}");
            let (_, mut server) = h.accept().await;
            assert_eq!(hello(&mut server, 41_250).await["op"], 2, "{hello_frame:?}");
        }
    }

    /// Run `test` on a paused-time runtime of its own thread: it fails,
    /// rather than hangs, past `limit` of real time.
    fn within_real_time<F, Fut>(limit: Duration, test: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()>,
    {
        let (done, finished) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(test());
            let _ = done.send(());
        });
        match finished.recv_timeout(limit) {
            Ok(()) => thread.join().unwrap(),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("still running after {limit:?} of real time")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(thread.join().unwrap_err())
            }
        }
    }

    #[test]
    fn shutdown_while_the_ledger_is_blocked_stops_the_runner_at_once() {
        within_real_time(Duration::from_secs(30), || async {
            let log = Arc::new(MemoryLedger::default());
            let (release, gate) = std::sync::mpsc::channel::<()>();
            *log.gate.lock().unwrap() = Some(gate);
            let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, clock());
            // Paused time does not advance while a blocking task runs: yield.
            while !log.entered.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
            let started = Instant::now();
            h.shutdown().await;
            assert!(Instant::now() - started < SHUTDOWN_GRACE);
            assert_eq!(h.state(), SessionState::Stopped);
            assert!(h.gateway.recv().await.is_none(), "the runner is gone");
            assert!(h.attempts.lock().unwrap().is_empty());
            drop(release);
            tokio::time::timeout(Duration::from_secs(5), async {
                while log.released.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the admission that landed after shutdown is released");
            assert!(log.entries().is_empty(), "no IDENTIFY was sent");
        });
    }

    /// A bounded ledger call tells a failure from a call still running.
    #[tokio::test]
    async fn a_ledger_call_without_an_answer_is_failed_or_slow() {
        let ledger: Arc<dyn SessionLedger> = Arc::new(MemoryLedger::default());
        let ample = Duration::from_secs(10);
        assert_eq!(with_ledger(&ledger, ample, |_| Ok(1)).await, Ok(1));
        assert_eq!(
            with_ledger(&ledger, ample, |_| Err::<(), _>(LedgerError)).await,
            Err(Unanswered::Failed)
        );
        let slow = with_ledger(&ledger, Duration::from_millis(20), |_| {
            std::thread::sleep(Duration::from_millis(300));
            Ok(())
        });
        assert_eq!(slow.await, Err(Unanswered::Slow));
    }

    /// The last resort of shutdown: a runner stuck where it does not watch
    /// for the stop is aborted once the grace period is over.
    #[test]
    fn shutdown_aborts_a_runner_stuck_outside_a_select() {
        within_real_time(Duration::from_secs(30), || async {
            struct Dropped(Arc<AtomicBool>);
            impl Drop for Dropped {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let dropped = Arc::new(AtomicBool::new(false));
            let guard = Dropped(Arc::clone(&dropped));
            let shared = Arc::new(Shared::new(clock(), &SessionConfig::default(), 1));
            let (shutdown, _stop) = watch::channel(false);
            let handle = supervise(
                async move {
                    let _guard = guard;
                    std::future::pending::<()>().await;
                },
                shared,
                shutdown,
                Arc::new(MemoryLedger::default()),
            );
            let monitor = handle.monitor();
            let started = Instant::now();
            handle.shutdown().await;
            assert!(dropped.load(Ordering::SeqCst), "the runner was aborted");
            assert!(Instant::now() - started <= SHUTDOWN_GRACE + CLEANUP_TIMEOUT);
            assert_eq!(monitor.status().state, SessionState::Stopped);
        });
    }

    /// An admission the session gave up on can still land in the ledger. Its
    /// IDENTIFY was never sent: the session releases it before admitting
    /// another, so late entries never defer the session.
    #[tokio::test(start_paused = true)]
    async fn an_admission_that_lands_after_its_timeout_is_released() {
        for held in [
            LEDGER_TIMEOUT + Duration::from_millis(300),
            Duration::from_secs(55),
        ] {
            let log = Arc::new(MemoryLedger::default());
            let (release, gate) = std::sync::mpsc::channel::<()>();
            *log.gate.lock().unwrap() = Some(gate);
            let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, clock());
            while !log.entered.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
            // Paused time does not advance by itself while a blocking task
            // runs: step it.
            let step = Duration::from_millis(100);
            let mut waited = Duration::ZERO;
            while waited < held {
                tokio::time::advance(step).await;
                tokio::task::yield_now().await;
                waited += step;
                assert_ne!(
                    h.monitor.status().state_reason.as_deref(),
                    Some("identify_without_ready"),
                    "{held:?}"
                );
            }
            assert!(h.attempts.lock().unwrap().is_empty(), "{held:?}");
            drop(release);
            let (_, mut server) = h.accept().await;
            assert_eq!(hello(&mut server, 41_250).await["op"], 2, "{held:?}");
            assert_eq!(
                log.entries().len(),
                1,
                "only the IDENTIFY sent is logged ({held:?})"
            );
            assert!(log.released.load(Ordering::SeqCst) >= 1, "{held:?}");
            h.shutdown().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_non_json_frame_closes_4000_and_resumes_and_binary_frames_are_ignored() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        server
            .send(Frame::Binary(vec![1, 2, 3].into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(h.state(), SessionState::Ready, "binary is ignored");
        server
            .send(Frame::Text("not json".to_owned().into()))
            .await
            .unwrap();
        assert_eq!(next_non_beat(&mut server).await, Seen::Close(Some(4000)));
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 6);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_holding_a_snapshot_never_delays_the_session() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        let started = Instant::now();
        hello(&mut server, 1_000).await;
        ready(&mut server, "s1", json!({})).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let (holding, held) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let monitor = h.monitor.clone();
        let reader = std::thread::spawn(move || {
            monitor.read(|_| {
                holding.send(()).unwrap();
                let _ = gate.recv();
            })
        });
        held.recv().unwrap();
        send(&mut server, json!({"op":0,"t":"MESSAGE_CREATE","s":2,"d":{"id":"9","channel_id":"8","author":{"id":"2"}}})).await;
        let Seen::Op(beat) = next(&mut server).await else {
            panic!()
        };
        assert_eq!(beat["op"], 1);
        assert_eq!((Instant::now() - started).as_millis(), 500, "on time");
        assert_eq!(h.monitor.status().events.get("MESSAGE_CREATE"), Some(&1));
        release.send(()).unwrap();
        reader.join().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn guild_create_keeps_the_accounts_member_entry_past_sixteen() {
        let mut h = start();
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        let mut members: Vec<Value> = (100..140)
            .map(|id| json!({"user":{"id":id.to_string()},"roles":[]}))
            .collect();
        members.push(json!({"user":{"id":"7"},"roles":["555"]}));
        send(
            &mut server,
            json!({"op":0,"t":"GUILD_CREATE","s":2,"d":{"id":"44","channels":[],"members":members}}),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let roles = h.monitor.read(|state| {
            state
                .guild("44")
                .and_then(|guild| guild.own_member.clone())
                .map(|member| member.roles)
        });
        assert_eq!(roles.flatten().unwrap(), ["555"]);
    }

    #[tokio::test(start_paused = true)]
    async fn holds_on_record_keep_identify_off_until_cleared() {
        let log = Arc::new(MemoryLedger::default());
        log.rejected.store(true, Ordering::SeqCst);
        let mut h = start_with(Arc::clone(&log), ClientProfile::Reader, clock());
        h.no_connection(Duration::from_secs(60 * 60)).await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::Held);
        assert_eq!(
            status.state_reason.as_deref(),
            Some("credential_rejected_on_record")
        );
        log.rejected.store(false, Ordering::SeqCst);
        log.locked.store(true, Ordering::SeqCst);
        h.no_connection(Duration::from_secs(15 * 60)).await;
        assert_eq!(
            h.monitor.status().state_reason.as_deref(),
            Some("session_lock_held")
        );
        log.locked.store(false, Ordering::SeqCst);
        let (_, mut server) = h.accept().await;
        assert_eq!(hello(&mut server, 41_250).await["op"], 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_latch_while_capped_stops_within_a_minute() {
        let log = Arc::new(MemoryLedger::default());
        let base: DateTime<Utc> = BASE.parse().unwrap();
        for hours in 1..=6 {
            log.entries
                .lock()
                .unwrap()
                .push(logged(base - chrono::Duration::hours(hours), true));
        }
        let h = start_with(Arc::clone(&log), ClientProfile::Reader, clock());
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(h.state(), SessionState::Capped);
        h.credential.reject(
            0,
            RejectionEvidence::Rest {
                route: "GET /users/@me".into(),
                http_status: 401,
                discord_code: None,
            },
        );
        tokio::time::sleep(LATCH_CHECK + Duration::from_secs(1)).await;
        let status = h.monitor.status();
        assert_eq!(status.state, SessionState::StoppedFatal);
        assert_eq!(status.state_reason.as_deref(), Some("credential_rejected"));
        assert!(log.rejected.load(Ordering::SeqCst));
    }

    #[tokio::test(start_paused = true)]
    async fn the_spacing_jitter_is_drawn_once_per_identify() {
        let log = Arc::new(MemoryLedger::default());
        let base: DateTime<Utc> = BASE.parse().unwrap();
        log.entries.lock().unwrap().push(LoggedIdentify {
            at: base,
            ready: true,
            stable: false,
            waived: false,
        });
        let started = Instant::now();
        let mut h = start_jittered(
            log,
            ClientProfile::Reader,
            clock(),
            Box::new(Sequence(Mutex::new(vec![0.0, 1.0]))),
        );
        let _ = h.accept().await;
        assert_eq!(
            Instant::now() - started,
            Duration::from_secs(30),
            "spacing × (1 + 0/2), not redrawn on waking"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_identify_count_follows_the_window() {
        let log = Arc::new(MemoryLedger::default());
        let base: DateTime<Utc> = BASE.parse().unwrap();
        log.entries
            .lock()
            .unwrap()
            .push(logged(base - chrono::Duration::hours(23), true));
        let mut h = start_with(log, ClientProfile::Reader, clock());
        let (_, mut server) = h.accept().await;
        hello(&mut server, 41_250).await;
        ready(&mut server, "s1", json!({})).await;
        let acks = ack_beats(server);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(h.monitor.status().identifies_last_24h, 2);
        tokio::time::sleep(Duration::from_secs(60 * 60 + 1)).await;
        assert_eq!(h.monitor.status().identifies_last_24h, 1);
        acks.abort();
    }
}
