//! Read-only Discord HTTP client.
//!
//! Security invariants enforced here:
//! - only the `GET` method is ever sent ([`ensure_read_only`] is checked at
//!   the lowest layer, on every request, regardless of caller),
//! - URLs are built exclusively from [`DiscordRequest`] (no arbitrary URL
//!   function is exposed),
//! - the credential is wrapped in [`Token`], which redacts itself in `Debug`,
//!   `Display` and serialization, and is never placed in logs or errors,
//! - once Discord rejects the credential (HTTP `401`, Gateway close `4004`),
//!   no new request starts with it ([`crate::credential`]).

use std::{fmt, sync::Arc, time::Duration};

use serde_json::Value;
use tokio::time::Instant;
use tracing::{debug, info, instrument, warn};

use crate::{
    account_observation::{
        AccountObservation, AccountObserver, GatewayCredential, ObservationError,
    },
    client_profile::ClientProfile,
    credential::{Credential, CredentialRejection, CredentialStatus, RejectionEvidence, Verdict},
    endpoints::{DiscordRequest, API_BASE, READ_ONLY_METHOD},
    error::{parse_discord_error_body, ApiError, ClientMetrics},
    rate_limit::{
        RateLimitError, RateLimiter, RequestPriority, WaitBudget, DEFAULT_MAX_CONCURRENT_REQUESTS,
    },
    request_budget::{Admission, RequestBudget},
    transport::{
        build_rest_transport, secs_to_duration, HttpTransportConfig, HttpTransportError,
        HttpTransportKind, RateLimitHeaders, RestTransport, SensitiveAuthorization,
        TransportRequest,
    },
};

/// The answer an identical request in flight shares with its followers.
type SharedAnswer = Option<Result<Value, DiscordError>>;

/// Maximum number of attempts for one logical request (rate limit retries).
const MAX_ATTEMPTS: u32 = 3;

/// Retry wait assumed when a `429` carries no usable `retry_after`.
const DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(1);

/// Pre-waits longer than this are logged at `info`.
const NOTABLE_PRE_WAIT: Duration = Duration::from_secs(5);

/// Upper bound on reading a `429` or `401` body for its JSON fields.
const MAX_ERROR_BODY: usize = 4096;
/// Upper bound on decoded bytes collected for other non-2xx error bodies.
const MAX_API_ERROR_BODY: usize = 64 * 1024;
const ERROR_BODY_TIMEOUT: Duration = Duration::from_secs(2);

/// Rate-limit wait budget and overall deadline of one logical request.
struct RequestPolicy {
    max_wait: Duration,
    deadline: Duration,
}

impl RequestPolicy {
    fn for_priority(priority: RequestPriority) -> Self {
        match priority {
            RequestPriority::Interactive => Self {
                max_wait: Duration::from_secs(10),
                deadline: Duration::from_secs(25),
            },
            RequestPriority::Background => Self {
                max_wait: Duration::from_secs(60),
                deadline: Duration::from_secs(90),
            },
        }
    }
}

/// Discord user token. Never rendered anywhere.
#[derive(Clone)]
pub struct Token(String);

impl Token {
    /// Build a token from raw input, trimming surrounding whitespace and
    /// rejecting empty values or values with control characters (which could
    /// otherwise smuggle header content into logs or requests).
    pub fn new(raw: impl Into<String>) -> Result<Self, DiscordError> {
        let raw = raw.into();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DiscordError::EmptyToken);
        }
        if trimmed.chars().any(|c| c.is_control()) {
            return Err(DiscordError::MalformedToken);
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token([REDACTED])")
    }
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl serde::Serialize for Token {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str("[REDACTED]")
    }
}

/// Errors from the Discord client. None of these ever carry the credential.
#[derive(Debug, Clone, thiserror::Error)]
pub enum DiscordError {
    #[error("write HTTP method {0} is forbidden: this client is read-only")]
    WriteMethodForbidden(String),
    #[error("invalid discord identifier: {0:?}")]
    InvalidIdentifier(String),
    #[error("message page of {0} exceeds the {max} messages this client reads at once", max = crate::endpoints::MAX_MESSAGES_PER_PAGE)]
    MessagePageTooLarge(u8),
    #[error("discord credential is empty")]
    EmptyToken,
    #[error("discord credential is malformed")]
    MalformedToken,
    #[error("the browser client profile requires a user token")]
    ProfileRequiresUserToken,
    #[error("invalid HTTP transport configuration: {0}")]
    TransportConfig(#[from] HttpTransportError),
    #[error("discord api error: status {status}")]
    Api { status: u16, body: String },
    /// Discord rejected the credential. `http_status` and `discord_code` are
    /// what this request itself received; both are `None` when the request
    /// was never sent because an earlier rejection made it terminal.
    #[error("discord rejected the credential; replace the token and restart")]
    CredentialRejected {
        rejection: Box<CredentialRejection>,
        http_status: Option<u16>,
        discord_code: Option<i64>,
    },
    /// The final attempt was answered `401` for a token that a Gateway
    /// READY had already replaced. The current token was not judged, so
    /// retrying the request may succeed.
    #[error("discord refused a token that had already been replaced; retry the request")]
    CredentialSuperseded { discord_code: Option<i64> },
    #[error("discord api rate limited; retry after {retry_after:?}")]
    RateLimited { retry_after: Duration },
    /// The client's request budget refused the request; nothing was sent.
    #[error("request not sent: the bridge's request budget is spent; retry after {retry_after:?}")]
    BridgeRateLimited { retry_after: Duration },
    #[error("discord request exceeded its {0:?} deadline")]
    DeadlineExceeded(Duration),
    #[error("rate limit error: {0}")]
    RateLimit(#[from] RateLimitError),
    #[error("http transport error: {0}")]
    Transport(String),
    #[error("unexpected response shape: {0}")]
    InvalidResponse(String),
}

/// Reject any method other than GET.
///
/// This is the lowest-layer write guard: even if an upper layer is buggy and
/// somehow asks for `POST`, `PUT`, `PATCH` or `DELETE`, the request is
/// refused before anything is sent on the wire.
pub fn ensure_read_only(method: &str) -> Result<(), DiscordError> {
    match method {
        m if m.eq_ignore_ascii_case(READ_ONLY_METHOD) => Ok(()),
        other => Err(DiscordError::WriteMethodForbidden(other.to_uppercase())),
    }
}

/// Which credential scheme to use in the `Authorization` header.
///
/// User (self) accounts send the raw token; bot accounts use the `Bot ` prefix.
/// The default is [`TokenKind::User`] because this project reads with a user
/// account.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TokenKind {
    #[default]
    User,
    Bot,
}

/// Which origin class a [`DiscordClientConfig`] permits at construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BaseOriginPolicy {
    /// Production: strictly `https://discord.com` (default port 443).
    ProductionOnly,
    /// Loopback tests: strictly numeric loopback (`127.0.0.1` / `[::1]`) on
    /// `http` or `https`; explicitly rejects `https://discord.com`.
    LoopbackOnly,
    /// Legacy `DiscordClient::with_options` compatibility (`Rustls` only):
    /// `https://discord.com` or numeric loopback (`127.0.0.1` / `[::1]`).
    ProductionOrLoopback,
}

/// Unified configuration for building a [`DiscordClient`].
///
/// Enforces compatibility between `token_kind`, `profile`, `transport`, and
/// origin constraints together in one constructor so a configured transport
/// can never be silently replaced, re-seeded, or pointed at an unintended host.
/// Intentionally non-`Clone` because `transport` may carry a one-time startup
/// [`CookieSeed`](crate::CookieSeed).
pub struct DiscordClientConfig {
    pub token_kind: TokenKind,
    base: String,
    origin_policy: BaseOriginPolicy,
    pub max_concurrent_requests: usize,
    pub profile: ClientProfile,
    pub transport: HttpTransportConfig,
}

impl fmt::Debug for DiscordClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiscordClientConfig")
            .field("token_kind", &self.token_kind)
            .field("base", &sanitized_base_for_debug(&self.base))
            .field("origin_policy", &self.origin_policy)
            .field("max_concurrent_requests", &self.max_concurrent_requests)
            .field("profile", &self.profile.name())
            .field("transport", &self.transport)
            .finish()
    }
}

impl DiscordClientConfig {
    /// Production configuration locked strictly to the official
    /// `https://discord.com` REST origin (`API_BASE`).
    pub fn new(token_kind: TokenKind, max_concurrent_requests: usize) -> Self {
        Self {
            token_kind,
            base: API_BASE.to_string(),
            origin_policy: BaseOriginPolicy::ProductionOnly,
            max_concurrent_requests,
            profile: ClientProfile::default(),
            transport: HttpTransportConfig::default(),
        }
    }

    /// Loopback test configuration allowing **only** numeric loopback origins
    /// (`127.0.0.1` / `[::1]`) with no userinfo, query, or fragment. Explicitly
    /// rejects `https://discord.com` and every external host.
    #[doc(hidden)]
    pub fn for_loopback_test(
        token_kind: TokenKind,
        base: String,
        max_concurrent_requests: usize,
    ) -> Self {
        Self {
            token_kind,
            base,
            origin_policy: BaseOriginPolicy::LoopbackOnly,
            max_concurrent_requests,
            profile: ClientProfile::default(),
            transport: HttpTransportConfig::default(),
        }
    }

    pub fn with_profile(mut self, profile: ClientProfile) -> Self {
        self.profile = profile;
        self
    }

    pub fn with_transport(mut self, transport: HttpTransportConfig) -> Self {
        self.transport = transport;
        self
    }
}

/// Read-only Discord client.
pub struct DiscordClient {
    transport: Arc<dyn RestTransport>,
    credential: Arc<Credential>,
    base: String,
    rate: RateLimiter,
    metrics: ClientMetrics,
    profile: ClientProfile,
    /// Set once the persistent Gateway session started: a client runs one.
    gateway_session_started: std::sync::atomic::AtomicBool,
    /// Where a rejection that REST meets is recorded, if anywhere.
    holds: Option<Arc<dyn crate::gateway_session::HoldLedger>>,
    /// Shapes every request, when set.
    budget: Option<RequestBudget>,
    /// Requests in flight, by priority and URL: an identical request waits
    /// for their answer instead of sending its own.
    in_flight: std::sync::Mutex<
        std::collections::HashMap<String, tokio::sync::watch::Receiver<SharedAnswer>>,
    >,
}

/// Removes a leader's in-flight entry when it finishes or is dropped.
struct InFlightEntry<'a> {
    client: &'a DiscordClient,
    key: String,
}

impl Drop for InFlightEntry<'_> {
    fn drop(&mut self) {
        self.client
            .in_flight
            .lock()
            .expect("in-flight lock")
            .remove(&self.key);
    }
}

/// Whether a request sends, or waits for an identical one in flight.
enum Role {
    Leader(tokio::sync::watch::Sender<SharedAnswer>),
    Follower(tokio::sync::watch::Receiver<SharedAnswer>),
}

impl fmt::Debug for DiscordClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiscordClient")
            .field("credential", &self.credential)
            .field("base", &sanitized_base_for_debug(&self.base))
            .field("client_profile", &self.profile.name())
            .field("http_transport", &self.transport.kind().name())
            .finish_non_exhaustive()
    }
}

impl DiscordClient {
    /// Return the configured authentication scheme without exposing credentials.
    pub fn token_kind(&self) -> TokenKind {
        self.credential.kind()
    }

    /// Whether Discord rejected the credential, and whether a Discord-issued
    /// replacement token is in use. Never touches the network.
    pub fn credential_status(&self) -> CredentialStatus {
        self.credential.status()
    }

    pub fn new(token: Token) -> Result<Self, DiscordError> {
        Self::from_config(
            token,
            DiscordClientConfig::new(TokenKind::default(), DEFAULT_MAX_CONCURRENT_REQUESTS),
        )
    }

    /// Build a client from a unified [`DiscordClientConfig`], validating
    /// `token_kind`, `profile`, `transport`, and base origin together and
    /// consuming any one-time [`CookieSeed`](crate::CookieSeed) once.
    pub fn from_config(token: Token, config: DiscordClientConfig) -> Result<Self, DiscordError> {
        let seed_origin = validate_base_url(&config.base, config.origin_policy)?;
        let transport = build_rest_transport(
            config.token_kind,
            &config.profile,
            config.transport,
            &seed_origin,
        )?;
        let credential = Arc::new(Credential::new(token, config.token_kind));
        if let Some(hook) = transport.invalidation_hook() {
            credential.set_invalidation_hook(hook);
        }
        Ok(Self {
            transport,
            credential,
            base: config.base,
            rate: RateLimiter::new(config.max_concurrent_requests),
            metrics: ClientMetrics::default(),
            profile: config.profile,
            gateway_session_started: std::sync::atomic::AtomicBool::new(false),
            holds: None,
            budget: None,
            in_flight: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// Build a `Rustls` client against `https://discord.com` or a numeric
    /// loopback test origin (`127.0.0.1` / `[::1]`). Rejects arbitrary hosts,
    /// `localhost`, userinfo, query, and fragment.
    pub fn with_options(
        token: Token,
        token_kind: TokenKind,
        base: String,
        max_concurrent_requests: usize,
    ) -> Result<Self, DiscordError> {
        Self::from_config(
            token,
            DiscordClientConfig {
                token_kind,
                base,
                origin_policy: BaseOriginPolicy::ProductionOrLoopback,
                max_concurrent_requests,
                profile: ClientProfile::default(),
                transport: HttpTransportConfig::default(),
            },
        )
    }

    /// The HTTP transport stack active on this client.
    pub fn http_transport(&self) -> HttpTransportKind {
        self.transport.kind()
    }

    /// Send every later request within `budget`. A request the budget
    /// refuses fails with [`DiscordError::BridgeRateLimited`] and is never
    /// sent.
    pub fn with_request_budget(mut self, budget: RequestBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// The request budget, when one shapes this client's requests.
    pub fn request_budget(&self) -> Option<&RequestBudget> {
        self.budget.as_ref()
    }

    /// The wait a background request asking now would need, when it is
    /// longer than a background request may wait: such a request would be
    /// refused unsent as [`DiscordError::BridgeRateLimited`].
    pub fn background_budget_refusal(&self) -> Option<Duration> {
        let wait = self.budget.as_ref()?.wait_for(RequestPriority::Background);
        (wait > RequestPolicy::for_priority(RequestPriority::Background).max_wait).then_some(wait)
    }

    /// Record in `holds` a credential rejection that a REST request meets,
    /// as a Gateway session records its own, so that a later process does
    /// not IDENTIFY with a token Discord refused.
    ///
    /// The request that trips the rejection answers once the hold is
    /// recorded or after a bounded wait; the record goes on if the caller
    /// gives up first.
    pub fn with_hold_ledger(mut self, holds: Arc<dyn crate::gateway_session::HoldLedger>) -> Self {
        self.holds = Some(holds);
        self
    }

    /// Present `profile` on every later REST request and Gateway observation.
    ///
    /// Re-validates the configured HTTP transport and preserves the existing
    /// credential-bound cookie hub (including live cookies, deletions, active
    /// generation, and terminal purge state) without ever replaying a startup
    /// cookie seed.
    pub fn with_client_profile(mut self, profile: ClientProfile) -> Result<Self, DiscordError> {
        let transport = self
            .transport
            .rebuild_for_profile(self.credential.kind(), &profile)?;
        self.transport = transport;
        self.profile = profile;
        Ok(self)
    }

    /// How this client presents itself to Discord.
    pub fn client_profile(&self) -> &ClientProfile {
        &self.profile
    }

    /// Request / rate-limit counters for diagnostics and tool output.
    pub fn metrics(&self) -> &ClientMetrics {
        &self.metrics
    }

    /// Build the sensitive `Authorization` payload and generation for one
    /// attempt. Called right before every attempt: once the credential is
    /// rejected it fails, so no request is sent with it.
    fn authorization_header(&self, route: &str) -> Result<SensitiveAuthorization, DiscordError> {
        let active = self
            .credential
            .active()
            .map_err(|rejection| refused(route, rejection))?;
        let raw = match self.credential.kind() {
            TokenKind::User => active.token.expose().to_string(),
            TokenKind::Bot => format!("Bot {}", active.token.expose()),
        };
        let auth = SensitiveAuthorization::new(raw, active.generation);
        // Validate header syntax eagerly so malformed tokens fail before I/O.
        let _ = auth.to_reqwest_header()?;
        Ok(auth)
    }

    /// Maximum HTTP attempts for one logical request, including rate-limit retries.
    pub const fn max_attempts_per_request() -> u32 {
        MAX_ATTEMPTS
    }

    /// Execute an allowlisted request as [`RequestPriority::Interactive`].
    /// `GET` only, always.
    pub async fn execute(&self, req: DiscordRequest) -> Result<Value, DiscordError> {
        self.execute_with(&req, RequestPriority::Interactive).await
    }

    /// Execute an allowlisted request as [`RequestPriority::Background`]:
    /// longer rate-limit budgets, never takes the permit reserved for
    /// interactive calls.
    pub async fn execute_background(&self, req: DiscordRequest) -> Result<Value, DiscordError> {
        self.execute_with(&req, RequestPriority::Background).await
    }

    /// Execute (interactive) and, on failure, return a structured
    /// [`ApiError`] with the request's operation (`bucket_key`) attached.
    #[allow(clippy::result_large_err)]
    pub async fn execute_for(&self, req: &DiscordRequest) -> Result<Value, ApiError> {
        self.execute_for_priority(req, RequestPriority::Interactive)
            .await
    }

    /// Background variant of [`DiscordClient::execute_for`].
    #[allow(clippy::result_large_err)]
    pub async fn execute_for_background(&self, req: &DiscordRequest) -> Result<Value, ApiError> {
        self.execute_for_priority(req, RequestPriority::Background)
            .await
    }

    #[allow(clippy::result_large_err)]
    async fn execute_for_priority(
        &self,
        req: &DiscordRequest,
        priority: RequestPriority,
    ) -> Result<Value, ApiError> {
        self.execute_with(req, priority)
            .await
            .map_err(|error| ApiError::from_discord_error(&error, Some(req.bucket_key())))
    }

    #[instrument(skip(self, req), fields(request = %req.bucket_key(), priority = priority.as_str()))]
    async fn execute_with(
        &self,
        req: &DiscordRequest,
        priority: RequestPriority,
    ) -> Result<Value, DiscordError> {
        // Lowest-layer guard: re-checked on every request.
        ensure_read_only(req.method())?;
        let path = req.path()?;
        // Fail before waiting on a rate limit that a doomed request would queue behind.
        if let Some(rejection) = self.credential.rejection() {
            return Err(refused(&req.bucket_key(), rejection.clone()));
        }

        let policy = RequestPolicy::for_priority(priority);
        let deadline = Instant::now() + policy.deadline;
        let key = format!("{} {path}?{:?}", priority.as_str(), req.query());
        loop {
            match self.join(&key) {
                Role::Leader(answer) => {
                    let _entry = InFlightEntry {
                        client: self,
                        key: key.clone(),
                    };
                    let budget = WaitBudget::new(policy.max_wait, deadline);
                    let attempts = self.attempt_all(req, &path, priority, policy.deadline, budget);
                    let result = match tokio::time::timeout_at(deadline, attempts).await {
                        Ok(result) => result,
                        Err(_) => Err(DiscordError::DeadlineExceeded(policy.deadline)),
                    };
                    let _ = answer.send(Some(result.clone()));
                    return result;
                }
                Role::Follower(mut answer) => {
                    let shared = tokio::time::timeout_at(deadline, async {
                        loop {
                            if let Some(result) = answer.borrow_and_update().clone() {
                                return Some(result);
                            }
                            if answer.changed().await.is_err() {
                                return answer.borrow().clone();
                            }
                        }
                    })
                    .await;
                    match shared {
                        Ok(Some(result)) => {
                            self.metrics.record_coalesced();
                            return result;
                        }
                        // The request in flight was dropped unanswered: send this one.
                        Ok(None) => continue,
                        Err(_) => return Err(DiscordError::DeadlineExceeded(policy.deadline)),
                    }
                }
            }
        }
    }

    /// Lead the request `key`, or follow an identical one in flight.
    fn join(&self, key: &str) -> Role {
        let mut in_flight = self.in_flight.lock().expect("in-flight lock");
        if let Some(answer) = in_flight.get(key) {
            return Role::Follower(answer.clone());
        }
        let (sender, receiver) = tokio::sync::watch::channel(None);
        in_flight.insert(key.to_owned(), receiver);
        Role::Leader(sender)
    }

    /// Wait until the request budget admits one attempt, or refuse it.
    async fn admit(
        &self,
        route: &str,
        priority: RequestPriority,
        wait: &mut WaitBudget,
    ) -> Result<(), DiscordError> {
        let Some(budget) = &self.budget else {
            return Ok(());
        };
        loop {
            let (pause, admitted) = match budget.admit(priority, wait.room()) {
                Ok(Admission::SendAfter(pause)) => (pause, true),
                Ok(Admission::AskAgainAfter(pause)) => (pause, false),
                Err(retry_after) => {
                    self.metrics.record_budget_refusal();
                    info!(
                        route,
                        priority = priority.as_str(),
                        retry_after_ms = retry_after.as_millis() as u64,
                        "request budget spent; request not sent"
                    );
                    return Err(DiscordError::BridgeRateLimited { retry_after });
                }
            };
            if !pause.is_zero() {
                wait.wait(pause)
                    .await
                    .map_err(|_| DiscordError::BridgeRateLimited { retry_after: pause })?;
                self.metrics.record_budget_wait(pause);
            }
            if admitted {
                return Ok(());
            }
        }
    }

    async fn attempt_all(
        &self,
        req: &DiscordRequest,
        path: &str,
        priority: RequestPriority,
        deadline: Duration,
        mut budget: WaitBudget,
    ) -> Result<Value, DiscordError> {
        let route = req.bucket_key();
        let key = req.rate_limit_key();
        let query = req.query();
        let request_url = build_request_url(&self.base, path, &query)?;

        // Discord's answer that called for the next attempt.
        let mut answered: Option<DiscordError> = None;
        for attempt in 1..=MAX_ATTEMPTS {
            if let Err(refused) = self.admit(&route, priority, &mut budget).await {
                // A request was already sent: the request ends with Discord's
                // answer, and `bridge_rate_limited` keeps meaning "never sent".
                return Err(match (answered, refused) {
                    (
                        Some(DiscordError::RateLimited { .. }),
                        DiscordError::BridgeRateLimited { retry_after },
                    ) => DiscordError::RateLimited { retry_after },
                    (Some(answer), _) => answer,
                    (None, refused) => refused,
                });
            }
            let spent_before = budget.spent();
            let acquired = self.rate.acquire(&key, priority, &mut budget).await;
            self.note_pre_wait(&route, priority, budget.spent() - spent_before);
            let guard = match acquired {
                Ok(guard) => guard,
                Err(error) => {
                    if let RateLimitError::WaitTooLong(wait) = error {
                        self.note_fast_fail(&route, priority, wait);
                    }
                    return Err(error.into());
                }
            };
            if budget.expired() {
                return Err(DiscordError::DeadlineExceeded(deadline));
            }
            // Taken after the rate-limit wait: a rejection during the wait stops this attempt.
            let authorization = self.authorization_header(&route)?;
            let generation = authorization.generation;

            debug!(attempt, "dispatching read-only discord request");
            self.metrics.record_request();
            let response = match self
                .transport
                .send_get(TransportRequest {
                    url: request_url.clone(),
                    authorization,
                })
                .await
            {
                Ok(response) => response,
                // A paused request whose authorization was superseded by a
                // rotation before transport dispatch retries with the active
                // generation without sending the stale token or touching the
                // new generation's cookie jar.
                Err(DiscordError::CredentialSuperseded { discord_code })
                    if attempt < MAX_ATTEMPTS =>
                {
                    drop(guard);
                    answered = Some(DiscordError::CredentialSuperseded { discord_code });
                    continue;
                }
                Err(err) => return Err(err),
            };

            let status = response.status;
            let rate_headers = response.rate_headers;
            let remaining = rate_headers.remaining;
            let reset_after = rate_headers.reset_after;

            if status == 401 {
                // Tripped on the status line: no other request starts while the body is read,
                // and any attached cookie store is purged synchronously via the credential hook.
                let verdict = self.credential.reject(
                    generation,
                    RejectionEvidence::Rest {
                        route: route.clone(),
                        http_status: status,
                        discord_code: None,
                    },
                );
                // Spawned at once: a caller dropped while the body is read loses no hold.
                let recording = match (&verdict, &self.holds) {
                    (Verdict::Tripped(_), Some(holds)) => {
                        Some(tokio::spawn(crate::gateway_session::record_hold(
                            Arc::clone(holds),
                            crate::gateway_session::Hold::CredentialRejected,
                            chrono::Utc::now(),
                        )))
                    }
                    _ => None,
                };
                self.rate
                    .record(&key, remaining, reset_after, rate_headers.retry_after);
                let body = response
                    .body
                    .read_bounded_error(MAX_ERROR_BODY, ERROR_BODY_TIMEOUT)
                    .await;
                drop(guard);
                let (discord_code, _) = parse_discord_error_body(&body);
                log_failed_response(&route, status, &body);
                if let Some(recording) = recording {
                    let _ = recording.await;
                }
                match verdict.in_force() {
                    Some(rejection) => {
                        return Err(DiscordError::CredentialRejected {
                            rejection: Box::new(rejection),
                            http_status: Some(status),
                            discord_code,
                        })
                    }
                    // The token was superseded while this request was in flight.
                    None if attempt < MAX_ATTEMPTS => {
                        answered = Some(DiscordError::CredentialSuperseded { discord_code });
                        continue;
                    }
                    None => return Err(DiscordError::CredentialSuperseded { discord_code }),
                }
            }

            if status != 429 {
                self.rate
                    .record(&key, remaining, reset_after, rate_headers.retry_after);
                if !(200..300).contains(&status) {
                    let text = response
                        .body
                        .read_bounded_error(MAX_API_ERROR_BODY, ERROR_BODY_TIMEOUT)
                        .await;
                    drop(guard);
                    log_failed_response(&route, status, &text);
                    return Err(DiscordError::Api {
                        status,
                        body: truncate(text, 512),
                    });
                }
                let text = response.body.read_text().await?;
                drop(guard);
                info!(route = %route, status, "discord answered");
                return serde_json::from_str(&text)
                    .map_err(|e| DiscordError::InvalidResponse(e.to_string()));
            }

            self.metrics.record_rate_limit_hit();
            let from_headers = RateLimitHit::from_rate_headers(&rate_headers);
            let applied_early = from_headers.retry_after.is_some() || from_headers.global;
            if applied_early {
                // Close the window for other senders before awaiting the body.
                self.apply_hit(&key, remaining, reset_after, &from_headers);
            }
            let body = response
                .body
                .read_bounded_error(MAX_ERROR_BODY, ERROR_BODY_TIMEOUT)
                .await;
            let hit = from_headers.merge_body(&body);
            if !applied_early || hit != from_headers {
                self.apply_hit(&key, remaining, reset_after, &hit);
            }
            drop(guard);
            let wait = self.rate.cooldown_remaining(&key);
            warn!(
                route = %route,
                wait_ms = wait.as_millis() as u64,
                attempt,
                priority = priority.as_str(),
                global = hit.global,
                "discord answered 429"
            );

            if attempt == MAX_ATTEMPTS {
                return Err(DiscordError::RateLimited { retry_after: wait });
            }
            if budget.check(wait).is_err() {
                self.note_fast_fail(&route, priority, wait);
                return Err(DiscordError::RateLimited { retry_after: wait });
            }
            self.metrics.record_wait(&route, wait);
            budget.wait(wait).await?;
            answered = Some(DiscordError::RateLimited { retry_after: wait });
        }
        unreachable!("the final attempt always returns")
    }

    fn apply_hit(
        &self,
        key: &str,
        remaining: Option<u32>,
        reset_after: Option<Duration>,
        hit: &RateLimitHit,
    ) {
        if hit.global {
            self.rate.block_global(hit.retry_after());
            self.rate.record(key, remaining, reset_after, None);
        } else {
            self.rate
                .record(key, remaining, reset_after, Some(hit.retry_after()));
        }
    }

    fn note_pre_wait(&self, route: &str, priority: RequestPriority, waited: Duration) {
        if waited.is_zero() {
            return;
        }
        self.metrics.record_pre_wait(waited);
        if waited > NOTABLE_PRE_WAIT {
            info!(
                route = %route,
                wait_ms = waited.as_millis() as u64,
                priority = priority.as_str(),
                "waited for discord rate limit cooldown"
            );
        }
    }

    fn note_fast_fail(&self, route: &str, priority: RequestPriority, wait: Duration) {
        self.metrics.record_fast_fail();
        match priority {
            RequestPriority::Interactive => warn!(
                route = %route,
                wait_ms = wait.as_millis() as u64,
                "interactive discord request failed fast on rate limit"
            ),
            RequestPriority::Background => debug!(
                route = %route,
                wait_ms = wait.as_millis() as u64,
                "background discord request refused rate limit wait"
            ),
        }
    }
}

/// What a `429` response says about how long and how widely to back off.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct RateLimitHit {
    retry_after: Option<Duration>,
    global: bool,
}

impl RateLimitHit {
    fn from_rate_headers(headers: &RateLimitHeaders) -> Self {
        Self {
            retry_after: headers.retry_after,
            global: headers.global,
        }
    }

    #[cfg(test)]
    fn from_headers(headers: &reqwest::header::HeaderMap) -> Self {
        Self::from_rate_headers(&RateLimitHeaders::from_reqwest(headers))
    }

    /// Combine with the JSON body (`{"retry_after": 1.5, "global": true}`),
    /// keeping the longer wait.
    fn merge_body(self, body: &str) -> Self {
        let value = serde_json::from_str::<Value>(body).unwrap_or(Value::Null);
        let body_retry = value
            .get("retry_after")
            .and_then(Value::as_f64)
            .and_then(secs_to_duration);
        Self {
            retry_after: self.retry_after.max(body_retry),
            global: self.global || value.get("global").and_then(Value::as_bool) == Some(true),
        }
    }

    fn retry_after(&self) -> Duration {
        self.retry_after.unwrap_or(DEFAULT_RETRY_AFTER)
    }
}

/// Render `base` for `Debug` output with only `scheme://host[:port]`,
/// stripping any userinfo, path, query, or fragment.
fn sanitized_base_for_debug(base: &str) -> String {
    let Ok(url) = reqwest::Url::parse(base) else {
        return "[invalid-url]".to_string();
    };
    let Some(host) = url.host_str() else {
        return "[invalid-url]".to_string();
    };
    match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

/// Validate `base` at client construction according to `policy` and return its
/// canonical cookie seed origin. Rejects userinfo, query, and fragment under
/// every policy; `ProductionOnly` and `LoopbackOnly` are mutually exclusive.
fn validate_base_url(base: &str, policy: BaseOriginPolicy) -> Result<String, DiscordError> {
    let url = reqwest::Url::parse(base)
        .map_err(|_| DiscordError::Transport("invalid base URL".into()))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(DiscordError::Transport(
            "base URL must not contain userinfo".into(),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(DiscordError::Transport(
            "base URL must not contain query or fragment".into(),
        ));
    }
    let is_discord_https = url.scheme() == "https"
        && matches!(url.host_str(), Some(h) if h.eq_ignore_ascii_case("discord.com"))
        && matches!(url.port(), None | Some(443));
    let loopback_origin = if matches!(url.scheme(), "http" | "https") {
        url.host_str().and_then(|host| {
            let unbracketed = host
                .strip_prefix('[')
                .and_then(|h| h.strip_suffix(']'))
                .unwrap_or(host);
            let is_numeric_loopback = unbracketed
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
            is_numeric_loopback.then(|| match url.port() {
                Some(port) => format!("{}://{host}:{port}/", url.scheme()),
                None => format!("{}://{host}/", url.scheme()),
            })
        })
    } else {
        None
    };

    match policy {
        BaseOriginPolicy::ProductionOnly => {
            if is_discord_https {
                Ok("https://discord.com/".to_string())
            } else {
                Err(DiscordError::Transport(
                    "base URL must be https://discord.com".into(),
                ))
            }
        }
        BaseOriginPolicy::LoopbackOnly => loopback_origin.ok_or_else(|| {
            DiscordError::Transport("loopback test base URL must be numeric loopback".into())
        }),
        BaseOriginPolicy::ProductionOrLoopback => {
            if is_discord_https {
                Ok("https://discord.com/".to_string())
            } else if let Some(origin) = loopback_origin {
                Ok(origin)
            } else {
                Err(DiscordError::Transport(
                    "base URL must be https://discord.com or numeric loopback".into(),
                ))
            }
        }
    }
}

/// Build the canonical request URL from `base`, `path`, and `query`, verifying
/// that the final URL preserves `base`'s exact origin and contains no userinfo.
fn build_request_url(
    base: &str,
    path: &str,
    query: &[(String, String)],
) -> Result<reqwest::Url, DiscordError> {
    let base_url = reqwest::Url::parse(base)
        .map_err(|_| DiscordError::Transport("invalid base URL".into()))?;
    if !base_url.username().is_empty() || base_url.password().is_some() {
        return Err(DiscordError::Transport(
            "base URL must not contain userinfo".into(),
        ));
    }
    let mut url = reqwest::Url::parse(&format!("{base}{path}"))
        .map_err(|_| DiscordError::Transport("invalid request URL".into()))?;
    if !url.username().is_empty() || url.password().is_some() || url.origin() != base_url.origin() {
        return Err(DiscordError::Transport(
            "request URL escaped configured origin".into(),
        ));
    }
    if !query.is_empty() {
        url.query_pairs_mut()
            .extend_pairs(query.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    }
    Ok(url)
}

fn truncate(s: String, max: usize) -> String {
    if s.len() <= max {
        s
    } else {
        let mut end = max;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s[..end].to_string()
    }
}

/// A request refused before sending because the credential was rejected earlier.
fn refused(route: &str, rejection: CredentialRejection) -> DiscordError {
    debug!(route = %route, "discord request not sent: the credential was rejected earlier");
    DiscordError::CredentialRejected {
        rejection: Box::new(rejection),
        http_status: None,
        discord_code: None,
    }
}

/// Log a non-success answer by route template, status, and numeric Discord
/// JSON `code`. Never logs free-form upstream message text, response body,
/// path IDs, or headers.
fn log_failed_response(route: &str, status: u16, body: &str) {
    let (discord_code, _) = parse_discord_error_body(body);
    if status == 404 {
        debug!(route = %route, status, discord_code, "discord answered with an error");
    } else {
        warn!(route = %route, status, discord_code, "discord answered with an error");
    }
}

/// Shared handle to the client.
pub type SharedDiscordClient = Arc<DiscordClient>;

impl AccountObserver for DiscordClient {
    /// The session takes its token through the credential right before
    /// IDENTIFY and settles READY and close outcomes itself, so a rejected
    /// credential never identifies and a dropped caller loses nothing.
    async fn observe_account(
        &self,
        holds: Arc<dyn crate::gateway_session::HoldLedger>,
        lease: impl Send + 'static,
    ) -> Result<AccountObservation, ObservationError> {
        if self.credential.kind() != TokenKind::User {
            return Err(ObservationError::Unsupported);
        }
        // Cheap fast path: a rejected credential never opens a Gateway session.
        // The rejection is recorded like one met during a session.
        if let Some(rejection) = self.credential.rejection() {
            debug!("gateway observation not started: the credential was rejected earlier");
            let hold = crate::gateway_session::Hold::CredentialRejected;
            crate::gateway_session::record_hold(holds, hold, chrono::Utc::now()).await;
            return Err(ObservationError::CredentialRejected(Box::new(
                rejection.clone(),
            )));
        }
        let credential: Arc<dyn GatewayCredential> = Arc::clone(&self.credential) as _;
        crate::account_observation::observe(credential, &self.profile, holds, lease).await
    }
}

impl crate::gateway_session::GatewaySessionStarter for DiscordClient {
    /// The session takes its token through the credential right before each
    /// IDENTIFY or RESUME, so a rejected credential never goes on the wire.
    fn start_gateway_session(
        &self,
        ledger: Arc<dyn crate::gateway_session::SessionLedger>,
        config: crate::gateway_session::SessionConfig,
    ) -> Result<crate::gateway_session::SessionHandle, crate::gateway_session::SessionStartError>
    {
        use crate::gateway_session::{self as session, SessionStartError};
        if self.credential.kind() != TokenKind::User {
            return Err(SessionStartError::Unsupported);
        }
        if self.credential.rejection().is_some() {
            return Err(SessionStartError::CredentialRejected);
        }
        if self
            .gateway_session_started
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(SessionStartError::AlreadyStarted);
        }
        Ok(session::spawn(
            Arc::clone(&self.credential) as _,
            self.profile.clone(),
            ledger,
            config,
            session::Seams {
                connector: session::TungsteniteConnector {
                    profile: self.profile.clone(),
                },
                jitter: Box::new(session::RandomJitter),
                clock: Arc::new(session::SystemClock),
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "FAKE-TOKEN-abc123-DO-NOT-LOG";

    #[test]
    fn write_methods_are_rejected() {
        for method in ["POST", "PUT", "PATCH", "DELETE", "post", "delete"] {
            let err = ensure_read_only(method).unwrap_err();
            assert!(matches!(err, DiscordError::WriteMethodForbidden(_)));
            let rendered = err.to_string();
            assert!(
                !rendered.contains(SECRET),
                "error text must not contain credentials"
            );
        }
    }

    #[test]
    fn get_is_allowed() {
        assert!(ensure_read_only("GET").is_ok());
        assert!(ensure_read_only("get").is_ok());
    }

    #[test]
    fn token_never_leaks_through_debug_or_display() {
        let token = Token::new(format!("  {SECRET}\n")).unwrap();
        assert_eq!(format!("{token:?}"), "Token([REDACTED])");
        assert_eq!(token.to_string(), "[REDACTED]");
        assert_eq!(
            serde_json::to_string(&token).unwrap(),
            "\"[REDACTED]\"",
            "serialization must redact the token"
        );

        let client =
            DiscordClient::with_options(token, TokenKind::User, API_BASE.to_string(), 4).unwrap();
        let debug = format!("{client:?}");
        assert!(!debug.contains(SECRET), "Debug output leaked the token");
    }

    #[test]
    fn authorization_header_is_marked_sensitive() {
        for kind in [TokenKind::User, TokenKind::Bot] {
            let client = DiscordClient::with_options(
                Token::new(SECRET).unwrap(),
                kind,
                API_BASE.to_string(),
                4,
            )
            .unwrap();
            let auth = client.authorization_header("GET /users/@me").unwrap();
            assert!(!format!("{auth:?}").contains(SECRET));
            let header = auth.to_reqwest_header().unwrap();
            assert!(header.is_sensitive());
            assert!(!format!("{header:?}").contains(SECRET));
            #[cfg(feature = "chromium-transport")]
            {
                let wreq_header = auth.to_wreq_header().unwrap();
                assert!(wreq_header.is_sensitive());
                assert!(!format!("{wreq_header:?}").contains(SECRET));
            }
        }
    }

    #[test]
    fn malformed_tokens_are_rejected() {
        assert!(matches!(Token::new(""), Err(DiscordError::EmptyToken)));
        assert!(matches!(Token::new("   "), Err(DiscordError::EmptyToken)));
        assert!(matches!(
            Token::new("abc\ndef"),
            Err(DiscordError::MalformedToken)
        ));
    }

    #[test]
    fn client_hides_token_even_in_struct_debug() {
        let client = DiscordClient::new(Token::new(SECRET).unwrap()).unwrap();
        let dump = format!("{client:#?}");
        assert!(!dump.contains(SECRET));
        assert!(dump.contains("[REDACTED]"));
    }

    mod rate_limited_requests {
        use super::*;
        use crate::account_observation::test_gateway;
        use crate::gateway_session::Hold;
        use crate::request_budget::{RequestBudget, RequestBudgetConfig};
        use std::{collections::BTreeMap, sync::Mutex};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        type Responder = dyn Fn(&str) -> Reply + Send + Sync;

        /// A canned answer; `hold_open` keeps the connection open after it.
        struct Reply {
            bytes: String,
            hold_open: bool,
        }

        /// Local HTTP server answering each request line with `respond(path)`.
        struct MockDiscord {
            client: DiscordClient,
            base: String,
            paths: Arc<Mutex<Vec<String>>>,
            authorizations: Arc<Mutex<Vec<String>>>,
            /// Every request's headers, keyed by lower-case name.
            headers: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
        }

        impl MockDiscord {
            async fn start(respond: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
                Self::start_with(move |path| Reply {
                    bytes: respond(path),
                    hold_open: false,
                })
                .await
            }

            async fn start_with(respond: impl Fn(&str) -> Reply + Send + Sync + 'static) -> Self {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                let paths = Arc::new(Mutex::new(Vec::new()));
                let authorizations = Arc::new(Mutex::new(Vec::new()));
                let headers = Arc::new(Mutex::new(Vec::new()));
                let recorded = Arc::clone(&paths);
                let recorded_auth = Arc::clone(&authorizations);
                let recorded_headers = Arc::clone(&headers);
                let respond: Arc<Responder> = Arc::new(respond);
                tokio::spawn(async move {
                    loop {
                        let (stream, _) = listener.accept().await.unwrap();
                        let recorded = Arc::clone(&recorded);
                        let recorded_auth = Arc::clone(&recorded_auth);
                        let recorded_headers = Arc::clone(&recorded_headers);
                        let respond = Arc::clone(&respond);
                        tokio::spawn(async move {
                            let (read, mut write) = stream.into_split();
                            let mut lines = BufReader::new(read).lines();
                            let request_line = lines.next_line().await.unwrap().unwrap();
                            let mut request_headers = BTreeMap::new();
                            while let Some(line) = lines.next_line().await.unwrap() {
                                if line.is_empty() {
                                    break;
                                }
                                if let Some((name, value)) = line.split_once(':') {
                                    if name.eq_ignore_ascii_case("authorization") {
                                        recorded_auth
                                            .lock()
                                            .unwrap()
                                            .push(value.trim().to_string());
                                    }
                                    request_headers.insert(
                                        name.to_ascii_lowercase(),
                                        value.trim().to_string(),
                                    );
                                }
                            }
                            recorded_headers.lock().unwrap().push(request_headers);
                            let target = request_line.split(' ').nth(1).unwrap_or_default();
                            let path = target.split('?').next().unwrap_or_default().to_string();
                            let reply = respond(&path);
                            recorded.lock().unwrap().push(path);
                            write.write_all(reply.bytes.as_bytes()).await.unwrap();
                            if reply.hold_open {
                                let _held = (lines, write);
                                std::future::pending::<()>().await;
                            }
                        });
                    }
                });
                let client = DiscordClient::with_options(
                    Token::new(SECRET).unwrap(),
                    TokenKind::User,
                    base.clone(),
                    4,
                )
                .unwrap();
                Self {
                    client,
                    base,
                    paths,
                    authorizations,
                    headers,
                }
            }

            /// Another client of this server, with its own credential state.
            fn client_as(&self, kind: TokenKind) -> DiscordClient {
                DiscordClient::with_options(Token::new(SECRET).unwrap(), kind, self.base.clone(), 4)
                    .unwrap()
            }

            /// Another client of this server recording the holds it meets in `holds`.
            fn client_recording(&self, holds: Arc<test_gateway::RecordedHolds>) -> DiscordClient {
                self.client_as(TokenKind::User).with_hold_ledger(holds)
            }

            fn total_hits(&self) -> usize {
                self.paths.lock().unwrap().len()
            }

            fn hits(&self, path: &str) -> usize {
                self.paths
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|p| *p == path)
                    .count()
            }
        }

        fn http(status: u16, headers: &[(&str, &str)], body: &str) -> String {
            let extra: String = headers
                .iter()
                .map(|(name, value)| format!("{name}: {value}\r\n"))
                .collect();
            format!(
                "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n{extra}\r\n{body}",
                body.len()
            )
        }

        fn messages(channel_id: &str) -> DiscordRequest {
            DiscordRequest::GetMessages {
                channel_id: channel_id.into(),
                limit: 1,
                before: None,
                after: None,
                around: None,
            }
        }

        fn budgeted(
            mock: &MockDiscord,
            burst: u32,
            per_minute: u32,
            per_hour: u32,
        ) -> DiscordClient {
            mock.client_as(TokenKind::User)
                .with_request_budget(RequestBudget::new(RequestBudgetConfig {
                    burst,
                    per_minute,
                    per_hour,
                    background_burst_reserve: 0,
                    background_hour_reserve: 0,
                }))
        }

        #[tokio::test]
        async fn requests_the_budget_refuses_never_reach_discord() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            // The next hourly token is 30 minutes away.
            let client = budgeted(&mock, 2, 1, 2);
            for id in ["1", "2"] {
                client.execute(messages(id)).await.unwrap();
            }
            let started = Instant::now();
            for id in ["3", "4", "5"] {
                let error = client.execute_for(&messages(id)).await.unwrap_err();
                assert_eq!(error.code, "bridge_rate_limited");
                assert!(error.is_bridge_rate_limited());
                assert_eq!(error.error_source, crate::ErrorSource::RateLimit);
                assert!(error.retryable);
                assert_eq!(error.http_status, None);
                let retry = error.retry_after_ms.unwrap();
                assert!((1_799_000..=1_800_000).contains(&retry), "{retry}");
                assert!(!error.message.contains(SECRET));
            }
            let error = client
                .execute_for_background(&messages("6"))
                .await
                .unwrap_err();
            assert_eq!(
                error.code, "bridge_rate_limited",
                "the wait exceeds background's budget too"
            );
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "refused at once"
            );
            assert_eq!(mock.total_hits(), 2);
            assert_eq!(client.metrics().snapshot().budget_refusals, 4);
        }

        #[tokio::test]
        async fn a_retry_the_budget_refuses_ends_with_discords_429() {
            let mock = MockDiscord::start(|_| http(429, &[], r#"{"retry_after":0.01}"#)).await;
            // One token: the retry after the 429 needs the next, an hour away.
            let client = budgeted(&mock, 1, 1, 1);
            let error = client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(mock.total_hits(), 1, "the retry counts against the budget");
            assert_eq!(error.code, "rate_limited", "{error:?}");
            assert!(!error.is_bridge_rate_limited(), "a request was sent");
            let retry = error.retry_after_ms.unwrap();
            assert!(retry > 3_500_000, "when the budget admits a retry: {retry}");
            assert_eq!(client.metrics().snapshot().budget_refusals, 1);
        }

        #[tokio::test]
        async fn requests_wait_their_turn_when_the_budget_allows_it() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            // One request every 100 ms after the first.
            let client = budgeted(&mock, 1, 600, 1000);
            let started = Instant::now();
            for id in ["1", "2", "3"] {
                client.execute_background(messages(id)).await.unwrap();
            }
            for id in ["4", "5"] {
                client.execute(messages(id)).await.unwrap();
            }
            assert!(started.elapsed() >= Duration::from_millis(390));
            assert_eq!(mock.total_hits(), 5);
            let metrics = client.metrics().snapshot();
            assert_eq!(metrics.budget_refusals, 0);
            assert!(metrics.budget_waits >= 4, "{metrics:?}");
        }

        #[tokio::test]
        async fn a_background_refusal_is_known_before_asking() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            let client = budgeted(&mock, 2, 60, 2);
            assert_eq!(client.background_budget_refusal(), None);
            client.execute_for_background(&messages("1")).await.unwrap();
            assert_eq!(client.background_budget_refusal(), None, "a token is left");
            client.execute_for_background(&messages("2")).await.unwrap();
            let wait = client.background_budget_refusal().unwrap();
            assert!(wait > Duration::from_secs(60), "{wait:?}");
            assert_eq!(mock.total_hits(), 2);
            assert_eq!(mock.client.background_budget_refusal(), None, "no budget");
        }

        #[tokio::test]
        async fn a_client_without_a_budget_is_not_shaped() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            for id in 0..20 {
                mock.client
                    .execute(messages(&id.to_string()))
                    .await
                    .unwrap();
            }
            assert_eq!(mock.total_hits(), 20);
            assert!(mock.client.request_budget().is_none());
        }

        #[tokio::test]
        async fn identical_concurrent_requests_send_one_and_share_its_answer() {
            let mock = MockDiscord::start(|path| match path {
                "/channels/2/messages" => {
                    http(403, &[], r#"{"message":"Missing Access","code":50001}"#)
                }
                _ => http(200, &[], r#"[{"id":"9"}]"#),
            })
            .await;
            let client = &mock.client;
            let (first, second, other) = tokio::join!(
                client.execute(messages("1")),
                client.execute(messages("1")),
                client.execute(messages("3")),
            );
            assert_eq!(first.unwrap(), second.unwrap());
            other.unwrap();
            assert_eq!(mock.hits("/channels/1/messages"), 1);
            assert_eq!(mock.hits("/channels/3/messages"), 1);

            let denied = messages("2");
            let (first, second) =
                tokio::join!(client.execute_for(&denied), client.execute_for(&denied));
            assert_eq!(first.unwrap_err(), second.unwrap_err());
            assert_eq!(mock.hits("/channels/2/messages"), 1);
            assert_eq!(client.metrics().snapshot().coalesced, 2);

            // Finished requests are not reused: the next one is sent.
            client.execute(messages("1")).await.unwrap();
            assert_eq!(mock.hits("/channels/1/messages"), 2);
        }

        #[tokio::test]
        async fn requests_of_another_priority_are_not_coalesced() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            let client = &mock.client;
            let (first, second) = tokio::join!(
                client.execute(messages("1")),
                client.execute_background(messages("1")),
            );
            first.unwrap();
            second.unwrap();
            assert_eq!(mock.hits("/channels/1/messages"), 2);
        }

        #[tokio::test]
        async fn a_follower_sends_its_own_request_when_the_one_in_flight_is_dropped() {
            let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counter = Arc::clone(&answered);
            let mock = MockDiscord::start_with(move |_| {
                if counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    // The first request never gets an answer.
                    Reply {
                        bytes: String::new(),
                        hold_open: true,
                    }
                } else {
                    Reply {
                        bytes: http(200, &[], "[]"),
                        hold_open: false,
                    }
                }
            })
            .await;
            let mut leader = Box::pin(mock.client.execute(messages("1")));
            tokio::time::timeout(Duration::from_secs(5), async {
                while mock.total_hits() == 0 {
                    assert!(futures::poll!(&mut leader).is_pending());
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the first request reaches the server");
            let mut follower = Box::pin(mock.client.execute(messages("1")));
            assert!(futures::poll!(&mut follower).is_pending());
            drop(leader);
            let answer = tokio::time::timeout(Duration::from_secs(5), follower)
                .await
                .expect("the follower must not wait for a dropped request");
            assert_eq!(answer.unwrap(), serde_json::json!([]));
            assert_eq!(mock.total_hits(), 2);
        }

        #[tokio::test]
        async fn throttled_channel_does_not_block_other_channels() {
            let mock = MockDiscord::start(|path| match path {
                "/channels/1/messages" => http(
                    429,
                    &[("Retry-After", "30"), ("X-RateLimit-Scope", "user")],
                    r#"{"message":"You are being rate limited.","retry_after":30,"global":false}"#,
                ),
                _ => http(200, &[], "[]"),
            })
            .await;

            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(error.code, "rate_limited");

            let started = Instant::now();
            let value = mock.client.execute(messages("2")).await.unwrap();
            assert_eq!(value, serde_json::json!([]));
            assert!(started.elapsed() < Duration::from_secs(1));
            assert_eq!(mock.hits("/channels/1/messages"), 1);
            assert_eq!(mock.hits("/channels/2/messages"), 1);
        }

        #[tokio::test]
        async fn interactive_fails_fast_with_retry_after_when_wait_exceeds_budget() {
            let mock = MockDiscord::start(|_| {
                http(
                    429,
                    &[("Retry-After", "30")],
                    r#"{"retry_after":29.5,"global":false}"#,
                )
            })
            .await;

            let started = Instant::now();
            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert!(started.elapsed() < Duration::from_secs(1));
            assert_eq!(error.code, "rate_limited");
            assert!(error.retryable);
            assert_eq!(error.retry_after_ms, Some(30_000));
            assert_eq!(
                error.operation.as_deref(),
                Some("GET /channels/{channel.id}/messages")
            );

            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            let retry = error.retry_after_ms.unwrap();
            assert!((29_000..=30_000).contains(&retry), "{retry}");
            assert_eq!(
                mock.hits("/channels/1/messages"),
                1,
                "known cooldown sends nothing"
            );

            let metrics = mock.client.metrics().snapshot();
            assert_eq!(metrics.rate_limit_hits, 1);
            assert_eq!(metrics.rate_limit_waits, 0);
            assert_eq!(metrics.rate_limit_fast_fails, 2);
            assert!(!error.message.contains(SECRET));
        }

        #[tokio::test]
        async fn global_rate_limit_from_body_blocks_every_route() {
            let mock = MockDiscord::start(|path| match path {
                "/channels/1/messages" => http(429, &[], r#"{"retry_after":30.25,"global":true}"#),
                _ => http(200, &[], "{}"),
            })
            .await;

            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(
                error.retry_after_ms,
                Some(30_250),
                "body retry_after is used"
            );

            let error = mock
                .client
                .execute_for(&DiscordRequest::GetCurrentUser)
                .await
                .unwrap_err();
            assert_eq!(error.code, "rate_limited");
            assert!(error.retry_after_ms.unwrap() > 29_000);
            assert_eq!(mock.hits("/users/@me"), 0);
        }

        #[tokio::test]
        async fn global_rate_limit_header_blocks_every_route() {
            let mock = MockDiscord::start(|path| match path {
                "/channels/1/messages" => http(
                    429,
                    &[("Retry-After", "20"), ("X-RateLimit-Global", "true")],
                    "",
                ),
                _ => http(200, &[], "{}"),
            })
            .await;

            mock.client.execute_for(&messages("1")).await.unwrap_err();
            let error = mock.client.execute_for(&messages("2")).await.unwrap_err();
            assert!(error.retry_after_ms.unwrap() > 19_000);
            assert_eq!(mock.hits("/channels/2/messages"), 0);
        }

        #[tokio::test]
        async fn long_retry_after_is_reported_without_rounding_down() {
            let mock = MockDiscord::start(|_| http(429, &[("Retry-After", "1337")], "")).await;
            let error = mock
                .client
                .execute_for_background(&messages("1"))
                .await
                .unwrap_err();
            assert_eq!(error.retry_after_ms, Some(1_337_000));
        }

        #[tokio::test]
        async fn final_attempt_429_returns_without_sleeping() {
            let mock = MockDiscord::start(|_| http(429, &[], r#"{"retry_after":0.5}"#)).await;

            let started = Instant::now();
            let error = mock
                .client
                .execute_for_background(&messages("1"))
                .await
                .unwrap_err();
            let elapsed = started.elapsed();
            assert_eq!(error.code, "rate_limited");
            let retry = error.retry_after_ms.unwrap();
            assert!((400..=500).contains(&retry), "{retry}");
            assert_eq!(mock.hits("/channels/1/messages"), 3);
            assert!(elapsed >= Duration::from_millis(1000), "{elapsed:?}");
            assert!(elapsed < Duration::from_millis(1450), "{elapsed:?}");

            let metrics = mock.client.metrics().snapshot();
            assert_eq!(metrics.http_requests, 3);
            assert_eq!(metrics.rate_limit_hits, 3);
            assert_eq!(metrics.rate_limit_waits, 2);
            assert!(metrics.rate_limit_wait_ms <= 1000);
        }

        #[tokio::test]
        async fn remaining_zero_is_waited_before_sending_and_counted_as_pre_wait() {
            let mock = MockDiscord::start(|_| {
                http(
                    200,
                    &[
                        ("X-RateLimit-Remaining", "0"),
                        ("X-RateLimit-Reset-After", "0.2"),
                    ],
                    "[]",
                )
            })
            .await;
            let started = Instant::now();
            mock.client.execute(messages("1")).await.unwrap();
            mock.client.execute(messages("1")).await.unwrap();
            assert!(started.elapsed() >= Duration::from_millis(200));

            let metrics = mock.client.metrics().snapshot();
            assert_eq!(metrics.rate_limit_hits, 0);
            assert_eq!(metrics.rate_limit_pre_waits, 1);
            assert!(metrics.rate_limit_pre_wait_ms > 0);
        }

        #[tokio::test]
        async fn retry_after_on_other_statuses_blocks_the_bucket() {
            let mock = MockDiscord::start(|_| http(503, &[("Retry-After", "30")], "{}")).await;
            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(error.http_status, Some(503));
            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(error.code, "rate_limited");
            assert_eq!(mock.hits("/channels/1/messages"), 1);
        }

        #[tokio::test]
        async fn budget_uses_the_longest_known_cooldown() {
            let mock = MockDiscord::start(|_| {
                http(
                    429,
                    &[
                        ("Retry-After", "1"),
                        ("X-RateLimit-Remaining", "0"),
                        ("X-RateLimit-Reset-After", "30"),
                    ],
                    "",
                )
            })
            .await;
            let started = Instant::now();
            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert!(started.elapsed() < Duration::from_millis(500));
            assert!(error.retry_after_ms.unwrap() > 29_000);
            assert_eq!(mock.hits("/channels/1/messages"), 1);
        }

        #[tokio::test]
        async fn missing_retry_after_defaults_to_one_second_block() {
            let mock = MockDiscord::start(|_| http(429, &[], "")).await;
            let error = mock.client.execute_for(&messages("1")).await;
            assert!(error.is_err());
            assert_eq!(mock.hits("/channels/1/messages"), 3);
            let metrics = mock.client.metrics().snapshot();
            assert_eq!(metrics.rate_limit_waits, 2);
        }

        #[tokio::test]
        async fn rate_limit_hit_parsing_prefers_the_longer_wait() {
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert("retry-after", "2".parse().unwrap());
            let hit = RateLimitHit::from_headers(&headers).merge_body(r#"{"retry_after":1.5}"#);
            assert_eq!(hit.retry_after(), Duration::from_secs(2));
            assert!(!hit.global);

            headers.insert("x-ratelimit-scope", "global".parse().unwrap());
            assert!(RateLimitHit::from_headers(&headers).global);

            let none = RateLimitHit::default().merge_body("not json");
            assert_eq!(none.retry_after(), DEFAULT_RETRY_AFTER);
        }

        const REPLACEMENT: &str = "FAKE-REPLACEMENT-TOKEN-DO-NOT-LOG";
        const UNAUTHORIZED_BODY: &str =
            r#"{"message":"401: Unauthorized","code":0,"echo":"BODY-SENTINEL"}"#;

        fn unauthorized() -> String {
            http(401, &[], UNAUTHORIZED_BODY)
        }

        fn is_refused(result: &Result<Value, DiscordError>) -> bool {
            matches!(
                result,
                Err(DiscordError::CredentialRejected {
                    http_status: None,
                    discord_code: None,
                    ..
                })
            )
        }

        #[derive(Clone, Default)]
        struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

        impl std::io::Write for CapturedLogs {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        impl CapturedLogs {
            /// Capture every event on this thread (tests run on a current-thread runtime).
            fn install() -> (Self, tracing::subscriber::DefaultGuard) {
                // A permanent level-less global dispatcher keeps tracing's cached max level and
                // callsite interest from being lowered by other tests' short-lived subscribers.
                let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
                let logs = Self::default();
                let writer = logs.clone();
                let subscriber = tracing_subscriber::fmt()
                    .with_writer(move || writer.clone())
                    .with_ansi(false)
                    .with_max_level(tracing::Level::TRACE)
                    .finish();
                (logs, tracing::subscriber::set_default(subscriber))
            }

            fn text(&self) -> String {
                String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
            }
        }

        #[tokio::test]
        async fn tripping_call_reports_its_401_and_later_calls_are_never_sent() {
            let mock = MockDiscord::start(|path| match path {
                "/users/@me" => unauthorized(),
                _ => http(200, &[], "[]"),
            })
            .await;
            let error = mock
                .client
                .execute_for(&DiscordRequest::GetCurrentUser)
                .await
                .unwrap_err();
            assert_eq!(error.code, "credential_rejected");
            assert_eq!(error.error_source, crate::ErrorSource::Discord);
            assert!(!error.retryable);
            assert_eq!(error.http_status, Some(401));
            assert_eq!(error.discord_code, Some(0));
            let rejection = error.credential_rejection.clone().unwrap();
            assert_eq!(
                rejection.via,
                RejectionEvidence::Rest {
                    route: "GET /users/@me".into(),
                    http_status: 401,
                    discord_code: None
                },
                "the latch trips on the status line, before the body is read"
            );
            assert_eq!(
                mock.client.credential_status().rejection,
                Some(rejection.clone())
            );

            let refused = mock.client.execute_for(&messages("2")).await.unwrap_err();
            assert_eq!(refused.code, "credential_rejected");
            assert_eq!(refused.http_status, None, "an unsent call claims no 401");
            assert_eq!(refused.discord_code, None);
            assert_eq!(refused.credential_rejection, Some(rejection));
            assert_eq!(mock.hits("/channels/2/messages"), 0);
            assert_eq!(mock.client.metrics().snapshot().http_requests, 1);
            let rendered = serde_json::to_string(&refused).unwrap();
            assert!(!rendered.contains(SECRET));
            assert!(!rendered.contains("BODY-SENTINEL"));
        }

        #[tokio::test]
        async fn requests_waiting_on_a_rate_limit_or_started_later_never_reach_discord() {
            let mock = MockDiscord::start(|path| match path {
                "/channels/1/messages" => http(
                    200,
                    &[
                        ("X-RateLimit-Remaining", "0"),
                        ("X-RateLimit-Reset-After", "0.3"),
                    ],
                    "[]",
                ),
                "/channels/3/messages" => unauthorized(),
                _ => http(200, &[], "[]"),
            })
            .await;
            mock.client.execute(messages("1")).await.unwrap();
            let waiting = mock.client.execute_background(messages("1"));
            let trip = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                mock.client.execute(messages("3")).await
            };
            let (waiting, trip) = tokio::join!(waiting, trip);
            assert!(matches!(
                trip,
                Err(DiscordError::CredentialRejected {
                    http_status: Some(401),
                    ..
                })
            ));
            assert!(is_refused(&waiting), "the rate-limited request was sent");

            let concurrent = futures::future::join_all(
                (10..20).map(|id| mock.client.execute(messages(&id.to_string()))),
            )
            .await;
            assert!(concurrent.iter().all(is_refused));
            assert_eq!(mock.hits("/channels/1/messages"), 1);
            assert_eq!(mock.total_hits(), 2);
        }

        #[tokio::test]
        async fn a_401_after_a_429_retry_trips_the_credential() {
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let mock = MockDiscord::start(move |_| {
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    http(429, &[], r#"{"retry_after":0.05}"#)
                } else {
                    unauthorized()
                }
            })
            .await;
            let error = mock
                .client
                .execute_for_background(&messages("1"))
                .await
                .unwrap_err();
            assert_eq!(error.code, "credential_rejected");
            assert_eq!(error.http_status, Some(401));
            assert_eq!(mock.hits("/channels/1/messages"), 2);
            assert!(mock.client.credential_status().rejection.is_some());
        }

        #[tokio::test]
        async fn a_401_whose_body_fails_to_read_still_trips() {
            let mock = MockDiscord::start(|_| {
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n{\"code\":"
                    .to_string()
            })
            .await;
            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(error.code, "credential_rejected");
            assert_eq!(error.http_status, Some(401));
            assert_eq!(error.discord_code, None);
            assert!(is_refused(&mock.client.execute(messages("2")).await));
            assert_eq!(mock.total_hits(), 1);
        }

        #[tokio::test]
        async fn a_401_dropped_while_its_body_is_read_still_trips() {
            let mock = MockDiscord::start_with(|_| Reply {
                bytes: "HTTP/1.1 401 Unauthorized\r\nContent-Length: 4096\r\n\r\n{".into(),
                hold_open: true,
            })
            .await;
            let abandoned = tokio::time::timeout(
                Duration::from_millis(300),
                mock.client.execute(messages("1")),
            )
            .await;
            assert!(abandoned.is_err(), "the body never completes");
            let rejection = mock.client.credential_status().rejection.unwrap();
            assert_eq!(
                rejection.via,
                RejectionEvidence::Rest {
                    route: "GET /channels/{channel.id}/messages".into(),
                    http_status: 401,
                    discord_code: None
                }
            );
        }

        #[tokio::test]
        async fn concurrent_401s_log_one_error_and_never_the_token_or_body() {
            let (logs, _guard) = CapturedLogs::install();
            let mock = MockDiscord::start(|_| unauthorized()).await;
            let results = futures::future::join_all(
                (1..=8).map(|id| mock.client.execute(messages(&id.to_string()))),
            )
            .await;
            assert!(results
                .iter()
                .all(|r| matches!(r, Err(DiscordError::CredentialRejected { .. }))));
            assert!(is_refused(&mock.client.execute(messages("9")).await));
            let text = logs.text();
            assert!(!text.contains(SECRET), "token leaked into logs");
            assert!(!text.contains("BODY-SENTINEL"), "body leaked into logs");
            assert!(!text.contains("/channels/1/messages"), "raw path logged");
            let errors: Vec<_> = text.lines().filter(|l| l.contains(" ERROR ")).collect();
            assert_eq!(errors.len(), 1, "{errors:?}");
            assert!(errors[0].contains("route=GET /channels/{channel.id}/messages"));
            assert!(errors[0].contains("http_status=401"));
            assert!(text
                .lines()
                .any(|l| l.contains(" DEBUG ") && l.contains("not sent")));
            assert!(text.lines().any(|l| l.contains(" WARN ")
                && l.contains("status=401")
                && l.contains("discord_code=0")));
            assert!(
                !text.contains("Unauthorized"),
                "free-form upstream message text must not appear in logs: {text}"
            );
        }

        /// What `holds` recorded once it has `count` holds, or after 2 s.
        async fn recorded(holds: &test_gateway::RecordedHolds, count: usize) -> Vec<Hold> {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while holds.holds().len() < count && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            holds.holds()
        }

        #[tokio::test]
        async fn a_401_records_a_credential_rejected_hold_before_it_is_answered() {
            let mock = MockDiscord::start(|_| unauthorized()).await;
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            let client = mock.client_recording(Arc::clone(&holds));
            let tripped = client.execute(messages("1")).await;
            assert!(matches!(
                tripped,
                Err(DiscordError::CredentialRejected {
                    http_status: Some(401),
                    ..
                })
            ));
            assert_eq!(holds.holds(), vec![Hold::CredentialRejected]);
            assert!(is_refused(&client.execute(messages("2")).await));
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(
                holds.holds(),
                vec![Hold::CredentialRejected],
                "a refused call records nothing more"
            );
        }

        #[tokio::test]
        async fn concurrent_401s_record_one_hold() {
            let mock = MockDiscord::start(|_| unauthorized()).await;
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            let client = mock.client_recording(Arc::clone(&holds));
            let results = futures::future::join_all(
                (1..=8).map(|id| client.execute(messages(&id.to_string()))),
            )
            .await;
            assert!(results
                .iter()
                .all(|r| matches!(r, Err(DiscordError::CredentialRejected { .. }))));
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(holds.holds(), vec![Hold::CredentialRejected]);
        }

        #[tokio::test]
        async fn a_401_dropped_while_its_body_is_read_still_records_its_hold() {
            let mock = MockDiscord::start_with(|_| Reply {
                bytes: "HTTP/1.1 401 Unauthorized\r\nContent-Length: 4096\r\n\r\n{".into(),
                hold_open: true,
            })
            .await;
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            let client = mock.client_recording(Arc::clone(&holds));
            let abandoned =
                tokio::time::timeout(Duration::from_millis(300), client.execute(messages("1")))
                    .await;
            assert!(abandoned.is_err(), "the body never completes");
            assert_eq!(recorded(&holds, 1).await, vec![Hold::CredentialRejected]);
        }

        #[tokio::test]
        async fn a_hold_that_cannot_be_recorded_logs_one_error_without_the_token() {
            let (logs, _guard) = CapturedLogs::install();
            let mock = MockDiscord::start(|_| unauthorized()).await;
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            holds
                .failing
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let client = mock.client_recording(Arc::clone(&holds));
            assert!(matches!(
                client.execute(messages("1")).await,
                Err(DiscordError::CredentialRejected {
                    http_status: Some(401),
                    ..
                })
            ));
            assert!(holds.holds().is_empty());
            let text = logs.text();
            let unrecorded: Vec<_> = text
                .lines()
                .filter(|l| l.contains(" ERROR ") && l.contains("could not be recorded"))
                .collect();
            assert_eq!(unrecorded.len(), 1, "{text}");
            assert!(
                unrecorded[0].contains("hold=\"credential_rejected\""),
                "{text}"
            );
            assert!(!text.contains(SECRET), "token leaked into logs");
            assert!(!text.contains("BODY-SENTINEL"), "body leaked into logs");
        }

        #[tokio::test]
        async fn a_slow_hold_record_delays_the_401_answer_by_at_most_its_bound() {
            let (logs, _guard) = CapturedLogs::install();
            let mock = MockDiscord::start(|_| unauthorized()).await;
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            let (release, gate) = std::sync::mpsc::channel();
            *holds.gate.lock().unwrap() = Some(gate);
            let client = mock.client_recording(Arc::clone(&holds));
            let started = tokio::time::Instant::now();
            assert!(matches!(
                client.execute(messages("1")).await,
                Err(DiscordError::CredentialRejected { .. })
            ));
            assert!(started.elapsed() < Duration::from_secs(3));
            assert!(logs
                .text()
                .lines()
                .any(|l| l.contains(" WARN ") && l.contains("still being recorded")));
            release.send(()).unwrap();
            assert_eq!(recorded(&holds, 1).await, vec![Hold::CredentialRejected]);
        }

        #[tokio::test]
        async fn forbidden_with_a_resource_code_does_not_trip() {
            let mock = MockDiscord::start(|path| match path {
                "/channels/1/messages" => {
                    http(403, &[], r#"{"message":"Missing Access","code":50001}"#)
                }
                _ => http(200, &[], "[]"),
            })
            .await;
            let error = mock.client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(error.code, "forbidden");
            assert_eq!(error.credential_rejection, None);
            assert!(mock.client.credential_status().rejection.is_none());
            mock.client.execute(messages("2")).await.unwrap();
            assert_eq!(mock.hits("/channels/2/messages"), 1);
        }

        #[tokio::test]
        async fn forbidden_never_trips_for_user_or_bot_tokens_with_or_without_a_discord_code() {
            const CLOUDFLARE: &str =
                "<html><head><title>Access denied | Cloudflare</title></head></html>";
            let mock = MockDiscord::start(|path| match path {
                "/channels/1/messages" => {
                    http(403, &[], r#"{"message":"Missing Access","code":50001}"#)
                }
                "/channels/2/messages" => http(403, &[], CLOUDFLARE),
                _ => http(200, &[], "[]"),
            })
            .await;
            for kind in [TokenKind::User, TokenKind::Bot] {
                let client = mock.client_as(kind);
                for (channel, discord_code) in [("1", Some(50001)), ("2", None)] {
                    let error = client.execute_for(&messages(channel)).await.unwrap_err();
                    assert_eq!(error.http_status, Some(403), "{kind:?} {channel}");
                    assert_eq!(error.discord_code, discord_code, "{kind:?} {channel}");
                    assert_eq!(error.credential_rejection, None, "{kind:?} {channel}");
                    assert!(!error.is_credential_rejected(), "{kind:?} {channel}");
                    assert!(client.credential_status().rejection.is_none());
                }
                client.execute(messages("3")).await.unwrap();
            }
            assert_eq!(mock.hits("/channels/3/messages"), 2);
        }

        /// A Gateway session identifying with the mock client's credential.
        async fn gateway_session(
            mock: &MockDiscord,
        ) -> (
            test_gateway::Socket,
            test_gateway::Answer,
            tokio::task::JoinHandle<()>,
        ) {
            let (client, server) = test_gateway::connection().await;
            let (answer, session) = test_gateway::spawn_session(
                client,
                Arc::clone(&mock.client.credential) as _,
                Duration::from_secs(2),
                Duration::from_millis(100),
            );
            (server, answer, session)
        }

        #[tokio::test]
        async fn ready_auth_token_is_adopted_even_when_the_caller_stopped_waiting() {
            let (logs, _guard) = CapturedLogs::install();
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            mock.client.execute(messages("1")).await.unwrap();
            let (mut server, answer, session) = gateway_session(&mock).await;
            assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
            drop(answer);
            test_gateway::ready(&mut server, Some(REPLACEMENT)).await;
            session.await.unwrap();

            mock.client.execute(messages("2")).await.unwrap();
            let sent = mock.authorizations.lock().unwrap().clone();
            assert!(sent.len() == 2);
            assert!(
                sent[0] == SECRET,
                "the first request used the configured token"
            );
            assert!(sent[1] == REPLACEMENT, "later requests use the READY token");
            let status = serde_json::to_value(mock.client.credential_status()).unwrap();
            assert_eq!(status["status"], "ok");
            assert_eq!(status["rotated"], true);
            assert!(status["rotated_at"].is_string());
            let text = logs.text();
            let rendered = format!("{:?} {status} {text}", mock.client);
            assert!(!rendered.contains(REPLACEMENT), "replacement token leaked");
            assert!(!rendered.contains(SECRET), "configured token leaked");
            assert!(text.contains("auth_token_present=true"));
            assert!(text.contains("auth_token_rejected=false"));
            assert!(text.contains("superseded"));
        }

        #[tokio::test]
        async fn ready_auth_token_rotates_under_the_browser_profile_and_keeps_its_headers() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            let browser = mock
                .client_as(TokenKind::User)
                .with_client_profile(ClientProfile::Browser(
                    crate::client_profile::BrowserFingerprint::new(
                        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0",
                        692_354,
                        "ja",
                        "Asia/Tokyo",
                        crate::client_profile::LaunchIds::generate(),
                    )
                    .unwrap(),
                ))
                .unwrap();
            let profile = browser.client_profile().clone();
            browser.execute(messages("1")).await.unwrap();

            let (client, mut server) = test_gateway::connection().await;
            let (answer, session) = test_gateway::spawn_session_as(
                client,
                Arc::clone(&browser.credential) as _,
                profile.clone(),
                Duration::from_secs(2),
                Duration::from_millis(100),
            );
            let identify = test_gateway::hello_answer(&mut server, 10_000)
                .await
                .unwrap();
            assert_eq!(identify["op"], 2);
            assert!(identify["d"]["token"] == SECRET);
            assert_eq!(identify["d"]["properties"], profile.identify_properties());
            assert_eq!(
                identify["d"]["presence"],
                profile.identify_presence().unwrap()
            );
            test_gateway::ready(&mut server, Some(REPLACEMENT)).await;
            answer.await.unwrap().unwrap();
            session.await.unwrap();

            browser.execute(messages("2")).await.unwrap();
            let sent = mock.headers.lock().unwrap().clone();
            assert_eq!(sent.len(), 2);
            for (request, token) in sent.iter().zip([SECRET, REPLACEMENT]) {
                assert!(
                    request["authorization"] == token,
                    "the wrong token was sent"
                );
                assert_eq!(request["user-agent"], profile.user_agent());
                for (name, value) in profile.rest_headers() {
                    assert_eq!(request[name], value, "{name}");
                }
            }
            assert!(browser.credential_status().rotated_at.is_some());
            assert!(mock.client.credential_status().rotated_at.is_none());
        }

        #[tokio::test]
        async fn ready_without_auth_token_changes_nothing() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            let (mut server, answer, session) = gateway_session(&mock).await;
            assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
            test_gateway::ready(&mut server, None).await;
            assert_eq!(answer.await.unwrap().unwrap().account_user_id, "7");
            session.await.unwrap();
            mock.client.execute(messages("1")).await.unwrap();
            let sent = mock.authorizations.lock().unwrap().clone();
            assert!(sent.len() == 1 && sent[0] == SECRET);
            assert_eq!(mock.client.credential_status().rotated_at, None);
        }

        #[tokio::test]
        async fn a_rest_401_before_hello_keeps_identify_off_the_wire() {
            let mock = MockDiscord::start(|_| unauthorized()).await;
            let (mut server, answer, session, holds) = recorded_gateway_session(&mock).await;
            mock.client.execute(messages("1")).await.unwrap_err();
            assert_eq!(
                test_gateway::hello(&mut server, 10_000).await,
                None,
                "IDENTIFY was sent with a rejected token"
            );
            let result = answer.await.unwrap();
            assert!(
                matches!(result, Err(ObservationError::CredentialRejected(_))),
                "{result:?}"
            );
            session.await.unwrap();
            assert_eq!(
                holds.holds(),
                [Hold::CredentialRejected],
                "a rejection during the session is recorded"
            );
        }

        /// [`gateway_session`] recording its holds.
        async fn recorded_gateway_session(
            mock: &MockDiscord,
        ) -> (
            test_gateway::Socket,
            test_gateway::Answer,
            tokio::task::JoinHandle<()>,
            Arc<test_gateway::RecordedHolds>,
        ) {
            let (client, server) = test_gateway::connection().await;
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            let (answer, session) = test_gateway::spawn_recorded_session(
                client,
                Arc::clone(&mock.client.credential) as _,
                Arc::clone(&holds),
                Duration::from_secs(2),
                Duration::from_millis(100),
            );
            (server, answer, session, holds)
        }

        #[tokio::test]
        async fn close_4004_rejects_the_credential_even_when_the_caller_stopped_waiting() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            let (mut server, answer, session, holds) = recorded_gateway_session(&mock).await;
            assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
            drop(answer);
            test_gateway::close(&mut server, 4004).await;
            session.await.unwrap();
            let rejection = mock.client.credential_status().rejection.unwrap();
            assert_eq!(
                rejection.via,
                RejectionEvidence::Gateway { close_code: 4004 }
            );
            assert_eq!(
                holds.holds(),
                [Hold::CredentialRejected],
                "recorded although the caller stopped waiting"
            );
            assert!(is_refused(&mock.client.execute(messages("1")).await));
            assert_eq!(mock.total_hits(), 0);
        }

        #[tokio::test]
        async fn a_hold_that_cannot_be_recorded_is_logged_and_the_latch_stays() {
            let (logs, _guard) = CapturedLogs::install();
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            let (mut server, answer, session, holds) = recorded_gateway_session(&mock).await;
            holds
                .failing
                .store(true, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
            test_gateway::close(&mut server, 4004).await;
            let result = answer.await.unwrap();
            assert!(
                matches!(result, Err(ObservationError::CredentialRejected(_))),
                "{result:?}"
            );
            session.await.unwrap();
            assert!(holds.holds().is_empty());
            let text = logs.text();
            assert!(
                text.contains("ERROR") && text.contains("could not be recorded"),
                "{text}"
            );
            assert!(text.contains("credential_rejected"), "{text}");
            assert!(mock.client.credential_status().rejection.is_some());
        }

        #[tokio::test]
        async fn an_observation_after_a_rejection_records_it_without_connecting() {
            use crate::account_observation::AccountObserver;
            let mock = MockDiscord::start(|_| unauthorized()).await;
            mock.client.execute(messages("1")).await.unwrap_err();
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            let result = mock
                .client
                .observe_account(Arc::clone(&holds) as _, ())
                .await;
            assert!(
                matches!(result, Err(ObservationError::CredentialRejected(_))),
                "{result:?}"
            );
            assert_eq!(holds.holds(), [Hold::CredentialRejected]);
        }

        #[tokio::test]
        async fn other_gateway_closes_keep_their_code_and_leave_the_credential_alone() {
            let mock = MockDiscord::start(|_| http(200, &[], "[]")).await;
            for code in [4000, 4008, 4009, 4010, 4014] {
                let (mut server, answer, session) = gateway_session(&mock).await;
                assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
                test_gateway::close(&mut server, code).await;
                let result = answer.await.unwrap();
                assert!(
                    matches!(result, Err(ObservationError::Closed { code: Some(c), .. }) if c == code),
                    "{code}: {result:?}"
                );
                session.await.unwrap();
            }
            assert!(mock.client.credential_status().rejection.is_none());
        }

        #[tokio::test]
        async fn a_stalled_401_body_stops_requests_started_after_its_status_line() {
            let mock = MockDiscord::start_with(|path| match path {
                "/channels/1/messages" => Reply {
                    bytes: "HTTP/1.1 401 Unauthorized\r\nContent-Length: 4096\r\n\r\n{".into(),
                    hold_open: true,
                },
                _ => Reply {
                    bytes: http(200, &[], "[]"),
                    hold_open: false,
                },
            })
            .await;
            let stalled = mock.client.execute(messages("1"));
            let later = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                mock.client.execute(messages("2")).await
            };
            let (stalled, later) = tokio::join!(stalled, later);
            assert!(is_refused(&later), "{later:?}");
            assert_eq!(mock.hits("/channels/2/messages"), 0);
            assert!(matches!(
                stalled,
                Err(DiscordError::CredentialRejected {
                    http_status: Some(401),
                    ..
                })
            ));
        }

        #[tokio::test]
        async fn a_final_401_for_a_replaced_token_is_superseded_not_rejected() {
            let shared: Arc<std::sync::OnceLock<Arc<Credential>>> = Arc::default();
            let rotating = Arc::clone(&shared);
            let issued = std::sync::atomic::AtomicUsize::new(0);
            let mock = MockDiscord::start(move |_| {
                // Every attempt is answered after a READY replaced the token it carried.
                let credential = rotating.get().unwrap();
                let (generation, _) = credential.identify_token().unwrap();
                let n = issued.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let token = Token::new(format!("FAKE-ROTATED-TOKEN-{n}")).unwrap();
                credential.on_ready(generation, Some(token));
                unauthorized()
            })
            .await;
            let holds = Arc::new(test_gateway::RecordedHolds::default());
            let client = mock.client_recording(Arc::clone(&holds));
            shared
                .set(Arc::clone(&client.credential))
                .unwrap_or_else(|_| unreachable!());
            let error = client.execute_for(&messages("1")).await.unwrap_err();
            assert_eq!(error.code, "credential_superseded");
            assert!(error.retryable);
            assert!(error.is_credential_superseded());
            assert!(!error.is_credential_rejected());
            assert_eq!(error.http_status, Some(401));
            assert_eq!(error.discord_code, Some(0));
            assert_eq!(mock.hits("/channels/1/messages"), 3);
            assert!(client.credential_status().rejection.is_none());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(holds.holds().is_empty(), "a superseded 401 records no hold");
        }

        #[tokio::test]
        async fn rejected_credential_never_opens_a_gateway_session() {
            let mock = MockDiscord::start(|_| unauthorized()).await;
            mock.client.execute(messages("1")).await.unwrap_err();
            let started = Instant::now();
            let error = mock
                .client
                .observe_account(Arc::new(test_gateway::RecordedHolds::default()), ())
                .await
                .unwrap_err();
            assert!(matches!(error, ObservationError::CredentialRejected(_)));
            assert!(started.elapsed() < Duration::from_millis(100));
        }

        /// Holds every IDENTIFY, so a started session never connects.
        struct HoldingLedger;

        impl crate::gateway_session::SessionLedger for HoldingLedger {
            fn admit_identify(
                &self,
                _since: chrono::DateTime<chrono::Utc>,
                _at: chrono::DateTime<chrono::Utc>,
                _policy: &mut dyn FnMut(
                    &[crate::gateway_session::LoggedIdentify],
                )
                    -> Option<crate::gateway_session::Deferral>,
            ) -> Result<crate::gateway_session::Admission, crate::gateway_session::LedgerError>
            {
                Ok(crate::gateway_session::Admission::Held("test_hold"))
            }
            fn release_identify(
                &self,
                _at: chrono::DateTime<chrono::Utc>,
            ) -> Result<(), crate::gateway_session::LedgerError> {
                Ok(())
            }
            fn mark_ready(
                &self,
                _at: chrono::DateTime<chrono::Utc>,
            ) -> Result<(), crate::gateway_session::LedgerError> {
                Ok(())
            }
            fn mark_stable(
                &self,
                _at: chrono::DateTime<chrono::Utc>,
            ) -> Result<(), crate::gateway_session::LedgerError> {
                Ok(())
            }
        }

        impl crate::gateway_session::HoldLedger for HoldingLedger {
            fn note_hold(&self, _hold: crate::gateway_session::Hold) {}

            fn record_hold(
                &self,
                _hold: Hold,
                _at: chrono::DateTime<chrono::Utc>,
            ) -> Result<(), crate::gateway_session::LedgerError> {
                Ok(())
            }
        }

        #[tokio::test]
        async fn a_client_starts_one_persistent_session_only() {
            use crate::gateway_session::{
                GatewaySessionStarter, SessionConfig, SessionStartError, SessionState,
            };
            let mock = MockDiscord::start(|_| unauthorized()).await;
            let first = mock
                .client
                .start_gateway_session(Arc::new(HoldingLedger), SessionConfig::default())
                .unwrap();
            let second = mock
                .client
                .start_gateway_session(Arc::new(HoldingLedger), SessionConfig::default());
            assert!(matches!(second, Err(SessionStartError::AlreadyStarted)));
            tokio::time::sleep(Duration::from_millis(50)).await;
            let status = first.monitor().status();
            assert_eq!(status.state, SessionState::Held);
            assert_eq!(status.state_reason.as_deref(), Some("test_hold"));
            first.shutdown().await;
        }
    }

    mod dual_backend_parity {
        use super::*;
        use crate::account_observation::test_gateway;
        use crate::client_profile::{BrowserFingerprint, LaunchIds};
        use crate::gateway_session::Hold;
        #[cfg(feature = "chromium-transport")]
        use crate::transport::InstallationId;
        use crate::transport::{
            AcceptLanguage, ChromiumTransportConfig, CookieSeed, HttpTransportConfig,
            HttpTransportError, HttpTransportKind,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Mutex;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        const EDGE_148_UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0";
        const COOKIE_SENTINEL: &str = "COOKIE_SENTINEL_DO_NOT_LOG_98765";

        fn browser_profile() -> ClientProfile {
            ClientProfile::Browser(
                BrowserFingerprint::new(
                    EDGE_148_UA,
                    693_686,
                    "ja",
                    "Asia/Tokyo",
                    LaunchIds::generate(),
                )
                .unwrap(),
            )
        }

        #[cfg(feature = "chromium-transport")]
        fn messages(channel_id: &str) -> DiscordRequest {
            DiscordRequest::GetMessages {
                channel_id: channel_id.to_string(),
                limit: 1,
                before: None,
                after: None,
                around: None,
            }
        }

        fn active_backends() -> Vec<HttpTransportKind> {
            #[cfg(feature = "chromium-transport")]
            {
                vec![HttpTransportKind::Rustls, HttpTransportKind::Chromium]
            }
            #[cfg(not(feature = "chromium-transport"))]
            {
                vec![HttpTransportKind::Rustls]
            }
        }

        fn build_client(
            kind: HttpTransportKind,
            base: &str,
            cookie_seed: Option<CookieSeed>,
            accept_language: Option<AcceptLanguage>,
        ) -> DiscordClient {
            let transport = match kind {
                HttpTransportKind::Rustls => HttpTransportConfig::Rustls,
                HttpTransportKind::Chromium => {
                    HttpTransportConfig::Chromium(ChromiumTransportConfig {
                        accept_language,
                        installation_id: None,
                        cookie_seed,
                    })
                }
            };
            DiscordClient::from_config(
                Token::new(SECRET).unwrap(),
                DiscordClientConfig::for_loopback_test(TokenKind::User, base.to_string(), 4)
                    .with_profile(browser_profile())
                    .with_transport(transport),
            )
            .unwrap()
        }

        fn capture_logs_default(
            max_level: tracing::Level,
        ) -> (Arc<Mutex<Vec<u8>>>, tracing::subscriber::DefaultGuard) {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
            let logs_buf: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
            #[derive(Clone)]
            struct BufWriter(Arc<Mutex<Vec<u8>>>);
            impl std::io::Write for BufWriter {
                fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(buf);
                    Ok(buf.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let subscriber = tracing_subscriber::fmt()
                .with_writer({
                    let w = BufWriter(Arc::clone(&logs_buf));
                    move || w.clone()
                })
                .with_ansi(false)
                .with_max_level(max_level)
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);
            (logs_buf, guard)
        }

        async fn read_req(stream: &mut tokio::net::TcpStream) -> (String, Vec<(String, String)>) {
            let mut reader = BufReader::new(stream);
            let mut req_line = String::new();
            reader.read_line(&mut req_line).await.unwrap();
            let path = req_line
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .to_string();
            let mut headers = Vec::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                let trimmed = line.trim_end_matches(['\r', '\n']);
                if trimmed.is_empty() {
                    break;
                }
                if let Some((k, v)) = trimmed.split_once(':') {
                    headers.push((k.to_string(), v.trim().to_string()));
                }
            }
            (path, headers)
        }

        #[test]
        fn unified_constructor_enforces_profile_feature_and_origin_constraints() {
            // Chromium transport requires the browser profile (errors on Reader).
            let err = DiscordClient::from_config(
                Token::new(SECRET).unwrap(),
                DiscordClientConfig::new(TokenKind::User, 4)
                    .with_profile(ClientProfile::Reader)
                    .with_transport(HttpTransportConfig::Chromium(
                        ChromiumTransportConfig::default(),
                    )),
            )
            .unwrap_err();
            assert!(matches!(
                err,
                DiscordError::TransportConfig(HttpTransportError::RequiresBrowserProfile)
            ));

            // M3: reject arbitrary hosts, localhost, userinfo, query, and fragment on ALL constructors.
            for bad_base in [
                "http://evil.invalid/api/v9",
                "https://evil.invalid/api/v9",
                "http://discord.com/api/v9",
                "https://sub.discord.com/api/v9",
                "https://discord.com:8443/api/v9",
                "http://localhost:8080/api/v9",
                "https://user:pass@discord.com/api/v9",
                "https://discord.com/api/v9?leak=1",
                "https://discord.com/api/v9#frag",
                "http://user:pass@127.0.0.1:8080",
                "http://127.0.0.1:8080?q=1",
                "http://127.0.0.1:8080#frag",
            ] {
                assert!(
                    DiscordClient::with_options(
                        Token::new(SECRET).unwrap(),
                        TokenKind::User,
                        bad_base.to_string(),
                        4,
                    )
                    .is_err(),
                    "must reject {bad_base}"
                );
            }

            // Mutually exclusive loopback policy: for_loopback_test MUST reject
            // the production origin so offline tests can never accidentally point at Discord.
            for prod_url in [
                API_BASE,
                "https://discord.com",
                "https://discord.com:443/api/v9",
            ] {
                assert!(
                    DiscordClient::from_config(
                        Token::new(SECRET).unwrap(),
                        DiscordClientConfig::for_loopback_test(
                            TokenKind::User,
                            prod_url.to_string(),
                            4,
                        ),
                    )
                    .is_err(),
                    "for_loopback_test must reject production origin {prod_url}"
                );
            }

            // M2: DiscordClientConfig Debug redacts userinfo, path, query, and fragment.
            let dirty_cfg = DiscordClientConfig::for_loopback_test(
                TokenKind::User,
                "http://USER_SENTINEL:PASS_SENTINEL@127.0.0.1:8080/secret?k=QUERY_SENTINEL#FRAG_SENTINEL".to_string(),
                4,
            );
            let cfg_dbg = format!("{dirty_cfg:?}");
            assert!(cfg_dbg.contains("http://127.0.0.1:8080"), "{cfg_dbg}");
            for sentinel in [
                "USER_SENTINEL",
                "PASS_SENTINEL",
                "QUERY_SENTINEL",
                "FRAG_SENTINEL",
                "/secret",
            ] {
                assert!(
                    !cfg_dbg.contains(sentinel),
                    "config Debug leaked {sentinel}: {cfg_dbg}"
                );
            }

            // M2: DiscordError::Api Display never includes upstream response body excerpts.
            let api_err = DiscordError::Api {
                status: 500,
                body: "UPSTREAM_BODY_SENTINEL".to_string(),
            };
            assert_eq!(api_err.to_string(), "discord api error: status 500");
            assert!(!api_err.to_string().contains("UPSTREAM_BODY_SENTINEL"));

            #[cfg(not(feature = "chromium-transport"))]
            {
                let err = DiscordClient::from_config(
                    Token::new(SECRET).unwrap(),
                    DiscordClientConfig::new(TokenKind::User, 4)
                        .with_profile(browser_profile())
                        .with_transport(HttpTransportConfig::Chromium(
                            ChromiumTransportConfig::default(),
                        )),
                )
                .unwrap_err();
                assert!(matches!(
                    err,
                    DiscordError::TransportConfig(HttpTransportError::FeatureDisabled)
                ));
            }

            #[cfg(feature = "chromium-transport")]
            {
                let client = DiscordClient::from_config(
                    Token::new(SECRET).unwrap(),
                    DiscordClientConfig::new(TokenKind::User, 4)
                        .with_profile(browser_profile())
                        .with_transport(HttpTransportConfig::Chromium(ChromiumTransportConfig {
                            accept_language: None,
                            installation_id: None,
                            cookie_seed: Some(
                                CookieSeed::parse(&format!("__dcfduid={COOKIE_SENTINEL}")).unwrap(),
                            ),
                        })),
                )
                .unwrap();
                assert_eq!(client.http_transport(), HttpTransportKind::Chromium);
                // M3: production seed is scoped strictly to https://discord.com/ (Secure).
                assert!(client
                    .transport
                    .has_cookies_for_test("https://discord.com/api/v9/users/@me"));
                assert!(!client
                    .transport
                    .has_cookies_for_test("http://discord.com/api/v9/users/@me"));
                assert!(!client
                    .transport
                    .has_cookies_for_test("http://127.0.0.1:8080/api/v9/users/@me"));
                let debug = format!("{client:?}");
                assert!(!debug.contains(SECRET));
                assert!(!debug.contains(COOKIE_SENTINEL));
                assert!(debug.contains("https://discord.com"));
                assert!(!debug.contains("/api/v9"));
                assert!(debug.contains("chromium"));

                // Reconfiguring with another browser profile preserves Chromium (never downgrades).
                let updated = client.with_client_profile(browser_profile()).unwrap();
                assert_eq!(updated.http_transport(), HttpTransportKind::Chromium);

                // Reconfiguring with Reader profile on a Chromium client is refused.
                let err = updated
                    .with_client_profile(ClientProfile::Reader)
                    .unwrap_err();
                assert!(matches!(
                    err,
                    DiscordError::TransportConfig(HttpTransportError::RequiresBrowserProfile)
                ));
            }
        }

        #[tokio::test]
        async fn both_backends_refuse_redirects_and_never_hit_second_listener() {
            for kind in active_backends() {
                let target_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr_b = target_b.local_addr().unwrap();
                let hits_b = Arc::new(AtomicUsize::new(0));
                let hits_b_c = Arc::clone(&hits_b);
                let server_b = tokio::spawn(async move {
                    if let Ok((mut s, _)) = target_b.accept().await {
                        hits_b_c.fetch_add(1, Ordering::SeqCst);
                        let _ = s
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                            .await;
                    }
                });

                let target_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr_a = target_a.local_addr().unwrap();
                let server_a = tokio::spawn(async move {
                    let (mut s, _) = target_a.accept().await.unwrap();
                    let _ = read_req(&mut s).await;
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://{addr_b}/steal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    s.write_all(resp.as_bytes()).await.unwrap();
                });

                let client = build_client(kind, &format!("http://{addr_a}"), None, None);
                let err = client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap_err();
                assert!(
                    matches!(err, DiscordError::Api { status: 302, .. }),
                    "{kind}: {err:?}"
                );
                server_a.await.unwrap();
                tokio::time::sleep(Duration::from_millis(40)).await;
                assert_eq!(hits_b.load(Ordering::SeqCst), 0, "{kind} followed redirect");
                server_b.abort();
            }
        }

        #[tokio::test]
        async fn both_backends_latch_401_record_hold_and_purge_cookies_while_body_is_still_blocked()
        {
            for kind in active_backends() {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let hits = Arc::new(AtomicUsize::new(0));
                let hits_c = Arc::clone(&hits);
                let headers_sent = Arc::new(tokio::sync::Notify::new());
                let headers_sent_c = Arc::clone(&headers_sent);
                let release_body = Arc::new(tokio::sync::Notify::new());
                let release_body_c = Arc::clone(&release_body);

                let server = tokio::spawn(async move {
                    let (mut s, _) = listener.accept().await.unwrap();
                    hits_c.fetch_add(1, Ordering::SeqCst);
                    let _ = read_req(&mut s).await;
                    // Send 401 status + Set-Cookie, then block BEFORE body bytes arrive.
                    let head = "HTTP/1.1 401 Unauthorized\r\nSet-Cookie: __dcfduid=late_after_401; Path=/\r\nContent-Length: 40\r\n\r\n";
                    s.write_all(head.as_bytes()).await.unwrap();
                    s.flush().await.unwrap();
                    headers_sent_c.notify_one();
                    release_body_c.notified().await;
                    let _ = s
                        .write_all(br#"{"code":0,"message":"401: Unauthorized"}"#)
                        .await;
                });

                let holds = Arc::new(test_gateway::RecordedHolds::default());
                let seed = CookieSeed::parse(&format!("__dcfduid={COOKIE_SENTINEL}")).unwrap();
                let base = format!("http://{addr}");
                let client = Arc::new(
                    build_client(kind, &base, Some(seed), None)
                        .with_hold_ledger(Arc::clone(&holds) as _),
                );
                let check_uri = format!("{base}/users/@me");
                if kind == HttpTransportKind::Chromium {
                    assert!(client.transport.has_cookies_for_test(&check_uri));
                }

                let c1 = Arc::clone(&client);
                let req1 =
                    tokio::spawn(async move { c1.execute(DiscordRequest::GetCurrentUser).await });

                // Wait until 401 headers are on the wire and body is STILL blocked.
                tokio::time::timeout(Duration::from_secs(5), headers_sent.notified())
                    .await
                    .expect("timed out waiting for 401 headers");
                let deadline = Instant::now() + Duration::from_secs(1);
                while (client.credential_status().rejection.is_none() || holds.holds().is_empty())
                    && Instant::now() < deadline
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }

                // M5: Assert latch, persistent hold, purged cookie jar, AND immediate
                // second-request refusal WHILE req1's body is still blocked.
                assert!(
                    client.credential_status().rejection.is_some(),
                    "{kind}: latch must trip before body finishes"
                );
                assert_eq!(
                    holds.holds(),
                    vec![Hold::CredentialRejected],
                    "{kind}: hold must be recorded while body is still blocked"
                );
                if kind == HttpTransportKind::Chromium {
                    assert!(
                        !client.transport.has_cookies_for_test(&check_uri),
                        "Chromium cookie jar must be purged while 401 body is still blocked"
                    );
                }
                assert!(
                    !req1.is_finished(),
                    "{kind}: req1 should still be blocked on body"
                );

                let err2 = client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap_err();
                assert!(matches!(
                    err2,
                    DiscordError::CredentialRejected {
                        http_status: None,
                        ..
                    }
                ));
                assert_eq!(hits.load(Ordering::SeqCst), 1);

                // Release the blocked body and verify req1 completes cleanly.
                release_body.notify_one();
                let err1 = req1.await.unwrap().unwrap_err();
                assert!(
                    matches!(
                        err1,
                        DiscordError::CredentialRejected {
                            http_status: Some(401),
                            ..
                        }
                    ),
                    "{kind}: {err1:?}"
                );
                server.await.unwrap();
            }
        }

        #[tokio::test]
        async fn both_backends_handle_429_early_global_cooldown_duplicate_headers_and_measured_retry(
        ) {
            for kind in active_backends() {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let hits = Arc::new(AtomicUsize::new(0));
                let hits_c = Arc::clone(&hits);
                let arrivals: Arc<Mutex<Vec<(String, Instant)>>> = Arc::new(Mutex::new(Vec::new()));
                let arrivals_c = Arc::clone(&arrivals);
                let headers_sent = Arc::new(tokio::sync::Notify::new());
                let headers_sent_c = Arc::clone(&headers_sent);
                let release_body = Arc::new(tokio::sync::Notify::new());
                let release_body_c = Arc::clone(&release_body);

                // Accept all 3 connections CONCURRENTLY so if early global 429
                // enforcement were disabled, `other_route` would be accepted and
                // recorded immediately while Req 0's 429 body is still stalled.
                let server = tokio::spawn(async move {
                    let mut handlers = Vec::new();
                    for idx in 0..3 {
                        let (mut s, _) = listener.accept().await.unwrap();
                        let arrived_at = Instant::now();
                        let hit_n = hits_c.fetch_add(1, Ordering::SeqCst) + 1;
                        let arrivals_i = Arc::clone(&arrivals_c);
                        let headers_sent_i = Arc::clone(&headers_sent_c);
                        let release_body_i = Arc::clone(&release_body_c);
                        handlers.push(tokio::spawn(async move {
                            let (path, _) = read_req(&mut s).await;
                            arrivals_i.lock().unwrap().push((path.clone(), arrived_at));
                            if idx == 0 && hit_n == 1 {
                                let body = br#"{"retry_after":0.25,"global":true}"#;
                                let mut head = Vec::new();
                                head.extend_from_slice(b"HTTP/1.1 429 Too Many Requests\r\n");
                                head.extend_from_slice(b"X-Unrelated-Binary: \xff\xfe\xfd\r\n");
                                head.extend_from_slice(b"X-RateLimit-Remaining: 0\r\n");
                                head.extend_from_slice(b"X-RateLimit-Reset-After: 0.25\r\n");
                                head.extend_from_slice(b"Retry-After: 0.25\r\n");
                                head.extend_from_slice(b"Retry-After: 99\r\n");
                                head.extend_from_slice(b"X-RateLimit-Scope: global\r\n");
                                head.extend_from_slice(
                                    format!(
                                        "Content-Length: {}\r\nConnection: close\r\n\r\n",
                                        body.len()
                                    )
                                    .as_bytes(),
                                );
                                s.write_all(&head).await.unwrap();
                                s.flush().await.unwrap();
                                headers_sent_i.notify_one();
                                let _ = tokio::time::timeout(
                                    Duration::from_secs(5),
                                    release_body_i.notified(),
                                )
                                .await;
                                let _ = s.write_all(body).await;
                            } else {
                                let resp_body = if path.contains("guilds") {
                                    b"[]".as_slice()
                                } else {
                                    br#"{"id":"123"}"#.as_slice()
                                };
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    resp_body.len()
                                );
                                let _ = s.write_all(resp.as_bytes()).await;
                                let _ = s.write_all(resp_body).await;
                            }
                        }));
                    }
                    for h in handlers {
                        let _ = h.await;
                    }
                });

                let client = Arc::new(build_client(kind, &format!("http://{addr}"), None, None));
                let c1 = Arc::clone(&client);
                let req1 =
                    tokio::spawn(async move { c1.execute(DiscordRequest::GetCurrentUser).await });

                // Wait until 429 headers arrived and body is STILL stalled.
                tokio::time::timeout(Duration::from_secs(5), headers_sent.notified())
                    .await
                    .expect("timed out waiting for 429 headers");
                let deadline = Instant::now() + Duration::from_secs(1);
                while client.metrics().snapshot().rate_limit_hits == 0 && Instant::now() < deadline
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let cooldown_marked_at = Instant::now();

                // Probe a DIFFERENT route while req1's 429 body is STILL stalled
                // and the listener is actively accepting concurrently.
                let c2 = Arc::clone(&client);
                let other_route = tokio::spawn(async move {
                    c2.execute(DiscordRequest::ListGuilds {
                        limit: 100,
                        before: None,
                        after: None,
                    })
                    .await
                });
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(
                    hits.load(Ordering::SeqCst),
                    1,
                    "{kind}: different route hit concurrent listener while 429 body was still stalled"
                );

                // Release req1's body and verify both post-429 arrivals waited for
                // the global cooldown independently.
                release_body.notify_one();
                let (r1, r2) = tokio::time::timeout(Duration::from_secs(5), async {
                    tokio::join!(req1, other_route)
                })
                .await
                .expect("timed out waiting for 429 retry and other_route");
                assert_eq!(r1.unwrap().unwrap()["id"], "123");
                assert!(r2.unwrap().unwrap().is_array());
                assert_eq!(hits.load(Ordering::SeqCst), 3);
                assert_eq!(client.metrics().snapshot().rate_limit_hits, 1);
                tokio::time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("timed out waiting for 429 server")
                    .unwrap();

                let recorded_arrivals = arrivals.lock().unwrap();
                assert_eq!(recorded_arrivals.len(), 3);
                let first_at = recorded_arrivals[0].1;
                for (path, arrived_at) in &recorded_arrivals[1..] {
                    let wait_from_first = arrived_at.saturating_duration_since(first_at);
                    assert!(
                        wait_from_first >= Duration::from_millis(200),
                        "{kind}: arrival for {path} happened too early ({wait_from_first:?}, cooldown marked at {:?})",
                        cooldown_marked_at.saturating_duration_since(first_at)
                    );
                }
            }
        }

        #[tokio::test]
        async fn both_backends_never_log_upstream_error_message_or_body_sentinels() {
            const MARKER: &str = "UPSTREAM_REFLECTION_SENTINEL_98765";
            for kind in active_backends() {
                for status in [404u16, 500u16, 401u16] {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let addr = listener.local_addr().unwrap();
                    let server = tokio::spawn(async move {
                        let (mut s, _) = listener.accept().await.unwrap();
                        let _ = read_req(&mut s).await;
                        let body = format!(
                            r#"{{"code":50001,"message":"{MARKER} detailed","extra":"{MARKER}_raw"}}"#
                        );
                        let resp = format!(
                            "HTTP/1.1 {status} Err\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        s.write_all(resp.as_bytes()).await.unwrap();
                    });

                    let client = build_client(kind, &format!("http://{addr}"), None, None);
                    let (logs_buf, _guard) = capture_logs_default(tracing::Level::DEBUG);
                    let err = client
                        .execute(DiscordRequest::GetCurrentUser)
                        .await
                        .unwrap_err();
                    drop(_guard);

                    let log_text = String::from_utf8(logs_buf.lock().unwrap().clone()).unwrap();
                    assert!(
                        !log_text.contains(MARKER),
                        "{kind} status={status} leaked upstream marker into logs: {log_text}"
                    );
                    assert!(
                        !err.to_string().contains(MARKER),
                        "{kind} status={status} leaked marker into error Display: {err}"
                    );
                    assert!(
                        log_text.contains(&format!("status={status}"))
                            && log_text.contains("discord_code=50001"),
                        "{kind} status={status} should log numeric status and discord_code: {log_text}"
                    );
                    server.await.unwrap();
                }
            }
        }

        #[tokio::test]
        async fn both_backends_stop_collecting_error_body_at_cap_before_stalled_tail() {
            // M5: Prove collection stops at MAX_API_ERROR_BODY (64 KiB) BEFORE
            // 512-byte truncation: server sends >64 KiB then stalls the remaining
            // ~1 MiB behind a barrier. Unbounded collection would block for the
            // full 2s ERROR_BODY_TIMEOUT; bounded collection returns immediately.
            for kind in active_backends() {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let release_tail = Arc::new(tokio::sync::Notify::new());
                let release_tail_c = Arc::clone(&release_tail);

                let server = tokio::spawn(async move {
                    let (mut s, _) = listener.accept().await.unwrap();
                    let _ = read_req(&mut s).await;
                    let total_len: usize = 1024 * 1024;
                    let head = format!(
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {total_len}\r\nConnection: close\r\n\r\n"
                    );
                    s.write_all(head.as_bytes()).await.unwrap();
                    // Write 72 KiB (> 64 KiB MAX_API_ERROR_BODY) then block before sending the rest.
                    let first_chunk = vec![b'x'; 72 * 1024];
                    s.write_all(&first_chunk).await.unwrap();
                    s.flush().await.unwrap();
                    release_tail_c.notified().await;
                });

                let client = build_client(kind, &format!("http://{addr}"), None, None);
                let started = Instant::now();
                let err = client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap_err();
                let elapsed = started.elapsed();

                // Must return well before ERROR_BODY_TIMEOUT (2s), proving it stopped at 64 KiB.
                assert!(
                    elapsed < Duration::from_millis(800),
                    "{kind}: error body collection waited {elapsed:?} instead of stopping at cap"
                );
                match err {
                    DiscordError::Api { status: 500, body } => {
                        assert_eq!(body.len(), 512);
                        assert!(body.bytes().all(|b| b == b'x'));
                    }
                    other => panic!("{kind}: expected Api 500, got {other:?}"),
                }
                release_tail.notify_one();
                server.await.unwrap();
            }
        }

        #[tokio::test]
        async fn both_backends_coalesce_in_flight_and_clean_up_on_cancellation() {
            for kind in active_backends() {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let hits = Arc::new(AtomicUsize::new(0));
                let hits_c = Arc::clone(&hits);
                let server = tokio::spawn(async move {
                    // Request 1: slow 200 (coalesced across 2 callers).
                    let (mut s1, _) = listener.accept().await.unwrap();
                    hits_c.fetch_add(1, Ordering::SeqCst);
                    let _ = read_req(&mut s1).await;
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    s1.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"1\"}")
                        .await
                        .unwrap();

                    // Request 2: stalled so caller cancels, then Request 3 succeeds cleanly.
                    let (mut s2, _) = listener.accept().await.unwrap();
                    hits_c.fetch_add(1, Ordering::SeqCst);
                    let _ = read_req(&mut s2).await;
                    let (mut s3, _) = listener.accept().await.unwrap();
                    hits_c.fetch_add(1, Ordering::SeqCst);
                    let _ = read_req(&mut s3).await;
                    s3.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"3\"}")
                        .await
                        .unwrap();
                    drop(s2);
                });

                let client = Arc::new(build_client(kind, &format!("http://{addr}"), None, None));
                let c1 = Arc::clone(&client);
                let c2 = Arc::clone(&client);
                let (r1, r2) = tokio::join!(
                    c1.execute(DiscordRequest::GetCurrentUser),
                    c2.execute(DiscordRequest::GetCurrentUser),
                );
                assert_eq!(r1.unwrap()["id"], "1");
                assert_eq!(r2.unwrap()["id"], "1");
                assert_eq!(hits.load(Ordering::SeqCst), 1, "{kind} did not coalesce");

                // Cancel a stalled leader, then verify in_flight was cleaned up.
                let cancelled = tokio::time::timeout(
                    Duration::from_millis(50),
                    client.execute(DiscordRequest::GetCurrentUser),
                )
                .await;
                assert!(cancelled.is_err());

                let after = client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap();
                assert_eq!(after["id"], "3");
                server.await.unwrap();
            }
        }

        #[cfg(feature = "chromium-transport")]
        #[tokio::test]
        async fn chromium_backend_bounds_compressed_error_body_rotates_cookies_and_preserves_wire_order(
        ) {
            // Independently pinned expected HTTP/1.1 order with Accept-Language override + seeded cookie.
            const EXPECTED_ORDER: &[&str] = &[
                "sec-ch-ua",
                "sec-ch-ua-mobile",
                "sec-ch-ua-platform",
                "authorization",
                "x-super-properties",
                "x-discord-locale",
                "x-discord-timezone",
                "x-debug-options",
                "user-agent",
                "accept",
                "sec-fetch-site",
                "sec-fetch-mode",
                "sec-fetch-dest",
                "referer",
                "accept-encoding",
                "accept-language",
                "cookie",
                "priority",
                "host",
            ];

            // 290-byte gzip expanding to 262,145 'a' bytes (> 64 KiB error cap).
            let mut gz_over = vec![
                31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 237, 193, 49, 1, 0, 0, 0, 194, 160, 172, 235,
                95, 194, 223, 12, 64, 1,
            ];
            gz_over.extend(std::iter::repeat_n(0u8, 253));
            gz_over.extend_from_slice(&[156, 1, 103, 53, 4, 116, 1, 0, 4, 0]);

            type RecordedRequests = Arc<Mutex<Vec<Vec<(String, String)>>>>;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let recorded: RecordedRequests = Arc::new(Mutex::new(Vec::new()));
            let recorded_c = Arc::clone(&recorded);
            let server = tokio::spawn(async move {
                // Req 0: 200 OK (verifies full wire order, Accept-Language override, seeded cookie).
                let (mut s0, _) = listener.accept().await.unwrap();
                let (_, h0) = read_req(&mut s0).await;
                recorded_c.lock().unwrap().push(h0);
                s0.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"u\"}")
                    .await
                    .unwrap();

                // Req 1: 500 with compressed 262 KiB gzip bomb (must truncate safely to 512 B).
                let (mut s1, _) = listener.accept().await.unwrap();
                let (_, h1) = read_req(&mut s1).await;
                recorded_c.lock().unwrap().push(h1);
                let head = format!(
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    gz_over.len()
                );
                let _ = s1.write_all(head.as_bytes()).await;
                let _ = s1.write_all(&gz_over).await;

                // Req 2: after credential rotation, old cookies must NOT be sent.
                let (mut s2, _) = listener.accept().await.unwrap();
                let (_, h2) = read_req(&mut s2).await;
                recorded_c.lock().unwrap().push(h2);
                s2.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"id\":\"u2\"}")
                    .await
                    .unwrap();
            });

            let seed = CookieSeed::parse(&format!("__dcfduid={COOKIE_SENTINEL}")).unwrap();
            let lang = AcceptLanguage::parse("ja,en-US;q=0.9,en;q=0.8").unwrap();
            let client = build_client(
                HttpTransportKind::Chromium,
                &format!("http://{addr}"),
                Some(seed),
                Some(lang),
            );

            // Capture info logs on Req 0 to verify redacted status logging without secrets.
            let (logs_buf, _guard) = capture_logs_default(tracing::Level::INFO);

            let ok = client
                .execute(DiscordRequest::GetCurrentUser)
                .await
                .unwrap();
            assert_eq!(ok["id"], "u");
            drop(_guard);

            let log_text = String::from_utf8(logs_buf.lock().unwrap().clone()).unwrap();
            assert!(log_text.contains("discord answered"), "{log_text}");
            assert!(log_text.contains("route=GET /users/@me"), "{log_text}");
            assert!(log_text.contains("status=200"), "{log_text}");
            assert!(!log_text.contains(SECRET), "{log_text}");
            assert!(!log_text.contains(COOKIE_SENTINEL), "{log_text}");

            // Req 1: compressed 500 error body is bounded and truncated to <= 512 chars.
            let err = client
                .execute(DiscordRequest::GetCurrentUser)
                .await
                .unwrap_err();
            match err {
                DiscordError::Api { status: 500, body } => {
                    assert_eq!(body.len(), 512);
                    assert!(body.bytes().all(|b| b == b'a'));
                }
                other => panic!("expected Api 500, got {other:?}"),
            }

            // Simulate Gateway READY token rotation -> must purge seeded cookies immediately.
            assert!(client
                .credential
                .rotate(0, Token::new("ROTATED-TOKEN-NEW-VALUE").unwrap()));
            let ok2 = client
                .execute(DiscordRequest::GetCurrentUser)
                .await
                .unwrap();
            assert_eq!(ok2["id"], "u2");

            server.await.unwrap();
            let seen = recorded.lock().unwrap();
            assert_eq!(seen.len(), 3);

            let req0_names: Vec<String> = seen[0]
                .iter()
                .map(|(k, _)| k.to_ascii_lowercase())
                .collect();
            assert_eq!(req0_names, EXPECTED_ORDER);
            assert_eq!(
                seen[0]
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("accept-language"))
                    .map(|(_, v)| v.as_str()),
                Some("ja,en-US;q=0.9,en;q=0.8")
            );
            assert_eq!(
                seen[0]
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                    .map(|(_, v)| v.as_str()),
                Some(format!("__dcfduid={COOKIE_SENTINEL}").as_str())
            );

            // Req 2 (post-rotation) must carry rotated token and NO old cookie.
            assert_eq!(
                seen[2]
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                    .map(|(_, v)| v.as_str()),
                Some("ROTATED-TOKEN-NEW-VALUE")
            );
            assert!(
                !seen[2]
                    .iter()
                    .any(|(k, _)| k.eq_ignore_ascii_case("cookie")),
                "post-rotation request must not carry prior session cookies: {:?}",
                seen[2]
            );
        }

        #[cfg(feature = "chromium-transport")]
        #[tokio::test]
        async fn chromium_with_client_profile_never_replays_deleted_or_purged_cookie_seed() {
            // B1 regression test matching Codex's exact reproduction:
            // Req 1 sends seed -> server deletes via Max-Age=0 and sets live=KEPT ->
            // Req 2 sees live=KEPT and NO seed -> with_client_profile(Browser(...)) ->
            // Req 3 STILL sees live=KEPT and NO seed -> 401 purge -> with_client_profile ->
            // jar stays purged and credentials stay rejected.
            type RecordedCookies = Arc<Mutex<Vec<Option<String>>>>;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let recorded: RecordedCookies = Arc::new(Mutex::new(Vec::new()));
            let recorded_c = Arc::clone(&recorded);
            let server = tokio::spawn(async move {
                // Req 1: delete seeded __dcfduid with Max-Age=0, set live=KEPT.
                let (mut s1, _) = listener.accept().await.unwrap();
                let (_, h1) = read_req(&mut s1).await;
                let c1 = h1
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                    .map(|(_, v)| v.clone());
                recorded_c.lock().unwrap().push(c1);
                s1.write_all(
                    b"HTTP/1.1 200 OK\r\n\
                      Set-Cookie: __dcfduid=; Max-Age=0; Path=/\r\n\
                      Set-Cookie: live=KEPT; Path=/\r\n\
                      Content-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"1\"}",
                )
                .await
                .unwrap();

                // Req 2: verify deletion took effect before profile update.
                let (mut s2, _) = listener.accept().await.unwrap();
                let (_, h2) = read_req(&mut s2).await;
                let c2 = h2
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                    .map(|(_, v)| v.clone());
                recorded_c.lock().unwrap().push(c2);
                s2.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"2\"}",
                )
                .await
                .unwrap();

                // Req 3 (after with_client_profile): seed must stay deleted, live=KEPT preserved.
                let (mut s3, _) = listener.accept().await.unwrap();
                let (_, h3) = read_req(&mut s3).await;
                let c3 = h3
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                    .map(|(_, v)| v.clone());
                recorded_c.lock().unwrap().push(c3);
                s3.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"3\"}",
                )
                .await
                .unwrap();

                // Req 4: 401 trips latch and purges live=KEPT.
                let (mut s4, _) = listener.accept().await.unwrap();
                let _ = read_req(&mut s4).await;
                s4.write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"code\":0}",
                )
                .await
                .unwrap();
            });

            let base = format!("http://{addr}");
            let seed = CookieSeed::parse(&format!("__dcfduid={COOKIE_SENTINEL}")).unwrap();
            let client = build_client(HttpTransportKind::Chromium, &base, Some(seed), None);

            assert_eq!(
                client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap()["id"],
                "1"
            );
            assert_eq!(
                client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap()["id"],
                "2"
            );

            // Reconfigure with a second Browser profile (different locale/build).
            let second_profile = ClientProfile::Browser(
                crate::client_profile::BrowserFingerprint::new(
                    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0",
                    694_000,
                    "en-US",
                    "UTC",
                    crate::client_profile::LaunchIds::generate(),
                )
                .unwrap(),
            );
            let client = client.with_client_profile(second_profile).unwrap();
            assert_eq!(client.http_transport(), HttpTransportKind::Chromium);
            assert_eq!(
                client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap()["id"],
                "3"
            );

            // Trigger 401 purge, then reconfigure again: purge and rejection must remain intact.
            assert!(matches!(
                client.execute(DiscordRequest::GetCurrentUser).await,
                Err(DiscordError::CredentialRejected {
                    http_status: Some(401),
                    ..
                })
            ));
            let client = client.with_client_profile(browser_profile()).unwrap();
            assert!(!client
                .transport
                .has_cookies_for_test(&format!("{base}/users/@me")));
            assert!(matches!(
                client.execute(DiscordRequest::GetCurrentUser).await,
                Err(DiscordError::CredentialRejected {
                    http_status: None,
                    ..
                })
            ));

            server.await.unwrap();
            let seen = recorded.lock().unwrap();
            assert_eq!(seen.len(), 3);
            assert_eq!(
                seen[0].as_deref(),
                Some(format!("__dcfduid={COOKIE_SENTINEL}").as_str())
            );
            assert_eq!(seen[1].as_deref(), Some("live=KEPT"));
            assert_eq!(
                seen[2].as_deref(),
                Some("live=KEPT"),
                "with_client_profile replayed deleted cookie seed or lost live jar state: {:?}",
                seen[2]
            );
        }

        #[cfg(feature = "chromium-transport")]
        #[tokio::test]
        async fn chromium_installation_id_lands_in_slot_and_survives_profile_rebuild() {
            const INSTALL_SENTINEL: &str = "1000000000000000001.InstallSentinel_99";
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            type RecordedHeaders = Vec<(String, String)>;
            let recorded: Arc<Mutex<Vec<RecordedHeaders>>> = Arc::new(Mutex::new(Vec::new()));
            let recorded_c = Arc::clone(&recorded);
            let server = tokio::spawn(async move {
                for id in ["1", "2"] {
                    let (mut s, _) = listener.accept().await.unwrap();
                    let (_, headers) = read_req(&mut s).await;
                    recorded_c.lock().unwrap().push(headers);
                    let body = format!("{{\"id\":\"{id}\"}}");
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    s.write_all(resp.as_bytes()).await.unwrap();
                }
            });

            let base = format!("http://{addr}");
            let install_id = InstallationId::parse(INSTALL_SENTINEL).unwrap();
            let client = DiscordClient::from_config(
                Token::new(SECRET).unwrap(),
                DiscordClientConfig::for_loopback_test(TokenKind::User, base, 4)
                    .with_profile(browser_profile())
                    .with_transport(HttpTransportConfig::Chromium(ChromiumTransportConfig {
                        accept_language: Some(
                            AcceptLanguage::parse("ja,en;q=0.9,en-GB;q=0.8,en-US;q=0.7").unwrap(),
                        ),
                        installation_id: Some(install_id),
                        cookie_seed: None,
                    })),
            )
            .unwrap();
            assert!(!format!("{client:?}").contains(INSTALL_SENTINEL));

            assert_eq!(
                client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap()["id"],
                "1"
            );

            let second_profile = ClientProfile::Browser(
                crate::client_profile::BrowserFingerprint::new(
                    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36 Edg/158.0.0.0",
                    696_846,
                    "ja",
                    "Asia/Tokyo",
                    crate::client_profile::LaunchIds::generate(),
                )
                .unwrap(),
            );
            let client = client.with_client_profile(second_profile).unwrap();
            assert_eq!(
                client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap()["id"],
                "2"
            );

            server.await.unwrap();
            let seen = recorded.lock().unwrap();
            assert_eq!(seen.len(), 2);
            for headers in seen.iter() {
                let names: Vec<String> = headers
                    .iter()
                    .map(|(k, _)| k.to_ascii_lowercase())
                    .filter(|k| k != "host")
                    .collect();
                let debug_idx = names.iter().position(|n| n == "x-debug-options").unwrap();
                let install_idx = names.iter().position(|n| n == "x-installation-id").unwrap();
                let ua_idx = names.iter().position(|n| n == "user-agent").unwrap();
                assert_eq!(
                    install_idx,
                    debug_idx + 1,
                    "x-installation-id must immediately follow x-debug-options: {names:?}"
                );
                assert_eq!(
                    ua_idx,
                    install_idx + 1,
                    "user-agent must immediately follow x-installation-id: {names:?}"
                );
                let val = headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("x-installation-id"))
                    .map(|(_, v)| v.as_str());
                assert_eq!(val, Some(INSTALL_SENTINEL));
            }
        }

        #[cfg(feature = "chromium-transport")]
        #[tokio::test]
        async fn chromium_stops_collecting_compressed_error_body_at_cap_before_stalled_tail() {
            // M5: Server sends a chunked gzip stream whose first chunk expands to
            // 262,145 bytes (> 64 KiB cap), then stalls the stream BEFORE final
            // chunk termination. Bounded collection stops at 64 KiB immediately.
            let mut gz_over = vec![
                31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 237, 193, 49, 1, 0, 0, 0, 194, 160, 172, 235,
                95, 194, 223, 12, 64, 1,
            ];
            gz_over.extend(std::iter::repeat_n(0u8, 253));
            gz_over.extend_from_slice(&[156, 1, 103, 53, 4, 116, 1, 0, 4, 0]);

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let release_tail = Arc::new(tokio::sync::Notify::new());
            let release_tail_c = Arc::clone(&release_tail);
            let server = tokio::spawn(async move {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_req(&mut s).await;
                let head = "HTTP/1.1 500 Internal Server Error\r\nContent-Encoding: gzip\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                s.write_all(head.as_bytes()).await.unwrap();
                // Send gzip payload as first chunk, omit final `0\r\n\r\n` until barrier.
                let chunk_hdr = format!("{:x}\r\n", gz_over.len());
                s.write_all(chunk_hdr.as_bytes()).await.unwrap();
                s.write_all(&gz_over).await.unwrap();
                s.write_all(b"\r\n").await.unwrap();
                s.flush().await.unwrap();
                release_tail_c.notified().await;
            });

            let client = build_client(
                HttpTransportKind::Chromium,
                &format!("http://{addr}"),
                None,
                None,
            );
            let started = Instant::now();
            let err = client
                .execute(DiscordRequest::GetCurrentUser)
                .await
                .unwrap_err();
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_millis(800),
                "compressed error body waited {elapsed:?} instead of stopping at 64 KiB cap"
            );
            match err {
                DiscordError::Api { status: 500, body } => {
                    assert_eq!(body.len(), 512);
                    assert!(body.bytes().all(|b| b == b'a'));
                }
                other => panic!("expected Api 500, got {other:?}"),
            }
            release_tail.notify_one();
            server.await.unwrap();
        }

        #[cfg(feature = "chromium-transport")]
        #[tokio::test]
        async fn chromium_rotation_isolates_cookies_across_concurrent_generations_stale_401_and_cancel(
        ) {
            // M1 + M5 deterministic barrier test covering:
            // 1. Req A (gen 0) blocked at server before response -> rotate 0 -> 1.
            // 2. Req B (gen 1) sends ZERO gen-0 cookies and populates gen1=LIVE_NEW
            //    even while Req A (gen 0) is still in flight.
            // 3. Paused gen-0 TransportRequest resuming AFTER gen-1 jar is populated
            //    is rejected before wire I/O (cannot read or write gen-1 jar).
            // 4. Req A (gen 0) delayed 200 + Set-Cookie: stale=OLD_POISON is dropped
            //    and never pollutes gen-1 jar.
            // 5. Stale 401 from an in-flight gen-1 request after rotation 1 -> 2 is
            //    Superseded (does not trip latch or purge gen-2 jar), retries with
            //    gen-2 token + gen-2 cookies, and succeeds.
            // 6. Cancelled in-flight old-gen request leaves active gen jar intact.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let req_a_arrived = Arc::new(tokio::sync::Notify::new());
            let req_a_arrived_c = Arc::clone(&req_a_arrived);
            let release_req_a = Arc::new(tokio::sync::Notify::new());
            let release_req_a_c = Arc::clone(&release_req_a);

            let stale401_arrived = Arc::new(tokio::sync::Notify::new());
            let stale401_arrived_c = Arc::clone(&stale401_arrived);
            let release_stale401 = Arc::new(tokio::sync::Notify::new());
            let release_stale401_c = Arc::clone(&release_stale401);

            let cancel_arrived = Arc::new(tokio::sync::Notify::new());
            let cancel_arrived_c = Arc::clone(&cancel_arrived);

            type SeenLog = Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>;
            let seen: SeenLog = Arc::new(Mutex::new(Vec::new()));
            let seen_c = Arc::clone(&seen);

            let server = tokio::spawn(async move {
                // Accept requests concurrently so barriers never deadlock.
                for _ in 0..8 {
                    let Ok((mut s, _)) = listener.accept().await else {
                        break;
                    };
                    let seen_i = Arc::clone(&seen_c);
                    let req_a_arrived_i = Arc::clone(&req_a_arrived_c);
                    let release_req_a_i = Arc::clone(&release_req_a_c);
                    let stale401_arrived_i = Arc::clone(&stale401_arrived_c);
                    let release_stale401_i = Arc::clone(&release_stale401_c);
                    let cancel_arrived_i = Arc::clone(&cancel_arrived_c);
                    tokio::spawn(async move {
                        let (path, hdrs) = read_req(&mut s).await;
                        let auth = hdrs
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                            .map(|(_, v)| v.clone());
                        let cookie = hdrs
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                            .map(|(_, v)| v.clone());
                        seen_i
                            .lock()
                            .unwrap()
                            .push((path.clone(), auth.clone(), cookie));

                        match (path.as_str(), auth.as_deref()) {
                            (p, Some(SECRET)) if p.starts_with("/channels/100/messages") => {
                                // Req A (gen 0): wait behind barrier, then reply 200 + poison cookie.
                                req_a_arrived_i.notify_one();
                                release_req_a_i.notified().await;
                                let _ = s
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\n\
                                          Set-Cookie: stale=OLD_POISON; Path=/\r\n\
                                          Content-Length: 2\r\nConnection: close\r\n\r\n[]",
                                    )
                                    .await;
                            }
                            ("/users/@me", Some("TOKEN_GEN_1")) => {
                                // Req B (gen 1): populate gen-1 jar.
                                let _ = s
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\n\
                                          Set-Cookie: gen1=LIVE_NEW; Path=/\r\n\
                                          Content-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"1\"}",
                                    )
                                    .await;
                            }
                            (p, Some("TOKEN_GEN_1")) if p.starts_with("/users/@me/guilds") => {
                                // Req C/D (gen 1): verify gen-1 cookie unaffected by poison.
                                let _ = s
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]",
                                    )
                                    .await;
                            }
                            (p, Some("TOKEN_GEN_1")) if p.starts_with("/channels/200/messages") => {
                                // Stale 401 request (gen 1) held behind barrier until rotated to gen 2.
                                stale401_arrived_i.notify_one();
                                release_stale401_i.notified().await;
                                let _ = s
                                    .write_all(
                                        b"HTTP/1.1 401 Unauthorized\r\n\
                                          Set-Cookie: bad401=POISON401; Path=/\r\n\
                                          Content-Length: 10\r\nConnection: close\r\n\r\n{\"code\":0}",
                                    )
                                    .await;
                            }
                            ("/users/@me", Some("TOKEN_GEN_2")) => {
                                // Populate gen-2 jar before stale 401 releases.
                                let _ = s
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\n\
                                          Set-Cookie: gen2=LIVE_G2; Path=/\r\n\
                                          Content-Length: 10\r\nConnection: close\r\n\r\n{\"id\":\"2\"}",
                                    )
                                    .await;
                            }
                            (p, Some("TOKEN_GEN_2")) if p.starts_with("/channels/200/messages") => {
                                // Automatic retry of superseded 401 using gen-2 token + gen-2 cookie.
                                let _ = s
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]",
                                    )
                                    .await;
                            }
                            (p, Some("TOKEN_GEN_2")) if p.starts_with("/channels/300/messages") => {
                                // Request to be cancelled mid-flight.
                                cancel_arrived_i.notify_one();
                                tokio::time::sleep(Duration::from_secs(5)).await;
                            }
                            (p, Some("TOKEN_GEN_3")) if p.starts_with("/users/@me/guilds") => {
                                let _ = s
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\n\
                                          Set-Cookie: gen3=AFTER_CANCEL; Path=/\r\n\
                                          Content-Length: 2\r\nConnection: close\r\n\r\n[]",
                                    )
                                    .await;
                            }
                            other => panic!("unexpected request: {other:?}"),
                        }
                    });
                }
            });

            let base = format!("http://{addr}");
            let seed = CookieSeed::parse(&format!("__dcfduid={COOKIE_SENTINEL}")).unwrap();
            let client = Arc::new(build_client(
                HttpTransportKind::Chromium,
                &base,
                Some(seed),
                None,
            ));

            // Capture a paused gen-0 authorization BEFORE rotation (Direction 2 test).
            let paused_gen0_auth = client.authorization_header("GET /users/@me").unwrap();
            assert_eq!(paused_gen0_auth.generation, 0);

            // 1. Start Req A (gen 0) and wait until it is in flight at the server.
            let c_a = Arc::clone(&client);
            let req_a = tokio::spawn(async move { c_a.execute(messages("100")).await });
            tokio::time::timeout(Duration::from_secs(5), req_a_arrived.notified())
                .await
                .expect("timed out waiting for Req A");

            // 2. Rotate gen 0 -> gen 1 while Req A is in flight.
            assert!(client
                .credential
                .rotate(0, Token::new("TOKEN_GEN_1").unwrap()));

            // Req B (gen 1) must send ZERO gen-0 cookies and populate gen1=LIVE_NEW.
            assert_eq!(
                client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap()["id"],
                "1"
            );

            // 3. Paused gen-0 request resuming AFTER gen-1 jar is populated must fail
            //    with CredentialSuperseded BEFORE hitting the wire!
            let hits_before_paused = seen.lock().unwrap().len();
            let paused_err = client
                .transport
                .send_get(TransportRequest {
                    url: reqwest::Url::parse(&format!("{base}/users/@me")).unwrap(),
                    authorization: paused_gen0_auth,
                })
                .await
                .err()
                .expect("paused gen-0 request must be rejected");
            assert!(matches!(
                paused_err,
                DiscordError::CredentialSuperseded { discord_code: None }
            ));
            assert_eq!(
                seen.lock().unwrap().len(),
                hits_before_paused,
                "paused gen-0 request must not touch the network"
            );

            // 4. Release Req A (gen 0) with poison Set-Cookie; gen-1 jar must stay clean.
            release_req_a.notify_one();
            req_a.await.unwrap().unwrap();
            client
                .execute(DiscordRequest::ListGuilds {
                    limit: 100,
                    before: None,
                    after: None,
                })
                .await
                .unwrap();

            // 5. Start gen-1 request that will get a stale 401 after rotation 1 -> 2.
            let c_401 = Arc::clone(&client);
            let stale_401 = tokio::spawn(async move { c_401.execute(messages("200")).await });
            tokio::time::timeout(Duration::from_secs(5), stale401_arrived.notified())
                .await
                .expect("timed out waiting for stale 401 request");

            assert!(client
                .credential
                .rotate(1, Token::new("TOKEN_GEN_2").unwrap()));
            // Populate gen-2 jar before releasing stale 401.
            assert_eq!(
                client
                    .execute(DiscordRequest::GetCurrentUser)
                    .await
                    .unwrap()["id"],
                "2"
            );
            release_stale401.notify_one();
            stale_401.await.unwrap().unwrap();
            assert!(
                client.credential_status().rejection.is_none(),
                "stale 401 must not trip credential latch"
            );

            // 6. Start gen-2 request, rotate 2 -> 3 while it is in flight, then
            //    cancel the old gen-2 flight after publication of gen-3 and verify
            //    gen-3 works cleanly without seeing gen-2 cookies.
            let c_cancel = Arc::clone(&client);
            let cancel_handle =
                tokio::spawn(async move { c_cancel.execute(messages("300")).await });
            tokio::time::timeout(Duration::from_secs(5), cancel_arrived.notified())
                .await
                .expect("timed out waiting for cancelled gen-2 request");

            assert!(client
                .credential
                .rotate(2, Token::new("TOKEN_GEN_3").unwrap()));
            cancel_handle.abort();
            let _ = cancel_handle.await;

            client
                .execute(DiscordRequest::ListGuilds {
                    limit: 100,
                    before: None,
                    after: None,
                })
                .await
                .unwrap();
            assert!(client
                .transport
                .has_cookies_for_test(&format!("{base}/users/@me")));

            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("timed out waiting for rotation server")
                .unwrap();

            let log = seen.lock().unwrap();
            // Verify Req B (TOKEN_GEN_1 /users/@me) sent NO old cookie.
            let req_b = log
                .iter()
                .find(|(p, a, _)| p == "/users/@me" && a.as_deref() == Some("TOKEN_GEN_1"))
                .unwrap();
            assert_eq!(req_b.2, None, "gen-1 request saw gen-0 cookie: {req_b:?}");

            // Verify Req D (TOKEN_GEN_1 /users/@me/guilds after delayed poison) sent ONLY gen1=LIVE_NEW.
            let req_d = log
                .iter()
                .find(|(p, a, _)| {
                    p.starts_with("/users/@me/guilds") && a.as_deref() == Some("TOKEN_GEN_1")
                })
                .unwrap();
            assert_eq!(
                req_d.2.as_deref(),
                Some("gen1=LIVE_NEW"),
                "gen-1 jar was polluted by delayed gen-0 response: {req_d:?}"
            );

            // Verify retry of stale 401 used TOKEN_GEN_2 and preserved gen2=LIVE_G2.
            let retry_g2 = log
                .iter()
                .find(|(p, a, _)| {
                    p.starts_with("/channels/200/messages") && a.as_deref() == Some("TOKEN_GEN_2")
                })
                .unwrap();
            assert_eq!(
                retry_g2.2.as_deref(),
                Some("gen2=LIVE_G2"),
                "stale 401 purged or polluted gen-2 cookie jar: {retry_g2:?}"
            );

            // Verify gen-3 request after cancelled gen-2 request sent ZERO gen-2 cookies.
            let req_g3 = log
                .iter()
                .find(|(p, a, _)| {
                    p.starts_with("/users/@me/guilds") && a.as_deref() == Some("TOKEN_GEN_3")
                })
                .unwrap();
            assert_eq!(
                req_g3.2, None,
                "gen-3 saw gen-2 cookie after cancel: {req_g3:?}"
            );
        }
    }
}
