//! Read-only Discord HTTP client.
//!
//! Security invariants enforced here:
//! - only the `GET` method is ever sent ([`ensure_read_only`] is checked at
//!   the lowest layer, on every request, regardless of caller),
//! - URLs are built exclusively from [`DiscordRequest`] (no arbitrary URL
//!   function is exposed),
//! - the credential is wrapped in [`Token`], which redacts itself in `Debug`,
//!   `Display` and serialization, and is never placed in logs or errors.

use std::{fmt, sync::Arc, time::Duration};

use serde_json::Value;
use tokio::time::Instant;
use tracing::{debug, info, instrument, warn};

use crate::{
    endpoints::{DiscordRequest, API_BASE, READ_ONLY_METHOD},
    error::{ApiError, ClientMetrics},
    rate_limit::{
        RateLimitError, RateLimiter, RequestPriority, WaitBudget, DEFAULT_MAX_CONCURRENT_REQUESTS,
        MAX_COOLDOWN,
    },
};

/// Maximum number of attempts for one logical request (rate limit retries).
const MAX_ATTEMPTS: u32 = 3;

/// Retry wait assumed when a `429` carries no usable `retry_after`.
const DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(1);

/// Pre-waits longer than this are logged at `info`.
const NOTABLE_PRE_WAIT: Duration = Duration::from_secs(5);

/// Upper bound on the `429` body read for `retry_after` / `global`.
const MAX_RATE_LIMIT_BODY: usize = 4096;
const RATE_LIMIT_BODY_TIMEOUT: Duration = Duration::from_secs(2);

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
#[derive(Debug, thiserror::Error)]
pub enum DiscordError {
    #[error("write HTTP method {0} is forbidden: this client is read-only")]
    WriteMethodForbidden(String),
    #[error("invalid discord identifier: {0:?}")]
    InvalidIdentifier(String),
    #[error("discord credential is empty")]
    EmptyToken,
    #[error("discord credential is malformed")]
    MalformedToken,
    #[error("discord api error: status {status}, body: {body}")]
    Api { status: u16, body: String },
    #[error("discord api rate limited; retry after {retry_after:?}")]
    RateLimited { retry_after: Duration },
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

/// Read-only Discord client.
pub struct DiscordClient {
    http: reqwest::Client,
    token: Token,
    token_kind: TokenKind,
    base: String,
    rate: RateLimiter,
    metrics: ClientMetrics,
}

impl fmt::Debug for DiscordClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiscordClient")
            .field("token", &self.token)
            .field("token_kind", &self.token_kind)
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl DiscordClient {
    /// Return the configured authentication scheme without exposing credentials.
    pub fn token_kind(&self) -> TokenKind {
        self.token_kind
    }

    pub fn new(token: Token) -> Result<Self, DiscordError> {
        Self::with_options(
            token,
            TokenKind::default(),
            API_BASE.to_string(),
            DEFAULT_MAX_CONCURRENT_REQUESTS,
        )
    }

    pub fn with_options(
        token: Token,
        token_kind: TokenKind,
        base: String,
        max_concurrent_requests: usize,
    ) -> Result<Self, DiscordError> {
        let http = reqwest::Client::builder()
            .user_agent(concat!(
                "discord-reader/",
                env!("CARGO_PKG_VERSION"),
                " (read-only; +https://github.com/openai/discord-reader)"
            ))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| DiscordError::Transport(e.to_string()))?;
        Ok(Self {
            http,
            token,
            token_kind,
            base,
            rate: RateLimiter::new(max_concurrent_requests),
            metrics: ClientMetrics::default(),
        })
    }

    /// Request / rate-limit counters for diagnostics and tool output.
    pub fn metrics(&self) -> &ClientMetrics {
        &self.metrics
    }

    /// Value of the `Authorization` header, marked sensitive so HTTP layers
    /// redact it from their own debug/trace output. Kept private so the
    /// credential cannot escape through accidental formatting.
    fn authorization_header(&self) -> Result<reqwest::header::HeaderValue, DiscordError> {
        let raw = match self.token_kind {
            TokenKind::User => self.token.expose().to_string(),
            TokenKind::Bot => format!("Bot {}", self.token.expose()),
        };
        let mut value = reqwest::header::HeaderValue::from_str(&raw)
            .map_err(|_| DiscordError::MalformedToken)?;
        value.set_sensitive(true);
        Ok(value)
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

        let policy = RequestPolicy::for_priority(priority);
        let deadline = Instant::now() + policy.deadline;
        let budget = WaitBudget::new(policy.max_wait, deadline);
        let attempts = self.attempt_all(req, &path, priority, policy.deadline, budget);
        match tokio::time::timeout_at(deadline, attempts).await {
            Ok(result) => result,
            Err(_) => Err(DiscordError::DeadlineExceeded(policy.deadline)),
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
        let url = format!("{}{}", self.base, path);
        let route = req.bucket_key();
        let key = req.rate_limit_key();
        let query = req.query();

        for attempt in 1..=MAX_ATTEMPTS {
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

            debug!(attempt, "dispatching read-only discord request");
            self.metrics.record_request();
            let response = self
                .http
                .get(&url)
                .query(&query)
                .header(reqwest::header::AUTHORIZATION, self.authorization_header()?)
                .send()
                .await
                .map_err(transport_error)?;

            let status = response.status();
            let headers = response.headers().clone();
            let remaining = header_u32(&headers, "x-ratelimit-remaining");
            let reset_after = header_secs(&headers, "x-ratelimit-reset-after");

            if status.as_u16() != 429 {
                let retry_after = header_secs(&headers, "retry-after");
                self.rate.record(&key, remaining, reset_after, retry_after);
                let text = response.text().await.map_err(transport_error)?;
                drop(guard);
                if !status.is_success() {
                    return Err(DiscordError::Api {
                        status: status.as_u16(),
                        body: truncate(text, 512),
                    });
                }
                return serde_json::from_str(&text)
                    .map_err(|e| DiscordError::InvalidResponse(e.to_string()));
            }

            self.metrics.record_rate_limit_hit();
            let from_headers = RateLimitHit::from_headers(&headers);
            let applied_early = from_headers.retry_after.is_some() || from_headers.global;
            if applied_early {
                // Close the window for other senders before awaiting the body.
                self.apply_hit(&key, remaining, reset_after, &from_headers);
            }
            let body = read_rate_limit_body(response).await;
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
    fn from_headers(headers: &reqwest::header::HeaderMap) -> Self {
        let header_is = |name: &str, value: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.trim().eq_ignore_ascii_case(value))
        };
        Self {
            retry_after: header_secs(headers, "retry-after"),
            global: header_is("x-ratelimit-global", "true")
                || header_is("x-ratelimit-scope", "global"),
        }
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

fn transport_error(error: reqwest::Error) -> DiscordError {
    DiscordError::Transport(error.without_url().to_string())
}

async fn read_rate_limit_body(mut response: reqwest::Response) -> String {
    let mut body = Vec::new();
    let read = async {
        while let Ok(Some(chunk)) = response.chunk().await {
            body.extend_from_slice(&chunk);
            if body.len() >= MAX_RATE_LIMIT_BODY {
                break;
            }
        }
    };
    let _ = tokio::time::timeout(RATE_LIMIT_BODY_TIMEOUT, read).await;
    body.truncate(MAX_RATE_LIMIT_BODY);
    String::from_utf8_lossy(&body).into_owned()
}

fn header_u32(headers: &reqwest::header::HeaderMap, name: &str) -> Option<u32> {
    headers.get(name)?.to_str().ok()?.trim().parse::<u32>().ok()
}

fn header_secs(headers: &reqwest::header::HeaderMap, name: &str) -> Option<Duration> {
    let raw = headers.get(name)?.to_str().ok()?.trim();
    // Discord sends fractional seconds here.
    secs_to_duration(raw.parse().ok()?)
}

fn secs_to_duration(secs: f64) -> Option<Duration> {
    (secs.is_finite() && secs >= 0.0)
        .then(|| Duration::from_secs_f64(secs.min(MAX_COOLDOWN.as_secs_f64())))
}

/// Shared handle to the client.
pub type SharedDiscordClient = Arc<DiscordClient>;

impl crate::account_observation::AccountObserver for DiscordClient {
    async fn observe_account(
        &self,
    ) -> Result<
        crate::account_observation::AccountObservation,
        crate::account_observation::ObservationError,
    > {
        if self.token_kind != TokenKind::User {
            return Err(crate::account_observation::ObservationError::Unsupported);
        }
        crate::account_observation::observe(&self.token).await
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
            let header = client.authorization_header().unwrap();
            assert!(header.is_sensitive());
            assert!(!format!("{header:?}").contains(SECRET));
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
        use std::sync::Mutex;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        type Responder = dyn Fn(&str) -> String + Send + Sync;

        /// Local HTTP server answering each request line with `respond(path)`.
        struct MockDiscord {
            client: DiscordClient,
            paths: Arc<Mutex<Vec<String>>>,
        }

        impl MockDiscord {
            async fn start(respond: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                let paths = Arc::new(Mutex::new(Vec::new()));
                let recorded = Arc::clone(&paths);
                let respond: Arc<Responder> = Arc::new(respond);
                tokio::spawn(async move {
                    loop {
                        let (stream, _) = listener.accept().await.unwrap();
                        let recorded = Arc::clone(&recorded);
                        let respond = Arc::clone(&respond);
                        tokio::spawn(async move {
                            let (read, mut write) = stream.into_split();
                            let mut lines = BufReader::new(read).lines();
                            let request_line = lines.next_line().await.unwrap().unwrap();
                            while let Some(line) = lines.next_line().await.unwrap() {
                                if line.is_empty() {
                                    break;
                                }
                            }
                            let target = request_line.split(' ').nth(1).unwrap_or_default();
                            let path = target.split('?').next().unwrap_or_default().to_string();
                            let response = respond(&path);
                            recorded.lock().unwrap().push(path);
                            write.write_all(response.as_bytes()).await.unwrap();
                        });
                    }
                });
                let client = DiscordClient::with_options(
                    Token::new(SECRET).unwrap(),
                    TokenKind::User,
                    base,
                    4,
                )
                .unwrap();
                Self { client, paths }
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
    }
}
