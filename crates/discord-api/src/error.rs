//! Machine-classifiable API errors and request metrics.
//!
//! Every failure that can come out of a Discord call is one of
//! [`DiscordError`]'s variants; [`ApiError`] renders that into a stable,
//! structured form (`error_source`, `code`, `http_status`, `discord_code`,
//! `retryable`, `retry_after_ms`, `operation`) so callers can decide whether
//! and how to retry without parsing prose.
//!
//! [`ClientMetrics`] counts internal HTTP requests and 429 waits so tools can
//! show what a call actually cost.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use serde::Serialize;

use crate::client::DiscordError;
use crate::credential::CredentialRejection;

/// Discord JSON codes that deny one resource rather than the whole account:
/// 50001 Missing Access, 50013 Missing Permissions, 20002 bot-only endpoint.
const RESOURCE_DENIAL_CODES: [i64; 3] = [50001, 50013, 20002];

/// Whether a serialized [`ApiError`] is Discord denying access to one
/// resource (a Discord error with code 50001, 50013 or 20002), which is
/// worth remembering instead of asking again. A `403` without such a code
/// (for example from a proxy) proves nothing about the resource.
pub fn denies_resource(error: &serde_json::Value) -> bool {
    error["error_source"] == "discord"
        && error["discord_code"]
            .as_i64()
            .is_some_and(|code| RESOURCE_DENIAL_CODES.contains(&code))
}

/// Origin of a failure: whose layer produced it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorSource {
    /// Discord itself answered with an error status / error body.
    Discord,
    /// HTTP transport failure: DNS, TLS, connection reset, timeout.
    Transport,
    /// Rate limiting gave up (retries exhausted or an absurd wait).
    RateLimit,
    /// The request was malformed before it left the client.
    Client,
}

/// Structured, machine-readable failure description.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ApiError {
    /// Which layer failed.
    pub error_source: ErrorSource,
    /// Stable coarse code: `discord_error`, `not_found`, `forbidden`,
    /// `bot_only`, `credential_rejected`, `credential_superseded`,
    /// `rate_limited`, `bridge_rate_limited` (the client's own request
    /// budget refused it; nothing was sent), `transport`,
    /// `invalid_request`, `invalid_response`, `deadline_exceeded`,
    /// `write_forbidden`.
    pub code: &'static str,
    /// HTTP status when Discord answered this request, `null` for
    /// transport/client errors and for requests that were never sent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    /// Discord error `code` from the response body (e.g. 50001, 20002).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub discord_code: Option<i64>,
    /// Discord error `message` from the response body, when present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub discord_message: Option<String>,
    /// Bounded field paths and validation codes, without submitted values.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
    /// Whether retrying the same request may succeed later.
    pub retryable: bool,
    /// Suggested wait before retrying, in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    /// The allowlisted operation (`bucket_key`) that failed, e.g.
    /// `GET /channels/{channel.id}/messages`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// For `credential_rejected`: the first rejection, which made the
    /// credential terminal. Present even when this request was never sent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential_rejection: Option<CredentialRejection>,
    /// Human-readable detail (never contains the credential).
    pub message: String,
}

impl ApiError {
    /// A request refused before sending because Discord rejected the
    /// credential earlier; it claims no HTTP status of its own.
    pub fn credential_rejected(rejection: CredentialRejection, operation: Option<String>) -> Self {
        Self {
            error_source: ErrorSource::Discord,
            code: "credential_rejected",
            http_status: None,
            discord_code: None,
            discord_message: None,
            details: None,
            retryable: false,
            retry_after_ms: None,
            operation,
            credential_rejection: Some(rejection),
            message: "request not sent: Discord rejected the credential earlier".into(),
        }
    }

    /// Whether this failure means Discord rejected the credential.
    pub fn is_credential_rejected(&self) -> bool {
        self.credential_rejection.is_some()
    }

    /// Whether the client's request budget refused the request before
    /// anything was sent: neither Discord nor the resource failed.
    pub fn is_bridge_rate_limited(&self) -> bool {
        self.code == "bridge_rate_limited"
    }

    /// Whether Discord refused a token that had already been replaced: the
    /// failure is about neither the resource nor the current credential.
    pub fn is_credential_superseded(&self) -> bool {
        self.code == "credential_superseded"
    }

    /// Classify a [`DiscordError`] that occurred for `operation`.
    pub fn from_discord_error(error: &DiscordError, operation: Option<String>) -> Self {
        match error {
            DiscordError::Api { status, body, .. } => {
                let (discord_code, discord_message) = parse_discord_error_body(body);
                let status = *status;
                let code = match (status, discord_code) {
                    (_, Some(20002)) => "bot_only",
                    (404, _) => "not_found",
                    (403, _) => "forbidden",
                    (429, _) => "rate_limited",
                    (400, _) => "invalid_request",
                    _ => "discord_error",
                };
                let retryable = matches!(status, 429 | 500 | 502 | 503 | 504);
                Self {
                    error_source: ErrorSource::Discord,
                    code,
                    http_status: Some(status),
                    discord_code,
                    discord_message,
                    details: (discord_code == Some(50035))
                        .then(|| validation_details(body))
                        .flatten(),
                    retryable,
                    retry_after_ms: None,
                    operation,
                    credential_rejection: None,
                    message: format!(
                        "Discord request failed (HTTP {status}, code {})",
                        discord_code
                            .map(|code| code.to_string())
                            .unwrap_or_else(|| "unknown".into())
                    ),
                }
            }
            DiscordError::CredentialRejected {
                rejection,
                http_status: Some(status),
                discord_code,
            } => Self {
                error_source: ErrorSource::Discord,
                code: "credential_rejected",
                http_status: Some(*status),
                discord_code: *discord_code,
                discord_message: None,
                details: None,
                retryable: false,
                retry_after_ms: None,
                operation,
                credential_rejection: Some((**rejection).clone()),
                message: format!("Discord rejected the credential (HTTP {status})"),
            },
            DiscordError::CredentialRejected {
                rejection,
                http_status: None,
                ..
            } => Self::credential_rejected((**rejection).clone(), operation),
            DiscordError::CredentialSuperseded { discord_code } => Self {
                error_source: ErrorSource::Discord,
                code: "credential_superseded",
                http_status: Some(401),
                discord_code: *discord_code,
                discord_message: None,
                details: None,
                retryable: true,
                retry_after_ms: None,
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
            DiscordError::RateLimited { retry_after } => Self {
                error_source: ErrorSource::RateLimit,
                code: "rate_limited",
                http_status: None,
                discord_code: None,
                discord_message: None,
                details: None,
                retryable: true,
                retry_after_ms: Some(ceil_millis(*retry_after)),
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
            DiscordError::BridgeRateLimited { retry_after } => Self {
                error_source: ErrorSource::RateLimit,
                code: "bridge_rate_limited",
                http_status: None,
                discord_code: None,
                discord_message: None,
                details: None,
                retryable: true,
                retry_after_ms: Some(ceil_millis(*retry_after)),
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
            DiscordError::RateLimit(inner) => Self {
                error_source: ErrorSource::RateLimit,
                code: "rate_limited",
                http_status: None,
                discord_code: None,
                discord_message: None,
                details: None,
                retryable: !matches!(inner, crate::rate_limit::RateLimitError::ShuttingDown),
                retry_after_ms: inner.retry_after().map(ceil_millis),
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
            DiscordError::DeadlineExceeded(_) => Self {
                error_source: ErrorSource::Transport,
                code: "deadline_exceeded",
                http_status: None,
                discord_code: None,
                discord_message: None,
                details: None,
                retryable: true,
                retry_after_ms: None,
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
            DiscordError::Transport(_) => Self {
                error_source: ErrorSource::Transport,
                code: "transport",
                http_status: None,
                discord_code: None,
                discord_message: None,
                details: None,
                retryable: true,
                retry_after_ms: None,
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
            DiscordError::InvalidResponse(_) => Self {
                error_source: ErrorSource::Discord,
                code: "invalid_response",
                http_status: None,
                discord_code: None,
                discord_message: None,
                details: None,
                retryable: false,
                retry_after_ms: None,
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
            DiscordError::WriteMethodForbidden(_)
            | DiscordError::InvalidIdentifier(_)
            | DiscordError::MessagePageTooLarge(_)
            | DiscordError::EmptyToken
            | DiscordError::MalformedToken
            | DiscordError::ProfileRequiresUserToken
            | DiscordError::TransportConfig(_) => Self {
                error_source: ErrorSource::Client,
                code: "invalid_request",
                http_status: None,
                discord_code: None,
                discord_message: None,
                details: None,
                retryable: false,
                retry_after_ms: None,
                operation,
                credential_rejection: None,
                message: error.to_string(),
            },
        }
    }
}

fn ceil_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros().div_ceil(1000)).unwrap_or(u64::MAX)
}

fn validation_details(body: &str) -> Option<serde_json::Value> {
    fn collect(
        value: &serde_json::Value,
        path: &str,
        depth: usize,
        visited: &mut usize,
        errors: &mut Vec<serde_json::Value>,
    ) {
        if depth > 8 || *visited >= 256 || errors.len() >= 16 {
            return;
        }
        *visited += 1;
        let Some(object) = value.as_object() else {
            return;
        };
        if let Some(entries) = object.get("_errors").and_then(|value| value.as_array()) {
            for entry in entries.iter().take(16 - errors.len()) {
                if let Some(code) =
                    entry
                        .get("code")
                        .and_then(|value| value.as_str())
                        .filter(|code| {
                            code.len() <= 64
                                && code.bytes().all(|byte| {
                                    byte.is_ascii_uppercase()
                                        || byte.is_ascii_digit()
                                        || byte == b'_'
                                })
                        })
                {
                    errors.push(serde_json::json!({"path":path,"code":code,"message":"Discord rejected this field."}));
                }
            }
        }
        for (key, value) in object {
            if key == "_errors"
                || key.len() > 64
                || !key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                continue;
            }
            let next = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}.{key}")
            };
            if next.len() <= 256 {
                collect(value, &next, depth + 1, visited, errors);
            }
            if *visited >= 256 || errors.len() >= 16 {
                break;
            }
        }
    }
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    let mut errors = Vec::new();
    collect(value.get("errors")?, "", 0, &mut 0, &mut errors);
    (!errors.is_empty()).then_some(serde_json::Value::Array(errors))
}

/// Parse a Discord error body: `{"message": "...", "code": 50001}`.
pub(crate) fn parse_discord_error_body(body: &str) -> (Option<i64>, Option<String>) {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
        return (None, None);
    };
    let code = value.get("code").and_then(|c| c.as_i64());
    let message = value
        .get("message")
        .and_then(|m| m.as_str())
        .map(|s| s.to_string());
    (code, message)
}

/// Cumulative counters for internal HTTP request behaviour.
///
/// All fields are process-lifetime totals for the daemon: `http_requests` is
/// the number of HTTP requests actually sent to Discord, `rate_limit_hits`
/// how many `429` responses came back, `rate_limit_waits` how often a 429
/// forced a retry wait, and `rate_limit_wait_ms` how long those waits added
/// summed. Pre-waits (a request waiting for an already known cooldown before
/// sending) and fast failures (refusing a wait beyond the request's budget)
/// are counted separately. Tools expose these so bulk operations can be costed.
#[derive(Debug, Default)]
pub struct ClientMetrics {
    http_requests: AtomicU64,
    rate_limit_waits: AtomicU64,
    rate_limit_wait_ms: AtomicU64,
    rate_limit_hits: AtomicU64,
    rate_limit_pre_waits: AtomicU64,
    rate_limit_pre_wait_ms: AtomicU64,
    rate_limit_fast_fails: AtomicU64,
    budget_refusals: AtomicU64,
    budget_waits: AtomicU64,
    budget_wait_ms: AtomicU64,
    coalesced: AtomicU64,
    last_bucket_waits: Mutex<Vec<BucketWait>>,
}

/// One observed rate-limit wait, newest last (bounded ring).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct BucketWait {
    /// Route template that was throttled.
    pub bucket: String,
    /// How long the wait was.
    pub wait_ms: u64,
}

/// Snapshot of [`ClientMetrics`], serializable for tool output.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub http_requests: u64,
    pub rate_limit_hits: u64,
    pub rate_limit_waits: u64,
    pub rate_limit_wait_ms: u64,
    pub rate_limit_pre_waits: u64,
    pub rate_limit_pre_wait_ms: u64,
    pub rate_limit_fast_fails: u64,
    /// Requests the request budget refused; none of them was sent.
    pub budget_refusals: u64,
    /// Requests that waited for the request budget before being sent.
    pub budget_waits: u64,
    pub budget_wait_ms: u64,
    /// Requests answered by an identical request already in flight.
    pub coalesced: u64,
    pub recent_waits: Vec<BucketWait>,
}

const RECENT_WAITS_KEPT: usize = 16;

impl ClientMetrics {
    /// Record one HTTP request actually sent.
    pub fn record_request(&self) {
        self.http_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Record one `429` response.
    pub fn record_rate_limit_hit(&self) {
        self.rate_limit_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Record waiting for an already known cooldown before sending.
    pub fn record_pre_wait(&self, wait: Duration) {
        self.rate_limit_pre_waits.fetch_add(1, Ordering::Relaxed);
        self.rate_limit_pre_wait_ms
            .fetch_add(wait.as_millis() as u64, Ordering::Relaxed);
    }

    /// Record a request refused because its rate-limit wait exceeded the budget.
    pub fn record_fast_fail(&self) {
        self.rate_limit_fast_fails.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a request the request budget refused.
    pub fn record_budget_refusal(&self) {
        self.budget_refusals.fetch_add(1, Ordering::Relaxed);
    }

    /// Record waiting `wait` for the request budget.
    pub fn record_budget_wait(&self, wait: Duration) {
        self.budget_waits.fetch_add(1, Ordering::Relaxed);
        self.budget_wait_ms
            .fetch_add(wait.as_millis() as u64, Ordering::Relaxed);
    }

    /// Record a request answered by an identical one in flight.
    pub fn record_coalesced(&self) {
        self.coalesced.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a retry wait on `bucket` forced by a `429`.
    pub fn record_wait(&self, bucket: &str, wait: Duration) {
        self.rate_limit_waits.fetch_add(1, Ordering::Relaxed);
        self.rate_limit_wait_ms
            .fetch_add(wait.as_millis() as u64, Ordering::Relaxed);
        let mut recent = self.last_bucket_waits.lock().expect("metrics lock");
        recent.push(BucketWait {
            bucket: bucket.to_string(),
            wait_ms: wait.as_millis() as u64,
        });
        let len = recent.len();
        if len > RECENT_WAITS_KEPT {
            recent.drain(0..len - RECENT_WAITS_KEPT);
        }
    }

    /// Current snapshot.
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            http_requests: self.http_requests.load(Ordering::Relaxed),
            rate_limit_hits: self.rate_limit_hits.load(Ordering::Relaxed),
            rate_limit_waits: self.rate_limit_waits.load(Ordering::Relaxed),
            rate_limit_wait_ms: self.rate_limit_wait_ms.load(Ordering::Relaxed),
            rate_limit_pre_waits: self.rate_limit_pre_waits.load(Ordering::Relaxed),
            rate_limit_pre_wait_ms: self.rate_limit_pre_wait_ms.load(Ordering::Relaxed),
            rate_limit_fast_fails: self.rate_limit_fast_fails.load(Ordering::Relaxed),
            budget_refusals: self.budget_refusals.load(Ordering::Relaxed),
            budget_waits: self.budget_waits.load(Ordering::Relaxed),
            budget_wait_ms: self.budget_wait_ms.load(Ordering::Relaxed),
            coalesced: self.coalesced.load(Ordering::Relaxed),
            recent_waits: self.last_bucket_waits.lock().expect("metrics lock").clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "SECRET-USER-TOKEN-DO-NOT-LEAK";

    #[test]
    fn only_discord_errors_with_resource_codes_deny_a_resource() {
        let error = |source: &str, code: Option<i64>| serde_json::json!({"error_source":source,"code":"forbidden","http_status":403,"discord_code":code});
        for code in [50001, 50013, 20002] {
            assert!(denies_resource(&error("discord", Some(code))), "{code}");
            assert!(!denies_resource(&error("cache", Some(code))), "{code}");
        }
        for code in [None, Some(0), Some(40002), Some(50035), Some(10003)] {
            assert!(!denies_resource(&error("discord", code)), "{code:?}");
        }
    }

    #[test]
    fn bad_request_preserves_bounded_validation_paths_without_raw_response_fields() {
        let error = DiscordError::Api {
            status: 400,
            body: serde_json::json!({"code":50035,"message":"Invalid Form Body","token":SECRET,"errors":{"limit":{"_errors":[{"code":"NUMBER_TYPE_MAX","message":"must be less than 100","value":SECRET}]}}}).to_string(),
        };
        let api = ApiError::from_discord_error(
            &error,
            Some("GET /channels/{id}/threads/archived/public".into()),
        );
        assert_eq!(api.code, "invalid_request");
        assert!(!api.retryable);
        let details = api.details.unwrap();
        assert_eq!(details[0]["path"], "limit");
        assert_eq!(details[0]["code"], "NUMBER_TYPE_MAX");
        assert!(details[0]["message"].is_string());
        assert!(!details.to_string().contains(SECRET));
    }

    #[test]
    fn validation_details_are_bounded_and_do_not_echo_submitted_message_values() {
        let entries: Vec<_> = (0..100).map(|_| serde_json::json!({"code":"BASE_TYPE_REQUIRED","message":SECRET,"value":SECRET})).collect();
        let error = DiscordError::Api { status:400, body:serde_json::json!({"code":50035,"message":"Invalid Form Body","errors":{"before":{"_errors":entries}}}).to_string() };
        let api = ApiError::from_discord_error(&error, None);
        let payload = serde_json::to_value(api).unwrap();
        assert_eq!(payload["details"].as_array().unwrap().len(), 16);
        assert!(!payload.to_string().contains(SECRET));
    }

    #[test]
    fn api_errors_carry_discord_codes() {
        let error = DiscordError::Api {
            status: 403,
            body: "{\"message\":\"Missing Access\",\"code\":50001}".to_string(),
        };
        let api = ApiError::from_discord_error(&error, Some("GET /channels/{id}".into()));
        assert_eq!(api.error_source, ErrorSource::Discord);
        assert_eq!(api.code, "forbidden");
        assert_eq!(api.http_status, Some(403));
        assert_eq!(api.discord_code, Some(50001));
        assert_eq!(api.discord_message.as_deref(), Some("Missing Access"));
        assert!(!api.retryable);
        assert!(!api.message.contains(SECRET));
    }

    #[test]
    fn bot_only_20002_is_classified() {
        let error = DiscordError::Api {
            status: 403,
            body: r#"{"message":"This endpoint is bot-only","code":20002}"#.into(),
        };
        let api = ApiError::from_discord_error(&error, None);
        assert_eq!(api.code, "bot_only");
        assert_eq!(api.discord_code, Some(20002));
    }

    #[test]
    fn not_found_and_transport_are_distinguished() {
        let nf = DiscordError::Api {
            status: 404,
            body: r#"{"message":"Unknown Message"}"#.into(),
        };
        let api = ApiError::from_discord_error(&nf, None);
        assert_eq!(api.code, "not_found");
        assert_eq!(api.error_source, ErrorSource::Discord);

        let transport = DiscordError::Transport("connection reset".into());
        let api = ApiError::from_discord_error(&transport, None);
        assert_eq!(api.code, "transport");
        assert_eq!(api.error_source, ErrorSource::Transport);
        assert!(api.retryable);
    }

    #[test]
    fn metrics_count_requests_and_waits() {
        let metrics = ClientMetrics::default();
        metrics.record_request();
        metrics.record_request();
        metrics.record_wait(
            "GET /channels/{channel.id}/messages",
            Duration::from_millis(150),
        );
        metrics.record_rate_limit_hit();
        metrics.record_rate_limit_hit();
        metrics.record_pre_wait(Duration::from_millis(40));
        metrics.record_fast_fail();
        let snap = metrics.snapshot();
        assert_eq!(snap.http_requests, 2);
        assert_eq!(snap.rate_limit_hits, 2);
        assert_eq!(snap.rate_limit_pre_waits, 1);
        assert_eq!(snap.rate_limit_pre_wait_ms, 40);
        assert_eq!(snap.rate_limit_fast_fails, 1);
        assert_eq!(snap.rate_limit_waits, 1);
        assert_eq!(snap.rate_limit_wait_ms, 150);
        assert_eq!(snap.recent_waits.len(), 1);
        assert_eq!(
            snap.recent_waits[0].bucket,
            "GET /channels/{channel.id}/messages"
        );
    }

    #[test]
    fn rate_limit_errors_report_retry_after_rounded_up() {
        let api = ApiError::from_discord_error(
            &DiscordError::RateLimited {
                retry_after: Duration::from_micros(1_500_001),
            },
            None,
        );
        assert_eq!(api.code, "rate_limited");
        assert!(api.retryable);
        assert_eq!(api.retry_after_ms, Some(1501));

        let api = ApiError::from_discord_error(
            &DiscordError::RateLimit(crate::rate_limit::RateLimitError::WaitTooLong(
                Duration::from_secs(300),
            )),
            None,
        );
        assert_eq!(api.error_source, ErrorSource::RateLimit);
        assert_eq!(api.retry_after_ms, Some(300_000));
    }

    #[test]
    fn deadline_exceeded_is_retryable_transport_failure() {
        let api = ApiError::from_discord_error(
            &DiscordError::DeadlineExceeded(Duration::from_secs(25)),
            None,
        );
        assert_eq!(api.error_source, ErrorSource::Transport);
        assert_eq!(api.code, "deadline_exceeded");
        assert!(api.retryable);
    }
}
