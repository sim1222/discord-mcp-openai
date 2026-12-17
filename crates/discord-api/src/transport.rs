//! HTTP transport selection, crate-private REST transport abstraction,
//! Chromium-emulating transport (`wreq`), and the Phase 1 spike.
//!
//! Security and isolation invariants:
//! - [`RestTransport`] is `pub(crate)` and GET-only by construction (no HTTP
//!   method field exists on [`TransportRequest`]).
//! - Redirects are explicitly disabled (`Policy::none()`) on both
//!   [`RustlsTransport`] and [`ChromiumTransport`].
//! - `Authorization` and every emitted `Cookie` header are marked sensitive
//!   (`set_sensitive(true)`), [`CookieSeed`] redacts itself in `Debug` and
//!   `Display`, and every transport error strips its URL/URI.
//! - Error bodies on all non-2xx statuses are read via bounded streaming
//!   decoded-byte collection; status lines and rate-limit headers are returned
//!   promptly without blocking disk I/O or fallible conversion of unrelated
//!   response headers.

use std::{fmt, future::Future, pin::Pin, sync::Arc, time::Duration};

use crate::{
    client::{DiscordError, TokenKind},
    client_profile::ClientProfile,
    credential::CredentialInvalidationHook,
    rate_limit::MAX_COOLDOWN,
};

/// Environment variable selecting the REST HTTP transport.
pub const HTTP_TRANSPORT_ENV: &str = "DISCORD_HTTP_TRANSPORT";

/// Approved public echo endpoint: TrackMe / peet.ws.
pub const PEET_WS_ECHO_URL: &str = "https://tls.peet.ws/api/all";

/// Approved public echo endpoint: BrowserLeaks TLS JSON API.
pub const BROWSERLEAKS_ECHO_URL: &str = "https://tls.browserleaks.com/json";

/// Maximum decoded bytes read from a single spike response.
pub const MAX_SPIKE_RESPONSE_BYTES: usize = 256 * 1024;

/// Upper bound on decoded bytes read from a successful REST JSON response.
pub(crate) const MAX_SUCCESS_BODY_BYTES: usize = 32 * 1024 * 1024;

/// Maximum raw byte length accepted by [`CookieSeed::parse`] (16 KiB).
pub const MAX_COOKIE_SEED_BYTES: usize = 16 * 1024;

/// Maximum cookie name=value pairs accepted by [`CookieSeed::parse`].
pub const MAX_COOKIE_SEED_PAIRS: usize = 64;

/// Which HTTP/TLS transport stack REST requests use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HttpTransportKind {
    /// Existing `reqwest` + `rustls` stack.
    #[default]
    Rustls,
    /// Chromium-emulating BoringSSL + HTTP/2 stack (`wreq`).
    Chromium,
}

impl HttpTransportKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Rustls => "rustls",
            Self::Chromium => "chromium",
        }
    }

    /// Parse `DISCORD_HTTP_TRANSPORT` (case-insensitive; unset or empty defaults to `rustls`).
    /// Never retains or echoes raw invalid input.
    pub fn from_env_value(raw: Option<&str>) -> Result<Self, HttpTransportError> {
        let normalized = raw.map(str::trim).filter(|s| !s.is_empty());
        match normalized.map(str::to_ascii_lowercase).as_deref() {
            None | Some("rustls") => Ok(Self::Rustls),
            Some("chromium") => Ok(Self::Chromium),
            Some(_) => Err(HttpTransportError::InvalidKind),
        }
    }
}

impl fmt::Display for HttpTransportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Validated `Accept-Language` header override (printable ASCII only, no CR/LF,
/// tabs, or other control characters).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptLanguage(String);

impl AcceptLanguage {
    pub fn parse(raw: &str) -> Result<Self, HttpTransportError> {
        if raw.bytes().any(|b| !(0x20..=0x7e).contains(&b)) {
            return Err(HttpTransportError::InvalidAcceptLanguage);
        }
        let trimmed = raw.trim_matches(' ');
        if trimmed.is_empty() || trimmed.len() > 512 {
            return Err(HttpTransportError::InvalidAcceptLanguage);
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Redacted optional `X-Installation-Id` header value copied from the minting
/// browser (`<snowflake>.<token>`). Never renders its value in `Debug`,
/// `Display`, or errors.
#[derive(Clone, PartialEq, Eq)]
pub struct InstallationId(String);

impl InstallationId {
    pub fn parse(raw: &str) -> Result<Self, HttpTransportError> {
        if raw.bytes().any(|b| !(0x20..=0x7e).contains(&b)) {
            return Err(HttpTransportError::InvalidInstallationId);
        }
        let trimmed = raw.trim_matches(' ');
        if trimmed.is_empty()
            || trimmed.len() > 256
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(HttpTransportError::InvalidInstallationId);
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for InstallationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InstallationId([REDACTED])")
    }
}

impl fmt::Display for InstallationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Redacted one-time in-memory cookie seed parsed from a `Cookie:` header string.
///
/// Intentionally non-`Clone` so a seed is consumed at most once during initial
/// cookie store construction and cannot be silently replayed across client
/// reconfiguration. Never renders cookie names or values in `Debug`, `Display`,
/// or errors.
#[derive(PartialEq, Eq)]
pub struct CookieSeed {
    pairs: Vec<(String, String)>,
}

impl CookieSeed {
    /// Parse a `name=value; name2=value2` cookie string (optionally prefixed
    /// with `Cookie:`). Enforces strict byte-length (16 KiB) and pair-count
    /// (64) limits and validates the ASCII alphabet before any slicing,
    /// without echoing any portion of the raw input.
    pub fn parse(raw: &str) -> Result<Self, HttpTransportError> {
        if raw.len() > MAX_COOKIE_SEED_BYTES {
            return Err(HttpTransportError::InvalidCookieSeed);
        }
        // Validate pure ASCII (printable 0x20..=0x7e plus outer CR/LF) BEFORE
        // any indexing so multi-byte UTF-8 or control bytes (including NUL and
        // horizontal tabs) can never panic or slip past.
        if !raw
            .bytes()
            .all(|b| matches!(b, b'\r' | b'\n' | 0x20..=0x7e))
        {
            return Err(HttpTransportError::InvalidCookieSeed);
        }
        // Allow only leading/trailing line breaks from secret files; embedded
        // CR/LF inside the header content is rejected to prevent header smuggling.
        let trimmed = raw.trim_matches(|c| matches!(c, ' ' | '\r' | '\n'));
        if trimmed.is_empty() || trimmed.contains(['\r', '\n']) {
            return Err(HttpTransportError::InvalidCookieSeed);
        }
        let body = if trimmed
            .as_bytes()
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"cookie:"))
        {
            trimmed[7..].trim_matches(' ')
        } else {
            trimmed
        };
        if body.is_empty() {
            return Err(HttpTransportError::InvalidCookieSeed);
        }

        let mut pairs = Vec::new();
        for segment in body.split(';') {
            let segment = segment.trim_matches(' ');
            if segment.is_empty() {
                continue;
            }
            if pairs.len() >= MAX_COOKIE_SEED_PAIRS {
                return Err(HttpTransportError::InvalidCookieSeed);
            }
            let (name, value) = segment
                .split_once('=')
                .ok_or(HttpTransportError::InvalidCookieSeed)?;
            let name = name.trim_matches(' ');
            let value = value.trim_matches(' ');
            if !is_valid_cookie_name(name) || !is_valid_cookie_value(value) {
                return Err(HttpTransportError::InvalidCookieSeed);
            }
            pairs.push((name.to_string(), value.to_string()));
        }
        if pairs.is_empty() {
            return Err(HttpTransportError::InvalidCookieSeed);
        }
        Ok(Self { pairs })
    }

    pub fn len(&self) -> usize {
        self.pairs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    #[cfg(feature = "chromium-transport")]
    pub(crate) fn into_pairs(self) -> Vec<(String, String)> {
        self.pairs
    }
}

impl fmt::Debug for CookieSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CookieSeed([REDACTED; {} cookies])", self.pairs.len())
    }
}

impl fmt::Display for CookieSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

fn is_valid_cookie_name(name: &str) -> bool {
    // RFC 6265 / RFC 9110 token characters.
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn is_valid_cookie_value(value: &str) -> bool {
    // Allow non-empty RFC 6265 cookie-octets (plus optional surrounding quotes).
    let inner = value
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(value);
    !inner.is_empty()
        && inner.bytes().all(|b| {
            matches!(
                b,
                0x21 | 0x23..=0x2B | 0x2D..=0x3A | 0x3C..=0x5B | 0x5D..=0x7E
            )
        })
}

/// Configuration specific to the Chromium-emulating REST transport.
///
/// Intentionally non-`Clone` because `cookie_seed` is a one-time startup seed.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ChromiumTransportConfig {
    pub accept_language: Option<AcceptLanguage>,
    pub installation_id: Option<InstallationId>,
    pub cookie_seed: Option<CookieSeed>,
}

/// Complete HTTP transport configuration bound alongside [`ClientProfile`].
#[derive(Debug, Default, PartialEq, Eq)]
pub enum HttpTransportConfig {
    #[default]
    Rustls,
    Chromium(ChromiumTransportConfig),
}

impl HttpTransportConfig {
    pub fn kind(&self) -> HttpTransportKind {
        match self {
            Self::Rustls => HttpTransportKind::Rustls,
            Self::Chromium(_) => HttpTransportKind::Chromium,
        }
    }
}

/// Wire order of HTTP/2 headers for a Chromium same-origin `fetch()` / XHR GET
/// to Discord's REST API. Pseudo-headers (`:method`, `:authority`, `:scheme`,
/// `:path`) are ordered separately via `Http2Options`.
pub const CHROMIUM_FETCH_HEADER_ORDER: &[&str] = &[
    "sec-ch-ua",
    "sec-ch-ua-mobile",
    "sec-ch-ua-platform",
    "authorization",
    "x-super-properties",
    "x-discord-locale",
    "x-discord-timezone",
    "x-debug-options",
    "x-installation-id",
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
];

/// Closed set of destination classes the Phase 1 spike may contact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpikeDestination {
    PeetWs,
    BrowserLeaks,
    Loopback,
}

impl SpikeDestination {
    pub fn label(self) -> &'static str {
        match self {
            Self::PeetWs => "tls.peet.ws/api/all",
            Self::BrowserLeaks => "tls.browserleaks.com/json",
            Self::Loopback => "loopback",
        }
    }
}

/// A validated, canonical destination parsed once via `reqwest::Url`.
///
/// The spike always dispatches the canonical URL stored here rather than
/// re-parsing raw input. Loopback targets accept numeric loopback literals
/// (`127.0.0.1`, `[::1]`) only so DNS resolution cannot redirect traffic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpikeTarget {
    destination: SpikeDestination,
    url: reqwest::Url,
}

impl SpikeTarget {
    pub fn peet_ws() -> Self {
        Self {
            destination: SpikeDestination::PeetWs,
            url: reqwest::Url::parse(PEET_WS_ECHO_URL).expect("static echo URL is valid"),
        }
    }

    pub fn browser_leaks() -> Self {
        Self {
            destination: SpikeDestination::BrowserLeaks,
            url: reqwest::Url::parse(BROWSERLEAKS_ECHO_URL).expect("static echo URL is valid"),
        }
    }

    /// Parse and validate one of the two named public echo endpoints.
    /// Rejects userinfo, queries, fragments, non-default ports, HTTP, and any
    /// host/path outside the closed allowlist.
    pub fn parse_echo(raw: &str) -> Result<Self, HttpTransportError> {
        let parsed = parse_without_userinfo(raw)?;
        classify_echo(parsed).ok_or(HttpTransportError::DestinationNotAllowed)
    }

    /// Parse and validate a numeric loopback test endpoint (`127.0.0.1` or
    /// `[::1]` on `http` or `https`, with no userinfo). DNS names such as
    /// `localhost` are rejected so peer resolution is unambiguous.
    pub fn parse_loopback(raw: &str) -> Result<Self, HttpTransportError> {
        let parsed = parse_without_userinfo(raw)?;
        classify_numeric_loopback(parsed).ok_or(HttpTransportError::DestinationNotAllowed)
    }

    /// Parse a target once against the closed echo allowlist, optionally also
    /// permitting numeric loopback endpoints for local testing.
    pub fn parse(raw: &str, allow_loopback: bool) -> Result<Self, HttpTransportError> {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "peet" => return Ok(Self::peet_ws()),
            "browserleaks" => return Ok(Self::browser_leaks()),
            _ => {}
        }
        let parsed = parse_without_userinfo(trimmed)?;
        if let Some(echo) = classify_echo(parsed.clone()) {
            return Ok(echo);
        }
        if allow_loopback {
            if let Some(loopback) = classify_numeric_loopback(parsed) {
                return Ok(loopback);
            }
        }
        Err(HttpTransportError::DestinationNotAllowed)
    }

    pub fn destination(&self) -> SpikeDestination {
        self.destination
    }

    pub fn url(&self) -> &reqwest::Url {
        &self.url
    }

    pub fn as_str(&self) -> &str {
        self.url.as_str()
    }
}

fn parse_without_userinfo(raw: &str) -> Result<reqwest::Url, HttpTransportError> {
    let parsed = reqwest::Url::parse(raw).map_err(|_| HttpTransportError::InvalidUrl)?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(HttpTransportError::UserinfoForbidden);
    }
    Ok(parsed)
}

fn classify_echo(parsed: reqwest::Url) -> Option<SpikeTarget> {
    if parsed.scheme() != "https"
        || parsed.port().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return None;
    }
    let host = parsed.host_is_allowed_echo_domain()?;
    match (host.as_str(), parsed.path()) {
        ("tls.peet.ws", "/api/all") => Some(SpikeTarget {
            destination: SpikeDestination::PeetWs,
            url: parsed,
        }),
        ("tls.browserleaks.com", "/json") => Some(SpikeTarget {
            destination: SpikeDestination::BrowserLeaks,
            url: parsed,
        }),
        _ => None,
    }
}

fn classify_numeric_loopback(parsed: reqwest::Url) -> Option<SpikeTarget> {
    if !matches!(parsed.scheme(), "http" | "https") || !parsed.host_is_numeric_loopback() {
        return None;
    }
    Some(SpikeTarget {
        destination: SpikeDestination::Loopback,
        url: parsed,
    })
}

/// Errors from transport selection, configuration, or the Phase 1 spike.
/// Never echoes raw input URLs, userinfo, invalid selectors, or credentials.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HttpTransportError {
    #[error("{HTTP_TRANSPORT_ENV} must be `rustls` or `chromium`")]
    InvalidKind,
    #[error("chromium HTTP transport requires building with the `chromium-transport` feature")]
    FeatureDisabled,
    #[error("the chromium HTTP transport requires the browser client profile")]
    RequiresBrowserProfile,
    #[error("accept-language override is empty or contains invalid characters")]
    InvalidAcceptLanguage,
    #[error("installation-id override is empty or contains invalid characters")]
    InvalidInstallationId,
    #[error("cookie seed is empty or malformed")]
    InvalidCookieSeed,
    #[error("spike target is not a valid URL")]
    InvalidUrl,
    #[error("spike target must not contain URL userinfo")]
    UserinfoForbidden,
    #[error("spike target is outside the allowed echo/loopback destinations")]
    DestinationNotAllowed,
    #[error("spike response exceeded the {0}-byte decoded size limit")]
    ResponseTooLarge(usize),
    #[error("spike transport error: {0}")]
    Transport(String),
}

trait UrlHostExt {
    fn host_is_allowed_echo_domain(&self) -> Option<String>;
    fn host_is_numeric_loopback(&self) -> bool;
}

impl UrlHostExt for reqwest::Url {
    fn host_is_allowed_echo_domain(&self) -> Option<String> {
        let host = self.host_str()?;
        if host.parse::<std::net::IpAddr>().is_ok() || host.starts_with('[') {
            return None;
        }
        Some(host.to_ascii_lowercase())
    }

    fn host_is_numeric_loopback(&self) -> bool {
        let Some(host) = self.host_str() else {
            return false;
        };
        let unbracketed = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        unbracketed
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    }
}

// ============================================================================
// Crate-private REST transport abstraction (Phase 2a)
// ============================================================================

/// Authorization header value plus credential generation for one REST attempt.
/// Never renders the token in `Debug`.
pub(crate) struct SensitiveAuthorization {
    raw: String,
    pub(crate) generation: u64,
}

impl SensitiveAuthorization {
    pub(crate) fn new(raw: String, generation: u64) -> Self {
        Self { raw, generation }
    }

    pub(crate) fn to_reqwest_header(&self) -> Result<reqwest::header::HeaderValue, DiscordError> {
        let mut value = reqwest::header::HeaderValue::from_str(&self.raw)
            .map_err(|_| DiscordError::MalformedToken)?;
        value.set_sensitive(true);
        Ok(value)
    }

    #[cfg(feature = "chromium-transport")]
    pub(crate) fn to_wreq_header(&self) -> Result<wreq::header::HeaderValue, DiscordError> {
        let mut value = wreq::header::HeaderValue::from_str(&self.raw)
            .map_err(|_| DiscordError::MalformedToken)?;
        value.set_sensitive(true);
        Ok(value)
    }
}

impl fmt::Debug for SensitiveAuthorization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SensitiveAuthorization")
            .field("value", &"[REDACTED]")
            .field("generation", &self.generation)
            .finish()
    }
}

/// A read-only GET request handed to [`RestTransport`].
/// No HTTP method field exists: GET-only is enforced by construction.
pub(crate) struct TransportRequest {
    pub(crate) url: reqwest::Url,
    pub(crate) authorization: SensitiveAuthorization,
}

/// Rate-limit metadata extracted case-insensitively from response headers
/// without touching unrelated headers or copying `Set-Cookie`.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct RateLimitHeaders {
    pub(crate) remaining: Option<u32>,
    pub(crate) reset_after: Option<Duration>,
    pub(crate) retry_after: Option<Duration>,
    pub(crate) bucket: Option<String>,
    pub(crate) global: bool,
}

impl RateLimitHeaders {
    pub(crate) fn from_reqwest(headers: &reqwest::header::HeaderMap) -> Self {
        Self::from_lookup(|name| headers.get(name).and_then(|v| v.to_str().ok()))
    }

    #[cfg(feature = "chromium-transport")]
    pub(crate) fn from_wreq(headers: &wreq::header::HeaderMap) -> Self {
        Self::from_lookup(|name| headers.get(name).and_then(|v| v.to_str().ok()))
    }

    fn from_lookup<'a>(get: impl Fn(&'static str) -> Option<&'a str>) -> Self {
        let remaining = get("x-ratelimit-remaining").and_then(|v| v.trim().parse::<u32>().ok());
        let reset_after = get("x-ratelimit-reset-after")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .and_then(secs_to_duration);
        let retry_after = get("retry-after")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .and_then(secs_to_duration);
        let bucket = get("x-ratelimit-bucket")
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        let global = get("x-ratelimit-global")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
            || get("x-ratelimit-scope").is_some_and(|v| v.trim().eq_ignore_ascii_case("global"));
        Self {
            remaining,
            reset_after,
            retry_after,
            bucket,
            global,
        }
    }
}

pub(crate) fn secs_to_duration(secs: f64) -> Option<Duration> {
    (secs.is_finite() && secs >= 0.0)
        .then(|| Duration::from_secs_f64(secs.min(MAX_COOLDOWN.as_secs_f64())))
}

/// Lazy streaming response body supporting bounded decoded-byte collection.
pub(crate) enum TransportBody {
    Rustls(reqwest::Response),
    #[cfg(feature = "chromium-transport")]
    Chromium(wreq::Response),
}

impl TransportBody {
    /// Read at most `max_bytes` decoded bytes within `timeout`, slicing any
    /// chunk that would exceed `max_bytes` so an over-limit or compressed error
    /// response never allocates beyond `max_bytes`. A failed or slow read
    /// yields what arrived.
    pub(crate) async fn read_bounded_error(self, max_bytes: usize, timeout: Duration) -> String {
        let mut body = Vec::new();
        match self {
            Self::Rustls(mut response) => {
                let read = async {
                    while let Ok(Some(chunk)) = response.chunk().await {
                        let room = max_bytes.saturating_sub(body.len());
                        if room == 0 {
                            break;
                        }
                        let take = chunk.len().min(room);
                        body.extend_from_slice(&chunk[..take]);
                        if body.len() >= max_bytes {
                            break;
                        }
                    }
                };
                let _ = tokio::time::timeout(timeout, read).await;
            }
            #[cfg(feature = "chromium-transport")]
            Self::Chromium(response) => {
                use futures::StreamExt;
                let mut stream = response.bytes_stream();
                let read = async {
                    while let Some(Ok(chunk)) = stream.next().await {
                        let room = max_bytes.saturating_sub(body.len());
                        if room == 0 {
                            break;
                        }
                        let take = chunk.len().min(room);
                        body.extend_from_slice(&chunk[..take]);
                        if body.len() >= max_bytes {
                            break;
                        }
                    }
                };
                let _ = tokio::time::timeout(timeout, read).await;
            }
        }
        String::from_utf8_lossy(&body).into_owned()
    }

    /// Read a successful response body as UTF-8 text with the default 32 MiB safety cap.
    pub(crate) async fn read_text(self) -> Result<String, DiscordError> {
        self.read_text_bounded(MAX_SUCCESS_BODY_BYTES).await
    }

    /// Read a successful response body as strict UTF-8 text up to `max_bytes`.
    pub(crate) async fn read_text_bounded(self, max_bytes: usize) -> Result<String, DiscordError> {
        let mut body = Vec::new();
        match self {
            Self::Rustls(mut response) => {
                while let Some(chunk) = response.chunk().await.map_err(reqwest_transport_error)? {
                    if body.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(DiscordError::InvalidResponse(
                            "response body exceeded maximum decoded size".to_string(),
                        ));
                    }
                    body.extend_from_slice(&chunk);
                }
            }
            #[cfg(feature = "chromium-transport")]
            Self::Chromium(response) => {
                use futures::StreamExt;
                let mut stream = response.bytes_stream();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(wreq_transport_error)?;
                    if body.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(DiscordError::InvalidResponse(
                            "response body exceeded maximum decoded size".to_string(),
                        ));
                    }
                    body.extend_from_slice(&chunk);
                }
            }
        }
        String::from_utf8(body).map_err(|e| DiscordError::InvalidResponse(e.to_string()))
    }
}

/// Immediate response returned as soon as response headers arrive.
pub(crate) struct TransportResponse {
    pub(crate) status: u16,
    pub(crate) rate_headers: RateLimitHeaders,
    pub(crate) body: TransportBody,
}

/// Crate-private read-only HTTP transport boundary.
pub(crate) trait RestTransport: Send + Sync {
    fn kind(&self) -> HttpTransportKind;

    fn send_get<'a>(
        &'a self,
        request: TransportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<TransportResponse, DiscordError>> + Send + 'a>>;

    /// Optional credential invalidation hook (used by `ChromiumTransport` to
    /// purge and fence its in-memory cookie store on 401/4004 or rotation).
    fn invalidation_hook(&self) -> Option<Arc<dyn CredentialInvalidationHook>> {
        None
    }

    /// Rebuild transport headers for an updated [`ClientProfile`] while
    /// preserving any live credential-bound state (such as an existing
    /// `ChromiumTransport` cookie hub, without replaying any startup seed).
    fn rebuild_for_profile(
        &self,
        token_kind: TokenKind,
        profile: &ClientProfile,
    ) -> Result<Arc<dyn RestTransport>, DiscordError>;

    /// Test helper: inspect whether the active cookie store currently has any
    /// cookies for `uri` (always `false` on `RustlsTransport`).
    #[cfg(test)]
    fn has_cookies_for_test(&self, _uri: &str) -> bool {
        false
    }
}

pub(crate) fn reqwest_transport_error(error: reqwest::Error) -> DiscordError {
    DiscordError::Transport(error.without_url().to_string())
}

#[cfg(feature = "chromium-transport")]
pub(crate) fn wreq_transport_error(error: wreq::Error) -> DiscordError {
    DiscordError::Transport(error.without_uri().to_string())
}

/// Production `reqwest` + `rustls` transport. Redirects and ambient proxies are disabled.
pub(crate) struct RustlsTransport {
    client: reqwest::Client,
}

impl RustlsTransport {
    pub(crate) fn new(profile: &ClientProfile) -> Result<Self, DiscordError> {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
        let mut headers = HeaderMap::new();
        for (name, value) in profile.rest_headers() {
            let value = HeaderValue::from_str(&value).map_err(|_| {
                DiscordError::Transport(format!(
                    "client profile header {name} has an invalid value"
                ))
            })?;
            headers.insert(HeaderName::from_static(name), value);
        }
        let client = reqwest::Client::builder()
            .user_agent(profile.user_agent())
            .default_headers(headers)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(reqwest_transport_error)?;
        Ok(Self { client })
    }
}

impl RestTransport for RustlsTransport {
    fn kind(&self) -> HttpTransportKind {
        HttpTransportKind::Rustls
    }

    fn send_get<'a>(
        &'a self,
        request: TransportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<TransportResponse, DiscordError>> + Send + 'a>> {
        Box::pin(async move {
            let auth = request.authorization.to_reqwest_header()?;
            let response = self
                .client
                .get(request.url)
                .header(reqwest::header::AUTHORIZATION, auth)
                .send()
                .await
                .map_err(reqwest_transport_error)?;
            let status = response.status().as_u16();
            let rate_headers = RateLimitHeaders::from_reqwest(response.headers());
            Ok(TransportResponse {
                status,
                rate_headers,
                body: TransportBody::Rustls(response),
            })
        })
    }

    fn rebuild_for_profile(
        &self,
        token_kind: TokenKind,
        profile: &ClientProfile,
    ) -> Result<Arc<dyn RestTransport>, DiscordError> {
        if matches!(profile, ClientProfile::Browser(_)) && token_kind == TokenKind::Bot {
            return Err(DiscordError::ProfileRequiresUserToken);
        }
        Ok(Arc::new(Self::new(profile)?))
    }
}

/// Validate `(token_kind, profile, transport_config)` together and build the
/// concrete [`RestTransport`], consuming any one-time [`CookieSeed`] scoped to
/// `seed_origin`.
pub(crate) fn build_rest_transport(
    token_kind: TokenKind,
    profile: &ClientProfile,
    transport_config: HttpTransportConfig,
    seed_origin: &str,
) -> Result<Arc<dyn RestTransport>, DiscordError> {
    if matches!(profile, ClientProfile::Browser(_)) && token_kind == TokenKind::Bot {
        return Err(DiscordError::ProfileRequiresUserToken);
    }
    match transport_config {
        HttpTransportConfig::Rustls => Ok(Arc::new(RustlsTransport::new(profile)?)),
        HttpTransportConfig::Chromium(chromium_cfg) => {
            let ClientProfile::Browser(fingerprint) = profile else {
                return Err(DiscordError::TransportConfig(
                    HttpTransportError::RequiresBrowserProfile,
                ));
            };
            #[cfg(feature = "chromium-transport")]
            {
                let transport =
                    chromium_rest::ChromiumTransport::new(fingerprint, chromium_cfg, seed_origin)?;
                Ok(Arc::new(transport))
            }
            #[cfg(not(feature = "chromium-transport"))]
            {
                let _ = (fingerprint, chromium_cfg, seed_origin);
                Err(DiscordError::TransportConfig(
                    HttpTransportError::FeatureDisabled,
                ))
            }
        }
    }
}

// ============================================================================
// Chromium transport + generation-scoped cookie isolation (feature = "chromium-transport")
// ============================================================================

#[cfg(feature = "chromium-transport")]
pub(crate) mod chromium_rest {
    use std::{
        collections::HashMap,
        future::Future,
        pin::Pin,
        sync::{Arc, Mutex, PoisonError},
        time::Duration,
    };

    use wreq::{
        cookie::{CookieStore, Cookies, Jar},
        header::{HeaderMap, HeaderName, HeaderValue, OrigHeaderMap},
        http2::{StreamDependency, StreamId},
        IntoEmulation, Uri, Version,
    };
    use wreq_util::{Emulation, Platform, Profile};

    use super::{
        wreq_transport_error, AcceptLanguage, ChromiumTransportConfig, CookieSeed,
        HttpTransportError, HttpTransportKind, InstallationId, RateLimitHeaders, RestTransport,
        TransportBody, TransportRequest, TransportResponse, CHROMIUM_FETCH_HEADER_ORDER,
    };
    use crate::{
        client::{DiscordError, TokenKind},
        client_profile::{BrowserFingerprint, ClientProfile},
        credential::CredentialInvalidationHook,
    };

    struct GenerationJarState {
        jar: Jar,
        invalidated: bool,
    }

    /// In-memory cookie jar bound permanently to a single credential generation.
    ///
    /// Guarantees:
    /// - zero blocking disk I/O in `set_cookies`,
    /// - `set_sensitive(true)` on every emitted `Cookie` `HeaderValue` (H1 & H2),
    /// - once invalidated (by rotation or terminal 401/4004 rejection), `jar` is
    ///   dropped immediately, `cookies()` returns `Cookies::Empty`, and every
    ///   subsequent `set_cookies()` is a no-op.
    pub(crate) struct GenerationCookieStore {
        generation: u64,
        state: Mutex<GenerationJarState>,
    }

    impl GenerationCookieStore {
        pub(crate) fn new_empty(generation: u64) -> Self {
            Self {
                generation,
                state: Mutex::new(GenerationJarState {
                    jar: Jar::default(),
                    invalidated: false,
                }),
            }
        }

        pub(crate) fn new_seeded(
            generation: u64,
            seed: Option<CookieSeed>,
            seed_origin: &str,
        ) -> Self {
            let jar = Jar::default();
            if let Some(seed) = seed {
                if let Ok(uri) = seed_origin.parse::<Uri>() {
                    let secure_attr = if seed_origin.starts_with("https://") {
                        "; Secure"
                    } else {
                        ""
                    };
                    let values: Vec<HeaderValue> = seed
                        .into_pairs()
                        .into_iter()
                        .filter_map(|(name, value)| {
                            let mut hdr = HeaderValue::from_str(&format!(
                                "{name}={value}; Path=/{secure_attr}"
                            ))
                            .ok()?;
                            hdr.set_sensitive(true);
                            Some(hdr)
                        })
                        .collect();
                    let mut iter = values.iter();
                    jar.set_cookies(&mut iter, &uri);
                }
            }
            Self {
                generation,
                state: Mutex::new(GenerationJarState {
                    jar,
                    invalidated: false,
                }),
            }
        }

        #[cfg(test)]
        pub(crate) fn generation(&self) -> u64 {
            self.generation
        }

        pub(crate) fn invalidate(&self) {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.invalidated = true;
            state.jar = Jar::default();
        }
    }

    impl CookieStore for GenerationCookieStore {
        fn set_cookies(&self, cookie_headers: &mut dyn Iterator<Item = &HeaderValue>, uri: &Uri) {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.invalidated {
                return;
            }
            state.jar.set_cookies(cookie_headers, uri);
        }

        fn cookies(&self, uri: &Uri, version: Version) -> Cookies {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.invalidated {
                return Cookies::Empty;
            }
            match state.jar.cookies(uri, version) {
                Cookies::Compressed(mut val) => {
                    val.set_sensitive(true);
                    Cookies::Compressed(val)
                }
                Cookies::Uncompressed(mut vals) => {
                    for val in &mut vals {
                        val.set_sensitive(true);
                    }
                    Cookies::Uncompressed(vals)
                }
                Cookies::Empty => Cookies::Empty,
                other => other,
            }
        }
    }

    struct HubState {
        current_generation: u64,
        terminal_purged: bool,
        profile_revision: u64,
        active_store: Arc<GenerationCookieStore>,
        active_client: Option<wreq::Client>,
    }

    /// Coordinates generation-scoped [`GenerationCookieStore`] instances and
    /// their bound `wreq::Client`s across credential rotations, terminal
    /// rejections, and client profile updates.
    ///
    /// Because every credential generation has its own [`GenerationCookieStore`]
    /// and its own `wreq::Client`, and `on_rotated` invalidates the old store
    /// BEFORE `Credential::rotate` publishes the replacement token:
    /// - a request with the new authorization can never read the old jar;
    /// - a paused request holding an older authorization is rejected as
    ///   `CredentialSuperseded` before sending and can never read or write the
    ///   new jar;
    /// - an already-in-flight older request only holds a client bound to its
    ///   own invalidated `GenerationCookieStore`, so its late `Set-Cookie`
    ///   headers are dropped and never block legitimate writes/deletions on the
    ///   new generation's store;
    /// - `with_client_profile` preserves this hub and its active store without
    ///   replaying any consumed startup seed.
    pub(crate) struct ChromiumCookieHub {
        state: Mutex<HubState>,
    }

    impl ChromiumCookieHub {
        pub(crate) fn new(seed: Option<CookieSeed>, seed_origin: &str) -> Self {
            Self {
                state: Mutex::new(HubState {
                    current_generation: 0,
                    terminal_purged: false,
                    profile_revision: 0,
                    active_store: Arc::new(GenerationCookieStore::new_seeded(0, seed, seed_origin)),
                    active_client: None,
                }),
            }
        }

        fn build_wreq_client(
            fingerprint: &BrowserFingerprint,
            accept_language: Option<&AcceptLanguage>,
            installation_id: Option<&InstallationId>,
            store: Arc<GenerationCookieStore>,
        ) -> Result<wreq::Client, DiscordError> {
            let emulation = build_chromium_emulation(
                fingerprint,
                accept_language.map(|a| a.as_str()),
                installation_id.map(|id| id.as_str()),
                true,
            )
            .map_err(|e| DiscordError::Transport(e.to_string()))?;

            wreq::Client::builder()
                .emulation(emulation)
                .cookie_provider(store)
                .no_proxy()
                .redirect(wreq::redirect::Policy::none())
                .retry(wreq::retry::Policy::never())
                .pool_max_idle_per_host(1)
                .pool_idle_timeout(Duration::from_secs(90))
                .timeout(Duration::from_secs(30))
                .build()
                .map_err(wreq_transport_error)
        }

        fn install_initial_client(
            &self,
            fingerprint: &BrowserFingerprint,
            accept_language: Option<&AcceptLanguage>,
            installation_id: Option<&InstallationId>,
        ) -> Result<(), DiscordError> {
            let (store, gen, rev) = {
                let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                (
                    Arc::clone(&state.active_store),
                    state.current_generation,
                    state.profile_revision,
                )
            };
            let client =
                Self::build_wreq_client(fingerprint, accept_language, installation_id, store)?;
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !state.terminal_purged
                && state.current_generation == gen
                && state.profile_revision == rev
            {
                state.active_client = Some(client);
            }
            Ok(())
        }

        fn rebuild_for_profile(
            &self,
            fingerprint: &BrowserFingerprint,
            accept_language: Option<&AcceptLanguage>,
            installation_id: Option<&InstallationId>,
        ) -> Result<u64, DiscordError> {
            let (store, gen, rev) = {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.profile_revision += 1;
                state.active_client = None;
                (
                    Arc::clone(&state.active_store),
                    state.current_generation,
                    state.profile_revision,
                )
            };
            let client =
                Self::build_wreq_client(fingerprint, accept_language, installation_id, store)?;
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !state.terminal_purged
                && state.current_generation == gen
                && state.profile_revision == rev
            {
                state.active_client = Some(client);
            }
            Ok(rev)
        }

        fn checkout_client(
            &self,
            generation: u64,
            profile_revision: u64,
            fingerprint: &BrowserFingerprint,
            accept_language: Option<&AcceptLanguage>,
            installation_id: Option<&InstallationId>,
        ) -> Result<wreq::Client, DiscordError> {
            let store = {
                let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.terminal_purged {
                    return Err(DiscordError::Transport(
                        "credential rejected before send".to_string(),
                    ));
                }
                if generation < state.current_generation {
                    return Err(DiscordError::CredentialSuperseded { discord_code: None });
                }
                if generation > state.current_generation {
                    return Err(DiscordError::Transport(
                        "credential generation mismatch".to_string(),
                    ));
                }
                if state.profile_revision == profile_revision {
                    if let Some(client) = &state.active_client {
                        return Ok(client.clone());
                    }
                }
                Arc::clone(&state.active_store)
            };
            if store.generation != generation {
                return Err(DiscordError::CredentialSuperseded { discord_code: None });
            }

            let client =
                Self::build_wreq_client(fingerprint, accept_language, installation_id, store)?;

            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.terminal_purged {
                return Err(DiscordError::Transport(
                    "credential rejected before send".to_string(),
                ));
            }
            if generation < state.current_generation {
                return Err(DiscordError::CredentialSuperseded { discord_code: None });
            }
            if state.profile_revision == profile_revision && state.active_client.is_none() {
                state.active_client = Some(client.clone());
            }
            Ok(client)
        }

        pub(crate) fn purge_terminal(&self) {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.terminal_purged = true;
            state.active_store.invalidate();
            state.active_client = None;
        }

        pub(crate) fn rotate_generation(&self, new_generation: u64) {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !state.terminal_purged && new_generation > state.current_generation {
                state.active_store.invalidate();
                state.current_generation = new_generation;
                state.active_store = Arc::new(GenerationCookieStore::new_empty(new_generation));
                state.active_client = None;
            }
        }

        #[cfg(test)]
        pub(crate) fn active_store_for_test(&self) -> Arc<GenerationCookieStore> {
            Arc::clone(
                &self
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .active_store,
            )
        }
    }

    impl CredentialInvalidationHook for ChromiumCookieHub {
        fn on_rejected(&self) {
            self.purge_terminal();
        }

        fn on_rotated(&self, new_generation: u64) {
            self.rotate_generation(new_generation);
        }
    }

    /// Production Chromium-emulating REST transport over `wreq` (BoringSSL + HTTP/2).
    /// Redirects, policy retries, and ambient proxies are disabled.
    pub(crate) struct ChromiumTransport {
        hub: Arc<ChromiumCookieHub>,
        fingerprint: BrowserFingerprint,
        accept_language: Option<AcceptLanguage>,
        installation_id: Option<InstallationId>,
        profile_revision: u64,
    }

    impl ChromiumTransport {
        pub(crate) fn new(
            fingerprint: &BrowserFingerprint,
            config: ChromiumTransportConfig,
            seed_origin: &str,
        ) -> Result<Self, DiscordError> {
            let hub = Arc::new(ChromiumCookieHub::new(config.cookie_seed, seed_origin));
            hub.install_initial_client(
                fingerprint,
                config.accept_language.as_ref(),
                config.installation_id.as_ref(),
            )?;
            Ok(Self {
                hub,
                fingerprint: fingerprint.clone(),
                accept_language: config.accept_language,
                installation_id: config.installation_id,
                profile_revision: 0,
            })
        }
    }

    impl RestTransport for ChromiumTransport {
        fn kind(&self) -> HttpTransportKind {
            HttpTransportKind::Chromium
        }

        fn send_get<'a>(
            &'a self,
            request: TransportRequest,
        ) -> Pin<Box<dyn Future<Output = Result<TransportResponse, DiscordError>> + Send + 'a>>
        {
            Box::pin(async move {
                let auth = request.authorization.to_wreq_header()?;
                let client = self.hub.checkout_client(
                    request.authorization.generation,
                    self.profile_revision,
                    &self.fingerprint,
                    self.accept_language.as_ref(),
                    self.installation_id.as_ref(),
                )?;
                let response = client
                    .get(request.url.as_str())
                    .header(wreq::header::AUTHORIZATION, auth)
                    .send()
                    .await
                    .map_err(wreq_transport_error)?;
                let status = response.status().as_u16();
                let rate_headers = RateLimitHeaders::from_wreq(response.headers());
                Ok(TransportResponse {
                    status,
                    rate_headers,
                    body: TransportBody::Chromium(response),
                })
            })
        }

        fn invalidation_hook(&self) -> Option<Arc<dyn CredentialInvalidationHook>> {
            Some(Arc::clone(&self.hub) as _)
        }

        fn rebuild_for_profile(
            &self,
            token_kind: TokenKind,
            profile: &ClientProfile,
        ) -> Result<Arc<dyn RestTransport>, DiscordError> {
            if matches!(profile, ClientProfile::Browser(_)) && token_kind == TokenKind::Bot {
                return Err(DiscordError::ProfileRequiresUserToken);
            }
            let ClientProfile::Browser(fingerprint) = profile else {
                return Err(DiscordError::TransportConfig(
                    HttpTransportError::RequiresBrowserProfile,
                ));
            };
            let rev = self.hub.rebuild_for_profile(
                fingerprint,
                self.accept_language.as_ref(),
                self.installation_id.as_ref(),
            )?;
            Ok(Arc::new(Self {
                hub: Arc::clone(&self.hub),
                fingerprint: fingerprint.clone(),
                accept_language: self.accept_language.clone(),
                installation_id: self.installation_id.clone(),
                profile_revision: rev,
            }))
        }

        #[cfg(test)]
        fn has_cookies_for_test(&self, uri: &str) -> bool {
            let Ok(uri) = uri.parse::<Uri>() else {
                return false;
            };
            let store = self.hub.active_store_for_test();
            !matches!(store.cookies(&uri, Version::HTTP_11), Cookies::Empty)
        }
    }

    pub(crate) fn build_chromium_emulation(
        fingerprint: &BrowserFingerprint,
        accept_language_override: Option<&str>,
        installation_id: Option<&str>,
        include_discord_app_headers: bool,
    ) -> Result<wreq::Emulation, super::HttpTransportError> {
        let mut emulation = Emulation::builder()
            .profile(Profile::Edge148)
            .platform(Platform::Linux)
            .headers(false)
            .build()
            .into_emulation();

        // Match Chromium's HEADERS stream dependency weight 256 (255 on wire, exclusive).
        if let Some(h2) = emulation.http2_options.as_mut() {
            h2.headers_stream_dependency = Some(StreamDependency::new(StreamId::zero(), 255, true));
        }

        let headers_list = collect_headers(
            fingerprint,
            accept_language_override,
            installation_id,
            include_discord_app_headers,
            true,
        );
        let mut header_map = HeaderMap::new();
        for (name, value) in headers_list {
            let mut val = HeaderValue::from_str(&value)
                .map_err(|_| super::HttpTransportError::Transport("invalid header".to_string()))?;
            if name == "x-installation-id" {
                val.set_sensitive(true);
            }
            header_map.insert(HeaderName::from_static(name), val);
        }

        // Pre-populate every Chromium fetch header slot (`authorization` at #4,
        // `x-installation-id` at #9, `cookie` before `priority`).
        let mut orig_headers = OrigHeaderMap::new();
        for &name in CHROMIUM_FETCH_HEADER_ORDER {
            orig_headers.insert(name);
        }

        emulation.headers = header_map;
        emulation.orig_headers = orig_headers;
        Ok(emulation)
    }

    const DISCORD_APP_AND_REFERER_HEADERS: &[&str] = &[
        "x-super-properties",
        "x-discord-locale",
        "x-discord-timezone",
        "x-debug-options",
        "x-installation-id",
        "referer",
    ];

    pub(crate) fn collect_headers(
        fingerprint: &BrowserFingerprint,
        accept_language_override: Option<&str>,
        installation_id: Option<&str>,
        include_discord_app_headers: bool,
        include_chromium_transport_headers: bool,
    ) -> Vec<(&'static str, String)> {
        let profile = ClientProfile::Browser(fingerprint.clone());
        let mut by_name: HashMap<&'static str, String> =
            profile.rest_headers().into_iter().collect();

        if let Some(id) = installation_id {
            by_name.insert("x-installation-id", id.to_string());
        }
        if !include_discord_app_headers {
            for &name in DISCORD_APP_AND_REFERER_HEADERS {
                by_name.remove(name);
            }
        }
        if let Some(lang) = accept_language_override {
            by_name.insert("accept-language", lang.to_string());
        }
        if include_chromium_transport_headers {
            by_name.insert("user-agent", fingerprint.user_agent());
            by_name.insert("accept", "*/*".to_string());
            by_name.insert("accept-encoding", "gzip, deflate, br, zstd".to_string());
            by_name.insert("priority", "u=1, i".to_string());
        }

        CHROMIUM_FETCH_HEADER_ORDER
            .iter()
            .filter_map(|&name| by_name.remove(name).map(|value| (name, value)))
            .collect()
    }
}

// ============================================================================
// Phase 1 Spike Client & Sanitized CLI Summary (feature = "chromium-transport")
// ============================================================================

#[cfg(feature = "chromium-transport")]
pub mod chromium_spike {
    //! Minimal Chromium-emulating REST client for Phase 1 fingerprint verification.

    use std::{sync::Arc, time::Duration};

    use futures::StreamExt;
    use serde_json::Value;
    use wreq::header::HeaderValue;

    use super::{
        chromium_rest::{build_chromium_emulation, collect_headers, GenerationCookieStore},
        HttpTransportError, HttpTransportKind, SpikeDestination, SpikeTarget, HTTP_TRANSPORT_ENV,
        MAX_SPIKE_RESPONSE_BYTES,
    };
    use crate::client_profile::BrowserFingerprint;

    /// Header set for the spike, derived from `BrowserFingerprint`.
    pub struct SpikeHeaders {
        pub headers: Vec<(&'static str, String)>,
    }

    impl SpikeHeaders {
        pub fn from_fingerprint(
            fingerprint: &BrowserFingerprint,
            accept_language_override: Option<&str>,
            include_discord_app_headers: bool,
            include_chromium_transport_headers: bool,
        ) -> Self {
            Self {
                headers: collect_headers(
                    fingerprint,
                    accept_language_override,
                    None,
                    include_discord_app_headers,
                    include_chromium_transport_headers,
                ),
            }
        }
    }

    enum SpikeClientInner {
        Rustls(reqwest::Client),
        Chromium(wreq::Client),
    }

    /// Encapsulated HTTP client for comparing `rustls` and `wreq` Chromium
    /// emulation against the closed echo allowlist or numeric loopback servers.
    ///
    /// Both inner clients explicitly disable ambient proxies (`no_proxy()`) and
    /// redirects (`Policy::none()`), and response reads are bounded to
    /// [`MAX_SPIKE_RESPONSE_BYTES`].
    pub struct SpikeClient {
        inner: SpikeClientInner,
    }

    impl SpikeClient {
        pub fn build(
            kind: HttpTransportKind,
            fingerprint: &BrowserFingerprint,
            accept_language_override: Option<&str>,
            include_discord_app_headers: bool,
        ) -> Result<Self, HttpTransportError> {
            match kind {
                HttpTransportKind::Rustls => build_rustls_spike_client(
                    fingerprint,
                    accept_language_override,
                    include_discord_app_headers,
                ),
                HttpTransportKind::Chromium => build_chromium_spike_client(
                    fingerprint,
                    accept_language_override,
                    include_discord_app_headers,
                    false,
                ),
            }
        }

        #[cfg(test)]
        pub(super) fn build_chromium_http2_only(
            fingerprint: &BrowserFingerprint,
            accept_language_override: Option<&str>,
            include_discord_app_headers: bool,
        ) -> Result<Self, HttpTransportError> {
            build_chromium_spike_client(
                fingerprint,
                accept_language_override,
                include_discord_app_headers,
                true,
            )
        }

        pub async fn get_json(&self, target: &SpikeTarget) -> Result<Value, HttpTransportError> {
            let text = self.get_text(target).await?;
            serde_json::from_str(&text)
                .map_err(|_| HttpTransportError::Transport("invalid JSON response".to_string()))
        }

        pub async fn get_text(&self, target: &SpikeTarget) -> Result<String, HttpTransportError> {
            self.get_text_with_optional_auth(target, None).await
        }

        pub(super) async fn get_text_with_optional_auth(
            &self,
            target: &SpikeTarget,
            synthetic_auth: Option<&str>,
        ) -> Result<String, HttpTransportError> {
            match &self.inner {
                SpikeClientInner::Rustls(client) => {
                    let mut req = client.get(target.url().clone());
                    if let Some(auth) = synthetic_auth {
                        let mut val = reqwest::header::HeaderValue::from_str(auth)
                            .map_err(|_| HttpTransportError::Transport("invalid header".into()))?;
                        val.set_sensitive(true);
                        req = req.header(reqwest::header::AUTHORIZATION, val);
                    }
                    let mut resp = req
                        .send()
                        .await
                        .map_err(|e| HttpTransportError::Transport(e.without_url().to_string()))?;
                    let mut buf = Vec::new();
                    while let Some(chunk) = resp
                        .chunk()
                        .await
                        .map_err(|e| HttpTransportError::Transport(e.without_url().to_string()))?
                    {
                        if buf.len().saturating_add(chunk.len()) > MAX_SPIKE_RESPONSE_BYTES {
                            return Err(HttpTransportError::ResponseTooLarge(
                                MAX_SPIKE_RESPONSE_BYTES,
                            ));
                        }
                        buf.extend_from_slice(&chunk);
                    }
                    String::from_utf8(buf).map_err(|_| {
                        HttpTransportError::Transport("response is not valid UTF-8".to_string())
                    })
                }
                SpikeClientInner::Chromium(client) => {
                    let mut req = client.get(target.as_str());
                    if let Some(auth) = synthetic_auth {
                        let mut val = HeaderValue::from_str(auth)
                            .map_err(|_| HttpTransportError::Transport("invalid header".into()))?;
                        val.set_sensitive(true);
                        req = req.header(wreq::header::AUTHORIZATION, val);
                    }
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| HttpTransportError::Transport(e.without_uri().to_string()))?;
                    let mut stream = resp.bytes_stream();
                    let mut buf = Vec::new();
                    while let Some(chunk) = stream.next().await {
                        let chunk = chunk.map_err(|e| {
                            HttpTransportError::Transport(e.without_uri().to_string())
                        })?;
                        if buf.len().saturating_add(chunk.len()) > MAX_SPIKE_RESPONSE_BYTES {
                            return Err(HttpTransportError::ResponseTooLarge(
                                MAX_SPIKE_RESPONSE_BYTES,
                            ));
                        }
                        buf.extend_from_slice(&chunk);
                    }
                    String::from_utf8(buf).map_err(|_| {
                        HttpTransportError::Transport("response is not valid UTF-8".to_string())
                    })
                }
            }
        }
    }

    fn build_rustls_spike_client(
        fingerprint: &BrowserFingerprint,
        accept_language_override: Option<&str>,
        include_discord_app_headers: bool,
    ) -> Result<SpikeClient, HttpTransportError> {
        use reqwest::header::{HeaderMap as RHeaderMap, HeaderName as RName, HeaderValue as RVal};
        let spike_headers = SpikeHeaders::from_fingerprint(
            fingerprint,
            accept_language_override,
            include_discord_app_headers,
            false,
        );
        let mut headers = RHeaderMap::new();
        for (name, value) in spike_headers.headers {
            let val = RVal::from_str(&value)
                .map_err(|_| HttpTransportError::Transport("invalid header".to_string()))?;
            headers.insert(RName::from_static(name), val);
        }
        let client = reqwest::Client::builder()
            .user_agent(fingerprint.user_agent())
            .default_headers(headers)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| HttpTransportError::Transport(e.without_url().to_string()))?;
        Ok(SpikeClient {
            inner: SpikeClientInner::Rustls(client),
        })
    }

    fn build_chromium_spike_client(
        fingerprint: &BrowserFingerprint,
        accept_language_override: Option<&str>,
        include_discord_app_headers: bool,
        http2_only: bool,
    ) -> Result<SpikeClient, HttpTransportError> {
        let emulation = build_chromium_emulation(
            fingerprint,
            accept_language_override,
            None,
            include_discord_app_headers,
        )?;
        let cookies = Arc::new(GenerationCookieStore::new_empty(0));
        let mut builder = wreq::Client::builder()
            .emulation(emulation)
            .cookie_provider(cookies)
            .no_proxy()
            .redirect(wreq::redirect::Policy::none())
            .retry(wreq::retry::Policy::never())
            .pool_max_idle_per_host(1)
            .pool_idle_timeout(Duration::from_secs(90))
            .timeout(Duration::from_secs(30));
        if http2_only {
            builder = builder.http2_only();
        }
        let client = builder
            .build()
            .map_err(|e| HttpTransportError::Transport(e.without_uri().to_string()))?;
        Ok(SpikeClient {
            inner: SpikeClientInner::Chromium(client),
        })
    }

    /// Parsed spike CLI options (never echoes raw invalid arguments in errors).
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SpikeCliArgs {
        pub kind: HttpTransportKind,
        pub target: SpikeTarget,
        pub include_app_headers: bool,
        pub help: bool,
    }

    pub const SPIKE_USAGE: &str = "Usage: chromium_transport_spike [--transport rustls|chromium] [--with-discord-headers] [--allow-loopback] [peet|browserleaks|URL]";

    /// Parse spike CLI arguments from raw OS strings without panicking or
    /// echoing non-UTF-8 bytes, unexpected arguments, or invalid selector values.
    pub fn parse_cli_os_args(
        args: impl IntoIterator<Item = std::ffi::OsString>,
        env_transport: Option<std::ffi::OsString>,
    ) -> Result<SpikeCliArgs, String> {
        let mut utf8_args = Vec::new();
        for raw in args {
            let arg = raw
                .into_string()
                .map_err(|_| format!("invalid non-UTF-8 argument\n{SPIKE_USAGE}"))?;
            utf8_args.push(arg);
        }
        let env_str = match env_transport {
            None => None,
            Some(raw) => Some(raw.into_string().map_err(|_| {
                format!("invalid non-UTF-8 value in {HTTP_TRANSPORT_ENV}\n{SPIKE_USAGE}")
            })?),
        };
        parse_cli_args(utf8_args, env_str.as_deref())
    }

    /// Parse spike CLI arguments strictly without echoing unexpected arguments
    /// or invalid selector values.
    pub fn parse_cli_args(
        args: impl IntoIterator<Item = String>,
        env_transport: Option<&str>,
    ) -> Result<SpikeCliArgs, String> {
        let mut transport_override: Option<String> = None;
        let mut raw_target: Option<String> = None;
        let mut include_app_headers = false;
        let mut allow_loopback = false;

        let mut iter = args.into_iter();
        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "--transport" => {
                    let val = iter
                        .next()
                        .ok_or_else(|| format!("--transport requires a value\n{SPIKE_USAGE}"))?;
                    transport_override = Some(val);
                }
                "--with-discord-headers" => include_app_headers = true,
                "--allow-loopback" => allow_loopback = true,
                "--help" | "-h" => {
                    return Ok(SpikeCliArgs {
                        kind: HttpTransportKind::Rustls,
                        target: SpikeTarget::peet_ws(),
                        include_app_headers: false,
                        help: true,
                    });
                }
                s if !s.starts_with('-') && raw_target.is_none() => {
                    raw_target = Some(arg);
                }
                _ => {
                    return Err(format!("invalid or unexpected argument\n{SPIKE_USAGE}"));
                }
            }
        }

        let kind =
            HttpTransportKind::from_env_value(transport_override.as_deref().or(env_transport))
                .map_err(|e| e.to_string())?;
        let target = match raw_target.as_deref() {
            Some(raw) => SpikeTarget::parse(raw, allow_loopback).map_err(|e| e.to_string())?,
            None => SpikeTarget::peet_ws(),
        };
        Ok(SpikeCliArgs {
            kind,
            target,
            include_app_headers,
            help: false,
        })
    }

    /// Format strictly typed, non-sensitive summary lines from a spike JSON
    /// response. Rejects unexpected JSON types (e.g. nested objects under `ok`)
    /// and malformed header lines lacking `:`.
    pub fn format_spike_summary(
        kind: HttpTransportKind,
        destination: SpikeDestination,
        include_app_headers: bool,
        json: &Value,
    ) -> Result<String, String> {
        let mut out = String::new();
        out.push_str(&format!("transport: {kind}\n"));
        out.push_str(&format!("destination: {}\n", destination.label()));
        out.push_str(&format!("discord_app_headers: {include_app_headers}\n"));

        match destination {
            SpikeDestination::PeetWs => {
                let tls = json
                    .get("tls")
                    .and_then(Value::as_object)
                    .ok_or_else(|| "peet.ws response missing `tls` object".to_string())?;
                push_safe_str(&mut out, "http_version", json.get("http_version"))?;
                push_safe_str(&mut out, "ja4", tls.get("ja4"))?;
                push_safe_str(&mut out, "ja4_r", tls.get("ja4_r"))?;
                push_safe_str(&mut out, "peetprint_hash", tls.get("peetprint_hash"))?;
                if let Some(h2) = json.get("http2").and_then(Value::as_object) {
                    push_safe_str(&mut out, "akamai_fingerprint", h2.get("akamai_fingerprint"))?;
                    push_safe_str(&mut out, "akamai_hash", h2.get("akamai_fingerprint_hash"))?;
                    if let Some(frames) = h2.get("sent_frames").and_then(Value::as_array) {
                        for frame in frames {
                            if frame.get("frame_type").and_then(Value::as_str) == Some("HEADERS") {
                                if let Some(prio) = frame.get("priority").and_then(Value::as_object)
                                {
                                    let depends_on =
                                        prio.get("depends_on").and_then(Value::as_u64).ok_or_else(
                                            || "invalid h2_priority.depends_on".to_string(),
                                        )?;
                                    let exclusive =
                                        prio.get("exclusive").and_then(Value::as_u64).ok_or_else(
                                            || "invalid h2_priority.exclusive".to_string(),
                                        )?;
                                    let weight = prio
                                        .get("weight")
                                        .and_then(Value::as_u64)
                                        .ok_or_else(|| "invalid h2_priority.weight".to_string())?;
                                    out.push_str(&format!(
                                        "h2_priority: {{\"depends_on\":{depends_on},\"exclusive\":{exclusive},\"weight\":{weight}}}\n"
                                    ));
                                }
                                if let Some(hdrs) = frame.get("headers").and_then(Value::as_array) {
                                    let mut names = Vec::with_capacity(hdrs.len());
                                    for item in hdrs {
                                        let line = item.as_str().ok_or_else(|| {
                                            "malformed h2_headers entry: expected string"
                                                .to_string()
                                        })?;
                                        let name = extract_safe_header_name(line)?;
                                        names.push(name);
                                    }
                                    out.push_str(&format!("h2_header_names: {names:?}\n"));
                                }
                            }
                        }
                    }
                }
            }
            SpikeDestination::BrowserLeaks => {
                push_safe_str(&mut out, "ja4", json.get("ja4"))?;
                push_safe_str(&mut out, "ja4_r", json.get("ja4_r"))?;
                push_safe_str(&mut out, "ja3n_hash", json.get("ja3n_hash"))?;
                push_safe_str(&mut out, "ja3n_text", json.get("ja3n_text"))?;
                push_safe_str(&mut out, "akamai_text", json.get("akamai_text"))?;
                push_safe_str(&mut out, "akamai_hash", json.get("akamai_hash"))?;
            }
            SpikeDestination::Loopback => {
                let ok = json
                    .get("ok")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| "loopback response `ok` must be a boolean".to_string())?;
                out.push_str(&format!("ok: {ok}\n"));
            }
        }
        Ok(out)
    }

    fn push_safe_str(out: &mut String, label: &str, val: Option<&Value>) -> Result<(), String> {
        let Some(v) = val else {
            return Err(format!("echo response missing `{label}` string"));
        };
        let s = v
            .as_str()
            .ok_or_else(|| format!("echo response `{label}` must be a string"))?;
        if s.len() > 1024 || s.chars().any(|c| c.is_control()) {
            return Err(format!("echo response `{label}` has invalid characters"));
        }
        out.push_str(&format!("{label}: {s}\n"));
        Ok(())
    }

    fn extract_safe_header_name(line: &str) -> Result<&str, String> {
        let name = if let Some(rest) = line.strip_prefix(':') {
            let colon = rest
                .find(':')
                .ok_or_else(|| "malformed pseudo-header entry".to_string())?;
            &line[..colon + 1]
        } else {
            let colon = line
                .find(':')
                .ok_or_else(|| "malformed header entry lacking ':'".to_string())?;
            &line[..colon]
        };
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':'))
        {
            return Err("malformed header name in echo response".to_string());
        }
        Ok(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_kind_defaults_to_rustls() {
        assert_eq!(
            HttpTransportKind::from_env_value(None).unwrap(),
            HttpTransportKind::Rustls
        );
        assert_eq!(
            HttpTransportKind::from_env_value(Some("")).unwrap(),
            HttpTransportKind::Rustls
        );
        assert_eq!(
            HttpTransportKind::from_env_value(Some("   ")).unwrap(),
            HttpTransportKind::Rustls
        );
        assert_eq!(HttpTransportKind::default(), HttpTransportKind::Rustls);
    }

    #[test]
    fn transport_kind_parses_case_insensitively() {
        assert_eq!(
            HttpTransportKind::from_env_value(Some("rustls")).unwrap(),
            HttpTransportKind::Rustls
        );
        assert_eq!(
            HttpTransportKind::from_env_value(Some("RUSTLS")).unwrap(),
            HttpTransportKind::Rustls
        );
        assert_eq!(
            HttpTransportKind::from_env_value(Some("chromium")).unwrap(),
            HttpTransportKind::Chromium
        );
        assert_eq!(
            HttpTransportKind::from_env_value(Some(" Chromium ")).unwrap(),
            HttpTransportKind::Chromium
        );
    }

    #[test]
    fn transport_kind_rejects_unknown_values_without_echoing_input() {
        let sentinel = "SENTINEL-BAD-TRANSPORT-VALUE";
        let err = HttpTransportKind::from_env_value(Some(sentinel)).unwrap_err();
        assert_eq!(err, HttpTransportError::InvalidKind);
        assert!(err.to_string().contains(HTTP_TRANSPORT_ENV));
        assert!(!err.to_string().contains("SENTINEL"));
        assert!(!err.to_string().contains("sentinel"));
    }

    #[test]
    fn cookie_seed_parses_redacts_and_rejects_malformed_inputs_without_echo() {
        let seed = CookieSeed::parse("Cookie: __dcfduid=abc123; __sdcfduid=def456;\n").unwrap();
        assert_eq!(seed.len(), 2);
        assert!(!seed.is_empty());
        let dbg = format!("{seed:?}");
        let disp = format!("{seed}");
        assert!(!dbg.contains("abc123") && !dbg.contains("__dcfduid"));
        assert_eq!(disp, "[REDACTED]");

        for bad in [
            "",
            "   ",
            "Cookie: ",
            "noequals-SENTINEL",
            "=noname",
            "name=",
            "bad name=SENTINEL",
            "__dcfduid=a\r\nX-Injected: SENTINEL",
            "__dcfduid=val\x00SENTINEL",
            "__dcfduid=val\tSENTINEL",
            // Multi-byte UTF-8 around byte boundary 7 (regression for B2 panic).
            "value=éSYNTH_ONLY",
            "é=SYNTH_ONLY",
            "a=éSYNTH_ONLY",
            "ab=éSYNTH_ONLY",
            "abc=éSYNTH_ONLY",
            "abcd=éSYNTH_ONLY",
            "abcde=éSYNTH_ONLY",
            "abcdef=éSYNTH_ONLY",
            "🍪=SYNTH_ONLY",
        ] {
            let err = CookieSeed::parse(bad).unwrap_err();
            assert_eq!(err, HttpTransportError::InvalidCookieSeed);
            let msg = err.to_string();
            let dbg = format!("{err:?}");
            assert!(!msg.contains("SENTINEL") && !msg.contains("SYNTH_ONLY"));
            assert!(!dbg.contains("SENTINEL") && !dbg.contains("SYNTH_ONLY"));
            assert!(!msg.contains('é') && !dbg.contains('é'));
        }

        // Size limit: 16 KiB exact ok (single pair), 16 KiB + 1 rejected.
        let exact_max = format!("k={}", "a".repeat(MAX_COOKIE_SEED_BYTES - 2));
        assert_eq!(exact_max.len(), MAX_COOKIE_SEED_BYTES);
        assert_eq!(CookieSeed::parse(&exact_max).unwrap().len(), 1);
        let over_max = format!("k={}", "a".repeat(MAX_COOKIE_SEED_BYTES - 1));
        assert_eq!(over_max.len(), MAX_COOKIE_SEED_BYTES + 1);
        assert_eq!(
            CookieSeed::parse(&over_max).unwrap_err(),
            HttpTransportError::InvalidCookieSeed
        );

        // Pair-count limit: 64 pairs ok, 65 pairs rejected.
        let pairs_64 = (0..MAX_COOKIE_SEED_PAIRS)
            .map(|i| format!("c{i}=v{i}"))
            .collect::<Vec<_>>()
            .join("; ");
        assert_eq!(
            CookieSeed::parse(&pairs_64).unwrap().len(),
            MAX_COOKIE_SEED_PAIRS
        );
        let pairs_65 = (0..=MAX_COOKIE_SEED_PAIRS)
            .map(|i| format!("c{i}=v{i}"))
            .collect::<Vec<_>>()
            .join("; ");
        assert_eq!(
            CookieSeed::parse(&pairs_65).unwrap_err(),
            HttpTransportError::InvalidCookieSeed
        );
    }

    #[test]
    fn accept_language_validates_and_rejects_control_chars_without_echo() {
        assert_eq!(
            AcceptLanguage::parse(" ja,en-US;q=0.9,en;q=0.8 ")
                .unwrap()
                .as_str(),
            "ja,en-US;q=0.9,en;q=0.8"
        );
        for bad in [
            "",
            "   ",
            "ja\r\nX-Evil: SENTINEL",
            "ja\x00SENTINEL",
            "ja\n",
            "\nja",
            "ja\r",
            "ja\ten-US",
            "\tja",
            "ja\t",
            "ja,éSENTINEL",
        ] {
            let err = AcceptLanguage::parse(bad).unwrap_err();
            assert_eq!(err, HttpTransportError::InvalidAcceptLanguage);
            assert!(!err.to_string().contains("SENTINEL"));
        }
    }

    #[test]
    fn installation_id_validates_and_redacts_without_echo() {
        let id = InstallationId::parse(" 1000000000000000001.SynThEtIc_01-23 ").unwrap();
        assert_eq!(id.as_str(), "1000000000000000001.SynThEtIc_01-23");
        assert_eq!(format!("{id}"), "[REDACTED]");
        assert_eq!(format!("{id:?}"), "InstallationId([REDACTED])");
        assert!(!format!("{id:?}").contains("1000000000000000001"));

        let too_long = format!("123456.{}", "a".repeat(260));
        for bad in [
            "",
            "   ",
            "123.SENTINEL space",
            "123.SENTINEL\r\nX-Evil: 1",
            "123.SENTINEL\n",
            "123.SENTINEL\t",
            "123.éSENTINEL",
            "123;SENTINEL=1",
            too_long.as_str(),
        ] {
            let err = InstallationId::parse(bad).unwrap_err();
            assert_eq!(err, HttpTransportError::InvalidInstallationId);
            assert!(!err.to_string().contains("SENTINEL"));
        }
    }

    #[test]
    fn closed_echo_allowlist_accepts_only_named_endpoints() {
        assert_eq!(
            SpikeTarget::parse("peet", false).unwrap().destination(),
            SpikeDestination::PeetWs
        );
        assert_eq!(
            SpikeTarget::parse("browserleaks", false)
                .unwrap()
                .destination(),
            SpikeDestination::BrowserLeaks
        );
        assert_eq!(
            SpikeTarget::parse(PEET_WS_ECHO_URL, false)
                .unwrap()
                .destination(),
            SpikeDestination::PeetWs
        );
        assert_eq!(
            SpikeTarget::parse(BROWSERLEAKS_ECHO_URL, false)
                .unwrap()
                .destination(),
            SpikeDestination::BrowserLeaks
        );

        for rejected in [
            "https://discord.com/api/v9/users/@me",
            "https://gateway.discord.gg/?v=9",
            "https://example.com/",
            "http://tls.peet.ws/api/all",
            "https://tls.peet.ws:444/api/all",
            "https://tls.peet.ws/api/all?x=1",
            "https://tls.peet.ws/api/all#frag",
            "https://tls.peet.ws/other",
            "https://tls.browserleaks.com/",
            "http://127.0.0.1:8080/test",
            "http://localhost:8080/test",
        ] {
            assert_eq!(
                SpikeTarget::parse(rejected, false).unwrap_err(),
                HttpTransportError::DestinationNotAllowed,
                "expected rejection for {rejected}"
            );
        }
    }

    #[test]
    fn userinfo_and_invalid_urls_are_rejected_without_echoing_input() {
        let secret = "secret-user:secret-pass";
        for with_userinfo in [
            format!("https://{secret}@tls.peet.ws/api/all"),
            format!("http://{secret}@127.0.0.1:8080/test"),
            "https://user@tls.browserleaks.com/json".to_string(),
        ] {
            let err = SpikeTarget::parse(&with_userinfo, true).unwrap_err();
            assert_eq!(err, HttpTransportError::UserinfoForbidden);
            assert!(!err.to_string().contains("secret"));
        }

        for bad in ["not a url", "tls.peet.ws/api/all", ""] {
            assert_eq!(
                SpikeTarget::parse(bad, true).unwrap_err(),
                HttpTransportError::InvalidUrl
            );
        }
    }

    #[test]
    fn loopback_gate_accepts_numeric_loopback_only_and_rejects_localhost() {
        for ok in [
            "http://127.0.0.1:8080/test",
            "https://127.0.0.1:8443/test",
            "http://[::1]:8080/test",
        ] {
            assert_eq!(
                SpikeTarget::parse(ok, true).unwrap().destination(),
                SpikeDestination::Loopback
            );
        }
        for rejected in [
            "http://localhost:8080/test",
            "https://localhost:8443/test",
            "ftp://127.0.0.1:21/test",
            "http://127.0.0.1.nip.io:8080/test",
            "http://192.168.1.1:8080/test",
            "https://discord.com/api/v9/users/@me",
        ] {
            assert_eq!(
                SpikeTarget::parse(rejected, true).unwrap_err(),
                HttpTransportError::DestinationNotAllowed,
                "expected loopback rejection for {rejected}"
            );
        }
    }

    #[cfg(feature = "chromium-transport")]
    mod chromium_tests {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        use std::time::Duration;

        use super::*;
        use crate::client_profile::{BrowserFingerprint, LaunchIds};
        use crate::transport::chromium_spike::{
            format_spike_summary, parse_cli_args, parse_cli_os_args, SpikeClient, SpikeHeaders,
        };
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        const EDGE_148_UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0";

        // Pre-encoded valid compressed frames for `{"ok":true,"codec":"<name>"}`.
        const GZIP_PAYLOAD: &[u8] = &[
            31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 171, 86, 202, 207, 86, 178, 42, 41, 42, 77, 213, 81,
            74, 206, 79, 73, 77, 86, 178, 82, 74, 175, 202, 44, 80, 170, 5, 0, 211, 6, 182, 187,
            26, 0, 0, 0,
        ];
        const DEFLATE_PAYLOAD: &[u8] = &[
            120, 156, 171, 86, 202, 207, 86, 178, 42, 41, 42, 77, 213, 81, 74, 206, 79, 73, 77, 86,
            178, 82, 74, 73, 77, 203, 73, 44, 73, 85, 170, 5, 0, 145, 111, 9, 210,
        ];
        const BROTLI_PAYLOAD: &[u8] = &[
            15, 12, 128, 123, 34, 111, 107, 34, 58, 116, 114, 117, 101, 44, 34, 99, 111, 100, 101,
            99, 34, 58, 34, 98, 114, 34, 125, 10, 3,
        ];
        const ZSTD_PAYLOAD: &[u8] = &[
            40, 181, 47, 253, 4, 88, 217, 0, 0, 123, 34, 111, 107, 34, 58, 116, 114, 117, 101, 44,
            34, 99, 111, 100, 101, 99, 34, 58, 34, 122, 115, 116, 100, 34, 125, 10, 46, 212, 237,
            168,
        ];

        /// 290-byte highly compressed gzip stream expanding to exact 262,144 bytes of `'a'`.
        fn gzip_290b_exact_262144() -> Vec<u8> {
            let mut v = vec![
                31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 237, 193, 49, 1, 0, 0, 0, 194, 160, 172, 235,
                95, 194, 219, 14, 64, 1,
            ];
            v.extend(std::iter::repeat_n(0u8, 253));
            v.extend_from_slice(&[188, 1, 196, 141, 141, 186, 0, 0, 4, 0]);
            assert_eq!(v.len(), 290);
            v
        }

        /// 290-byte highly compressed gzip stream expanding to 262,145 bytes of `'a'` (cap + 1).
        fn gzip_290b_over_262145() -> Vec<u8> {
            let mut v = vec![
                31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 237, 193, 49, 1, 0, 0, 0, 194, 160, 172, 235,
                95, 194, 223, 12, 64, 1,
            ];
            v.extend(std::iter::repeat_n(0u8, 253));
            v.extend_from_slice(&[156, 1, 103, 53, 4, 116, 1, 0, 4, 0]);
            assert_eq!(v.len(), 290);
            v
        }

        fn edge_fingerprint() -> BrowserFingerprint {
            BrowserFingerprint::new(
                EDGE_148_UA,
                693_686,
                "ja",
                "Asia/Tokyo",
                LaunchIds::generate(),
            )
            .expect("valid Edge 148 fingerprint")
        }

        async fn read_http1_headers(stream: &mut tokio::net::TcpStream) -> Vec<(String, String)> {
            let mut reader = BufReader::new(stream);
            let mut req_line = String::new();
            reader.read_line(&mut req_line).await.unwrap();
            let mut headers = Vec::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                let trimmed = line.trim_end_matches(['\r', '\n']);
                if trimmed.is_empty() {
                    break;
                }
                if let Some((name, val)) = trimmed.split_once(':') {
                    headers.push((name.to_string(), val.trim().to_string()));
                }
            }
            headers
        }

        #[test]
        fn default_spike_headers_omit_discord_metadata_and_referer() {
            let fp = edge_fingerprint();
            let headers =
                SpikeHeaders::from_fingerprint(&fp, Some("ja,en-US;q=0.9,en;q=0.8"), false, true);
            let names: Vec<&str> = headers.headers.iter().map(|(k, _)| *k).collect();
            for forbidden in [
                "x-super-properties",
                "x-discord-locale",
                "x-discord-timezone",
                "x-debug-options",
                "referer",
                "origin",
                "upgrade-insecure-requests",
            ] {
                assert!(
                    !names.contains(&forbidden),
                    "default headers must not include {forbidden}: {names:?}"
                );
            }
        }

        #[test]
        fn cli_errors_and_summary_never_echo_sentinels() {
            const SENTINEL: &str = "SECRET_SENTINEL_DO_NOT_LEAK";

            // 1. Unexpected second positional argument carrying userinfo sentinel.
            let err = parse_cli_args(
                [
                    "peet".to_string(),
                    format!("https://{SENTINEL}:pw@evil.invalid/path"),
                ],
                None,
            )
            .unwrap_err();
            assert!(!err.contains(SENTINEL), "extra positional leaked: {err}");

            // 2. Invalid transport selector sentinel (flag and env).
            let err = parse_cli_args(["--transport".to_string(), SENTINEL.to_string()], None)
                .unwrap_err();
            assert!(!err.contains(SENTINEL), "flag selector leaked: {err}");
            assert!(
                !err.to_ascii_lowercase()
                    .contains(&SENTINEL.to_ascii_lowercase()),
                "lowercased selector leaked: {err}"
            );

            let err = parse_cli_args(std::iter::empty(), Some(SENTINEL)).unwrap_err();
            assert!(!err.contains(SENTINEL), "env selector leaked: {err}");

            // 3. Nested object under `ok` in loopback JSON is rejected without leaking.
            let nested = serde_json::json!({ "ok": { "secret": SENTINEL } });
            let err = format_spike_summary(
                HttpTransportKind::Chromium,
                SpikeDestination::Loopback,
                false,
                &nested,
            )
            .unwrap_err();
            assert!(!err.contains(SENTINEL), "nested ok leaked: {err}");

            // 4. Malformed header line lacking `:` in peet.ws JSON is rejected without leaking.
            let bad_peet = serde_json::json!({
                "http_version": "h2",
                "tls": {
                    "ja4": "t13d1516h2_8daaf6152771_d8a2da3f94cd",
                    "ja4_r": "t13d1516h2_x",
                    "peetprint_hash": "abc"
                },
                "http2": {
                    "akamai_fingerprint": "1:65536",
                    "akamai_fingerprint_hash": "hash",
                    "sent_frames": [{
                        "frame_type": "HEADERS",
                        "headers": [format!("{SENTINEL}_NO_COLON")]
                    }]
                }
            });
            let err = format_spike_summary(
                HttpTransportKind::Chromium,
                SpikeDestination::PeetWs,
                false,
                &bad_peet,
            )
            .unwrap_err();
            assert!(!err.contains(SENTINEL), "malformed header leaked: {err}");
        }

        /// Subprocess helper invoked by `spike_and_production_transports_ignore_ambient_http_proxies_in_subprocess`
        /// with `HTTP_PROXY`/`HTTPS_PROXY` set on the child process only (zero env races).
        #[tokio::test]
        async fn subprocess_proxy_isolation_helper() {
            let Ok(url) = std::env::var("DISCORD_API_PROXY_TEST_URL") else {
                return;
            };
            // Validate strictly as numeric loopback BEFORE branching so an
            // inherited env URL can never escape loopback in either mode.
            let target = SpikeTarget::parse_loopback(&url).unwrap();
            let kind_str = std::env::var("DISCORD_API_PROXY_TEST_KIND").unwrap();
            let mode = std::env::var("DISCORD_API_PROXY_TEST_MODE").unwrap_or_default();
            let kind = HttpTransportKind::from_env_value(Some(&kind_str)).unwrap();
            if mode == "production" {
                let profile = ClientProfile::Browser(edge_fingerprint());
                let cfg = match kind {
                    HttpTransportKind::Rustls => HttpTransportConfig::Rustls,
                    HttpTransportKind::Chromium => {
                        HttpTransportConfig::Chromium(ChromiumTransportConfig {
                            accept_language: None,
                            installation_id: None,
                            cookie_seed: Some(CookieSeed::parse("__dcfduid=PROXY_TEST").unwrap()),
                        })
                    }
                };
                let parsed = target.url().clone();
                let origin = match parsed.port() {
                    Some(port) => format!(
                        "{}://{}:{port}/",
                        parsed.scheme(),
                        parsed.host_str().unwrap()
                    ),
                    None => format!("{}://{}/", parsed.scheme(), parsed.host_str().unwrap()),
                };
                let transport =
                    build_rest_transport(TokenKind::User, &profile, cfg, &origin).unwrap();
                let resp = transport
                    .send_get(TransportRequest {
                        url: parsed,
                        authorization: SensitiveAuthorization::new("SYNTH-TOKEN".to_string(), 0),
                    })
                    .await
                    .unwrap();
                assert_eq!(resp.status, 200);
                let text = resp.body.read_text().await.unwrap();
                assert!(text.contains("\"ok\":true"), "{text}");
            } else {
                let client = SpikeClient::build(kind, &edge_fingerprint(), None, false).unwrap();
                let json = client.get_json(&target).await.unwrap();
                assert_eq!(json["ok"], true);
            }
        }

        #[tokio::test]
        async fn spike_and_production_transports_ignore_ambient_http_proxies_in_subprocess() {
            let exe = std::env::current_exe().unwrap();
            for mode in ["spike", "production"] {
                for kind in ["rustls", "chromium"] {
                    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let proxy_addr = proxy_listener.local_addr().unwrap();
                    let proxy_hits = Arc::new(AtomicUsize::new(0));
                    let proxy_hits_c = Arc::clone(&proxy_hits);
                    let proxy_task = tokio::spawn(async move {
                        if let Ok((mut s, _)) = proxy_listener.accept().await {
                            proxy_hits_c.fetch_add(1, Ordering::SeqCst);
                            let _ = s
                                .write_all(
                                    b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"ok\":true}",
                                )
                                .await;
                        }
                    });

                    let origin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let origin_addr = origin_listener.local_addr().unwrap();
                    let origin_hits = Arc::new(AtomicUsize::new(0));
                    let origin_hits_c = Arc::clone(&origin_hits);
                    let origin_task = tokio::spawn(async move {
                        let (mut s, _) = origin_listener.accept().await.unwrap();
                        origin_hits_c.fetch_add(1, Ordering::SeqCst);
                        let _ = read_http1_headers(&mut s).await;
                        s.write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
                        )
                        .await
                        .unwrap();
                    });

                    let exe_clone = exe.clone();
                    let proxy_url = format!("http://{proxy_addr}");
                    let origin_url = format!("http://{origin_addr}/direct");
                    let kind_owned = kind.to_string();
                    let mode_owned = mode.to_string();
                    let (status, stderr) = tokio::task::spawn_blocking(move || {
                        use std::io::Read;
                        let mut child = std::process::Command::new(&exe_clone)
                            .args([
                                "--exact",
                                "transport::tests::chromium_tests::subprocess_proxy_isolation_helper",
                            ])
                            .env_remove("NO_PROXY")
                            .env_remove("no_proxy")
                            .env("DISCORD_API_PROXY_TEST_URL", &origin_url)
                            .env("DISCORD_API_PROXY_TEST_KIND", &kind_owned)
                            .env("DISCORD_API_PROXY_TEST_MODE", &mode_owned)
                            .env("HTTP_PROXY", &proxy_url)
                            .env("HTTPS_PROXY", &proxy_url)
                            .env("http_proxy", &proxy_url)
                            .env("https_proxy", &proxy_url)
                            .env("ALL_PROXY", &proxy_url)
                            .stdout(std::process::Stdio::null())
                            .stderr(std::process::Stdio::piped())
                            .spawn()
                            .unwrap();
                        let deadline = std::time::Instant::now() + Duration::from_secs(15);
                        let exit = loop {
                            if let Some(status) = child.try_wait().unwrap() {
                                break status;
                            }
                            if std::time::Instant::now() >= deadline {
                                let _ = child.kill();
                                let _ = child.wait();
                                panic!("proxy subprocess ({mode_owned}/{kind_owned}) timed out and was killed");
                            }
                            std::thread::sleep(Duration::from_millis(10));
                        };
                        let mut err_buf = String::new();
                        if let Some(mut se) = child.stderr.take() {
                            let _ = se.read_to_string(&mut err_buf);
                        }
                        (exit, err_buf)
                    })
                    .await
                    .unwrap();

                    assert!(
                        status.success(),
                        "subprocess ({mode}/{kind}) failed: {stderr}"
                    );
                    tokio::time::timeout(Duration::from_secs(5), origin_task)
                        .await
                        .expect("origin listener timed out")
                        .unwrap();
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    assert_eq!(
                        proxy_hits.load(Ordering::SeqCst),
                        0,
                        "{mode}/{kind} must not contact ambient HTTP_PROXY"
                    );
                    assert_eq!(
                        origin_hits.load(Ordering::SeqCst),
                        1,
                        "{mode}/{kind} must reach direct loopback origin"
                    );
                    proxy_task.abort();
                }
            }
        }

        #[cfg(unix)]
        #[test]
        fn cli_os_args_reject_non_utf8_without_panicking_or_echoing_bytes() {
            use std::ffi::OsString;
            use std::os::unix::ffi::OsStringExt;

            let bad_arg = OsString::from_vec(b"SENTINEL_\xff_NONUTF8".to_vec());
            let err = parse_cli_os_args([OsString::from("--transport"), bad_arg.clone()], None)
                .unwrap_err();
            assert!(!err.contains("SENTINEL"), "non-UTF-8 arg leaked: {err}");
            assert!(!err.contains("NONUTF8"), "non-UTF-8 arg leaked: {err}");

            let err = parse_cli_os_args(std::iter::empty(), Some(bad_arg)).unwrap_err();
            assert!(!err.contains("SENTINEL"), "non-UTF-8 env leaked: {err}");

            // If the example binary is built in target/debug/examples, also invoke it
            // directly with invalid UTF-8 argv bytes to verify end-to-end exit + stderr.
            if let Ok(exe) = std::env::current_exe() {
                if let Some(example) = exe
                    .parent()
                    .and_then(|p| p.parent())
                    .map(|p| p.join("examples").join("chromium_transport_spike"))
                    .filter(|p| p.is_file())
                {
                    let bad_argv = OsString::from_vec(b"SENTINEL_\xff_ARGV".to_vec());
                    let out = std::process::Command::new(example)
                        .arg(OsString::from("--transport"))
                        .arg(bad_argv)
                        .output()
                        .unwrap();
                    assert!(
                        !out.status.success(),
                        "example must exit non-zero on non-UTF-8 arg"
                    );
                    assert!(
                        !out.stdout.windows(8).any(|w| w == b"SENTINEL")
                            && !out.stderr.windows(8).any(|w| w == b"SENTINEL")
                            && !out.stderr.contains(&0xff),
                        "example leaked non-UTF-8 sentinel: stderr={:?}",
                        out.stderr
                    );
                }
            }
        }

        #[tokio::test]
        async fn neither_transport_follows_redirects_across_listeners_or_schemes() {
            for kind in [HttpTransportKind::Rustls, HttpTransportKind::Chromium] {
                let target_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr_b = target_b.local_addr().unwrap();
                let hits_b = Arc::new(AtomicUsize::new(0));
                let hits_b_clone = Arc::clone(&hits_b);
                let server_b = tokio::spawn(async move {
                    if let Ok((mut stream, _)) = target_b.accept().await {
                        hits_b_clone.fetch_add(1, Ordering::SeqCst);
                        let _ = stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                            .await;
                    }
                });

                let target_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr_a = target_a.local_addr().unwrap();
                let server_a = tokio::spawn(async move {
                    for location in [
                        format!("http://{addr_b}/redirected"),
                        format!("https://{addr_b}/redirected-https"),
                    ] {
                        let (mut stream, _) = target_a.accept().await.unwrap();
                        let _ = read_http1_headers(&mut stream).await;
                        let resp = format!(
                            "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        stream.write_all(resp.as_bytes()).await.unwrap();
                    }
                });

                let client = SpikeClient::build(kind, &edge_fingerprint(), None, false).unwrap();
                let target = SpikeTarget::parse_loopback(&format!("http://{addr_a}/a")).unwrap();
                let body1 = client.get_text(&target).await.unwrap();
                assert!(body1.is_empty());
                let body2 = client.get_text(&target).await.unwrap();
                assert!(body2.is_empty());

                server_a.await.unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert_eq!(
                    hits_b.load(Ordering::SeqCst),
                    0,
                    "{kind} must never follow redirects to listener B"
                );
                server_b.abort();
            }
        }

        #[tokio::test]
        async fn default_mode_sends_no_discord_headers_or_referer_on_either_transport() {
            for kind in [HttpTransportKind::Rustls, HttpTransportKind::Chromium] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let server = tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let headers = read_http1_headers(&mut stream).await;
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}")
                        .await
                        .unwrap();
                    headers
                });

                let client = SpikeClient::build(
                    kind,
                    &edge_fingerprint(),
                    Some("ja,en-US;q=0.9,en;q=0.8"),
                    false,
                )
                .unwrap();
                let target =
                    SpikeTarget::parse_loopback(&format!("http://{addr}/default")).unwrap();
                let json = client.get_json(&target).await.unwrap();
                assert_eq!(json["ok"], true);

                let seen = server.await.unwrap();
                let names: Vec<String> = seen.iter().map(|(k, _)| k.to_ascii_lowercase()).collect();
                for forbidden in [
                    "x-super-properties",
                    "x-discord-locale",
                    "x-discord-timezone",
                    "x-debug-options",
                    "referer",
                    "origin",
                ] {
                    assert!(
                        !names.iter().any(|n| n == forbidden),
                        "{kind} default mode leaked {forbidden}: {seen:?}"
                    );
                }
                assert!(
                    !seen.iter().any(|(_, v)| v.contains("discord.com")),
                    "{kind} default mode leaked discord.com in header values: {seen:?}"
                );
            }
        }

        #[tokio::test]
        async fn chromium_spike_http1_preserves_pinned_wire_order_across_two_requests() {
            // Independently pinned expected sequence (NOT derived from CHROMIUM_FETCH_HEADER_ORDER).
            const EXPECTED_H1_REQ1: &[&str] = &[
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
                "priority",
                "host",
            ];
            const EXPECTED_H1_REQ2: &[&str] = &[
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

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                let mut seen = Vec::new();
                for idx in 0..2 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let headers = read_http1_headers(&mut stream).await;
                    seen.push(headers);
                    let body = format!(r#"{{"ok":true,"n":{idx}}}"#);
                    let cookies = if idx == 0 {
                        "Set-Cookie: __dcfduid=val1; Path=/; HttpOnly\r\nSet-Cookie: __sdcfduid=val2; Path=/; HttpOnly\r\n"
                    } else {
                        ""
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{cookies}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    stream.write_all(resp.as_bytes()).await.unwrap();
                }
                seen
            });

            let client = SpikeClient::build(
                HttpTransportKind::Chromium,
                &edge_fingerprint(),
                Some("ja,en-US;q=0.9,en;q=0.8"),
                true,
            )
            .unwrap();
            let target = SpikeTarget::parse_loopback(&format!("http://{addr}/order")).unwrap();

            let r1 = client
                .get_text_with_optional_auth(&target, Some("synthetic-token-1"))
                .await
                .unwrap();
            assert!(r1.contains("\"n\":0"));
            let r2 = client
                .get_text_with_optional_auth(&target, Some("synthetic-token-1"))
                .await
                .unwrap();
            assert!(r2.contains("\"n\":1"));

            let seen = server.await.unwrap();
            assert_eq!(seen.len(), 2);

            let lower_names = |hdrs: &[(String, String)]| -> Vec<String> {
                hdrs.iter().map(|(k, _)| k.to_ascii_lowercase()).collect()
            };
            assert_eq!(lower_names(&seen[0]), EXPECTED_H1_REQ1);
            assert_eq!(lower_names(&seen[1]), EXPECTED_H1_REQ2);

            // Verify Host value explicitly and both merged cookies on req 2.
            let host_val = seen[1]
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("host"))
                .map(|(_, v)| v.as_str());
            assert_eq!(host_val, Some(addr.to_string().as_str()));

            let cookie_val = seen[1]
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                .map(|(_, v)| v.as_str())
                .unwrap();
            assert!(cookie_val.contains("__dcfduid=val1"));
            assert!(cookie_val.contains("__sdcfduid=val2"));
        }

        #[tokio::test]
        async fn chromium_spike_decodes_gzip_deflate_brotli_and_zstd_responses() {
            let cases: &[(&str, &[u8], &str)] = &[
                ("gzip", GZIP_PAYLOAD, "gzip"),
                ("deflate", DEFLATE_PAYLOAD, "deflate"),
                ("br", BROTLI_PAYLOAD, "br"),
                ("zstd", ZSTD_PAYLOAD, "zstd"),
            ];
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                for &(encoding, body, _) in cases {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let _ = read_http1_headers(&mut stream).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Encoding: {encoding}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(head.as_bytes()).await.unwrap();
                    stream.write_all(body).await.unwrap();
                }
            });

            let client = SpikeClient::build(
                HttpTransportKind::Chromium,
                &edge_fingerprint(),
                None,
                false,
            )
            .unwrap();
            for &(_, _, expected_codec) in cases {
                let target =
                    SpikeTarget::parse_loopback(&format!("http://{addr}/{expected_codec}"))
                        .unwrap();
                let json = client.get_json(&target).await.unwrap();
                assert_eq!(json["ok"], true);
                assert_eq!(json["codec"], expected_codec);
            }
            server.await.unwrap();
        }

        #[tokio::test]
        async fn spike_enforces_exact_decoded_byte_boundary_on_highly_compressed_gzip() {
            let exact = gzip_290b_exact_262144();
            let over = gzip_290b_over_262145();
            assert!(exact.len() < 1024 && over.len() < 1024);

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                for body in [exact, over] {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let _ = read_http1_headers(&mut stream).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                }
            });

            let client = SpikeClient::build(
                HttpTransportKind::Chromium,
                &edge_fingerprint(),
                None,
                false,
            )
            .unwrap();
            let exact_target =
                SpikeTarget::parse_loopback(&format!("http://{addr}/exact")).unwrap();
            let body = client.get_text(&exact_target).await.unwrap();
            assert_eq!(body.len(), MAX_SPIKE_RESPONSE_BYTES);

            let over_target = SpikeTarget::parse_loopback(&format!("http://{addr}/over")).unwrap();
            let err = client.get_text(&over_target).await.unwrap_err();
            assert_eq!(
                err,
                HttpTransportError::ResponseTooLarge(MAX_SPIKE_RESPONSE_BYTES)
            );
            let _ = server.await;
        }

        #[tokio::test]
        async fn chromium_spike_http2_preserves_pinned_wire_order_and_distinct_cookie_values() {
            // Independently pinned expected H2 sequence (NOT derived from CHROMIUM_FETCH_HEADER_ORDER).
            const EXPECTED_H2_REQ1: &[&str] = &[
                ":method",
                ":authority",
                ":scheme",
                ":path",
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
                "priority",
            ];
            const EXPECTED_H2_REQ2: &[&str] = &[
                ":method",
                ":authority",
                ":scheme",
                ":path",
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
                "cookie",
                "priority",
            ];

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut preface = [0u8; 24];
                stream.read_exact(&mut preface).await.unwrap();
                assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

                write_h2_frame(&mut stream, 0x04, 0x00, 0, &[]).await;

                let mut decoder = MiniHpackDecoder::default();
                let mut requests_headers: Vec<Vec<(String, String)>> = Vec::new();
                let mut seen_priority: Option<(u32, bool, u16)> = None;

                while requests_headers.len() < 2 {
                    let (frame_type, flags, stream_id, payload) = read_h2_frame(&mut stream).await;
                    match frame_type {
                        0x04 if flags & 0x01 == 0 => {
                            write_h2_frame(&mut stream, 0x04, 0x01, 0, &[]).await;
                        }
                        0x01 => {
                            let mut pos = 0;
                            let pad_len = if flags & 0x08 != 0 {
                                pos += 1;
                                payload[0] as usize
                            } else {
                                0
                            };
                            if flags & 0x20 != 0 {
                                let raw_dep = u32::from_be_bytes([
                                    payload[pos],
                                    payload[pos + 1],
                                    payload[pos + 2],
                                    payload[pos + 3],
                                ]);
                                let exclusive = (raw_dep & 0x8000_0000) != 0;
                                let dep = raw_dep & 0x7fff_ffff;
                                let weight = u16::from(payload[pos + 4]) + 1;
                                seen_priority = Some((dep, exclusive, weight));
                                pos += 5;
                            }
                            let end = payload.len() - pad_len;
                            let mut header_block = payload[pos..end].to_vec();
                            let mut end_headers = flags & 0x04 != 0;
                            while !end_headers {
                                let (ft, fl, _, pl) = read_h2_frame(&mut stream).await;
                                assert_eq!(ft, 0x09, "expected CONTINUATION");
                                header_block.extend_from_slice(&pl);
                                end_headers = fl & 0x04 != 0;
                            }

                            let decoded = decoder.decode(&header_block);
                            let idx = requests_headers.len();
                            requests_headers.push(decoded);

                            let mut resp_hpack = vec![0x88]; // :status: 200
                            if idx == 0 {
                                for cookie in [
                                    "__dcfduid=h2val1; Path=/; HttpOnly",
                                    "__sdcfduid=h2val2; Path=/; HttpOnly",
                                ] {
                                    resp_hpack.push(0x0f);
                                    resp_hpack.push(55 - 15);
                                    resp_hpack.push(cookie.len() as u8);
                                    resp_hpack.extend_from_slice(cookie.as_bytes());
                                }
                            }
                            write_h2_frame(&mut stream, 0x01, 0x04, stream_id, &resp_hpack).await;
                            let body = format!(r#"{{"ok":true,"n":{idx}}}"#);
                            write_h2_frame(&mut stream, 0x00, 0x01, stream_id, body.as_bytes())
                                .await;
                        }
                        _ => {}
                    }
                }
                (requests_headers, seen_priority)
            });

            let client = SpikeClient::build_chromium_http2_only(
                &edge_fingerprint(),
                Some("ja,en-US;q=0.9,en;q=0.8"),
                true,
            )
            .unwrap();
            let target = SpikeTarget::parse_loopback(&format!("http://{addr}/h2order")).unwrap();

            let r1 = client
                .get_text_with_optional_auth(&target, Some("synthetic-h2-token"))
                .await
                .unwrap();
            assert!(r1.contains("\"n\":0"));
            let r2 = client
                .get_text_with_optional_auth(&target, Some("synthetic-h2-token"))
                .await
                .unwrap();
            assert!(r2.contains("\"n\":1"));

            let (seen, priority) = server.await.unwrap();
            assert_eq!(priority, Some((0, true, 256)));
            assert_eq!(seen.len(), 2);

            let req1_names: Vec<&str> = seen[0].iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(req1_names, EXPECTED_H2_REQ1);

            let req2_names: Vec<&str> = seen[1].iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(req2_names, EXPECTED_H2_REQ2);

            // Verify both distinct H2 cookie values (not only repeated names).
            let mut cookie_vals: Vec<&str> = seen[1]
                .iter()
                .filter(|(k, _)| k == "cookie")
                .map(|(_, v)| v.as_str())
                .collect();
            cookie_vals.sort_unstable();
            assert_eq!(cookie_vals, vec!["__dcfduid=h2val1", "__sdcfduid=h2val2"]);
        }

        #[test]
        fn generation_cookie_hub_marks_sensitive_and_isolates_generations_and_terminal_purge() {
            use crate::transport::chromium_rest::ChromiumCookieHub;
            use wreq::cookie::{CookieStore, Cookies};

            let seed = CookieSeed::parse("__dcfduid=s1; __sdcfduid=s2").unwrap();
            let hub = Arc::new(ChromiumCookieHub::new(Some(seed), "http://127.0.0.1:8080/"));
            let uri: wreq::Uri = "http://127.0.0.1:8080/api/v9/users/@me".parse().unwrap();

            let gen0 = hub.active_store_for_test();
            assert_eq!(gen0.generation(), 0);

            // Both H1 Compressed and H2 Uncompressed values must have is_sensitive() == true.
            match gen0.cookies(&uri, wreq::Version::HTTP_11) {
                Cookies::Compressed(val) => assert!(val.is_sensitive()),
                other => panic!("expected compressed H1 cookies, got {other:?}"),
            }
            match gen0.cookies(&uri, wreq::Version::HTTP_2) {
                Cookies::Uncompressed(vals) => {
                    assert_eq!(vals.len(), 2);
                    assert!(vals.iter().all(|v| v.is_sensitive()));
                }
                other => panic!("expected uncompressed H2 cookies, got {other:?}"),
            }

            // Rotate gen 0 -> gen 1: gen0 is invalidated immediately, gen1 starts empty.
            hub.rotate_generation(1);
            let gen1 = hub.active_store_for_test();
            assert_eq!(gen1.generation(), 1);
            assert!(matches!(
                gen0.cookies(&uri, wreq::Version::HTTP_11),
                Cookies::Empty
            ));
            assert!(matches!(
                gen1.cookies(&uri, wreq::Version::HTTP_11),
                Cookies::Empty
            ));

            // Late Set-Cookie on gen0 is dropped and never affects gen1, while gen1
            // accepts legitimate writes and Max-Age=0 deletions immediately.
            let stale = wreq::header::HeaderValue::from_static("__dcfduid=stale; Path=/");
            gen0.set_cookies(&mut std::iter::once(&stale), &uri);
            assert!(matches!(
                gen0.cookies(&uri, wreq::Version::HTTP_11),
                Cookies::Empty
            ));
            assert!(matches!(
                gen1.cookies(&uri, wreq::Version::HTTP_11),
                Cookies::Empty
            ));

            let fresh = wreq::header::HeaderValue::from_static("__dcfduid=fresh; Path=/");
            gen1.set_cookies(&mut std::iter::once(&fresh), &uri);
            match gen1.cookies(&uri, wreq::Version::HTTP_11) {
                Cookies::Compressed(val) => {
                    assert!(val.is_sensitive());
                    assert_eq!(val.to_str().unwrap(), "__dcfduid=fresh");
                }
                other => panic!("expected gen1 fresh cookie, got {other:?}"),
            }
            // Stale write to gen0 still cannot overwrite or pollute gen1.
            gen0.set_cookies(&mut std::iter::once(&stale), &uri);
            match gen1.cookies(&uri, wreq::Version::HTTP_11) {
                Cookies::Compressed(val) => assert_eq!(val.to_str().unwrap(), "__dcfduid=fresh"),
                other => panic!("expected gen1 untouched, got {other:?}"),
            }

            // Terminal purge permanently clears and fences all future writes.
            hub.purge_terminal();
            assert!(matches!(
                gen1.cookies(&uri, wreq::Version::HTTP_11),
                Cookies::Empty
            ));
            let post_reject = wreq::header::HeaderValue::from_static("__dcfduid=late; Path=/");
            gen1.set_cookies(&mut std::iter::once(&post_reject), &uri);
            assert!(matches!(
                gen1.cookies(&uri, wreq::Version::HTTP_11),
                Cookies::Empty
            ));
        }

        #[tokio::test]
        async fn transport_body_enforces_exact_success_limit_and_strict_utf8_on_both_backends() {
            const CAP: usize = 64;
            for kind in [HttpTransportKind::Rustls, HttpTransportKind::Chromium] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let server = tokio::spawn(async move {
                    // 1: exact CAP bytes valid UTF-8 -> Ok
                    let (mut s1, _) = listener.accept().await.unwrap();
                    let _ = read_http1_headers(&mut s1).await;
                    let exact = "a".repeat(CAP);
                    let resp1 = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {CAP}\r\nConnection: close\r\n\r\n{exact}"
                    );
                    s1.write_all(resp1.as_bytes()).await.unwrap();

                    // 2: CAP + 1 bytes -> Err(InvalidResponse)
                    let (mut s2, _) = listener.accept().await.unwrap();
                    let _ = read_http1_headers(&mut s2).await;
                    let over = "b".repeat(CAP + 1);
                    let resp2 = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{over}",
                        CAP + 1
                    );
                    let _ = s2.write_all(resp2.as_bytes()).await;

                    // 3: invalid UTF-8 bytes -> Err(InvalidResponse)
                    let (mut s3, _) = listener.accept().await.unwrap();
                    let _ = read_http1_headers(&mut s3).await;
                    s3.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\n\xff\xfe\xfd\xfc",
                    )
                    .await
                    .unwrap();
                });

                let profile = ClientProfile::Browser(edge_fingerprint());
                let cfg = match kind {
                    HttpTransportKind::Rustls => HttpTransportConfig::Rustls,
                    HttpTransportKind::Chromium => {
                        HttpTransportConfig::Chromium(ChromiumTransportConfig::default())
                    }
                };
                let origin = format!("http://{addr}/");
                let transport =
                    build_rest_transport(TokenKind::User, &profile, cfg, &origin).unwrap();
                let url = reqwest::Url::parse(&format!("http://{addr}/t")).unwrap();

                let r1 = transport
                    .send_get(TransportRequest {
                        url: url.clone(),
                        authorization: SensitiveAuthorization::new("SYNTH".to_string(), 0),
                    })
                    .await
                    .unwrap();
                assert_eq!(r1.body.read_text_bounded(CAP).await.unwrap().len(), CAP);

                let r2 = transport
                    .send_get(TransportRequest {
                        url: url.clone(),
                        authorization: SensitiveAuthorization::new("SYNTH".to_string(), 0),
                    })
                    .await
                    .unwrap();
                assert!(matches!(
                    r2.body.read_text_bounded(CAP).await,
                    Err(DiscordError::InvalidResponse(_))
                ));

                let r3 = transport
                    .send_get(TransportRequest {
                        url,
                        authorization: SensitiveAuthorization::new("SYNTH".to_string(), 0),
                    })
                    .await
                    .unwrap();
                assert!(matches!(
                    r3.body.read_text_bounded(CAP).await,
                    Err(DiscordError::InvalidResponse(_))
                ));

                server.await.unwrap();
            }
        }

        async fn read_h2_frame(stream: &mut tokio::net::TcpStream) -> (u8, u8, u32, Vec<u8>) {
            let mut header = [0u8; 9];
            stream.read_exact(&mut header).await.unwrap();
            let len =
                ((header[0] as usize) << 16) | ((header[1] as usize) << 8) | (header[2] as usize);
            let frame_type = header[3];
            let flags = header[4];
            let stream_id =
                u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
            let mut payload = vec![0u8; len];
            stream.read_exact(&mut payload).await.unwrap();
            (frame_type, flags, stream_id, payload)
        }

        async fn write_h2_frame(
            stream: &mut tokio::net::TcpStream,
            frame_type: u8,
            flags: u8,
            stream_id: u32,
            payload: &[u8],
        ) {
            let len = payload.len();
            let mut frame = Vec::with_capacity(9 + len);
            frame.push(((len >> 16) & 0xff) as u8);
            frame.push(((len >> 8) & 0xff) as u8);
            frame.push((len & 0xff) as u8);
            frame.push(frame_type);
            frame.push(flags);
            frame.extend_from_slice(&(stream_id & 0x7fff_ffff).to_be_bytes());
            frame.extend_from_slice(payload);
            stream.write_all(&frame).await.unwrap();
        }

        #[derive(Default)]
        struct MiniHpackDecoder {
            dynamic: Vec<(String, String)>,
        }

        impl MiniHpackDecoder {
            fn lookup(&self, idx: usize) -> (String, String) {
                if idx <= HPACK_STATIC.len() {
                    let (k, v) = HPACK_STATIC[idx - 1];
                    (k.to_string(), v.to_string())
                } else {
                    self.dynamic[idx - HPACK_STATIC.len() - 1].clone()
                }
            }

            fn decode(&mut self, block: &[u8]) -> Vec<(String, String)> {
                let mut out = Vec::new();
                let mut pos = 0;
                while pos < block.len() {
                    let b = block[pos];
                    if b & 0x80 != 0 {
                        let idx = decode_int(block, &mut pos, 7);
                        out.push(self.lookup(idx));
                    } else if b & 0xc0 == 0x40 {
                        let idx = decode_int(block, &mut pos, 6);
                        let name = if idx == 0 {
                            decode_str(block, &mut pos)
                        } else {
                            self.lookup(idx).0
                        };
                        let val = decode_str(block, &mut pos);
                        self.dynamic.insert(0, (name.clone(), val.clone()));
                        out.push((name, val));
                    } else if b & 0xe0 == 0x20 {
                        let _max_size = decode_int(block, &mut pos, 5);
                    } else {
                        let idx = decode_int(block, &mut pos, 4);
                        let name = if idx == 0 {
                            decode_str(block, &mut pos)
                        } else {
                            self.lookup(idx).0
                        };
                        let val = decode_str(block, &mut pos);
                        out.push((name, val));
                    }
                }
                out
            }
        }

        fn decode_int(buf: &[u8], pos: &mut usize, prefix_bits: u8) -> usize {
            let mask = (1u8 << prefix_bits) - 1;
            let mut val = (buf[*pos] & mask) as usize;
            *pos += 1;
            if val < mask as usize {
                return val;
            }
            let mut shift = 0usize;
            loop {
                let b = buf[*pos];
                *pos += 1;
                val += ((b & 0x7f) as usize) << shift;
                if b & 0x80 == 0 {
                    return val;
                }
                shift += 7;
            }
        }

        fn decode_str(buf: &[u8], pos: &mut usize) -> String {
            let huffman = buf[*pos] & 0x80 != 0;
            let len = decode_int(buf, pos, 7);
            let slice = &buf[*pos..*pos + len];
            *pos += len;
            if !huffman {
                return String::from_utf8(slice.to_vec()).unwrap();
            }
            decode_huffman_ascii(slice)
        }

        fn decode_huffman_ascii(bytes: &[u8]) -> String {
            let mut out = Vec::new();
            let mut acc: u64 = 0;
            let mut bits: u8 = 0;
            for &byte in bytes {
                acc = (acc << 8) | u64::from(byte);
                bits += 8;
                loop {
                    let mut matched = None;
                    for &(ch, len, code) in HPACK_HUFFMAN_ASCII {
                        if bits >= len {
                            let shift = bits - len;
                            let top = (acc >> shift) & ((1u64 << len) - 1);
                            if top == code {
                                matched = Some((ch, len));
                                break;
                            }
                        }
                    }
                    if let Some((ch, len)) = matched {
                        out.push(ch);
                        bits -= len;
                        acc &= if bits == 0 { 0 } else { (1u64 << bits) - 1 };
                    } else {
                        break;
                    }
                }
            }
            String::from_utf8(out).unwrap()
        }

        const HPACK_STATIC: &[(&str, &str)] = &[
            (":authority", ""),
            (":method", "GET"),
            (":method", "POST"),
            (":path", "/"),
            (":path", "/index.html"),
            (":scheme", "http"),
            (":scheme", "https"),
            (":status", "200"),
            (":status", "204"),
            (":status", "206"),
            (":status", "304"),
            (":status", "400"),
            (":status", "404"),
            (":status", "500"),
            ("accept-charset", ""),
            ("accept-encoding", "gzip, deflate"),
            ("accept-language", ""),
            ("accept-ranges", ""),
            ("accept", ""),
            ("access-control-allow-origin", ""),
            ("age", ""),
            ("allow", ""),
            ("authorization", ""),
            ("cache-control", ""),
            ("content-disposition", ""),
            ("content-encoding", ""),
            ("content-language", ""),
            ("content-length", ""),
            ("content-location", ""),
            ("content-range", ""),
            ("content-type", ""),
            ("cookie", ""),
            ("date", ""),
            ("etag", ""),
            ("expect", ""),
            ("expires", ""),
            ("from", ""),
            ("host", ""),
            ("if-match", ""),
            ("if-modified-since", ""),
            ("if-none-match", ""),
            ("if-range", ""),
            ("if-unmodified-since", ""),
            ("last-modified", ""),
            ("link", ""),
            ("location", ""),
            ("max-forwards", ""),
            ("proxy-authenticate", ""),
            ("proxy-authorization", ""),
            ("range", ""),
            ("referer", ""),
            ("refresh", ""),
            ("retry-after", ""),
            ("server", ""),
            ("set-cookie", ""),
            ("strict-transport-security", ""),
            ("transfer-encoding", ""),
            ("user-agent", ""),
            ("vary", ""),
            ("via", ""),
            ("www-authenticate", ""),
        ];

        const HPACK_HUFFMAN_ASCII: &[(u8, u8, u64)] = &[
            (32, 6, 0x14),
            (33, 10, 0x3f8),
            (34, 10, 0x3f9),
            (35, 12, 0xffa),
            (36, 13, 0x1ff9),
            (37, 6, 0x15),
            (38, 8, 0xf8),
            (39, 11, 0x7fa),
            (40, 10, 0x3fa),
            (41, 10, 0x3fb),
            (42, 8, 0xf9),
            (43, 11, 0x7fb),
            (44, 8, 0xfa),
            (45, 6, 0x16),
            (46, 6, 0x17),
            (47, 6, 0x18),
            (48, 5, 0x0),
            (49, 5, 0x1),
            (50, 5, 0x2),
            (51, 6, 0x19),
            (52, 6, 0x1a),
            (53, 6, 0x1b),
            (54, 6, 0x1c),
            (55, 6, 0x1d),
            (56, 6, 0x1e),
            (57, 6, 0x1f),
            (58, 7, 0x5c),
            (59, 8, 0xfb),
            (60, 15, 0x7ffc),
            (61, 6, 0x20),
            (62, 12, 0xffb),
            (63, 10, 0x3fc),
            (64, 13, 0x1ffa),
            (65, 6, 0x21),
            (66, 7, 0x5d),
            (67, 7, 0x5e),
            (68, 7, 0x5f),
            (69, 7, 0x60),
            (70, 7, 0x61),
            (71, 7, 0x62),
            (72, 7, 0x63),
            (73, 7, 0x64),
            (74, 7, 0x65),
            (75, 7, 0x66),
            (76, 7, 0x67),
            (77, 7, 0x68),
            (78, 7, 0x69),
            (79, 7, 0x6a),
            (80, 7, 0x6b),
            (81, 7, 0x6c),
            (82, 7, 0x6d),
            (83, 7, 0x6e),
            (84, 7, 0x6f),
            (85, 7, 0x70),
            (86, 7, 0x71),
            (87, 7, 0x72),
            (88, 8, 0xfc),
            (89, 7, 0x73),
            (90, 8, 0xfd),
            (91, 13, 0x1ffb),
            (92, 19, 0x7fff0),
            (93, 13, 0x1ffc),
            (94, 14, 0x3ffc),
            (95, 6, 0x22),
            (96, 15, 0x7ffd),
            (97, 5, 0x3),
            (98, 6, 0x23),
            (99, 5, 0x4),
            (100, 6, 0x24),
            (101, 5, 0x5),
            (102, 6, 0x25),
            (103, 6, 0x26),
            (104, 6, 0x27),
            (105, 5, 0x6),
            (106, 7, 0x74),
            (107, 7, 0x75),
            (108, 6, 0x28),
            (109, 6, 0x29),
            (110, 6, 0x2a),
            (111, 5, 0x7),
            (112, 6, 0x2b),
            (113, 7, 0x76),
            (114, 6, 0x2c),
            (115, 5, 0x8),
            (116, 5, 0x9),
            (117, 6, 0x2d),
            (118, 7, 0x77),
            (119, 7, 0x78),
            (120, 7, 0x79),
            (121, 7, 0x7a),
            (122, 7, 0x7b),
            (123, 15, 0x7ffe),
            (124, 11, 0x7fc),
            (125, 14, 0x3ffd),
            (126, 13, 0x1ffd),
        ];
    }
}
