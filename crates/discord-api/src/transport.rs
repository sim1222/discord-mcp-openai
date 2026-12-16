//! HTTP transport selection and Phase 1 Chromium-emulation spike.
//!
//! Phase 1 keeps `DiscordClient` on `rustls` by default. `chromium_spike` is
//! compiled only when the `chromium-transport` feature is enabled, accepts only
//! a closed set of public echo endpoints (plus explicitly gated loopback test
//! endpoints), disables redirects on both stacks, and bounds response reads.

use std::fmt;

/// Environment variable selecting the REST HTTP transport once wired in phase 2.
pub const HTTP_TRANSPORT_ENV: &str = "DISCORD_HTTP_TRANSPORT";

/// Approved public echo endpoint: TrackMe / peet.ws.
pub const PEET_WS_ECHO_URL: &str = "https://tls.peet.ws/api/all";

/// Approved public echo endpoint: BrowserLeaks TLS JSON API.
pub const BROWSERLEAKS_ECHO_URL: &str = "https://tls.browserleaks.com/json";

/// Maximum decoded bytes read from a single spike response.
pub const MAX_SPIKE_RESPONSE_BYTES: usize = 256 * 1024;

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
    pub fn from_env_value(raw: Option<&str>) -> Result<Self, HttpTransportError> {
        let normalized = raw.map(str::trim).filter(|s| !s.is_empty());
        match normalized.map(str::to_ascii_lowercase).as_deref() {
            None | Some("rustls") => Ok(Self::Rustls),
            Some("chromium") => Ok(Self::Chromium),
            Some(other) => Err(HttpTransportError::InvalidKind(other.to_string())),
        }
    }
}

impl fmt::Display for HttpTransportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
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
/// re-parsing raw input.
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
        if parsed.scheme() != "https"
            || parsed.port().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(HttpTransportError::DestinationNotAllowed);
        }
        let host = parsed
            .host_is_allowed_echo_domain()
            .ok_or(HttpTransportError::DestinationNotAllowed)?;
        match (host.as_str(), parsed.path()) {
            ("tls.peet.ws", "/api/all") => Ok(Self {
                destination: SpikeDestination::PeetWs,
                url: parsed,
            }),
            ("tls.browserleaks.com", "/json") => Ok(Self {
                destination: SpikeDestination::BrowserLeaks,
                url: parsed,
            }),
            _ => Err(HttpTransportError::DestinationNotAllowed),
        }
    }

    /// Parse and validate a literal loopback test endpoint (`127.0.0.1`, `[::1]`,
    /// or `localhost` on `http` or `https`, with no userinfo).
    pub fn parse_loopback(raw: &str) -> Result<Self, HttpTransportError> {
        let parsed = parse_without_userinfo(raw)?;
        if !matches!(parsed.scheme(), "http" | "https") || !parsed.host_is_literal_loopback() {
            return Err(HttpTransportError::DestinationNotAllowed);
        }
        Ok(Self {
            destination: SpikeDestination::Loopback,
            url: parsed,
        })
    }

    /// Parse a target against the closed echo allowlist, optionally also
    /// permitting literal loopback endpoints for local testing.
    pub fn parse(raw: &str, allow_loopback: bool) -> Result<Self, HttpTransportError> {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "peet" => return Ok(Self::peet_ws()),
            "browserleaks" => return Ok(Self::browser_leaks()),
            _ => {}
        }
        match Self::parse_echo(trimmed) {
            Ok(target) => Ok(target),
            Err(HttpTransportError::DestinationNotAllowed) if allow_loopback => {
                Self::parse_loopback(trimmed)
            }
            Err(err) => Err(err),
        }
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

/// Errors from transport selection or the Phase 1 spike.
/// Never echoes raw input URLs, userinfo, or credentials.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HttpTransportError {
    #[error("{HTTP_TRANSPORT_ENV} must be `rustls` or `chromium`, got {0:?}")]
    InvalidKind(String),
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
    fn host_is_literal_loopback(&self) -> bool;
}

impl UrlHostExt for reqwest::Url {
    fn host_is_allowed_echo_domain(&self) -> Option<String> {
        let host = self.host_str()?;
        // Reject IP literals for public echo endpoints.
        if host.parse::<std::net::IpAddr>().is_ok() || host.starts_with('[') {
            return None;
        }
        Some(host.to_ascii_lowercase())
    }

    fn host_is_literal_loopback(&self) -> bool {
        let Some(host) = self.host_str() else {
            return false;
        };
        if host.eq_ignore_ascii_case("localhost") {
            return true;
        }
        let unbracketed = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        unbracketed
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    }
}

#[cfg(feature = "chromium-transport")]
pub mod chromium_spike {
    //! Minimal Chromium-emulating REST client for Phase 1 fingerprint verification.

    use std::time::Duration;

    use futures::StreamExt;
    use serde_json::Value;
    use wreq::{
        header::{HeaderMap, HeaderName, HeaderValue, OrigHeaderMap},
        http2::{StreamDependency, StreamId},
        IntoEmulation,
    };
    use wreq_util::{Emulation, Platform, Profile};

    use super::{
        HttpTransportError, HttpTransportKind, SpikeTarget, CHROMIUM_FETCH_HEADER_ORDER,
        MAX_SPIKE_RESPONSE_BYTES,
    };
    use crate::client_profile::{BrowserFingerprint, ClientProfile};

    const DISCORD_APP_AND_REFERER_HEADERS: &[&str] = &[
        "x-super-properties",
        "x-discord-locale",
        "x-discord-timezone",
        "x-debug-options",
        "referer",
    ];

    /// Header set for the spike, derived from `BrowserFingerprint` plus
    /// fetch/XHR transport headers. When `include_discord_app_headers` is
    /// false, no Discord application headers, launch identifiers, or Discord
    /// `Referer` are emitted on either transport.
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
            let profile = ClientProfile::Browser(fingerprint.clone());
            let mut by_name: std::collections::HashMap<&'static str, String> =
                profile.rest_headers().into_iter().collect();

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

            let headers = CHROMIUM_FETCH_HEADER_ORDER
                .iter()
                .filter_map(|&name| by_name.remove(name).map(|value| (name, value)))
                .collect();
            Self { headers }
        }
    }

    enum SpikeClientInner {
        Rustls(reqwest::Client),
        Chromium(wreq::Client),
    }

    /// Encapsulated HTTP client used to compare `rustls` and `wreq` Chromium
    /// emulation against the closed echo allowlist or loopback test servers.
    ///
    /// Inner clients are never exposed publicly, redirects are disabled on both
    /// transports, and response reads are bounded to [`MAX_SPIKE_RESPONSE_BYTES`].
    pub struct SpikeClient {
        inner: SpikeClientInner,
    }

    impl SpikeClient {
        /// Build a spike client for `kind` with Edge-like headers from `fingerprint`.
        pub fn build(
            kind: HttpTransportKind,
            fingerprint: &BrowserFingerprint,
            accept_language_override: Option<&str>,
            include_discord_app_headers: bool,
        ) -> Result<Self, HttpTransportError> {
            match kind {
                HttpTransportKind::Rustls => build_rustls_client(
                    fingerprint,
                    accept_language_override,
                    include_discord_app_headers,
                ),
                HttpTransportKind::Chromium => build_chromium_client(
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
            build_chromium_client(
                fingerprint,
                accept_language_override,
                include_discord_app_headers,
                true,
            )
        }

        /// Send one GET to a validated [`SpikeTarget`] and parse the bounded JSON body.
        pub async fn get_json(&self, target: &SpikeTarget) -> Result<Value, HttpTransportError> {
            let text = self.get_text(target).await?;
            serde_json::from_str(&text)
                .map_err(|e| HttpTransportError::Transport(format!("invalid JSON: {e}")))
        }

        /// Send one GET to a validated [`SpikeTarget`] and return the decoded text body.
        pub async fn get_text(&self, target: &SpikeTarget) -> Result<String, HttpTransportError> {
            self.get_text_with_optional_auth(target, None).await
        }

        /// Internal helper allowing loopback wire-order tests to attach a
        /// synthetic `Authorization` header (marked sensitive) without exposing
        /// arbitrary header injection publicly.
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
                    String::from_utf8(buf).map_err(|e| {
                        HttpTransportError::Transport(format!("response is not UTF-8: {e}"))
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
                    String::from_utf8(buf).map_err(|e| {
                        HttpTransportError::Transport(format!("response is not UTF-8: {e}"))
                    })
                }
            }
        }
    }

    fn build_rustls_client(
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
                .map_err(|e| HttpTransportError::Transport(format!("header {name}: {e}")))?;
            headers.insert(RName::from_static(name), val);
        }
        let client = reqwest::Client::builder()
            .user_agent(fingerprint.user_agent())
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| HttpTransportError::Transport(e.without_url().to_string()))?;
        Ok(SpikeClient {
            inner: SpikeClientInner::Rustls(client),
        })
    }

    fn build_chromium_client(
        fingerprint: &BrowserFingerprint,
        accept_language_override: Option<&str>,
        include_discord_app_headers: bool,
        http2_only: bool,
    ) -> Result<SpikeClient, HttpTransportError> {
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

        let spike_headers = SpikeHeaders::from_fingerprint(
            fingerprint,
            accept_language_override,
            include_discord_app_headers,
            true,
        );
        let mut header_map = HeaderMap::new();
        for (name, value) in spike_headers.headers {
            let val = HeaderValue::from_str(&value)
                .map_err(|e| HttpTransportError::Transport(format!("header {name}: {e}")))?;
            header_map.insert(HeaderName::from_static(name), val);
        }

        // Pre-populate every Chromium fetch header slot (including `authorization`
        // at #4 and `cookie` at #17 before `priority` at #18) so per-request
        // headers and cookie-jar injections land in their exact wire positions.
        let mut orig_headers = OrigHeaderMap::new();
        for &name in CHROMIUM_FETCH_HEADER_ORDER {
            orig_headers.insert(name);
        }

        emulation.headers = header_map;
        emulation.orig_headers = orig_headers;

        let mut builder = wreq::Client::builder()
            .emulation(emulation)
            .cookie_store(true)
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
    fn transport_kind_rejects_unknown_values() {
        let err = HttpTransportKind::from_env_value(Some("curl")).unwrap_err();
        assert_eq!(err, HttpTransportError::InvalidKind("curl".to_string()));
        assert!(err.to_string().contains(HTTP_TRANSPORT_ENV));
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
    fn loopback_gate_accepts_literal_loopback_only() {
        for ok in [
            "http://127.0.0.1:8080/test",
            "https://127.0.0.1:8443/test",
            "http://[::1]:8080/test",
            "http://localhost:8080/test",
        ] {
            assert_eq!(
                SpikeTarget::parse(ok, true).unwrap().destination(),
                SpikeDestination::Loopback
            );
        }
        for rejected in [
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
        use crate::transport::chromium_spike::{SpikeClient, SpikeHeaders};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        const EDGE_148_UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0";

        // Pre-encoded valid compressed frames for `{"ok":true,"codec":"<name>"}`.
        const GZIP_PAYLOAD: &[u8] = &[
            31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 171, 86, 202, 207, 86, 178, 42, 41, 42, 77, 213, 81,
            74, 206, 79, 73, 77, 86, 178, 82, 74, 175, 202, 44, 80, 170, 5, 0, 211, 6, 182, 187,
            26, 0, 0, 0,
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
                    // Test two redirects: different port (http) and scheme change (https).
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
                // Both 302 responses return empty body without following Location.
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
        async fn chromium_spike_http1_preserves_complete_wire_order_across_two_requests() {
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

            // HTTP/1.1 includes `host`; all Chromium fetch headers must appear in
            // exact declared sequence with `authorization` at #4 and `cookie`
            // strictly before `priority`.
            let strip_host = |hdrs: &[(String, String)]| -> Vec<String> {
                hdrs.iter()
                    .map(|(k, _)| k.to_ascii_lowercase())
                    .filter(|k| k != "host")
                    .collect()
            };

            let req1_names = strip_host(&seen[0]);
            let expected_req1: Vec<String> = CHROMIUM_FETCH_HEADER_ORDER
                .iter()
                .copied()
                .filter(|&k| k != "cookie")
                .map(str::to_string)
                .collect();
            assert_eq!(req1_names, expected_req1);

            let req2_names = strip_host(&seen[1]);
            let expected_req2: Vec<String> = CHROMIUM_FETCH_HEADER_ORDER
                .iter()
                .copied()
                .map(str::to_string)
                .collect();
            assert_eq!(req2_names, expected_req2);

            // Exactly one Accept-Encoding and both cookies present in slot #17.
            assert_eq!(
                req2_names
                    .iter()
                    .filter(|n| *n == "accept-encoding")
                    .count(),
                1
            );
            let cookie_val = seen[1]
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                .map(|(_, v)| v.as_str())
                .unwrap();
            assert!(cookie_val.contains("__dcfduid=val1"));
            assert!(cookie_val.contains("__sdcfduid=val2"));
        }

        #[tokio::test]
        async fn chromium_spike_decodes_gzip_brotli_and_zstd_responses() {
            let cases: &[(&str, &[u8], &str)] = &[
                ("gzip", GZIP_PAYLOAD, "gzip"),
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
        async fn spike_enforces_decoded_response_size_cap_including_compressed_bodies() {
            // 300 KiB of 'a' gzipped into a tiny wire payload (> 256 KiB decoded).
            // Generated with RFC 1952 gzip of `b"a" * 307_200`.
            let plain_over_limit = vec![b'x'; MAX_SPIKE_RESPONSE_BYTES + 1024];

            for kind in [HttpTransportKind::Rustls, HttpTransportKind::Chromium] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let payload = plain_over_limit.clone();
                let server = tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let _ = read_http1_headers(&mut stream).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&payload).await;
                });

                let client = SpikeClient::build(kind, &edge_fingerprint(), None, false).unwrap();
                let target = SpikeTarget::parse_loopback(&format!("http://{addr}/big")).unwrap();
                let err = client.get_text(&target).await.unwrap_err();
                assert_eq!(
                    err,
                    HttpTransportError::ResponseTooLarge(MAX_SPIKE_RESPONSE_BYTES)
                );
                let _ = server.await;
            }

            // Also verify compressed over-limit body on Chromium (deflate/gzip expansion).
            let gzip_300k = build_gzip_zeros_300k();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _ = read_http1_headers(&mut stream).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    gzip_300k.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&gzip_300k).await;
            });

            let client = SpikeClient::build(
                HttpTransportKind::Chromium,
                &edge_fingerprint(),
                None,
                false,
            )
            .unwrap();
            let target = SpikeTarget::parse_loopback(&format!("http://{addr}/gzbig")).unwrap();
            let err = client.get_text(&target).await.unwrap_err();
            assert_eq!(
                err,
                HttpTransportError::ResponseTooLarge(MAX_SPIKE_RESPONSE_BYTES)
            );
            let _ = server.await;
        }

        /// Minimal valid gzip stream expanding to 300 KiB of ASCII `'a'` using
        /// uncompressed RFC 1951 stored blocks (small, zero external deps).
        fn build_gzip_zeros_300k() -> Vec<u8> {
            const TOTAL: usize = 300 * 1024;
            const BLOCK: usize = 65_535;
            let mut out = vec![0x1f, 0x8b, 0x08, 0x00, 0, 0, 0, 0, 0x00, 0x03];
            let mut rem = TOTAL;
            let mut crc: u32 = 0xffff_ffff;
            while rem > 0 {
                let n = rem.min(BLOCK);
                rem -= n;
                let bfinal = u8::from(rem == 0);
                out.push(bfinal);
                let len = n as u16;
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(&(!len).to_le_bytes());
                out.extend(std::iter::repeat_n(b'a', n));
                for _ in 0..n {
                    crc ^= u32::from(b'a');
                    for _ in 0..8 {
                        crc = if crc & 1 != 0 {
                            (crc >> 1) ^ 0xedb8_8320
                        } else {
                            crc >> 1
                        };
                    }
                }
            }
            out.extend_from_slice(&(!crc).to_le_bytes());
            out.extend_from_slice(&(TOTAL as u32).to_le_bytes());
            out
        }

        #[tokio::test]
        async fn chromium_spike_http2_preserves_complete_wire_order_and_repeated_cookies() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut preface = [0u8; 24];
                stream.read_exact(&mut preface).await.unwrap();
                assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

                // Send empty server SETTINGS frame.
                write_h2_frame(&mut stream, 0x04, 0x00, 0, &[]).await;

                let mut decoder = MiniHpackDecoder::default();
                let mut requests_headers: Vec<Vec<(String, String)>> = Vec::new();
                let mut seen_priority: Option<(u32, bool, u16)> = None;

                while requests_headers.len() < 2 {
                    let (frame_type, flags, stream_id, payload) = read_h2_frame(&mut stream).await;
                    match frame_type {
                        // SETTINGS: ACK non-ACK client settings.
                        0x04 if flags & 0x01 == 0 => {
                            write_h2_frame(&mut stream, 0x04, 0x01, 0, &[]).await;
                        }
                        // HEADERS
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

                            // Encode HTTP/2 200 response (+ two Set-Cookie headers on req 0).
                            let mut resp_hpack = vec![0x88]; // :status: 200 (static index 8)
                            if idx == 0 {
                                for cookie in [
                                    "__dcfduid=h2val1; Path=/; HttpOnly",
                                    "__sdcfduid=h2val2; Path=/; HttpOnly",
                                ] {
                                    // Literal without indexing, name = static index 55 (set-cookie)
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
            let mut expected1 = vec![":method", ":authority", ":scheme", ":path"];
            expected1.extend(
                CHROMIUM_FETCH_HEADER_ORDER
                    .iter()
                    .copied()
                    .filter(|&k| k != "cookie"),
            );
            assert_eq!(req1_names, expected1);

            // In HTTP/2, wreq emits each cookie as a separate `cookie` header
            // field (RFC 9113 §8.2.3); both must appear together in slot #17
            // strictly after `accept-language` and strictly before `priority`.
            let req2_names: Vec<&str> = seen[1].iter().map(|(k, _)| k.as_str()).collect();
            let mut expected2 = vec![":method", ":authority", ":scheme", ":path"];
            for &name in CHROMIUM_FETCH_HEADER_ORDER {
                if name == "cookie" {
                    expected2.push("cookie");
                    expected2.push("cookie");
                } else {
                    expected2.push(name);
                }
            }
            assert_eq!(req2_names, expected2);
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

        /// Minimal RFC 7541 HPACK decoder for the in-process HTTP/2 loopback test.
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
