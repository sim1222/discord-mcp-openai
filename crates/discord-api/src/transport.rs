//! HTTP transport selection and Phase 1 Chromium-emulation spike.
//!
//! Phase 1 keeps `DiscordClient` on `rustls` by default; `chromium_spike` is
//! compiled only when the `chromium-transport` feature is enabled and refuses
//! any Discord host so it can only talk to local test servers or public
//! fingerprint echo services.

use std::fmt;

/// Environment variable selecting the REST HTTP transport once wired in phase 2.
pub const HTTP_TRANSPORT_ENV: &str = "DISCORD_HTTP_TRANSPORT";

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

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HttpTransportError {
    #[error("{HTTP_TRANSPORT_ENV} must be `rustls` or `chromium`, got {0:?}")]
    InvalidKind(String),
    #[error("spike URL {0:?} is not a valid http(s) URL")]
    InvalidUrl(String),
    #[error("spike refuses to contact Discord host {0:?}")]
    DiscordHostForbidden(String),
    #[error("spike transport error: {0}")]
    Transport(String),
}

/// Extract the lower-case host from an `http://` or `https://` URL without
/// adding a URL-parser dependency for the default build.
fn extract_host(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let host_port = authority.rsplit('@').next()?;
    if host_port.is_empty() {
        return None;
    }
    let host = if let Some(bracketed) = host_port.strip_prefix('[') {
        bracketed.split(']').next()?
    } else {
        host_port.split(':').next()?
    };
    if host.is_empty() {
        return None;
    }
    Some(host.trim_end_matches('.').to_ascii_lowercase())
}

/// Phase-1 safety guard: the spike must never contact any Discord host.
pub fn ensure_not_discord_host(url: &str) -> Result<(), HttpTransportError> {
    let host = extract_host(url).ok_or_else(|| HttpTransportError::InvalidUrl(url.to_string()))?;
    const FORBIDDEN_SUFFIXES: &[&str] = &[
        "discord.com",
        "discord.gg",
        "discordapp.com",
        "discordapp.net",
        "discord.media",
        "discordstatus.com",
    ];
    for suffix in FORBIDDEN_SUFFIXES {
        if host == *suffix || host.ends_with(&format!(".{suffix}")) {
            return Err(HttpTransportError::DiscordHostForbidden(host));
        }
    }
    Ok(())
}

#[cfg(feature = "chromium-transport")]
pub mod chromium_spike {
    //! Minimal Chromium-emulating REST client for Phase 1 fingerprint verification.

    use std::time::Duration;

    use serde_json::Value;
    use wreq::{
        header::{HeaderMap, HeaderName, HeaderValue, OrigHeaderMap},
        http2::{StreamDependency, StreamId},
        IntoEmulation,
    };
    use wreq_util::{Emulation, Platform, Profile};

    use super::{
        ensure_not_discord_host, HttpTransportError, HttpTransportKind, CHROMIUM_FETCH_HEADER_ORDER,
    };
    use crate::client_profile::{BrowserFingerprint, ClientProfile};

    /// Edge-like fetch/XHR header set for the spike, derived from `BrowserFingerprint`
    /// plus `Accept`, `Accept-Encoding` and `Priority`.
    pub struct SpikeHeaders {
        pub headers: Vec<(&'static str, String)>,
    }

    impl SpikeHeaders {
        /// Build Edge-like fetch/XHR headers matching `fingerprint`, optionally
        /// overriding `Accept-Language` with the browser's full language list.
        pub fn from_fingerprint(
            fingerprint: &BrowserFingerprint,
            accept_language_override: Option<&str>,
            include_discord_app_headers: bool,
        ) -> Self {
            let profile = ClientProfile::Browser(fingerprint.clone());
            let mut by_name: std::collections::HashMap<&'static str, String> =
                profile.rest_headers().into_iter().collect();

            if !include_discord_app_headers {
                by_name.remove("x-super-properties");
                by_name.remove("x-discord-locale");
                by_name.remove("x-discord-timezone");
                by_name.remove("x-debug-options");
            }
            if let Some(lang) = accept_language_override {
                by_name.insert("accept-language", lang.to_string());
            }
            by_name.insert("user-agent", fingerprint.user_agent());
            by_name.insert("accept", "*/*".to_string());
            by_name.insert("accept-encoding", "gzip, deflate, br, zstd".to_string());
            by_name.insert("priority", "u=1, i".to_string());

            let headers = CHROMIUM_FETCH_HEADER_ORDER
                .iter()
                .filter_map(|&name| by_name.remove(name).map(|value| (name, value)))
                .collect();
            Self { headers }
        }
    }

    /// Minimal HTTP client used to compare `rustls` and `wreq` Chromium emulation
    /// against public TLS/HTTP2 fingerprint echo services.
    pub enum SpikeClient {
        Rustls(reqwest::Client),
        Chromium(wreq::Client),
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
                HttpTransportKind::Rustls => {
                    build_rustls_client(fingerprint, accept_language_override)
                }
                HttpTransportKind::Chromium => build_chromium_client(
                    fingerprint,
                    accept_language_override,
                    include_discord_app_headers,
                ),
            }
        }

        /// Send one GET to `url` (refusing any Discord host) and parse the JSON body.
        pub async fn get_json(&self, url: &str) -> Result<Value, HttpTransportError> {
            ensure_not_discord_host(url)?;
            let text = self.get_text(url).await?;
            serde_json::from_str(&text)
                .map_err(|e| HttpTransportError::Transport(format!("invalid JSON: {e}")))
        }

        /// Send one GET to `url` (refusing any Discord host) and return the decoded text body.
        pub async fn get_text(&self, url: &str) -> Result<String, HttpTransportError> {
            ensure_not_discord_host(url)?;
            match self {
                Self::Rustls(client) => client
                    .get(url)
                    .send()
                    .await
                    .map_err(|e| HttpTransportError::Transport(e.without_url().to_string()))?
                    .text()
                    .await
                    .map_err(|e| HttpTransportError::Transport(e.without_url().to_string())),
                Self::Chromium(client) => client
                    .get(url)
                    .send()
                    .await
                    .map_err(|e| HttpTransportError::Transport(e.to_string()))?
                    .text()
                    .await
                    .map_err(|e| HttpTransportError::Transport(e.to_string())),
            }
        }
    }

    fn build_rustls_client(
        fingerprint: &BrowserFingerprint,
        accept_language_override: Option<&str>,
    ) -> Result<SpikeClient, HttpTransportError> {
        use reqwest::header::{HeaderMap as RHeaderMap, HeaderName as RName, HeaderValue as RVal};
        let profile = ClientProfile::Browser(fingerprint.clone());
        let mut headers = RHeaderMap::new();
        for (name, value) in profile.rest_headers() {
            let value = if name == "accept-language" {
                accept_language_override.unwrap_or(&value).to_string()
            } else {
                value
            };
            let val = RVal::from_str(&value)
                .map_err(|e| HttpTransportError::Transport(format!("header {name}: {e}")))?;
            headers.insert(RName::from_static(name), val);
        }
        let client = reqwest::Client::builder()
            .user_agent(profile.user_agent())
            .default_headers(headers)
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| HttpTransportError::Transport(e.to_string()))?;
        Ok(SpikeClient::Rustls(client))
    }

    fn build_chromium_client(
        fingerprint: &BrowserFingerprint,
        accept_language_override: Option<&str>,
        include_discord_app_headers: bool,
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
        );
        let mut header_map = HeaderMap::new();
        let mut orig_headers = OrigHeaderMap::new();
        for (name, value) in spike_headers.headers {
            let val = HeaderValue::from_str(&value)
                .map_err(|e| HttpTransportError::Transport(format!("header {name}: {e}")))?;
            header_map.insert(HeaderName::from_static(name), val);
            orig_headers.insert(name);
        }
        // Keep `cookie` in its Chromium slot when the cookie jar injects one.
        orig_headers.insert("cookie");

        emulation.headers = header_map;
        emulation.orig_headers = orig_headers;

        let client = wreq::Client::builder()
            .emulation(emulation)
            .cookie_store(true)
            .pool_max_idle_per_host(1)
            .pool_idle_timeout(Duration::from_secs(90))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| HttpTransportError::Transport(e.to_string()))?;
        Ok(SpikeClient::Chromium(client))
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
    fn discord_hosts_are_forbidden_for_spike() {
        for forbidden in [
            "https://discord.com/api/v9/users/@me",
            "https://canary.discord.com/login",
            "https://gateway.discord.gg/?v=9",
            "https://DISCORD.COM./api/v9/experiments",
            "https://cdn.discordapp.com/icon.png",
            "https://media.discordapp.net/x",
            "https://discord.media/x",
        ] {
            assert!(
                matches!(
                    ensure_not_discord_host(forbidden),
                    Err(HttpTransportError::DiscordHostForbidden(_))
                ),
                "expected Discord host refusal for {forbidden}"
            );
        }
    }

    #[test]
    fn public_echo_and_localhost_urls_are_allowed() {
        for allowed in [
            "https://tls.peet.ws/api/all",
            "https://tls.browserleaks.com/json",
            "http://127.0.0.1:8080/echo",
            "http://[::1]:8080/echo",
        ] {
            assert!(
                ensure_not_discord_host(allowed).is_ok(),
                "expected {allowed} to be allowed"
            );
        }
    }

    #[test]
    fn invalid_urls_are_rejected() {
        for bad in ["ftp://tls.peet.ws/", "tls.peet.ws", "https://", ""] {
            assert!(matches!(
                ensure_not_discord_host(bad),
                Err(HttpTransportError::InvalidUrl(_))
            ));
        }
    }

    #[cfg(feature = "chromium-transport")]
    mod chromium_tests {
        use super::*;
        use crate::client_profile::{BrowserFingerprint, LaunchIds};
        use crate::transport::chromium_spike::{SpikeClient, SpikeHeaders};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        const EDGE_148_UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0";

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

        #[test]
        fn spike_headers_follow_chromium_fetch_order_without_origin() {
            let fp = edge_fingerprint();
            let headers =
                SpikeHeaders::from_fingerprint(&fp, Some("ja,en-US;q=0.9,en;q=0.8"), true);
            let names: Vec<&str> = headers.headers.iter().map(|(k, _)| *k).collect();
            assert_eq!(
                names,
                vec![
                    "sec-ch-ua",
                    "sec-ch-ua-mobile",
                    "sec-ch-ua-platform",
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
                ]
            );
            assert!(!names.contains(&"origin"));
            assert!(!names.contains(&"upgrade-insecure-requests"));
        }

        #[tokio::test]
        async fn chromium_spike_refuses_discord_before_network() {
            let client = SpikeClient::build(
                HttpTransportKind::Chromium,
                &edge_fingerprint(),
                None,
                false,
            )
            .unwrap();
            let err = client
                .get_json("https://discord.com/api/v9/users/@me")
                .await
                .unwrap_err();
            assert!(matches!(err, HttpTransportError::DiscordHostForbidden(_)));
        }

        #[tokio::test]
        async fn chromium_spike_sends_edge_headers_in_order_and_persists_cookies() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                let mut seen_headers: Vec<Vec<(String, String)>> = Vec::new();
                for req_idx in 0..2 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let (read_half, mut write_half) = stream.split();
                    let mut reader = BufReader::new(read_half);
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
                    seen_headers.push(headers);
                    let body = format!(r#"{{"ok":true,"n":{req_idx}}}"#);
                    let extra = if req_idx == 0 {
                        "Set-Cookie: __dcfduid=test123; Path=/; HttpOnly\r\n"
                    } else {
                        ""
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    write_half.write_all(resp.as_bytes()).await.unwrap();
                }
                seen_headers
            });

            let client = SpikeClient::build(
                HttpTransportKind::Chromium,
                &edge_fingerprint(),
                Some("ja,en-US;q=0.9,en;q=0.8"),
                true,
            )
            .unwrap();

            let url = format!("http://{addr}/test");
            let first = client.get_json(&url).await.unwrap();
            assert_eq!(first["n"], 0);
            let second = client.get_json(&url).await.unwrap();
            assert_eq!(second["n"], 1);

            let seen = server.await.unwrap();
            assert_eq!(seen.len(), 2);

            let first_names: Vec<String> = seen[0]
                .iter()
                .map(|(k, _)| k.to_ascii_lowercase())
                .collect();
            let pos = |name: &str| {
                first_names
                    .iter()
                    .position(|n| n == name)
                    .unwrap_or_else(|| panic!("missing header {name} in {first_names:?}"))
            };
            assert!(pos("sec-ch-ua") < pos("user-agent"));
            assert!(pos("user-agent") < pos("sec-fetch-site"));
            assert!(pos("sec-fetch-site") < pos("accept-encoding"));
            assert!(pos("accept-encoding") < pos("accept-language"));
            assert!(pos("accept-language") < pos("priority"));
            assert!(!first_names.iter().any(|n| n == "origin"));

            let second_cookie = seen[1]
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
                .map(|(_, v)| v.as_str());
            assert_eq!(second_cookie, Some("__dcfduid=test123"));
        }
    }
}
