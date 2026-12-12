//! How the reader presents itself to Discord.
//!
//! One [`ClientProfile`] drives the REST `User-Agent` and headers, the Gateway
//! handshake and the Gateway IDENTIFY, so these surfaces cannot disagree.
//! The profile never carries the credential.

use serde::Serialize;
use serde_json::{json, Value};
use uuid::Uuid;

/// How the reader identifies itself on every Discord surface.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ClientProfile {
    /// Openly identifies as `discord-reader` automation.
    #[default]
    Reader,
    /// Looks like the Discord web client in Edge or Chrome on Linux.
    Browser(BrowserFingerprint),
}

/// The Discord web client in a Chromium-based browser (Edge or Chrome) on Linux.
///
/// Every browser-derived value (User-Agent, `browser`, `browser_version`,
/// `os`, `Sec-CH-UA`) comes from one parsed browser release, so they cannot
/// disagree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserFingerprint {
    browser: ChromiumOnLinux,
    client_build_number: u32,
    locale: String,
    timezone: String,
    launch: LaunchIds,
}

/// Identifiers the web client creates once per launch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchIds {
    client_launch_id: Uuid,
    launch_signature: Uuid,
    client_heartbeat_session_id: Uuid,
}

/// Why a browser fingerprint was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientProfileError {
    #[error("browser user agent must be the reduced Edge or Chrome on Linux form: {CHROMIUM_LINUX_UA_PREFIX}<major>{CHROMIUM_UA_SUFFIX}, followed by{EDGE_UA_TOKEN}<major>.0.0.0 for Edge")]
    UnsupportedUserAgent,
    #[error("client build number must be a positive integer")]
    InvalidBuildNumber,
    #[error("client locale must be a language tag such as en-US or ja")]
    InvalidLocale,
    #[error("client timezone must be an IANA zone name such as Asia/Tokyo or UTC")]
    InvalidTimezone,
}

impl ClientProfile {
    /// Stable lower-case name, safe to log.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Reader => "reader",
            Self::Browser(_) => "browser",
        }
    }

    /// The presence IDENTIFY declares, if any. No profile ever sends a
    /// separate presence update (op 3).
    ///
    /// The browser profile declares an away state the daemon chose; the web
    /// client itself sends the user's status with `afk: false`. Status
    /// `unknown` is what third-party clients send; that it leaves the user's
    /// saved status in charge is inferred, not verified. `afk` is meant to
    /// keep mobile push notifications flowing, also inferred.
    pub fn identify_presence(&self) -> Option<Value> {
        match self {
            Self::Reader => None,
            Self::Browser(_) => {
                Some(json!({"status":"unknown","since":0,"activities":[],"afk":true}))
            }
        }
    }

    pub(crate) fn user_agent(&self) -> String {
        match self {
            Self::Reader => READER_USER_AGENT.to_string(),
            Self::Browser(fingerprint) => fingerprint.user_agent(),
        }
    }

    /// REST headers besides `User-Agent` and `Authorization`, lower-case names.
    ///
    /// No `Origin`: a browser sends none on same-origin GETs.
    pub(crate) fn rest_headers(&self) -> Vec<(&'static str, String)> {
        match self {
            Self::Reader => Vec::new(),
            Self::Browser(fingerprint) => vec![
                ("x-super-properties", fingerprint.encoded_super_properties()),
                ("x-discord-locale", fingerprint.locale.clone()),
                ("x-discord-timezone", fingerprint.timezone.clone()),
                ("x-debug-options", "bugReporterEnabled".to_string()),
                ("accept-language", fingerprint.accept_language()),
                ("referer", WEB_CLIENT_REFERER.to_string()),
                ("sec-ch-ua", fingerprint.browser.sec_ch_ua()),
                ("sec-ch-ua-mobile", "?0".to_string()),
                ("sec-ch-ua-platform", "\"Linux\"".to_string()),
                ("sec-fetch-dest", "empty".to_string()),
                ("sec-fetch-mode", "cors".to_string()),
                ("sec-fetch-site", "same-origin".to_string()),
            ],
        }
    }

    pub(crate) fn gateway_url(&self) -> &'static str {
        match self {
            Self::Reader => "wss://gateway.discord.gg/?v=9&encoding=json",
            // The web client also asks for `compress=zlib-stream`; the reader
            // does not implement it.
            Self::Browser(_) => "wss://gateway.discord.gg/?encoding=json&v=9",
        }
    }

    /// WebSocket upgrade headers besides the protocol's own, lower-case names.
    pub(crate) fn gateway_handshake_headers(&self) -> Vec<(&'static str, String)> {
        match self {
            Self::Reader => Vec::new(),
            Self::Browser(fingerprint) => vec![
                ("user-agent", fingerprint.user_agent()),
                ("origin", WEB_CLIENT_ORIGIN.to_string()),
                ("pragma", "no-cache".to_string()),
                ("cache-control", "no-cache".to_string()),
                ("accept-language", fingerprint.accept_language()),
                ("accept-encoding", "gzip, deflate, br, zstd".to_string()),
            ],
        }
    }

    pub(crate) fn capabilities(&self) -> u64 {
        match self {
            Self::Reader => READER_CAPABILITIES,
            Self::Browser(_) => BROWSER_CAPABILITIES,
        }
    }

    pub(crate) fn identify_properties(&self) -> Value {
        match self {
            Self::Reader => {
                json!({"os":"linux","browser":"Discord Reader","device":"Discord Reader"})
            }
            Self::Browser(fingerprint) => {
                let mut properties = serde_json::to_value(fingerprint.super_properties())
                    .expect("super properties serialize to a JSON object");
                properties["is_fast_connect"] = json!(false);
                properties["gateway_connect_reasons"] = json!("AppSkeleton");
                properties
            }
        }
    }
}

impl BrowserFingerprint {
    /// Validate and assemble a fingerprint. `user_agent` must be the reduced
    /// Edge or Chrome on Linux User-Agent; everything browser-specific
    /// derives from it.
    pub fn new(
        user_agent: &str,
        client_build_number: u32,
        locale: &str,
        timezone: &str,
        launch: LaunchIds,
    ) -> Result<Self, ClientProfileError> {
        let browser = ChromiumOnLinux::from_user_agent(user_agent)
            .ok_or(ClientProfileError::UnsupportedUserAgent)?;
        if client_build_number == 0 {
            return Err(ClientProfileError::InvalidBuildNumber);
        }
        if !is_language_tag(locale) {
            return Err(ClientProfileError::InvalidLocale);
        }
        if !is_iana_zone_name(timezone) {
            return Err(ClientProfileError::InvalidTimezone);
        }
        Ok(Self {
            browser,
            client_build_number,
            locale: locale.to_string(),
            timezone: timezone.to_string(),
            launch,
        })
    }

    pub fn user_agent(&self) -> String {
        self.browser.user_agent()
    }

    /// The browser name the Discord web client reports, such as `Edge`.
    pub fn browser(&self) -> &'static str {
        self.browser.brand.super_properties_name()
    }

    pub fn client_build_number(&self) -> u32 {
        self.client_build_number
    }

    pub fn locale(&self) -> &str {
        &self.locale
    }

    pub fn timezone(&self) -> &str {
        &self.timezone
    }

    /// `Accept-Language`: the locale, then its bare language at q=0.9 when
    /// the locale has a region or script (`en-US` → `en-US,en;q=0.9`).
    fn accept_language(&self) -> String {
        match self.locale.split_once('-') {
            Some((language, _)) => format!("{},{language};q=0.9", self.locale),
            None => self.locale.clone(),
        }
    }

    fn super_properties(&self) -> SuperProperties<'_> {
        SuperProperties {
            os: "Linux",
            browser: self.browser(),
            device: "",
            device_model_name: "",
            system_locale: &self.locale,
            has_client_mods: false,
            browser_user_agent: self.browser.user_agent(),
            browser_version: self.browser.browser_version(),
            os_version: "",
            referrer: "",
            referring_domain: "",
            referrer_current: "",
            referring_domain_current: "",
            release_channel: "stable",
            client_build_number: self.client_build_number,
            client_event_source: None,
            client_launch_id: self.launch.client_launch_id.to_string(),
            launch_signature: self.launch.launch_signature.to_string(),
            client_heartbeat_session_id: self.launch.client_heartbeat_session_id.to_string(),
            client_app_state: "unfocused",
        }
    }

    /// `X-Super-Properties`: base64 of the JSON, keys in the web client's order.
    fn encoded_super_properties(&self) -> String {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let json = serde_json::to_vec(&self.super_properties())
            .expect("super properties serialize to JSON");
        STANDARD.encode(json)
    }
}

impl LaunchIds {
    /// Fresh random identifiers for this process.
    pub fn generate() -> Self {
        Self::from_random(Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4())
    }

    pub(crate) fn from_random(launch: Uuid, signature: Uuid, heartbeat_session: Uuid) -> Self {
        Self {
            client_launch_id: launch,
            launch_signature: Uuid::from_u128(
                signature.as_u128() & !LAUNCH_SIGNATURE_CLIENT_MOD_BITS,
            ),
            client_heartbeat_session_id: heartbeat_session,
        }
    }
}

const READER_USER_AGENT: &str = concat!(
    "discord-reader/",
    env!("CARGO_PKG_VERSION"),
    " (read-only; +https://github.com/openai/discord-reader)"
);

/// The presence a persistent session IDENTIFYs with, for every profile:
/// idle since `since_ms` (Unix milliseconds) and `afk`, as an AFK web client
/// reports itself. `afk` keeps mobile push notifications flowing (inferred).
/// Whether `idle` overrides a saved `dnd` or `invisible` is inferred too.
pub fn away_presence(since_ms: i64) -> Value {
    json!({"status":"idle","since":since_ms,"activities":[],"afk":true})
}

const WEB_CLIENT_ORIGIN: &str = "https://discord.com";
/// The web client's home view; its REST calls come from pages under it.
const WEB_CLIENT_REFERER: &str = "https://discord.com/channels/@me";

/// Gateway capability bit 8: it is what makes Discord put a replacement
/// `auth_token` in READY. Both profiles set it, and the credential adopts that
/// token (`crate::credential`). Clearing it would stop token refreshes.
const AUTH_TOKEN_REFRESH: u64 = 1 << 8;

/// Includes [`AUTH_TOKEN_REFRESH`].
const READER_CAPABILITIES: u64 = 1_734_653;

/// Includes [`AUTH_TOKEN_REFRESH`], like the live web client's 1767421.
///
/// The live web client (build 692354) sends 1767421, which adds bit 15
/// `CHANNEL_OBFUSCATION`. That bit changes the READY channel inventory in
/// ways not captured yet, so the browser profile keeps the reader's bits.
/// See docs/client-profile-evidence.md §2.6 and docs/client-profile.md.
const BROWSER_CAPABILITIES: u64 = 1_734_653;

const _: () = assert!(READER_CAPABILITIES & AUTH_TOKEN_REFRESH != 0);
const _: () = assert!(BROWSER_CAPABILITIES & AUTH_TOKEN_REFRESH != 0);

/// Bits a client-mod detector reads in `launch_signature`; the official
/// client leaves them clear. Mask from discord.py-self `tracking.py`
/// `generate_launch_signature` (commit f3301d9a, 2026-12-08).
const LAUNCH_SIGNATURE_CLIENT_MOD_BITS: u128 = 0x0080_1010_0810_0800_2081_0040_0100_0800;

/// `X-Super-Properties` fields, declared in the web client's key order
/// (docs/client-profile-evidence.md §2.3).
#[derive(Serialize)]
struct SuperProperties<'a> {
    os: &'static str,
    browser: &'static str,
    device: &'static str,
    device_model_name: &'static str,
    system_locale: &'a str,
    has_client_mods: bool,
    browser_user_agent: String,
    browser_version: String,
    os_version: &'static str,
    referrer: &'static str,
    referring_domain: &'static str,
    referrer_current: &'static str,
    referring_domain_current: &'static str,
    release_channel: &'static str,
    client_build_number: u32,
    client_event_source: Option<&'static str>,
    client_launch_id: String,
    launch_signature: String,
    client_heartbeat_session_id: String,
    client_app_state: &'static str,
}

const CHROMIUM_LINUX_UA_PREFIX: &str =
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/";
const CHROMIUM_UA_SUFFIX: &str = ".0.0.0 Safari/537.36";
const EDGE_UA_TOKEN: &str = " Edg/";

/// The Chromium-based browsers the fingerprint can present. Each one names
/// itself differently in the UA, in `browser` and in the client hints; all
/// three come from the variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChromiumBrand {
    Chrome,
    Edge,
}

impl ChromiumBrand {
    /// `browser` as the Discord web client reports it
    /// (docs/client-profile-evidence.md §4.4).
    fn super_properties_name(self) -> &'static str {
        match self {
            Self::Chrome => "Chrome",
            Self::Edge => "Edge",
        }
    }

    /// The brand in `Sec-CH-UA`.
    fn client_hint_brand(self) -> &'static str {
        match self {
            Self::Chrome => "Google Chrome",
            Self::Edge => "Microsoft Edge",
        }
    }
}

/// A Chromium-based browser release on Linux, as its reduced User-Agent
/// names it. Since UA reduction only the major version varies, and Edge's
/// major is the Chromium major it ships.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChromiumOnLinux {
    brand: ChromiumBrand,
    major: u16,
}

impl ChromiumOnLinux {
    /// An Edge UA also carries `Chrome/`, so the `Edg/` token is tested first.
    fn from_user_agent(user_agent: &str) -> Option<Self> {
        let (chromium, edge_major) = match user_agent.rsplit_once(EDGE_UA_TOKEN) {
            Some((chromium, edge_version)) => (
                chromium,
                Some(reduced_major(edge_version.strip_suffix(".0.0.0")?)?),
            ),
            None => (user_agent, None),
        };
        let major = reduced_major(
            chromium
                .strip_prefix(CHROMIUM_LINUX_UA_PREFIX)?
                .strip_suffix(CHROMIUM_UA_SUFFIX)?,
        )?;
        let brand = match edge_major {
            None => ChromiumBrand::Chrome,
            Some(edge_major) if edge_major == major => ChromiumBrand::Edge,
            Some(_) => return None,
        };
        Some(Self { brand, major })
    }

    fn user_agent(&self) -> String {
        let chromium = format!(
            "{CHROMIUM_LINUX_UA_PREFIX}{}{CHROMIUM_UA_SUFFIX}",
            self.major
        );
        match self.brand {
            ChromiumBrand::Chrome => chromium,
            ChromiumBrand::Edge => format!("{chromium}{EDGE_UA_TOKEN}{}.0.0.0", self.major),
        }
    }

    fn browser_version(&self) -> String {
        format!("{}.0.0.0", self.major)
    }

    /// `Sec-CH-UA`: Chromium's GREASEd brand list, permuted by the major
    /// version as `components/embedder_support/user_agent_utils.cc` does
    /// (ported from discord.py-self `generate_chromium_brand_version_list`).
    fn sec_ch_ua(&self) -> String {
        const GREASE_CHARS: [char; 11] = [' ', '(', ':', '-', '.', '/', ')', ';', '=', '?', '_'];
        const GREASE_VERSIONS: [&str; 3] = ["8", "99", "24"];
        const ORDERS: [[usize; 3]; 6] = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let seed = usize::from(self.major);
        let grease = format!(
            "Not{}A{}Brand",
            GREASE_CHARS[seed % GREASE_CHARS.len()],
            GREASE_CHARS[(seed + 1) % GREASE_CHARS.len()]
        );
        let major = self.major.to_string();
        let brands = [
            (
                grease.as_str(),
                GREASE_VERSIONS[seed % GREASE_VERSIONS.len()],
            ),
            ("Chromium", major.as_str()),
            (self.brand.client_hint_brand(), major.as_str()),
        ];
        let mut ordered = [("", ""); 3];
        for (brand, slot) in brands.into_iter().zip(ORDERS[seed % ORDERS.len()]) {
            ordered[slot] = brand;
        }
        ordered
            .map(|(brand, version)| format!("\"{brand}\";v=\"{version}\""))
            .join(", ")
    }
}

/// A reduced-UA major version: plain digits without a leading zero.
fn reduced_major(digits: &str) -> Option<u16> {
    let canonical = !digits.starts_with('0') && digits.bytes().all(|b| b.is_ascii_digit());
    digits.parse().ok().filter(|_| canonical)
}

/// A BCP 47-style tag such as `en-US`, `ja` or `es-419`.
fn is_language_tag(tag: &str) -> bool {
    let mut subtags = tag.split('-');
    let language = subtags.next().unwrap_or_default();
    tag.len() <= 35
        && (2..=3).contains(&language.len())
        && language.bytes().all(|b| b.is_ascii_alphabetic())
        && subtags
            .all(|s| (1..=8).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric()))
}

/// An IANA time zone name such as `UTC`, `Asia/Tokyo` or `Etc/GMT+9`.
fn is_iana_zone_name(zone: &str) -> bool {
    zone.len() <= 64
        && zone.split('/').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'+'))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    const CHROME_159: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36";

    fn chrome_ua(major: u16) -> String {
        format!("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36")
    }

    fn edge_ua(major: u16) -> String {
        format!("{} Edg/{major}.0.0.0", chrome_ua(major))
    }

    fn fixed_launch() -> LaunchIds {
        LaunchIds::from_random(
            Uuid::from_u128(0x1111_1111_1111_4111_8111_1111_1111_1111),
            Uuid::from_u128(u128::MAX),
            Uuid::from_u128(0x2222_2222_2222_4222_8222_2222_2222_2222),
        )
    }

    fn browser() -> ClientProfile {
        ClientProfile::Browser(
            BrowserFingerprint::new(CHROME_159, 692_354, "en-US", "Asia/Tokyo", fixed_launch())
                .unwrap(),
        )
    }

    fn header<'a>(headers: &'a [(&'static str, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.as_str())
    }

    fn decoded_super_properties(profile: &ClientProfile) -> String {
        let headers = profile.rest_headers();
        let encoded = header(&headers, "x-super-properties").expect("x-super-properties");
        String::from_utf8(STANDARD.decode(encoded).unwrap()).unwrap()
    }

    #[test]
    fn reader_is_the_default_and_keeps_todays_wire_values() {
        let reader = ClientProfile::default();
        assert_eq!(reader, ClientProfile::Reader);
        assert_eq!(reader.name(), "reader");
        assert_eq!(
            reader.user_agent(),
            concat!(
                "discord-reader/",
                env!("CARGO_PKG_VERSION"),
                " (read-only; +https://github.com/openai/discord-reader)"
            )
        );
        assert!(reader.rest_headers().is_empty());
        assert!(reader.gateway_handshake_headers().is_empty());
        assert_eq!(
            reader.gateway_url(),
            "wss://gateway.discord.gg/?v=9&encoding=json"
        );
        assert_eq!(reader.capabilities(), 1_734_653);
        assert_eq!(
            reader.identify_properties(),
            json!({"os":"linux","browser":"Discord Reader","device":"Discord Reader"})
        );
        assert_eq!(reader.identify_presence(), None);
    }

    #[test]
    fn browser_super_properties_are_pinned_in_web_client_order() {
        assert_eq!(
            decoded_super_properties(&browser()),
            concat!(
                r#"{"os":"Linux","browser":"Chrome","device":"","device_model_name":"","#,
                r#""system_locale":"en-US","has_client_mods":false,"#,
                r#""browser_user_agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36","#,
                r#""browser_version":"159.0.0.0","os_version":"","referrer":"","referring_domain":"","#,
                r#""referrer_current":"","referring_domain_current":"","release_channel":"stable","#,
                r#""client_build_number":692354,"client_event_source":null,"#,
                r#""client_launch_id":"11111111-1111-4111-8111-111111111111","#,
                r#""launch_signature":"ff7fefef-f7ef-f7ff-df7e-ffbffefff7ff","#,
                r#""client_heartbeat_session_id":"22222222-2222-4222-8222-222222222222","#,
                r#""client_app_state":"unfocused"}"#
            )
        );
    }

    #[test]
    fn identify_properties_extend_super_properties_with_gateway_keys_only() {
        let profile = browser();
        let header: Value = serde_json::from_str(&decoded_super_properties(&profile)).unwrap();
        let mut identify = profile.identify_properties();
        let identify = identify.as_object_mut().unwrap();
        for (key, value) in header.as_object().unwrap() {
            assert_eq!(identify.remove(key).as_ref(), Some(value), "{key}");
        }
        assert_eq!(
            Value::Object(identify.clone()),
            json!({"is_fast_connect":false,"gateway_connect_reasons":"AppSkeleton"})
        );
    }

    #[test]
    fn every_browser_surface_uses_the_same_user_agent() {
        let profile = browser();
        let ua = profile.user_agent();
        assert_eq!(ua, CHROME_159);
        let ClientProfile::Browser(fingerprint) = &profile else {
            unreachable!()
        };
        assert_eq!(fingerprint.user_agent(), ua);
        assert_eq!(profile.identify_properties()["browser_user_agent"], ua);
        assert_eq!(
            profile.identify_properties()["browser_version"],
            "159.0.0.0"
        );
        assert_eq!(
            header(&profile.gateway_handshake_headers(), "user-agent"),
            Some(ua.as_str())
        );

        let chrome_160 = CHROME_159.replace("159", "160");
        let newer = BrowserFingerprint::new(&chrome_160, 1, "ja", "UTC", fixed_launch()).unwrap();
        let newer = ClientProfile::Browser(newer);
        assert_eq!(newer.user_agent(), chrome_160);
        assert_eq!(newer.identify_properties()["browser_version"], "160.0.0.0");
        assert_eq!(
            newer.identify_properties()["browser_user_agent"],
            chrome_160
        );
    }

    #[test]
    fn browser_rest_headers_follow_the_web_client() {
        let profile = browser();
        let headers = profile.rest_headers();
        let names: Vec<_> = headers.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            [
                "x-super-properties",
                "x-discord-locale",
                "x-discord-timezone",
                "x-debug-options",
                "accept-language",
                "referer",
                "sec-ch-ua",
                "sec-ch-ua-mobile",
                "sec-ch-ua-platform",
                "sec-fetch-dest",
                "sec-fetch-mode",
                "sec-fetch-site"
            ]
        );
        assert_eq!(header(&headers, "accept-language"), Some("en-US,en;q=0.9"));
        assert_eq!(
            header(&headers, "referer"),
            Some("https://discord.com/channels/@me")
        );
        assert_eq!(header(&headers, "sec-fetch-dest"), Some("empty"));
        assert_eq!(header(&headers, "sec-fetch-mode"), Some("cors"));
        assert_eq!(header(&headers, "sec-fetch-site"), Some("same-origin"));
        assert_eq!(header(&headers, "sec-ch-ua-mobile"), Some("?0"));
        assert_eq!(header(&headers, "sec-ch-ua-platform"), Some("\"Linux\""));
        assert_eq!(header(&headers, "x-discord-locale"), Some("en-US"));
        assert_eq!(header(&headers, "x-discord-timezone"), Some("Asia/Tokyo"));
        assert_eq!(
            header(&headers, "x-debug-options"),
            Some("bugReporterEnabled")
        );
    }

    #[test]
    fn accept_language_is_the_locale_then_its_language() {
        for (locale, expected) in [
            ("en-US", "en-US,en;q=0.9"),
            ("zh-TW", "zh-TW,zh;q=0.9"),
            ("es-419", "es-419,es;q=0.9"),
            ("ja", "ja"),
        ] {
            let fingerprint =
                BrowserFingerprint::new(CHROME_159, 1, locale, "UTC", fixed_launch()).unwrap();
            let profile = ClientProfile::Browser(fingerprint);
            assert_eq!(
                header(&profile.rest_headers(), "accept-language"),
                Some(expected)
            );
            assert_eq!(
                header(&profile.gateway_handshake_headers(), "accept-language"),
                Some(expected)
            );
            assert_eq!(
                header(&profile.rest_headers(), "x-discord-locale"),
                Some(locale)
            );
        }
    }

    #[test]
    fn browser_gateway_handshake_and_identify() {
        let profile = browser();
        assert_eq!(profile.name(), "browser");
        assert_eq!(
            profile.gateway_handshake_headers(),
            [
                ("user-agent", CHROME_159.to_string()),
                ("origin", "https://discord.com".to_string()),
                ("pragma", "no-cache".to_string()),
                ("cache-control", "no-cache".to_string()),
                ("accept-language", "en-US,en;q=0.9".to_string()),
                ("accept-encoding", "gzip, deflate, br, zstd".to_string())
            ]
        );
        assert_eq!(
            profile.gateway_url(),
            "wss://gateway.discord.gg/?encoding=json&v=9"
        );
        assert_eq!(profile.capabilities(), 1_734_653);
        assert_eq!(
            profile.identify_presence(),
            Some(json!({"status":"unknown","since":0,"activities":[],"afk":true}))
        );
    }

    #[test]
    fn edge_on_linux_reports_itself_as_edge_with_one_version() {
        for major in [120, 159, 300] {
            let ua = edge_ua(major);
            let profile = ClientProfile::Browser(
                BrowserFingerprint::new(&ua, 1, "en-US", "UTC", fixed_launch()).unwrap(),
            );
            assert_eq!(profile.user_agent(), ua);
            let properties: Value =
                serde_json::from_str(&decoded_super_properties(&profile)).unwrap();
            assert_eq!(properties["os"], "Linux");
            assert_eq!(properties["browser"], "Edge");
            assert_eq!(properties["browser_user_agent"], ua);
            assert_eq!(properties["browser_version"], format!("{major}.0.0.0"));
            assert_eq!(profile.identify_properties()["browser"], "Edge");
            assert_eq!(
                header(&profile.gateway_handshake_headers(), "user-agent"),
                Some(ua.as_str())
            );
        }
        let chrome = BrowserFingerprint::new(&chrome_ua(159), 1, "en-US", "UTC", fixed_launch());
        let chrome = ClientProfile::Browser(chrome.unwrap());
        assert_eq!(chrome.identify_properties()["browser"], "Chrome");
    }

    fn sec_ch_ua(user_agent: &str) -> String {
        let profile = ClientProfile::Browser(
            BrowserFingerprint::new(user_agent, 1, "en-US", "UTC", fixed_launch()).unwrap(),
        );
        header(&profile.rest_headers(), "sec-ch-ua")
            .unwrap()
            .to_string()
    }

    #[test]
    fn edge_names_itself_three_ways_from_one_user_agent_token() {
        let profile = ClientProfile::Browser(
            BrowserFingerprint::new(&edge_ua(159), 1, "en-US", "UTC", fixed_launch()).unwrap(),
        );
        assert!(profile.user_agent().ends_with(" Edg/159.0.0.0"));
        assert_eq!(profile.identify_properties()["browser"], "Edge");
        assert!(sec_ch_ua(&edge_ua(159)).contains(r#""Microsoft Edge";v="159""#));
        assert!(!sec_ch_ua(&edge_ua(159)).contains("Google Chrome"));

        let chrome = chrome_ua(159);
        assert!(!chrome.contains("Edg/"));
        assert!(sec_ch_ua(&chrome).contains(r#""Google Chrome";v="159""#));
        assert!(!sec_ch_ua(&chrome).contains("Microsoft Edge"));
    }

    #[test]
    fn sec_ch_ua_follows_chromiums_grease_permutation() {
        // Edge 120 is Microsoft's published example and Edge 159 the derived
        // default (docs/client-profile-evidence.md §4.4). The Chrome 124 and
        // 131 values are commonly observed real headers, not re-fetched here.
        assert_eq!(
            sec_ch_ua(&edge_ua(120)),
            r#""Not_A Brand";v="8", "Chromium";v="120", "Microsoft Edge";v="120""#
        );
        assert_eq!(
            sec_ch_ua(&chrome_ua(124)),
            r#""Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99""#
        );
        assert_eq!(
            sec_ch_ua(&chrome_ua(131)),
            r#""Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24""#
        );
        assert_eq!(
            sec_ch_ua(&edge_ua(159)),
            r#""Microsoft Edge";v="159", "Not/A)Brand";v="8", "Chromium";v="159""#
        );
        // Evidence §2.4's derived Chrome 159 value.
        assert_eq!(
            sec_ch_ua(&chrome_ua(159)),
            r#""Google Chrome";v="159", "Not/A)Brand";v="8", "Chromium";v="159""#
        );
    }

    #[test]
    fn edge_user_agents_must_be_reduced_and_agree_with_chromium() {
        let rejected = [
            format!("{} Edg/158.0.0.0", chrome_ua(159)),
            format!("{} Edg/159.0.4402.55", chrome_ua(159)),
            format!("{} Edg/", chrome_ua(159)),
            format!("{} ", edge_ua(159)),
            format!("{} Extra/1", edge_ua(159)),
            format!("{} OPR/159.0.0.0", chrome_ua(159)),
            edge_ua(159).replace("X11; Linux x86_64", "Windows NT 10.0; Win64; x64"),
        ];
        for ua in rejected {
            assert_eq!(
                BrowserFingerprint::new(&ua, 1, "en-US", "UTC", fixed_launch()),
                Err(ClientProfileError::UnsupportedUserAgent),
                "{ua}"
            );
        }
    }

    #[test]
    fn user_agents_other_than_reduced_chrome_on_linux_are_rejected() {
        let rejected = [
            "",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64; rv:162.0) Gecko/20100101 Firefox/162.0",
            "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Mobile Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.7000.1 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/0.0.0.0 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/0159.0.0.0 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/+159.0.0.0 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/.0.0.0 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/99999.0.0.0 Safari/537.36",
        ];
        for ua in rejected {
            assert_eq!(
                BrowserFingerprint::new(ua, 1, "en-US", "UTC", fixed_launch()),
                Err(ClientProfileError::UnsupportedUserAgent),
                "{ua}"
            );
        }
    }

    #[test]
    fn build_number_locale_and_timezone_are_validated() {
        let build = |n| BrowserFingerprint::new(CHROME_159, n, "en-US", "UTC", fixed_launch());
        assert_eq!(build(0), Err(ClientProfileError::InvalidBuildNumber));
        assert!(build(1).is_ok());

        let locale = |l| BrowserFingerprint::new(CHROME_159, 1, l, "UTC", fixed_launch());
        for valid in ["en-US", "ja", "zh-CN", "es-419", "pt-BR"] {
            assert!(locale(valid).is_ok(), "{valid}");
        }
        for invalid in [
            "",
            "e",
            "en_US",
            "en-",
            "-US",
            "en US",
            "en-US\r\nX: y",
            "1a",
        ] {
            assert_eq!(
                locale(invalid),
                Err(ClientProfileError::InvalidLocale),
                "{invalid:?}"
            );
        }
        assert_eq!(
            locale(&"a".repeat(36)),
            Err(ClientProfileError::InvalidLocale)
        );

        let zone = |z| BrowserFingerprint::new(CHROME_159, 1, "en-US", z, fixed_launch());
        for valid in [
            "UTC",
            "Asia/Tokyo",
            "America/Argentina/Buenos_Aires",
            "Etc/GMT+9",
            "Etc/GMT-14",
        ] {
            assert!(zone(valid).is_ok(), "{valid}");
        }
        for invalid in [
            "",
            "/UTC",
            "Asia/",
            "Asia//Tokyo",
            "../etc",
            "Asia/Tokyo\n",
            "A B",
        ] {
            assert_eq!(
                zone(invalid),
                Err(ClientProfileError::InvalidTimezone),
                "{invalid:?}"
            );
        }
        assert_eq!(
            zone(&"a".repeat(65)),
            Err(ClientProfileError::InvalidTimezone)
        );
    }

    #[test]
    fn launch_signature_clears_the_client_mod_bits() {
        let launch = fixed_launch();
        assert_eq!(
            launch.launch_signature.to_string(),
            "ff7fefef-f7ef-f7ff-df7e-ffbffefff7ff"
        );
        let generated = LaunchIds::generate();
        assert_eq!(
            generated.launch_signature.as_u128() & LAUNCH_SIGNATURE_CLIENT_MOD_BITS,
            0
        );
        assert_ne!(
            generated.client_launch_id,
            generated.client_heartbeat_session_id
        );
        assert_ne!(generated, LaunchIds::generate());
    }
}
