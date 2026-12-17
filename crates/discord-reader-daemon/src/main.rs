//! `discord-reader-daemon` — the only process that holds a Discord credential.
//!
//! Responsibilities:
//! * read-only Discord REST access (GET only, allowlisted endpoints),
//! * rate limit handling,
//! * lazy SQLite caching + FTS index maintenance,
//! * read-only JSON-Lines RPC over a Unix domain socket.
//!
//! The credential is loaded from a file (Docker secret / systemd credential)
//! and lives only in memory. It is never logged, never written to SQLite, and
//! never returned over RPC.
#![deny(clippy::disallowed_methods)]

use std::{io::IsTerminal, path::PathBuf, process::ExitCode, sync::Arc, time::Duration};

use anyhow::Context;
use discord_api::gateway_session::SessionConfig;
#[cfg(feature = "chromium-transport")]
use discord_api::{
    AcceptLanguage, ChromiumTransportConfig, CookieSeed, InstallationId, MAX_COOKIE_SEED_BYTES,
};
use discord_api::{
    BrowserFingerprint, ClientProfile, ClientProfileError, DiscordClient, DiscordClientConfig,
    HttpTransportConfig, HttpTransportKind, LaunchIds, RequestBudget, RequestBudgetConfig, Token,
    TokenKind, HTTP_TRANSPORT_ENV,
};
use discord_reader_daemon::gateway_holds::{run_holds_command, HoldsCommand, OperatorHold};
use discord_reader_daemon::{
    recorded_live_at, rpc, token_fingerprint, DaemonApi, GatewayMode, GatewayObservation,
    LiveAccount, MentionsInbox, StoreSessionLedger, ThreadDiscovery, TrafficPolicy, WriterHandle,
};
use discord_store::Store;
use tracing::{info, warn, Level};
use tracing_subscriber::{
    filter::{FilterExt, Targets},
    layer::Filter,
    registry::LookupSpan,
    EnvFilter,
};

const DEFAULT_SOCKET: &str = "/run/discord-reader/reader.sock";
const DEFAULT_DATABASE: &str = "/data/discord.sqlite3";
const RPC_DEADLINE_ENV: &str = "DISCORD_READER_RPC_DEADLINE_SECS";

const CLIENT_PROFILE_ENV: &str = "DISCORD_CLIENT_PROFILE";
const CLIENT_BUILD_NUMBER_ENV: &str = "DISCORD_CLIENT_BUILD_NUMBER";
const BROWSER_USER_AGENT_ENV: &str = "DISCORD_BROWSER_USER_AGENT";
const CLIENT_LOCALE_ENV: &str = "DISCORD_CLIENT_LOCALE";
const CLIENT_TIMEZONE_ENV: &str = "DISCORD_CLIENT_TIMEZONE";
const ACCEPT_LANGUAGE_ENV: &str = "DISCORD_ACCEPT_LANGUAGE";
const INSTALLATION_ID_ENV: &str = "DISCORD_INSTALLATION_ID";
const COOKIES_FILE_ENV: &str = "DISCORD_COOKIES_FILE";
const GATEWAY_OBSERVATION_ENV: &str = "DISCORD_GATEWAY_OBSERVATION";
const THREAD_DISCOVERY_ENV: &str = "DISCORD_THREAD_DISCOVERY";
const INVENTORY_REFRESH_INTERVAL_ENV: &str = "DISCORD_INVENTORY_REFRESH_INTERVAL";
const MENTIONS_INBOX_ENV: &str = "DISCORD_MENTIONS_INBOX";

// Browser profile defaults: the Discord web client in Microsoft Edge stable on
// Linux, the operator's login browser, captured 2026-12-11 (UTC). Edge
// 159.0.4402.55 for Linux was published 2026-12-10 (Microsoft's Edge update
// feed); its reduced UA reports 159.0.0.0. 692354 is `BUILD_NUMBER` in
// https://discord.com/login. See docs/client-profile-evidence.md §2.1 and §4.4.
// Both go stale: override them with DISCORD_BROWSER_USER_AGENT and
// DISCORD_CLIENT_BUILD_NUMBER. The UA alone decides `browser`,
// `browser_version` and `Sec-CH-UA`.
/// The most REST requests the daemon sends, whoever asks: a person opening a
/// few channels in a row, then a request every four seconds at most, and 180
/// an hour sustained (both buckets start full: about 25 in any minute, at most
/// about 360 in any hour). Background jobs leave 3 of the burst and 30 of the
/// hour to tool calls. See docs/traffic-policy.md.
const REQUEST_BUDGET: RequestBudgetConfig = RequestBudgetConfig {
    burst: 10,
    per_minute: 15,
    per_hour: 180,
    background_burst_reserve: 3,
    background_hour_reserve: 30,
};

const DEFAULT_BROWSER_USER_AGENT: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0";
const DEFAULT_CLIENT_BUILD_NUMBER: u32 = 692_354;
// Deployment-specific (docs/client-profile-evidence.md §4.2): set them to match
// the browser used to log in.
const DEFAULT_CLIENT_LOCALE: &str = "en-US";
const DEFAULT_CLIENT_TIMEZONE: &str = "UTC";

#[derive(Debug)]
struct Options {
    socket: PathBuf,
    database: PathBuf,
    healthcheck: bool,
    /// Run `gateway-holds` over the database instead of the daemon.
    gateway_holds: Option<HoldsCommand>,
}

fn usage() -> String {
    format!(
        "discord-reader-daemon {}\n\
         \n\
         Usage: discord-reader-daemon [OPTIONS]\n\
                discord-reader-daemon [--database <PATH>] gateway-holds list\n\
                discord-reader-daemon [--database <PATH>] gateway-holds clear --hold <HOLD>\n\
         \n\
         gateway-holds lists or clears the Gateway holds the database keeps; HOLD is\n\
         required_action, credential_rejected or identify_without_ready. Stop the\n\
         daemon first; it refuses while a persistent session holds the database.\n\
         \n\
         Options:\n\
           --socket <PATH>     Unix socket path (env: DISCORD_READER_SOCKET, default: {DEFAULT_SOCKET})\n\
           --database <PATH>   SQLite cache path  (env: DATABASE_URL, default: {DEFAULT_DATABASE})\n\
           --healthcheck       Ping the running daemon over the socket and exit\n\
           --help              Show this help\n\
           --version           Show version\n\
         \n\
         Credential sources (checked in order):\n\
           1. DISCORD_TOKEN_FILE        path to a file containing the token\n\
           2. $CREDENTIALS_DIRECTORY/discord-token   (systemd LoadCredential)\n\
           3. DISCORD_TOKEN             environment variable (development only)\n\
         \n\
         Client profile (how the daemon presents itself to Discord):\n\
           {CLIENT_PROFILE_ENV}        reader (default) or browser\n\
           {CLIENT_BUILD_NUMBER_ENV}   browser: web client build (default: {DEFAULT_CLIENT_BUILD_NUMBER})\n\
           {BROWSER_USER_AGENT_ENV}    browser: Edge or Chrome on Linux User-Agent (default: Edge 159)\n\
           {CLIENT_LOCALE_ENV}         browser: locale (default: {DEFAULT_CLIENT_LOCALE})\n\
           {CLIENT_TIMEZONE_ENV}       browser: IANA time zone (default: {DEFAULT_CLIENT_TIMEZONE})\n\
         \n\
         HTTP transport:\n\
           {HTTP_TRANSPORT_ENV}       rustls (default) or chromium (requires browser profile,\n\
                                       gateway disabled, and chromium-transport build feature)\n\
           {ACCEPT_LANGUAGE_ENV}      chromium: explicit Accept-Language header override\n\
           {COOKIES_FILE_ENV}         chromium: optional secret file seeding discord.com cookies\n\
         \n\
         Gateway:\n\
           {GATEWAY_OBSERVATION_ENV}   on_demand (default; also `enabled`): get_read_state(refresh=true)\n\
                                       opens one short session; disabled: never open a session;\n\
                                       persistent: one long-lived session per process (user token only)\n\
         \n\
         Traffic:\n\
           {THREAD_DISCOVERY_ENV}      off (default) or on (account sync crawls thread parents)\n\
           {INVENTORY_REFRESH_INTERVAL_ENV}  guild/channel/DM inventory refresh interval:\n\
                                       <n>[s|m|h|d], plain <n> is seconds (default: 24h)\n",
        env!("CARGO_PKG_VERSION")
    )
}

fn parse_args() -> anyhow::Result<Options> {
    parse_args_from(std::env::args().skip(1))
}

fn parse_args_from<I: Iterator<Item = String>>(args: I) -> anyhow::Result<Options> {
    let mut socket = std::env::var("DISCORD_READER_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(DEFAULT_SOCKET));
    let mut database = std::env::var("DATABASE_URL")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(DEFAULT_DATABASE));
    let mut healthcheck = false;
    let mut holds_action = None;
    let mut hold = None;

    let mut args = args;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--socket" => {
                socket = PathBuf::from(args.next().context("--socket requires a value")?);
            }
            "--database" => {
                database = PathBuf::from(args.next().context("--database requires a value")?);
            }
            "--healthcheck" => healthcheck = true,
            "gateway-holds" => {
                holds_action = Some(
                    args.next()
                        .context("gateway-holds requires list or clear")?,
                );
            }
            "--hold" => {
                let name = args.next().context("--hold requires a value")?;
                hold = Some(name.parse::<OperatorHold>()?);
            }
            "--help" | "-h" => {
                print!("{}", usage());
                std::process::exit(0);
            }
            "--version" | "-V" => {
                println!("discord-reader-daemon {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            other => anyhow::bail!("unknown argument: {other}\n\n{}", usage()),
        }
    }

    let gateway_holds = match (holds_action.as_deref(), hold) {
        (None, None) => None,
        (Some("list"), None) => Some(HoldsCommand::List),
        (Some("clear"), Some(hold)) => Some(HoldsCommand::Clear(hold)),
        (Some("clear"), None) => anyhow::bail!("gateway-holds clear requires --hold <HOLD>"),
        (Some("list"), Some(_)) | (None, Some(_)) => {
            anyhow::bail!("--hold goes with gateway-holds clear")
        }
        (Some(other), _) => {
            anyhow::bail!("gateway-holds: unknown action {other:?}; expected list or clear")
        }
    };
    Ok(Options {
        socket,
        database,
        healthcheck,
        gateway_holds,
    })
}

/// Load the Discord credential.
///
/// Order:
/// 1. `DISCORD_TOKEN_FILE` — file path (Docker secret, explicit override),
/// 2. `$CREDENTIALS_DIRECTORY/discord-token` — systemd `LoadCredential=`,
/// 3. `DISCORD_TOKEN` — environment variable, development only.
///
/// The returned string is the only copy of the credential kept in the process;
/// the second value names where it came from and is safe to log.
fn load_credential() -> anyhow::Result<(String, &'static str)> {
    if let Ok(path) = std::env::var("DISCORD_TOKEN_FILE") {
        let raw = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read DISCORD_TOKEN_FILE ({path})"))?;
        return Ok((raw, "token-file"));
    }

    if let Ok(dir) = std::env::var("CREDENTIALS_DIRECTORY") {
        let path = PathBuf::from(dir).join("discord-token");
        if path.exists() {
            let raw = std::fs::read_to_string(&path)
                .context("failed to read systemd credential discord-token")?;
            return Ok((raw, "systemd-credential"));
        }
    }

    if let Ok(raw) = std::env::var("DISCORD_TOKEN") {
        warn!(
            "loaded discord credential from the DISCORD_TOKEN environment variable; \
             prefer DISCORD_TOKEN_FILE or systemd credentials in production"
        );
        return Ok((raw, "environment"));
    }

    anyhow::bail!(
        "no discord credential found: set DISCORD_TOKEN_FILE, \
         configure systemd LoadCredential=discord-token, or (development only) DISCORD_TOKEN"
    )
}

/// Transport crates whose debug/trace output can carry Gateway frames (the
/// Identify payload holds the token), request headers or response bodies.
const TRANSPORT_LOG_CAPS: [(&str, Level); 9] = [
    ("tungstenite", Level::WARN),
    ("tokio_tungstenite", Level::WARN),
    ("hyper", Level::WARN),
    ("hyper_util", Level::WARN),
    ("h2", Level::WARN),
    ("reqwest", Level::WARN),
    ("wreq", Level::WARN),
    ("wreq_proto", Level::WARN),
    ("http2", Level::WARN),
];

/// `RUST_LOG` filter (default `info`), capped by [`TRANSPORT_LOG_CAPS`].
///
/// The cap is a separate filter rather than extra `EnvFilter` directives, so
/// no `RUST_LOG` directive (a more specific module path or a span filter)
/// can re-enable those targets.
fn log_filter<S>(rust_log: Option<&str>) -> impl Filter<S>
where
    S: tracing::Subscriber + for<'span> LookupSpan<'span>,
{
    let requested = rust_log
        .and_then(|value| EnvFilter::try_new(value).ok())
        .unwrap_or_else(|| EnvFilter::new("info"));
    let cap = Targets::new()
        .with_default(Level::TRACE)
        .with_targets(TRANSPORT_LOG_CAPS);
    requested.and(cap)
}

fn init_tracing() {
    use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, Layer};
    let filter = log_filter(std::env::var("RUST_LOG").ok().as_deref());
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_target(false)
                .with_ansi(std::io::stdout().is_terminal())
                .with_filter(filter),
        )
        .init();
}

/// Daemon-side budget per RPC; invalid values fall back to the default.
fn rpc_deadline(raw: Option<&str>) -> Duration {
    let default = rpc::ServerConfig::DEFAULT_RPC_DEADLINE;
    let Some(raw) = raw else { return default };
    match raw.trim().parse::<u64>() {
        Ok(secs) if secs > 0 => Duration::from_secs(secs),
        _ => {
            warn!(
                variable = RPC_DEADLINE_ENV,
                default_secs = default.as_secs(),
                "ignoring invalid rpc deadline; expected a positive number of seconds"
            );
            default
        }
    }
}

/// The client profile the environment selects. Every browser setting is
/// validated here, so a bad value fails startup.
fn client_profile(
    env: impl Fn(&str) -> Option<String>,
    token_kind: TokenKind,
) -> anyhow::Result<ClientProfile> {
    let setting = |name: &str| {
        env(name)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let browser_settings = [
        CLIENT_BUILD_NUMBER_ENV,
        BROWSER_USER_AGENT_ENV,
        CLIENT_LOCALE_ENV,
        CLIENT_TIMEZONE_ENV,
    ];
    match setting(CLIENT_PROFILE_ENV)
        .map(|value| value.to_ascii_lowercase())
        .as_deref()
    {
        None | Some("reader") => {
            let ignored: Vec<_> = browser_settings
                .into_iter()
                .filter(|name| setting(name).is_some())
                .collect();
            if !ignored.is_empty() {
                warn!(
                    ?ignored,
                    "the reader client profile ignores browser settings"
                );
            }
            Ok(ClientProfile::Reader)
        }
        Some("browser") => {
            anyhow::ensure!(
                token_kind == TokenKind::User,
                "{CLIENT_PROFILE_ENV}=browser requires DISCORD_TOKEN_KIND=user"
            );
            let build_number = match setting(CLIENT_BUILD_NUMBER_ENV) {
                None => DEFAULT_CLIENT_BUILD_NUMBER,
                Some(raw) => raw.parse().with_context(|| {
                    format!("{CLIENT_BUILD_NUMBER_ENV} must be a positive integer, got {raw:?}")
                })?,
            };
            let user_agent = setting(BROWSER_USER_AGENT_ENV)
                .unwrap_or_else(|| DEFAULT_BROWSER_USER_AGENT.to_string());
            let locale =
                setting(CLIENT_LOCALE_ENV).unwrap_or_else(|| DEFAULT_CLIENT_LOCALE.to_string());
            let timezone =
                setting(CLIENT_TIMEZONE_ENV).unwrap_or_else(|| DEFAULT_CLIENT_TIMEZONE.to_string());
            BrowserFingerprint::new(
                &user_agent,
                build_number,
                &locale,
                &timezone,
                LaunchIds::generate(),
            )
            .map(ClientProfile::Browser)
            .map_err(|error| {
                let variable = match error {
                    ClientProfileError::UnsupportedUserAgent => BROWSER_USER_AGENT_ENV,
                    ClientProfileError::InvalidBuildNumber => CLIENT_BUILD_NUMBER_ENV,
                    ClientProfileError::InvalidLocale => CLIENT_LOCALE_ENV,
                    ClientProfileError::InvalidTimezone => CLIENT_TIMEZONE_ENV,
                };
                anyhow::anyhow!("invalid {variable}: {error}")
            })
        }
        Some(other) => {
            anyhow::bail!("{CLIENT_PROFILE_ENV} must be `reader` or `browser`, got {other:?}")
        }
    }
}

/// How the daemon may use the Discord Gateway. Unset or empty means
/// `on_demand`, and `enabled` is its alias; `persistent` needs a user token.
/// Any other value fails startup naming the variable.
fn gateway_observation(
    env: impl Fn(&str) -> Option<String>,
    token_kind: TokenKind,
) -> anyhow::Result<GatewayMode> {
    let setting = env(GATEWAY_OBSERVATION_ENV)
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty());
    match setting.as_deref() {
        None | Some("on_demand") | Some("enabled") => Ok(GatewayMode::OnDemand),
        Some("disabled") => Ok(GatewayMode::Disabled),
        Some("persistent") if token_kind == TokenKind::User => Ok(GatewayMode::Persistent),
        Some("persistent") => anyhow::bail!(
            "{GATEWAY_OBSERVATION_ENV}=persistent requires DISCORD_TOKEN_KIND=user"
        ),
        Some(other) => anyhow::bail!(
            "{GATEWAY_OBSERVATION_ENV} must be `on_demand`, `disabled` or `persistent`, got {other:?}"
        ),
    }
}

/// The daemon's traffic policy. Unset or empty variables take their
/// defaults; an invalid value fails startup naming its variable.
fn traffic_policy(env: impl Fn(&str) -> Option<String>) -> anyhow::Result<TrafficPolicy> {
    let setting = |name: &str| {
        env(name)
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty())
    };
    let thread_discovery = match setting(THREAD_DISCOVERY_ENV).as_deref() {
        None | Some("off") => ThreadDiscovery::Off,
        Some("on") => ThreadDiscovery::On,
        Some(other) => {
            anyhow::bail!("{THREAD_DISCOVERY_ENV} must be `off` or `on`, got {other:?}")
        }
    };
    let mentions_inbox = match setting(MENTIONS_INBOX_ENV).as_deref() {
        None | Some("on") => MentionsInbox::On,
        Some("off") => MentionsInbox::Off,
        Some(other) => {
            anyhow::bail!("{MENTIONS_INBOX_ENV} must be `on` or `off`, got {other:?}")
        }
    };
    let inventory_refresh_interval = match setting(INVENTORY_REFRESH_INTERVAL_ENV) {
        None => TrafficPolicy::default().inventory_refresh_interval,
        Some(value) => refresh_interval(&value).ok_or_else(|| {
            anyhow::anyhow!(
                "{INVENTORY_REFRESH_INTERVAL_ENV} must be a positive <n>[s|m|h|d] of at most 365d, got {value:?}"
            )
        })?,
    };
    Ok(TrafficPolicy {
        thread_discovery,
        mentions_inbox,
        inventory_refresh_interval,
    })
}

/// `<n>`, `<n>s`, `<n>m`, `<n>h` or `<n>d`, positive and at most 365 days.
fn refresh_interval(value: &str) -> Option<Duration> {
    let (digits, unit) = match value.find(|c: char| !c.is_ascii_digit()) {
        Some(at) => value.split_at(at),
        None => (value, "s"),
    };
    let unit_seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        _ => return None,
    };
    let seconds = digits.parse::<u64>().ok()?.checked_mul(unit_seconds)?;
    (1..=365 * 86_400)
        .contains(&seconds)
        .then(|| Duration::from_secs(seconds))
}

/// The HTTP transport stack the environment selects, validated against the
/// active client profile, Gateway mode, and compiled feature set.
fn http_transport(
    env: impl Fn(&str) -> Option<String>,
    profile: &ClientProfile,
    gateway: GatewayMode,
) -> anyhow::Result<HttpTransportConfig> {
    let setting = |name: &str| {
        env(name)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let kind = HttpTransportKind::from_env_value(setting(HTTP_TRANSPORT_ENV).as_deref())
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;

    match kind {
        HttpTransportKind::Rustls => {
            if setting(COOKIES_FILE_ENV).is_some() {
                anyhow::bail!("{COOKIES_FILE_ENV} requires {HTTP_TRANSPORT_ENV}=chromium");
            }
            if setting(ACCEPT_LANGUAGE_ENV).is_some() {
                anyhow::bail!(
                    "{ACCEPT_LANGUAGE_ENV} requires {HTTP_TRANSPORT_ENV}=chromium and {CLIENT_PROFILE_ENV}=browser"
                );
            }
            if setting(INSTALLATION_ID_ENV).is_some() {
                anyhow::bail!(
                    "{INSTALLATION_ID_ENV} requires {HTTP_TRANSPORT_ENV}=chromium and {CLIENT_PROFILE_ENV}=browser"
                );
            }
            Ok(HttpTransportConfig::Rustls)
        }
        HttpTransportKind::Chromium => {
            anyhow::ensure!(
                matches!(profile, ClientProfile::Browser(_)),
                "{HTTP_TRANSPORT_ENV}=chromium requires {CLIENT_PROFILE_ENV}=browser"
            );
            anyhow::ensure!(
                gateway == GatewayMode::Disabled,
                "{HTTP_TRANSPORT_ENV}=chromium requires {GATEWAY_OBSERVATION_ENV}=disabled"
            );
            #[cfg(not(feature = "chromium-transport"))]
            {
                anyhow::bail!(
                    "{HTTP_TRANSPORT_ENV}=chromium requires building with the `chromium-transport` feature"
                );
            }
            #[cfg(feature = "chromium-transport")]
            {
                let accept_language = match env(ACCEPT_LANGUAGE_ENV).filter(|v| !v.is_empty()) {
                    None => None,
                    Some(raw) => Some(AcceptLanguage::parse(&raw).map_err(|_| {
                        anyhow::anyhow!(
                            "invalid {ACCEPT_LANGUAGE_ENV}: must be non-empty printable ASCII without control characters"
                        )
                    })?),
                };
                let installation_id = match env(INSTALLATION_ID_ENV).filter(|v| !v.is_empty()) {
                    None => None,
                    Some(raw) => Some(InstallationId::parse(&raw).map_err(|_| {
                        anyhow::anyhow!(
                            "invalid {INSTALLATION_ID_ENV}: must be non-empty ASCII token characters (alphanumeric, `.`, `_`, `-`)"
                        )
                    })?),
                };
                let cookie_seed = match setting(COOKIES_FILE_ENV) {
                    None => None,
                    Some(path) => Some(read_cookie_seed_file(&path)?),
                };
                Ok(HttpTransportConfig::Chromium(ChromiumTransportConfig {
                    accept_language,
                    installation_id,
                    cookie_seed,
                }))
            }
        }
    }
}

/// Read and parse `DISCORD_COOKIES_FILE` with strict file-type and size bounds
/// (regular non-symlink file, non-empty, <= 16 KiB). Never echoes file bytes or
/// parser details in error messages.
#[cfg(feature = "chromium-transport")]
fn read_cookie_seed_file(path: &str) -> anyhow::Result<CookieSeed> {
    use std::io::Read;

    let sym_meta = std::fs::symlink_metadata(path)
        .map_err(|_| anyhow::anyhow!("failed to read {COOKIES_FILE_ENV}"))?;
    if sym_meta.file_type().is_symlink() || !sym_meta.file_type().is_file() {
        anyhow::bail!("invalid {COOKIES_FILE_ENV}: must be a regular file");
    }
    if sym_meta.len() == 0 || sym_meta.len() > MAX_COOKIE_SEED_BYTES as u64 {
        anyhow::bail!("invalid {COOKIES_FILE_ENV}: malformed cookie seed");
    }

    let file = std::fs::File::open(path)
        .map_err(|_| anyhow::anyhow!("failed to read {COOKIES_FILE_ENV}"))?;
    let meta = file
        .metadata()
        .map_err(|_| anyhow::anyhow!("failed to read {COOKIES_FILE_ENV}"))?;
    if !meta.file_type().is_file() {
        anyhow::bail!("invalid {COOKIES_FILE_ENV}: must be a regular file");
    }

    let mut buf = Vec::new();
    file.take((MAX_COOKIE_SEED_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|_| anyhow::anyhow!("failed to read {COOKIES_FILE_ENV}"))?;
    if buf.is_empty() || buf.len() > MAX_COOKIE_SEED_BYTES {
        anyhow::bail!("invalid {COOKIES_FILE_ENV}: malformed cookie seed");
    }
    let raw = String::from_utf8(buf)
        .map_err(|_| anyhow::anyhow!("invalid {COOKIES_FILE_ENV}: malformed cookie seed"))?;
    CookieSeed::parse(&raw)
        .map_err(|_| anyhow::anyhow!("invalid {COOKIES_FILE_ENV}: malformed cookie seed"))
}

/// Everything the daemon runs with, except the credential and one-time seed.
struct RuntimeConfig {
    token_kind: TokenKind,
    client_profile: ClientProfile,
    http_transport: HttpTransportKind,
    cookies_seeded: bool,
    installation_id_set: bool,
    credential_source: &'static str,
    max_concurrent_requests: usize,
    gateway_observation: GatewayMode,
    traffic: TrafficPolicy,
    server: rpc::ServerConfig,
}

fn log_startup(options: &Options, config: &RuntimeConfig) {
    info!(
        version = env!("CARGO_PKG_VERSION"),
        token_kind = ?config.token_kind,
        client_profile = config.client_profile.name(),
        http_transport = config.http_transport.name(),
        cookies_seeded = config.cookies_seeded,
        installation_id_set = config.installation_id_set,
        credential_source = config.credential_source,
        max_concurrent_requests = config.max_concurrent_requests,
        gateway_observation = config.gateway_observation.name(),
        thread_discovery = config.traffic.thread_discovery.name(),
        mentions_inbox = config.traffic.mentions_inbox.name(),
        inventory_refresh_interval_secs = config.traffic.inventory_refresh_interval.as_secs(),
        database = %options.database.display(),
        socket = %options.socket.display(),
        rpc_deadline_secs = config.server.rpc_deadline.as_secs_f64(),
        request_budget_burst = REQUEST_BUDGET.burst,
        request_budget_per_minute = REQUEST_BUDGET.per_minute,
        request_budget_per_hour = REQUEST_BUDGET.per_hour,
        "starting discord-reader-daemon"
    );
    if let ClientProfile::Browser(fingerprint) = &config.client_profile {
        info!(
            client_profile = config.client_profile.name(),
            browser = fingerprint.browser(),
            browser_user_agent = %fingerprint.user_agent(),
            client_build_number = fingerprint.client_build_number(),
            client_locale = fingerprint.locale(),
            client_timezone = fingerprint.timezone(),
            "presenting as the Discord web client in a browser on Linux"
        );
    }
}

async fn run_healthcheck(socket: &std::path::Path) -> ExitCode {
    match rpc_healthcheck(socket).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("healthcheck failed: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn rpc_healthcheck(socket: &std::path::Path) -> anyhow::Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let stream = tokio::net::UnixStream::connect(socket)
        .await
        .with_context(|| format!("cannot connect to {}", socket.display()))?;
    let (read_half, mut write_half) = stream.into_split();
    let mut lines = BufReader::new(read_half).lines();

    let request = serde_json::json!({"id": 1, "method": "ping", "params": {}});
    let mut payload = serde_json::to_string(&request)?;
    payload.push('\n');
    write_half.write_all(payload.as_bytes()).await?;
    write_half.flush().await?;

    let line = lines
        .next_line()
        .await?
        .context("daemon closed the connection without responding")?;
    let response: rpc::RpcResponse =
        serde_json::from_str(&line).context("daemon returned invalid JSON")?;
    match (response.result, response.error) {
        (Some(result), None) if result.get("ok").and_then(|v| v.as_bool()) == Some(true) => Ok(()),
        (Some(result), None) => anyhow::bail!("unexpected ping result: {result}"),
        (_, Some(error)) => anyhow::bail!("ping failed: {error}"),
        (None, None) => anyhow::bail!("ping returned neither result nor error"),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let options = match parse_args() {
        Ok(options) => options,
        Err(error) => {
            eprintln!("error: {error:#}");
            return ExitCode::FAILURE;
        }
    };

    if options.healthcheck {
        return run_healthcheck(&options.socket).await;
    }
    if let Some(command) = options.gateway_holds {
        return match run_holds_command(&options.database, command, chrono::Utc::now()) {
            Ok(text) => {
                print!("{text}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("gateway-holds: {error}");
                ExitCode::FAILURE
            }
        };
    }

    match run(options).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %format_args!("{error:#}"), "daemon failed");
            ExitCode::FAILURE
        }
    }
}

/// The daemon's one Discord client: the configured profile, holds put on
/// record in `ledger` in every mode (a REST 401 is kept for later processes),
/// and the daemon-wide request budget. Consumes `transport` by value so any
/// one-time cookie seed is never cloned.
fn discord_client(
    token: Token,
    config: &RuntimeConfig,
    transport: HttpTransportConfig,
    ledger: Arc<StoreSessionLedger>,
) -> anyhow::Result<DiscordClient> {
    let client_config = DiscordClientConfig::new(config.token_kind, config.max_concurrent_requests)
        .with_profile(config.client_profile.clone())
        .with_transport(transport);
    Ok(DiscordClient::from_config(token, client_config)
        .map_err(|e| anyhow::anyhow!(e.to_string()))?
        .with_hold_ledger(ledger as _)
        .with_request_budget(RequestBudget::new(REQUEST_BUDGET)))
}

async fn run(options: Options) -> anyhow::Result<()> {
    let (raw_token, credential_source) = load_credential()?;
    let token = Token::new(raw_token).map_err(|e| anyhow::anyhow!(e.to_string()))?;
    // Compared with a rejection on record for ping; the hold blocks any token.
    let fingerprint = token_fingerprint(&token);
    let token_kind = match std::env::var("DISCORD_TOKEN_KIND")
        .unwrap_or_else(|_| "user".to_string())
        .to_ascii_lowercase()
        .as_str()
    {
        "bot" => TokenKind::Bot,
        _ => TokenKind::User,
    };
    let client_profile = client_profile(|name| std::env::var(name).ok(), token_kind)?;
    let gateway_observation = gateway_observation(|name| std::env::var(name).ok(), token_kind)?;
    let http_transport_cfg = http_transport(
        |name| std::env::var(name).ok(),
        &client_profile,
        gateway_observation,
    )?;
    let cookies_seeded = matches!(
        &http_transport_cfg,
        HttpTransportConfig::Chromium(c) if c.cookie_seed.is_some()
    );
    let installation_id_set = matches!(
        &http_transport_cfg,
        HttpTransportConfig::Chromium(c) if c.installation_id.is_some()
    );
    let config = RuntimeConfig {
        token_kind,
        client_profile,
        http_transport: http_transport_cfg.kind(),
        cookies_seeded,
        installation_id_set,
        credential_source,
        // The rate limiter admits at least one request at a time.
        max_concurrent_requests: std::env::var("DISCORD_MAX_CONCURRENT_REQUESTS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(4usize)
            .max(1),
        gateway_observation,
        traffic: traffic_policy(|name| std::env::var(name).ok())?,
        server: rpc::ServerConfig {
            rpc_deadline: rpc_deadline(std::env::var(RPC_DEADLINE_ENV).ok().as_deref()),
        },
    };
    log_startup(&options, &config);

    let store = Store::open(&options.database).with_context(|| {
        format!(
            "failed to open cache database {}",
            options.database.display()
        )
    })?;
    info!(database = %options.database.display(), "cache ready");
    let store = Arc::new(store);
    let ledger = Arc::new(StoreSessionLedger::new(Arc::clone(&store), fingerprint));
    let client: Arc<DiscordClient> = Arc::new(discord_client(
        token,
        &config,
        http_transport_cfg,
        Arc::clone(&ledger),
    )?);

    let listener = rpc::bind_socket(&options.socket)
        .await
        .with_context(|| format!("failed to bind {}", options.socket.display()))?;
    store.interrupt_account_jobs(&discord_store::sqlite::now_iso())?;
    store.interrupt_account_inventories(&discord_store::sqlite::now_iso())?;
    let gateway = GatewayObservation::new(config.gateway_observation);
    let holds = ledger.holds_on_record();
    if holds.required_action() {
        warn!("Discord required an action of the account; no gateway IDENTIFY and background rounds stay paused until an operator clears it");
    }
    if holds.credential_rejected() {
        warn!(
            hold_matches_current_token = ?holds.rejection_matches_current_token(),
            "a credential rejection is on record; no gateway IDENTIFY until an operator clears it"
        );
    }
    let session = gateway
        .start_session(client.as_ref(), &ledger, SessionConfig::default())
        .transpose()
        .context("failed to start the persistent gateway session")?;
    let mut api = DaemonApi::new(Arc::clone(&client), Arc::clone(&store), gateway, ledger)
        .with_traffic_policy(config.traffic);
    let mut writer = None;
    if let Some(session) = &session {
        let recorded = store
            .latest_gateway_session_record()
            .ok()
            .flatten()
            .and_then(|(user, record)| Some((user, recorded_live_at(&record)?)));
        let live = Arc::new(LiveAccount::new(
            Arc::new(session.monitor()),
            config.traffic.inventory_refresh_interval,
            recorded,
        ));
        writer = Some(WriterHandle::start(&live, Arc::clone(&store)));
        api = api.with_live_account(live);
        info!("persistent gateway session started");
    }
    let api = Arc::new(api);
    info!(socket = %options.socket.display(), "read-only rpc listening");

    let mut server = tokio::spawn(rpc::serve(listener, api, config.server));

    let outcome = tokio::select! {
        signal = wait_for_shutdown() => {
            info!(reason = signal, "shutting down");
            server.abort();
            Ok(())
        }
        stopped = &mut server => {
            let error = match stopped {
                Ok(Ok(())) => anyhow::anyhow!("rpc server stopped unexpectedly"),
                Ok(Err(error)) => error.context("rpc server failed"),
                Err(error) => anyhow::anyhow!(error).context("rpc server task failed"),
            };
            info!(reason = "rpc server stopped", "shutting down");
            Err(error)
        }
    };
    // The session closes first, so the writer's final drain sees its last state.
    if let Some(session) = session {
        session.shutdown().await;
    }
    if let Some(writer) = writer {
        writer.shutdown().await;
    }
    let _ = tokio::fs::remove_file(&options.socket).await;
    outcome
}

/// Waits for a termination signal and names it.
#[cfg(unix)]
async fn wait_for_shutdown() -> &'static str {
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => "SIGINT",
        _ = sigterm.recv() => "SIGTERM",
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown() -> &'static str {
    let _ = tokio::signal::ctrl_c().await;
    "ctrl-c"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Default)]
    struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Logs {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl std::io::Write for Logs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The only test in this binary that installs a global subscriber: the
    /// `log` bridge (used by tungstenite) can be installed once per process.
    #[tokio::test]
    async fn gateway_frames_never_reach_logs_even_with_trace_rust_log() {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::{
            tungstenite::protocol::Role, tungstenite::Message, WebSocketStream,
        };
        use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, Layer};

        const FAKE_TOKEN: &str = "FAKE-TOKEN-must-not-appear-0123456789";
        const FAKE_HEADER: &str = "FAKE-HEADER-must-not-appear-9876543210";
        let variants = [
            "trace",
            "tungstenite=trace,tokio_tungstenite=trace",
            "tungstenite::protocol=trace,tungstenite::protocol::frame=trace,trace",
            "hyper=trace,h2=trace,reqwest=trace,hyper_util=trace",
            "wreq=trace,wreq::client=trace,wreq_proto=trace,wreq_proto::h2=trace,http2=trace,http2::frame=trace",
        ];
        let capped: Vec<Logs> = variants.iter().map(|_| Logs::default()).collect();
        let control = Logs::default();
        let mut layers = Vec::new();
        for (variant, logs) in variants.iter().zip(&capped) {
            let writer = logs.clone();
            layers.push(
                tracing_subscriber::fmt::layer()
                    .with_writer(move || writer.clone())
                    .with_filter(log_filter(Some(variant)))
                    .boxed(),
            );
        }
        let writer = control.clone();
        layers.push(
            tracing_subscriber::fmt::layer()
                .with_writer(move || writer.clone())
                .with_filter(EnvFilter::new("trace"))
                .boxed(),
        );
        tracing_subscriber::registry()
            .with(layers)
            .try_init()
            .unwrap();

        let (client_io, server_io) = tokio::io::duplex(65536);
        let mut client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        let identify = format!(r#"{{"op":2,"d":{{"token":"{FAKE_TOKEN}"}}}}"#);
        client.send(Message::Text(identify.into())).await.unwrap();
        server.next().await.unwrap().unwrap();
        tracing::trace!(target: "discord_reader_daemon", "own trace event");
        tracing::trace!(target: "hyper::proto::h1", "authorization: {FAKE_HEADER}");
        tracing::trace!(target: "hyper_util::client::legacy", "authorization: {FAKE_HEADER}");
        tracing::trace!(target: "h2::frame", "authorization: {FAKE_HEADER}");
        tracing::trace!(target: "reqwest::connect", "authorization: {FAKE_HEADER}");
        tracing::trace!(target: "wreq::client", "authorization: {FAKE_HEADER}");
        tracing::trace!(target: "wreq_proto::h2", "cookie: {FAKE_HEADER}");
        tracing::trace!(target: "http2::frame", "authorization: {FAKE_HEADER}");

        let control = control.text();
        assert!(
            control.contains(FAKE_TOKEN),
            "the real tungstenite frame log must reach an uncapped layer: {control}"
        );
        assert!(control.contains(FAKE_HEADER), "{control}");
        for (variant, logs) in variants.iter().zip(&capped) {
            let text = logs.text();
            assert!(!text.contains(FAKE_TOKEN), "{variant}: {text}");
            assert!(!text.contains(FAKE_HEADER), "{variant}: {text}");
            if variant.split(',').any(|directive| directive == "trace") {
                assert!(text.contains("own trace event"), "{variant}: {text}");
            }
        }
    }

    #[test]
    fn args_are_parsed() {
        let options = parse_args_from(
            [
                "--socket",
                "/tmp/x.sock",
                "--database",
                "/tmp/x.db",
                "--healthcheck",
            ]
            .into_iter()
            .map(str::to_string),
        )
        .unwrap();
        assert_eq!(options.socket, PathBuf::from("/tmp/x.sock"));
        assert_eq!(options.database, PathBuf::from("/tmp/x.db"));
        assert!(options.healthcheck);
    }

    #[test]
    fn gateway_holds_commands_are_parsed() {
        let parse = |args: &[&str]| parse_args_from(args.iter().map(|arg| arg.to_string()));
        let options = parse(&["gateway-holds", "list"]).unwrap();
        assert_eq!(options.gateway_holds, Some(HoldsCommand::List));
        let options = parse(&[
            "--database",
            "/tmp/x.db",
            "gateway-holds",
            "clear",
            "--hold",
            "identify_without_ready",
        ])
        .unwrap();
        assert_eq!(options.database, PathBuf::from("/tmp/x.db"));
        assert_eq!(
            options.gateway_holds,
            Some(HoldsCommand::Clear(OperatorHold::IdentifyWithoutReady))
        );
        let options = parse(&["gateway-holds", "clear", "--hold", "credential_rejected"]).unwrap();
        assert_eq!(
            options.gateway_holds,
            Some(HoldsCommand::Clear(OperatorHold::CredentialRejected))
        );
        assert_eq!(parse(&[]).unwrap().gateway_holds, None);
        for refused in [
            &["gateway-holds"][..],
            &["gateway-holds", "clear"],
            &["gateway-holds", "clear", "--hold", "session_lock"],
            &["gateway-holds", "list", "--hold", "required_action"],
            &["--hold", "required_action"],
            &["gateway-holds", "drop"],
        ] {
            assert!(parse(refused).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn unknown_args_are_rejected() {
        let error = parse_args_from(["--send-message"].into_iter().map(str::to_string))
            .unwrap_err()
            .to_string();
        assert!(error.contains("unknown argument"));
    }

    #[test]
    fn usage_mentions_credential_sources_but_no_values() {
        let usage = usage();
        assert!(usage.contains("DISCORD_TOKEN_FILE"));
        assert!(usage.contains("CREDENTIALS_DIRECTORY"));
        assert!(!usage.contains("sk-"));
    }

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn credential_is_loaded_from_file() {
        let _guard = ENV_LOCK.lock().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "SECRET-VALUE-123456\n").unwrap();
        std::env::set_var("DISCORD_TOKEN_FILE", &path);
        let (raw, source) = load_credential().expect("credential loads from file");
        std::env::remove_var("DISCORD_TOKEN_FILE");
        assert_eq!(raw.trim(), "SECRET-VALUE-123456");
        assert_eq!(source, "token-file");
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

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
        fn capture(action: impl FnOnce()) -> String {
            let logs = Self::default();
            let writer = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::TRACE)
                .finish();
            tracing::subscriber::with_default(subscriber, action);
            let bytes = logs.0.lock().unwrap().clone();
            String::from_utf8(bytes).unwrap()
        }
    }

    #[test]
    fn startup_logs_summarise_config_without_the_token() {
        let _guard = ENV_LOCK.lock().unwrap();
        let secret = "MTIzNDU2Nzg5MDEyMzQ1Njc4.SENTINEL.token-value-never-logged";
        let logs = CapturedLogs::capture(|| {
            std::env::remove_var("DISCORD_TOKEN_FILE");
            std::env::remove_var("CREDENTIALS_DIRECTORY");
            std::env::set_var("DISCORD_TOKEN", secret);
            let (raw, credential_source) = load_credential().unwrap();
            std::env::remove_var("DISCORD_TOKEN");
            assert_eq!(raw, secret);
            let options = parse_args_from(std::iter::empty()).unwrap();
            log_startup(
                &options,
                &RuntimeConfig {
                    token_kind: TokenKind::User,
                    client_profile: ClientProfile::Reader,
                    http_transport: HttpTransportKind::Rustls,
                    cookies_seeded: false,
                    installation_id_set: false,
                    credential_source,
                    max_concurrent_requests: 4,
                    gateway_observation: GatewayMode::OnDemand,
                    traffic: TrafficPolicy::default(),
                    server: rpc::ServerConfig::default(),
                },
            );
        });
        assert!(!logs.contains("SENTINEL"), "{logs}");
        assert!(!logs.contains("MTIzNDU2"), "{logs}");
        assert!(logs.contains("starting discord-reader-daemon"), "{logs}");
        assert!(logs.contains("token_kind=User"), "{logs}");
        assert!(logs.contains("client_profile=\"reader\""), "{logs}");
        assert!(logs.contains("credential_source=\"environment\""), "{logs}");
        assert!(logs.contains("rpc_deadline_secs=80"), "{logs}");
        assert!(logs.contains("max_concurrent_requests=4"), "{logs}");
        assert!(logs.contains("request_budget_burst=10"), "{logs}");
        assert!(logs.contains("request_budget_per_minute=15"), "{logs}");
        assert!(logs.contains("request_budget_per_hour=180"), "{logs}");
    }

    #[test]
    fn rpc_deadline_accepts_positive_seconds_only() {
        assert_eq!(rpc_deadline(None), Duration::from_secs(80));
        assert_eq!(rpc_deadline(Some("30")), Duration::from_secs(30));
        for invalid in ["0", "-5", "abc", "1.5", ""] {
            assert_eq!(rpc_deadline(Some(invalid)), Duration::from_secs(80));
        }
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let pairs: std::collections::HashMap<String, String> = pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        move |name| pairs.get(name).cloned()
    }

    fn browser_fingerprint(pairs: &[(&str, &str)]) -> discord_api::BrowserFingerprint {
        let mut pairs = pairs.to_vec();
        pairs.push(("DISCORD_CLIENT_PROFILE", "browser"));
        match client_profile(env(&pairs), TokenKind::User).unwrap() {
            ClientProfile::Browser(fingerprint) => fingerprint,
            other => panic!("expected the browser profile, got {other:?}"),
        }
    }

    #[test]
    fn client_profile_defaults_to_reader() {
        for pairs in [
            &[][..],
            &[("DISCORD_CLIENT_PROFILE", "")],
            &[("DISCORD_CLIENT_PROFILE", " Reader ")],
            &[
                ("DISCORD_CLIENT_PROFILE", "reader"),
                ("DISCORD_CLIENT_BUILD_NUMBER", "not-even-read"),
            ],
        ] {
            assert_eq!(
                client_profile(env(pairs), TokenKind::User).unwrap(),
                ClientProfile::Reader,
                "{pairs:?}"
            );
        }
        assert_eq!(
            client_profile(env(&[]), TokenKind::Bot).unwrap(),
            ClientProfile::Reader
        );
    }

    #[test]
    fn browser_profile_name_ignores_case_and_spaces() {
        for name in ["BROWSER", " Browser "] {
            let profile =
                client_profile(env(&[("DISCORD_CLIENT_PROFILE", name)]), TokenKind::User).unwrap();
            assert_eq!(profile.name(), "browser", "{name:?}");
        }
    }

    #[test]
    fn browser_profile_uses_the_captured_defaults() {
        let fingerprint = browser_fingerprint(&[]);
        assert_eq!(fingerprint.user_agent(), DEFAULT_BROWSER_USER_AGENT);
        assert_eq!(fingerprint.browser(), "Edge");
        assert!(DEFAULT_BROWSER_USER_AGENT.starts_with("Mozilla/5.0 (X11; Linux x86_64)"));
        assert_eq!(
            fingerprint.client_build_number(),
            DEFAULT_CLIENT_BUILD_NUMBER
        );
        assert_eq!(fingerprint.locale(), DEFAULT_CLIENT_LOCALE);
        assert_eq!(fingerprint.timezone(), DEFAULT_CLIENT_TIMEZONE);
    }

    #[test]
    fn browser_overrides_are_applied() {
        let chrome = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/170.0.0.0 Safari/537.36";
        let fingerprint = browser_fingerprint(&[
            ("DISCORD_CLIENT_BUILD_NUMBER", " 700001 "),
            ("DISCORD_BROWSER_USER_AGENT", chrome),
            ("DISCORD_CLIENT_LOCALE", "ja"),
            ("DISCORD_CLIENT_TIMEZONE", "Asia/Tokyo"),
        ]);
        assert_eq!(fingerprint.client_build_number(), 700_001);
        assert_eq!(fingerprint.user_agent(), chrome);
        assert_eq!(fingerprint.browser(), "Chrome");
        assert_eq!(fingerprint.locale(), "ja");
        assert_eq!(fingerprint.timezone(), "Asia/Tokyo");
    }

    #[test]
    fn invalid_client_profile_settings_fail_naming_the_variable() {
        let firefox = "Mozilla/5.0 (X11; Linux x86_64; rv:162.0) Gecko/20100101 Firefox/162.0";
        let cases: [(&[(&str, &str)], &str); 9] = [
            (
                &[("DISCORD_CLIENT_PROFILE", "chrome")],
                "DISCORD_CLIENT_PROFILE",
            ),
            (
                &[("DISCORD_CLIENT_BUILD_NUMBER", "abc")],
                "DISCORD_CLIENT_BUILD_NUMBER",
            ),
            (
                &[("DISCORD_CLIENT_BUILD_NUMBER", "0")],
                "DISCORD_CLIENT_BUILD_NUMBER",
            ),
            (
                &[("DISCORD_CLIENT_BUILD_NUMBER", "-1")],
                "DISCORD_CLIENT_BUILD_NUMBER",
            ),
            (
                &[("DISCORD_CLIENT_BUILD_NUMBER", "1.5")],
                "DISCORD_CLIENT_BUILD_NUMBER",
            ),
            (
                &[("DISCORD_CLIENT_BUILD_NUMBER", "99999999999")],
                "DISCORD_CLIENT_BUILD_NUMBER",
            ),
            (
                &[("DISCORD_BROWSER_USER_AGENT", firefox)],
                "DISCORD_BROWSER_USER_AGENT",
            ),
            (
                &[("DISCORD_CLIENT_LOCALE", "en_US")],
                "DISCORD_CLIENT_LOCALE",
            ),
            (
                &[("DISCORD_CLIENT_TIMEZONE", "Asia Tokyo")],
                "DISCORD_CLIENT_TIMEZONE",
            ),
        ];
        for (pairs, variable) in cases {
            let mut pairs = pairs.to_vec();
            if !pairs
                .iter()
                .any(|(name, _)| *name == "DISCORD_CLIENT_PROFILE")
            {
                pairs.push(("DISCORD_CLIENT_PROFILE", "browser"));
            }
            let error = client_profile(env(&pairs), TokenKind::User)
                .unwrap_err()
                .to_string();
            assert!(error.contains(variable), "{pairs:?}: {error}");
        }
    }

    #[test]
    fn browser_profile_requires_a_user_token() {
        let error = client_profile(
            env(&[("DISCORD_CLIENT_PROFILE", "browser")]),
            TokenKind::Bot,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("DISCORD_TOKEN_KIND=user"), "{error}");
    }

    #[test]
    fn browser_startup_logs_name_the_fingerprint_without_secrets() {
        let fingerprint = browser_fingerprint(&[("DISCORD_CLIENT_TIMEZONE", "Asia/Tokyo")]);
        let profile = ClientProfile::Browser(fingerprint);
        let client = DiscordClient::new(Token::new("SENTINEL-browser-token").unwrap())
            .unwrap()
            .with_client_profile(profile.clone())
            .unwrap();
        let logs = CapturedLogs::capture(|| {
            log_startup(
                &parse_args_from(std::iter::empty()).unwrap(),
                &RuntimeConfig {
                    token_kind: TokenKind::User,
                    client_profile: profile,
                    http_transport: HttpTransportKind::Rustls,
                    cookies_seeded: false,
                    installation_id_set: false,
                    credential_source: "token-file",
                    max_concurrent_requests: 4,
                    gateway_observation: GatewayMode::OnDemand,
                    traffic: TrafficPolicy::default(),
                    server: rpc::ServerConfig::default(),
                },
            );
            tracing::info!(client = ?client, "client ready");
        });
        assert!(logs.contains("client_profile=\"browser\""), "{logs}");
        assert!(logs.contains("browser=\"Edge\""), "{logs}");
        assert!(
            logs.contains(&format!(
                "client_build_number={DEFAULT_CLIENT_BUILD_NUMBER}"
            )),
            "{logs}"
        );
        assert!(logs.contains(DEFAULT_BROWSER_USER_AGENT), "{logs}");
        assert!(logs.contains("client_timezone=\"Asia/Tokyo\""), "{logs}");
        assert!(!logs.contains("SENTINEL"), "{logs}");
        assert!(!logs.contains("launch"), "{logs}");
    }

    #[test]
    fn gateway_observation_defaults_to_on_demand() {
        for pairs in [
            &[][..],
            &[("DISCORD_GATEWAY_OBSERVATION", "")],
            &[("DISCORD_GATEWAY_OBSERVATION", "  ")],
        ] {
            assert_eq!(
                gateway_observation(env(pairs), TokenKind::User).unwrap(),
                GatewayMode::OnDemand,
                "{pairs:?}"
            );
        }
    }

    #[test]
    fn gateway_observation_accepts_every_mode_ignoring_case_and_spaces() {
        for (value, expected) in [
            ("on_demand", GatewayMode::OnDemand),
            ("enabled", GatewayMode::OnDemand),
            (" ENABLED ", GatewayMode::OnDemand),
            ("disabled", GatewayMode::Disabled),
            ("Disabled", GatewayMode::Disabled),
            ("persistent", GatewayMode::Persistent),
            (" Persistent ", GatewayMode::Persistent),
        ] {
            assert_eq!(
                gateway_observation(
                    env(&[("DISCORD_GATEWAY_OBSERVATION", value)]),
                    TokenKind::User
                )
                .unwrap(),
                expected,
                "{value:?}"
            );
        }
    }

    #[test]
    fn persistent_requires_a_user_token() {
        let error = gateway_observation(
            env(&[("DISCORD_GATEWAY_OBSERVATION", "persistent")]),
            TokenKind::Bot,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("DISCORD_TOKEN_KIND"), "{error}");
        assert!(error.contains("DISCORD_GATEWAY_OBSERVATION"), "{error}");
        for value in ["on_demand", "disabled"] {
            assert!(gateway_observation(
                env(&[("DISCORD_GATEWAY_OBSERVATION", value)]),
                TokenKind::Bot
            )
            .is_ok());
        }
    }

    #[test]
    fn invalid_gateway_observation_fails_naming_the_variable() {
        for value in ["off", "false", "0", "enable", "disabled-please", "persist"] {
            let error = gateway_observation(
                env(&[("DISCORD_GATEWAY_OBSERVATION", value)]),
                TokenKind::User,
            )
            .unwrap_err()
            .to_string();
            assert!(error.contains("DISCORD_GATEWAY_OBSERVATION"), "{error}");
            assert!(error.contains(value), "{error}");
        }
    }

    #[test]
    fn startup_logs_name_the_gateway_observation_setting() {
        for setting in [
            GatewayMode::OnDemand,
            GatewayMode::Disabled,
            GatewayMode::Persistent,
        ] {
            let logs = CapturedLogs::capture(|| {
                log_startup(
                    &parse_args_from(std::iter::empty()).unwrap(),
                    &RuntimeConfig {
                        token_kind: TokenKind::User,
                        client_profile: ClientProfile::Reader,
                        http_transport: HttpTransportKind::Rustls,
                        cookies_seeded: false,
                        installation_id_set: false,
                        credential_source: "token-file",
                        max_concurrent_requests: 4,
                        gateway_observation: setting,
                        traffic: TrafficPolicy::default(),
                        server: rpc::ServerConfig::default(),
                    },
                );
            });
            assert!(
                logs.contains(&format!("gateway_observation=\"{}\"", setting.name())),
                "{logs}"
            );
        }
    }

    #[test]
    fn traffic_policy_defaults_to_no_thread_crawl_and_a_daily_inventory() {
        for pairs in [
            &[][..],
            &[
                ("DISCORD_THREAD_DISCOVERY", ""),
                ("DISCORD_INVENTORY_REFRESH_INTERVAL", "  "),
            ],
        ] {
            let policy = traffic_policy(env(pairs)).unwrap();
            assert_eq!(policy.thread_discovery, ThreadDiscovery::Off, "{pairs:?}");
            assert_eq!(policy.mentions_inbox, MentionsInbox::On, "{pairs:?}");
            assert_eq!(
                policy.inventory_refresh_interval,
                Duration::from_secs(24 * 3600),
                "{pairs:?}"
            );
        }
    }

    #[test]
    fn the_daemons_discord_client_runs_under_the_request_budget() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let ledger = Arc::new(StoreSessionLedger::new(store, "test-fingerprint".into()));
        let config = RuntimeConfig {
            token_kind: TokenKind::User,
            client_profile: ClientProfile::Reader,
            http_transport: HttpTransportKind::Rustls,
            cookies_seeded: false,
            installation_id_set: false,
            credential_source: "env",
            max_concurrent_requests: 4,
            gateway_observation: GatewayMode::Disabled,
            traffic: TrafficPolicy::default(),
            server: rpc::ServerConfig::default(),
        };
        let token = Token::new("budget-wiring-test-token").unwrap();
        let client = discord_client(token, &config, HttpTransportConfig::Rustls, ledger).unwrap();
        assert_eq!(
            client.request_budget().map(RequestBudget::config),
            Some(REQUEST_BUDGET)
        );
    }

    #[test]
    fn the_mentions_inbox_poll_can_be_turned_off() {
        for (value, expected) in [
            ("off", MentionsInbox::Off),
            (" OFF ", MentionsInbox::Off),
            ("on", MentionsInbox::On),
        ] {
            let policy = traffic_policy(env(&[("DISCORD_MENTIONS_INBOX", value)])).unwrap();
            assert_eq!(policy.mentions_inbox, expected, "{value:?}");
        }
        let error = traffic_policy(env(&[("DISCORD_MENTIONS_INBOX", "yes")]))
            .unwrap_err()
            .to_string();
        assert!(error.contains("DISCORD_MENTIONS_INBOX"), "{error}");
    }

    #[test]
    fn thread_discovery_accepts_off_and_on_ignoring_case_and_spaces() {
        for (value, expected) in [
            ("off", ThreadDiscovery::Off),
            (" OFF ", ThreadDiscovery::Off),
            ("on", ThreadDiscovery::On),
            ("On", ThreadDiscovery::On),
        ] {
            let policy = traffic_policy(env(&[("DISCORD_THREAD_DISCOVERY", value)])).unwrap();
            assert_eq!(policy.thread_discovery, expected, "{value:?}");
        }
    }

    #[test]
    fn inventory_refresh_interval_accepts_seconds_minutes_hours_and_days() {
        for (value, seconds) in [
            ("90", 90),
            ("90s", 90),
            ("15m", 900),
            ("6H", 6 * 3600),
            (" 2d ", 2 * 86_400),
            ("365d", 365 * 86_400),
        ] {
            let policy =
                traffic_policy(env(&[("DISCORD_INVENTORY_REFRESH_INTERVAL", value)])).unwrap();
            assert_eq!(
                policy.inventory_refresh_interval,
                Duration::from_secs(seconds),
                "{value:?}"
            );
        }
    }

    #[test]
    fn invalid_traffic_settings_fail_naming_the_variable() {
        for value in ["false", "0", "enabled", "yes"] {
            let error = traffic_policy(env(&[("DISCORD_THREAD_DISCOVERY", value)]))
                .unwrap_err()
                .to_string();
            assert!(error.contains("DISCORD_THREAD_DISCOVERY"), "{error}");
            assert!(error.contains(value), "{error}");
        }
        for value in [
            "0",
            "0h",
            "-5",
            "1.5h",
            "24 h",
            "1w",
            "h",
            "366d",
            "99999999999999999999d",
        ] {
            let error = traffic_policy(env(&[("DISCORD_INVENTORY_REFRESH_INTERVAL", value)]))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("DISCORD_INVENTORY_REFRESH_INTERVAL"),
                "{error}"
            );
            assert!(error.contains(value), "{error}");
        }
    }

    #[test]
    fn startup_logs_name_the_traffic_policy() {
        let logs = CapturedLogs::capture(|| {
            log_startup(
                &parse_args_from(std::iter::empty()).unwrap(),
                &RuntimeConfig {
                    token_kind: TokenKind::User,
                    client_profile: ClientProfile::Reader,
                    http_transport: HttpTransportKind::Rustls,
                    cookies_seeded: false,
                    installation_id_set: false,
                    credential_source: "token-file",
                    max_concurrent_requests: 4,
                    gateway_observation: GatewayMode::OnDemand,
                    traffic: TrafficPolicy {
                        thread_discovery: ThreadDiscovery::On,
                        mentions_inbox: MentionsInbox::On,
                        inventory_refresh_interval: Duration::from_secs(3600),
                    },
                    server: rpc::ServerConfig::default(),
                },
            );
        });
        assert!(logs.contains("thread_discovery=\"on\""), "{logs}");
        assert!(logs.contains("mentions_inbox=\"on\""), "{logs}");
        assert!(
            logs.contains("inventory_refresh_interval_secs=3600"),
            "{logs}"
        );
    }

    #[test]
    fn http_transport_defaults_to_rustls_and_rejects_misconfiguration() {
        let browser = ClientProfile::Browser(browser_fingerprint(&[]));
        assert_eq!(
            http_transport(env(&[]), &ClientProfile::Reader, GatewayMode::OnDemand).unwrap(),
            HttpTransportConfig::Rustls
        );
        assert_eq!(
            http_transport(
                env(&[("DISCORD_HTTP_TRANSPORT", " RUSTLS ")]),
                &browser,
                GatewayMode::Disabled
            )
            .unwrap(),
            HttpTransportConfig::Rustls
        );

        // Invalid transport fails naming variable without echoing raw input.
        let err = http_transport(
            env(&[("DISCORD_HTTP_TRANSPORT", "SENTINEL_TRANSPORT")]),
            &browser,
            GatewayMode::Disabled,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("DISCORD_HTTP_TRANSPORT"), "{err}");
        assert!(!err.contains("SENTINEL"), "{err}");

        // DISCORD_COOKIES_FILE and DISCORD_ACCEPT_LANGUAGE are rejected on rustls.
        let err = http_transport(
            env(&[("DISCORD_COOKIES_FILE", "/tmp/cookies")]),
            &browser,
            GatewayMode::Disabled,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("DISCORD_COOKIES_FILE"), "{err}");
        let err = http_transport(
            env(&[("DISCORD_ACCEPT_LANGUAGE", "ja,en-US;q=0.9")]),
            &browser,
            GatewayMode::Disabled,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("DISCORD_ACCEPT_LANGUAGE"), "{err}");

        // Chromium requires browser profile and gateway disabled.
        let err = http_transport(
            env(&[("DISCORD_HTTP_TRANSPORT", "chromium")]),
            &ClientProfile::Reader,
            GatewayMode::Disabled,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("DISCORD_CLIENT_PROFILE"), "{err}");

        for mode in [GatewayMode::OnDemand, GatewayMode::Persistent] {
            let err = http_transport(
                env(&[("DISCORD_HTTP_TRANSPORT", "chromium")]),
                &browser,
                mode,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("DISCORD_GATEWAY_OBSERVATION"), "{err}");
        }

        #[cfg(not(feature = "chromium-transport"))]
        {
            let err = http_transport(
                env(&[("DISCORD_HTTP_TRANSPORT", "chromium")]),
                &browser,
                GatewayMode::Disabled,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("chromium-transport"), "{err}");
        }

        #[cfg(feature = "chromium-transport")]
        {
            let dir = tempfile::tempdir().unwrap();
            let good_path = dir.path().join("cookies");
            const COOKIE_SECRET: &str = "COOKIE_SECRET_SENTINEL_12345";
            std::fs::write(&good_path, format!("__dcfduid={COOKIE_SECRET}\n")).unwrap();
            let cfg = http_transport(
                env(&[
                    ("DISCORD_HTTP_TRANSPORT", "chromium"),
                    ("DISCORD_ACCEPT_LANGUAGE", "ja,en-US;q=0.9,en;q=0.8"),
                    ("DISCORD_COOKIES_FILE", good_path.to_str().unwrap()),
                ]),
                &browser,
                GatewayMode::Disabled,
            )
            .unwrap();
            match &cfg {
                HttpTransportConfig::Chromium(c) => {
                    assert_eq!(
                        c.accept_language.as_ref().map(|a| a.as_str()),
                        Some("ja,en-US;q=0.9,en;q=0.8")
                    );
                    assert_eq!(c.cookie_seed.as_ref().map(|s| s.len()), Some(1));
                }
                other => panic!("expected Chromium config, got {other:?}"),
            }

            // Startup logs report transport and cookies_seeded without leaking cookie values.
            let logs = CapturedLogs::capture(|| {
                log_startup(
                    &parse_args_from(std::iter::empty()).unwrap(),
                    &RuntimeConfig {
                        token_kind: TokenKind::User,
                        client_profile: browser.clone(),
                        http_transport: cfg.kind(),
                        cookies_seeded: true,
                        installation_id_set: true,
                        credential_source: "token-file",
                        max_concurrent_requests: 4,
                        gateway_observation: GatewayMode::Disabled,
                        traffic: TrafficPolicy::default(),
                        server: rpc::ServerConfig::default(),
                    },
                );
            });
            assert!(logs.contains("http_transport=\"chromium\""), "{logs}");
            assert!(logs.contains("cookies_seeded=true"), "{logs}");
            assert!(logs.contains("installation_id_set=true"), "{logs}");
            assert!(!logs.contains(COOKIE_SECRET), "{logs}");
            assert!(!logs.contains("__dcfduid"), "{logs}");

            // Malformed, multi-byte UTF-8, invalid non-UTF-8, empty, oversized,
            // directory, and symlink cookie files all fail without panicking or
            // leaking any file bytes.
            for (name, bytes) in [
                (
                    "bad_cookies",
                    format!("not_a_cookie_{COOKIE_SECRET}").into_bytes(),
                ),
                (
                    "utf8_boundary",
                    format!("value=é{COOKIE_SECRET}").into_bytes(),
                ),
                (
                    "invalid_utf8",
                    [b"value=\xff\xfe".as_slice(), COOKIE_SECRET.as_bytes()].concat(),
                ),
                ("empty_cookies", Vec::new()),
                (
                    "oversized_cookies",
                    format!("k={}{}", COOKIE_SECRET, "a".repeat(MAX_COOKIE_SEED_BYTES))
                        .into_bytes(),
                ),
            ] {
                let p = dir.path().join(name);
                std::fs::write(&p, bytes).unwrap();
                let err = http_transport(
                    env(&[
                        ("DISCORD_HTTP_TRANSPORT", "chromium"),
                        ("DISCORD_COOKIES_FILE", p.to_str().unwrap()),
                    ]),
                    &browser,
                    GatewayMode::Disabled,
                )
                .unwrap_err();
                let disp = format!("{err:#}");
                let dbg = format!("{err:?}");
                assert!(disp.contains("DISCORD_COOKIES_FILE"), "{name}: {disp}");
                assert!(
                    !disp.contains(COOKIE_SECRET) && !dbg.contains(COOKIE_SECRET),
                    "{name}: {disp}"
                );
                assert!(!disp.contains('é') && !dbg.contains('é'), "{name}: {disp}");
            }

            // Directory path rejected cleanly.
            let err = http_transport(
                env(&[
                    ("DISCORD_HTTP_TRANSPORT", "chromium"),
                    ("DISCORD_COOKIES_FILE", dir.path().to_str().unwrap()),
                ]),
                &browser,
                GatewayMode::Disabled,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("DISCORD_COOKIES_FILE"), "{err}");

            // Symlink path rejected cleanly on Unix.
            #[cfg(unix)]
            {
                let link = dir.path().join("cookies_link");
                std::os::unix::fs::symlink(&good_path, &link).unwrap();
                let err = http_transport(
                    env(&[
                        ("DISCORD_HTTP_TRANSPORT", "chromium"),
                        ("DISCORD_COOKIES_FILE", link.to_str().unwrap()),
                    ]),
                    &browser,
                    GatewayMode::Disabled,
                )
                .unwrap_err()
                .to_string();
                assert!(err.contains("DISCORD_COOKIES_FILE"), "{err}");
                assert!(!err.contains(COOKIE_SECRET), "{err}");
            }

            // Unreadable cookie file fails naming only the variable.
            let missing = dir.path().join("does_not_exist");
            let err = http_transport(
                env(&[
                    ("DISCORD_HTTP_TRANSPORT", "chromium"),
                    ("DISCORD_COOKIES_FILE", missing.to_str().unwrap()),
                ]),
                &browser,
                GatewayMode::Disabled,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("DISCORD_COOKIES_FILE"), "{err}");

            // Control characters (CR/LF, leading/trailing newline, tab) in Accept-Language
            // fail without leaking sentinel.
            for bad_lang in ["ja\r\nX-Evil: SENTINEL", "ja\nSENTINEL", "ja\tSENTINEL"] {
                let err = http_transport(
                    env(&[
                        ("DISCORD_HTTP_TRANSPORT", "chromium"),
                        ("DISCORD_ACCEPT_LANGUAGE", bad_lang),
                    ]),
                    &browser,
                    GatewayMode::Disabled,
                )
                .unwrap_err()
                .to_string();
                assert!(err.contains("DISCORD_ACCEPT_LANGUAGE"), "{err}");
                assert!(!err.contains("SENTINEL"), "{err}");
            }

            // DISCORD_INSTALLATION_ID valid, rejected on rustls, and invalid without echo.
            let cfg_with_id = http_transport(
                env(&[
                    ("DISCORD_HTTP_TRANSPORT", "chromium"),
                    ("DISCORD_INSTALLATION_ID", "1000000000000000001.Syn_Id-01"),
                ]),
                &browser,
                GatewayMode::Disabled,
            )
            .unwrap();
            match &cfg_with_id {
                HttpTransportConfig::Chromium(c) => {
                    assert_eq!(
                        c.installation_id.as_ref().map(|i| i.as_str()),
                        Some("1000000000000000001.Syn_Id-01")
                    );
                    assert!(!format!("{c:?}").contains("Syn_Id-01"));
                }
                other => panic!("expected Chromium config, got {other:?}"),
            }
            let err = http_transport(
                env(&[("DISCORD_INSTALLATION_ID", "1000000000000000001.Syn_Id-01")]),
                &browser,
                GatewayMode::Disabled,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("DISCORD_INSTALLATION_ID"), "{err}");
            assert!(!err.contains("Syn_Id-01"), "{err}");
            for bad_id in ["123.SENTINEL\r\nX: 1", "123.SENTINEL bad", "123.éSENTINEL"] {
                let err = http_transport(
                    env(&[
                        ("DISCORD_HTTP_TRANSPORT", "chromium"),
                        ("DISCORD_INSTALLATION_ID", bad_id),
                    ]),
                    &browser,
                    GatewayMode::Disabled,
                )
                .unwrap_err()
                .to_string();
                assert!(err.contains("DISCORD_INSTALLATION_ID"), "{err}");
                assert!(!err.contains("SENTINEL"), "{err}");
            }
        }
    }
}
