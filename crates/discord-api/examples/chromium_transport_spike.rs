//! Phase 1 spike: send one GET to a public TLS/HTTP2 fingerprint echo service
//! using either the default `rustls` transport or the `wreq` Chromium transport.
//!
//! Usage:
//!   cargo run -p discord-api --features chromium-transport --example chromium_transport_spike -- \
//!     [--transport rustls|chromium] [--raw] [URL]
//!
//! Defaults:
//!   transport: DISCORD_HTTP_TRANSPORT (or `rustls` when unset)
//!   URL:       https://tls.peet.ws/api/all
//!
//! Safety: refuses any Discord host (`discord.com`, `discord.gg`, `discordapp.com`, etc.).

use discord_api::{
    client_profile::{BrowserFingerprint, LaunchIds},
    transport::{chromium_spike::SpikeClient, HttpTransportKind, HTTP_TRANSPORT_ENV},
};

const DEFAULT_ECHO_URL: &str = "https://tls.peet.ws/api/all";
const DEFAULT_ACCEPT_LANGUAGE: &str = "ja,en-US;q=0.9,en;q=0.8";
const EDGE_148_LINUX_UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut transport_override: Option<String> = None;
    let mut url = DEFAULT_ECHO_URL.to_string();
    let mut raw = false;
    let mut include_app_headers = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--transport" => {
                transport_override = Some(args.next().ok_or("--transport requires a value")?);
            }
            "--raw" => raw = true,
            "--with-discord-headers" => include_app_headers = true,
            other if !other.starts_with('-') => url = other.to_string(),
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }

    let env_val = std::env::var(HTTP_TRANSPORT_ENV).ok();
    let kind =
        HttpTransportKind::from_env_value(transport_override.as_deref().or(env_val.as_deref()))?;

    let fingerprint = BrowserFingerprint::new(
        EDGE_148_LINUX_UA,
        693_686,
        "ja",
        "Asia/Tokyo",
        LaunchIds::generate(),
    )?;

    let client = SpikeClient::build(
        kind,
        &fingerprint,
        Some(DEFAULT_ACCEPT_LANGUAGE),
        include_app_headers,
    )?;

    let json = client.get_json(&url).await?;
    if raw {
        println!("{}", serde_json::to_string_pretty(&json)?);
        return Ok(());
    }

    println!("transport: {kind}");
    println!("url: {url}");
    if let Some(tls) = json.get("tls") {
        println!("http_version: {}", json["http_version"]);
        println!("ja4: {}", tls["ja4"]);
        println!("ja4_r: {}", tls["ja4_r"]);
        println!("ja3n_hash: {}", tls["ja3n_hash"]);
        println!("ja3n_text: {}", tls["ja3n_text"]);
        println!("peetprint_hash: {}", tls["peetprint_hash"]);
        if let Some(h2) = json.get("http2") {
            println!("akamai_fingerprint: {}", h2["akamai_fingerprint"]);
            println!("akamai_hash: {}", h2["akamai_fingerprint_hash"]);
            if let Some(frames) = h2["sent_frames"].as_array() {
                for frame in frames {
                    if frame["frame_type"] == "HEADERS" {
                        println!("h2_priority: {}", frame["priority"]);
                        println!("h2_headers: {}", frame["headers"]);
                    }
                }
            }
        }
    } else {
        // tls.browserleaks.com/json shape
        println!("ja4: {}", json["ja4"]);
        println!("ja3n_hash: {}", json["ja3n_hash"]);
        println!("akamai_text: {}", json["akamai_text"]);
        println!("akamai_hash: {}", json["akamai_hash"]);
    }
    Ok(())
}
