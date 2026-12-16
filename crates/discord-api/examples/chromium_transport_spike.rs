//! Phase 1 spike: send one GET to an allowlisted TLS/HTTP2 fingerprint echo
//! service (or an explicitly gated loopback test server) using either `rustls`
//! or the `wreq` Chromium emulation stack.
//!
//! Usage:
//!   cargo run -p discord-api --features chromium-transport --example chromium_transport_spike -- \
//!     [--transport rustls|chromium] [--with-discord-headers] [--allow-loopback] [peet|browserleaks|URL]
//!
//! Defaults:
//!   transport: DISCORD_HTTP_TRANSPORT (or `rustls` when unset)
//!   target:    peet (https://tls.peet.ws/api/all)
//!
//! Safety: accepts only `https://tls.peet.ws/api/all`,
//! `https://tls.browserleaks.com/json`, or (with `--allow-loopback`) literal
//! loopback addresses (`127.0.0.1`, `[::1]`, `localhost`); disables redirects
//! on both stacks; prints only non-sensitive fingerprint summary fields (no
//! raw IPs or reflected header values).

use discord_api::{
    client_profile::{BrowserFingerprint, LaunchIds},
    transport::{
        chromium_spike::SpikeClient, HttpTransportKind, SpikeDestination, SpikeTarget,
        HTTP_TRANSPORT_ENV,
    },
};

const DEFAULT_ACCEPT_LANGUAGE: &str = "ja,en-US;q=0.9,en;q=0.8";
const EDGE_148_LINUX_UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0";

fn usage() -> &'static str {
    "Usage: chromium_transport_spike [--transport rustls|chromium] [--with-discord-headers] [--allow-loopback] [peet|browserleaks|URL]"
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut transport_override: Option<String> = None;
    let mut raw_target: Option<String> = None;
    let mut include_app_headers = false;
    let mut allow_loopback = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--transport" => {
                transport_override = Some(args.next().ok_or("--transport requires a value")?);
            }
            "--with-discord-headers" => include_app_headers = true,
            "--allow-loopback" => allow_loopback = true,
            "--help" | "-h" => {
                println!("{}", usage());
                return Ok(());
            }
            other if !other.starts_with('-') && raw_target.is_none() => {
                raw_target = Some(other.to_string());
            }
            other => {
                return Err(format!("unknown or unexpected argument: {other}\n{}", usage()).into())
            }
        }
    }

    let env_val = std::env::var(HTTP_TRANSPORT_ENV).ok();
    let kind =
        HttpTransportKind::from_env_value(transport_override.as_deref().or(env_val.as_deref()))?;

    let target = match raw_target.as_deref() {
        Some(raw) => SpikeTarget::parse(raw, allow_loopback)?,
        None => SpikeTarget::peet_ws(),
    };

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

    let json = client.get_json(&target).await?;

    println!("transport: {kind}");
    println!("destination: {}", target.destination().label());
    println!("discord_app_headers: {include_app_headers}");

    match target.destination() {
        SpikeDestination::PeetWs => {
            if let Some(tls) = json.get("tls") {
                println!("http_version: {}", json["http_version"]);
                println!("ja4: {}", tls["ja4"]);
                println!("ja4_r: {}", tls["ja4_r"]);
                println!("peetprint_hash: {}", tls["peetprint_hash"]);
                if let Some(h2) = json.get("http2") {
                    println!("akamai_fingerprint: {}", h2["akamai_fingerprint"]);
                    println!("akamai_hash: {}", h2["akamai_fingerprint_hash"]);
                    if let Some(frames) = h2["sent_frames"].as_array() {
                        for frame in frames {
                            if frame["frame_type"] == "HEADERS" {
                                println!("h2_priority: {}", frame["priority"]);
                                // Print wire header names only; never reflect values.
                                if let Some(hdrs) = frame["headers"].as_array() {
                                    let names: Vec<&str> = hdrs
                                        .iter()
                                        .filter_map(|v| v.as_str())
                                        .map(|line| {
                                            if let Some(rest) = line.strip_prefix(':') {
                                                let end =
                                                    rest.find(':').map_or(line.len(), |i| i + 1);
                                                &line[..end]
                                            } else {
                                                line.split(':').next().unwrap_or(line)
                                            }
                                        })
                                        .collect();
                                    println!("h2_header_names: {names:?}");
                                }
                            }
                        }
                    }
                }
            }
        }
        SpikeDestination::BrowserLeaks => {
            println!("ja4: {}", json["ja4"]);
            println!("ja4_r: {}", json["ja4_r"]);
            println!("ja3n_hash: {}", json["ja3n_hash"]);
            println!("ja3n_text: {}", json["ja3n_text"]);
            println!("akamai_text: {}", json["akamai_text"]);
            println!("akamai_hash: {}", json["akamai_hash"]);
        }
        SpikeDestination::Loopback => {
            println!("ok: {}", json.get("ok").unwrap_or(&serde_json::Value::Null));
        }
    }
    Ok(())
}
