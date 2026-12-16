//! Phase 1 spike: send one GET to an allowlisted TLS/HTTP2 fingerprint echo
//! service (or an explicitly gated numeric loopback server) using either
//! `rustls` or the `wreq` Chromium emulation stack.
//!
//! Usage:
//!   cargo run -p discord-api --features chromium-transport --example chromium_transport_spike -- \
//!     [--transport rustls|chromium] [--with-discord-headers] [--allow-loopback] [peet|browserleaks|URL]

use std::process::ExitCode;

use discord_api::{
    client_profile::{BrowserFingerprint, LaunchIds},
    transport::{
        chromium_spike::{format_spike_summary, parse_cli_args, SpikeClient, SPIKE_USAGE},
        HTTP_TRANSPORT_ENV,
    },
};

const DEFAULT_ACCEPT_LANGUAGE: &str = "ja,en-US;q=0.9,en;q=0.8";
const EDGE_148_LINUX_UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0";

#[tokio::main]
async fn main() -> ExitCode {
    let env_val = std::env::var(HTTP_TRANSPORT_ENV).ok();
    let parsed = match parse_cli_args(std::env::args().skip(1), env_val.as_deref()) {
        Ok(parsed) => parsed,
        Err(msg) => {
            eprintln!("error: {msg}");
            return ExitCode::FAILURE;
        }
    };
    if parsed.help {
        println!("{SPIKE_USAGE}");
        return ExitCode::SUCCESS;
    }

    let fingerprint = match BrowserFingerprint::new(
        EDGE_148_LINUX_UA,
        693_686,
        "ja",
        "Asia/Tokyo",
        LaunchIds::generate(),
    ) {
        Ok(fp) => fp,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let client = match SpikeClient::build(
        parsed.kind,
        &fingerprint,
        Some(DEFAULT_ACCEPT_LANGUAGE),
        parsed.include_app_headers,
    ) {
        Ok(client) => client,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let json = match client.get_json(&parsed.target).await {
        Ok(json) => json,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    match format_spike_summary(
        parsed.kind,
        parsed.target.destination(),
        parsed.include_app_headers,
        &json,
    ) {
        Ok(summary) => {
            print!("{summary}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
