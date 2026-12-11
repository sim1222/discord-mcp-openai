//! What each client profile actually puts on the REST wire.

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use discord_api::{
    client_profile::{BrowserFingerprint, ClientProfile, LaunchIds},
    DiscordClient, DiscordError, DiscordRequest, Token, TokenKind,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

const SECRET: &str = "FAKE-TOKEN-wire-test-DO-NOT-LEAK";

/// Headers of the one request `send` makes, keyed by lower-case name.
async fn request_headers(build: impl FnOnce(String) -> DiscordClient) -> BTreeMap<String, String> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        lines.next_line().await.unwrap().unwrap();
        let mut headers = BTreeMap::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
        }
        write
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}")
            .await
            .unwrap();
        headers
    });
    client
        .execute(DiscordRequest::GetCurrentUser)
        .await
        .unwrap();
    server.await.unwrap()
}

fn reader_client(base: String) -> DiscordClient {
    DiscordClient::with_options(Token::new(SECRET).unwrap(), TokenKind::User, base, 1).unwrap()
}

const PROFILE_HEADERS: [&str; 13] = [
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
    "sec-fetch-site",
    "origin",
];

#[tokio::test]
async fn reader_rest_request_is_pinned() {
    let headers = request_headers(reader_client).await;
    assert_eq!(
        headers.keys().collect::<Vec<_>>(),
        ["accept", "authorization", "host", "user-agent"]
    );
    assert_eq!(headers["accept"], "*/*");
    assert_eq!(
        headers["user-agent"],
        concat!(
            "discord-reader/",
            env!("CARGO_PKG_VERSION"),
            " (read-only; +https://github.com/openai/discord-reader)"
        )
    );
    for name in PROFILE_HEADERS {
        assert!(!headers.contains_key(name), "{name}: {headers:?}");
    }
    assert!(!headers.contains_key("accept-encoding"), "{headers:?}");
    assert_eq!(headers["authorization"], SECRET);
}

const EDGE_159: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0";

fn browser_profile() -> ClientProfile {
    ClientProfile::Browser(
        BrowserFingerprint::new(EDGE_159, 692_354, "ja", "Asia/Tokyo", LaunchIds::generate())
            .unwrap(),
    )
}

fn browser_client(base: String) -> DiscordClient {
    reader_client(base)
        .with_client_profile(browser_profile())
        .unwrap()
}

#[tokio::test]
async fn browser_rest_request_carries_one_consistent_fingerprint() {
    let headers = request_headers(browser_client).await;
    assert_eq!(
        headers.keys().collect::<Vec<_>>(),
        [
            "accept",
            "accept-language",
            "authorization",
            "host",
            "referer",
            "sec-ch-ua",
            "sec-ch-ua-mobile",
            "sec-ch-ua-platform",
            "sec-fetch-dest",
            "sec-fetch-mode",
            "sec-fetch-site",
            "user-agent",
            "x-debug-options",
            "x-discord-locale",
            "x-discord-timezone",
            "x-super-properties"
        ]
    );
    assert_eq!(headers["user-agent"], EDGE_159);
    assert_eq!(headers["accept"], "*/*");
    assert_eq!(headers["accept-language"], "ja");
    assert_eq!(headers["referer"], "https://discord.com/channels/@me");
    assert_eq!(headers["sec-fetch-dest"], "empty");
    assert_eq!(headers["sec-fetch-mode"], "cors");
    assert_eq!(headers["sec-fetch-site"], "same-origin");
    let properties: serde_json::Value =
        serde_json::from_slice(&STANDARD.decode(&headers["x-super-properties"]).unwrap()).unwrap();
    assert_eq!(properties["browser_user_agent"], EDGE_159);
    assert_eq!(properties["browser"], "Edge");
    assert_eq!(properties["browser_version"], "159.0.0.0");
    assert_eq!(
        headers["sec-ch-ua"],
        r#""Microsoft Edge";v="159", "Not/A)Brand";v="8", "Chromium";v="159""#
    );
    assert_eq!(headers["sec-ch-ua-mobile"], "?0");
    assert_eq!(headers["sec-ch-ua-platform"], "\"Linux\"");
    assert_eq!(properties["client_build_number"], 692_354);
    assert_eq!(properties["system_locale"], "ja");
    assert_eq!(headers["x-discord-locale"], "ja");
    assert_eq!(headers["x-discord-timezone"], "Asia/Tokyo");
    assert_eq!(headers["x-debug-options"], "bugReporterEnabled");
    assert!(!headers.contains_key("origin"), "{headers:?}");
    assert!(!headers.contains_key("accept-encoding"), "{headers:?}");
    assert_eq!(headers["authorization"], SECRET);
    for (name, value) in &headers {
        if name != "authorization" {
            assert!(!value.contains(SECRET), "{name}");
        }
    }
}

#[tokio::test]
async fn reader_profile_applied_explicitly_changes_nothing() {
    let mut explicit = request_headers(|base| {
        reader_client(base)
            .with_client_profile(ClientProfile::Reader)
            .unwrap()
    })
    .await;
    let mut default = request_headers(reader_client).await;
    for headers in [&mut default, &mut explicit] {
        headers.remove("host");
    }
    assert_eq!(explicit, default);
}

#[test]
fn client_debug_shows_the_profile_but_never_the_token() {
    let client = browser_client("http://127.0.0.1:9".into());
    assert_eq!(client.client_profile().name(), "browser");
    let debug = format!("{client:?}");
    assert!(!debug.contains(SECRET), "{debug}");
    assert!(debug.contains("browser"), "{debug}");
}

/// Switches a reader client capped at `limit` concurrent requests to the
/// browser profile after one request, then sends two requests together.
/// Returns the most requests the server held at once, and the client.
async fn browser_after_reader(limit: usize) -> (usize, DiscordClient) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (counting, highest) = (Arc::clone(&in_flight), Arc::clone(&peak));
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (in_flight, peak) = (Arc::clone(&counting), Arc::clone(&highest));
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let mut lines = BufReader::new(read).lines();
                while let Some(line) = lines.next_line().await.unwrap() {
                    if line.is_empty() {
                        break;
                    }
                }
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(150)).await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                write
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n[]")
                    .await
                    .unwrap();
            });
        }
    });
    let messages = |channel_id: &str| DiscordRequest::GetMessages {
        channel_id: channel_id.into(),
        limit: 1,
        before: None,
        after: None,
        around: None,
    };
    let reader =
        DiscordClient::with_options(Token::new(SECRET).unwrap(), TokenKind::User, base, limit)
            .unwrap();
    reader.execute(messages("1")).await.unwrap();
    let client = reader.with_client_profile(browser_profile()).unwrap();
    let (first, second) =
        tokio::join!(client.execute(messages("2")), client.execute(messages("3")));
    first.unwrap();
    second.unwrap();
    (peak.load(Ordering::SeqCst), client)
}

#[tokio::test]
async fn with_client_profile_keeps_metrics_and_the_concurrency_cap() {
    for limit in [1, 2] {
        let (peak, client) = browser_after_reader(limit).await;
        assert_eq!(peak, limit, "concurrency cap {limit}");
        assert_eq!(client.metrics().snapshot().http_requests, 3);
    }
}

#[test]
fn browser_profile_is_refused_with_a_bot_token() {
    let bot = DiscordClient::with_options(
        Token::new(SECRET).unwrap(),
        TokenKind::Bot,
        "http://127.0.0.1:9".into(),
        1,
    )
    .unwrap();
    let error = bot.with_client_profile(browser_profile()).unwrap_err();
    assert!(
        matches!(error, DiscordError::ProfileRequiresUserToken),
        "{error:?}"
    );
    assert!(!error.to_string().contains(SECRET));

    let bot = DiscordClient::with_options(
        Token::new(SECRET).unwrap(),
        TokenKind::Bot,
        "http://127.0.0.1:9".into(),
        1,
    )
    .unwrap();
    assert!(bot.with_client_profile(ClientProfile::Reader).is_ok());
}
