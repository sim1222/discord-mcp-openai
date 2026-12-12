//! The only operations this crate sends on a Discord Gateway, and what a
//! close code asks the client to do next.
//!
//! There is no generic "send this JSON" path: every outbound frame is a
//! [`GatewayOperation`], which can express a heartbeat (op 1, or op 40 in
//! the web client's dialect), IDENTIFY (op 2) and RESUME (op 6), nothing
//! else. Acks, presence updates (op 3), voice (op 4), member requests (op 8)
//! and guild subscriptions (op 37) cannot be built.

use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message as Frame;

use crate::{client_profile::ClientProfile, Token};

/// The presence an IDENTIFY declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdentifyPresence {
    /// Whatever the profile declares (none for the reader profile).
    Profile,
    /// The away form since `since_ms` (Unix milliseconds), whatever the
    /// profile: a long-lived session must not look active, or mobile push
    /// notifications would stop.
    Away { since_ms: i64 },
}

/// How a session heartbeats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeartbeatDialect {
    /// op 1 with the last sequence, which every client may send.
    Plain,
    /// op 40 QoS heartbeat, as the web client sends it from a background tab.
    Qos,
}

impl HeartbeatDialect {
    /// The dialect of a short observation presented as `profile`. The
    /// persistent session heartbeats with [`Self::Plain`] under every profile.
    pub(crate) fn of(profile: &ClientProfile) -> Self {
        match profile {
            ClientProfile::Reader => Self::Plain,
            ClientProfile::Browser(_) => Self::Qos,
        }
    }
}

/// Declares the kinds of outbound operation once: the enum, its opcodes, log
/// names and the list of every kind come from the same lines, so a kind
/// cannot be added without being listed.
macro_rules! outbound_kinds {
    ($($(#[$doc:meta])* $kind:ident = $opcode:literal as $name:literal),+ $(,)?) => {
        /// Every kind of frame this crate can send.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum OperationKind {
            $($(#[$doc])* $kind),+
        }

        impl OperationKind {
            /// Every kind, generated with the enum; the allowlist tests
            /// walk it.
            #[cfg(test)]
            pub(crate) const ALL: &'static [Self] = &[$(Self::$kind),+];

            pub(crate) fn opcode(self) -> u64 {
                match self {
                    $(Self::$kind => $opcode),+
                }
            }

            /// The kind's name in logs; a log line never carries a payload.
            pub(crate) fn name(self) -> &'static str {
                match self {
                    $(Self::$kind => $name),+
                }
            }
        }
    };
}

outbound_kinds! {
    /// op 1 with the last sequence.
    PlainHeartbeat = 1 as "heartbeat",
    Identify = 2 as "identify",
    Resume = 6 as "resume",
    /// op 40, the web client's QoS heartbeat.
    QosHeartbeat = 40 as "qos_heartbeat",
}

impl OperationKind {
    /// Whether a session presented as `profile` may send this kind: op 1
    /// under every profile, op 40 only in the dialect of a profile that has
    /// it.
    pub(crate) fn allowed_for(self, profile: &ClientProfile) -> bool {
        match self {
            Self::QosHeartbeat => HeartbeatDialect::of(profile) == HeartbeatDialect::Qos,
            Self::PlainHeartbeat | Self::Identify | Self::Resume => true,
        }
    }
}

pub(crate) enum GatewayOperation<'a> {
    Heartbeat {
        seq: Option<u64>,
        dialect: HeartbeatDialect,
    },
    Identify {
        token: &'a Token,
        profile: &'a ClientProfile,
        presence: IdentifyPresence,
    },
    Resume {
        token: &'a Token,
        session_id: &'a str,
        seq: Option<u64>,
    },
}

impl GatewayOperation<'_> {
    pub(crate) fn kind(&self) -> OperationKind {
        match self {
            Self::Heartbeat {
                dialect: HeartbeatDialect::Plain,
                ..
            } => OperationKind::PlainHeartbeat,
            Self::Heartbeat {
                dialect: HeartbeatDialect::Qos,
                ..
            } => OperationKind::QosHeartbeat,
            Self::Identify { .. } => OperationKind::Identify,
            Self::Resume { .. } => OperationKind::Resume,
        }
    }

    #[cfg(test)]
    pub(crate) fn payload(&self) -> Value {
        serde_json::from_str(&self.text()).expect("operations serialize to JSON")
    }

    /// The frame text. Heartbeats and RESUME keep the web client's key
    /// order (`op` first); IDENTIFY's keys are alphabetical. Never log it:
    /// IDENTIFY and RESUME carry the token.
    fn text(&self) -> String {
        let number =
            |value: Option<u64>| value.map_or_else(|| "null".to_owned(), |n| n.to_string());
        let string = |value: &str| Value::from(value).to_string();
        match self {
            Self::Heartbeat {
                seq,
                dialect: HeartbeatDialect::Plain,
            } => format!(r#"{{"op":1,"d":{}}}"#, number(*seq)),
            // The shape and `ver` are the web client's; `active:false` and no
            // reasons are inferred for an unfocused tab.
            Self::Heartbeat {
                seq,
                dialect: HeartbeatDialect::Qos,
            } => format!(
                r#"{{"op":40,"d":{{"seq":{},"qos":{{"active":false,"ver":32,"reasons":[]}}}}}}"#,
                number(*seq)
            ),
            Self::Identify {
                token,
                profile,
                presence,
            } => {
                let mut d = json!({
                    "token":token.expose(),"capabilities":profile.capabilities(),
                    "properties":profile.identify_properties(),
                    "compress":false,"client_state":{"guild_versions":{}}
                });
                let presence = match presence {
                    IdentifyPresence::Profile => profile.identify_presence(),
                    IdentifyPresence::Away { since_ms } => {
                        Some(crate::client_profile::away_presence(*since_ms))
                    }
                };
                if let Some(presence) = presence {
                    d["presence"] = presence;
                }
                json!({"op":2,"d":d}).to_string()
            }
            Self::Resume {
                token,
                session_id,
                seq,
            } => format!(
                r#"{{"op":6,"d":{{"token":{},"session_id":{},"seq":{}}}}}"#,
                string(token.expose()),
                string(session_id),
                number(*seq)
            ),
        }
    }
}

/// An operation was not sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SendError {
    /// The profile may not send this kind; nothing reached the socket.
    #[error("gateway operation not allowed for the client profile")]
    NotAllowed,
    #[error("gateway send failed")]
    Transport,
}

/// The only way a frame reaches a Gateway socket: an allowlisted operation of
/// a kind `profile` may send. Each frame sent is logged at `info` by opcode
/// and kind, never with its payload.
pub(crate) async fn send<S>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    operation: &GatewayOperation<'_>,
    profile: &ClientProfile,
) -> Result<(), SendError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use futures::SinkExt;
    let kind = operation.kind();
    if !kind.allowed_for(profile) {
        tracing::error!(
            opcode = kind.opcode(),
            "gateway operation refused for the profile"
        );
        return Err(SendError::NotAllowed);
    }
    let sent = socket.send(Frame::Text(operation.text().into())).await;
    let (op, kind) = (kind.opcode(), kind.name());
    match sent {
        Ok(()) => {
            tracing::info!(op, kind, "gateway op sent");
            Ok(())
        }
        Err(_) => {
            tracing::warn!(op, kind, "gateway op could not be sent");
            Err(SendError::Transport)
        }
    }
}

/// What a Gateway close code asks the client to do next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseAction {
    /// Reconnect and RESUME the session.
    Resume,
    /// The session is gone: IDENTIFY a new one.
    Reidentify,
    /// Never reconnect: 4004 (authentication failed), 4010–4014 (shard,
    /// version or intents a retry cannot fix) and 4015 (too many user
    /// sessions, where retrying would compete with the user's own clients).
    Stop,
}

/// The action for a close `code`; `None` (no close code) resumes.
pub(crate) fn close_action(code: Option<u16>) -> CloseAction {
    match code {
        Some(4004 | 4010..=4015) => CloseAction::Stop,
        Some(4007 | 4009) => CloseAction::Reidentify,
        _ => CloseAction::Resume,
    }
}

/// The WebSocket upgrade request for `url` with `profile`'s handshake headers.
pub(crate) fn gateway_request(
    url: &str,
    profile: &ClientProfile,
) -> Option<tokio_tungstenite::tungstenite::handshake::client::Request> {
    use tokio_tungstenite::tungstenite::{
        client::IntoClientRequest,
        http::{HeaderName, HeaderValue},
    };
    let mut request = url.into_client_request().ok()?;
    for (name, value) in profile.gateway_handshake_headers() {
        let value = HeaderValue::from_str(&value).ok()?;
        request
            .headers_mut()
            .insert(HeaderName::from_static(name), value);
    }
    Some(request)
}

/// READY `resume_gateway_url` with `profile`'s query, or `None` when it is
/// not a `wss://` URL on `discord.gg`: the token is never sent elsewhere.
pub(crate) fn resume_url(resume_gateway_url: &str, profile: &ClientProfile) -> Option<String> {
    let rest = resume_gateway_url.strip_prefix("wss://")?;
    let host = rest.split(['/', '?', '#']).next()?.to_ascii_lowercase();
    let label_ok = |label: &str| {
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    };
    let on_discord = host == "discord.gg" || host.ends_with(".discord.gg");
    if !on_discord || !host.split('.').all(label_ok) {
        return None;
    }
    let query = profile.gateway_url().split_once('?')?.1;
    Some(format!("wss://{host}/?{query}"))
}

/// A close handshake did not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("gateway close handshake failed")]
pub(crate) struct CloseFailed;

/// Close `socket` with `code` and wait for the peer's close. A code other
/// than 1000 or 1001 keeps the Gateway session resumable. When the peer
/// closed first, the reply on the wire echoes the peer's code instead, and
/// the log says so.
pub(crate) async fn close_socket<S>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    code: u16,
) -> Result<(), CloseFailed>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{
        error::ProtocolError,
        protocol::{frame::coding::CloseCode, CloseFrame},
        Error,
    };
    let close = socket
        .close(Some(CloseFrame {
            code: CloseCode::from(code),
            reason: "".into(),
        }))
        .await;
    // Receiving a peer close queues its reply; flush it even if a new close is rejected.
    let flushed = socket.flush().await;
    match (&close, &flushed) {
        (Ok(()), _) => tracing::info!(close_code = code, "gateway close sent"),
        (Err(Error::Protocol(ProtocolError::SendAfterClosing)), Ok(())) => {
            tracing::info!("gateway close echoed")
        }
        _ => tracing::warn!(close_code = code, "gateway close could not be sent"),
    }
    flushed.map_err(|_| CloseFailed)?;
    close.map_err(|_| CloseFailed)?;
    while let Some(frame) = socket.next().await {
        match frame {
            Ok(Frame::Close(_)) => {
                socket.flush().await.map_err(|_| CloseFailed)?;
                return Ok(());
            }
            Ok(_) => {}
            Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed) => return Ok(()),
            Err(_) => return Err(CloseFailed),
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn browser_profile() -> ClientProfile {
        ClientProfile::Browser(
            crate::client_profile::BrowserFingerprint::new(
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36",
                692_354,
                "en-US",
                "UTC",
                crate::client_profile::LaunchIds::generate(),
            )
            .unwrap(),
        )
    }

    /// The opcodes a profile's session may send, from the kinds.
    pub(crate) fn allowed_opcodes(profile: &ClientProfile) -> Vec<u64> {
        let mut opcodes: Vec<u64> = OperationKind::ALL
            .iter()
            .filter(|kind| kind.allowed_for(profile))
            .map(|kind| kind.opcode())
            .collect();
        opcodes.sort_unstable();
        opcodes
    }

    /// One operation of `kind`; exhaustive, so every kind has an example.
    fn example<'a>(
        kind: OperationKind,
        token: &'a Token,
        profile: &'a ClientProfile,
    ) -> GatewayOperation<'a> {
        match kind {
            OperationKind::PlainHeartbeat => GatewayOperation::Heartbeat {
                seq: Some(3),
                dialect: HeartbeatDialect::Plain,
            },
            OperationKind::QosHeartbeat => GatewayOperation::Heartbeat {
                seq: Some(3),
                dialect: HeartbeatDialect::Qos,
            },
            OperationKind::Identify => GatewayOperation::Identify {
                token,
                profile,
                presence: IdentifyPresence::Away { since_ms: 1 },
            },
            OperationKind::Resume => GatewayOperation::Resume {
                token,
                session_id: "abc",
                seq: Some(4),
            },
        }
    }

    #[test]
    fn the_wire_can_carry_only_heartbeats_identify_and_resume() {
        let every: Vec<u64> = OperationKind::ALL
            .iter()
            .map(|kind| kind.opcode())
            .collect();
        assert_eq!(every, [1, 2, 6, 40], "a new outbound kind needs a decision");
        assert_eq!(allowed_opcodes(&ClientProfile::Reader), [1, 2, 6]);
        // op 1 for the persistent session, op 40 for the browser one-shot.
        assert_eq!(allowed_opcodes(&browser_profile()), [1, 2, 6, 40]);
        let token = Token::new("secret-value").unwrap();
        for profile in [ClientProfile::Reader, browser_profile()] {
            for &kind in OperationKind::ALL {
                let operation = example(kind, &token, &profile);
                assert_eq!(operation.kind(), kind);
                assert_eq!(operation.payload()["op"], kind.opcode());
                assert!(operation.payload()["d"].get("intents").is_none());
            }
        }
    }

    #[tokio::test]
    async fn send_refuses_a_kind_the_profile_may_not_send() {
        let token = Token::new("secret-value").unwrap();
        let (client, server) = tokio::io::duplex(4096);
        let mut client = tokio_tungstenite::WebSocketStream::from_raw_socket(
            client,
            tokio_tungstenite::tungstenite::protocol::Role::Client,
            None,
        )
        .await;
        let mut server = tokio_tungstenite::WebSocketStream::from_raw_socket(
            server,
            tokio_tungstenite::tungstenite::protocol::Role::Server,
            None,
        )
        .await;
        let reader = ClientProfile::Reader;
        let qos = example(OperationKind::QosHeartbeat, &token, &reader);
        assert_eq!(
            send(&mut client, &qos, &reader).await,
            Err(SendError::NotAllowed)
        );
        let plain = example(OperationKind::PlainHeartbeat, &token, &reader);
        send(&mut client, &plain, &reader).await.unwrap();
        use futures::StreamExt;
        let Some(Ok(Frame::Text(text))) = server.next().await else {
            panic!("no frame")
        };
        assert_eq!(
            text.as_str(),
            r#"{"op":1,"d":3}"#,
            "the refused op never reached the wire"
        );
    }

    #[test]
    fn kinds_have_log_names_without_payloads() {
        let names: Vec<&str> = OperationKind::ALL.iter().map(|kind| kind.name()).collect();
        assert_eq!(names, ["heartbeat", "identify", "resume", "qos_heartbeat"]);
    }

    #[tokio::test]
    async fn sends_and_client_closes_are_logged_by_op_and_kind_only() {
        let captured = crate::test_log::Captured::default();
        let _default = captured.install(tracing::Level::INFO);
        let token = Token::new("FAKE-TOKEN-protocol-DO-NOT-LOG").unwrap();
        let (client, server) = tokio::io::duplex(1 << 16);
        let mut client = tokio_tungstenite::WebSocketStream::from_raw_socket(
            client,
            tokio_tungstenite::tungstenite::protocol::Role::Client,
            None,
        )
        .await;
        let mut server = tokio_tungstenite::WebSocketStream::from_raw_socket(
            server,
            tokio_tungstenite::tungstenite::protocol::Role::Server,
            None,
        )
        .await;
        let reader = ClientProfile::Reader;
        for kind in [
            OperationKind::Identify,
            OperationKind::Resume,
            OperationKind::PlainHeartbeat,
        ] {
            send(&mut client, &example(kind, &token, &reader), &reader)
                .await
                .unwrap();
        }
        // Reading on past the close sends the peer's reply.
        let closing = tokio::spawn(async move {
            use futures::StreamExt;
            while let Some(Ok(_)) = server.next().await {}
        });
        close_socket(&mut client, 4000).await.unwrap();
        closing.await.unwrap();
        let logs = captured.text();
        for line in [
            "gateway op sent op=2 kind=\"identify\"",
            "gateway op sent op=6 kind=\"resume\"",
            "gateway op sent op=1 kind=\"heartbeat\"",
            "gateway close sent close_code=4000",
        ] {
            assert!(captured.has_line_ending(line), "{line} missing: {logs}");
        }
        assert!(!logs.contains("FAKE-TOKEN"), "token leaked: {logs}");
        assert!(!logs.contains("session_id"), "payload leaked: {logs}");
    }

    /// After Discord closed first, the wire carries the library's echo of
    /// Discord's code, never the code asked for: the log says so.
    #[tokio::test]
    async fn closing_after_the_peer_closed_is_logged_as_its_echo() {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::protocol::{
            frame::coding::CloseCode, CloseFrame, Role,
        };
        let captured = crate::test_log::Captured::default();
        let _default = captured.install(tracing::Level::INFO);
        let (client, server) = tokio::io::duplex(1 << 16);
        let mut client =
            tokio_tungstenite::WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut server =
            tokio_tungstenite::WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        server
            .send(Frame::Close(Some(CloseFrame {
                code: CloseCode::from(4003),
                reason: "Not authenticated.".into(),
            })))
            .await
            .unwrap();
        assert!(matches!(client.next().await, Some(Ok(Frame::Close(_)))));
        let _ = close_socket(&mut client, 1000).await;
        match server.next().await {
            Some(Ok(Frame::Close(Some(close)))) => assert_eq!(u16::from(close.code), 4003),
            other => panic!("expected the echo, got {other:?}"),
        }
        let logs = captured.text();
        assert!(
            captured.has_line_ending("gateway close echoed"),
            "echo missing: {logs}"
        );
        assert!(!logs.contains("gateway close sent"), "{logs}");
    }

    #[test]
    fn heartbeats_and_resume_keep_the_web_clients_key_order() {
        let token = Token::new("secret-value").unwrap();
        let profile = ClientProfile::Reader;
        assert_eq!(
            example(OperationKind::QosHeartbeat, &token, &profile).text(),
            r#"{"op":40,"d":{"seq":3,"qos":{"active":false,"ver":32,"reasons":[]}}}"#
        );
        assert_eq!(
            GatewayOperation::Heartbeat {
                seq: None,
                dialect: HeartbeatDialect::Plain
            }
            .text(),
            r#"{"op":1,"d":null}"#
        );
        let tricky = Token::new("se\"cret").unwrap();
        assert_eq!(
            GatewayOperation::Resume {
                token: &tricky,
                session_id: "abc",
                seq: None
            }
            .text(),
            r#"{"op":6,"d":{"token":"se\"cret","session_id":"abc","seq":null}}"#
        );
    }

    #[test]
    fn heartbeat_dialects_are_op1_for_reader_and_the_qos_op40_for_browser() {
        let plain = GatewayOperation::Heartbeat {
            seq: Some(7),
            dialect: HeartbeatDialect::of(&ClientProfile::Reader),
        };
        assert_eq!(plain.payload(), json!({"op":1,"d":7}));
        let qos = GatewayOperation::Heartbeat {
            seq: None,
            dialect: HeartbeatDialect::of(&browser_profile()),
        };
        assert_eq!(
            qos.payload(),
            json!({"op":40,"d":{"seq":null,"qos":{"active":false,"ver":32,"reasons":[]}}})
        );
    }

    #[test]
    fn away_identify_carries_the_exact_away_presence_for_both_profiles() {
        let token = Token::new("secret-value").unwrap();
        for profile in [ClientProfile::Reader, browser_profile()] {
            let payload = GatewayOperation::Identify {
                token: &token,
                profile: &profile,
                presence: IdentifyPresence::Away {
                    since_ms: 1_765_500_000_000,
                },
            }
            .payload();
            assert_eq!(
                payload["d"]["presence"],
                json!({"status":"idle","since":1_765_500_000_000_i64,"activities":[],"afk":true}),
                "{}",
                profile.name()
            );
            assert_eq!(payload["d"]["properties"], profile.identify_properties());
            assert_eq!(payload["d"]["capabilities"], profile.capabilities());
        }
    }

    #[test]
    fn reader_identify_is_pinned_byte_for_byte() {
        let token = Token::new("secret-value").unwrap();
        let identify = GatewayOperation::Identify {
            token: &token,
            profile: &ClientProfile::Reader,
            presence: IdentifyPresence::Profile,
        };
        assert_eq!(
            identify.payload().to_string(),
            r#"{"d":{"capabilities":1734653,"client_state":{"guild_versions":{}},"compress":false,"properties":{"browser":"Discord Reader","device":"Discord Reader","os":"linux"},"token":"secret-value"},"op":2}"#
        );
    }

    #[test]
    fn resume_carries_session_and_sequence() {
        let token = Token::new("secret-value").unwrap();
        let payload = GatewayOperation::Resume {
            token: &token,
            session_id: "session-1",
            seq: Some(42),
        }
        .payload();
        assert_eq!(
            payload,
            json!({"op":6,"d":{"token":"secret-value","session_id":"session-1","seq":42}})
        );
    }

    #[test]
    fn close_codes_map_to_resume_reidentify_or_stop() {
        for code in [4004, 4010, 4011, 4012, 4013, 4014, 4015] {
            assert_eq!(close_action(Some(code)), CloseAction::Stop, "{code}");
        }
        for code in [4007, 4009] {
            assert_eq!(close_action(Some(code)), CloseAction::Reidentify, "{code}");
        }
        for code in [1000, 1001, 1006, 4000, 4001, 4002, 4003, 4005, 4008, 4016] {
            assert_eq!(close_action(Some(code)), CloseAction::Resume, "{code}");
        }
        assert_eq!(close_action(None), CloseAction::Resume);
    }

    #[test]
    fn resume_urls_stay_on_discord_with_the_profile_query() {
        let reader = ClientProfile::Reader;
        assert_eq!(
            resume_url("wss://gateway-us-east1-b.discord.gg", &reader).as_deref(),
            Some("wss://gateway-us-east1-b.discord.gg/?v=9&encoding=json")
        );
        assert_eq!(
            resume_url("wss://gateway.discord.gg/", &browser_profile()).as_deref(),
            Some("wss://gateway.discord.gg/?encoding=json&v=9")
        );
        for refused in [
            "ws://gateway.discord.gg",
            "https://gateway.discord.gg",
            "wss://evil.example",
            "wss://discord.gg.evil.example",
            "wss://user@gateway.discord.gg",
            "wss://gateway.discord.gg:443",
            "wss://xdiscord.gg",
            "",
        ] {
            assert_eq!(resume_url(refused, &reader), None, "{refused}");
        }
    }
}
