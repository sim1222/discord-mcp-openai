//! Account read-state observations from Discord's user Gateway.

use crate::{
    client_profile::ClientProfile,
    credential::CredentialRejection,
    gateway_protocol::{self, GatewayOperation, HeartbeatDialect, IdentifyPresence},
    gateway_session::{record_hold, Hold, HoldLedger},
    types::Channel,
    Token,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashSet, future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio_tungstenite::tungstenite::Message as Frame;
use tracing::{debug, warn};

/// An observed Discord channel read position and notification count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadStateObservation {
    pub channel_id: String,
    pub last_read_message_id: Option<String>,
    pub discord_mention_count: Option<u64>,
    pub observed_at: String,
    pub version: Option<String>,
    pub availability: String,
    pub reason: Option<String>,
}

/// Account state received at one Gateway READY boundary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountObservation {
    pub account_user_id: String,
    pub observed_at: String,
    pub version: Option<String>,
    pub partial: bool,
    pub read_states: Vec<ReadStateObservation>,
    pub channels: Vec<Channel>,
    pub inventory_complete: bool,
    #[serde(default)]
    pub inventory_errors: Vec<String>,
}

/// Observe account state without acknowledging messages or changing settings.
pub trait AccountObserver {
    /// Observe the account once. A credential rejection or a required action
    /// the observation meets is recorded in `holds` before it answers, also
    /// when the caller stopped waiting.
    ///
    /// The session keeps `lease` until it has ended, its cleanup included,
    /// also when the caller stopped waiting earlier; an observation that
    /// opens no session drops it when it answers. A caller that hands in a
    /// lock guard keeps sessions from overlapping.
    fn observe_account(
        &self,
        holds: Arc<dyn HoldLedger>,
        lease: impl Send + 'static,
    ) -> impl Future<Output = Result<AccountObservation, ObservationError>> + Send;
}

/// What a Gateway session needs from the credential it identifies with.
///
/// The session reports READY and close outcomes through this port itself,
/// before it answers its caller, so they take effect even when the caller
/// stopped waiting.
pub(crate) trait GatewayCredential: Send + Sync {
    /// The token to IDENTIFY with now and its generation, or the rejection
    /// that forbids sending it. Called right before IDENTIFY is sent.
    fn identify_token(&self) -> Result<(u64, Token), CredentialRejection>;
    /// READY arrived for the session identified with `generation`;
    /// `replacement` is its `auth_token`, when Discord issued a usable one.
    /// Returns the generation the connection holds now: the replacement's
    /// when it was adopted, so a later close judges the token in use.
    fn on_ready(&self, generation: u64, replacement: Option<Token>) -> u64;
    /// The Gateway closed the session identified with `generation`. Returns
    /// the rejection in force when this close rejected the credential.
    fn on_close(&self, generation: u64, close_code: u16) -> Option<CredentialRejection>;
}

/// Fixed failure categories never contain credentials or remote payloads.
///
/// [`ObservationError::Closed`] keeps Discord's close reason, capped at 100
/// characters, for logs; its `Display` omits it.
#[derive(Debug, thiserror::Error)]
pub enum ObservationError {
    #[error("account read state requires user authentication")]
    Unsupported,
    #[error("gateway connection or read failed")]
    Transport,
    #[error("gateway observation timed out")]
    Timeout,
    /// The Gateway closed the session; `code` is `None` without a close code.
    #[error("gateway closed the session ({})", match .code {
        Some(code) => format!("close code {code}"),
        None => "no close code".to_owned(),
    })]
    Closed { code: Option<u16>, reason: String },
    /// Opcode 9: Discord invalidated the session.
    #[error("gateway invalidated the session")]
    InvalidSession,
    /// Opcode 7: Discord asked the client to reconnect.
    #[error("gateway requested a reconnect")]
    ReconnectRequested,
    /// A heartbeat went unacknowledged for a whole interval.
    #[error("gateway stopped acknowledging heartbeats")]
    HeartbeatTimeout,
    /// The WebSocket upgrade was answered with a non-101 HTTP status.
    #[error("gateway refused the websocket upgrade (HTTP {http_status})")]
    UpgradeRejected { http_status: u16 },
    #[error("gateway returned an invalid account observation")]
    InvalidPayload,
    /// Discord rejected the credential; no new request starts with it.
    #[error("discord rejected the credential")]
    CredentialRejected(Box<CredentialRejection>),
}

/// Longest close reason kept in [`ObservationError::Closed`].
pub(crate) const MAX_CLOSE_REASON_CHARS: usize = 100;

/// What READY says about the credential. Kept out of [`AccountObservation`]
/// so the replacement token is never serialized or stored.
#[derive(Debug)]
pub(crate) struct ReadyCredential {
    /// READY `auth_token`, when it is a usable token.
    pub(crate) replacement: Option<Token>,
    /// Whether READY carried a non-null `auth_token`, usable or not.
    pub(crate) auth_token_present: bool,
    /// Whether READY carried a non-null `required_action`; `None` when its
    /// data was not an object, so nothing can be said.
    pub(crate) required_action: Option<bool>,
}

impl ReadyCredential {
    pub(crate) fn from_ready(value: &Value) -> Self {
        let present = |field: &str| value.get(field).is_some_and(|v| !v.is_null());
        Self {
            replacement: value
                .get("auth_token")
                .and_then(Value::as_str)
                .and_then(|raw| Token::new(raw).ok()),
            auth_token_present: present("auth_token"),
            required_action: value.is_object().then(|| present("required_action")),
        }
    }
}

pub(crate) fn snowflake(value: &Value) -> Option<String> {
    value
        .as_str()
        .filter(|id| id.parse::<u64>().is_ok_and(|n| n > 0))
        .map(str::to_owned)
}

/// The channels and threads a guild object of READY or `GUILD_CREATE`
/// lists, with their guild set. Unreadable entries and lists are recorded in
/// `errors`.
pub(crate) fn guild_channels(guild: &Value, id: &str, errors: &mut Vec<String>) -> Vec<Channel> {
    let mut channels = Vec::new();
    let channel_list = if guild["data_mode"] == "partial" {
        &guild["partial_updates"]["channels"]
    } else {
        &guild["channels"]
    };
    for (field, required) in [(channel_list, true), (&guild["threads"], false)] {
        if let Some(list) = field.as_array() {
            for c in list {
                if let Ok(mut channel) = serde_json::from_value::<Channel>(c.clone()) {
                    channel.guild_id = Some(id.to_owned());
                    channels.push(channel);
                } else {
                    errors.push("channel_parse_failed".into());
                }
            }
        } else if required || !field.is_null() {
            errors.push("channel_list_unavailable".into());
        }
    }
    channels
}

impl AccountObservation {
    pub(crate) fn from_ready(value: &Value, at: &str) -> Result<Self, ObservationError> {
        Ok(Self::from_ready_listing(value, at)?.0)
    }

    /// The observation READY gives, and the ids of the guilds whose channel
    /// lists did not all parse.
    ///
    /// Only a READY without a valid user id or a read-state entry list
    /// fails. A read-state entry with an invalid id is skipped, and every
    /// entry of an id listed twice is dropped; either makes the read states
    /// partial.
    pub(crate) fn from_ready_listing(
        value: &Value,
        at: &str,
    ) -> Result<(Self, HashSet<String>), ObservationError> {
        let account_user_id =
            snowflake(&value["user"]["id"]).ok_or(ObservationError::InvalidPayload)?;
        let state = value
            .get("read_state")
            .ok_or(ObservationError::InvalidPayload)?;
        let entries = state["entries"]
            .as_array()
            .ok_or(ObservationError::InvalidPayload)?;
        let version = state.get("version").and_then(|v| {
            v.as_str()
                .map(str::to_owned)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        });
        let mut partial = state["partial"].as_bool().unwrap_or(true);
        let mut read_states = Vec::new();
        let mut seen = HashSet::new();
        let mut duplicated = HashSet::new();
        for entry in entries {
            if entry
                .get("read_state_type")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                != 0
            {
                continue;
            }
            let Some(channel_id) = snowflake(&entry["id"]) else {
                partial = true;
                continue;
            };
            if !seen.insert(channel_id.clone()) {
                duplicated.insert(channel_id);
                continue;
            }
            let count = entry.get("mention_count").and_then(Value::as_u64);
            let last_read_message_id = snowflake(&entry["last_message_id"]);
            read_states.push(ReadStateObservation {
                channel_id,
                last_read_message_id,
                discord_mention_count: count,
                observed_at: at.into(),
                version: version.clone(),
                availability: if count.is_some() {
                    "available"
                } else {
                    "partial"
                }
                .into(),
                reason: count.is_none().then(|| "mention_count_not_observed".into()),
            });
        }
        if !duplicated.is_empty() {
            partial = true;
            read_states.retain(|state| !duplicated.contains(&state.channel_id));
        }
        let mut channels = Vec::new();
        let mut inventory_errors = Vec::new();
        let mut incomplete_guilds = HashSet::new();
        if let Some(private) = value["private_channels"].as_array() {
            for c in private {
                if let Ok(channel) = serde_json::from_value::<Channel>(c.clone()) {
                    channels.push(channel);
                } else {
                    inventory_errors.push("channel_parse_failed".into());
                }
            }
        } else {
            inventory_errors.push("private_channel_list_unavailable".into());
        }
        if let Some(guilds) = value["guilds"].as_array() {
            for guild in guilds {
                if guild["unavailable"] == true {
                    inventory_errors.push("guild_unavailable".into());
                    continue;
                }
                let Some(id) = snowflake(&guild["id"]) else {
                    inventory_errors.push("guild_id_missing".into());
                    continue;
                };
                let listed = inventory_errors.len();
                channels.extend(guild_channels(guild, &id, &mut inventory_errors));
                if inventory_errors.len() > listed {
                    incomplete_guilds.insert(id);
                }
            }
        } else {
            inventory_errors.push("guild_list_unavailable".into());
        }
        let observation = Self {
            account_user_id,
            observed_at: at.into(),
            version,
            partial,
            read_states,
            channels,
            inventory_complete: false,
            inventory_errors,
        };
        Ok((observation, incomplete_guilds))
    }
}

const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(30);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(1);

/// Observe the account through one Gateway session identified with
/// `credential` and presented as `profile`.
///
/// The session runs in its own task and settles READY and close outcomes
/// through `credential`, and records a rejection or a required action in
/// `holds`, before answering, so dropping this future never loses a token
/// rotation or a hold. The task keeps `lease` until it ends.
pub(crate) async fn observe(
    credential: Arc<dyn GatewayCredential>,
    profile: &ClientProfile,
    holds: Arc<dyn HoldLedger>,
    lease: impl Send + 'static,
) -> Result<AccountObservation, ObservationError> {
    let profile = profile.clone();
    let request = gateway_request(&profile)?;
    let (response, receiver) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + OBSERVATION_TIMEOUT;
        let mut response = response;
        let connection = tokio::select! {
            _ = response.closed() => return,
            result = tokio::time::timeout_at(
                deadline,
                tokio_tungstenite::connect_async_with_config(
                    request,
                    Some(crate::gateway_session::websocket_config(
                        crate::gateway_session::MAX_MESSAGE_BYTES,
                    )),
                    false,
                ),
            ) => result,
        };
        match connection {
            Ok(Ok((socket, _))) => {
                observe_socket(
                    socket,
                    credential,
                    holds,
                    profile,
                    response,
                    deadline,
                    CLEANUP_TIMEOUT,
                    lease,
                )
                .await;
            }
            Ok(Err(error)) => {
                let error = upgrade_failure(error);
                log_failure(&error);
                let _ = response.send(Err(error));
            }
            Err(_) => {
                log_failure(&ObservationError::Timeout);
                let _ = response.send(Err(ObservationError::Timeout));
            }
        }
    });
    receiver.await.unwrap_or(Err(ObservationError::Transport))
}

/// The WebSocket upgrade request for `profile`'s Gateway URL and headers.
fn gateway_request(
    profile: &ClientProfile,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request, ObservationError> {
    crate::gateway_protocol::gateway_request(profile.gateway_url(), profile)
        .ok_or(ObservationError::Transport)
}

/// Keep the HTTP status of a refused upgrade; other connect failures are transport.
fn upgrade_failure(error: tokio_tungstenite::tungstenite::Error) -> ObservationError {
    match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            ObservationError::UpgradeRejected {
                http_status: response.status().as_u16(),
            }
        }
        _ => ObservationError::Transport,
    }
}

fn closed(frame: Option<tokio_tungstenite::tungstenite::protocol::CloseFrame>) -> ObservationError {
    match frame {
        Some(frame) => ObservationError::Closed {
            code: Some(u16::from(frame.code)),
            reason: frame.reason.chars().take(MAX_CLOSE_REASON_CHARS).collect(),
        },
        None => ObservationError::Closed {
            code: None,
            reason: String::new(),
        },
    }
}

/// Log how a session failed. Never the frames: IDENTIFY carries the token.
fn log_failure(error: &ObservationError) {
    match error {
        ObservationError::Closed { code, reason } => {
            warn!(close_code = *code, reason = %reason, "gateway closed the session");
        }
        ObservationError::InvalidSession => warn!("gateway invalidated the session"),
        ObservationError::ReconnectRequested => warn!("gateway requested a reconnect"),
        ObservationError::HeartbeatTimeout => warn!("gateway stopped acknowledging heartbeats"),
        ObservationError::UpgradeRejected { http_status } => {
            warn!(
                http_status = *http_status,
                "gateway refused the websocket upgrade"
            );
        }
        ObservationError::CredentialRejected(_) => {
            debug!("gateway session ended: the credential is rejected");
        }
        ObservationError::Unsupported
        | ObservationError::Transport
        | ObservationError::Timeout
        | ObservationError::InvalidPayload => warn!(error = %error, "gateway observation failed"),
    }
}

/// Why a session stopped without an observation.
enum SessionError {
    /// The caller stopped waiting before IDENTIFY was sent: nothing was
    /// decided, so nothing is reported.
    Abandoned,
    Failed(ObservationError),
}

impl From<ObservationError> for SessionError {
    fn from(error: ObservationError) -> Self {
        Self::Failed(error)
    }
}

/// Run one session on a connected socket, presented as `profile`: settle its
/// outcome through `credential`, record what holds IDENTIFYs off in `holds`,
/// answer the caller, then close the socket. `_lease` is kept to the end.
#[allow(clippy::too_many_arguments)]
async fn observe_socket<S>(
    mut socket: tokio_tungstenite::WebSocketStream<S>,
    credential: Arc<dyn GatewayCredential>,
    holds: Arc<dyn HoldLedger>,
    profile: ClientProfile,
    mut response: tokio::sync::oneshot::Sender<Result<AccountObservation, ObservationError>>,
    deadline: tokio::time::Instant,
    cleanup_timeout: Duration,
    _lease: impl Send,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut required_action = false;
    let outcome = {
        let abandoned = std::pin::pin!(response.closed());
        let session = receive_ready_events(
            &mut socket,
            &*credential,
            &profile,
            abandoned,
            &mut required_action,
        );
        tokio::time::timeout_at(deadline, session)
            .await
            .unwrap_or(Err(SessionError::Failed(ObservationError::Timeout)))
    };
    let rejected = matches!(
        outcome,
        Err(SessionError::Failed(ObservationError::CredentialRejected(
            _
        )))
    );
    for (learned, hold) in [
        (rejected, Hold::CredentialRejected),
        (required_action, Hold::RequiredAction),
    ] {
        if learned {
            record_hold(Arc::clone(&holds), hold, chrono::Utc::now()).await;
        }
    }
    match outcome {
        Ok(observation) => {
            let _ = response.send(Ok(observation));
        }
        Err(SessionError::Failed(error)) => {
            log_failure(&error);
            let _ = response.send(Err(error));
        }
        Err(SessionError::Abandoned) => {}
    }
    let cleanup = tokio::time::timeout(
        cleanup_timeout,
        crate::gateway_protocol::close_socket(&mut socket, 1000),
    )
    .await;
    let outcome = match cleanup {
        Ok(Ok(())) => "completed",
        Ok(Err(_)) => "transport_failed",
        Err(_) => "timed_out",
    };
    debug!(operation = "gateway_observation_cleanup", outcome);
}

#[cfg(test)]
async fn receive_ready<S>(
    socket: tokio_tungstenite::WebSocketStream<S>,
    token: &Token,
) -> Result<AccountObservation, ObservationError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    receive_ready_bounded(socket, token, OBSERVATION_TIMEOUT, CLEANUP_TIMEOUT).await
}

#[cfg(test)]
async fn receive_ready_bounded<S>(
    socket: tokio_tungstenite::WebSocketStream<S>,
    token: &Token,
    observation_timeout: Duration,
    cleanup_timeout: Duration,
) -> Result<AccountObservation, ObservationError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let credential = Arc::new(crate::credential::Credential::new(
        token.clone(),
        crate::TokenKind::User,
    ));
    let (answer, _session) =
        test_gateway::spawn_session(socket, credential, observation_timeout, cleanup_timeout);
    answer.await.unwrap_or(Err(ObservationError::Transport))
}

/// In-memory Gateway sessions for tests.
#[cfg(test)]
pub(crate) mod test_gateway {
    use super::*;
    use crate::gateway_session::LedgerError;
    use futures::SinkExt;
    use serde_json::json;

    /// The answer a session sends its caller.
    pub(crate) type Answer =
        tokio::sync::oneshot::Receiver<Result<AccountObservation, ObservationError>>;
    pub(crate) type Socket = tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>;

    /// A connected (client, Gateway) socket pair.
    pub(crate) async fn connection() -> (Socket, Socket) {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        let (client_io, server_io) = tokio::io::duplex(65536);
        let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        (client, server)
    }

    /// The holds a session recorded, in order. Writes fail while `failing`
    /// is set and wait for a message on `gate` while it is set.
    #[derive(Default)]
    pub(crate) struct RecordedHolds {
        noted: std::sync::Mutex<Vec<Hold>>,
        holds: std::sync::Mutex<Vec<Hold>>,
        pub(crate) failing: std::sync::atomic::AtomicBool,
        pub(crate) gate: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl RecordedHolds {
        pub(crate) fn holds(&self) -> Vec<Hold> {
            self.holds.lock().unwrap().clone()
        }

        /// The holds noted, written or not.
        pub(crate) fn noted(&self) -> Vec<Hold> {
            self.noted.lock().unwrap().clone()
        }
    }

    impl HoldLedger for RecordedHolds {
        fn note_hold(&self, hold: Hold) {
            self.noted.lock().unwrap().push(hold);
        }

        fn record_hold(
            &self,
            hold: Hold,
            _at: chrono::DateTime<chrono::Utc>,
        ) -> Result<(), LedgerError> {
            if let Some(gate) = self.gate.lock().unwrap().as_ref() {
                let _ = gate.recv();
            }
            if self.failing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(LedgerError);
            }
            self.holds.lock().unwrap().push(hold);
            Ok(())
        }
    }

    /// Run one reader-profile session on `socket` as [`observe`] does once
    /// connected. Dropping the answer is the caller giving up; the task ends
    /// when the session, including its cleanup, is over.
    pub(crate) fn spawn_session<S>(
        socket: tokio_tungstenite::WebSocketStream<S>,
        credential: Arc<dyn GatewayCredential>,
        observation_timeout: Duration,
        cleanup_timeout: Duration,
    ) -> (Answer, tokio::task::JoinHandle<()>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        spawn_recorded_session(
            socket,
            credential,
            Arc::default(),
            observation_timeout,
            cleanup_timeout,
        )
    }

    /// [`spawn_session`] recording its holds in `holds`.
    pub(crate) fn spawn_recorded_session<S>(
        socket: tokio_tungstenite::WebSocketStream<S>,
        credential: Arc<dyn GatewayCredential>,
        holds: Arc<RecordedHolds>,
        observation_timeout: Duration,
        cleanup_timeout: Duration,
    ) -> (Answer, tokio::task::JoinHandle<()>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        spawn(
            socket,
            credential,
            holds,
            ClientProfile::Reader,
            (),
            observation_timeout,
            cleanup_timeout,
        )
    }

    /// [`spawn_session`] keeping `lease` as [`observe`] does.
    pub(crate) fn spawn_leased_session<S>(
        socket: tokio_tungstenite::WebSocketStream<S>,
        credential: Arc<dyn GatewayCredential>,
        lease: impl Send + 'static,
        observation_timeout: Duration,
        cleanup_timeout: Duration,
    ) -> (Answer, tokio::task::JoinHandle<()>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        spawn(
            socket,
            credential,
            Arc::default(),
            ClientProfile::Reader,
            lease,
            observation_timeout,
            cleanup_timeout,
        )
    }

    /// [`spawn_session`] presented as `profile`.
    pub(crate) fn spawn_session_as<S>(
        socket: tokio_tungstenite::WebSocketStream<S>,
        credential: Arc<dyn GatewayCredential>,
        profile: ClientProfile,
        observation_timeout: Duration,
        cleanup_timeout: Duration,
    ) -> (Answer, tokio::task::JoinHandle<()>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        spawn(
            socket,
            credential,
            Arc::default(),
            profile,
            (),
            observation_timeout,
            cleanup_timeout,
        )
    }

    fn spawn<S>(
        socket: tokio_tungstenite::WebSocketStream<S>,
        credential: Arc<dyn GatewayCredential>,
        holds: Arc<RecordedHolds>,
        profile: ClientProfile,
        lease: impl Send + 'static,
        observation_timeout: Duration,
        cleanup_timeout: Duration,
    ) -> (Answer, tokio::task::JoinHandle<()>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (response, answer) = tokio::sync::oneshot::channel();
        let session = tokio::spawn(observe_socket(
            socket,
            credential,
            holds,
            profile,
            response,
            tokio::time::Instant::now() + observation_timeout,
            cleanup_timeout,
            lease,
        ));
        (answer, session)
    }

    /// Send HELLO; returns the op of the client's next text frame, or
    /// `None` when the client closed instead.
    pub(crate) async fn hello(server: &mut Socket, heartbeat_interval: u64) -> Option<u64> {
        hello_answer(server, heartbeat_interval).await?["op"].as_u64()
    }

    /// Send HELLO; returns the client's next text frame, normally IDENTIFY,
    /// or `None` when the client closed instead.
    pub(crate) async fn hello_answer(
        server: &mut Socket,
        heartbeat_interval: u64,
    ) -> Option<Value> {
        server
            .send(Frame::Text(
                json!({"op":10,"d":{"heartbeat_interval":heartbeat_interval}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        match server.next().await?.ok()? {
            Frame::Text(text) => serde_json::from_str(&text).ok(),
            _ => None,
        }
    }

    /// Answer IDENTIFY with READY, carrying `auth_token` when given.
    pub(crate) async fn ready(server: &mut Socket, auth_token: Option<&str>) {
        let ready = json!({"op":0,"t":"READY","s":1,"d":{"user":{"id":"7"},"auth_token":auth_token,"read_state":{"partial":false,"entries":[]},"guilds":[],"private_channels":[]}});
        server
            .send(Frame::Text(ready.to_string().into()))
            .await
            .unwrap();
    }

    /// Close the session with `code`.
    pub(crate) async fn close(server: &mut Socket, code: u16) {
        use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};
        server
            .close(Some(CloseFrame {
                code: CloseCode::from(code),
                reason: "".into(),
            }))
            .await
            .unwrap();
    }
}

/// Read the session up to READY. IDENTIFY takes the token from `credential`
/// right before it is sent; READY and close are settled through it. Until
/// IDENTIFY is sent the session stops as soon as `abandoned` completes;
/// afterwards it runs to READY, a close or its deadline regardless. Sets
/// `required_action` when READY plainly carries one, also when it does not
/// parse otherwise.
async fn receive_ready_events<S, A>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    credential: &dyn GatewayCredential,
    profile: &ClientProfile,
    mut abandoned: Pin<&mut A>,
    required_action: &mut bool,
) -> Result<AccountObservation, SessionError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    A: Future<Output = ()>,
{
    let mut seq = None;
    let mut heartbeat: Option<tokio::time::Instant> = None;
    let mut heartbeat_interval = Duration::from_secs(30);
    let mut heartbeat_pending = false;
    // The generation IDENTIFY was sent with.
    let mut identified: Option<u64> = None;
    loop {
        let heartbeat_at =
            heartbeat.unwrap_or_else(|| tokio::time::Instant::now() + heartbeat_interval);
        let frame = tokio::select! {
            biased;
            _ = abandoned.as_mut(), if identified.is_none() => return Err(SessionError::Abandoned),
            frame = socket.next() => frame,
            _ = tokio::time::sleep_until(heartbeat_at), if heartbeat.is_some() => {
                if heartbeat_pending { return Err(ObservationError::HeartbeatTimeout.into()); }
                let beat = GatewayOperation::Heartbeat {
                    seq,
                    dialect: HeartbeatDialect::of(profile),
                };
                gateway_protocol::send(socket, &beat, profile).await.map_err(|_| ObservationError::Transport)?;
                heartbeat_pending=true;
                heartbeat = Some(tokio::time::Instant::now()+heartbeat_interval);
                continue;
            }
        };
        let frame = frame
            .ok_or_else(|| closed(None))?
            .map_err(|_| ObservationError::Transport)?;
        let text = match frame {
            Frame::Text(text) => text,
            Frame::Close(frame) => return Err(settle_close(credential, identified, closed(frame))),
            _ => continue,
        };
        let event: Value =
            serde_json::from_str(&text).map_err(|_| ObservationError::InvalidPayload)?;
        if let Some(s) = event["s"].as_u64() {
            seq = Some(s);
        }
        match event["op"].as_u64() {
            Some(10) if identified.is_none() => {
                let interval = event["d"]["heartbeat_interval"]
                    .as_u64()
                    .filter(|n| *n > 0)
                    .ok_or(ObservationError::InvalidPayload)?;
                heartbeat_interval = Duration::from_millis(interval);
                heartbeat = Some(tokio::time::Instant::now() + heartbeat_interval);
                // Taken now, not when the session started: a rejection during
                // connect or HELLO keeps the token off the wire.
                let (generation, token) = credential.identify_token().map_err(|rejection| {
                    ObservationError::CredentialRejected(Box::new(rejection))
                })?;
                let identify = GatewayOperation::Identify {
                    token: &token,
                    profile,
                    presence: IdentifyPresence::Profile,
                };
                gateway_protocol::send(socket, &identify, profile)
                    .await
                    .map_err(|_| ObservationError::Transport)?;
                identified = Some(generation);
            }
            Some(1) => {
                let beat = GatewayOperation::Heartbeat {
                    seq,
                    dialect: HeartbeatDialect::of(profile),
                };
                gateway_protocol::send(socket, &beat, profile)
                    .await
                    .map_err(|_| ObservationError::Transport)?;
                heartbeat_pending = true;
                heartbeat = Some(tokio::time::Instant::now() + heartbeat_interval);
            }
            Some(11) => heartbeat_pending = false,
            Some(7) => return Err(ObservationError::ReconnectRequested.into()),
            Some(9) => return Err(ObservationError::InvalidSession.into()),
            Some(0) if event["t"] == "READY" => {
                // A READY without IDENTIFY belongs to no token of ours.
                let generation = identified.ok_or(ObservationError::InvalidPayload)?;
                let ready = ReadyCredential::from_ready(&event["d"]);
                warn!(
                    auth_token_present = ready.auth_token_present,
                    auth_token_rejected = ready.auth_token_present && ready.replacement.is_none(),
                    required_action_present = ?ready.required_action,
                    "gateway READY received"
                );
                credential.on_ready(generation, ready.replacement);
                *required_action = ready.required_action == Some(true);
                let at = chrono::Utc::now().to_rfc3339();
                return Ok(AccountObservation::from_ready(&event["d"], &at)?);
            }
            _ => {}
        }
    }
}

/// A close after IDENTIFY is reported through `credential`, which decides
/// whether it rejected the credential.
fn settle_close(
    credential: &dyn GatewayCredential,
    identified: Option<u64>,
    error: ObservationError,
) -> SessionError {
    let (
        Some(generation),
        ObservationError::Closed {
            code: Some(code), ..
        },
    ) = (identified, &error)
    else {
        return error.into();
    };
    match credential.on_close(generation, *code) {
        Some(rejection) => {
            log_failure(&error);
            ObservationError::CredentialRejected(Box::new(rejection)).into()
        }
        None => error.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::SinkExt;
    use serde_json::json;

    #[test]
    fn ready_preserves_discord_counts_and_never_invents_missing_state() {
        let snapshot = AccountObservation::from_ready(
            &json!({
                "user":{"id":"7"},
                "read_state":{"version":42,"partial":false,"entries":[
                    {"id":"200","mention_count":7,"last_message_id":"1500000000000000100"},
                    {"id":"300","last_message_id":0},
                    {"id":"7","read_state_type":1,"badge_count":9,"last_acked_id":"6"}
                ]},"guilds":[],"private_channels":[]
            }),
            "now",
        )
        .unwrap();
        assert_eq!(snapshot.read_states.len(), 2);
        assert_eq!(snapshot.read_states[0].discord_mention_count, Some(7));
        assert_eq!(
            snapshot.read_states[0].last_read_message_id.as_deref(),
            Some("1500000000000000100")
        );
        assert_eq!(snapshot.read_states[1].discord_mention_count, None);
        assert_eq!(snapshot.read_states[1].last_read_message_id, None);
        assert_eq!(snapshot.version.as_deref(), Some("42"));
    }

    #[test]
    fn partial_ready_and_malformed_ids_are_not_complete_observations() {
        assert!(AccountObservation::from_ready(
            &json!({"user":{"id":"x"},"read_state":{"entries":[]}}),
            "now"
        )
        .is_err());
        let s=AccountObservation::from_ready(&json!({"user":{"id":"7"},"read_state":{"partial":true,"entries":[]},"guilds":[],"private_channels":[]}),"now").unwrap();
        assert!(s.partial);
        assert!(!s.inventory_complete);
    }

    #[test]
    fn bad_or_duplicated_read_state_entries_are_dropped_and_make_it_partial() {
        let ready = |entries: Value| {
            AccountObservation::from_ready(
                &json!({"user":{"id":"7"},"read_state":{"partial":false,"entries":entries},
                    "guilds":[],"private_channels":[]}),
                "now",
            )
        };
        let clean = ready(json!([{"id":"200","mention_count":1}])).unwrap();
        assert!(!clean.partial);
        let tolerated = ready(json!([
            {"id":"200","mention_count":1},
            {"id":"300","mention_count":2},
            {"id":"300","mention_count":0},
            {"id":"not-a-snowflake","mention_count":5},
            {"mention_count":5}
        ]))
        .unwrap();
        assert!(tolerated.partial);
        let ids: Vec<&str> = tolerated
            .read_states
            .iter()
            .map(|state| state.channel_id.as_str())
            .collect();
        assert_eq!(ids, ["200"], "neither copy of a duplicated id is trusted");
        for structural in [
            json!({"user":{"id":"7"},"read_state":{"entries":{}}}),
            json!({"user":{"id":"7"}}),
            json!({"user":{},"read_state":{"entries":[]}}),
        ] {
            assert!(
                AccountObservation::from_ready(&structural, "now").is_err(),
                "{structural}"
            );
        }
    }

    fn browser_profile() -> ClientProfile {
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

    #[test]
    fn one_shot_identify_keeps_the_profile_presence() {
        let token = crate::Token::new("secret-value").unwrap();
        let away = json!({"status":"unknown","since":0,"activities":[],"afk":true});
        for (profile, expected) in [
            (ClientProfile::Reader, None),
            (browser_profile(), Some(&away)),
        ] {
            let payload = GatewayOperation::Identify {
                token: &token,
                profile: &profile,
                presence: IdentifyPresence::Profile,
            }
            .payload();
            assert_eq!(payload["d"].get("presence"), expected);
        }
    }

    #[test]
    fn browser_identify_declares_away_presence_and_profile_properties() {
        let token = crate::Token::new("secret-value").unwrap();
        let profile = browser_profile();
        let payload = GatewayOperation::Identify {
            token: &token,
            profile: &profile,
            presence: IdentifyPresence::Profile,
        }
        .payload();
        assert_eq!(
            payload["d"]["presence"],
            json!({"status":"unknown","since":0,"activities":[],"afk":true})
        );
        assert_eq!(payload["d"]["properties"], profile.identify_properties());
        assert_eq!(payload["d"]["capabilities"], profile.capabilities());
        assert_eq!(payload["d"]["compress"], false);
        assert_eq!(payload["d"]["client_state"], json!({"guild_versions":{}}));
        assert_eq!(payload["d"]["token"], "secret-value");
        assert_eq!(
            payload["d"].as_object().unwrap().keys().collect::<Vec<_>>(),
            [
                "capabilities",
                "client_state",
                "compress",
                "presence",
                "properties",
                "token"
            ]
        );
    }

    /// Path, query and headers of the upgrade request `profile` puts on the wire.
    #[allow(clippy::result_large_err)] // tungstenite's handshake callback type
    async fn handshake_on_the_wire(
        profile: &ClientProfile,
    ) -> (String, std::collections::BTreeMap<String, String>) {
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
        let (client_io, server_io) = tokio::io::duplex(65536);
        let (seen, captured) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let callback = |request: &Request, response: Response| {
                let headers = request
                    .headers()
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_string()))
                    .collect();
                let _ = seen.send((request.uri().to_string(), headers));
                Ok(response)
            };
            tokio_tungstenite::accept_hdr_async(server_io, callback)
                .await
                .unwrap()
        });
        let request = gateway_request(profile).unwrap();
        let (_client, _) = tokio_tungstenite::client_async(request, client_io)
            .await
            .unwrap();
        server.await.unwrap();
        captured.await.unwrap()
    }

    #[tokio::test]
    async fn reader_handshake_is_unchanged() {
        let (uri, headers) = handshake_on_the_wire(&ClientProfile::Reader).await;
        assert_eq!(uri, "/?v=9&encoding=json");
        assert_eq!(headers["host"], "gateway.discord.gg");
        assert_eq!(
            headers.keys().collect::<Vec<_>>(),
            [
                "connection",
                "host",
                "sec-websocket-key",
                "sec-websocket-version",
                "upgrade"
            ]
        );
    }

    #[tokio::test]
    async fn browser_handshake_carries_user_agent_and_origin() {
        let profile = browser_profile();
        let (uri, headers) = handshake_on_the_wire(&profile).await;
        assert_eq!(uri, "/?encoding=json&v=9");
        assert_eq!(
            headers.keys().collect::<Vec<_>>(),
            [
                "accept-encoding",
                "accept-language",
                "cache-control",
                "connection",
                "host",
                "origin",
                "pragma",
                "sec-websocket-key",
                "sec-websocket-version",
                "upgrade",
                "user-agent"
            ]
        );
        assert_eq!(headers["user-agent"], profile.user_agent());
        assert_eq!(headers["origin"], "https://discord.com");
        assert_eq!(headers["pragma"], "no-cache");
        assert_eq!(headers["cache-control"], "no-cache");
        assert_eq!(headers["accept-language"], "en-US,en;q=0.9");
        assert_eq!(headers["accept-encoding"], "gzip, deflate, br, zstd");
    }

    #[tokio::test]
    async fn browser_identify_reaches_the_socket() {
        let (client, mut server) = test_gateway::connection().await;
        let profile = browser_profile();
        let credential = Arc::new(crate::credential::Credential::new(
            Token::new("test-token").unwrap(),
            crate::TokenKind::User,
        ));
        let (_answer, _session) = test_gateway::spawn_session_as(
            client,
            credential,
            profile.clone(),
            Duration::from_secs(1),
            Duration::from_millis(100),
        );
        server
            .send(Frame::Text(
                json!({"op":10,"d":{"heartbeat_interval":10000}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let identify = server.next().await.unwrap().unwrap();
        let identify: Value = serde_json::from_str(identify.to_text().unwrap()).unwrap();
        assert_eq!(identify["op"], 2);
        assert_eq!(
            identify["d"]["presence"],
            profile.identify_presence().unwrap()
        );
        assert_eq!(identify["d"]["properties"], profile.identify_properties());
    }

    #[tokio::test(start_paused = true)]
    async fn the_browser_one_shot_sends_only_identify_and_qos_heartbeats() {
        let (client, mut server) = test_gateway::connection().await;
        let credential = Arc::new(crate::credential::Credential::new(
            Token::new("test-token").unwrap(),
            crate::TokenKind::User,
        ));
        let (answer, session) = test_gateway::spawn_session_as(
            client,
            credential,
            browser_profile(),
            Duration::from_secs(30),
            Duration::from_millis(100),
        );
        let mut ops = vec![test_gateway::hello_answer(&mut server, 1_000)
            .await
            .unwrap()];
        let next_op = async |server: &mut test_gateway::Socket| loop {
            match server.next().await.unwrap().unwrap() {
                Frame::Text(text) => return serde_json::from_str::<Value>(&text).unwrap(),
                _ => continue,
            }
        };
        ops.push(next_op(&mut server).await);
        server
            .send(Frame::Text(json!({"op":11}).to_string().into()))
            .await
            .unwrap();
        server
            .send(Frame::Text(json!({"op":1,"d":null}).to_string().into()))
            .await
            .unwrap();
        ops.push(next_op(&mut server).await);
        test_gateway::ready(&mut server, None).await;
        answer.await.unwrap().unwrap();
        session.await.unwrap();
        let opcodes: Vec<u64> = ops.iter().map(|op| op["op"].as_u64().unwrap()).collect();
        assert_eq!(opcodes, [2, 40, 40]);
        for beat in &ops[1..] {
            assert_eq!(beat["d"]["qos"]["ver"], 32, "{beat}");
        }
    }

    #[test]
    fn malformed_channels_and_unavailable_guilds_leave_inventory_evidence() {
        let observation = AccountObservation::from_ready(
            &json!({"user":{"id":"7"},"read_state":{"partial":false,"entries":[]},
                "private_channels":[{"type":1}],"guilds":[{"id":"9","unavailable":true}]}),
            "now",
        )
        .unwrap();
        let result = serde_json::to_value(observation).unwrap();
        assert_eq!(
            result["inventory_errors"],
            json!(["channel_parse_failed", "guild_unavailable"])
        );
        assert_eq!(result["inventory_complete"], false);
    }

    #[test]
    fn malformed_inventory_lists_and_missing_guild_ids_are_recorded() {
        let observation = AccountObservation::from_ready(
            &json!({"user":{"id":"7"},"read_state":{"partial":false,"entries":[]},
                "private_channels":{},"guilds":[{"channels":[{"id":"11","type":0}]},{"id":"9","channels":{}}]}),
            "now",
        ).unwrap();
        let result = serde_json::to_value(observation).unwrap();
        assert_eq!(
            result["inventory_errors"],
            json!([
                "private_channel_list_unavailable",
                "guild_id_missing",
                "channel_list_unavailable"
            ])
        );
        assert!(result["channels"].as_array().unwrap().is_empty());
    }

    async fn assert_normal_close(
        server: &mut tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>,
    ) {
        let frame = tokio::time::timeout(Duration::from_secs(1), server.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(frame, Frame::Close(Some(ref close)) if close.code == tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal)
        );
        server.flush().await.unwrap();
    }

    #[tokio::test]
    async fn timeout_and_caller_abort_attempt_normal_close() {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        for abort in [false, true] {
            let (client_io, server_io) = tokio::io::duplex(65536);
            let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
            let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
            let token = Token::new("test-token").unwrap();
            let task = tokio::spawn(async move {
                receive_ready_bounded(
                    client,
                    &token,
                    Duration::from_millis(50),
                    Duration::from_millis(100),
                )
                .await
            });
            server
                .send(Frame::Text(
                    json!({"op":10,"d":{"heartbeat_interval":10000}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            let identify = server.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(identify.to_text().unwrap()).unwrap()["op"],
                2
            );
            if abort {
                task.abort();
            }
            assert_normal_close(&mut server).await;
            let result = task.await;
            if abort {
                assert!(result.unwrap_err().is_cancelled());
            } else {
                assert!(matches!(result.unwrap(), Err(ObservationError::Timeout)));
            }
            assert!(tokio::time::timeout(Duration::from_secs(1), server.next())
                .await
                .unwrap()
                .is_none());
        }
    }

    #[tokio::test]
    async fn ready_and_protocol_rejection_close_with_code_1000() {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        for ready in [false, true] {
            let (client_io, server_io) = tokio::io::duplex(65536);
            let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
            let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
            let token = Token::new("test-token").unwrap();
            let task = tokio::spawn(async move { receive_ready(client, &token).await });
            assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
            let event = if ready {
                json!({"op":0,"t":"READY","d":{"user":{"id":"7"},"read_state":{"partial":false,"entries":[]},"guilds":[],"private_channels":[]}})
            } else {
                json!({"op":9})
            };
            server
                .send(Frame::Text(event.to_string().into()))
                .await
                .unwrap();
            assert_normal_close(&mut server).await;
            let result = task.await.unwrap();
            if ready {
                assert!(result.is_ok());
            } else {
                assert!(matches!(result, Err(ObservationError::InvalidSession)));
            }
        }
    }

    #[tokio::test]
    async fn unresponsive_peer_cannot_extend_cleanup_indefinitely() {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        let (client_io, server_io) = tokio::io::duplex(65536);
        let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        server
            .send(Frame::Text("invalid json".into()))
            .await
            .unwrap();
        let token = Token::new("test-token").unwrap();
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            receive_ready_bounded(
                client,
                &token,
                Duration::from_millis(100),
                Duration::from_millis(25),
            ),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(ObservationError::InvalidPayload)));
        // The peer deliberately does not read or acknowledge the close until cleanup ends.
        assert!(
            matches!(server.next().await.unwrap().unwrap(), Frame::Close(Some(ref close)) if close.code == tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal)
        );
    }

    #[tokio::test]
    async fn peer_close_is_flushed_and_worker_ends() {
        use tokio_tungstenite::{
            tungstenite::protocol::{frame::coding::CloseCode, CloseFrame, Role},
            WebSocketStream,
        };
        let (client_io, server_io) = tokio::io::duplex(65536);
        let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        let token = Token::new("test-token").unwrap();
        let task = tokio::spawn(async move { receive_ready(client, &token).await });
        server
            .close(Some(CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            }))
            .await
            .unwrap();
        assert_normal_close(&mut server).await;
        assert!(matches!(
            task.await.unwrap(),
            Err(ObservationError::Closed {
                code: Some(1000),
                ..
            })
        ));
    }

    #[tokio::test]
    async fn observation_errors_attempt_normal_close() {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        let (client_io, server_io) = tokio::io::duplex(65536);
        let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        let task = tokio::spawn(async move {
            server
                .send(Frame::Text("invalid json".into()))
                .await
                .unwrap();
            let frame = tokio::time::timeout(Duration::from_secs(1), server.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(
                matches!(frame, Frame::Close(Some(ref close)) if close.code == tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal)
            );
            server.flush().await.unwrap();
        });
        let token = Token::new("test-token").unwrap();
        assert!(matches!(
            receive_ready(client, &token).await,
            Err(ObservationError::InvalidPayload)
        ));
        task.await.unwrap();
    }

    #[tokio::test]
    async fn requested_heartbeat_resets_ack_deadline() {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        let (client_io, server_io) = tokio::io::duplex(65536);
        let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        let task = tokio::spawn(async move {
            server
                .send(Frame::Text(
                    json!({"op":10,"d":{"heartbeat_interval":100}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            server.next().await.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(70)).await;
            server
                .send(Frame::Text(json!({"op":1,"d":null}).to_string().into()))
                .await
                .unwrap();
            let response = server.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(response.to_text().unwrap()).unwrap()["op"],
                1
            );
            tokio::time::sleep(Duration::from_millis(60)).await;
            server
                .send(Frame::Text(json!({"op":11,"d":null}).to_string().into()))
                .await
                .unwrap();
            server.send(Frame::Text(json!({"op":0,"t":"READY","d":{"user":{"id":"7"},"read_state":{"partial":false,"entries":[]}}}).to_string().into())).await.unwrap();
        });
        let token = Token::new("test-token").unwrap();
        assert!(receive_ready(client, &token).await.is_ok());
        task.await.unwrap();
    }
    #[tokio::test]
    async fn waiting_for_ready_keeps_heartbeating_without_other_operations() {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        let (client_io, server_io) = tokio::io::duplex(65536);
        let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        let task = tokio::spawn(async move {
            server
                .send(Frame::Text(
                    json!({"op":10,"d":{"heartbeat_interval":10}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            let identify = server.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(identify.to_text().unwrap()).unwrap()["op"],
                2
            );
            for _ in 0..2 {
                let heartbeat = server.next().await.unwrap().unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(heartbeat.to_text().unwrap()).unwrap()["op"],
                    1
                );
                server
                    .send(Frame::Text(json!({"op":11,"d":null}).to_string().into()))
                    .await
                    .unwrap();
            }
            server.send(Frame::Text(json!({"op":0,"t":"READY","s":3,"d":{"user":{"id":"7"},"read_state":{"version":1,"partial":false,"entries":[]},"guilds":[],"private_channels":[]}}).to_string().into())).await.unwrap();
        });
        let token = Token::new("test-token").unwrap();
        let observation =
            tokio::time::timeout(Duration::from_secs(1), receive_ready(client, &token))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(observation.account_user_id, "7");
        task.await.unwrap();
    }

    type Server = tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>;

    /// Run one observation against an in-memory Gateway driven by `script`.
    async fn observe_scripted<F, Fut>(script: F) -> Result<AccountObservation, ObservationError>
    where
        F: FnOnce(Server) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        let (client_io, server_io) = tokio::io::duplex(65536);
        let client = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
        let server = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        let server = tokio::spawn(script(server));
        let token = Token::new("test-token").unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            receive_ready_bounded(
                client,
                &token,
                Duration::from_secs(1),
                Duration::from_millis(100),
            ),
        )
        .await
        .unwrap();
        server.abort();
        result
    }

    async fn hello_and_identify(server: &mut Server, heartbeat_interval: u64) {
        assert_eq!(
            test_gateway::hello(server, heartbeat_interval).await,
            Some(2)
        );
    }

    #[tokio::test]
    async fn close_codes_keep_their_code_and_a_capped_reason() {
        use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};
        let long_reason = "x".repeat(120);
        for (code, reason) in [
            (4010_u16, "Invalid shard."),
            (4000, "Unknown error."),
            (4008, "Rate limited."),
            (4009, long_reason.as_str()),
        ] {
            let reason = reason.to_owned();
            let sent = reason.clone();
            let result = observe_scripted(move |mut server| async move {
                hello_and_identify(&mut server, 10_000).await;
                server
                    .close(Some(CloseFrame {
                        code: CloseCode::from(code),
                        reason: sent.into(),
                    }))
                    .await
                    .unwrap();
                while server.next().await.is_some() {}
            })
            .await;
            match result {
                Err(ObservationError::Closed {
                    code: Some(observed),
                    reason: kept,
                }) => {
                    assert_eq!(observed, code);
                    assert_eq!(
                        kept.chars().count(),
                        reason.chars().count().min(MAX_CLOSE_REASON_CHARS)
                    );
                    assert!(reason.starts_with(&kept));
                }
                other => panic!("close {code} was not kept: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn invalid_session_and_reconnect_requests_are_distinguished() {
        for (op, expected) in [(9, "invalid_session"), (7, "reconnect")] {
            let result = observe_scripted(move |mut server| async move {
                hello_and_identify(&mut server, 10_000).await;
                server
                    .send(Frame::Text(json!({"op":op,"d":false}).to_string().into()))
                    .await
                    .unwrap();
                while server.next().await.is_some() {}
            })
            .await;
            match (expected, result) {
                ("invalid_session", Err(ObservationError::InvalidSession)) => {}
                ("reconnect", Err(ObservationError::ReconnectRequested)) => {}
                (expected, other) => panic!("op {op} expected {expected}: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn unacknowledged_heartbeat_is_a_heartbeat_timeout() {
        let result = observe_scripted(|mut server| async move {
            hello_and_identify(&mut server, 20).await;
            while server.next().await.is_some() {}
        })
        .await;
        assert!(
            matches!(result, Err(ObservationError::HeartbeatTimeout)),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn refused_upgrade_keeps_its_http_status() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (client_io, mut server_io) = tokio::io::duplex(65536);
        tokio::spawn(async move {
            let mut request = [0_u8; 1024];
            let _ = server_io.read(&mut request).await;
            server_io
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        });
        let error = tokio_tungstenite::client_async("ws://gateway.invalid/", client_io)
            .await
            .unwrap_err();
        assert!(matches!(
            upgrade_failure(error),
            ObservationError::UpgradeRejected { http_status: 403 }
        ));
    }

    #[tokio::test]
    async fn ready_auth_token_and_required_action_stay_out_of_the_observation() {
        const REPLACEMENT: &str = "FAKE-READY-AUTH-TOKEN-DO-NOT-LOG";
        let (client, mut server) = test_gateway::connection().await;
        let credential = Arc::new(crate::credential::Credential::new(
            Token::new("test-token").unwrap(),
            crate::TokenKind::User,
        ));
        let (answer, session) = test_gateway::spawn_session(
            client,
            credential.clone(),
            Duration::from_secs(1),
            Duration::from_millis(100),
        );
        assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
        server.send(Frame::Text(json!({"op":0,"t":"READY","s":1,"d":{"user":{"id":"7"},"auth_token":REPLACEMENT,"required_action":"REQUIRE_VERIFIED_EMAIL","read_state":{"partial":false,"entries":[]},"guilds":[],"private_channels":[]}}).to_string().into())).await.unwrap();
        let observation = answer.await.unwrap().unwrap();
        session.await.unwrap();
        let rendered = format!(
            "{observation:?} {} {credential:?}",
            serde_json::to_string(&observation).unwrap()
        );
        assert!(!rendered.contains(REPLACEMENT), "READY token leaked");
        let (generation, token) = credential.identify_token().unwrap();
        assert_eq!(generation, 1);
        assert!(token.expose() == REPLACEMENT);
    }

    #[test]
    fn ready_credential_counts_null_as_absent_and_flags_unusable_tokens() {
        let facts = |ready: Value| ReadyCredential::from_ready(&ready);
        let plain = facts(json!({"auth_token":null,"required_action":null}));
        assert!(plain.replacement.is_none() && !plain.auth_token_present);
        assert_eq!(plain.required_action, Some(false));
        let absent = facts(json!({}));
        assert!(!absent.auth_token_present);
        assert_eq!(absent.required_action, Some(false));
        let unusable = facts(json!({"auth_token":"  ","required_action":"X"}));
        assert!(unusable.auth_token_present && unusable.replacement.is_none());
        assert_eq!(unusable.required_action, Some(true));
        assert_eq!(
            facts(json!("not an object")).required_action,
            None,
            "no object, nothing known"
        );
        let numeric = facts(json!({"auth_token":42}));
        assert!(numeric.auth_token_present && numeric.replacement.is_none());
    }

    /// A reader-profile session recording into a fresh [`test_gateway::RecordedHolds`].
    async fn recorded_session() -> (
        test_gateway::Socket,
        test_gateway::Answer,
        tokio::task::JoinHandle<()>,
        Arc<test_gateway::RecordedHolds>,
    ) {
        let (client, server) = test_gateway::connection().await;
        let holds = Arc::new(test_gateway::RecordedHolds::default());
        let credential = Arc::new(crate::credential::Credential::new(
            Token::new("test-token").unwrap(),
            crate::TokenKind::User,
        ));
        let (answer, session) = test_gateway::spawn_recorded_session(
            client,
            credential,
            Arc::clone(&holds),
            Duration::from_secs(3),
            Duration::from_millis(100),
        );
        (server, answer, session, holds)
    }

    async fn send_ready(server: &mut test_gateway::Socket, d: Value) {
        let ready = json!({"op":0,"t":"READY","s":1,"d":d});
        server
            .send(Frame::Text(ready.to_string().into()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_required_action_in_ready_is_recorded_before_the_answer() {
        let (mut server, answer, session, holds) = recorded_session().await;
        assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
        send_ready(
            &mut server,
            json!({"user":{"id":"7"},"required_action":"REQUIRE_VERIFIED_PHONE",
                "read_state":{"partial":false,"entries":[]},"guilds":[],"private_channels":[]}),
        )
        .await;
        let observation = answer.await.unwrap();
        assert!(observation.is_ok(), "{observation:?}");
        assert_eq!(holds.holds(), [Hold::RequiredAction]);
        session.await.unwrap();
    }

    #[tokio::test]
    async fn a_required_action_in_a_ready_that_does_not_parse_is_recorded() {
        let (mut server, answer, session, holds) = recorded_session().await;
        assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
        send_ready(
            &mut server,
            json!({"user":{"id":"7"},"required_action":"REQUIRE_VERIFIED_PHONE"}),
        )
        .await;
        let observation = answer.await.unwrap();
        assert!(
            matches!(observation, Err(ObservationError::InvalidPayload)),
            "{observation:?}"
        );
        assert_eq!(holds.holds(), [Hold::RequiredAction]);
        session.await.unwrap();
    }

    #[tokio::test]
    async fn a_ready_without_an_action_records_nothing() {
        let (mut server, answer, session, holds) = recorded_session().await;
        assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
        test_gateway::ready(&mut server, None).await;
        assert!(answer.await.unwrap().is_ok());
        session.await.unwrap();
        assert!(holds.holds().is_empty());
    }

    #[tokio::test]
    async fn a_hold_is_noted_when_its_record_is_asked_for_before_the_write_starts() {
        let holds = Arc::new(test_gateway::RecordedHolds::default());
        let recording = crate::gateway_session::record_hold(
            Arc::clone(&holds) as _,
            Hold::RequiredAction,
            chrono::Utc::now(),
        );
        assert_eq!(holds.noted(), [Hold::RequiredAction], "before any poll");
        assert!(holds.holds().is_empty());
        recording.await;
        assert_eq!(holds.holds(), [Hold::RequiredAction]);
    }

    #[tokio::test]
    async fn a_slow_hold_write_holds_the_answer_back_for_a_second_at_most() {
        let (mut server, answer, session, holds) = recorded_session().await;
        let (release, gate) = std::sync::mpsc::channel::<()>();
        *holds.gate.lock().unwrap() = Some(gate);
        assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
        test_gateway::close(&mut server, 4004).await;
        let started = std::time::Instant::now();
        let answer = tokio::time::timeout(Duration::from_secs(3), answer)
            .await
            .expect("a slow write does not hold the answer back for long")
            .unwrap();
        assert!(
            matches!(answer, Err(ObservationError::CredentialRejected(_))),
            "{answer:?}"
        );
        assert!(started.elapsed() >= Duration::from_millis(900));
        assert!(holds.holds().is_empty(), "still being written");
        drop(release);
        session.await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while holds.holds().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the write lands");
        assert_eq!(holds.holds(), [Hold::CredentialRejected]);
    }

    #[tokio::test]
    async fn a_caller_gone_before_identify_keeps_the_token_off_the_wire() {
        let (client, mut server) = test_gateway::connection().await;
        let credential = Arc::new(crate::credential::Credential::new(
            Token::new("test-token").unwrap(),
            crate::TokenKind::User,
        ));
        let (answer, session) = test_gateway::spawn_session(
            client,
            credential,
            Duration::from_secs(1),
            Duration::from_millis(100),
        );
        // HELLO is already waiting when the session first runs: the caller's exit still wins.
        drop(answer);
        let hello = json!({"op":10,"d":{"heartbeat_interval":10_000}});
        let _ = server.send(Frame::Text(hello.to_string().into())).await;
        session.await.unwrap();
        while let Some(Ok(frame)) = server.next().await {
            if let Frame::Text(text) = frame {
                let op = serde_json::from_str::<Value>(&text).unwrap()["op"].clone();
                assert_ne!(op, 2, "IDENTIFY was sent for a caller that was gone");
            }
        }
    }

    /// A caller that gives up after IDENTIFY does not end the session: its
    /// task keeps the caller's lease until the session, cleanup included,
    /// is over.
    #[tokio::test]
    async fn the_session_keeps_its_lease_until_its_task_ends() {
        let (client, mut server) = test_gateway::connection().await;
        let credential = Arc::new(crate::credential::Credential::new(
            Token::new("test-token").unwrap(),
            crate::TokenKind::User,
        ));
        let (lease, mut released) = tokio::sync::oneshot::channel::<()>();
        let (answer, session) = test_gateway::spawn_leased_session(
            client,
            credential,
            lease,
            Duration::from_secs(3),
            Duration::from_millis(100),
        );
        assert_eq!(test_gateway::hello(&mut server, 10_000).await, Some(2));
        drop(answer);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut released)
                .await
                .is_err(),
            "kept while the session runs"
        );
        test_gateway::ready(&mut server, None).await;
        while server.next().await.is_some() {}
        session.await.unwrap();
        assert!(
            matches!(
                released.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed)
            ),
            "released when the task ended"
        );
    }

    #[tokio::test]
    async fn a_ready_before_identify_belongs_to_no_token() {
        let result = observe_scripted(|mut server| async move {
            test_gateway::ready(&mut server, Some("FAKE-UNSOLICITED-TOKEN")).await;
            while server.next().await.is_some() {}
        })
        .await;
        assert!(
            matches!(result, Err(ObservationError::InvalidPayload)),
            "{result:?}"
        );
    }

    #[test]
    fn close_display_names_the_code_or_its_absence() {
        let with = ObservationError::Closed {
            code: Some(4000),
            reason: "SECRET-REASON".into(),
        };
        let without = ObservationError::Closed {
            code: None,
            reason: String::new(),
        };
        assert_eq!(
            with.to_string(),
            "gateway closed the session (close code 4000)"
        );
        assert_eq!(
            without.to_string(),
            "gateway closed the session (no close code)"
        );
    }
}
