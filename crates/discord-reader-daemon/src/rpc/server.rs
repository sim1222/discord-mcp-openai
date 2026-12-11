//! Serving JSON-Lines RPC connections.
//!
//! Requests on one connection are handled one at a time, in order. Each
//! request runs under an absolute deadline and is cancelled as soon as the
//! client can no longer receive its response. Every finished request emits
//! exactly one log event.

use std::{
    io,
    os::fd::AsFd,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Interest};
use tokio::net::{UnixListener, UnixStream};

use super::{dispatch, ReaderApi, RpcError, RpcRequest, RpcResponse, MAX_LINE_BYTES};

/// Requests slower than this are logged at `WARN`.
const SLOW_RPC: Duration = Duration::from_secs(10);

/// Tunables for [`serve`] and [`handle_connection`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerConfig {
    /// Absolute time budget for dispatching one request. Background jobs
    /// started by a request are spawned tasks and are not bound by it.
    pub rpc_deadline: Duration,
}

impl ServerConfig {
    /// Below the 90 s an upstream MCP connector waits for a tool result.
    pub const DEFAULT_RPC_DEADLINE: Duration = Duration::from_secs(80);
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            rpc_deadline: Self::DEFAULT_RPC_DEADLINE,
        }
    }
}

/// Serve RPC requests until the listener fails.
pub async fn serve(
    listener: UnixListener,
    api: Arc<dyn ReaderApi>,
    config: ServerConfig,
) -> anyhow::Result<()> {
    loop {
        let (stream, _addr) = listener.accept().await?;
        let api = Arc::clone(&api);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, api, config).await {
                tracing::debug!(%error, "rpc connection ended");
            }
        });
    }
}

/// Serve a single connection. Reads JSON-lines, writes JSON-lines.
///
/// A request whose client fully closes the connection is cancelled (its
/// future is dropped). A client that only shuts down its write side still
/// receives the responses to every request it sent.
pub async fn handle_connection(
    stream: UnixStream,
    api: Arc<dyn ReaderApi>,
    config: ServerConfig,
) -> anyhow::Result<()> {
    let peer = PeerHangup::watch(&stream)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut lines = BufReader::new(read_half).lines();

    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        if line.len() > MAX_LINE_BYTES {
            let error =
                RpcError::new(-32600, "request line too large").with_operation("rpc_request");
            log_completion("invalid_request", Duration::ZERO, Outcome::Error(&error));
            let response = RpcResponse::err(None, error);
            write_response(&mut write_half, &response).await?;
            continue;
        }
        let request = match serde_json::from_str::<RpcRequest>(&line) {
            Ok(request) => request,
            Err(error) => {
                let error = RpcError::new(-32700, format!("invalid request: {error}"))
                    .with_operation("rpc_request");
                log_completion("invalid_request", Duration::ZERO, Outcome::Error(&error));
                let response = RpcResponse::err(None, error);
                write_response(&mut write_half, &response).await?;
                continue;
            }
        };
        if request.id.is_none() {
            // Nobody waits for a notification's outcome, so a disconnect does
            // not cancel it; the deadline still bounds it.
            run_request(api.as_ref(), request, config.rpc_deadline).await;
            continue;
        }
        let method = request.method.clone();
        let started = Instant::now();
        // `biased` polls the request first: an unknown method resolves on its
        // first poll, so the disconnect branch only ever logs known methods.
        let response = tokio::select! {
            biased;
            response = run_request(api.as_ref(), request, config.rpc_deadline) => response,
            hangup = peer.wait() => {
                tracing::warn!(
                    method = %method,
                    elapsed_ms = elapsed_ms(started.elapsed()),
                    error = hangup.err().map(tracing::field::display),
                    "client disconnected; rpc cancelled"
                );
                return Ok(());
            }
        };
        if let Some(response) = response {
            write_response(&mut write_half, &response).await?;
        }
    }
    Ok(())
}

/// Dispatch one request under `deadline` and log its completion.
async fn run_request(
    api: &dyn ReaderApi,
    request: RpcRequest,
    deadline: Duration,
) -> Option<RpcResponse> {
    let id = request.id;
    let method = request.method.clone();
    let started = Instant::now();
    let dispatched = tokio::time::timeout(deadline, dispatch(api, request)).await;
    let elapsed = started.elapsed();
    // Notifications are answered with `None`; a deadline still yields an error
    // so that it is logged, but it is never sent.
    let response = dispatched.unwrap_or_else(|_| {
        let error = RpcError::deadline_exceeded(&method, elapsed, deadline);
        Some(RpcResponse::err(id, error))
    });
    let outcome = match response.as_ref() {
        None => Outcome::Completed,
        Some(RpcResponse {
            error: Some(error), ..
        }) => Outcome::Error(error),
        Some(_) => Outcome::Ok,
    };
    let label = match outcome {
        _ if id.is_none() => "notification",
        Outcome::Error(error) if error.code == super::METHOD_NOT_FOUND => "unknown",
        _ => method.as_str(),
    };
    log_completion(label, elapsed, outcome);
    response.filter(|_| id.is_some())
}

#[derive(Clone, Copy)]
enum Outcome<'a> {
    Ok,
    Error(&'a RpcError),
    /// A notification finished; its result is not observable.
    Completed,
}

/// Emit the single completion event of one request.
///
/// `method` must be a known method name or a fixed label, never raw input.
fn log_completion(method: &str, elapsed: Duration, outcome: Outcome<'_>) {
    let elapsed_ms = elapsed_ms(elapsed);
    let (status, rpc_code, error_code, discord) = match outcome {
        Outcome::Ok => ("ok", None, None, DiscordAnswer::default()),
        Outcome::Completed => ("completed", None, None, DiscordAnswer::default()),
        Outcome::Error(error) => (
            "error",
            Some(error.code),
            error_code(error),
            DiscordAnswer::of(error),
        ),
    };
    let (http_status, discord_code) = (discord.http_status, discord.discord_code);
    let timed_out = error_code.is_some_and(is_timeout_code);
    if timed_out || elapsed > SLOW_RPC {
        tracing::warn!(
            method,
            elapsed_ms,
            outcome = status,
            rpc_code,
            error_code,
            http_status,
            discord_code,
            "rpc completed"
        );
    } else if method == "ping" {
        tracing::debug!(
            method,
            elapsed_ms,
            outcome = status,
            rpc_code,
            error_code,
            "rpc completed"
        );
    } else {
        tracing::info!(
            method,
            elapsed_ms,
            outcome = status,
            rpc_code,
            error_code,
            http_status,
            discord_code,
            "rpc completed"
        );
    }
}

/// HTTP status and Discord JSON code of an error that came from Discord.
#[derive(Default)]
struct DiscordAnswer {
    http_status: Option<u64>,
    discord_code: Option<i64>,
}

impl DiscordAnswer {
    fn of(error: &RpcError) -> Self {
        let Some(detail) = error.data.as_ref().and_then(|data| data.get("error")) else {
            return Self::default();
        };
        if detail["error_source"] != "discord" {
            return Self::default();
        }
        Self {
            http_status: detail["http_status"].as_u64(),
            discord_code: detail["discord_code"].as_i64(),
        }
    }
}

/// The structured `data.error.code`, if it is a plain identifier.
fn error_code(error: &RpcError) -> Option<&str> {
    let code = error.data.as_ref()?.get("error")?.get("code")?.as_str()?;
    let plain = !code.is_empty()
        && code.len() <= 64
        && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    plain.then_some(code)
}

fn is_timeout_code(code: &str) -> bool {
    let code = code.to_ascii_uppercase();
    code == "DAEMON_DEADLINE_EXCEEDED" || code.contains("TIMEOUT")
}

fn elapsed_ms(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

async fn write_response(
    write_half: &mut tokio::net::unix::OwnedWriteHalf,
    response: &RpcResponse,
) -> anyhow::Result<()> {
    let mut payload = serde_json::to_string(response)?;
    payload.push('\n');
    write_half.write_all(payload.as_bytes()).await?;
    write_half.flush().await?;
    Ok(())
}

/// Detects that the peer of a Unix stream can no longer receive data.
///
/// The peer shutting down only its write side delivers EOF to our reader but
/// leaves our write side usable. Only a full close (or `shutdown(RDWR)`) by
/// the peer sets `EPOLLHUP`/`EV_EOF` on the write side, which tokio reports
/// as "write closed". The socket is watched through a duplicated descriptor
/// with its own reactor registration, so consuming readiness here never
/// stalls writes on the real stream.
struct PeerHangup {
    watcher: UnixStream,
}

impl PeerHangup {
    fn watch(stream: &UnixStream) -> io::Result<Self> {
        let fd = stream.as_fd().try_clone_to_owned()?;
        let watcher = UnixStream::from_std(std::os::unix::net::UnixStream::from(fd))?;
        Ok(Self { watcher })
    }

    /// Resolves once the peer hung up. Cancel safe.
    async fn wait(&self) -> io::Result<()> {
        loop {
            let ready = self.watcher.ready(Interest::WRITABLE).await?;
            if ready.is_write_closed() {
                return Ok(());
            }
            // Consume the plain "writable" edge so the next wait sleeps until
            // the socket state changes again; closed bits are never cleared.
            let _ = self.watcher.try_io(Interest::WRITABLE, || {
                Err::<(), _>(io::ErrorKind::WouldBlock.into())
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::*;
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::Notify;

    /// `get_me` never completes; `list_guilds` completes after a short delay.
    #[derive(Default)]
    struct HangingApi {
        started: Notify,
        dropped: Arc<AtomicBool>,
    }

    struct SetOnDrop(Arc<AtomicBool>);
    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl ReaderApi for HangingApi {
        async fn ping(&self) -> Result<Value, RpcError> {
            Ok(json!({"ok": true}))
        }
        async fn get_me(&self) -> Result<Value, RpcError> {
            let _guard = SetOnDrop(Arc::clone(&self.dropped));
            self.started.notify_one();
            std::future::pending().await
        }
        async fn list_guilds(&self) -> Result<Value, RpcError> {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(json!({"guilds": []}))
        }
        async fn get_capabilities(&self) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn list_channels(&self, _: GuildIdParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn list_dms(&self) -> Result<Value, RpcError> {
            Err(RpcError::structured(
                -32000,
                json!({"error":{"error_source":"discord","code":"credential_rejected","http_status":401,"discord_code":0,"retryable":false}}),
            ))
        }
        async fn recent_messages(&self, _: ChannelParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn messages_before(&self, _: BeforeParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn messages_after(&self, _: AfterParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn get_message(&self, _: MessageParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn get_message_raw(&self, _: MessageParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn message_context(&self, _: ContextParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn search_messages(&self, _: SearchParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn search_server_side(&self, _: SearchParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn list_mentions(&self, _: InboxFilter) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn list_replies(&self, _: InboxFilter) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn read_thread(&self, _: ThreadParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn list_threads(&self, _: ThreadsParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn list_changed_channels(&self, _: ChangedChannelsParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn get_sync_status(&self) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn start_sync(&self, _: SyncStartParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn get_sync_progress(&self, _: SyncProgressParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn get_member(&self, _: MemberParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn get_message_events(&self, _: MessageEventsParams) -> Result<Value, RpcError> {
            unreachable!()
        }
        async fn get_attachment(&self, _: MessageParams) -> Result<Value, RpcError> {
            unreachable!()
        }
    }

    struct Harness {
        api: Arc<HangingApi>,
        client: UnixStream,
        server: tokio::task::JoinHandle<anyhow::Result<()>>,
    }

    fn connect(config: ServerConfig) -> Harness {
        let (client, server_side) = UnixStream::pair().unwrap();
        let api = Arc::new(HangingApi::default());
        let server = tokio::spawn(handle_connection(
            server_side,
            Arc::clone(&api) as Arc<dyn ReaderApi>,
            config,
        ));
        Harness {
            api,
            client,
            server,
        }
    }

    async fn send(stream: &mut UnixStream, lines: &[Value]) {
        let mut payload = String::new();
        for line in lines {
            payload.push_str(&line.to_string());
            payload.push('\n');
        }
        stream.write_all(payload.as_bytes()).await.unwrap();
    }

    async fn read_responses(stream: UnixStream, count: usize) -> Vec<RpcResponse> {
        let mut lines = BufReader::new(stream).lines();
        let mut responses = Vec::new();
        for _ in 0..count {
            let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .expect("response arrives")
                .unwrap()
                .expect("connection stays open");
            responses.push(serde_json::from_str(&line).unwrap());
        }
        responses
    }

    async fn assert_cancelled(
        api: &HangingApi,
        server: tokio::task::JoinHandle<anyhow::Result<()>>,
    ) {
        let result = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("connection task ends promptly");
        result.unwrap().unwrap();
        assert!(api.dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn full_close_cancels_in_flight_request() {
        let mut harness = connect(ServerConfig::default());
        send(&mut harness.client, &[json!({"id": 1, "method": "get_me"})]).await;
        harness.api.started.notified().await;
        drop(harness.client);
        assert_cancelled(&harness.api, harness.server).await;
    }

    #[tokio::test]
    async fn close_right_after_sending_still_cancels() {
        let mut harness = connect(ServerConfig::default());
        send(&mut harness.client, &[json!({"id": 1, "method": "get_me"})]).await;
        drop(harness.client);
        assert_cancelled(&harness.api, harness.server).await;
    }

    #[tokio::test]
    async fn write_half_close_keeps_delivering_responses() {
        let harness = connect(ServerConfig::default());
        let (read_half, mut write_half) = harness.client.into_split();
        let mut payload = String::new();
        for line in [
            json!({"id": 1, "method": "list_guilds"}),
            json!({"id": 2, "method": "ping"}),
        ] {
            payload.push_str(&line.to_string());
            payload.push('\n');
        }
        write_half.write_all(payload.as_bytes()).await.unwrap();
        write_half.shutdown().await.unwrap();
        let stream = read_half.reunite(write_half).unwrap();
        let responses = read_responses(stream, 2).await;
        assert_eq!(responses[0].id, Some(1));
        assert!(responses[0].result.is_some());
        assert_eq!(responses[1].id, Some(2));
        harness.server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn full_close_after_write_half_close_cancels() {
        let harness = connect(ServerConfig::default());
        let (read_half, mut write_half) = harness.client.into_split();
        write_half
            .write_all(format!("{}\n", json!({"id": 1, "method": "get_me"})).as_bytes())
            .await
            .unwrap();
        write_half.shutdown().await.unwrap();
        harness.api.started.notified().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !harness.server.is_finished(),
            "half close is not a disconnect"
        );
        drop((read_half, write_half));
        assert_cancelled(&harness.api, harness.server).await;
    }

    #[tokio::test]
    async fn pipelined_requests_are_answered_in_order() {
        let mut harness = connect(ServerConfig::default());
        send(
            &mut harness.client,
            &[
                json!({"id": 1, "method": "list_guilds"}),
                json!({"id": 2, "method": "ping"}),
                json!({"id": 3, "method": "list_guilds"}),
            ],
        )
        .await;
        let responses = read_responses(harness.client, 3).await;
        let ids: Vec<_> = responses.iter().map(|r| r.id).collect();
        assert_eq!(ids, [Some(1), Some(2), Some(3)]);
        assert!(responses.iter().all(|r| r.error.is_none()));
    }

    #[tokio::test]
    async fn deadline_returns_structured_retryable_error_and_connection_survives() {
        let mut harness = connect(ServerConfig {
            rpc_deadline: Duration::from_millis(100),
        });
        send(
            &mut harness.client,
            &[
                json!({"id": 1, "method": "get_me"}),
                json!({"id": 2, "method": "ping"}),
            ],
        )
        .await;
        let responses = read_responses(harness.client, 2).await;
        let error = responses[0].error.as_ref().expect("deadline error");
        assert_eq!(responses[0].id, Some(1));
        let data = &error.data.as_ref().unwrap()["error"];
        assert_eq!(data["code"], "DAEMON_DEADLINE_EXCEEDED");
        assert_eq!(data["stage"], "rpc");
        assert_eq!(data["retryable"], true);
        assert_eq!(data["operation"], "get_me");
        assert_eq!(data["deadline_ms"], 100);
        assert!(data["elapsed_ms"].as_u64().unwrap() >= 100);
        assert!(harness.api.dropped.load(Ordering::SeqCst));
        assert_eq!(responses[1].id, Some(2));
        assert!(responses[1].result.is_some());
    }

    #[tokio::test]
    async fn notifications_get_no_response_line() {
        let mut harness = connect(ServerConfig::default());
        send(
            &mut harness.client,
            &[
                json!({"method": "ping"}),
                json!({"id": 9, "method": "ping"}),
            ],
        )
        .await;
        let responses = read_responses(harness.client, 1).await;
        assert_eq!(responses[0].id, Some(9));
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl CapturedLogs {
        /// Capture events on this thread (tests run on a current-thread runtime).
        fn install(level: tracing::Level) -> (Self, tracing::subscriber::DefaultGuard) {
            let logs = Self::default();
            let writer = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_max_level(level)
                .finish();
            (logs, tracing::subscriber::set_default(subscriber))
        }

        fn lines(&self) -> Vec<String> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .map(str::to_string)
                .collect()
        }
    }

    #[tokio::test]
    async fn completed_rpc_logs_method_elapsed_and_outcome_once() {
        let (logs, _guard) = CapturedLogs::install(tracing::Level::DEBUG);
        let mut harness = connect(ServerConfig::default());
        send(
            &mut harness.client,
            &[json!({"id": 1, "method": "list_guilds"})],
        )
        .await;
        read_responses(harness.client, 1).await;
        harness.server.await.unwrap().unwrap();
        let lines: Vec<_> = logs
            .lines()
            .into_iter()
            .filter(|line| line.contains("rpc completed"))
            .collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains(" INFO "), "{}", lines[0]);
        assert!(lines[0].contains("method=\"list_guilds\""), "{}", lines[0]);
        assert!(lines[0].contains("elapsed_ms="), "{}", lines[0]);
        assert!(lines[0].contains("outcome=\"ok\""), "{}", lines[0]);
    }

    #[tokio::test]
    async fn discord_errors_log_their_http_status_and_discord_code() {
        let (logs, _guard) = CapturedLogs::install(tracing::Level::DEBUG);
        let mut harness = connect(ServerConfig::default());
        send(
            &mut harness.client,
            &[
                json!({"id": 1, "method": "list_dms"}),
                json!({"id": 2, "method": "list_guilds"}),
            ],
        )
        .await;
        read_responses(harness.client, 2).await;
        harness.server.await.unwrap().unwrap();
        let lines: Vec<_> = logs
            .lines()
            .into_iter()
            .filter(|line| line.contains("rpc completed"))
            .collect();
        let failed = lines
            .iter()
            .find(|line| line.contains("method=\"list_dms\""))
            .expect("list_dms logged");
        assert!(
            failed.contains("error_code=\"credential_rejected\""),
            "{failed}"
        );
        assert!(failed.contains("http_status=401"), "{failed}");
        assert!(failed.contains("discord_code=0"), "{failed}");
        let ok = lines
            .iter()
            .find(|line| line.contains("method=\"list_guilds\""))
            .expect("list_guilds logged");
        assert!(!ok.contains("http_status"), "{ok}");
    }

    #[tokio::test]
    async fn unknown_methods_and_error_messages_stay_out_of_logs() {
        let (logs, _guard) = CapturedLogs::install(tracing::Level::DEBUG);
        let mut harness = connect(ServerConfig::default());
        send(
            &mut harness.client,
            &[
                json!({"id": 1, "method": "send_SENTINEL_METHOD"}),
                json!({"id": 2, "method": "recent_messages", "params": {"channel_id": "SENTINEL_PARAM", "limit": 0}}),
            ],
        )
        .await;
        read_responses(harness.client, 2).await;
        harness.server.await.unwrap().unwrap();
        let text = logs.lines().join("\n");
        assert!(!text.contains("SENTINEL"), "{text}");
        assert!(text.contains("method=\"unknown\""), "{text}");
        assert!(text.contains("rpc_code=-32601"), "{text}");
        assert!(text.contains("error_code=\"INVALID_PARAMS\""), "{text}");
    }

    #[tokio::test]
    async fn deadline_and_disconnect_are_logged_as_warnings() {
        let (logs, _guard) = CapturedLogs::install(tracing::Level::INFO);
        let mut harness = connect(ServerConfig {
            rpc_deadline: Duration::from_millis(50),
        });
        send(&mut harness.client, &[json!({"id": 1, "method": "get_me"})]).await;
        read_responses(harness.client, 1).await;
        harness.server.await.unwrap().unwrap();

        let mut harness = connect(ServerConfig::default());
        send(&mut harness.client, &[json!({"id": 1, "method": "get_me"})]).await;
        harness.api.started.notified().await;
        drop(harness.client);
        assert_cancelled(&harness.api, harness.server).await;

        let lines = logs.lines();
        let deadline = lines
            .iter()
            .find(|line| line.contains("DAEMON_DEADLINE_EXCEEDED"))
            .expect("deadline logged");
        assert!(deadline.contains(" WARN "), "{deadline}");
        assert!(deadline.contains("method=\"get_me\""), "{deadline}");
        let disconnect = lines
            .iter()
            .find(|line| line.contains("client disconnected"))
            .expect("disconnect logged");
        assert!(disconnect.contains(" WARN "), "{disconnect}");
        assert!(disconnect.contains("method=get_me"), "{disconnect}");
        assert!(disconnect.contains("elapsed_ms="), "{disconnect}");
    }

    #[tokio::test]
    async fn ping_completions_are_debug_only() {
        let (logs, _guard) = CapturedLogs::install(tracing::Level::INFO);
        let mut harness = connect(ServerConfig::default());
        send(&mut harness.client, &[json!({"id": 1, "method": "ping"})]).await;
        read_responses(harness.client, 1).await;
        harness.server.await.unwrap().unwrap();
        assert!(logs.lines().is_empty(), "{:?}", logs.lines());
    }
}
