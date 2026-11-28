//! JSON-Lines RPC client for `discord-reader-daemon`.
//!
//! This is the MCP server's only path to Discord data. It speaks the
//! read-only protocol over a Unix domain socket and holds no Discord
//! credential itself.

use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// How long one RPC call may take, connect retry included.
///
/// Sits between the daemon's own 80 s deadline and the 90 s an upstream MCP
/// connector waits, so a structured error reaches the connector first.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(85);

/// Calls slower than this are logged at `WARN`.
const SLOW_CALL: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum RpcClientError {
    #[error("cannot reach discord-reader-daemon at {path}: {source}")]
    Connect {
        path: String,
        source: std::io::Error,
    },
    #[error("rpc protocol error: {0}")]
    Protocol(String),
    #[error("rpc call timed out")]
    Timeout,
    #[error("daemon returned error {code}: {message}")]
    Remote {
        code: i64,
        message: String,
        data: Option<Value>,
    },
}

#[derive(Debug, Serialize)]
struct RpcRequest {
    id: u64,
    method: String,
    params: Value,
}

#[derive(Debug, Deserialize)]
struct RpcResponse {
    #[allow(dead_code)]
    id: Option<u64>,
    result: Option<Value>,
    error: Option<RpcErrorPayload>,
}

#[derive(Debug, Deserialize)]
struct RpcErrorPayload {
    code: i64,
    message: String,
    #[serde(default)]
    data: Option<Value>,
}

/// Client for the daemon's Unix socket RPC.
#[derive(Debug, Clone)]
pub struct RpcClient {
    socket: PathBuf,
    call_timeout: Duration,
}

impl RpcClient {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
            call_timeout: CALL_TIMEOUT,
        }
    }

    #[cfg(test)]
    fn with_call_timeout(mut self, call_timeout: Duration) -> Self {
        self.call_timeout = call_timeout;
        self
    }

    /// Call a read-only RPC method.
    ///
    /// Each call opens its own connection (and retries once on connect
    /// failure), so the client reconnects automatically whenever the daemon
    /// restarts. Startup ordering is never load-bearing.
    ///
    /// Every call emits one log event: its outcome, or `abandoned` when the
    /// caller drops the call before it finishes.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value, RpcClientError> {
        let log = CallLog::start(method);
        let work = async {
            match self.call_once(method, params.clone()).await {
                Err(RpcClientError::Connect { .. }) => self.call_once(method, params).await,
                other => other,
            }
        };
        let result = tokio::time::timeout(self.call_timeout, work)
            .await
            .unwrap_or(Err(RpcClientError::Timeout));
        log.finish(&result);
        result
    }

    async fn call_once(&self, method: &str, params: Value) -> Result<Value, RpcClientError> {
        let request = RpcRequest {
            id: 1,
            method: method.to_string(),
            params,
        };

        let stream =
            UnixStream::connect(&self.socket)
                .await
                .map_err(|source| RpcClientError::Connect {
                    path: self.socket.display().to_string(),
                    source,
                })?;
        let (read_half, mut write_half) = stream.into_split();
        let mut lines = BufReader::new(read_half).lines();

        let mut payload =
            serde_json::to_string(&request).map_err(|e| RpcClientError::Protocol(e.to_string()))?;
        payload.push('\n');
        write_half
            .write_all(payload.as_bytes())
            .await
            .map_err(|e| RpcClientError::Protocol(e.to_string()))?;
        write_half
            .flush()
            .await
            .map_err(|e| RpcClientError::Protocol(e.to_string()))?;

        let line = lines
            .next_line()
            .await
            .map_err(|e| RpcClientError::Protocol(e.to_string()))?
            .ok_or_else(|| RpcClientError::Protocol("daemon closed the connection".into()))?;

        let response: RpcResponse = serde_json::from_str(&line)
            .map_err(|e| RpcClientError::Protocol(format!("invalid response: {e}")))?;

        if let Some(error) = response.error {
            return Err(RpcClientError::Remote {
                code: error.code,
                message: error.message,
                data: error.data,
            });
        }
        response
            .result
            .ok_or_else(|| RpcClientError::Protocol("response has neither result nor error".into()))
    }
}

/// The single log event of one [`RpcClient::call`].
struct CallLog<'a> {
    method: &'a str,
    started: Instant,
    finished: bool,
}

impl<'a> CallLog<'a> {
    fn start(method: &'a str) -> Self {
        Self {
            method,
            started: Instant::now(),
            finished: false,
        }
    }

    fn finish(mut self, result: &Result<Value, RpcClientError>) {
        self.finished = true;
        let elapsed = self.started.elapsed();
        let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let method = self.method;
        let (outcome, rpc_code, error_code) = match result {
            Ok(_) => ("ok", None, None),
            Err(RpcClientError::Remote { code, data, .. }) => (
                "remote_error",
                Some(*code),
                remote_error_code(data.as_ref()),
            ),
            Err(RpcClientError::Timeout) => ("timeout", None, Some("DAEMON_TIMEOUT")),
            Err(RpcClientError::Connect { .. }) => ("unavailable", None, None),
            Err(RpcClientError::Protocol(_)) => ("protocol_error", None, None),
        };
        let timed_out = error_code
            .is_some_and(|code| code.to_ascii_uppercase().contains("TIMEOUT"))
            || error_code == Some("DAEMON_DEADLINE_EXCEEDED");
        if timed_out || elapsed > SLOW_CALL {
            tracing::warn!(
                method,
                elapsed_ms,
                outcome,
                rpc_code,
                error_code,
                "daemon rpc finished"
            );
        } else if method == "ping" {
            tracing::debug!(
                method,
                elapsed_ms,
                outcome,
                rpc_code,
                error_code,
                "daemon rpc finished"
            );
        } else {
            tracing::info!(
                method,
                elapsed_ms,
                outcome,
                rpc_code,
                error_code,
                "daemon rpc finished"
            );
        }
    }
}

impl Drop for CallLog<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            tracing::warn!(
                method = self.method,
                elapsed_ms,
                outcome = "abandoned",
                "daemon rpc abandoned by caller"
            );
        }
    }
}

/// The daemon's structured `data.error.code`, if it is a plain identifier.
fn remote_error_code(data: Option<&Value>) -> Option<&str> {
    let code = data?.get("error")?.get("code")?.as_str()?;
    let plain = !code.is_empty()
        && code.len() <= 64
        && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    plain.then_some(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::net::UnixListener;

    async fn spawn_stub<F>(handler: F) -> (PathBuf, tokio::task::JoinHandle<()>)
    where
        F: Fn(Value) -> Option<String> + Send + Sync + 'static,
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stub.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let handler = std::sync::Arc::new(handler);
        let handle = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let (read_half, mut write_half) = stream.into_split();
                let mut lines = BufReader::new(read_half).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let request: Value = serde_json::from_str(&line).unwrap_or(json!({}));
                    if let Some(response) = handler(request.clone()) {
                        let _ = write_half
                            .write_all(format!("{response}\n").as_bytes())
                            .await;
                        let _ = write_half.flush().await;
                    }
                }
            }
        });
        // Keep the tempdir alive for the duration of the test.
        std::mem::forget(dir);
        (path, handle)
    }

    #[tokio::test]
    async fn call_round_trip() {
        let (path, handle) = spawn_stub(|request| {
            let id = request["id"].as_u64().unwrap_or(0);
            Some(json!({"id": id, "result": {"ok": true}}).to_string())
        })
        .await;

        let client = RpcClient::new(path);
        let result = client.call("ping", json!({})).await.unwrap();
        assert_eq!(result["ok"], json!(true));
        handle.abort();
    }

    #[tokio::test]
    async fn remote_errors_are_surfaced() {
        let (path, handle) = spawn_stub(|request| {
            let id = request["id"].as_u64().unwrap_or(0);
            Some(
                json!({"id": id, "error": {"code": -32601, "message": "unknown method: send_message"}})
                    .to_string(),
            )
        })
        .await;

        let client = RpcClient::new(path);
        let error = client.call("send_message", json!({})).await.unwrap_err();
        match error {
            RpcClientError::Remote { code, message, .. } => {
                assert_eq!(code, -32601);
                assert!(message.contains("unknown method"));
            }
            other => panic!("unexpected error: {other}"),
        }
        handle.abort();
    }

    #[tokio::test]
    async fn missing_socket_is_a_connection_error() {
        let client = RpcClient::new("/nonexistent/discord-reader.sock");
        let error = client.call("ping", json!({})).await.unwrap_err();
        assert!(matches!(error, RpcClientError::Connect { .. }));
    }

    #[tokio::test]
    async fn structured_error_data_survives_the_rpc_client() {
        let (path, handle) = spawn_stub(|request| Some(serde_json::json!({"id":request["id"],"error":{"code":-32602,"message":"invalid cursor","data":{"error":{"error_source":"client","code":"INVALID_PARAMS","operation":"list_changed_channels","retryable":false,"message":"invalid cursor"}}}}).to_string())).await;
        let error = RpcClient::new(path)
            .call("list_changed_channels", json!({"cursor":"invalid"}))
            .await
            .unwrap_err();
        match error {
            RpcClientError::Remote {
                data: Some(data), ..
            } => assert_eq!(data["error"]["operation"], "list_changed_channels"),
            other => panic!("unexpected error: {other}"),
        }
        handle.abort();
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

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
        /// Capture events on this thread (tests run on a current-thread runtime).
        fn install() -> (Self, tracing::subscriber::DefaultGuard) {
            let logs = Self::default();
            let writer = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish();
            (logs, tracing::subscriber::set_default(subscriber))
        }

        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[tokio::test]
    async fn completed_call_logs_method_elapsed_and_error_code() {
        let (logs, _guard) = CapturedLogs::install();
        let (path, handle) = spawn_stub(|request| Some(json!({"id":request["id"],"error":{"code":-32008,"message":"SENTINEL message","data":{"error":{"code":"DAEMON_DEADLINE_EXCEEDED","message":"SENTINEL message"}}}}).to_string())).await;
        let error = RpcClient::new(path)
            .call("list_mentions", json!({"query": "SENTINEL param"}))
            .await
            .unwrap_err();
        assert!(matches!(error, RpcClientError::Remote { .. }));
        handle.abort();
        let text = logs.text();
        let line = text
            .lines()
            .find(|line| line.contains("daemon rpc finished"))
            .expect("completion logged");
        assert!(line.contains(" WARN "), "{line}");
        assert!(line.contains("method=\"list_mentions\""), "{line}");
        assert!(line.contains("elapsed_ms="), "{line}");
        assert!(line.contains("outcome=\"remote_error\""), "{line}");
        assert!(line.contains("rpc_code=-32008"), "{line}");
        assert!(
            line.contains("error_code=\"DAEMON_DEADLINE_EXCEEDED\""),
            "{line}"
        );
        assert!(!text.contains("SENTINEL"), "{text}");
    }

    #[tokio::test]
    async fn call_timeout_is_reported_and_logged_as_warning() {
        let (logs, _guard) = CapturedLogs::install();
        let (path, handle) = spawn_stub(|_| None).await;
        let error = RpcClient::new(path)
            .with_call_timeout(Duration::from_millis(50))
            .call("list_mentions", json!({}))
            .await
            .unwrap_err();
        assert!(matches!(error, RpcClientError::Timeout));
        handle.abort();
        let text = logs.text();
        assert_eq!(text.matches("daemon rpc").count(), 1, "{text}");
        assert!(text.contains(" WARN "), "{text}");
        assert!(text.contains("outcome=\"timeout\""), "{text}");
        assert!(text.contains("error_code=\"DAEMON_TIMEOUT\""), "{text}");
    }

    #[tokio::test]
    async fn dropped_call_is_logged_as_abandoned() {
        let (logs, _guard) = CapturedLogs::install();
        let (path, handle) = spawn_stub(|_| None).await;
        let client = RpcClient::new(path);
        let outer = tokio::time::timeout(
            Duration::from_millis(50),
            client.call("list_recent_mentions", json!({})),
        )
        .await;
        assert!(outer.is_err());
        handle.abort();
        let text = logs.text();
        assert_eq!(text.matches("daemon rpc").count(), 1, "{text}");
        assert!(text.contains("outcome=\"abandoned\""), "{text}");
        assert!(text.contains("method=\"list_recent_mentions\""), "{text}");
    }

    #[tokio::test]
    async fn successful_ping_is_not_logged_at_info() {
        let (logs, _guard) = CapturedLogs::install();
        let (path, handle) = spawn_stub(|request| {
            Some(json!({"id": request["id"], "result": {"ok": true}}).to_string())
        })
        .await;
        RpcClient::new(path).call("ping", json!({})).await.unwrap();
        handle.abort();
        assert!(logs.text().is_empty(), "{}", logs.text());
    }

    #[test]
    fn call_timeout_answers_before_the_connector_gives_up() {
        assert!(CALL_TIMEOUT < Duration::from_secs(90));
        assert!(CALL_TIMEOUT > Duration::from_secs(80));
    }
}
