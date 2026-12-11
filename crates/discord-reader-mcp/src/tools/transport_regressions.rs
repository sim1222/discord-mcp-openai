//! Exercises the MCP router, daemon client, and response transport in one session.

use super::*;
use futures::{channel::mpsc, StreamExt};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn account_tools_handle_large_inventory_optional_arguments_and_errors_in_one_session() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("daemon.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let observed = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let daemon_observed = Arc::clone(&observed);
    let daemon = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let observed = Arc::clone(&daemon_observed);
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let line = BufReader::new(read)
                    .lines()
                    .next_line()
                    .await
                    .unwrap()
                    .unwrap();
                let request: Value = serde_json::from_str(&line).unwrap();
                let ordinal = {
                    let mut requests = observed.lock().unwrap();
                    requests.push(request.clone());
                    requests.len()
                };
                let response = match request["method"].as_str().unwrap() {
                    "get_read_state" if ordinal == 1 => {
                        let rows: Vec<Value> = (1..=13_000).map(|id| json!({
                            "channel_id":id.to_string(),"last_read_message_id":null,
                            "discord_mention_count":null,"availability":"unobserved",
                            "reason":"synthetic_read_position_not_observed","observed_at":null,
                            "version":null,"source":"synthetic_regression"
                        })).collect();
                        json!({"id":request["id"],"result":{"scope":{"guild_id":"42"},"complete":false,"read_state":rows}})
                    }
                    "get_account_coverage" if ordinal == 4 => json!({
                        "id":request["id"],"error":{"code":-32001,"message":"synthetic temporary failure",
                        "data":{"error":{"error_source":"transport","code":"temporary_failure","operation":"get_account_coverage","retryable":true}}}
                    }),
                    "get_account_coverage" => {
                        json!({"id":request["id"],"result":{"coverage":{"targets_total":13_000,"complete":false,"targets":[]}}})
                    }
                    "get_read_state"
                        if request["params"]["cursor"].is_string()
                            && request["params"]["refresh"] != false =>
                    {
                        json!({
                            "id":request["id"],"error":{"code":-32602,"message":"cannot refresh immutable continuation",
                            "data":{"error":{"error_source":"client","code":"INVALID_PARAMS","operation":"get_read_state","retryable":false}}}
                        })
                    }
                    "get_read_state" => {
                        json!({"id":request["id"],"result":{"read_state":[],"complete":false}})
                    }
                    "get_member" => {
                        json!({"id":request["id"],"error":{"code":-32004,"message":"cache operation failed; inspect daemon database diagnostics","data":{"error":{"code":"CACHE_SQLITE_ERROR","error_source":"cache","operation":"get_member","retryable":false,"message":"cache operation failed; inspect daemon database diagnostics"}}}})
                    }
                    "get_me" => json!({"id":request["id"],"result":{"me":{"id":"7"}}}),
                    "list_recent_mentions" => json!({"id":request["id"],"result":{
                        "mentions":[{"preview":"\"\\\n\u{0000}界".repeat(600)}],
                        "has_more":false,"complete":false
                    }}),
                    _ => panic!("unexpected synthetic RPC method"),
                };
                let mut payload = response.to_string();
                payload.push('\n');
                write.write_all(payload.as_bytes()).await.unwrap();
            });
        }
    });

    let (sender, incoming) = mpsc::unbounded::<rmcp::model::ClientJsonRpcMessage>();
    let (outgoing, mut receiver) = mpsc::unbounded::<rmcp::model::ServerJsonRpcMessage>();
    let tools = DiscordReaderTools::new(Arc::new(RpcClient::new(socket)));
    let server = tokio::spawn(async move {
        rmcp::serve_server(tools, (outgoing, incoming))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap()
    });
    sender.unbounded_send(serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"account-regression","version":"1"}}})).unwrap()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), receiver.next())
        .await
        .unwrap()
        .unwrap();
    sender
        .unbounded_send(
            serde_json::from_value(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .unwrap(),
        )
        .unwrap();

    let calls = [
        (
            "get_read_state",
            Some(json!({"guild_id":"42","refresh":false})),
            false,
        ),
        ("get_read_state", None, false),
        ("get_account_coverage", None, false),
        ("get_account_coverage", Some(json!({})), true),
        ("get_read_state", Some(json!({})), false),
        ("get_account_coverage", Some(json!({})), false),
        (
            "get_read_state",
            Some(json!({"guild_id":"42","cursor":"synthetic-snapshot:100"})),
            false,
        ),
        ("get_me", None, false),
        ("get_member", Some(json!({"guild_id":"42"})), true),
        ("start_account_sync", Some(json!({"dryrun":true})), true),
        ("start_account_sync", Some(json!({"exclude":["200"]})), true),
        ("start_sync", Some(json!({"safety":{"dry_run":true}})), true),
        ("start_sync", Some(json!({"scpoe":"all"})), true),
        (
            "list_recent_mentions",
            Some(json!({"since_message_id":"1"})),
            false,
        ),
    ];
    for (index, (name, arguments, expected_error)) in calls.into_iter().enumerate() {
        let id = index + 2;
        let mut params = json!({"name":name});
        if let Some(arguments) = arguments {
            params["arguments"] = arguments;
        }
        sender
            .unbounded_send(
                serde_json::from_value(
                    json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":params}),
                )
                .unwrap(),
            )
            .unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(10), receiver.next())
            .await
            .expect("same MCP session must remain responsive")
            .expect("MCP transport closed");
        let response = serde_json::to_value(response).unwrap();
        assert_eq!(response["id"], id);
        assert!(
            response["error"].is_null(),
            "protocol error for {name}: {response}"
        );
        assert_eq!(
            response["result"]["isError"].as_bool().unwrap_or(false),
            expected_error,
            "unexpected tool result for {name}"
        );
        let text = response["result"]["content"][0]["text"].as_str().unwrap();
        let result: Value = serde_json::from_str(text).unwrap();
        if index == 0 {
            assert_eq!(result["read_state"].as_array().unwrap().len(), 13_000);
            assert!(
                text.len() > 1024 * 1024,
                "exercise a response larger than one MiB"
            );
        } else if expected_error {
            assert_eq!(response["result"]["structuredContent"], result);
            if name == "get_member" {
                assert_eq!(result["error"]["code"], "CACHE_SQLITE_ERROR");
                assert_eq!(result["error"]["error_source"], "cache");
                assert_eq!(result["error"]["operation"], "get_member");
                assert_eq!(result["error"]["retryable"], false);
                assert_eq!(result["rpc_code"], -32004);
            } else if name.starts_with("start_") {
                assert_eq!(result["error"]["code"], "INVALID_PARAMS");
                assert_eq!(result["error"]["retryable"], false);
            } else {
                assert_eq!(result["error"]["code"], "temporary_failure");
                assert_eq!(result["error"]["retryable"], true);
            }
        } else if name == "get_account_coverage" {
            assert_eq!(result["coverage"]["targets_total"], 13_000);
        } else if name == "get_me" {
            assert_eq!(result["me"]["id"], "7");
        } else if name == "list_recent_mentions" {
            assert!(text.len() <= 12 * 1024);
            assert!(serde_json::to_vec(&response).unwrap().len() < 32 * 1024);
            assert_eq!(result["mentions"].as_array().unwrap().len(), 1);
        }
    }
    let requests = observed.lock().unwrap();
    assert_eq!(requests.len(), 10);
    assert_eq!(requests[9]["params"]["limit"], 20);
    assert!(requests
        .iter()
        .all(|request| !request["method"].as_str().unwrap().starts_with("start_")));
    assert_eq!(requests[0]["params"]["guild_id"], "42");
    assert_eq!(requests[0]["params"]["refresh"], false);
    assert_eq!(requests[1]["params"]["refresh"], true);
    assert_eq!(requests[6]["params"]["cursor"], "synthetic-snapshot:100");
    assert_eq!(requests[6]["params"]["refresh"], false);
    drop(requests);
    drop(sender);
    server.abort();
    daemon.abort();
}

#[tokio::test]
async fn credential_rejection_and_its_action_reach_the_mcp_client_verbatim() {
    const ACTION: &str = "replace the Discord token and restart discord-reader";
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("daemon.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let daemon = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let line = BufReader::new(read)
                    .lines()
                    .next_line()
                    .await
                    .unwrap()
                    .unwrap();
                let request: Value = serde_json::from_str(&line).unwrap();
                let rejection = json!({"at":"2026-12-11T00:00:00.000Z","via":{"kind":"rest","route":"GET /users/@me","http_status":401,"discord_code":null}});
                let error = match request["method"].as_str().unwrap() {
                    "get_capabilities" => {
                        let response = json!({"id":request["id"],"error":{"code":-32000,"message":"discord","data":{"error":{"error_source":"discord","code":"discord_error","http_status":503,"retryable":true,"operation":"get_capabilities","message":"Discord request failed (HTTP 503, code unknown)"},"credential":{"status":"ok","at":null,"via":null,"rotated":true,"rotated_at":"2026-12-11T00:00:00.000Z"}}}});
                        let mut payload = response.to_string();
                        payload.push('\n');
                        write.write_all(payload.as_bytes()).await.unwrap();
                        return;
                    }
                    "get_me" => {
                        json!({"error_source":"discord","code":"credential_rejected","http_status":401,"discord_code":0,"retryable":false,"operation":"GET /users/@me","credential_rejection":rejection,"action":ACTION,"message":"Discord rejected the credential (HTTP 401)"})
                    }
                    "start_sync" => {
                        json!({"error_source":"discord","code":"credential_rejected","http_status":null,"discord_code":null,"retryable":false,"operation":"start_sync","credential_rejection":rejection,"action":ACTION,"message":"request not sent: Discord rejected the credential earlier"})
                    }
                    _ => panic!("unexpected synthetic RPC method"),
                };
                let response = json!({"id":request["id"],"error":{"code":-32000,"message":"discord","data":{"error":error,"context":null}}});
                let mut payload = response.to_string();
                payload.push('\n');
                write.write_all(payload.as_bytes()).await.unwrap();
            });
        }
    });

    let (sender, incoming) = mpsc::unbounded::<rmcp::model::ClientJsonRpcMessage>();
    let (outgoing, mut receiver) = mpsc::unbounded::<rmcp::model::ServerJsonRpcMessage>();
    let tools = DiscordReaderTools::new(Arc::new(RpcClient::new(socket)));
    let server = tokio::spawn(async move {
        rmcp::serve_server(tools, (outgoing, incoming))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap()
    });
    sender.unbounded_send(serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"credential-regression","version":"1"}}})).unwrap()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), receiver.next())
        .await
        .unwrap()
        .unwrap();
    sender
        .unbounded_send(
            serde_json::from_value(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .unwrap(),
        )
        .unwrap();

    for (id, name, arguments, http_status) in [
        (2, "get_me", json!({}), json!(401)),
        (3, "start_sync", json!({"scope":"all"}), Value::Null),
    ] {
        sender
            .unbounded_send(
                serde_json::from_value(json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":arguments}}))
                    .unwrap(),
            )
            .unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(10), receiver.next())
            .await
            .unwrap()
            .unwrap();
        let response = serde_json::to_value(response).unwrap();
        assert_eq!(response["result"]["isError"], true, "{response}");
        let text = response["result"]["content"][0]["text"].as_str().unwrap();
        let result: Value = serde_json::from_str(text).unwrap();
        assert_eq!(response["result"]["structuredContent"], result);
        let error = &result["error"];
        assert_eq!(error["code"], "credential_rejected", "{name}");
        assert_eq!(error["error_source"], "discord");
        assert_eq!(error["retryable"], false);
        assert_eq!(error["action"], ACTION, "{name}");
        assert_eq!(error["http_status"], http_status, "{name}");
        assert_eq!(error["credential_rejection"]["via"]["http_status"], 401);
        assert_eq!(error["operation"], name);
        assert_eq!(error["layer"], "discord_api");
        assert_eq!(result["error_code"], "credential_rejected");
        assert_eq!(result["rpc_code"], -32000);
    }

    sender
        .unbounded_send(
            serde_json::from_value(json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"get_capabilities","arguments":{}}}))
                .unwrap(),
        )
        .unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(10), receiver.next())
        .await
        .unwrap()
        .unwrap();
    let response = serde_json::to_value(response).unwrap();
    assert_eq!(response["result"]["isError"], true, "{response}");
    let result = &response["result"]["structuredContent"];
    assert_eq!(result["error"]["code"], "discord_error");
    assert_eq!(result["error"]["retryable"], true);
    assert_eq!(result["credential"]["status"], "ok", "{result}");
    assert_eq!(result["credential"]["rotated"], true);
    drop(sender);
    server.abort();
    daemon.abort();
}

#[tokio::test]
async fn gateway_switch_marker_and_setting_reach_the_mcp_client_verbatim() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("daemon.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let observed = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let daemon_observed = Arc::clone(&observed);
    let daemon = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let observed = Arc::clone(&daemon_observed);
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let line = BufReader::new(read)
                    .lines()
                    .next_line()
                    .await
                    .unwrap()
                    .unwrap();
                let request: Value = serde_json::from_str(&line).unwrap();
                observed.lock().unwrap().push(request.clone());
                let result = match request["method"].as_str().unwrap() {
                    "get_read_state" => json!({
                        "read_state":[{"channel_id":"200","discord_mention_count":3,"availability":"available"}],
                        "complete":false,
                        "refresh_skipped":{"reason":"gateway_observation_disabled"}
                    }),
                    "get_capabilities" => json!({"auth":"user","gateway_observation":"disabled"}),
                    _ => panic!("unexpected synthetic RPC method"),
                };
                let mut payload = json!({"id":request["id"],"result":result}).to_string();
                payload.push('\n');
                write.write_all(payload.as_bytes()).await.unwrap();
            });
        }
    });

    let (sender, incoming) = mpsc::unbounded::<rmcp::model::ClientJsonRpcMessage>();
    let (outgoing, mut receiver) = mpsc::unbounded::<rmcp::model::ServerJsonRpcMessage>();
    let tools = DiscordReaderTools::new(Arc::new(RpcClient::new(socket)));
    let server = tokio::spawn(async move {
        rmcp::serve_server(tools, (outgoing, incoming))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap()
    });
    sender.unbounded_send(serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"gateway-switch-regression","version":"1"}}})).unwrap()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), receiver.next())
        .await
        .unwrap()
        .unwrap();
    sender
        .unbounded_send(
            serde_json::from_value(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .unwrap(),
        )
        .unwrap();

    let mut results = Vec::new();
    for (id, name) in [(2, "get_read_state"), (3, "get_capabilities")] {
        sender
            .unbounded_send(
                serde_json::from_value(json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":{}}}))
                    .unwrap(),
            )
            .unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(10), receiver.next())
            .await
            .unwrap()
            .unwrap();
        let response = serde_json::to_value(response).unwrap();
        assert_eq!(response["id"], id);
        assert!(
            !response["result"]["isError"].as_bool().unwrap_or(false),
            "{response}"
        );
        let text = response["result"]["content"][0]["text"].as_str().unwrap();
        results.push(serde_json::from_str::<Value>(text).unwrap());
    }
    assert_eq!(
        results[0]["refresh_skipped"],
        json!({"reason":"gateway_observation_disabled"})
    );
    assert_eq!(results[0]["read_state"][0]["discord_mention_count"], 3);
    assert_eq!(results[1]["gateway_observation"], "disabled");

    let requests = observed.lock().unwrap();
    assert_eq!(requests[0]["method"], "get_read_state");
    assert_eq!(
        requests[0]["params"]["refresh"], true,
        "scheduled runs keep asking for a refresh; the daemon decides"
    );
    drop(requests);
    drop(sender);
    server.abort();
    daemon.abort();
}
