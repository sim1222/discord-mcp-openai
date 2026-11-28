//! Cached fallbacks of interactive reads against a mocked Discord.

use std::collections::VecDeque;

use discord_api::types::Message;
use serde_json::{json, Value};

use super::tests::{api_for, spawn_mock};
use crate::rpc::{
    AfterParams, BeforeParams, ChannelParams, ContextParams, MessageParams, ReaderApi,
};

const UNAVAILABLE: (u16, &str) = (503, r#"{"message":"unavailable"}"#);

fn wire(id: &str, channel: &str, reply_to: Option<&str>) -> Value {
    let mut message = json!({
        "id": id, "channel_id": channel, "author": {"id": "7", "username": "alice"},
        "content": format!("body {id}"), "timestamp": "2026-10-05T00:00:00.000000+00:00",
    });
    if let Some(target) = reply_to {
        message["type"] = json!(19);
        message["message_reference"] = json!({"message_id": target, "channel_id": channel});
    }
    message
}

fn message(id: &str, channel: &str) -> Message {
    serde_json::from_value(wire(id, channel, None)).unwrap()
}

fn seed_page(store: &discord_store::Store, channel: &str, ids: &[&str]) {
    let messages: Vec<Message> = ids.iter().map(|id| message(id, channel)).collect();
    store
        .save_body_page(channel, &messages, None, "2026-10-05T01:00:00Z", false)
        .unwrap();
}

fn responses(items: &[(u16, &str)]) -> VecDeque<(u16, String)> {
    items
        .iter()
        .map(|(status, body)| (*status, body.to_string()))
        .collect()
}

fn ids(value: &Value) -> Vec<String> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn retryable_discord_failure_serves_marked_cached_recent_page() {
    let mock = spawn_mock(responses(&[UNAVAILABLE])).await;
    let (api, store) = api_for(&mock.base);
    seed_page(&store, "200", &["10", "11", "12"]);
    let result = api
        .recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 2,
        })
        .await
        .unwrap();
    assert_eq!(result["source"], "cache");
    assert_eq!(result["stale"], true);
    assert_eq!(result["complete"], false);
    assert_eq!(result["fallback_reason"], "discord_error");
    assert_eq!(result["cached_at"], "2026-10-05T01:00:00Z");
    assert_eq!(ids(&result["messages"]), ["12", "11"]);
    assert_eq!(result["coverage"]["ranges"][0]["from_id"], "10");
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn exhausted_rate_limit_serves_cached_before_page() {
    let limited = (429, r#"{"message":"limited","retry_after":0}"#);
    let mock = spawn_mock(responses(&[limited, limited, limited])).await;
    let (api, store) = api_for(&mock.base);
    seed_page(&store, "200", &["8", "9", "10"]);
    let result = api
        .messages_before(BeforeParams {
            channel_id: "200".into(),
            before_message_id: "10".into(),
            limit: 50,
        })
        .await
        .unwrap();
    assert_eq!(result["fallback_reason"], "rate_limited");
    assert_eq!(ids(&result["messages"]), ["9", "8"]);
}

#[tokio::test]
async fn cached_after_page_keeps_continuation_contract() {
    let mock = spawn_mock(responses(&[UNAVAILABLE])).await;
    let (api, store) = api_for(&mock.base);
    seed_page(&store, "200", &["8", "9", "10", "11"]);
    let result = api
        .messages_after(AfterParams {
            channel_id: "200".into(),
            after_message_id: "8".into(),
            limit: 2,
        })
        .await
        .unwrap();
    assert_eq!(result["source"], "cache");
    assert_eq!(ids(&result["messages"]), ["10", "9"]);
    assert_eq!(result["next_after_message_id"], "8");
    assert_eq!(result["has_more"], false);
    assert_eq!(result["cache_next_after_message_id"], "10");
    assert_eq!(result["cache_has_more"], true);
    assert_eq!(result["covered_from"], "9");
    assert_eq!(result["covered_to"], "10");
    assert_eq!(result["coverage"]["complete"], false);
}

#[tokio::test]
async fn permission_not_found_and_unknown_channels_never_fall_back() {
    for (status, body, code) in [
        (
            403,
            r#"{"code":50001,"message":"missing access"}"#,
            "forbidden",
        ),
        (
            404,
            r#"{"code":10003,"message":"unknown channel"}"#,
            "not_found",
        ),
    ] {
        let mock = spawn_mock(responses(&[(status, body)])).await;
        let (api, store) = api_for(&mock.base);
        seed_page(&store, "200", &["10"]);
        let error = api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 50,
            })
            .await
            .unwrap_err();
        assert_eq!(error.data.unwrap()["error"]["code"], code);
    }
    let mock = spawn_mock(responses(&[UNAVAILABLE])).await;
    let (api, _store) = api_for(&mock.base);
    let error = api
        .recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 50,
        })
        .await
        .unwrap_err();
    assert_eq!(error.data.unwrap()["error"]["code"], "discord_error");
}

#[tokio::test]
async fn excluded_channel_cache_is_not_served_on_transient_failure() {
    let mock = spawn_mock(responses(&[UNAVAILABLE])).await;
    let (api, store) = api_for(&mock.base);
    *api.me_id.lock().unwrap() = Some("7".into());
    seed_page(&store, "200", &["10"]);
    store
        .persist_account_exclusions("7", &[], &["200".into()], "2026-01-01T00:00:00Z")
        .unwrap();
    let error = api
        .recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 50,
        })
        .await
        .unwrap_err();
    assert_eq!(error.data.unwrap()["error"]["code"], "ACQUISITION_WITHHELD");
    assert!(mock.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn reply_target_in_cache_is_resolved_without_another_request() {
    let page = json!([wire("10", "200", Some("9"))]).to_string();
    let mock = spawn_mock(responses(&[(200, &page)])).await;
    let (api, store) = api_for(&mock.base);
    store.insert_message(&message("9", "200")).unwrap();
    let result = api
        .recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 50,
        })
        .await
        .unwrap();
    let reply = &result["messages"][0]["reply_to"];
    assert_eq!(reply["status"], "resolved");
    assert_eq!(reply["referenced"]["content"], "body 9");
    assert_eq!(result["source"], "discord");
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn reply_lookups_stop_at_the_call_budget() {
    let page: Vec<Value> = (0..7)
        .map(|n| wire(&(20 + n).to_string(), "200", Some(&(10 + n).to_string())))
        .collect();
    let page = json!(page).to_string();
    let not_found = (404, r#"{"code":10008,"message":"unknown message"}"#);
    let mut items = vec![(200, page.as_str())];
    items.extend([not_found; 7]);
    let mock = spawn_mock(responses(&items)).await;
    let (api, _store) = api_for(&mock.base);
    let result = api
        .recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 50,
        })
        .await
        .unwrap();
    let statuses: Vec<_> = result["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["reply_to"]["status"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        statuses
            .iter()
            .filter(|s| *s == "resolution_budget_exhausted")
            .count(),
        2
    );
    assert_eq!(mock.requests.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn get_message_falls_back_only_to_a_same_channel_cached_message() {
    let mock = spawn_mock(responses(&[UNAVAILABLE, UNAVAILABLE])).await;
    let (api, store) = api_for(&mock.base);
    store
        .insert_message_at(&message("10", "200"), "2026-10-05T02:00:00Z")
        .unwrap();
    let result = api
        .get_message(MessageParams {
            channel_id: "200".into(),
            message_id: "10".into(),
        })
        .await
        .unwrap();
    assert_eq!(result["message"]["content"], "body 10");
    assert_eq!(result["source"], "cache");
    assert_eq!(result["stale"], true);
    assert_eq!(result["cached_at"], "2026-10-05T02:00:00Z");

    let error = api
        .get_message(MessageParams {
            channel_id: "201".into(),
            message_id: "10".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.data.unwrap()["error"]["code"], "discord_error");
}

#[tokio::test]
async fn message_context_falls_back_to_cached_conversation() {
    let mock = spawn_mock(responses(&[UNAVAILABLE])).await;
    let (api, store) = api_for(&mock.base);
    seed_page(&store, "200", &["8", "9", "10", "11", "12"]);
    let result = api
        .message_context(ContextParams {
            channel_id: "200".into(),
            message_id: "10".into(),
            before: 2,
            after: 1,
        })
        .await
        .unwrap();
    assert_eq!(result["source"], "cache");
    assert_eq!(result["message"]["id"], "10");
    assert_eq!(ids(&result["before"]), ["8", "9"]);
    assert_eq!(ids(&result["after"]), ["11"]);
}

#[tokio::test]
async fn message_context_falls_back_to_the_parts_fetched_before_a_failure() {
    let target = json!([wire("10", "200", None)]).to_string();
    let before = json!([wire("9", "200", None)]).to_string();
    let mock = spawn_mock(responses(&[(200, &target), (200, &before), UNAVAILABLE])).await;
    let (api, _store) = api_for(&mock.base);
    let result = api
        .message_context(ContextParams {
            channel_id: "200".into(),
            message_id: "10".into(),
            before: 1,
            after: 1,
        })
        .await
        .unwrap();
    assert_eq!(result["source"], "cache");
    assert_eq!(result["message"]["id"], "10");
    assert_eq!(ids(&result["before"]), ["9"]);
}

#[tokio::test]
async fn list_dms_falls_back_to_the_last_observed_list() {
    let dms = r#"[{"id":"300","type":1,"last_message_id":"90","recipients":[{"id":"8","username":"bob"}]},{"id":"400","type":0}]"#;
    let mock = spawn_mock(responses(&[(200, dms), UNAVAILABLE])).await;
    let (api, store) = api_for(&mock.base);
    *api.me_id.lock().unwrap() = Some("7".into());
    let live = api.list_dms().await.unwrap();
    assert_eq!(live["source"], "discord");
    assert_eq!(live["dms"].as_array().unwrap().len(), 1);
    assert!(matches!(
        store.channel_guild("300").unwrap(),
        discord_store::sqlite::ChannelGuild::NoGuild
    ));

    let cached = api.list_dms().await.unwrap();
    assert_eq!(cached["source"], "cache");
    assert_eq!(cached["complete"], false);
    assert_eq!(cached["fallback_reason"], "discord_error");
    assert_eq!(cached["cache_state"], "list_dms_snapshot");
    assert_eq!(cached["participants_known"], true);
    assert_eq!(cached["dms"][0]["participants"][0]["name"], "bob");
    assert!(cached["cached_at"].is_string());
}

#[tokio::test]
async fn list_dms_distinguishes_never_observed_from_observed_empty() {
    let mock = spawn_mock(responses(&[UNAVAILABLE, (200, "[]"), UNAVAILABLE])).await;
    let (api, _store) = api_for(&mock.base);
    *api.me_id.lock().unwrap() = Some("7".into());
    let never = api.list_dms().await.unwrap();
    assert_eq!(never["cache_state"], "never_observed");
    assert_eq!(never["dms"], json!([]));

    api.list_dms().await.unwrap();
    let empty = api.list_dms().await.unwrap();
    assert_eq!(empty["cache_state"], "list_dms_snapshot");
    assert_eq!(empty["dms"], json!([]));
}
