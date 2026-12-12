//! What MCP calls beyond the bridge's request budget get: cached answers or a
//! retryable refusal, and never a request to Discord.

use std::sync::Arc;
use std::time::Duration;

use discord_api::types::Message;
use discord_api::{DiscordClient, RequestBudget, RequestBudgetConfig, Token, TokenKind};
use serde_json::{json, Value};

use super::tests::{spawn_routed_mock, test_ledger, MockServer};
use super::DaemonApi;
use crate::rpc::{ChannelParams, ReaderApi};

/// A budget whose burst is `burst` requests, after which the next token is a
/// minute away: longer than an interactive call may wait.
fn budget(burst: u32) -> RequestBudgetConfig {
    RequestBudgetConfig {
        burst,
        per_minute: 1,
        per_hour: 100,
        background_burst_reserve: 0,
        background_hour_reserve: 0,
    }
}

/// Answers every request with an empty page after `delay`.
async fn empty_pages_after(delay: Duration) -> MockServer {
    spawn_routed_mock(Arc::new(move |_| {
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            (200, "[]".to_string())
        })
    }))
    .await
}

fn budgeted_api(base: &str, config: RequestBudgetConfig) -> (DaemonApi, Arc<discord_store::Store>) {
    let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
    let client = DiscordClient::with_options(
        Token::new("SECRET-USER-TOKEN-DO-NOT-LEAK").unwrap(),
        TokenKind::User,
        base.to_string(),
        4,
    )
    .unwrap()
    .with_request_budget(RequestBudget::new(config));
    let api = DaemonApi::new(
        Arc::new(client),
        Arc::clone(&store),
        crate::GatewayObservation::new(crate::GatewayMode::OnDemand),
        test_ledger(&store),
    );
    (api, store)
}

/// Holds message `{channel}0` in `channel`.
fn seed(store: &discord_store::Store, channel: &str) {
    let message: Message = serde_json::from_value(json!({
        "id": format!("{channel}0"), "channel_id": channel, "author": {"id": "7", "username": "alice"},
        "content": "held", "timestamp": "2026-10-05T00:00:00.000000+00:00",
    }))
    .unwrap();
    store
        .save_body_page(channel, &[message], None, "2026-10-05T01:00:00Z", false)
        .unwrap();
}

fn recent(channel: &str) -> ChannelParams {
    ChannelParams {
        channel_id: channel.into(),
        limit: 10,
    }
}

#[tokio::test]
async fn concurrent_reads_beyond_the_budget_answer_from_the_cache_and_never_reach_discord() {
    let mock = empty_pages_after(Duration::ZERO).await;
    let (api, store) = budgeted_api(&mock.base, budget(3));
    let channels: Vec<String> = (201..209).map(|id| id.to_string()).collect();
    for channel in &channels {
        seed(&store, channel);
    }
    let results: Vec<Value> = futures::future::join_all(
        channels
            .iter()
            .map(|channel| api.recent_messages(recent(channel))),
    )
    .await
    .into_iter()
    .map(Result::unwrap)
    .collect();
    assert_eq!(mock.requests.lock().unwrap().len(), 3);
    let refused: Vec<&Value> = results
        .iter()
        .filter(|result| result["source"] == "cache")
        .collect();
    assert_eq!(refused.len(), 5);
    for result in refused {
        assert_eq!(result["stale"], true);
        assert_eq!(result["fallback_reason"], "bridge_rate_limited");
        assert!(result["retry_after_ms"].as_u64().unwrap() > 10_000);
        let held = format!("{}0", result["channel_id"].as_str().unwrap());
        assert_eq!(result["messages"][0]["id"], held.as_str(), "{result}");
    }
    assert_eq!(api.client.metrics().snapshot().budget_refusals, 5);
}

#[tokio::test]
async fn a_read_beyond_the_budget_with_nothing_cached_is_a_retryable_refusal() {
    let mock = empty_pages_after(Duration::ZERO).await;
    let (api, _store) = budgeted_api(&mock.base, budget(1));
    api.recent_messages(recent("201")).await.unwrap();
    let error = api.recent_messages(recent("202")).await.unwrap_err();
    let detail = &error.data.unwrap()["error"];
    assert_eq!(detail["code"], "bridge_rate_limited");
    assert_eq!(detail["error_source"], "rate_limit");
    assert_eq!(detail["retryable"], true);
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn identical_concurrent_reads_send_one_request() {
    let mock = empty_pages_after(Duration::from_millis(300)).await;
    let (api, _store) = budgeted_api(&mock.base, budget(10));
    let results =
        futures::future::join_all((0..6).map(|_| api.recent_messages(recent("201")))).await;
    for result in results {
        assert_eq!(result.unwrap()["source"], "discord");
    }
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
    assert_eq!(api.client.metrics().snapshot().coalesced, 5);
}

#[tokio::test]
async fn capabilities_report_the_budget_and_a_refused_identity() {
    let mock = empty_pages_after(Duration::ZERO).await;
    let (api, _store) = budgeted_api(&mock.base, budget(1));
    api.recent_messages(recent("201")).await.unwrap();
    let capabilities = api.get_capabilities().await.unwrap();
    assert_eq!(capabilities["authenticated_user_id"], Value::Null);
    assert_eq!(
        capabilities["identity_error"]["code"],
        "bridge_rate_limited"
    );
    let budget = &capabilities["traffic_policy"]["request_budget"];
    assert_eq!(budget["enabled"], true);
    assert_eq!(budget["burst"], 1);
    assert_eq!(budget["per_minute"], 1);
    assert_eq!(budget["per_hour"], 100);
    assert_eq!(budget["available_now"]["interactive"], 0);
    assert_eq!(
        budget["over_budget"],
        "cached_answer_marked_stale_or_retryable_bridge_rate_limited"
    );
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn capabilities_say_when_no_budget_shapes_requests() {
    let mock = spawn_routed_mock(Arc::new(|line: String| {
        Box::pin(async move {
            if line.contains("/users/@me ") {
                (200, r#"{"id":"9","username":"me"}"#.to_string())
            } else {
                (200, "[]".to_string())
            }
        })
    }))
    .await;
    let (api, _store) = super::tests::api_for(&mock.base);
    let capabilities = api.get_capabilities().await.unwrap();
    assert_eq!(capabilities["authenticated_user_id"], "9");
    assert_eq!(
        capabilities["traffic_policy"]["request_budget"],
        json!({"enabled": false})
    );
}
