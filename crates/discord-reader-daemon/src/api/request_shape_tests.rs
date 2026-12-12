//! Live reads and Discord searches in the web client's request shapes,
//! against a mocked Discord.

use std::collections::VecDeque;
use std::sync::Arc;

use discord_api::types::{Channel, Message};
use discord_api::{DiscordClient, Token, TokenKind};
use discord_store::sqlite::ChannelGuild;
use serde_json::{json, Value};

use super::tests::{api_for, spawn_mock, MockServer};
use crate::rpc::{
    AfterParams, BeforeParams, ChannelParams, ContextParams, ReaderApi, RpcError, SearchParams,
    StatusParams, ThreadParams, ThreadsParams,
};
use crate::{DaemonApi, GatewayObservation};

fn wire(id: u64, channel: &str) -> Value {
    json!({
        "id": id.to_string(), "channel_id": channel,
        "author": {"id": "7", "username": "alice"},
        "content": format!("body {id}"), "timestamp": "2026-10-05T00:00:00.000000+00:00",
    })
}

fn page(ids: impl IntoIterator<Item = u64>, channel: &str) -> (u16, String) {
    let messages: Vec<Value> = ids.into_iter().map(|id| wire(id, channel)).collect();
    (200, json!(messages).to_string())
}

fn requests(mock: &MockServer) -> Vec<String> {
    mock.requests.lock().unwrap().clone()
}

fn guild_channel(store: &discord_store::Store, id: &str) {
    store
        .upsert_channel(&Channel {
            id: id.into(),
            guild_id: Some("42".into()),
            kind: 0,
            ..Default::default()
        })
        .unwrap();
}

fn search(params: Value) -> SearchParams {
    serde_json::from_value(params).unwrap()
}

const NO_HITS: &str = r#"{"total_results":0,"messages":[]}"#;

#[tokio::test]
async fn a_full_after_page_continues_for_a_caller_who_asked_for_more_than_fifty() {
    let mock = spawn_mock(VecDeque::from([page(901..=950, "200")])).await;
    let (api, _) = api_for(&mock.base);
    let result = api
        .messages_after(AfterParams {
            channel_id: "200".into(),
            after_message_id: "900".into(),
            limit: 100,
        })
        .await
        .unwrap();
    assert_eq!(result["messages"].as_array().unwrap().len(), 50);
    assert_eq!(result["has_more"], true);
    assert_eq!(result["next_after_message_id"], "950");
    assert_eq!(result["effective_limit"], 50);
    assert_eq!(
        requests(&mock),
        ["GET /channels/200/messages?after=900&limit=50 HTTP/1.1"]
    );
}

#[tokio::test]
async fn live_reads_send_and_report_pages_of_at_most_fifty() {
    let mock = spawn_mock(VecDeque::from([
        page([1000], "200"),
        page([800], "200"),
        (
            200,
            r#"{"id":"300","guild_id":"42","type":11,"parent_id":"200"}"#.into(),
        ),
        page([350], "300"),
        page([500], "200"),
        page([499], "200"),
        page([501], "200"),
    ]))
    .await;
    let (api, _) = api_for(&mock.base);
    let recent = api
        .recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 100,
        })
        .await
        .unwrap();
    assert_eq!(recent["effective_limit"], 50);
    let before = api
        .messages_before(BeforeParams {
            channel_id: "200".into(),
            before_message_id: "900".into(),
            limit: 100,
        })
        .await
        .unwrap();
    assert_eq!(before["effective_limit"], 50);
    let thread: ThreadParams =
        serde_json::from_value(json!({"thread_id":"300","limit":100})).unwrap();
    let thread = api.read_thread(thread).await.unwrap();
    assert_eq!(thread["effective_limit"], 50);
    // The tool caps each side at 50; the method clamps whatever it is given.
    api.message_context(ContextParams {
        channel_id: "200".into(),
        message_id: "500".into(),
        before: 100,
        after: 100,
    })
    .await
    .unwrap();
    assert_eq!(
        requests(&mock),
        [
            "GET /channels/200/messages?limit=50 HTTP/1.1",
            "GET /channels/200/messages?before=900&limit=50 HTTP/1.1",
            "GET /channels/300 HTTP/1.1",
            "GET /channels/300/messages?limit=50 HTTP/1.1",
            "GET /channels/200/messages?limit=1&around=500 HTTP/1.1",
            "GET /channels/200/messages?before=500&limit=50 HTTP/1.1",
            "GET /channels/200/messages?after=500&limit=50 HTTP/1.1",
        ]
    );
}

#[tokio::test]
async fn cached_fallbacks_return_at_most_fifty_messages() {
    let unavailable = (503, r#"{"message":"unavailable"}"#.to_string());
    let mock = spawn_mock(VecDeque::from([unavailable.clone(), unavailable])).await;
    let (api, store) = api_for(&mock.base);
    let messages: Vec<Message> = (101..=160)
        .map(|id| serde_json::from_value(wire(id, "200")).unwrap())
        .collect();
    store
        .save_body_page("200", &messages, None, "2026-10-05T01:00:00Z", false)
        .unwrap();
    let recent = api
        .recent_messages(ChannelParams {
            channel_id: "200".into(),
            limit: 100,
        })
        .await
        .unwrap();
    let before = api
        .messages_before(BeforeParams {
            channel_id: "200".into(),
            before_message_id: "161".into(),
            limit: 100,
        })
        .await
        .unwrap();
    for result in [recent, before] {
        assert_eq!(result["source"], "cache");
        assert_eq!(result["messages"].as_array().unwrap().len(), 50);
        assert_eq!(result["effective_limit"], 50);
    }
}

#[tokio::test]
async fn a_live_page_enrolls_the_threads_its_messages_start() {
    let mut starter = wire(1000, "200");
    starter["thread"] =
        json!({"id":"1000","type":11,"guild_id":"42","parent_id":"200","name":"design"});
    let mock = spawn_mock(VecDeque::from([(200, json!([starter]).to_string())])).await;
    let (api, store) = api_for(&mock.base);
    guild_channel(&store, "200");
    let parent = Channel {
        id: "200".into(),
        guild_id: Some("42".into()),
        kind: 0,
        ..Default::default()
    };
    store
        .begin_account_inventory("7", "g", "2026-01-01")
        .unwrap();
    store
        .observe_account_targets("7", "g", &[parent], "2026-01-01")
        .unwrap();
    api.recent_messages(ChannelParams {
        channel_id: "200".into(),
        limit: 50,
    })
    .await
    .unwrap();
    assert_eq!(
        store.channel_guild("1000").unwrap(),
        ChannelGuild::Guild("42".into())
    );
    let thread = store
        .account_targets("7")
        .unwrap()
        .into_iter()
        .find(|target| target.channel_id == "1000")
        .expect("the started thread is an account target");
    assert_eq!(thread.parent_id.as_deref(), Some("200"));
    assert_eq!(thread.kind, 11);
}

#[tokio::test]
async fn search_refuses_operator_syntax_before_any_request() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, _) = api_for(&mock.base);
    for query in [
        "from:alice deploy",
        "deploy From:bob",
        "mentions:bob",
        "has:link",
        "before:2026-01-01",
        "after:2026-01-01",
        "during:2026-01-01",
        "in:general",
        "pinned:true",
    ] {
        let error = api
            .search_server_side(search(json!({"query":query,"channel_id":"200"})))
            .await
            .unwrap_err();
        assert_eq!(error.code, -32602, "{query}");
        assert!(error.message.contains("free text"), "{}", error.message);
    }
    // The channel is unknown, so even its guild lookup must not be sent.
    assert!(requests(&mock).is_empty());
}

#[test]
fn words_with_a_colon_are_free_text() {
    for query in [
        "login: deploy",
        "ratio 1:2",
        "a&channel_id=1",
        "https://x.example",
    ] {
        assert_eq!(super::free_text_search(query).unwrap(), query);
    }
}

#[tokio::test]
async fn search_text_is_encoded_and_adds_no_parameter() {
    let mock = spawn_mock(VecDeque::from([(200, NO_HITS.to_string())])).await;
    let (api, store) = api_for(&mock.base);
    guild_channel(&store, "200");
    api.search_server_side(search(json!({"query":"a&channel_id=1","channel_id":"200"})))
        .await
        .unwrap();
    let requests = requests(&mock);
    assert_eq!(
        requests,
        ["GET /guilds/42/messages/search?content=a%26channel_id%3D1&channel_id=200&sort_by=timestamp&sort_order=desc&offset=0 HTTP/1.1"]
    );
    assert_eq!(requests[0].matches("channel_id=").count(), 1);
}

fn search_error(error: RpcError) -> Value {
    error.data.expect("structured error")["error"].clone()
}

#[tokio::test]
async fn search_while_discord_indexes_is_a_retryable_error_not_zero_results() {
    let mock = spawn_mock(VecDeque::from([
        (
            202,
            r#"{"message":"Index not yet available. Try again later","code":110000,"documents_indexed":0,"retry_after":2}"#.into(),
        ),
        (200, r#"{"messages":[]}"#.into()),
    ]))
    .await;
    let (api, store) = api_for(&mock.base);
    guild_channel(&store, "200");
    let query = || search(json!({"query":"fixture","channel_id":"200"}));
    let indexing = search_error(api.search_server_side(query()).await.unwrap_err());
    assert_eq!(indexing["error_source"], "discord");
    assert_eq!(indexing["code"], "index_not_ready");
    assert_eq!(indexing["retryable"], true);
    assert_eq!(indexing["discord_code"], 110000);
    assert_eq!(indexing["retry_after_ms"], 2000);
    let no_total = search_error(api.search_server_side(query()).await.unwrap_err());
    assert_eq!(no_total["code"], "index_not_ready");
    assert_eq!(no_total["discord_code"], Value::Null);
    // Each call sent one search: the daemon leaves retrying to the caller.
    assert_eq!(requests(&mock).len(), 2);
}

#[tokio::test]
async fn search_offsets_off_the_25_result_grid_are_refused_before_any_request() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, store) = api_for(&mock.base);
    guild_channel(&store, "200");
    for params in [
        json!({"query":"x","channel_id":"200","offset":30}),
        json!({"query":"x","channel_id":"200","next_cursor":"30"}),
    ] {
        let error = api.search_server_side(search(params)).await.unwrap_err();
        assert_eq!(error.code, -32602);
    }
    assert!(requests(&mock).is_empty());
}

#[tokio::test]
async fn group_dm_search_keeps_the_channel_route() {
    let mock = spawn_mock(VecDeque::from([(200, NO_HITS.to_string())])).await;
    let (api, store) = api_for(&mock.base);
    store
        .upsert_channel(&Channel {
            id: "200".into(),
            kind: 3,
            ..Default::default()
        })
        .unwrap();
    api.search_server_side(search(json!({"query":"fixture","channel_id":"200"})))
        .await
        .unwrap();
    assert_eq!(
        requests(&mock),
        ["GET /channels/200/messages/search?content=fixture&sort_by=timestamp&sort_order=desc&offset=0 HTTP/1.1"]
    );
}

#[tokio::test]
async fn a_guildless_channel_that_is_not_a_dm_is_not_searched() {
    let mock = spawn_mock(VecDeque::from([(200, r#"{"id":"200","type":0}"#.into())])).await;
    let (api, _) = api_for(&mock.base);
    let error = api
        .search_server_side(search(json!({"query":"fixture","channel_id":"200"})))
        .await
        .unwrap_err();
    assert_eq!(error.code, -32603);
    assert_eq!(requests(&mock), ["GET /channels/200 HTTP/1.1"]);
}

fn api_observing(base: &str, gateway: GatewayObservation) -> DaemonApi {
    let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
    let client = DiscordClient::with_options(
        Token::new("FAKE-request-shape-token").unwrap(),
        TokenKind::User,
        base.to_string(),
        2,
    )
    .unwrap();
    let api = DaemonApi::new(
        Arc::new(client),
        Arc::clone(&store),
        gateway,
        super::tests::test_ledger(&store),
    );
    *api.me_id.lock().unwrap() = Some("7".into());
    api
}

fn names_unobserved_active_threads(reasons: &Value) -> bool {
    reasons
        .as_array()
        .expect("coverage reasons")
        .iter()
        .any(|reason| reason == "active_threads_unobserved")
}

#[tokio::test]
async fn unobserved_active_threads_are_named_in_thread_and_account_coverage() {
    for (mode, unobserved) in [
        (crate::GatewayMode::OnDemand, false),
        (crate::GatewayMode::Disabled, true),
    ] {
        let mock = spawn_mock(VecDeque::from([
            (200, r#"{"id":"200","guild_id":"42","type":0}"#.into()),
            (200, r#"{"threads":[],"has_more":false}"#.into()),
        ]))
        .await;
        let api = api_observing(&mock.base, GatewayObservation::new(mode));
        let threads = api
            .list_threads(ThreadsParams {
                channel_id: Some("200".into()),
                limit: 25,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            names_unobserved_active_threads(&threads["coverage"]["reasons"]),
            unobserved,
            "{mode:?}"
        );
        for include_details in [false, true] {
            let coverage = api
                .get_account_coverage_page(StatusParams {
                    include_details,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(
                names_unobserved_active_threads(&coverage["coverage"]["reasons"]),
                unobserved,
                "{mode:?} details {include_details}"
            );
        }
    }
}
