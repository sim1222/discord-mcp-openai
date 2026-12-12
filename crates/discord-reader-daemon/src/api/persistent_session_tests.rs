//! The daemon API in `persistent` mode, over a scripted session.
//!
//! The session is a [`FakeSession`]; the REST mock records every request, so
//! each test states exactly which Discord requests an answer costs.

use std::sync::Arc;
use std::time::Duration;

use discord_api::account_events::{AccountEvent, GuildAvailable, GuildFacts, MessageActivity};
use discord_api::gateway_session::SessionState;
use discord_api::{DiscordClient, Token, TokenKind};
use serde_json::{json, Value};

use super::tests::{spawn_routed_mock, MockServer, Route};
use crate::live_account::tests::{channel, live_account, now, user, FakeSession, ME};
use crate::live_account::{AccountSession, LiveAccount};
use crate::rpc::{
    AccountSyncParams, MemberParams, ReadStateParams, ReaderApi, StatusParams, SyncProgressParams,
};
use crate::{DaemonApi, GatewayMode, GatewayObservation, WriterHandle};

/// Answers every listing empty and every message page empty.
fn quiet_discord() -> Route {
    Arc::new(|line: String| {
        Box::pin(async move {
            let body = if line.contains("/users/@me ") {
                r#"{"id":"7","username":"rest"}"#
            } else if line.contains("/users/@me/guilds") {
                r#"[{"id":"42","name":"guild"}]"#
            } else {
                "[]"
            };
            (200, body.to_string())
        })
    })
}

struct Harness {
    api: DaemonApi,
    store: Arc<discord_store::Store>,
    mock: MockServer,
    _writer: Option<WriterHandle>,
}

impl Harness {
    fn requests(&self) -> Vec<String> {
        self.mock.requests.lock().unwrap().clone()
    }
}

async fn harness(live: LiveAccount, write: bool) -> Harness {
    let mock = spawn_routed_mock(quiet_discord()).await;
    let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
    let client = DiscordClient::with_options(
        Token::new("FAKE-persistent-session-token").unwrap(),
        TokenKind::User,
        mock.base.clone(),
        2,
    )
    .unwrap();
    let live = Arc::new(live);
    let writer = write.then(|| WriterHandle::start(&live, Arc::clone(&store)));
    let api = DaemonApi::new(
        Arc::new(client),
        Arc::clone(&store),
        GatewayObservation::new(GatewayMode::Persistent),
        super::tests::test_ledger(&store),
    )
    .with_live_account(live);
    if write {
        // The session record is written after the whole READY flush.
        wait_until(|| store.gateway_session_record(ME).unwrap().is_some()).await;
    }
    Harness {
        api,
        store,
        mock,
        _writer: writer,
    }
}

async fn wait_until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition within 5 s");
}

/// A live account whose status says `live` at the real clock.
fn live_now(session: &Arc<FakeSession>) -> LiveAccount {
    session.set_state(SessionState::Ready, Some(chrono::Utc::now()));
    live_account(session)
}

fn message(channel: &str, guild: Option<&str>, id: &str, mentions: &[&str]) -> AccountEvent {
    AccountEvent::MessageCreated(MessageActivity {
        channel_id: channel.into(),
        guild_id: guild.map(Into::into),
        message_id: id.into(),
        author_id: Some("8".into()),
        mentioned_user_ids: mentions.iter().map(|id| id.to_string()).collect(),
        mention_everyone: false,
        mentioned_role_ids: Vec::new(),
    })
}

async fn finished_sync(api: &DaemonApi) -> Value {
    finished_sync_with(
        api,
        AccountSyncParams {
            refresh_inventory: true,
            ..Default::default()
        },
    )
    .await
}

async fn finished_sync_with(api: &DaemonApi, params: AccountSyncParams) -> Value {
    let started = api
        .start_account_sync(AccountSyncParams {
            max_duration_seconds: Some(60),
            ..params
        })
        .await
        .unwrap();
    let id = started["job_id"].as_str().unwrap().to_owned();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let progress = api
                .get_sync_progress(SyncProgressParams { job_id: id.clone() })
                .await
                .unwrap();
            if matches!(
                progress["progress"]["status"].as_str(),
                Some("finished" | "partial" | "failed")
            ) {
                break progress["progress"].clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn read_state_comes_from_the_session_without_any_discord_request() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    session.apply(&message("300", None, "960", &[]));
    for refresh in [false, true] {
        let answer = h
            .api
            .get_read_state(ReadStateParams {
                channel_id: Some("300".into()),
                refresh,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(answer["source"], "discord_gateway_session");
        assert!(answer.get("refresh_skipped").is_none(), "{answer}");
        let row = &answer["read_state"][0];
        assert_eq!(row["source"], "discord_gateway_session");
        assert_eq!(row["discord_mention_count"], Value::Null);
        assert_eq!(row["reason"], "mention_count_changed_since_observation");
        assert_eq!(row["last_read_message_id"], "950");
        assert_eq!(
            row["mentions_observed_since_observation"],
            json!({"count":1,"basis":"message_create_events_since_observation","is_lower_bound":true})
        );
    }
    assert!(h.requests().is_empty(), "{:?}", h.requests());
}

#[tokio::test]
async fn read_state_is_marked_when_the_session_is_not_live() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    session.set_state(SessionState::Resuming, Some(chrono::Utc::now()));
    let answer = h
        .api
        .get_read_state(ReadStateParams {
            channel_id: Some("100".into()),
            refresh: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        answer["refresh_skipped"],
        json!({"reason":"gateway_session_not_live","session_state":"resuming"})
    );
    assert_eq!(answer["read_state"][0]["discord_mention_count"], 0);
    assert!(h.requests().is_empty());
}

#[tokio::test]
async fn before_the_first_ready_a_refresh_answers_from_the_retained_observation() {
    let session = FakeSession::connecting();
    let h = harness(live_account(&session), false).await;
    *h.api.me_id.lock().unwrap() = Some(ME.into());
    h.store
        .save_account_observation(&crate::live_account::tests::ready().observation)
        .unwrap();
    let answer = h
        .api
        .get_read_state(ReadStateParams {
            channel_id: Some("100".into()),
            refresh: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        answer["refresh_skipped"],
        json!({"reason":"gateway_session_not_live","session_state":"connecting"})
    );
    assert_eq!(answer["source"], "discord_gateway_ready");
    assert_eq!(
        answer["read_state"][0]["last_observed"]["last_read_message_id"], "90",
        "{answer}"
    );
    assert!(h.requests().is_empty(), "{:?}", h.requests());
}

#[tokio::test]
async fn a_new_dm_is_listed_without_rest() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    let mut dm = channel("301", None, 1, Some("970"));
    dm.recipients = vec![user("9", None)];
    session.apply(&AccountEvent::ChannelsUpserted(vec![dm]));
    let answer = h.api.list_dms().await.unwrap();
    assert_eq!(answer["source"], "gateway_session");
    assert_eq!(answer["session_backed"], true);
    assert_eq!(answer["dms"][0]["channel_id"], "301");
    assert_eq!(
        answer["dms"][0]["participants"],
        json!([{"id":"9","name":null}]),
        "an unknown name is null, never invented"
    );
    assert_eq!(answer["dms"][1]["participants"][0]["name"], "friend");
    assert!(h.requests().is_empty());
}

#[tokio::test]
async fn a_restart_within_the_interval_lists_dms_from_the_retained_snapshot() {
    let session = FakeSession::live();
    let first = harness(live_now(&session), true).await;
    let store = Arc::clone(&first.store);
    let stopped = FakeSession::connecting();
    stopped.set_state(SessionState::Capped, None);
    let restarted = LiveAccount::new(
        Arc::clone(&stopped) as Arc<dyn AccountSession>,
        Duration::from_secs(24 * 60 * 60),
        Some((ME.to_owned(), chrono::Utc::now())),
    );
    let mock = spawn_routed_mock(quiet_discord()).await;
    let client = DiscordClient::with_options(
        Token::new("FAKE-persistent-session-token").unwrap(),
        TokenKind::User,
        mock.base.clone(),
        2,
    )
    .unwrap();
    let api = DaemonApi::new(
        Arc::new(client),
        Arc::clone(&store),
        GatewayObservation::new(GatewayMode::Persistent),
        super::tests::test_ledger(&store),
    )
    .with_live_account(Arc::new(restarted));
    let answer = api.list_dms().await.unwrap();
    assert_eq!(answer["source"], "cache", "{answer}");
    assert_eq!(answer["dms"][0]["channel_id"], "300");
    let requests = mock.requests.lock().unwrap().clone();
    assert!(
        requests
            .iter()
            .all(|line| !line.contains("/users/@me/channels")),
        "{requests:?}"
    );
}

#[tokio::test]
async fn own_member_and_identity_come_from_the_session() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    let me = h.api.get_me().await.unwrap();
    assert_eq!(me["me"]["id"], ME);
    assert_eq!(me["me"]["username"], "me");
    let member = h
        .api
        .get_member(MemberParams {
            guild_id: "42".into(),
            user_id: None,
        })
        .await
        .unwrap();
    assert_eq!(member["source"], "gateway_session");
    assert_eq!(member["member"]["nick"], "nick");
    assert_eq!(member["member"]["roles"], json!([{"id":"5","name":"mods"}]));
    assert!(h.requests().is_empty(), "{:?}", h.requests());
}

#[tokio::test]
async fn coverage_names_the_narrower_thread_reason_while_live() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    let reasons = |answer: &Value| answer["coverage"]["reasons"].clone();
    let live = h
        .api
        .get_account_coverage_page(StatusParams::default())
        .await
        .unwrap();
    assert!(reasons(&live)
        .as_array()
        .unwrap()
        .contains(&json!("active_threads_without_guild_subscription")));
    assert_eq!(live["coverage"]["inventory_stale"], false);
    session.set_state(SessionState::BackingOff, Some(chrono::Utc::now()));
    let not_live = h
        .api
        .get_account_coverage_page(StatusParams::default())
        .await
        .unwrap();
    assert!(reasons(&not_live)
        .as_array()
        .unwrap()
        .contains(&json!("active_threads_unobserved")));
}

#[tokio::test]
async fn a_live_session_keeps_an_old_inventory_from_going_stale() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    h.store
        .execute_batch_for_test("UPDATE account_inventory SET refreshed_at='2026-01-01T00:00:00Z'")
        .unwrap();
    let stale = h
        .api
        .get_account_coverage_page(StatusParams::default())
        .await
        .unwrap();
    assert_eq!(stale["coverage"]["inventory_stale"], true);
    let recorded_state = || h.store.gateway_session_record(ME).unwrap().unwrap()["state"].clone();
    session.set_state(SessionState::Resuming, Some(chrono::Utc::now()));
    session.apply(&message("100", Some("42"), "96", &[]));
    wait_until(|| recorded_state() == "resuming").await;
    session.set_state(SessionState::Ready, Some(chrono::Utc::now()));
    session.apply(&message("100", Some("42"), "97", &[]));
    wait_until(|| {
        h.store
            .account_inventory(ME)
            .unwrap()
            .and_then(|inventory| inventory.refreshed_at)
            .is_some_and(|at| at.as_str() > "2026-02")
    })
    .await;
    let fresh = h
        .api
        .get_account_coverage_page(StatusParams::default())
        .await
        .unwrap();
    assert_eq!(fresh["coverage"]["inventory_stale"], false);
}

#[tokio::test]
async fn a_scheduled_round_skips_inventory_and_targets_known_gone() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    let generation = h.store.account_inventory(ME).unwrap().unwrap().generation;
    h.store
        .observe_account_targets(
            ME,
            &generation,
            &[
                channel("199", Some("42"), 0, Some("10")),
                channel("500", Some("44"), 0, Some("10")),
                channel("400", Some("43"), 0, Some("10")),
            ],
            "2026-12-12T00:00:00Z",
        )
        .unwrap();
    let report = finished_sync(&h.api).await;
    assert_eq!(
        report["inventory_refresh_skipped"]["reason"], "gateway_session_inventory",
        "{report}"
    );
    assert_eq!(
        report["skipped_known_gone"],
        json!({"left_guild":1,"deleted_channel":1,"deleted_thread":0})
    );
    let requests = h.requests();
    assert!(
        requests.iter().all(
            |line| !line.contains("/users/@me/guilds") && !line.contains("/users/@me/channels")
        ),
        "no inventory listing: {requests:?}"
    );
    assert!(requests
        .iter()
        .all(|line| !line.contains("/channels/199/") && !line.contains("/channels/500/")));
    assert!(
        requests.iter().any(|line| line.contains("/channels/400/")),
        "an unavailable guild's channel stays due: {requests:?}"
    );
}

/// `get_sync_progress` never shows a terminal status without the job's own
/// fields: the record carrying it is written once, complete.
#[tokio::test]
async fn a_terminal_status_is_saved_only_in_the_complete_record() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    h.store
        .execute_batch_for_test(
            "CREATE TRIGGER complete_terminal_record BEFORE UPDATE ON account_sync_jobs
             WHEN NEW.status IN ('finished','partial','paused','cancelled')
              AND (json_type(NEW.progress_json,'$.inventory_refresh_skipped') IS NULL
                OR json_type(NEW.progress_json,'$.skipped_known_gone') IS NULL
                OR json_type(NEW.progress_json,'$.inventory_refresh_in_progress') IS NULL
                OR json_type(NEW.progress_json,'$.budgets') IS NULL
                OR json_type(NEW.progress_json,'$.coverage') IS NULL)
             BEGIN SELECT RAISE(ABORT,'incomplete terminal record'); END;",
        )
        .unwrap();
    let logs = crate::account_sync::tests::LogCapture::start();
    let report = finished_sync(&h.api).await;
    assert_eq!(report["status"], "finished", "{report}");
    assert_eq!(
        report["inventory_refresh_skipped"]["reason"],
        "gateway_session_inventory"
    );
    let skipped = logs.line("account inventory refresh skipped");
    assert!(
        skipped.contains("reason=\"gateway_session_inventory\""),
        "{skipped}"
    );
}

/// A cache failure after the round, such as an unreadable coverage, settles
/// the job like any other failure: never left running, never terminal
/// without its fields.
#[tokio::test]
async fn a_round_whose_record_cannot_be_written_ends_failed_not_running() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    h.store
        .execute_batch_for_test(
            "CREATE TRIGGER no_finished_record BEFORE UPDATE ON account_sync_jobs
             WHEN NEW.status='finished'
             BEGIN SELECT RAISE(ABORT,'no finished record'); END;",
        )
        .unwrap();
    let report = finished_sync(&h.api).await;
    assert_eq!(report["status"], "failed", "{report}");
    assert_eq!(report["error"]["error_source"], "cache");
}

#[tokio::test]
async fn nothing_is_skipped_when_the_session_is_not_live() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    let generation = h.store.account_inventory(ME).unwrap().unwrap().generation;
    h.store
        .observe_account_targets(
            ME,
            &generation,
            &[channel("199", Some("42"), 0, Some("10"))],
            "2026-12-12T00:00:00Z",
        )
        .unwrap();
    session.set_state(SessionState::BackingOff, Some(chrono::Utc::now()));
    let report = finished_sync(&h.api).await;
    assert_eq!(
        report["skipped_known_gone"],
        json!({"left_guild":0,"deleted_channel":0,"deleted_thread":0})
    );
    assert_eq!(
        report["inventory_refresh_skipped"]["reason"], "gateway_session_inventory",
        "still session-backed within the interval"
    );
}

#[tokio::test]
async fn an_old_record_falls_back_to_rest_inventory() {
    let session = FakeSession::connecting();
    session.set_state(SessionState::Capped, None);
    let old = LiveAccount::new(
        Arc::clone(&session) as Arc<dyn AccountSession>,
        Duration::from_secs(24 * 60 * 60),
        Some((
            ME.to_owned(),
            chrono::Utc::now() - chrono::Duration::hours(25),
        )),
    );
    let h = harness(old, false).await;
    *h.api.me_id.lock().unwrap() = Some(ME.into());
    let report = finished_sync(&h.api).await;
    assert!(report["inventory_refresh_skipped"].is_null(), "{report}");
    assert!(h
        .requests()
        .iter()
        .any(|line| line.contains("/users/@me/guilds")));
}

#[tokio::test]
async fn an_account_without_an_inventory_discovers_over_rest() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    let report = finished_sync(&h.api).await;
    assert!(report["inventory_refresh_skipped"].is_null(), "{report}");
    assert!(h
        .requests()
        .iter()
        .any(|line| line.contains("/users/@me/guilds")));
}

#[tokio::test]
async fn an_event_stream_sends_no_discord_request() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    session.apply(&AccountEvent::GuildAvailable(Box::new(GuildAvailable {
        facts: GuildFacts {
            id: "45".into(),
            name: Some("new".into()),
            available: true,
            channels_complete: true,
            roles: Vec::new(),
            own_member: None,
        },
        channels: vec![channel("450", Some("45"), 0, Some("5"))],
        members: Vec::new(),
    })));
    session.apply(&message("999", Some("45"), "6", &[ME]));
    let mut thread = channel("120", Some("42"), 11, None);
    thread.parent_id = Some("100".into());
    session.apply(&AccountEvent::ChannelsUpserted(vec![thread]));
    let mut dm = channel("302", None, 1, None);
    dm.recipients = vec![user("10", Some("x"))];
    session.apply(&AccountEvent::ChannelsUpserted(vec![dm]));
    wait_until(|| h.store.cached_channel("302").unwrap().is_some()).await;
    wait_until(|| h.store.cached_channel("120").unwrap().is_some()).await;
    assert!(h.requests().is_empty(), "{:?}", h.requests());
}

#[tokio::test]
async fn required_action_is_reported_and_pauses_background_rounds() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    session.status.lock().unwrap().required_action_present = Some(true);
    let ping = h.api.ping().await.unwrap();
    assert_eq!(ping["gateway_session"]["required_action_present"], true);
    let error = h
        .api
        .start_account_sync(AccountSyncParams::default())
        .await
        .unwrap_err();
    assert_eq!(
        error.data.unwrap()["error"]["code"],
        "gateway_required_action"
    );
    *h.api.me_id.lock().unwrap() = Some(ME.into());
    let preview = h
        .api
        .start_account_sync(AccountSyncParams {
            dry_run: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(preview["dry_run"], true);
}

/// Only an operator lifts a required action on record: a READY that says
/// none does not resume rounds.
#[tokio::test]
async fn a_required_action_on_record_pauses_rounds_even_when_a_ready_says_none() {
    let session = FakeSession::connecting();
    session.status.lock().unwrap().required_action_present = None;
    let Harness {
        api, store, mock, ..
    } = harness(live_account(&session), false).await;
    store
        .record_gateway_hold(
            discord_store::sqlite::gateway_records::GatewayHold::RequiredAction,
            None,
            chrono::Utc::now(),
        )
        .unwrap();
    let api = api.with_session_ledger(Arc::new(crate::StoreSessionLedger::new(
        Arc::clone(&store),
        "fp".into(),
    )));
    *api.me_id.lock().unwrap() = Some(ME.into());
    let ping = api.ping().await.unwrap();
    assert_eq!(
        ping["gateway_session"]["holds"]["required_action_on_record"],
        true
    );
    assert_eq!(
        ping["gateway_session"]["background_paused_by_required_action"],
        true
    );
    let error = api
        .start_account_sync(AccountSyncParams::default())
        .await
        .unwrap_err();
    assert_eq!(
        error.data.unwrap()["error"]["code"],
        "gateway_required_action"
    );
    session.apply(&AccountEvent::Ready(Box::new(
        crate::live_account::tests::ready(),
    )));
    session.set_state(SessionState::Ready, Some(chrono::Utc::now()));
    session.status.lock().unwrap().required_action_present = Some(false);
    let ping = api.ping().await.unwrap();
    assert_eq!(
        ping["gateway_session"]["holds"]["required_action_on_record"],
        true
    );
    assert_eq!(
        ping["gateway_session"]["background_paused_by_required_action"],
        true
    );
    let error = api
        .start_account_sync(AccountSyncParams::default())
        .await
        .unwrap_err();
    assert_eq!(
        error.data.unwrap()["error"]["code"],
        "gateway_required_action",
        "a READY without an action does not resume rounds"
    );
    drop((store, mock));
}

#[tokio::test]
async fn explicit_channels_keep_their_tasks_while_session_backed() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), true).await;
    let report = finished_sync_with(
        &h.api,
        AccountSyncParams {
            channel_ids: Some(vec!["101".into()]),
            refresh_inventory: true,
            ..Default::default()
        },
    )
    .await;
    assert_ne!(
        report["inventory_refresh_skipped"]["reason"], "gateway_session_inventory",
        "{report}"
    );
    assert_eq!(report["selected_targets"], 1, "{report}");
    assert!(
        h.requests()
            .iter()
            .any(|line| line.contains("/channels/101/messages")),
        "{:?}",
        h.requests()
    );
}

#[tokio::test]
async fn own_member_falls_back_for_a_guild_without_one_in_the_session() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    h.store
        .save_member_observation(
            ME,
            "43",
            &["5".to_owned()],
            &discord_store::sqlite::now_iso(),
        )
        .unwrap();
    let cached = h
        .api
        .get_member(MemberParams {
            guild_id: "43".into(),
            user_id: None,
        })
        .await
        .unwrap();
    assert_eq!(cached["source"], "cache", "{cached}");
    assert!(h.requests().is_empty(), "{:?}", h.requests());
    let _ = h
        .api
        .get_member(MemberParams {
            guild_id: "44".into(),
            user_id: None,
        })
        .await;
    assert!(
        h.requests()
            .iter()
            .any(|line| line.contains("/guilds/44/member")),
        "{:?}",
        h.requests()
    );
}

#[tokio::test]
async fn capabilities_and_ping_describe_the_persistent_session() {
    let session = FakeSession::live();
    let h = harness(live_now(&session), false).await;
    let ping = h.api.ping().await.unwrap();
    assert_eq!(ping["gateway_session"]["mode"], "persistent");
    assert_eq!(ping["gateway_session"]["state"], "ready");
    assert_eq!(ping["gateway_session"]["live"], true);
    let value = h.api.get_capabilities().await.unwrap();
    assert_eq!(value["tool_contract_revision"], 13);
    assert_eq!(value["gateway_observation"], "persistent");
    assert_eq!(value["gateway_session"]["mode"], "persistent");
    assert_eq!(value["events"]["mode"], "persistent_session");
    assert_eq!(value["events"]["continuous_subscription"], false);
    assert_eq!(value["events"]["continuous_session"], true);
    assert_eq!(value["events"]["reason"], "guild_subscriptions_not_sent");
    assert_eq!(value["read_state"]["source"], "discord_gateway_session");
    assert_eq!(
        value["methods"]["get_read_state"]["source"],
        "discord_gateway_session"
    );
    assert_eq!(value["methods"]["list_dms"]["session_backed"], true);
    assert_eq!(value["client_afk"]["reason"], "identify_presence_only");
    assert_eq!(value["client_afk"]["presence_updates_sent"], false);
    assert_eq!(value["client_afk"]["identify_presence"]["status"], "idle");
    assert_eq!(value["client_afk"]["identify_presence"]["afk"], true);
    assert!(value["limitations"]
        .as_array()
        .unwrap()
        .iter()
        .any(|line| line
            .as_str()
            .unwrap()
            .contains("one Gateway session runs in the background")));
    assert!(h.requests().is_empty());
    let _ = now();
}
