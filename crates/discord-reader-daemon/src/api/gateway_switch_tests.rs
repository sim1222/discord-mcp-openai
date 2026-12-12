//! The operator's Gateway observation switch through the daemon API.
//!
//! These clients hold a bot token. `DiscordClient::observe_account` checks the
//! token kind before it connects, so a reached Gateway observation fails with
//! `unsupported` before any socket opens, and a leaked observation turns into a
//! failed assertion. If that check ever moved after the connect, the enabled
//! test below would try a real Gateway connection.

use std::collections::VecDeque;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use discord_api::{DiscordClient, Token, TokenKind};
use serde_json::{json, Value};

use super::tests::{api_for, spawn_mock};
use crate::rpc::{ReadStateParams, ReaderApi};
use crate::{DaemonApi, GatewayObservation, StoreSessionLedger};
use discord_store::sqlite::gateway_records::GatewayHold;

fn tripwire_api(base: &str, gateway: GatewayObservation) -> (DaemonApi, Arc<discord_store::Store>) {
    let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
    let client = DiscordClient::with_options(
        Token::new("FAKE-gateway-switch-token").unwrap(),
        TokenKind::Bot,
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
    (api, store)
}

fn retain_observation(store: &discord_store::Store, observed_at: DateTime<Utc>) {
    let at = observed_at.to_rfc3339();
    let observation = serde_json::from_value(json!({
        "account_user_id":"7","observed_at":at,"version":"42","partial":false,
        "inventory_complete":false,"channels":[],
        "read_states":[
            {"channel_id":"200","last_read_message_id":"100","discord_mention_count":3,"observed_at":at,"version":"42","availability":"available","reason":null},
            {"channel_id":"201","last_read_message_id":"110","discord_mention_count":0,"observed_at":at,"version":"42","availability":"available","reason":null}
        ]
    }))
    .unwrap();
    store.save_account_observation(&observation).unwrap();
}

fn read_state(refresh: bool, channel_id: Option<&str>) -> ReadStateParams {
    ReadStateParams {
        channel_id: channel_id.map(str::to_owned),
        refresh,
        ..Default::default()
    }
}

fn skipped() -> Value {
    json!({"reason":"gateway_observation_disabled"})
}

#[tokio::test]
async fn enabled_refresh_still_reaches_the_gateway_observer() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, store) = tripwire_api(
        &mock.base,
        GatewayObservation::new(crate::GatewayMode::OnDemand),
    );
    retain_observation(&store, Utc::now());
    let error = api
        .get_read_state(read_state(true, Some("200")))
        .await
        .unwrap_err();
    let detail = &error.data.as_ref().expect("structured error")["error"];
    assert_eq!(detail["error_source"], "gateway", "{detail}");
    assert_eq!(detail["code"], "unsupported", "{detail}");
    assert_eq!(detail["operation"], "get_read_state");
    assert!(mock.requests.lock().unwrap().is_empty());
}

/// With a hold on record an `on_demand` refresh opens no session: it
/// answers from the retained observation, the reason naming the hold.
#[tokio::test]
async fn on_demand_refresh_with_a_hold_on_record_opens_no_session() {
    let mock = spawn_mock(VecDeque::new()).await;
    for (hold, reason) in [
        (
            Some(GatewayHold::CredentialRejected),
            "credential_rejected_on_record",
        ),
        (
            Some(GatewayHold::RequiredAction),
            "required_action_on_record",
        ),
        (None, "gateway_holds_unreadable"),
    ] {
        let (api, store) = tripwire_api(
            &mock.base,
            GatewayObservation::new(crate::GatewayMode::OnDemand),
        );
        retain_observation(&store, Utc::now());
        let ledger = match hold {
            Some(hold) => {
                store
                    .record_gateway_hold(hold, Some("fp"), Utc::now())
                    .unwrap();
                StoreSessionLedger::new(Arc::clone(&store), "fp".into())
            }
            None => {
                let unreadable = discord_store::Store::open_in_memory().unwrap();
                unreadable
                    .execute_batch_for_test("DROP TABLE gateway_holds")
                    .unwrap();
                StoreSessionLedger::new(Arc::new(unreadable), "fp".into())
            }
        };
        let api = api.with_session_ledger(Arc::new(ledger));
        let cached = api
            .get_read_state(read_state(false, Some("200")))
            .await
            .unwrap();
        let refreshed = api
            .get_read_state(read_state(true, Some("200")))
            .await
            .expect("the observer, which would fail for a bot token, is never reached");
        assert_eq!(refreshed["refresh_skipped"], json!({"reason": reason}));
        assert_eq!(refreshed["read_state"], cached["read_state"], "{reason}");
    }
    assert!(mock.requests.lock().unwrap().is_empty());
}

/// F-1: the API has no ledger but the one it is built with, and `main`
/// builds that one over the store, which reads the holds on record. Built
/// that way, `refresh=true` in `on_demand` opens no session while a hold is
/// on record.
#[tokio::test]
async fn an_api_built_as_main_builds_it_keeps_the_short_session_off_a_hold() {
    let mock = spawn_mock(VecDeque::new()).await;
    for (hold, reason) in [
        (
            GatewayHold::CredentialRejected,
            "credential_rejected_on_record",
        ),
        (GatewayHold::RequiredAction, "required_action_on_record"),
    ] {
        let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
        store.record_gateway_hold(hold, None, Utc::now()).unwrap();
        retain_observation(&store, Utc::now());
        let token = Token::new("FAKE-gateway-switch-token").unwrap();
        let ledger = Arc::new(StoreSessionLedger::new(
            Arc::clone(&store),
            crate::token_fingerprint(&token),
        ));
        let client = DiscordClient::with_options(token, TokenKind::Bot, mock.base.clone(), 2)
            .unwrap()
            .with_hold_ledger(Arc::clone(&ledger) as _);
        let api = DaemonApi::new(
            Arc::new(client),
            Arc::clone(&store),
            GatewayObservation::new(crate::GatewayMode::OnDemand),
            ledger,
        );
        *api.me_id.lock().unwrap() = Some("7".into());
        let refreshed = api
            .get_read_state(read_state(true, Some("200")))
            .await
            .expect("the observer, which would fail for a bot token, is never reached");
        assert_eq!(refreshed["refresh_skipped"], json!({"reason": reason}));
    }
    assert!(mock.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn disabled_refresh_answers_from_the_retained_observation_with_the_marker() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, store) = tripwire_api(
        &mock.base,
        GatewayObservation::new(crate::GatewayMode::Disabled),
    );
    retain_observation(&store, Utc::now());
    for channel in [Some("200"), None] {
        let cached = api
            .get_read_state(read_state(false, channel))
            .await
            .unwrap();
        let refreshed = api
            .get_read_state(read_state(true, channel))
            .await
            .expect("a disabled refresh must not fail when an observation is retained");
        assert_eq!(refreshed["refresh_skipped"], skipped(), "{channel:?}");
        assert!(cached.get("refresh_skipped").is_none(), "{channel:?}");
        assert_eq!(refreshed["read_state"], cached["read_state"], "{channel:?}");
        assert_eq!(refreshed["counts"], cached["counts"], "{channel:?}");
        assert_eq!(
            refreshed["observation_values_complete"],
            cached["observation_values_complete"]
        );
    }
    let single = api
        .get_read_state(read_state(true, Some("200")))
        .await
        .unwrap();
    assert_eq!(single["read_state"][0]["discord_mention_count"], 3);
    assert_eq!(single["read_state"][0]["availability"], "available");
    assert!(mock.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn disabled_refresh_with_an_old_observation_answers_stale_unknown_values() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, store) = tripwire_api(
        &mock.base,
        GatewayObservation::new(crate::GatewayMode::Disabled),
    );
    retain_observation(&store, Utc::now() - Duration::hours(1));
    let cached = api
        .get_read_state(read_state(false, Some("200")))
        .await
        .unwrap();
    let refreshed = api
        .get_read_state(read_state(true, Some("200")))
        .await
        .expect("the steady state of a disabled switch must not fail");
    assert_eq!(refreshed["refresh_skipped"], skipped());
    assert_eq!(refreshed["freshness"], "stale");
    let row = &refreshed["read_state"][0];
    assert_eq!(row["availability"], "stale", "{row}");
    assert!(row["discord_mention_count"].is_null(), "{row}");
    assert_eq!(row["last_observed"]["discord_mention_count"], 3);
    assert!(refreshed["counts"]["discord_scope_mention_total"].is_null());
    assert_eq!(refreshed["counts"]["observed_rows"], 0);
    assert_eq!(refreshed["read_state"], cached["read_state"]);
    assert_eq!(refreshed["counts"], cached["counts"]);
    assert!(mock.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn disabled_refresh_marks_only_the_page_it_answered() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, store) = tripwire_api(
        &mock.base,
        GatewayObservation::new(crate::GatewayMode::Disabled),
    );
    retain_observation(&store, Utc::now());
    for id in ["200", "201"] {
        store
            .upsert_channel(&serde_json::from_value(json!({"id":id,"type":0})).unwrap())
            .unwrap();
    }
    let first = api
        .get_read_state(ReadStateParams {
            refresh: true,
            limit: Some(1),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(first["refresh_skipped"], skipped());
    let cursor = first["next_cursor"]
        .as_str()
        .expect("a second page")
        .to_owned();
    let next = api
        .get_read_state(ReadStateParams {
            refresh: false,
            limit: Some(1),
            cursor: Some(cursor),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(next["snapshot_id"], first["snapshot_id"]);
    assert!(next.get("refresh_skipped").is_none(), "{next}");
}

#[tokio::test]
async fn disabled_refresh_without_a_retained_observation_matches_refresh_false() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, _store) = tripwire_api(
        &mock.base,
        GatewayObservation::new(crate::GatewayMode::Disabled),
    );
    let cached = api
        .get_read_state(read_state(false, Some("200")))
        .await
        .unwrap();
    let refreshed = api
        .get_read_state(read_state(true, Some("200")))
        .await
        .unwrap();
    assert_eq!(refreshed["refresh_skipped"], skipped());
    assert_eq!(refreshed["read_state"], cached["read_state"]);
    assert_eq!(refreshed["read_state"][0]["availability"], "unobserved");
    assert!(refreshed["read_state"][0]["discord_mention_count"].is_null());
    assert_eq!(refreshed["complete"], false);
    assert!(mock.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn disabled_refresh_keeps_argument_validation() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, _store) = tripwire_api(
        &mock.base,
        GatewayObservation::new(crate::GatewayMode::Disabled),
    );
    let error = api
        .get_read_state(ReadStateParams {
            refresh: true,
            cursor: Some("read-snapshot-v1:00000000000000000000000000000000:1".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(error.message.contains("refresh=false"), "{}", error.message);
}

#[tokio::test]
async fn capabilities_report_the_gateway_observation_setting() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (enabled, store) = api_for(&mock.base);
    *enabled.me_id.lock().unwrap() = Some("7".into());
    let value = enabled.get_capabilities().await.unwrap();
    assert_eq!(
        value["gateway_observation"], "on_demand",
        "the canonical name"
    );
    assert_eq!(
        value["methods"]["get_read_state"]["gateway_observation"],
        "on_demand"
    );
    assert_eq!(
        value["gateway_session"],
        json!({"mode":"on_demand","state":null,"background_paused_by_required_action":false,
            "holds":{"required_action_on_record":false,"credential_rejected_on_record":false,
                "hold_matches_current_token":null,"blocks":[],"about":crate::api::HOLDS_ABOUT}})
    );
    assert_eq!(value["events"]["mode"], "on_demand_ready_snapshot");
    assert_eq!(value["events"]["continuous_session"], false);
    assert_eq!(value["read_state"]["source"], "discord_gateway_ready");
    assert_eq!(value["read_state"]["supported"], true);
    assert_eq!(value["read_state"]["discord_mention_count_supported"], true);
    assert!(value["methods"]["list_dms"].get("session_backed").is_none());

    let disabled = DaemonApi::new(
        Arc::clone(&enabled.client),
        Arc::clone(&store),
        GatewayObservation::new(crate::GatewayMode::Disabled),
        super::tests::test_ledger(&store),
    );
    *disabled.me_id.lock().unwrap() = Some("7".into());
    let value = disabled.get_capabilities().await.unwrap();
    assert_eq!(value["gateway_observation"], "disabled");
    assert_eq!(
        value["methods"]["get_read_state"]["gateway_observation"],
        "disabled"
    );
    // Nothing refreshes the retained observation: read state is never current.
    let read_state = &value["read_state"];
    assert_eq!(read_state["supported"], "partial");
    assert_eq!(read_state["source"], "retained_gateway_observation");
    assert_eq!(read_state["discord_mention_count_supported"], false);
    assert_eq!(read_state["reason"], "gateway_observation_disabled");
    assert_eq!(value["methods"]["get_read_state"]["supported"], "partial");
    assert_eq!(
        value["methods"]["get_read_state"]["reason"],
        "gateway_observation_disabled"
    );
    assert_eq!(
        value["events"],
        json!({"supported":false,"mode":"none","continuous_subscription":false,
            "continuous_session":false,"reason":"gateway_observation_disabled"})
    );
    assert_eq!(
        value["gateway_session"],
        json!({"mode":"disabled","state":null,"background_paused_by_required_action":false,
            "holds":{"required_action_on_record":false,"credential_rejected_on_record":false,
                "hold_matches_current_token":null,"blocks":[],"about":crate::api::HOLDS_ABOUT}})
    );
    assert!(mock.requests.lock().unwrap().is_empty());
}

/// A hold on record stops every IDENTIFY, so on demand read state cannot be
/// refreshed either.
#[tokio::test]
async fn capabilities_say_read_state_is_not_current_while_a_hold_stops_identify() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, store) = api_for(&mock.base);
    store
        .record_gateway_hold(GatewayHold::CredentialRejected, Some("old"), Utc::now())
        .unwrap();
    let api = api.with_session_ledger(Arc::new(StoreSessionLedger::new(
        Arc::clone(&store),
        "new".into(),
    )));
    *api.me_id.lock().unwrap() = Some("7".into());
    let value = api.get_capabilities().await.unwrap();
    assert_eq!(value["read_state"]["supported"], "partial");
    assert_eq!(
        value["read_state"]["source"],
        "retained_gateway_observation"
    );
    assert_eq!(
        value["read_state"]["discord_mention_count_supported"],
        false
    );
    assert_eq!(value["read_state"]["reason"], "gateway_hold_on_record");
    assert!(mock.requests.lock().unwrap().is_empty());
}

/// A required action on record from an earlier `persistent` session keeps
/// background rounds paused in every mode: no READY of this process says
/// otherwise, so only clearing the record lifts it.
#[tokio::test]
async fn a_required_action_on_record_pauses_rounds_in_every_mode() {
    use crate::GatewayMode;
    let mock = spawn_mock(VecDeque::new()).await;
    for mode in [GatewayMode::Disabled, GatewayMode::OnDemand] {
        let (api, store) = tripwire_api(&mock.base, GatewayObservation::new(mode));
        store
            .record_gateway_hold(GatewayHold::RequiredAction, None, Utc::now())
            .unwrap();
        let api = api.with_session_ledger(Arc::new(StoreSessionLedger::new(
            Arc::clone(&store),
            "fp".into(),
        )));
        let error = api
            .start_account_sync(crate::rpc::AccountSyncParams::default())
            .await
            .unwrap_err();
        assert_eq!(
            error.data.unwrap()["error"]["code"],
            "gateway_required_action",
            "{mode:?}"
        );
        let ping = api.ping().await.unwrap();
        assert_eq!(
            ping["gateway_session"]["background_paused_by_required_action"],
            true
        );
        assert_eq!(
            ping["gateway_session"]["holds"]["blocks"],
            json!(["gateway_identify", "background_rounds"])
        );
    }
    assert!(mock.requests.lock().unwrap().is_empty());
}

/// A credential rejection on record is reported in every mode, with
/// whether it was of the token configured now; it blocks every token.
#[tokio::test]
async fn ping_reports_a_credential_rejection_on_record_and_whose_it_was() {
    let mock = spawn_mock(VecDeque::new()).await;
    let (api, store) = tripwire_api(
        &mock.base,
        GatewayObservation::new(crate::GatewayMode::Disabled),
    );
    store
        .record_gateway_hold(
            GatewayHold::CredentialRejected,
            Some("old-token"),
            Utc::now(),
        )
        .unwrap();
    let api = api.with_session_ledger(Arc::new(StoreSessionLedger::new(
        Arc::clone(&store),
        "new-token".into(),
    )));
    let ping = api.ping().await.unwrap();
    let holds = &ping["gateway_session"]["holds"];
    assert_eq!(holds["credential_rejected_on_record"], true);
    assert_eq!(holds["hold_matches_current_token"], false);
    assert_eq!(holds["blocks"], json!(["gateway_identify"]));
    assert!(ping["gateway_session"]
        .get("credential_rejected_on_record")
        .is_none());
    assert_eq!(ping["credential"]["status"], "ok", "REST is judged apart");
    let capabilities = api.get_capabilities().await.unwrap();
    assert_eq!(capabilities["gateway_session"], ping["gateway_session"]);
    assert!(mock.requests.lock().unwrap().is_empty());
}
