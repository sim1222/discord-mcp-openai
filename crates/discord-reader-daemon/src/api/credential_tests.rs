//! A rejected Discord credential through the daemon API, against a mocked Discord.

use std::collections::VecDeque;
use std::sync::Arc;

use discord_api::account_observation::ObservationError;
use discord_api::types::Message;
use discord_api::{CredentialRejection, RejectionEvidence};
use serde_json::{json, Value};

use super::observation_error;
use super::tests::{api_for, spawn_mock};
use crate::credential::ACTION;
use crate::rpc::{AccountSyncParams, ChannelParams, ReaderApi, RpcError, SyncStartParams};
use crate::{token_fingerprint, DaemonApi, GatewayMode, GatewayObservation, StoreSessionLedger};
use discord_api::gateway_session::{Admission, SessionLedger};
use discord_api::{DiscordClient, Token, TokenKind};
use discord_store::sqlite::gateway_records::GatewayHold;

const UNAUTHORIZED: (u16, &str) = (401, r#"{"message":"401: Unauthorized","code":0}"#);

fn responses(items: &[(u16, &str)]) -> VecDeque<(u16, String)> {
    items
        .iter()
        .map(|(status, body)| (*status, body.to_string()))
        .collect()
}

fn detail(error: &RpcError) -> Value {
    error.data.as_ref().expect("structured error")["error"].clone()
}

fn assert_unsent_rejection(detail: &Value, operation: Option<&str>) {
    assert_eq!(detail["code"], "credential_rejected", "{detail}");
    assert_eq!(detail["error_source"], "discord");
    assert_eq!(detail["retryable"], false);
    assert_eq!(detail.get("http_status"), Some(&Value::Null), "{detail}");
    assert_eq!(detail.get("discord_code"), Some(&Value::Null), "{detail}");
    assert_eq!(detail["credential_rejection"]["via"]["http_status"], 401);
    assert_eq!(detail["action"], ACTION);
    assert_eq!(detail["operation"].as_str(), operation);
}

#[tokio::test]
async fn tripping_and_later_calls_report_credential_rejected_with_the_action() {
    let mock = spawn_mock(responses(&[UNAUTHORIZED])).await;
    let (api, _) = api_for(&mock.base);
    let first = detail(&api.get_me().await.unwrap_err());
    assert_eq!(first["code"], "credential_rejected");
    assert_eq!(first["error_source"], "discord");
    assert_eq!(first["retryable"], false);
    assert_eq!(first["http_status"], 401);
    assert_eq!(first["discord_code"], 0);
    assert_eq!(first["action"], ACTION);
    assert_eq!(
        first["credential_rejection"]["via"],
        json!({"kind":"rest","route":"GET /users/@me","http_status":401,"discord_code":null}),
        "the latch trips on the status line; the call itself carries the code"
    );

    let later = detail(&api.list_guilds().await.unwrap_err());
    assert_unsent_rejection(&later, None);
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
}

/// Wired as `main` wires it, a REST 401 puts a credential hold on record
/// at once in every mode, so a restart in any mode never IDENTIFIES with
/// the refused token.
#[tokio::test]
async fn a_rest_401_puts_a_credential_hold_on_record_in_every_mode() {
    for mode in [
        GatewayMode::Disabled,
        GatewayMode::OnDemand,
        GatewayMode::Persistent,
    ] {
        let mock = spawn_mock(responses(&[UNAUTHORIZED])).await;
        let store = Arc::new(discord_store::Store::open_in_memory().unwrap());
        let token = Token::new("FAKE-rest-hold-token").unwrap();
        let fingerprint = token_fingerprint(&token);
        let ledger = Arc::new(StoreSessionLedger::new(
            Arc::clone(&store),
            fingerprint.clone(),
        ));
        let client = DiscordClient::with_options(token, TokenKind::User, mock.base.clone(), 2)
            .unwrap()
            .with_hold_ledger(Arc::clone(&ledger) as _);
        let api = DaemonApi::new(
            Arc::new(client),
            Arc::clone(&store),
            GatewayObservation::new(mode),
        )
        .with_session_ledger(Arc::clone(&ledger));
        assert!(
            !api.ping().await.unwrap()["gateway_session"]["credential_rejected_on_record"]
                .as_bool()
                .unwrap()
        );

        let error = detail(&api.get_me().await.unwrap_err());
        assert_eq!(error["code"], "credential_rejected", "{mode:?}");
        let ping = api.ping().await.unwrap();
        assert_eq!(
            ping["gateway_session"]["credential_rejected_on_record"], true,
            "{mode:?}"
        );
        assert_eq!(
            ping["gateway_session"]["hold_matches_current_token"], true,
            "{mode:?}"
        );
        let record = store
            .gateway_hold(GatewayHold::CredentialRejected)
            .unwrap()
            .unwrap_or_else(|| panic!("{mode:?}: no hold on record"));
        assert_eq!(record.token_fingerprint, Some(fingerprint.clone()));

        let restarted = StoreSessionLedger::new(Arc::clone(&store), fingerprint);
        assert_eq!(
            restarted.holds_on_record().identify_refusal(),
            Some("credential_rejected_on_record")
        );
        let now = chrono::Utc::now();
        let admission = restarted
            .admit_identify(now - chrono::Duration::hours(24), now, &mut |_| None)
            .unwrap();
        assert!(
            matches!(admission, Admission::Held("credential_rejected_on_record")),
            "{mode:?}: {admission:?}"
        );
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn ping_reports_the_credential_without_touching_discord() {
    let mock = spawn_mock(responses(&[UNAUTHORIZED])).await;
    let (api, _) = api_for(&mock.base);
    let healthy = api.ping().await.unwrap();
    assert_eq!(healthy["ok"], true);
    assert_eq!(
        healthy["credential"],
        json!({"status":"ok","at":null,"via":null,"rotated":false,"rotated_at":null})
    );
    assert!(mock.requests.lock().unwrap().is_empty());

    api.get_me().await.unwrap_err();
    let rejected = api.ping().await.unwrap();
    assert_eq!(
        rejected["ok"], true,
        "the health check outcome is unchanged"
    );
    assert_eq!(rejected["credential"]["status"], "rejected");
    assert!(rejected["credential"]["at"].is_string());
    assert_eq!(rejected["credential"]["via"]["kind"], "rest");
    assert_eq!(rejected["credential"]["via"]["route"], "GET /users/@me");
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn capabilities_report_the_credential_when_identity_lookup_fails() {
    let mock = spawn_mock(responses(&[UNAUTHORIZED])).await;
    let (api, _) = api_for(&mock.base);
    let capabilities = api.get_capabilities().await.unwrap();
    assert!(capabilities["authenticated_user_id"].is_null());
    assert_eq!(
        capabilities["identity_error"]["code"],
        "credential_rejected"
    );
    assert_eq!(capabilities["identity_error"]["action"], ACTION);
    assert_eq!(capabilities["credential"]["status"], "rejected");
    assert_eq!(capabilities["auth"], "user");
}

#[tokio::test]
async fn other_identity_failures_stay_errors_and_carry_the_credential_status() {
    let mock = spawn_mock(responses(&[(503, r#"{"message":"unavailable"}"#)])).await;
    let (api, _) = api_for(&mock.base);
    let error = api.get_capabilities().await.unwrap_err();
    let data = error.data.as_ref().expect("structured error");
    assert_eq!(data["error"]["code"], "discord_error", "{data}");
    assert_eq!(data["error"]["retryable"], true);
    assert_eq!(data["error"]["operation"], "get_capabilities");
    assert_eq!(
        data["credential"],
        json!({"status":"ok","at":null,"via":null,"rotated":false,"rotated_at":null})
    );
    assert!(
        error.message.contains("\"credential\""),
        "{}",
        error.message
    );

    let bare = RpcError::internal("unexpected user payload").with_detail(
        "get_capabilities",
        "credential",
        json!({"status":"ok"}),
    );
    let data = bare.data.as_ref().unwrap();
    assert_eq!(data["error"]["code"], "INTERNAL_ERROR");
    assert_eq!(data["credential"]["status"], "ok");
}

#[tokio::test]
async fn sync_jobs_are_refused_before_any_job_exists() {
    let mock = spawn_mock(responses(&[UNAUTHORIZED])).await;
    let (api, store) = api_for(&mock.base);
    *api.me_id.lock().unwrap() = Some("7".into());
    api.list_guilds().await.unwrap_err();

    let account = api
        .start_account_sync(AccountSyncParams::default())
        .await
        .unwrap_err();
    assert_unsent_rejection(&detail(&account), Some("start_account_sync"));
    let scoped = api
        .start_sync(SyncStartParams {
            channel_ids: Some(vec!["200".into()]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_unsent_rejection(&detail(&scoped), Some("start_sync"));

    assert!(api.account_jobs.is_empty());
    assert_eq!(
        store
            .interrupt_account_jobs("2026-12-11T00:00:00Z")
            .unwrap(),
        0,
        "no durable account job row was created"
    );
    assert!(api.scoped_jobs.active_job().is_none());
    assert_eq!(mock.requests.lock().unwrap().len(), 1);

    let preview = api
        .start_account_sync(AccountSyncParams {
            dry_run: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        preview["network_requests"], 0,
        "a cache-only preview stays available"
    );
}

#[tokio::test]
async fn cached_reads_fall_back_while_the_credential_is_rejected() {
    let mock = spawn_mock(responses(&[UNAUTHORIZED])).await;
    let (api, store) = api_for(&mock.base);
    *api.me_id.lock().unwrap() = Some("7".into());
    let messages: Vec<Message> = ["10", "11"]
        .into_iter()
        .map(|id| {
            serde_json::from_value(json!({
                "id": id, "channel_id": "200", "author": {"id": "7", "username": "alice"},
                "content": format!("body {id}"), "timestamp": "2026-10-05T00:00:00.000000+00:00",
            }))
            .unwrap()
        })
        .collect();
    store
        .save_body_page("200", &messages, None, "2026-10-05T01:00:00Z", false)
        .unwrap();
    for _ in 0..2 {
        let result = api
            .recent_messages(ChannelParams {
                channel_id: "200".into(),
                limit: 2,
            })
            .await
            .unwrap();
        assert_eq!(result["source"], "cache");
        assert_eq!(result["stale"], true);
        assert_eq!(result["fallback_reason"], "credential_rejected");
        assert_eq!(result["action"], ACTION);
        assert_eq!(result["messages"].as_array().unwrap().len(), 2);
    }
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
}

#[test]
fn read_state_gateway_failures_map_one_by_one() {
    let cases = [
        (
            ObservationError::Closed {
                code: Some(4000),
                reason: "Unknown error.".into(),
            },
            "session_closed",
            true,
        ),
        (ObservationError::InvalidSession, "invalid_session", true),
        (
            ObservationError::ReconnectRequested,
            "reconnect_requested",
            true,
        ),
        (
            ObservationError::HeartbeatTimeout,
            "heartbeat_timeout",
            true,
        ),
        (
            ObservationError::Closed {
                code: Some(4009),
                reason: "Session timed out.".into(),
            },
            "session_closed",
            true,
        ),
        (
            ObservationError::Closed {
                code: None,
                reason: String::new(),
            },
            "session_closed",
            true,
        ),
        (
            ObservationError::UpgradeRejected { http_status: 403 },
            "upgrade_rejected",
            false,
        ),
        (
            ObservationError::UpgradeRejected { http_status: 503 },
            "upgrade_rejected",
            true,
        ),
        (ObservationError::Unsupported, "unsupported", false),
        (ObservationError::Timeout, "timeout", true),
        (ObservationError::Transport, "observation_failed", true),
        (
            ObservationError::InvalidPayload,
            "observation_failed",
            false,
        ),
    ];
    for (error, code, retryable) in cases {
        let mapped = detail(&observation_error(error));
        assert_eq!(mapped["error_source"], "gateway");
        assert_eq!(mapped["code"], code);
        assert_eq!(mapped["retryable"], retryable, "{code}");
        assert_eq!(mapped["operation"], "get_read_state");
    }
    let closed = detail(&observation_error(ObservationError::Closed {
        code: Some(4000),
        reason: String::new(),
    }));
    assert_eq!(closed["close_code"], 4000);
    for code in 4010..=4014 {
        let fatal = detail(&observation_error(ObservationError::Closed {
            code: Some(code),
            reason: String::new(),
        }));
        assert_eq!(fatal["code"], "session_closed");
        assert_eq!(fatal["retryable"], false, "close {code} cannot recover");
        assert_eq!(fatal["close_code"], code);
    }
    let upgrade = detail(&observation_error(ObservationError::UpgradeRejected {
        http_status: 403,
    }));
    assert_eq!(upgrade["http_status"], 403);

    let rejected = observation_error(ObservationError::CredentialRejected(Box::new(
        CredentialRejection {
            at: "2026-12-11T00:00:00.000Z".into(),
            via: RejectionEvidence::Gateway { close_code: 4004 },
        },
    )));
    let mapped = detail(&rejected);
    assert_eq!(mapped["error_source"], "discord");
    assert_eq!(mapped["code"], "credential_rejected");
    assert_eq!(mapped["retryable"], false);
    assert_eq!(mapped.get("http_status"), Some(&Value::Null));
    assert_eq!(
        mapped["credential_rejection"]["via"],
        json!({"kind":"gateway","close_code":4004})
    );
    assert_eq!(mapped["action"], ACTION);
    assert_eq!(mapped["operation"], "get_read_state");
}
