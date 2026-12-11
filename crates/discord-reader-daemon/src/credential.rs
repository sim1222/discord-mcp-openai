//! How the daemon reports Discord failures and guards work on the credential.
//!
//! [`discord_failure`] is the daemon's one serialization of a Discord
//! failure, for RPC answers and stored job state; for a rejected credential
//! it adds what the operator has to do. [`CredentialFailure`] tells a
//! failure of the credential apart from a failure of the resource read, and
//! [`ensure_accepted`] refuses new work that could only fail.

use discord_api::{ApiError, DiscordClient};
use serde_json::{json, Value};

/// A Discord failure caused by the credential rather than the resource read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CredentialFailure {
    /// Discord rejected the credential: every later request fails too.
    Rejected,
    /// Discord refused a token that a Gateway READY had already replaced:
    /// the same request may succeed now.
    Superseded,
}

impl CredentialFailure {
    pub(crate) fn of(api: &ApiError) -> Option<Self> {
        if api.is_credential_rejected() {
            Some(Self::Rejected)
        } else if api.is_credential_superseded() {
            Some(Self::Superseded)
        } else {
            None
        }
    }
}

/// What the operator must do once Discord rejected the credential.
pub(crate) const ACTION: &str = "replace the Discord token and restart discord-reader";

/// Serialize a Discord failure. A credential rejection also carries
/// [`ACTION`] and states `http_status` / `discord_code` explicitly, as `null`
/// when this call was never sent.
pub(crate) fn discord_failure(api: &ApiError) -> Value {
    let mut value = json!(api);
    if api.is_credential_rejected() {
        value["http_status"] = json!(api.http_status);
        value["discord_code"] = json!(api.discord_code);
        value["action"] = json!(ACTION);
    }
    value
}

/// Refuse `operation` before it creates any job or sends anything when
/// Discord already rejected the credential.
#[allow(clippy::result_large_err)]
pub(crate) fn ensure_accepted(client: &DiscordClient, operation: &str) -> Result<(), ApiError> {
    match client.credential_status().rejection {
        None => Ok(()),
        Some(rejection) => Err(ApiError::credential_rejected(
            rejection,
            Some(operation.to_owned()),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::{CredentialRejection, ErrorSource, RejectionEvidence};

    fn rejection() -> CredentialRejection {
        CredentialRejection {
            at: "2026-12-11T00:00:00.000Z".into(),
            via: RejectionEvidence::Rest {
                route: "GET /users/@me".into(),
                http_status: 401,
                discord_code: Some(0),
            },
        }
    }

    #[test]
    fn unsent_rejection_claims_no_status_and_keeps_the_evidence_apart() {
        let api = ApiError::credential_rejected(rejection(), Some("start_sync".into()));
        assert_eq!(api.error_source, ErrorSource::Discord);
        let value = discord_failure(&api);
        assert_eq!(value["code"], "credential_rejected");
        assert_eq!(value["error_source"], "discord");
        assert_eq!(value["retryable"], false);
        assert_eq!(value.get("http_status"), Some(&Value::Null));
        assert_eq!(value.get("discord_code"), Some(&Value::Null));
        assert_eq!(value["credential_rejection"]["via"]["http_status"], 401);
        assert_eq!(value["credential_rejection"]["via"]["kind"], "rest");
        assert_eq!(value["action"], ACTION);
    }

    #[test]
    fn other_discord_failures_carry_no_action() {
        let error = discord_api::DiscordError::Api {
            status: 403,
            body: r#"{"code":50001,"message":"Missing Access"}"#.into(),
        };
        let value = discord_failure(&ApiError::from_discord_error(&error, None));
        assert_eq!(value["code"], "forbidden");
        assert!(value.get("action").is_none());
    }
}
