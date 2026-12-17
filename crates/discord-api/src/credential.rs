//! The credential a [`DiscordClient`](crate::DiscordClient) reads with.
//!
//! Discord can reject the credential: REST answers `401`, or the Gateway
//! closes with `4004`. A rejection is terminal for the process. Every later
//! request fails before it is sent, and only a restart with a replaced token
//! clears it. Discord can also issue a replacement token at Gateway READY.
//! That token is adopted in memory only.
//!
//! Nothing in this module renders the token: rejections, rotations and
//! status snapshots carry evidence and times, never credentials.

use std::sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard};

use serde::Serialize;
use tracing::{debug, error, warn};

use crate::{
    account_observation::GatewayCredential,
    client::{Token, TokenKind},
};

/// Gateway close code that rejects the credential (authentication failed).
const GATEWAY_AUTHENTICATION_FAILED: u16 = 4004;

/// Where Discord rejected the credential. Never contains the credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RejectionEvidence {
    /// A REST response, identified by its route template (`bucket_key`).
    /// The credential trips on the status line, before the body is read, so
    /// `discord_code` is `None`; the tripping call's own error carries it.
    Rest {
        route: String,
        http_status: u16,
        discord_code: Option<i64>,
    },
    /// A Gateway close frame.
    Gateway { close_code: u16 },
}

/// The first rejection of the credential. It never changes afterwards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CredentialRejection {
    /// RFC 3339 time the rejection was recorded.
    pub at: String,
    pub via: RejectionEvidence,
}

/// Read-only snapshot of the credential.
///
/// Serializes as `{"status":"ok"|"rejected","at","via","rotated","rotated_at"}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialStatus {
    /// Set once Discord rejected the credential.
    pub rejection: Option<CredentialRejection>,
    /// When a Discord-issued replacement token was last adopted.
    pub rotated_at: Option<String>,
}

impl Serialize for CredentialStatus {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            status: &'static str,
            at: Option<&'a str>,
            via: Option<&'a RejectionEvidence>,
            rotated: bool,
            rotated_at: Option<&'a str>,
        }
        Wire {
            status: if self.rejection.is_some() {
                "rejected"
            } else {
                "ok"
            },
            at: self.rejection.as_ref().map(|r| r.at.as_str()),
            via: self.rejection.as_ref().map(|r| &r.via),
            rotated: self.rotated_at.is_some(),
            rotated_at: self.rotated_at.as_deref(),
        }
        .serialize(serializer)
    }
}

/// The token to send now, and the generation it belongs to.
#[derive(Debug, Clone)]
pub(crate) struct ActiveToken {
    pub(crate) token: Token,
    pub(crate) generation: u64,
}

struct Slot {
    token: Token,
    generation: u64,
    rotated_at: Option<String>,
}

/// What [`Credential::reject`] did.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Verdict {
    /// This call tripped the latch.
    Tripped(CredentialRejection),
    /// The latch had tripped before.
    AlreadyRejected(CredentialRejection),
    /// The refused token was already superseded, and the current one stands.
    Superseded,
}

impl Verdict {
    /// The rejection in force, if any.
    pub(crate) fn in_force(self) -> Option<CredentialRejection> {
        match self {
            Self::Tripped(rejection) | Self::AlreadyRejected(rejection) => Some(rejection),
            Self::Superseded => None,
        }
    }
}

/// Notification hook for credential invalidation and rotation (e.g. purging
/// in-memory cookies synchronously before any later response can use them).
pub(crate) trait CredentialInvalidationHook: Send + Sync {
    fn on_rejected(&self);
    fn on_rotated(&self, new_generation: u64);
}

/// Owns the token of one client and its terminal rejection.
pub(crate) struct Credential {
    kind: TokenKind,
    slot: RwLock<Slot>,
    rejection: OnceLock<CredentialRejection>,
    hook: RwLock<Option<Arc<dyn CredentialInvalidationHook>>>,
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let slot = self.read_slot();
        f.debug_struct("Credential")
            .field("token", &slot.token)
            .field("kind", &self.kind)
            .field("generation", &slot.generation)
            .field("rejection", &self.rejection.get())
            .finish()
    }
}

impl Credential {
    pub(crate) fn new(token: Token, kind: TokenKind) -> Self {
        Self {
            kind,
            slot: RwLock::new(Slot {
                token,
                generation: 0,
                rotated_at: None,
            }),
            rejection: OnceLock::new(),
            hook: RwLock::new(None),
        }
    }

    pub(crate) fn set_invalidation_hook(&self, hook: Arc<dyn CredentialInvalidationHook>) {
        *self.hook.write().unwrap_or_else(PoisonError::into_inner) = Some(hook);
    }

    fn notify_rejected(&self) {
        let hook = self
            .hook
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook.on_rejected();
        }
    }

    fn notify_rotated(&self, new_generation: u64) {
        let hook = self
            .hook
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook.on_rotated(new_generation);
        }
    }

    pub(crate) fn kind(&self) -> TokenKind {
        self.kind
    }

    /// The rejection in force, if Discord refused the credential.
    pub(crate) fn rejection(&self) -> Option<&CredentialRejection> {
        self.rejection.get()
    }

    /// The token to send, or the rejection once Discord refused the credential.
    pub(crate) fn active(&self) -> Result<ActiveToken, CredentialRejection> {
        if let Some(rejection) = self.rejection.get() {
            return Err(rejection.clone());
        }
        let slot = self.read_slot();
        Ok(ActiveToken {
            token: slot.token.clone(),
            generation: slot.generation,
        })
    }

    /// Record that Discord refused the token of `generation`.
    ///
    /// A token already superseded by a rotation trips nothing: the current
    /// token is not judged by an answer to the old one.
    pub(crate) fn reject(&self, generation: u64, via: RejectionEvidence) -> Verdict {
        // The slot guard orders this against `rotate`; notify the invalidation
        // hook while holding the guard so cookie purge completes before any
        // concurrent caller can observe a race with rotation.
        let slot = self.read_slot();
        let tripped = (slot.generation == generation)
            .then(|| CredentialRejection { at: now(), via })
            .filter(|rejection| self.rejection.set(rejection.clone()).is_ok());
        if tripped.is_some() {
            self.notify_rejected();
        }
        drop(slot);
        match (tripped, self.rejection.get()) {
            (Some(rejection), _) => {
                log_rejection(&rejection.via);
                Verdict::Tripped(rejection)
            }
            (None, Some(rejection)) => Verdict::AlreadyRejected(rejection.clone()),
            (None, None) => Verdict::Superseded,
        }
    }

    /// Adopt a replacement token Discord issued at the READY of a session
    /// identified with `generation`, in memory only.
    ///
    /// Returns whether the token changed. A READY for a token that was
    /// already replaced changes nothing, and a rejected credential stays
    /// rejected: rotation never clears it.
    pub(crate) fn rotate(&self, generation: u64, replacement: Token) -> bool {
        let mut slot = self.slot.write().unwrap_or_else(PoisonError::into_inner);
        if self.rejection.get().is_some()
            || slot.generation != generation
            || slot.token.expose() == replacement.expose()
        {
            return false;
        }
        let new_generation = slot.generation + 1;
        // Advance/invalidate attached cookie state BEFORE publishing the
        // replacement token so no reader of `active()` can pair the new token
        // with the previous generation's cookie jar.
        self.notify_rotated(new_generation);
        slot.token = replacement;
        slot.generation = new_generation;
        slot.rotated_at = Some(now());
        drop(slot);
        warn!(
            "Discord issued a replacement token at Gateway READY and it is now in use; \
             the token from the secret file is superseded and a restart will reuse it. \
             If discord-reader reports credential_rejected after a restart, update the secret"
        );
        true
    }

    pub(crate) fn status(&self) -> CredentialStatus {
        CredentialStatus {
            rejection: self.rejection.get().cloned(),
            rotated_at: self.read_slot().rotated_at.clone(),
        }
    }

    fn read_slot(&self) -> RwLockReadGuard<'_, Slot> {
        self.slot.read().unwrap_or_else(PoisonError::into_inner)
    }
}

impl GatewayCredential for Credential {
    fn identify_token(&self) -> Result<(u64, Token), CredentialRejection> {
        self.active()
            .map(|active| (active.generation, active.token))
    }

    fn on_ready(&self, generation: u64, replacement: Option<Token>) -> u64 {
        let Some(token) = replacement else {
            return generation;
        };
        if self.rotate(generation, token) {
            generation + 1
        } else {
            debug!("READY replacement token not adopted: unchanged, superseded or rejected");
            generation
        }
    }

    fn on_close(&self, generation: u64, close_code: u16) -> Option<CredentialRejection> {
        (close_code == GATEWAY_AUTHENTICATION_FAILED)
            .then(|| self.reject(generation, RejectionEvidence::Gateway { close_code }))
            .and_then(Verdict::in_force)
    }
}

fn log_rejection(via: &RejectionEvidence) {
    const MESSAGE: &str = "Discord rejected the credential; no new Discord request starts \
                           until the token is replaced and discord-reader is restarted";
    match via {
        RejectionEvidence::Rest {
            route, http_status, ..
        } => error!(route = %route, http_status, "{MESSAGE}"),
        RejectionEvidence::Gateway { close_code } => error!(close_code, "{MESSAGE}"),
    }
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "FAKE-TOKEN-credential-DO-NOT-LOG";
    const REPLACEMENT: &str = "FAKE-REPLACEMENT-TOKEN-DO-NOT-LOG";

    fn credential() -> Credential {
        Credential::new(Token::new(SECRET).unwrap(), TokenKind::User)
    }

    fn rest() -> RejectionEvidence {
        RejectionEvidence::Rest {
            route: "GET /users/@me".into(),
            http_status: 401,
            discord_code: Some(0),
        }
    }

    #[test]
    fn rejection_is_terminal_and_first_evidence_wins() {
        let credential = credential();
        let generation = credential.active().unwrap().generation;
        let Verdict::Tripped(first) = credential.reject(generation, rest()) else {
            panic!("the first rejection trips the latch");
        };
        let second = credential.reject(generation, RejectionEvidence::Gateway { close_code: 4004 });
        assert_eq!(second, Verdict::AlreadyRejected(first.clone()));
        assert_eq!(credential.active().unwrap_err(), first);
        assert!(!credential.rotate(generation, Token::new(REPLACEMENT).unwrap()));
        assert_eq!(credential.status().rejection, Some(first));
        assert_eq!(credential.status().rotated_at, None);
    }

    #[test]
    fn rejection_of_a_superseded_token_does_not_trip_the_current_one() {
        let credential = credential();
        let old = credential.active().unwrap().generation;
        assert!(credential.rotate(old, Token::new(REPLACEMENT).unwrap()));
        let current = credential.active().unwrap();
        assert_ne!(current.generation, old);
        assert!(current.token.expose() == REPLACEMENT);
        assert_eq!(credential.reject(old, rest()), Verdict::Superseded);
        assert!(credential.active().is_ok());
        assert!(matches!(
            credential.reject(current.generation, rest()),
            Verdict::Tripped(_)
        ));
        assert!(matches!(
            credential.reject(old, rest()),
            Verdict::AlreadyRejected(_)
        ));
    }

    #[test]
    fn a_ready_for_a_replaced_token_does_not_overwrite_the_current_one() {
        let credential = credential();
        credential.on_ready(0, Some(Token::new(REPLACEMENT).unwrap()));
        let (generation, token) = credential.identify_token().unwrap();
        assert_eq!(generation, 1);
        assert!(token.expose() == REPLACEMENT);
        credential.on_ready(0, Some(Token::new("FAKE-STALE-READY-TOKEN").unwrap()));
        let (generation, token) = credential.identify_token().unwrap();
        assert_eq!(generation, 1);
        assert!(
            token.expose() == REPLACEMENT,
            "a stale READY replaced the token"
        );
    }

    #[test]
    fn only_close_4004_for_the_current_token_rejects_through_the_gateway_port() {
        let credential = credential();
        for code in [1000, 4000, 4008, 4009, 4010, 4014] {
            assert_eq!(credential.on_close(0, code), None, "{code}");
        }
        credential.on_ready(0, Some(Token::new(REPLACEMENT).unwrap()));
        assert_eq!(
            credential.on_close(0, 4004),
            None,
            "a replaced token was judged"
        );
        assert!(credential.rejection().is_none());
        let rejection = credential.on_close(1, 4004).unwrap();
        assert_eq!(
            rejection.via,
            RejectionEvidence::Gateway { close_code: 4004 }
        );
        assert_eq!(credential.rejection(), Some(&rejection));
        assert_eq!(credential.identify_token().unwrap_err(), rejection);
    }

    #[test]
    fn on_ready_reports_the_generation_the_connection_now_holds() {
        let credential = credential();
        assert_eq!(credential.on_ready(0, None), 0);
        assert_eq!(
            credential.on_ready(0, Some(Token::new(REPLACEMENT).unwrap())),
            1,
            "a rotation moves the connection to the new token"
        );
        assert_eq!(
            credential.on_ready(0, Some(Token::new("FAKE-STALE-READY-TOKEN").unwrap())),
            0,
            "a stale READY changes nothing"
        );
        assert!(credential.on_close(1, 4004).is_some());
    }

    #[test]
    fn rotating_to_the_same_token_changes_nothing() {
        let credential = credential();
        assert!(!credential.rotate(0, Token::new(SECRET).unwrap()));
        assert_eq!(credential.active().unwrap().generation, 0);
        assert_eq!(credential.status().rotated_at, None);
    }

    #[test]
    fn status_serializes_without_any_token() {
        let credential = credential();
        let ok = serde_json::to_value(credential.status()).unwrap();
        assert_eq!(
            ok,
            serde_json::json!({"status":"ok","at":null,"via":null,"rotated":false,"rotated_at":null})
        );
        credential.rotate(0, Token::new(REPLACEMENT).unwrap());
        credential.reject(1, RejectionEvidence::Gateway { close_code: 4004 });
        let rejected = serde_json::to_value(credential.status()).unwrap();
        assert_eq!(rejected["status"], "rejected");
        assert_eq!(rejected["via"]["kind"], "gateway");
        assert_eq!(rejected["via"]["close_code"], 4004);
        assert_eq!(rejected["rotated"], true);
        assert!(rejected["rotated_at"].is_string());
        let rendered = format!("{rejected} {credential:?} {:?}", credential.status());
        assert!(!rendered.contains(SECRET));
        assert!(!rendered.contains(REPLACEMENT));
    }
}
