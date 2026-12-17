//! Read-only Discord REST API support.
//!
//! This crate is intentionally tiny and restrictive:
//!
//! * [`DiscordRequest`] is an allowlist of `GET` endpoints; there is no API to
//!   perform `POST` / `PUT` / `PATCH` / `DELETE`, and no API to request an
//!   arbitrary URL.
//! * [`client::ensure_read_only`] re-checks the HTTP method at the lowest
//!   layer before anything is sent.
//! * The credential ([`client::Token`]) redacts itself in `Debug`, `Display`
//!   and `Serialize`, and is never written to logs or errors.
//! * Once Discord rejects the credential, [`credential`] makes that terminal:
//!   no REST request or Gateway session is started with it again.
//! * [`rate_limit::RateLimiter`] enforces a small concurrency cap, per-bucket
//!   and global cooldowns from Discord's rate limit headers / `429` bodies,
//!   and keeps a permit free for [`RequestPriority::Interactive`] calls.
//! * [`ClientProfile`] decides how the client presents itself: one profile
//!   drives the REST `User-Agent` and headers, the Gateway handshake and
//!   IDENTIFY. The crate never reads the environment to choose it.

pub mod account_events;
pub mod account_observation;
pub mod account_state;
pub mod client;
pub mod client_profile;
pub mod credential;
pub mod endpoints;
pub mod error;
pub(crate) mod gateway_protocol;
pub mod gateway_session;
pub mod rate_limit;
pub mod request_budget;
#[cfg(test)]
mod test_log;
pub mod transport;
pub mod types;

pub use client::{
    DiscordClient, DiscordClientConfig, DiscordError, SharedDiscordClient, Token, TokenKind,
};
pub use client_profile::{BrowserFingerprint, ClientProfile, ClientProfileError, LaunchIds};
pub use credential::{CredentialRejection, CredentialStatus, RejectionEvidence};
pub use endpoints::DiscordRequest;
pub use error::{ApiError, BucketWait, ClientMetrics, ErrorSource, MetricsSnapshot};
pub use rate_limit::RequestPriority;
pub use request_budget::{RequestBudget, RequestBudgetConfig};
pub use transport::{
    AcceptLanguage, ChromiumTransportConfig, CookieSeed, HttpTransportConfig, HttpTransportError,
    HttpTransportKind, InstallationId, HTTP_TRANSPORT_ENV, MAX_COOKIE_SEED_BYTES,
    MAX_COOKIE_SEED_PAIRS,
};
