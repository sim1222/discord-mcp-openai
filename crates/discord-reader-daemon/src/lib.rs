//! `discord-reader-daemon` library surface (used by tests and by the binary).
#![recursion_limit = "256"]
#![deny(clippy::disallowed_methods)]

pub(crate) mod account_jobs;
pub(crate) mod account_sync;
pub(crate) mod account_writer;
pub mod api;
pub(crate) mod attention;
pub(crate) mod cache_task;
pub(crate) mod cache_write;
pub(crate) mod cached_reads;
pub(crate) mod cancellation;
pub(crate) mod channel_metadata;
pub(crate) mod credential;
pub(crate) mod fresh_answers;
pub mod gateway_holds;
pub(crate) mod gateway_observation;
pub(crate) mod inbox_coverage;
pub(crate) mod inbox_scan;
pub(crate) mod job_cache;
pub(crate) mod live_account;
pub(crate) mod live_page;
pub mod local_state;
pub(crate) mod mentions_inbox;
pub(crate) mod message_lookup;
pub(crate) mod metadata_refetch;
pub(crate) mod read_snapshot;
pub(crate) mod read_state;
pub mod recent_mentions;
pub mod rpc;
pub(crate) mod scoped_sync;
pub(crate) mod session_ledger;
pub(crate) mod status_query;
pub(crate) mod thread_listing;
pub mod traffic_policy;

pub use account_writer::{recorded_live_at, WriterHandle};
pub use api::DaemonApi;
pub use gateway_observation::{GatewayMode, GatewayObservation};
pub use live_account::{AccountSession, LiveAccount};
pub use rpc::{ReaderApi, RpcError, RpcRequest, RpcResponse};
pub use session_ledger::{token_fingerprint, HoldsOnRecord, StoreSessionLedger};
pub use traffic_policy::{MentionsInbox, ThreadDiscovery, TrafficPolicy};
