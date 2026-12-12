//! SQLite cache for Discord data.
//!
//! The cache is written lazily: only data that a client already asked for is
//! stored. Nothing is crawled in the background.

#[path = "access.rs"]
mod access;
#[path = "account.rs"]
pub mod account;
#[path = "cached_reads.rs"]
pub mod cached_reads;
#[path = "gateway_records.rs"]
pub mod gateway_records;
#[path = "inbox_candidates.rs"]
pub mod inbox_candidates;
#[path = "member.rs"]
pub mod member;
#[path = "observations.rs"]
pub mod observations;
#[path = "outbox.rs"]
pub mod outbox;
#[path = "recent.rs"]
pub mod recent;
#[path = "session_channels.rs"]
mod session_channels;
#[path = "snapshots.rs"]
pub mod snapshots;
#[path = "started_threads.rs"]
mod started_threads;
#[path = "workflow.rs"]
pub mod workflow;

use std::{
    path::Path,
    sync::{Arc, Mutex},
};

use rusqlite::{params, Connection, OptionalExtension};

use discord_api::types::{
    AttachmentView, AuthorView, Channel, ChannelView, Guild, GuildView, Message, MessageView, Role,
    User,
};

use crate::search::{self, SearchQuery};

pub use access::AccessLimit;
use access::{ReadGuard, Readers, Wait, WriteGuard, WriterWaiters};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("cache is busy; retry the bounded read later")]
    Busy,
    #[error("cache query stopped at its deadline; retry with a narrower scope")]
    DeadlineExceeded,
    #[error("sqlite error: {0}")]
    Sqlite(#[source] rusqlite::Error),
    #[error("search query error: {0}")]
    Search(String),
    #[error("cache data error: {0}")]
    Data(String),
    #[error("cache schema mismatch: {0}")]
    Schema(String),
    #[error("cache filesystem error: {0}")]
    Io(#[from] std::io::Error),
    #[error("database migration failed for {database}: {source}")]
    Migration {
        database: String,
        #[source]
        source: Box<StoreError>,
    },
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        // A bounded writer's commit hook refuses commits once its limit is exceeded.
        let refused_commit = matches!(
            &error,
            rusqlite::Error::SqliteFailure(failure, _)
                if failure.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_COMMITHOOK
        );
        if refused_commit
            || error.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted)
        {
            Self::DeadlineExceeded
        } else {
            Self::Sqlite(error)
        }
    }
}

impl StoreError {
    /// Stable cache error classification for callers deciding whether to retry.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Busy => "CACHE_BUSY",
            Self::DeadlineExceeded => "CACHE_DEADLINE_EXCEEDED",
            Self::Schema(_) => "CACHE_SCHEMA_MISMATCH",
            Self::Migration { .. } => "CACHE_MIGRATION_FAILED",
            Self::Sqlite(error) => {
                let text = error.to_string();
                if text.contains("no such column")
                    || text.contains("no such table")
                    || text.contains("has no column named")
                {
                    "CACHE_SCHEMA_MISMATCH"
                } else if error.sqlite_error_code() == Some(rusqlite::ErrorCode::SchemaChanged) {
                    "CACHE_SCHEMA_CHANGED"
                } else if matches!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
                ) {
                    "CACHE_BUSY"
                } else {
                    "CACHE_SQLITE_ERROR"
                }
            }
            Self::Search(_) => "CACHE_QUERY_ERROR",
            Self::Data(_) => "CACHE_DATA_ERROR",
            Self::Io(_) => "CACHE_IO_ERROR",
        }
    }

    /// Only transient lock contention is safe to retry automatically.
    pub fn retryable(&self) -> bool {
        matches!(
            self.code(),
            "CACHE_BUSY" | "CACHE_DEADLINE_EXCEEDED" | "CACHE_SCHEMA_CHANGED"
        )
    }
}

/// One cached message row, with author information joined in.
///
/// `message_json` is the verbatim wire payload as last seen from Discord (the
/// `*View` normalization output plus the raw fields we preserve), so a cached
/// message carries the same information as a freshly fetched one: reply
/// targets, mentions, thread references, attachments and embeds all survive
/// caching and restarts. `content` is kept as a plain column for FTS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageRow {
    pub id: String,
    pub channel_id: String,
    pub guild_id: Option<String>,
    pub author_id: Option<String>,
    pub author_name: Option<String>,
    pub timestamp: String,
    pub edited_timestamp: Option<String>,
    pub content: String,
    /// The normalized `MessageView` as JSON; `None` for rows written before
    /// schema v2 (they are upgraded in place on the next fetch).
    pub message_json: Option<String>,
    /// Wall-clock time (ISO-8601, UTC) this row was last written/refreshed.
    pub fetched_at: Option<String>,
}

impl MessageRow {
    /// Available normalized metadata, or `None` when retrieval is required.
    pub fn known_view(&self) -> Option<MessageView> {
        let view: MessageView = serde_json::from_str(self.message_json.as_deref()?).ok()?;
        (view.metadata_state == "available").then_some(view)
    }
    /// Same normalized shape as API-fetched messages.
    ///
    /// When `message_json` is present it is used verbatim (so reply targets,
    /// mentions and thread metadata survive caching); otherwise a minimal
    /// view is reconstructed from the columns, with `content_kind` marked
    /// `unknown` so callers can tell the row is under-informed rather than
    /// genuinely empty.
    pub fn to_view(&self) -> MessageView {
        if let Some(view) = self.known_view() {
            return view;
        }
        MessageView {
            id: self.id.clone(),
            channel_id: self.channel_id.clone(),
            guild_id: self.guild_id.clone(),
            author: AuthorView {
                id: self.author_id.clone().unwrap_or_default(),
                name: self
                    .author_name
                    .clone()
                    .filter(|n| !n.is_empty())
                    .or_else(|| self.author_id.clone())
                    .unwrap_or_default(),
            },
            timestamp: self.timestamp.clone(),
            edited_timestamp: self.edited_timestamp.clone(),
            message_type: None,
            content: self.content.clone(),
            content_kind: if self.content.trim().is_empty() {
                "unknown".to_string()
            } else {
                "text".to_string()
            },
            metadata_state: "requires_refetch".to_string(),
            mentions: Vec::new(),
            mention_roles: Vec::new(),
            mention_everyone: None,
            reply_to: None,
            thread: None,
            message_snapshots: Vec::new(),
            attachments: Vec::<AttachmentView>::new(),
            embeds: Vec::new(),
            reactions: Vec::new(),
            pinned: None,
            flags: None,
            webhook_id: None,
        }
    }
}

/// Confirmed-coverage marker for one message ID range within a channel.
///
/// The coverage table records *what we know we have*: pages of messages that
/// were fetched contiguously from Discord. Ranges are merged per channel so a
/// resumable cursor can always be derived, and gaps (ids we never fetched)
/// are visible as holes between ranges.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CoverageRange {
    pub channel_id: String,
    /// Inclusive lowest message id in this confirmed range.
    pub from_id: String,
    /// Inclusive highest message id in this confirmed range.
    pub to_id: String,
}

/// Cached evidence of a channel's server association.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelGuild {
    Unknown,
    NoGuild,
    Guild(String),
}

impl ChannelGuild {
    /// The known guild ID, if this evidence identifies one.
    pub fn id(&self) -> Option<&str> {
        match self {
            Self::Guild(id) => Some(id),
            _ => None,
        }
    }
}

/// One consistent cache observation of a channel and its retrieval evidence.
#[derive(Debug)]
pub struct ChannelSnapshot {
    pub kind: Option<u8>,
    pub guild: ChannelGuild,
    pub messages: Vec<MessageRow>,
    pub coverage: Vec<CoverageRange>,
}

/// Per-channel sync cursor and last-observed activity.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ChannelSyncRow {
    pub channel_id: String,
    /// Highest message id we have confirmed for this channel (the resume
    /// point for `messages_after` / `sync_changes`).
    pub last_synced_message_id: Option<String>,
    /// Lowest message id we have confirmed (backfill progress).
    pub oldest_synced_message_id: Option<String>,
    /// Snowflake `last_message_id` Discord reported at the last channel listing.
    pub last_message_id: Option<String>,
    /// ISO-8601 timestamp of the newest message we hold, when known.
    pub last_activity_at: Option<String>,
    /// ISO-8601 wall-clock of our last successful fetch for this channel.
    pub last_fetched_at: Option<String>,
    /// `complete` when we have fetched to the channel's start (no gaps below
    /// `oldest_synced_message_id`), `partial` otherwise.
    pub backfill: String,
    /// Last successful channel-list metadata observation.
    pub metadata_fetched_at: Option<String>,
    /// Last attempted history request, independent of its outcome.
    pub body_fetch_attempted_at: Option<String>,
    /// Last successfully persisted history page, including an empty page.
    pub body_last_success_at: Option<String>,
}

/// Scoped totals over cached targets; these do not establish account-wide discovery.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct SyncStatusSummary {
    pub known_channels: u64,
    pub message_count: u64,
    pub deletion_count: u64,
    pub synced: u64,
    pub unfetched: u64,
    pub metadata_fetched: u64,
    pub history_complete: u64,
}

/// Retained messages of a scope whose metadata still needs retrieval.
///
/// The check scans message JSON in bounded chunks under a time budget. When the
/// budget runs out `truncated` is set and `pending` is a lower bound over the
/// `messages_checked` messages scanned so far. Exhausting the handle's own
/// limit is an error, not a truncated result.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct PendingMetadataCheck {
    pub pending: u64,
    pub messages_checked: u64,
    pub channels_checked: u64,
    pub channels_total: u64,
    pub truncated: bool,
}

/// Bounded retained read-state target IDs and the source membership used to select them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReadStateTargetPage {
    pub target_basis: String,
    pub total: u64,
    pub channel_ids: Vec<String>,
}

const SYNC_STATUS_TARGETS: &str = "WITH known(channel_id) AS (
    SELECT id FROM channels UNION SELECT DISTINCT channel_id FROM messages INDEXED BY messages_channel_idx UNION SELECT channel_id FROM channel_sync
), scoped AS (
    SELECT k.channel_id FROM known k LEFT JOIN channels c ON c.id=k.channel_id
    WHERE (?1 IS NULL OR c.guild_id=?1 OR (c.id IS NULL AND EXISTS (
        SELECT 1 FROM messages m WHERE m.channel_id=k.channel_id AND m.guild_id=?1)))
      AND (?2 IS NULL OR k.channel_id=?2)
)";

/// One cached role (for resolving role mentions and member role names).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleRow {
    pub id: String,
    pub guild_id: Option<String>,
    pub name: Option<String>,
}

/// A search hit from the local cache.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
    pub message: MessageRow,
    /// Higher is better. Derived from SQLite FTS5 `bm25()`.
    pub relevance: f64,
}

/// SQLite-backed cache.
///
/// File databases run in WAL mode with one writer connection and a small pool
/// of read-only connections, so long reads and writes do not serialize behind
/// each other. In-memory databases share their single connection.
pub struct Store {
    conn: Arc<Mutex<Connection>>,
    writer_waiters: Arc<WriterWaiters>,
    readers: Arc<Readers>,
    limit: AccessLimit,
}

/// Read-only connections opened beside the writer of a file database.
const READERS: usize = 2;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS guilds (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channels (
    id TEXT PRIMARY KEY,
    guild_id TEXT,
    name TEXT,
    kind INTEGER NOT NULL,
    parent_id TEXT,
    topic TEXT,
    last_message_id TEXT
);

CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    username TEXT,
    global_name TEXT
);

CREATE TABLE IF NOT EXISTS roles (
    id TEXT PRIMARY KEY,
    guild_id TEXT,
    name TEXT
);

CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    channel_id TEXT NOT NULL,
    guild_id TEXT,
    author_id TEXT,
    timestamp TEXT NOT NULL,
    edited_timestamp TEXT,
    content TEXT NOT NULL,
    message_json TEXT,
    fetched_at TEXT
);

CREATE INDEX IF NOT EXISTS messages_channel_idx
    ON messages (channel_id, CAST(id AS INTEGER));
CREATE INDEX IF NOT EXISTS messages_author_idx
    ON messages (author_id);
CREATE INDEX IF NOT EXISTS messages_timestamp_idx
    ON messages (timestamp);
CREATE INDEX IF NOT EXISTS messages_recent_idx
    ON messages (substr('00000000000000000000'||id,-20));
CREATE INDEX IF NOT EXISTS messages_guild_recent_idx
    ON messages (guild_id,substr('00000000000000000000'||id,-20));
CREATE INDEX IF NOT EXISTS messages_channel_recent_idx
    ON messages (channel_id,substr('00000000000000000000'||id,-20));

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    message_id UNINDEXED,
    content,
    tokenize = 'trigram'
);

-- Confirmed coverage of message-id space per channel.
CREATE TABLE IF NOT EXISTS coverage (
    channel_id TEXT NOT NULL,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    PRIMARY KEY (channel_id, from_id)
);

-- Per-channel sync cursor / activity.
CREATE TABLE IF NOT EXISTS channel_sync (
    channel_id TEXT PRIMARY KEY,
    last_synced_message_id TEXT,
    oldest_synced_message_id TEXT,
    last_message_id TEXT,
    last_activity_at TEXT,
    last_fetched_at TEXT,
    metadata_fetched_at TEXT,
    body_fetch_attempted_at TEXT,
    body_last_success_at TEXT,
    backfill TEXT NOT NULL DEFAULT 'partial'
);

-- Tombstones for deletions observed during differential sync.
CREATE TABLE IF NOT EXISTS deleted_messages (
    id TEXT PRIMARY KEY,
    channel_id TEXT,
    observed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS account_inventory (
    generation TEXT PRIMARY KEY,
    account_user_id TEXT NOT NULL,
    started_at TEXT NOT NULL,
    refreshed_at TEXT,
    status TEXT NOT NULL,
    discovery_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS account_inventory_user ON account_inventory(account_user_id,started_at);
CREATE TABLE IF NOT EXISTS account_targets (
    account_user_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    guild_id TEXT,
    parent_id TEXT,
    kind INTEGER NOT NULL,
    generation TEXT NOT NULL,
    first_discovered_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    last_attempt_at TEXT,
    attempt_sequence INTEGER NOT NULL DEFAULT 0,
    last_checked_at TEXT,
    next_check_at TEXT,
    backfill_before TEXT,
    increment_after TEXT,
    history_status TEXT NOT NULL DEFAULT 'unfetched',
    next_direction TEXT NOT NULL DEFAULT 'backfill',
    last_error_json TEXT,
    PRIMARY KEY(account_user_id,channel_id)
);
CREATE INDEX IF NOT EXISTS account_targets_fair ON account_targets(account_user_id,last_attempt_at,channel_id);
CREATE TABLE IF NOT EXISTS account_sync_jobs (
    job_id TEXT PRIMARY KEY,
    account_user_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    progress_json TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS inbox_workflow (
    account_user_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    workflow_json TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY(account_user_id,channel_id,message_id)
);
CREATE TABLE IF NOT EXISTS account_discovery_checkpoints (
    account_user_id TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    state_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(account_user_id,scope_key)
);
CREATE TABLE IF NOT EXISTS gateway_identifies (
    identified_at TEXT NOT NULL,
    stable INTEGER NOT NULL DEFAULT 0,
    ready INTEGER NOT NULL DEFAULT 0,
    waived INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS gateway_holds (
    hold TEXT PRIMARY KEY,
    token_fingerprint TEXT,
    recorded_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS gateway_read_states (
    account_user_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    row_json TEXT NOT NULL,
    PRIMARY KEY(account_user_id,channel_id)
);
CREATE INDEX IF NOT EXISTS gateway_identifies_at ON gateway_identifies(identified_at);
CREATE TABLE IF NOT EXISTS gateway_sessions (
    account_user_id TEXT PRIMARY KEY,
    record_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS gateway_channel_activity (
    account_user_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    last_message_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    PRIMARY KEY(account_user_id,channel_id)
);
CREATE TABLE IF NOT EXISTS account_exclusions (
    account_user_id TEXT NOT NULL,
    id_kind TEXT NOT NULL,
    id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(account_user_id,id_kind,id)
);
CREATE TABLE IF NOT EXISTS account_gaps (
    gap_id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_user_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    layer TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    resolved_at TEXT,
    last_success_at TEXT,
    last_success_cursor TEXT,
    error_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS account_gaps_scope ON account_gaps(account_user_id,channel_id,gap_id);
CREATE TABLE IF NOT EXISTS notification_outbox (
    account_user_id TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    material_version TEXT NOT NULL,
    notification_kind TEXT NOT NULL,
    entry_json TEXT NOT NULL,
    PRIMARY KEY(account_user_id,channel_id,message_id,material_version,notification_kind)
);
CREATE TABLE IF NOT EXISTS member_observations (
    account_user_id TEXT NOT NULL,
    guild_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    roles_json TEXT NOT NULL,
    PRIMARY KEY(account_user_id,guild_id)
);
CREATE TABLE IF NOT EXISTS account_observations (
    account_user_id TEXT PRIMARY KEY,
    observed_at TEXT NOT NULL,
    observation_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS inbox_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    account_user_id TEXT NOT NULL,
    query_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    response_json TEXT NOT NULL
);

-- Named server-side search cursors (resumable paging).
CREATE TABLE IF NOT EXISTS search_cursors (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    query TEXT NOT NULL,
    offset_value INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
"#;

impl Store {
    /// Open (creating if needed) the cache database at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let migration_failed = |source| StoreError::Migration {
            database: path.display().to_string(),
            source: Box::new(source),
        };
        let mut conn = Connection::open(path)?;
        crate::migration::migrate(&mut conn, SCHEMA).map_err(migration_failed)?;
        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(StoreError::Schema(format!(
                "cache database refused WAL journal mode (got {mode})"
            )));
        }
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        Ok(Self::with_connections(conn, Readers::open(path, READERS)?))
    }

    /// Open an existing database already at the current schema, for
    /// operator tools: it never creates, migrates or backs up the file.
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let conn = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        crate::migration::require_current(&conn, SCHEMA)?;
        Ok(Self::with_connections(conn, Readers::none()))
    }

    /// In-memory database, used by tests.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let mut conn = Connection::open_in_memory()?;
        crate::migration::migrate(&mut conn, SCHEMA)?;
        Ok(Self::with_connections(conn, Readers::none()))
    }

    fn with_connections(writer: Connection, readers: Readers) -> Self {
        Self {
            conn: Arc::new(Mutex::new(writer)),
            writer_waiters: Arc::default(),
            readers: Arc::new(readers),
            limit: AccessLimit::default(),
        }
    }

    /// A handle to the same database whose cache work stops at `limit`.
    ///
    /// Reads through the handle are interrupted once the limit is exceeded and
    /// waits for a busy connection give up with `CACHE_BUSY`; a write commits
    /// only within the limit and rolls back otherwise. The handle owns no
    /// borrow of `self`, so it can be moved onto a blocking thread.
    pub fn bounded(&self, limit: AccessLimit) -> Store {
        Self {
            conn: Arc::clone(&self.conn),
            writer_waiters: Arc::clone(&self.writer_waiters),
            readers: Arc::clone(&self.readers),
            limit,
        }
    }

    /// The limit applied to this handle's cache work.
    pub fn limit(&self) -> &AccessLimit {
        &self.limit
    }

    /// A connection for read-only queries, waiting up to this handle's limit.
    pub(crate) fn reader(&self) -> Result<ReadGuard<'_>, StoreError> {
        self.reader_within(&self.limit)
    }

    /// A read connection bounded by `limit` instead of this handle's limit.
    pub(crate) fn reader_within(&self, limit: &AccessLimit) -> Result<ReadGuard<'_>, StoreError> {
        ReadGuard::acquire(
            &self.readers,
            &self.conn,
            &self.writer_waiters,
            limit,
            Wait::UpToLimit,
        )
    }

    /// Test support: lease one read connection until the returned guard drops.
    #[cfg(feature = "test-support")]
    pub fn lease_reader_for_test(&self) -> Result<impl Sized + '_, StoreError> {
        self.reader()
    }

    /// Test support: run `sql` on the writer connection, e.g. to make writes fail.
    #[cfg(feature = "test-support")]
    pub fn execute_batch_for_test(&self, sql: &str) -> Result<(), StoreError> {
        Ok(self.writer()?.execute_batch(sql)?)
    }

    /// A read connection only if one is idle right now, else `CACHE_BUSY`.
    pub(crate) fn try_reader(&self) -> Result<ReadGuard<'_>, StoreError> {
        ReadGuard::acquire(
            &self.readers,
            &self.conn,
            &self.writer_waiters,
            &self.limit,
            Wait::Never,
        )
    }

    /// The writer connection, waiting up to this handle's limit.
    pub(crate) fn writer(&self) -> Result<WriteGuard<'_>, StoreError> {
        WriteGuard::acquire(&self.conn, &self.writer_waiters, &self.limit)
    }

    pub fn upsert_guild(&self, guild: &Guild) -> Result<(), StoreError> {
        upsert_guild_row(&*self.writer()?, guild)
    }

    /// Upsert `guilds` in one transaction, returning each guild's outcome.
    ///
    /// A guild rejected by a constraint is skipped and reported in its slot;
    /// the others still commit. Any other failure, including a refused commit,
    /// is returned as the outer error and nothing is saved.
    pub fn upsert_guilds(
        &self,
        guilds: &[Guild],
    ) -> Result<Vec<Result<(), StoreError>>, StoreError> {
        let mut conn = self.writer()?;
        let mut tx = conn.transaction()?;
        let mut outcomes = Vec::with_capacity(guilds.len());
        for guild in guilds {
            let item = tx.savepoint()?;
            match upsert_guild_row(&item, guild) {
                Ok(()) => {
                    item.commit()?;
                    outcomes.push(Ok(()));
                }
                Err(StoreError::Sqlite(error))
                    if error.sqlite_error_code()
                        == Some(rusqlite::ErrorCode::ConstraintViolation)
                        && !item.is_autocommit() =>
                {
                    item.finish()?;
                    outcomes.push(Err(StoreError::Sqlite(error)));
                }
                Err(error) => return Err(error),
            }
        }
        tx.commit()?;
        Ok(outcomes)
    }

    pub fn upsert_channel(&self, channel: &Channel) -> Result<(), StoreError> {
        let mut conn = self.writer()?;
        let tx = conn.transaction()?;
        persist_channel(&tx, channel)?;
        tx.commit()?;
        Ok(())
    }

    /// Cache one role (id -> name) so role mentions can be resolved by name.
    pub fn upsert_role(&self, guild_id: Option<&str>, role: &Role) -> Result<(), StoreError> {
        let conn = self.writer()?;
        conn.execute(
            "INSERT INTO roles (id, guild_id, name) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET
                guild_id = COALESCE(excluded.guild_id, roles.guild_id),
                name = COALESCE(excluded.name, roles.name)",
            params![role.id, guild_id, role.name],
        )?;
        Ok(())
    }

    /// Resolve a role id to its cached name, if known.
    pub fn role_name(&self, role_id: &str) -> Result<Option<String>, StoreError> {
        let conn = self.reader()?;
        let name: Option<Option<String>> = conn
            .query_row(
                "SELECT name FROM roles WHERE id = ?1",
                params![role_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(name.flatten())
    }

    pub fn upsert_user(&self, user: &User) -> Result<(), StoreError> {
        let conn = self.writer()?;
        conn.execute(
            "INSERT INTO users (id, username, global_name) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET
                username = COALESCE(excluded.username, users.username),
                global_name = COALESCE(excluded.global_name, users.global_name)",
            params![user.id, user.username, user.global_name],
        )?;
        Ok(())
    }

    /// Cache one message (and its author) and keep the FTS index in sync.
    ///
    /// Synchronization happens in application code: the message row and its
    /// FTS row are written in the same transaction, and the FTS row is
    /// replaced when a message is re-fetched after an edit.
    pub fn insert_message(&self, message: &Message) -> Result<(), StoreError> {
        self.insert_message_at(message, &now_iso())
    }

    /// Insert with an explicit fetch timestamp (used by tests and by the
    /// daemon's observed-at bookkeeping).
    pub fn insert_message_at(&self, message: &Message, fetched_at: &str) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        persist_message(&tx, message, fetched_at)?;
        tx.commit()?;
        Ok(())
    }

    pub fn insert_messages(&self, messages: &[Message]) -> Result<(), StoreError> {
        for message in messages {
            self.insert_message(message)?;
        }
        Ok(())
    }

    pub fn guilds(&self) -> Result<Vec<GuildView>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare("SELECT id, name FROM guilds ORDER BY CAST(id AS INTEGER)")?;
        let rows = stmt
            .query_map([], |row| {
                Ok(GuildView {
                    id: row.get(0)?,
                    name: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn channels(&self, guild_id: &str) -> Result<Vec<ChannelView>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare(
            "SELECT id, guild_id, name, kind, parent_id, topic, last_message_id
             FROM channels WHERE guild_id = ?1
             ORDER BY
                CASE WHEN parent_id IS NULL THEN 0 ELSE 1 END,
                COALESCE(parent_id, id),
                kind,
                name",
        )?;
        let rows = stmt
            .query_map(params![guild_id], |row| {
                Ok(ChannelView {
                    id: row.get(0)?,
                    guild_id: row.get(1)?,
                    name: row.get(2)?,
                    kind: row.get(3)?,
                    parent_id: row.get(4)?,
                    topic: row.get(5)?,
                    last_message_id: row.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn get_message(&self, message_id: &str) -> Result<Option<MessageRow>, StoreError> {
        let conn = self.reader()?;
        let row = conn
            .query_row(
                "SELECT m.id, m.channel_id, m.guild_id, m.author_id, m.timestamp,
                        m.edited_timestamp, m.content, u.username, u.global_name,
                        m.message_json, m.fetched_at
                 FROM messages m
                 LEFT JOIN users u ON u.id = m.author_id
                 WHERE m.id = ?1",
                params![message_id],
                row_to_message,
            )
            .optional()?;
        Ok(row)
    }

    /// Messages of a channel, newest first, optionally paged with `before` /
    /// `after` message snowflakes. Message ordering uses the numeric value of
    /// the snowflake, which matches Discord's chronological order.
    pub fn channel_messages(
        &self,
        channel_id: &str,
        limit: u32,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Result<Vec<MessageRow>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare(&channel_page_sql(before.is_some(), after.is_some()))?;
        let rows = stmt
            .query_map(params![channel_id, before, after, limit], row_to_message)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Observe retained messages, guild association and coverage in one read transaction.
    pub fn channel_snapshot(&self, channel_id: &str) -> Result<ChannelSnapshot, StoreError> {
        let conn = self.reader()?;
        let tx: &Connection = &conn;
        let association = tx
            .query_row(
                "SELECT guild_id,kind FROM channels WHERE id=?1",
                params![channel_id],
                |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, u8>(1)?)),
            )
            .optional()?;
        let kind = association.as_ref().map(|(_, kind)| *kind);
        let guild = match association {
            Some((Some(id), _)) => ChannelGuild::Guild(id),
            Some((None, 1 | 3)) => ChannelGuild::NoGuild,
            _ => ChannelGuild::Unknown,
        };
        let messages = {
            let mut stmt = tx.prepare(
                "SELECT m.id,m.channel_id,m.guild_id,m.author_id,m.timestamp,
                m.edited_timestamp,m.content,u.username,u.global_name,m.message_json,m.fetched_at
                FROM messages m LEFT JOIN users u ON u.id=m.author_id
                WHERE m.channel_id=?1 ORDER BY CAST(m.id AS INTEGER) DESC",
            )?;
            let rows = stmt
                .query_map(params![channel_id], row_to_message)?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        let coverage = {
            let mut stmt=tx.prepare("SELECT from_id,to_id FROM coverage WHERE channel_id=?1 ORDER BY CAST(from_id AS INTEGER)")?;
            let rows = stmt
                .query_map(params![channel_id], |row| {
                    Ok(CoverageRange {
                        channel_id: channel_id.to_owned(),
                        from_id: row.get(0)?,
                        to_id: row.get(1)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        Ok(ChannelSnapshot {
            kind,
            guild,
            messages,
            coverage,
        })
    }

    /// Full-text search over cached messages.
    pub fn search(&self, query: &SearchQuery) -> Result<Vec<SearchHit>, StoreError> {
        let conn = self.reader()?;
        search::search(&conn, query)
    }

    pub fn message_count(&self) -> Result<u64, StoreError> {
        let conn = self.reader()?;
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?;
        Ok(count.max(0) as u64)
    }

    /// Schema version of this verified cache database.
    pub fn schema_version(&self) -> Result<u32, StoreError> {
        let conn = self.reader()?;
        Ok(conn.pragma_query_value(None, "user_version", |row| row.get(0))?)
    }

    /// Number of retained messages whose metadata still needs retrieval.
    pub fn messages_requiring_refetch(&self) -> Result<u64, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare("SELECT message_json FROM messages")?;
        let mut rows = stmt.query([])?;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            let json: Option<String> = row.get(0)?;
            if json
                .as_deref()
                .and_then(|s| serde_json::from_str::<MessageView>(s).ok())
                .is_none_or(|v| v.metadata_state != "available")
            {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Channel IDs known from retained messages, listings, or sync state.
    pub fn cached_channel_ids(&self, guild_id: Option<&str>) -> Result<Vec<String>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT channel_id FROM (
                SELECT id AS channel_id, guild_id FROM channels
                UNION SELECT channel_id, guild_id FROM messages
                UNION SELECT channel_id, NULL AS guild_id FROM channel_sync
             ) WHERE (?1 IS NULL OR guild_id = ?1) ORDER BY channel_id",
        )?;
        let rows = stmt
            .query_map([guild_id], |row| row.get(0))?
            .collect::<Result<_, _>>()?;
        Ok(rows)
    }

    /* ------------------------- coverage & sync state ------------------------- */

    /// Record that messages `[from_id, to_id]` (inclusive) have been fetched
    /// contiguously from Discord for `channel_id`, and advance the channel's
    /// sync cursor accordingly.
    ///
    /// Coverage ranges are merged so a gap (a range we never fetched) always
    /// shows up as a hole between two rows. This is what makes
    /// `covered_from`/`covered_to` and resume cursors honest: they describe
    /// confirmed knowledge, not optimism.
    pub fn record_coverage(
        &self,
        channel_id: &str,
        from_id: &str,
        to_id: &str,
        fetched_at: &str,
        backfill_complete: bool,
    ) -> Result<(), StoreError> {
        self.record_page_coverage(
            channel_id,
            (from_id, to_id),
            (from_id, to_id),
            fetched_at,
            backfill_complete,
        )
    }

    /// The cached metadata of one channel, or `None` when the cache does not
    /// know the channel or its type.
    pub fn cached_channel(&self, channel_id: &str) -> Result<Option<Channel>, StoreError> {
        let conn = self.reader()?;
        let row = conn
            .query_row(
                "SELECT id, guild_id, name, kind, parent_id, topic, last_message_id
                 FROM channels WHERE id = ?1 AND kind IS NOT NULL",
                params![channel_id],
                |row| {
                    Ok(Channel {
                        id: row.get(0)?,
                        guild_id: row.get(1)?,
                        name: row.get(2)?,
                        kind: row.get(3)?,
                        parent_id: row.get(4)?,
                        topic: row.get(5)?,
                        last_message_id: row.get(6)?,
                        ..Channel::default()
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Resolve a cached channel's guild without implying current membership.
    pub fn channel_guild_id(&self, channel_id: &str) -> Result<Option<String>, StoreError> {
        let conn = self.reader()?;
        Ok(conn
            .query_row(
                "SELECT guild_id FROM channels WHERE id = ?1",
                params![channel_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten())
    }

    /// Distinguish server membership evidence from known DMs and unknown channels.
    pub fn channel_guild(&self, channel_id: &str) -> Result<ChannelGuild, StoreError> {
        let conn = self.reader()?;
        let row = conn
            .query_row(
                "SELECT guild_id, kind FROM channels WHERE id = ?1",
                params![channel_id],
                |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, u8>(1)?)),
            )
            .optional()?;
        Ok(match row {
            Some((Some(id), _)) => ChannelGuild::Guild(id),
            Some((None, 1 | 3)) => ChannelGuild::NoGuild,
            _ => ChannelGuild::Unknown,
        })
    }

    /// Record a queried ID interval while advancing cursors only to observed messages.
    pub fn record_page_coverage(
        &self,
        channel_id: &str,
        interval: (&str, &str),
        observed: (&str, &str),
        fetched_at: &str,
        backfill_complete: bool,
    ) -> Result<(), StoreError> {
        let (from_id, to_id) = interval;
        let (observed_from, observed_to) = observed;
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        persist_page_coverage(
            &tx,
            channel_id,
            (from_id, to_id),
            (observed_from, observed_to),
            fetched_at,
            backfill_complete,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Atomically persist a fetched history page and its observed checkpoint.
    pub fn save_body_page(
        &self,
        channel: &str,
        messages: &[Message],
        interval: Option<(&str, &str)>,
        fetched_at: &str,
        backfill_complete: bool,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        for message in messages {
            if message.channel_id != channel {
                return Err(StoreError::Data("body page channel mismatch".into()));
            }
            persist_message(&tx, message, fetched_at)?;
        }
        started_threads::record_started_threads(&tx, channel, messages, fetched_at)?;
        if let (Some(low), Some(high)) = (
            messages.iter().min_by_key(|m| snowflake_num(&m.id)),
            messages.iter().max_by_key(|m| snowflake_num(&m.id)),
        ) {
            let interval = interval.unwrap_or((&low.id, &high.id));
            let lower = interval
                .0
                .parse::<u64>()
                .map_err(|_| StoreError::Data("invalid body page lower boundary".into()))?;
            let upper = interval
                .1
                .parse::<u64>()
                .map_err(|_| StoreError::Data("invalid body page upper boundary".into()))?;
            if u128::from(lower) > snowflake_num(&low.id)
                || u128::from(upper) < snowflake_num(&high.id)
                || lower > upper
            {
                return Err(StoreError::Data(
                    "body page interval excludes observed messages".into(),
                ));
            }
            persist_page_coverage(
                &tx,
                channel,
                interval,
                (&low.id, &high.id),
                fetched_at,
                backfill_complete,
            )?;
        } else {
            tx.execute("INSERT INTO channel_sync(channel_id,body_last_success_at,last_fetched_at) VALUES(?1,?2,?2) ON CONFLICT(channel_id) DO UPDATE SET body_last_success_at=excluded.body_last_success_at,last_fetched_at=excluded.last_fetched_at", params![channel, fetched_at])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Coverage ranges for a channel, ascending.
    pub fn coverage(&self, channel_id: &str) -> Result<Vec<CoverageRange>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare(
            "SELECT channel_id, from_id, to_id FROM coverage
             WHERE channel_id = ?1 ORDER BY CAST(from_id AS INTEGER)",
        )?;
        let rows = stmt
            .query_map(params![channel_id], |row| {
                Ok(CoverageRange {
                    channel_id: row.get(0)?,
                    from_id: row.get(1)?,
                    to_id: row.get(2)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// The confirmed coverage envelope for a channel: (covered_from,
    /// covered_to, has_gaps). `None` when nothing is confirmed yet.
    pub fn coverage_envelope(
        &self,
        channel_id: &str,
    ) -> Result<Option<(String, String, bool)>, StoreError> {
        let ranges = self.coverage(channel_id)?;
        if ranges.is_empty() {
            return Ok(None);
        }
        let from = ranges[0].from_id.clone();
        let to = ranges[ranges.len() - 1].to_id.clone();
        let has_gaps = ranges.len() > 1;
        Ok(Some((from, to, has_gaps)))
    }

    /// Upsert per-channel sync metadata (last_message_id observed from the
    /// channel listing, last_activity_at, last_fetched_at).
    pub fn record_channel_sync(
        &self,
        channel_id: &str,
        last_message_id: Option<&str>,
        last_activity_at: Option<&str>,
        last_fetched_at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        conn.execute(
            "INSERT INTO channel_sync
                (channel_id, last_message_id, last_activity_at, last_fetched_at, metadata_fetched_at, backfill)
             VALUES (?1, ?2, ?3, ?4, ?4, 'partial')
             ON CONFLICT(channel_id) DO UPDATE SET
                last_message_id = COALESCE(excluded.last_message_id, channel_sync.last_message_id),
                last_activity_at = COALESCE(excluded.last_activity_at, channel_sync.last_activity_at),
                metadata_fetched_at = excluded.metadata_fetched_at,
                last_fetched_at = COALESCE(excluded.last_fetched_at, channel_sync.last_fetched_at)",
            params![channel_id, last_message_id, last_activity_at, last_fetched_at],
        )?;
        Ok(())
    }

    /// Record a history request attempt without modifying its successful checkpoint.
    pub fn record_body_fetch_attempt(&self, channel: &str, at: &str) -> Result<(), StoreError> {
        self.writer()?.execute("INSERT INTO channel_sync(channel_id,body_fetch_attempted_at) VALUES(?1,?2) ON CONFLICT(channel_id) DO UPDATE SET body_fetch_attempted_at=excluded.body_fetch_attempted_at", params![channel, at])?;
        Ok(())
    }

    /// Record a successful history page without inventing a message cursor for an empty page.
    pub fn record_body_fetch_success(&self, channel: &str, at: &str) -> Result<(), StoreError> {
        self.writer()?.execute("INSERT INTO channel_sync(channel_id,body_last_success_at,last_fetched_at) VALUES(?1,?2,?2) ON CONFLICT(channel_id) DO UPDATE SET body_last_success_at=excluded.body_last_success_at,last_fetched_at=excluded.last_fetched_at", params![channel, at])?;
        Ok(())
    }

    /// Mark a channel's backfill as complete (we have fetched to the channel's
    /// beginning; there is no unknown history below `oldest_synced_message_id`).
    pub fn mark_backfill_complete(
        &self,
        channel_id: &str,
        fetched_at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        conn.execute(
            "INSERT INTO channel_sync (channel_id, backfill, last_fetched_at)
             VALUES (?1, 'complete', ?2)
             ON CONFLICT(channel_id) DO UPDATE SET
                backfill = 'complete',
                last_fetched_at = COALESCE(excluded.last_fetched_at, channel_sync.last_fetched_at)",
            params![channel_id, fetched_at],
        )?;
        Ok(())
    }

    /// The per-channel sync cursor row, if any.
    pub fn channel_sync(&self, channel_id: &str) -> Result<Option<ChannelSyncRow>, StoreError> {
        let conn = self.reader()?;
        let row = conn
            .query_row(
                "SELECT channel_id, last_synced_message_id, oldest_synced_message_id,
                        last_message_id, last_activity_at, last_fetched_at, backfill,
                        metadata_fetched_at, body_fetch_attempted_at, body_last_success_at
                 FROM channel_sync WHERE channel_id = ?1",
                params![channel_id],
                row_to_channel_sync,
            )
            .optional()?;
        Ok(row)
    }

    /// Page retained account IDs without loading target records or message/read-state bodies.
    pub fn read_state_target_page(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<ReadStateTargetPage, StoreError> {
        self.read_state_target_selection(user, guild, channel, after, i64::from(limit.min(100) + 1))
    }

    /// Freeze all retained target IDs for internal immutable snapshot construction.
    pub fn read_state_target_snapshot(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
    ) -> Result<ReadStateTargetPage, StoreError> {
        self.read_state_target_selection(user, guild, channel, None, -1)
    }

    fn read_state_target_selection(
        &self,
        user: &str,
        guild: Option<&str>,
        channel: Option<&str>,
        after: Option<&str>,
        limit: i64,
    ) -> Result<ReadStateTargetPage, StoreError> {
        let conn = self.reader()?;
        let tx: &Connection = &conn;
        let membership = format!("{SYNC_STATUS_TARGETS}, ledger AS (
            SELECT channel_id FROM account_targets
            WHERE account_user_id=?3 AND (?1 IS NULL OR guild_id=?1) AND (?2 IS NULL OR channel_id=?2)
        ), gateway AS (
            SELECT CASE WHEN entry.type='object' THEN json_extract(entry.value,'$.channel_id') ELSE NULL END AS channel_id
            FROM account_observations a, json_each(
                CASE WHEN json_valid(a.observation_json) THEN a.observation_json ELSE '{{}}' END,'$.read_states') entry
            WHERE a.account_user_id=?3 AND ?1 IS NULL AND ?2 IS NULL
            UNION SELECT channel_id FROM gateway_read_states
            WHERE account_user_id=?3 AND ?1 IS NULL AND ?2 IS NULL
        ), targets AS (
            SELECT channel_id FROM ledger
            UNION SELECT channel_id FROM gateway WHERE typeof(channel_id)='text' AND length(channel_id)>0
            UNION SELECT channel_id FROM scoped WHERE NOT EXISTS(SELECT 1 FROM ledger)
        )");
        let (total, ledger_count): (i64, i64) = tx.query_row(
            &format!(
                "{membership} SELECT (SELECT COUNT(*) FROM targets),(SELECT COUNT(*) FROM ledger)"
            ),
            params![guild, channel, user],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let channel_ids = {
            let mut stmt = tx.prepare(&format!(
                "{membership} SELECT channel_id FROM targets
                WHERE (?4 IS NULL OR channel_id>?4) ORDER BY channel_id LIMIT ?5"
            ))?;
            let ids = stmt
                .query_map(params![guild, channel, user, after, limit], |row| {
                    row.get(0)
                })?
                .collect::<Result<Vec<String>, _>>()?;
            ids
        };
        let target_basis = match (guild.is_some() || channel.is_some(), ledger_count > 0) {
            (true, true) => "account_ledger",
            (true, false) => "cached_channels",
            (false, true) => "ledger_and_gateway",
            (false, false) => "cached_channels_and_gateway",
        }
        .to_owned();
        Ok(ReadStateTargetPage {
            target_basis,
            total: total as u64,
            channel_ids,
        })
    }

    /// Count retained targets and retrieval evidence within a cached channel or guild scope.
    pub fn sync_status_summary(
        &self,
        guild: Option<&str>,
        channel: Option<&str>,
    ) -> Result<SyncStatusSummary, StoreError> {
        sync_status_counts(&*self.reader()?, guild, channel)
    }

    /// Scoped totals and the bounded pending-metadata check, read from one snapshot.
    pub fn sync_status_snapshot(
        &self,
        guild: Option<&str>,
        channel: Option<&str>,
        metadata_budget: std::time::Duration,
    ) -> Result<(SyncStatusSummary, PendingMetadataCheck), StoreError> {
        let deadline = std::time::Instant::now() + metadata_budget;
        let conn = self.reader()?;
        Ok((
            sync_status_counts(&conn, guild, channel)?,
            pending_metadata(&conn, guild, channel, deadline)?,
        ))
    }

    /// Count scoped messages requiring metadata refetch, stopping after `budget`.
    pub fn pending_metadata_check(
        &self,
        guild: Option<&str>,
        channel: Option<&str>,
        budget: std::time::Duration,
    ) -> Result<PendingMetadataCheck, StoreError> {
        let deadline = std::time::Instant::now() + budget;
        pending_metadata(&*self.reader()?, guild, channel, deadline)
    }

    /// Return at most one lookahead row beyond a bounded page in ascending channel-ID order.
    pub fn sync_status_page(
        &self,
        guild: Option<&str>,
        channel: Option<&str>,
        after_channel_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<ChannelSyncRow>, StoreError> {
        let conn = self.reader()?;
        let sql = format!("{SYNC_STATUS_TARGETS}, page AS (
                SELECT channel_id FROM scoped WHERE (?3 IS NULL OR channel_id>?3)
                ORDER BY channel_id LIMIT ?4
            ) SELECT p.channel_id,s.last_synced_message_id,s.oldest_synced_message_id,
                COALESCE(s.last_message_id,c.last_message_id,
                    (SELECT id FROM messages m WHERE m.channel_id=p.channel_id ORDER BY length(id) DESC,id DESC LIMIT 1)),
                COALESCE(s.last_activity_at,(SELECT MAX(timestamp) FROM messages m WHERE m.channel_id=p.channel_id)),
                s.last_fetched_at,COALESCE(s.backfill,'partial'),s.metadata_fetched_at,s.body_fetch_attempted_at,s.body_last_success_at
            FROM page p LEFT JOIN channels c ON c.id=p.channel_id
            LEFT JOIN channel_sync s ON s.channel_id=p.channel_id ORDER BY p.channel_id");
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(
                params![guild, channel, after_channel_id, limit.min(100) + 1],
                row_to_channel_sync,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// All per-channel sync rows (for `get_sync_status`).
    pub fn channel_sync_all(&self, limit: u32) -> Result<Vec<ChannelSyncRow>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare(
            "SELECT channel_id, last_synced_message_id, oldest_synced_message_id,
                    last_message_id, last_activity_at, last_fetched_at, backfill,
                        metadata_fetched_at, body_fetch_attempted_at, body_last_success_at
             FROM channel_sync
             ORDER BY COALESCE(last_fetched_at, '') DESC
             LIMIT ?1",
        )?;
        let rows = stmt
            .query_map(params![limit], row_to_channel_sync)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Channels whose Discord-reported `last_message_id` is newer than what we
    /// have confirmed, or that we have never fetched. This is the cheap
    /// "what changed?" probe: it costs no message fetches.
    pub fn changed_channels(
        &self,
        limit: u32,
    ) -> Result<Vec<(String, Option<String>)>, StoreError> {
        self.changed_channels_page(None, None, limit)
    }

    /// Changed channels after a descending activity/ascending channel-ID cursor.
    pub fn changed_channels_page(
        &self,
        guild_id: Option<&str>,
        cursor: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, Option<String>)>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare(
            "SELECT c.id, c.last_message_id
             FROM channels c
             LEFT JOIN channel_sync s ON s.channel_id = c.id
             WHERE c.last_message_id IS NOT NULL
               AND (?1 IS NULL OR c.guild_id = ?1)
               AND (?2 IS NULL OR CAST(c.last_message_id AS INTEGER) < CAST(?2 AS INTEGER)
                    OR (CAST(c.last_message_id AS INTEGER) = CAST(?2 AS INTEGER) AND c.id > ?3))
               AND (s.last_synced_message_id IS NULL
                    OR CAST(c.last_message_id AS INTEGER) > CAST(s.last_synced_message_id AS INTEGER))
             ORDER BY CAST(c.last_message_id AS INTEGER) DESC, c.id
             LIMIT ?4",
        )?;
        let rows = stmt
            .query_map(
                params![guild_id, cursor.map(|c| c.0), cursor.map(|c| c.1), limit],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Record a deletion observed during differential sync.
    pub fn record_deletion(
        &self,
        message_id: &str,
        channel_id: &str,
        observed_at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO deleted_messages (id, channel_id, observed_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET observed_at = excluded.observed_at",
            params![message_id, channel_id, observed_at],
        )?;
        tx.execute("DELETE FROM messages WHERE id = ?1", params![message_id])?;
        tx.execute(
            "DELETE FROM messages_fts WHERE message_id = ?1",
            params![message_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Deletion tombstones for a channel with `id > after_id`, oldest first.
    pub fn deletions_after(
        &self,
        channel_id: &str,
        after_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, String)>, StoreError> {
        let conn = self.reader()?;
        let mut stmt = conn.prepare(
            "SELECT id, observed_at FROM deleted_messages
             WHERE channel_id = ?1
               AND (?2 IS NULL OR CAST(id AS INTEGER) > CAST(?2 AS INTEGER))
             ORDER BY CAST(id AS INTEGER) ASC
             LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(params![channel_id, after_id, limit], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Remove messages of a channel that fall inside `range` (used when a
    /// differential fetch turns up a gap: the range is re-fetched fresh).
    pub fn prune_messages_in_range(
        &self,
        channel_id: &str,
        from_id: &str,
        to_id: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        tx.execute(
            "DELETE FROM messages_fts WHERE message_id IN (
                SELECT id FROM messages
                WHERE channel_id = ?1
                  AND CAST(id AS INTEGER) >= CAST(?2 AS INTEGER)
                  AND CAST(id AS INTEGER) <= CAST(?3 AS INTEGER))",
            params![channel_id, from_id, to_id],
        )?;
        tx.execute(
            "DELETE FROM messages
             WHERE channel_id = ?1
               AND CAST(id AS INTEGER) >= CAST(?2 AS INTEGER)
               AND CAST(id AS INTEGER) <= CAST(?3 AS INTEGER)",
            params![channel_id, from_id, to_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /* --------------------------- search cursors --------------------------- */

    /// Persist a named search cursor and return its handle.
    pub fn create_search_cursor(&self, query: &str, offset: u32) -> Result<i64, StoreError> {
        let conn = self.writer()?;
        conn.execute(
            "INSERT INTO search_cursors (query, offset_value, created_at) VALUES (?1, ?2, ?3)",
            params![query, offset, now_iso()],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Look up a search cursor's offset, if it exists.
    pub fn search_cursor(&self, id: i64) -> Result<Option<u32>, StoreError> {
        let conn = self.reader()?;
        let offset: Option<i64> = conn
            .query_row(
                "SELECT offset_value FROM search_cursors WHERE id = ?1",
                params![id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(offset.map(|v| v.max(0) as u32))
    }
}

fn sync_status_counts(
    conn: &Connection,
    guild: Option<&str>,
    channel: Option<&str>,
) -> Result<SyncStatusSummary, StoreError> {
    let sql = format!("{SYNC_STATUS_TARGETS}
        SELECT
            (SELECT COUNT(*) FROM scoped),
            (SELECT COUNT(*) FROM messages m JOIN scoped t ON t.channel_id=m.channel_id),
            (SELECT COUNT(*) FROM deleted_messages d JOIN scoped t ON t.channel_id=d.channel_id),
            (SELECT COUNT(*) FROM scoped t JOIN channel_sync s ON s.channel_id=t.channel_id WHERE s.body_last_success_at IS NOT NULL),
            (SELECT COUNT(*) FROM scoped t JOIN channel_sync s ON s.channel_id=t.channel_id WHERE s.metadata_fetched_at IS NOT NULL),
            (SELECT COUNT(*) FROM scoped t JOIN channel_sync s ON s.channel_id=t.channel_id WHERE s.body_last_success_at IS NOT NULL AND s.backfill='complete')");
    let (known_channels, message_count, deletion_count, synced, metadata_fetched, history_complete) =
        conn.query_row(&sql, params![guild, channel], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })?;
    Ok(SyncStatusSummary {
        known_channels: known_channels as u64,
        message_count: message_count as u64,
        deletion_count: deletion_count as u64,
        synced: synced as u64,
        unfetched: (known_channels - synced) as u64,
        metadata_fetched: metadata_fetched as u64,
        history_complete: history_complete as u64,
    })
}

/// Pending-metadata count over 5,000-message keyset chunks; once `deadline`
/// passes between chunks the result is a truncated lower bound.
fn pending_metadata(
    conn: &Connection,
    guild: Option<&str>,
    channel: Option<&str>,
    deadline: std::time::Instant,
) -> Result<PendingMetadataCheck, StoreError> {
    const CHUNK: i64 = 5_000;
    let mut result = PendingMetadataCheck {
        pending: 0,
        messages_checked: 0,
        channels_checked: 0,
        channels_total: 0,
        truncated: true,
    };
    let channels = conn
        .prepare(&format!(
            "{SYNC_STATUS_TARGETS} SELECT channel_id FROM scoped ORDER BY channel_id"
        ))?
        .query_map(params![guild, channel], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    result.channels_total = channels.len() as u64;
    let mut chunk = conn.prepare(
        "WITH chunk AS (
            SELECT CAST(m.id AS INTEGER) AS k, m.rowid AS r,
                CASE WHEN json_valid(m.message_json) THEN
                    COALESCE(json_extract(m.message_json,'$.metadata_state'),'requires_refetch')!='available'
                ELSE 1 END AS pending
            FROM messages m INDEXED BY messages_channel_idx
            WHERE m.channel_id=?1 AND CAST(m.id AS INTEGER)>=?2
              AND (CAST(m.id AS INTEGER), m.rowid) > (?2, ?3)
            ORDER BY CAST(m.id AS INTEGER), m.rowid LIMIT ?4
        ), last AS (SELECT k, r FROM chunk ORDER BY k DESC, r DESC LIMIT 1)
        SELECT (SELECT COUNT(*) FROM chunk), (SELECT COALESCE(SUM(pending),0) FROM chunk),
            (SELECT k FROM last), (SELECT r FROM last)",
    )?;
    for channel_id in &channels {
        let mut after = (i64::MIN, i64::MIN);
        loop {
            if std::time::Instant::now() >= deadline {
                return Ok(result);
            }
            let (rows, pending, key, rowid): (i64, i64, Option<i64>, Option<i64>) = chunk
                .query_row(params![channel_id, after.0, after.1, CHUNK], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?;
            result.messages_checked += rows as u64;
            result.pending += pending as u64;
            match (key, rowid) {
                (Some(key), Some(rowid)) if rows == CHUNK => after = (key, rowid),
                _ => break,
            }
        }
        result.channels_checked += 1;
    }
    result.truncated = false;
    Ok(result)
}

pub(crate) fn row_to_message(row: &rusqlite::Row<'_>) -> rusqlite::Result<MessageRow> {
    Ok(MessageRow {
        id: row.get(0)?,
        channel_id: row.get(1)?,
        guild_id: row.get(2)?,
        author_id: row.get(3)?,
        timestamp: row.get(4)?,
        edited_timestamp: row.get(5)?,
        content: row.get(6)?,
        author_name: {
            let global: Option<String> = row.get(8)?;
            let username: Option<String> = row.get(7)?;
            global.or(username)
        },
        message_json: row.get(9)?,
        fetched_at: row.get(10)?,
    })
}

fn upsert_guild_row(conn: &Connection, guild: &Guild) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO guilds (id, name) VALUES (?1, ?2)
         ON CONFLICT(id) DO UPDATE SET name = excluded.name",
        params![guild.id, guild.name.clone().unwrap_or_default()],
    )?;
    Ok(())
}

/// Upsert one channel row and give its guild to cached messages that lack one.
fn persist_channel(conn: &Connection, channel: &Channel) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO channels (id, guild_id, name, kind, parent_id, topic, last_message_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(id) DO UPDATE SET
            guild_id = COALESCE(excluded.guild_id, channels.guild_id),
            name = COALESCE(excluded.name, channels.name),
            kind = excluded.kind,
            parent_id = COALESCE(excluded.parent_id, channels.parent_id),
            topic = COALESCE(excluded.topic, channels.topic),
            last_message_id = COALESCE(excluded.last_message_id, channels.last_message_id)",
        params![
            channel.id,
            channel.guild_id,
            channel.name,
            channel.kind,
            channel.parent_id,
            channel.topic,
            channel.last_message_id,
        ],
    )?;
    conn.execute(
        "UPDATE messages SET guild_id=(SELECT guild_id FROM channels WHERE id=?1)
         WHERE channel_id=?1 AND guild_id IS NULL
           AND EXISTS(SELECT 1 FROM channels WHERE id=?1 AND guild_id IS NOT NULL)",
        [&channel.id],
    )?;
    Ok(())
}

fn persist_message(
    conn: &Connection,
    message: &Message,
    fetched_at: &str,
) -> Result<(), StoreError> {
    let mut view = MessageView::from(message);
    if view.guild_id.is_none() {
        view.guild_id = conn
            .query_row(
                "SELECT guild_id FROM messages WHERE id = ?1 AND channel_id = ?2",
                params![message.id, message.channel_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten();
        if view.guild_id.is_none() {
            view.guild_id = conn
                .query_row(
                    "SELECT guild_id FROM channels WHERE id = ?1",
                    params![message.channel_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten();
        }
    }
    let message_json = serde_json::to_string(&view)
        .map_err(|e| StoreError::Search(format!("cannot serialize message view: {e}")))?;
    conn.execute(
        "INSERT INTO messages
            (id, channel_id, guild_id, author_id, timestamp, edited_timestamp, content,
             message_json, fetched_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(id) DO UPDATE SET
            channel_id = excluded.channel_id,
            guild_id = excluded.guild_id,
            author_id = excluded.author_id,
            timestamp = excluded.timestamp,
            edited_timestamp = excluded.edited_timestamp,
            content = excluded.content,
            message_json = excluded.message_json,
            fetched_at = excluded.fetched_at",
        params![
            message.id,
            message.channel_id,
            view.guild_id,
            message.author.as_ref().map(|a| a.id.clone()),
            message.timestamp,
            message.edited_timestamp,
            message.content,
            message_json,
            fetched_at,
        ],
    )?;
    conn.execute(
        "DELETE FROM messages_fts WHERE message_id = ?1",
        params![message.id],
    )?;
    conn.execute(
        "INSERT INTO messages_fts (message_id, content) VALUES (?1, ?2)",
        params![message.id, message.content],
    )?;
    if let Some(author) = &message.author {
        conn.execute(
            "INSERT INTO users (id, username, global_name) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET
                username = COALESCE(excluded.username, users.username),
                global_name = COALESCE(excluded.global_name, users.global_name)",
            params![author.id, author.username, author.global_name],
        )?;
    }
    Ok(())
}
/// Merge overlapping or adjacent coverage ranges for one channel.
/// One channel page newest first; each present bound is a direct range condition
/// on `messages_channel_idx`, so deep pages seek instead of scanning the channel.
/// Absent bounds leave `?2`/`?3` unreferenced, which SQLite still accepts as bindings.
fn channel_page_sql(before: bool, after: bool) -> String {
    let mut sql = String::from(
        "SELECT m.id, m.channel_id, m.guild_id, m.author_id, m.timestamp,
                m.edited_timestamp, m.content, u.username, u.global_name,
                m.message_json, m.fetched_at
         FROM messages m
         LEFT JOIN users u ON u.id = m.author_id
         WHERE m.channel_id = ?1",
    );
    if before {
        sql.push_str(" AND CAST(m.id AS INTEGER) < CAST(?2 AS INTEGER)");
    }
    if after {
        sql.push_str(" AND CAST(m.id AS INTEGER) > CAST(?3 AS INTEGER)");
    }
    sql.push_str(" ORDER BY CAST(m.id AS INTEGER) DESC LIMIT ?4");
    sql
}

fn merge_coverage(conn: &rusqlite::Connection, channel_id: &str) -> Result<(), StoreError> {
    let mut stmt = conn.prepare(
        "SELECT from_id, to_id FROM coverage
         WHERE channel_id = ?1 ORDER BY CAST(from_id AS INTEGER)",
    )?;
    let rows: Vec<(String, String)> = stmt
        .query_map(params![channel_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    drop(stmt);

    if rows.len() <= 1 {
        return Ok(());
    }

    let mut merged: Vec<(String, String)> = Vec::new();
    for (from, to) in rows {
        match merged.last_mut() {
            Some(last) if snowflake_num(&from) <= snowflake_num(&last.1).saturating_add(1) => {
                if snowflake_num(&to) > snowflake_num(&last.1) {
                    last.1 = to;
                }
            }
            _ => merged.push((from, to)),
        }
    }

    conn.execute(
        "DELETE FROM coverage WHERE channel_id = ?1",
        params![channel_id],
    )?;
    for (from, to) in merged {
        conn.execute(
            "INSERT INTO coverage (channel_id, from_id, to_id) VALUES (?1, ?2, ?3)",
            params![channel_id, from, to],
        )?;
    }
    Ok(())
}

/// Numeric snowflake value, saturating at 0 for malformed ids.
fn snowflake_num(id: &str) -> u128 {
    id.parse::<u128>().unwrap_or(0)
}

fn max_id(a: Option<&str>, b: &str) -> Option<String> {
    match a {
        Some(a) if snowflake_num(a) >= snowflake_num(b) => Some(a.to_string()),
        _ => Some(b.to_string()),
    }
}

fn min_id(a: Option<&str>, b: &str) -> Option<String> {
    match a {
        Some(a) if snowflake_num(a) <= snowflake_num(b) => Some(a.to_string()),
        _ => Some(b.to_string()),
    }
}

fn persist_page_coverage(
    tx: &rusqlite::Transaction<'_>,
    channel_id: &str,
    interval: (&str, &str),
    observed: (&str, &str),
    fetched_at: &str,
    backfill_complete: bool,
) -> Result<(), StoreError> {
    let (from_id, to_id) = interval;
    let (observed_from, observed_to) = observed;
    tx.execute(
        "INSERT INTO coverage (channel_id, from_id, to_id) VALUES (?1, ?2, ?3)
             ON CONFLICT(channel_id, from_id) DO UPDATE SET
                to_id = MAX(CAST(coverage.to_id AS INTEGER), CAST(excluded.to_id AS INTEGER))",
        params![channel_id, from_id, to_id],
    )?;
    // Merge overlapping / adjacent ranges for this channel.
    merge_coverage(tx, channel_id)?;
    // Advance the cursor with plain snowflake comparison (ids sort
    // numerically; text comparison is not reliable for snowflakes).
    let current: Option<(Option<String>, Option<String>)> = tx
        .query_row(
            "SELECT last_synced_message_id, oldest_synced_message_id
                 FROM channel_sync WHERE channel_id = ?1",
            params![channel_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (last_synced, oldest_synced) = match current {
        Some((last, old)) => (
            max_id(last.as_deref(), observed_to),
            min_id(old.as_deref(), observed_from),
        ),
        None => (
            Some(observed_to.to_string()),
            Some(observed_from.to_string()),
        ),
    };
    let backfill = if backfill_complete {
        "complete".to_string()
    } else {
        let existing: Option<String> = tx
            .query_row(
                "SELECT backfill FROM channel_sync WHERE channel_id = ?1",
                params![channel_id],
                |row| row.get(0),
            )
            .optional()?;
        existing.unwrap_or_else(|| "partial".to_string())
    };
    tx.execute(
        "INSERT INTO channel_sync
                (channel_id, last_synced_message_id, oldest_synced_message_id, last_fetched_at,
                 backfill, body_last_success_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?4)
             ON CONFLICT(channel_id) DO UPDATE SET
                last_synced_message_id = excluded.last_synced_message_id,
                oldest_synced_message_id = excluded.oldest_synced_message_id,
                last_fetched_at = COALESCE(excluded.last_fetched_at, channel_sync.last_fetched_at),
                backfill = excluded.backfill,
                body_last_success_at = excluded.body_last_success_at",
        params![channel_id, last_synced, oldest_synced, fetched_at, backfill],
    )?;
    Ok(())
}

fn row_to_channel_sync(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChannelSyncRow> {
    Ok(ChannelSyncRow {
        channel_id: row.get(0)?,
        last_synced_message_id: row.get(1)?,
        oldest_synced_message_id: row.get(2)?,
        last_message_id: row.get(3)?,
        last_activity_at: row.get(4)?,
        last_fetched_at: row.get(5)?,
        backfill: row.get(6)?,
        metadata_fetched_at: row.get(7)?,
        body_fetch_attempted_at: row.get(8)?,
        body_last_success_at: row.get(9)?,
    })
}

/// Wall-clock ISO-8601 (UTC, second precision) for bookkeeping timestamps.
pub fn now_iso() -> String {
    // No external clock dependency in this crate; use system time directly.
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    // Format as `YYYY-MM-DDTHH:MM:SSZ` via a tiny civil-from-days conversion.
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

/// Howard Hinnant's `civil_from_days` (proleptic Gregorian).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::types::MessageReference;

    fn named_guild(id: &str, name: &str) -> Guild {
        serde_json::from_value(serde_json::json!({"id": id, "name": name})).unwrap()
    }

    fn guild_names(store: &Store) -> Vec<(String, String)> {
        store
            .guilds()
            .unwrap()
            .into_iter()
            .map(|guild| (guild.id, guild.name))
            .collect()
    }

    #[test]
    fn cached_channel_returns_stored_metadata_and_treats_kindless_rows_as_unknown() {
        let store = Store::open_in_memory().unwrap();
        assert!(store.cached_channel("300").unwrap().is_none());
        store
            .upsert_channel(&Channel {
                id: "300".into(),
                guild_id: Some("42".into()),
                name: Some("t".into()),
                kind: 11,
                parent_id: Some("200".into()),
                topic: None,
                last_message_id: Some("90".into()),
                ..Channel::default()
            })
            .unwrap();
        let cached = store.cached_channel("300").unwrap().unwrap();
        assert_eq!(cached.id, "300");
        assert_eq!(cached.kind, 11);
        assert_eq!(cached.guild_id.as_deref(), Some("42"));
        assert_eq!(cached.parent_id.as_deref(), Some("200"));
        assert_eq!(cached.name.as_deref(), Some("t"));
        assert_eq!(cached.last_message_id.as_deref(), Some("90"));
        // Databases created before `kind` became NOT NULL can hold kindless rows.
        store
            .writer()
            .unwrap()
            .execute_batch(
                "DROP TABLE channels; CREATE TABLE channels(id TEXT PRIMARY KEY,guild_id TEXT,name TEXT,kind INTEGER,parent_id TEXT,topic TEXT,last_message_id TEXT); INSERT INTO channels(id,guild_id,kind) VALUES('400','42',NULL);",
            )
            .unwrap();
        assert!(store.cached_channel("400").unwrap().is_none());
    }

    #[test]
    fn guild_batch_skips_rows_rejected_by_constraints_and_commits_the_rest() {
        let store = Store::open_in_memory().unwrap();
        store
            .writer()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER reject_guild BEFORE INSERT ON guilds WHEN NEW.id = '2' \
                 BEGIN SELECT RAISE(ABORT, 'rejected'); END;
                 CREATE TRIGGER fail_guild AFTER INSERT ON guilds WHEN NEW.id = '3' \
                 BEGIN SELECT RAISE(FAIL, 'rejected'); END;",
            )
            .unwrap();
        let guilds = ["1", "2", "3", "4"].map(|id| named_guild(id, "g"));
        let outcomes = store.upsert_guilds(&guilds).unwrap();
        let saved: Vec<bool> = outcomes.iter().map(Result::is_ok).collect();
        assert_eq!(saved, [true, false, false, true]);
        assert_eq!(
            guild_names(&store),
            [("1".into(), "g".into()), ("4".into(), "g".into())]
        );
    }

    #[test]
    fn guild_batch_saves_nothing_when_a_row_fails_for_another_reason() {
        let store = Store::open_in_memory().unwrap();
        store.upsert_guild(&named_guild("1", "old")).unwrap();
        store
            .writer()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER overflow_guild BEFORE INSERT ON guilds WHEN NEW.id = '3' \
                 BEGIN SELECT abs(-9223372036854775808); END;",
            )
            .unwrap();
        let guilds = [
            named_guild("1", "new"),
            named_guild("2", "g"),
            named_guild("3", "g"),
        ];
        assert!(store.upsert_guilds(&guilds).is_err());
        assert_eq!(guild_names(&store), [("1".into(), "old".into())]);
    }

    #[test]
    fn guild_batch_saves_nothing_when_a_row_rolls_back_the_transaction() {
        let store = Store::open_in_memory().unwrap();
        store
            .writer()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER rollback_guild BEFORE INSERT ON guilds WHEN NEW.id = '2' \
                 BEGIN SELECT RAISE(ROLLBACK, 'rejected'); END;",
            )
            .unwrap();
        let guilds = ["1", "2", "3"].map(|id| named_guild(id, "g"));
        assert!(store.upsert_guilds(&guilds).is_err());
        assert!(guild_names(&store).is_empty());
    }

    #[test]
    fn role_name_accepts_existing_null_name_without_hiding_invalid_types() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.role_name("1").unwrap(), None);
        store
            .upsert_role(
                Some("42"),
                &Role {
                    id: "1".into(),
                    name: None,
                    color: None,
                    position: None,
                },
            )
            .unwrap();
        assert_eq!(store.role_name("1").unwrap(), None);
        store
            .upsert_role(
                Some("42"),
                &Role {
                    id: "1".into(),
                    name: Some("Example role".into()),
                    color: None,
                    position: None,
                },
            )
            .unwrap();
        assert_eq!(store.role_name("1").unwrap(), Some("Example role".into()));
        store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE roles SET name=X'00' WHERE id='1'", [])
            .unwrap();
        assert!(store.role_name("1").is_err());
    }

    #[test]
    fn read_state_target_paging_counts_thirteen_thousand_without_materializing_targets() {
        let store = Store::open_in_memory().unwrap();
        store.conn.lock().unwrap().execute_batch(
            "WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<13000)
             INSERT INTO account_targets(account_user_id,channel_id,guild_id,kind,generation,first_discovered_at,last_seen_at)
             SELECT 'me',printf('%05d',n),'g',0,'generation','now','now' FROM ids;"
        ).unwrap();
        let page = store
            .read_state_target_page("me", None, None, None, 100)
            .unwrap();
        assert_eq!(page.total, 13000);
        assert_eq!(page.target_basis, "ledger_and_gateway");
        assert_eq!(page.channel_ids.len(), 101);
        let second = store
            .read_state_target_page("me", None, None, Some(&page.channel_ids[99]), 100)
            .unwrap();
        assert_eq!(second.channel_ids[0], page.channel_ids[100]);
        assert_eq!(second.channel_ids.len(), 101);
    }

    #[test]
    fn read_state_targets_use_scoped_cache_when_only_another_guild_has_ledger_targets() {
        let store = Store::open_in_memory().unwrap();
        store.conn.lock().unwrap().execute_batch(
            "INSERT INTO channels(id,guild_id,kind) VALUES('10','g',0),('20','other',0);
             INSERT INTO account_targets(account_user_id,channel_id,guild_id,kind,generation,first_discovered_at,last_seen_at)
                 VALUES('me','20','other',0,'generation','now','now');"
        ).unwrap();
        let page = store
            .read_state_target_page("me", Some("g"), None, None, 100)
            .unwrap();
        assert_eq!(page.target_basis, "cached_channels");
        assert_eq!(page.total, 1);
        assert_eq!(page.channel_ids, ["10"]);
        let ledger = store
            .read_state_target_page("me", Some("other"), None, None, 100)
            .unwrap();
        assert_eq!(ledger.target_basis, "account_ledger");
        assert_eq!(ledger.channel_ids, ["20"]);
    }

    #[test]
    fn account_read_state_targets_include_gateway_only_ids_and_deduplicate_sources() {
        let store = Store::open_in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch(
                r#"INSERT INTO channels(id,guild_id,kind) VALUES('10','g',0);
             INSERT INTO account_observations(account_user_id,observed_at,observation_json)
                 VALUES('me','now','{"read_states":[{"channel_id":"10"},{"channel_id":"30"}]}');"#,
            )
            .unwrap();
        let page = store
            .read_state_target_page("me", None, None, None, 100)
            .unwrap();
        assert_eq!(page.target_basis, "cached_channels_and_gateway");
        assert_eq!(page.total, 2);
        assert_eq!(page.channel_ids, ["10", "30"]);
        assert_eq!(
            store
                .read_state_target_page("different", None, None, None, 100)
                .unwrap()
                .channel_ids,
            ["10"]
        );
        let scoped = store
            .read_state_target_page("me", Some("g"), None, None, 100)
            .unwrap();
        assert_eq!(scoped.channel_ids, ["10"]);
    }

    #[test]
    fn body_page_storage_failure_rolls_back_messages_and_checkpoint() {
        let store = Store::open_in_memory().unwrap();
        let messages = [message("10", "1", "7", "a"), message("20", "2", "7", "b")];
        assert!(store
            .save_body_page("1", &messages, None, "2026-01-01", false)
            .is_err());
        assert_eq!(store.message_count().unwrap(), 0);
        assert!(store.channel_sync("1").unwrap().is_none());
        store
            .save_body_page("1", &messages[..1], Some(("1", "10")), "2026-01-02", false)
            .unwrap();
        assert_eq!(store.message_count().unwrap(), 1);
        assert_eq!(
            store
                .channel_sync("1")
                .unwrap()
                .unwrap()
                .body_last_success_at
                .as_deref(),
            Some("2026-01-02")
        );
    }

    #[test]
    fn target_snapshot_retains_all_ids_beyond_page_limit() {
        let store = Store::open_in_memory().unwrap();
        store.conn.lock().unwrap().execute_batch("WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<130) INSERT INTO channels(id,kind) SELECT printf('%03d',n),0 FROM ids;").unwrap();
        let snapshot = store.read_state_target_snapshot("me", None, None).unwrap();
        assert_eq!(snapshot.total, 130);
        assert_eq!(snapshot.channel_ids.len(), 130);
    }

    #[test]
    fn metadata_success_is_not_body_success_and_empty_body_keeps_unknown_cursor() {
        let store = Store::open_in_memory().unwrap();
        store
            .record_channel_sync("10", None, None, "2026-01-01")
            .unwrap();
        let summary = store.sync_status_summary(None, Some("10")).unwrap();
        assert_eq!((summary.synced, summary.unfetched), (0, 1));
        assert_eq!(summary.metadata_fetched, 1);
        store.record_body_fetch_attempt("10", "2026-01-02").unwrap();
        assert_eq!(store.sync_status_summary(None, None).unwrap().synced, 0);
        store.record_body_fetch_success("10", "2026-01-02").unwrap();
        let row = store.channel_sync("10").unwrap().unwrap();
        assert_eq!(row.metadata_fetched_at.as_deref(), Some("2026-01-01"));
        assert_eq!(row.body_last_success_at.as_deref(), Some("2026-01-02"));
        assert!(row.last_synced_message_id.is_none());
        let summary = store.sync_status_summary(None, None).unwrap();
        assert_eq!(
            (summary.synced, summary.unfetched, summary.history_complete),
            (1, 0, 0)
        );
        store.record_body_fetch_attempt("10", "2026-01-03").unwrap();
        let row = store.channel_sync("10").unwrap().unwrap();
        assert_eq!(row.body_last_success_at.as_deref(), Some("2026-01-02"));
        assert_eq!(row.body_fetch_attempted_at.as_deref(), Some("2026-01-03"));
    }

    #[test]
    fn sync_status_counts_all_thirteen_thousand_unfetched_targets() {
        let store = Store::open_in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch(
                "WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<13000)
             INSERT INTO channels(id,guild_id,kind) SELECT printf('%05d',n),'g',0 FROM ids;",
            )
            .unwrap();
        let summary = store.sync_status_summary(None, None).unwrap();
        assert_eq!(summary.known_channels, 13000);
        assert_eq!(summary.unfetched, 13000);
        assert_eq!(summary.synced, 0);
        assert_eq!(
            store.sync_status_page(None, None, None, 100).unwrap().len(),
            101
        );
    }

    #[test]
    fn metadata_check_counts_large_channels_across_chunks() {
        let store = Store::open_in_memory().unwrap();
        store.conn.lock().unwrap().execute_batch(
            "WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<12000)
             INSERT INTO messages(id,channel_id,timestamp,content,message_json)
                 SELECT CASE WHEN n%1000=0 THEN 'x'||n ELSE n END,'10','2026-01-01','a',
                     CASE WHEN n%3=0 THEN NULL ELSE '{\"metadata_state\":\"available\"}' END FROM ids;"
        ).unwrap();
        let check = store
            .pending_metadata_check(None, None, std::time::Duration::from_secs(30))
            .unwrap();
        assert_eq!(check.messages_checked, 12000);
        assert_eq!(check.pending, 4000);
        assert!(!check.truncated);
    }

    #[test]
    fn metadata_check_pages_through_ids_sharing_one_integer_key() {
        let store = Store::open_in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch(
                "INSERT INTO messages(id,channel_id,timestamp,content,message_json)
                 VALUES('5','10','2026-01-01','a',NULL);
             WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<6000)
             INSERT INTO messages(id,channel_id,timestamp,content,message_json)
                 SELECT '9999999999999999999'||n,'10','2026-01-01','a',NULL FROM ids;",
            )
            .unwrap();
        let check = store
            .pending_metadata_check(None, None, std::time::Duration::from_secs(30))
            .unwrap();
        assert_eq!((check.messages_checked, check.pending), (6001, 6001));
        assert!(!check.truncated);
    }

    #[test]
    fn an_exhausted_metadata_budget_reports_a_truncated_lower_bound() {
        let store = Store::open_in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch(
                "INSERT INTO messages(id,channel_id,timestamp,content,message_json)
                 VALUES('1','10','2026-01-01','a',NULL),('2','20','2026-01-01','b',NULL);",
            )
            .unwrap();
        let check = store
            .pending_metadata_check(None, None, std::time::Duration::ZERO)
            .unwrap();
        assert!(check.truncated);
        assert_eq!((check.pending, check.channels_checked), (0, 0));
        let expired = store.bounded(AccessLimit::until(std::time::Instant::now()));
        assert_eq!(
            expired
                .pending_metadata_check(None, None, std::time::Duration::from_secs(30))
                .unwrap_err()
                .code(),
            "CACHE_DEADLINE_EXCEEDED"
        );
    }

    #[test]
    fn sync_status_scopes_and_pages_include_message_only_and_sync_only_targets() {
        let store = Store::open_in_memory().unwrap();
        store.conn.lock().unwrap().execute_batch(
            "INSERT INTO channels(id,guild_id,kind,last_message_id) VALUES('10','g',0,'100'),('20','other',0,NULL);
             INSERT INTO messages(id,channel_id,guild_id,timestamp,content,message_json)
                 VALUES('100','10','g','2026-01-01','a',NULL),('300','30','g','2026-01-02','b','{broken');
             INSERT INTO channel_sync(channel_id,body_last_success_at) VALUES('10','2026-01-01'),('40',NULL);
             INSERT INTO deleted_messages(id,channel_id,observed_at) VALUES('deleted','10','2026-01-03');"
        ).unwrap();
        let summary = store.sync_status_summary(Some("g"), None).unwrap();
        assert_eq!(summary.known_channels, 2);
        assert_eq!(summary.message_count, 2);
        assert_eq!(summary.deletion_count, 1);
        let check = store
            .pending_metadata_check(Some("g"), None, std::time::Duration::from_secs(30))
            .unwrap();
        assert_eq!(
            check,
            PendingMetadataCheck {
                pending: 2,
                messages_checked: 2,
                channels_checked: 2,
                channels_total: 2,
                truncated: false
            }
        );
        assert_eq!((summary.synced, summary.unfetched), (1, 1));
        assert_eq!(
            store
                .sync_status_summary(None, Some("40"))
                .unwrap()
                .unfetched,
            1
        );
        assert_eq!(
            store
                .sync_status_summary(Some("g"), Some("40"))
                .unwrap()
                .known_channels,
            0
        );
        let first = store.sync_status_page(None, None, None, 2).unwrap();
        assert_eq!(
            first
                .iter()
                .map(|r| r.channel_id.as_str())
                .collect::<Vec<_>>(),
            ["10", "20", "30"]
        );
        let second = store.sync_status_page(None, None, Some("20"), 2).unwrap();
        assert_eq!(
            second
                .iter()
                .map(|r| r.channel_id.as_str())
                .collect::<Vec<_>>(),
            ["30", "40"]
        );
        assert_eq!(second[0].last_message_id.as_deref(), Some("300"));
        assert_eq!(second[0].last_activity_at.as_deref(), Some("2026-01-02"));
        assert!(second[0].last_synced_message_id.is_none());
        assert_eq!(
            store
                .sync_status_page(Some("g"), None, None, 10)
                .unwrap()
                .len(),
            2
        );
    }

    fn legacy_database(path: &Path) {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "CREATE TABLE messages (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL,
             guild_id TEXT, author_id TEXT, timestamp TEXT NOT NULL,
             edited_timestamp TEXT, content TEXT NOT NULL);
             CREATE TABLE channels (id TEXT PRIMARY KEY, guild_id TEXT, name TEXT,
             kind INTEGER NOT NULL, parent_id TEXT, topic TEXT);
             CREATE TABLE users (id TEXT PRIMARY KEY, username TEXT, global_name TEXT);
             CREATE VIRTUAL TABLE messages_fts USING fts5(message_id UNINDEXED, content, tokenize='trigram');
             INSERT INTO messages VALUES ('10','200','100','1','2026-10-07T08:30:00Z',NULL,'legacy content');
             INSERT INTO messages_fts VALUES ('10','legacy content');
             INSERT INTO channels VALUES ('200','100','general',0,NULL,NULL);",
        ).unwrap();
    }

    #[test]
    fn legacy_upgrade_preserves_rows_backup_and_unknown_coverage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        legacy_database(&path);
        let store = Store::open(&path).unwrap();
        let row = store.get_message("10").unwrap().unwrap();
        assert_eq!(row.content, "legacy content");
        assert_eq!(row.message_json, None);
        assert_eq!(row.fetched_at, None);
        assert_eq!(
            serde_json::to_value(row.to_view()).unwrap()["metadata_state"],
            "requires_refetch"
        );
        assert!(store.coverage("200").unwrap().is_empty());
        assert!(store.channel_sync_all(100).unwrap().is_empty());
        assert!(store.changed_channels(10).unwrap().is_empty());
        assert_eq!(store.search(&SearchQuery::new("legacy")).unwrap().len(), 1);
        store
            .record_coverage("200", "20", "30", "2026-10-07T09:00:00Z", false)
            .unwrap();
        let cursor = store.create_search_cursor("legacy", 3).unwrap();
        drop(store);
        for _ in 0..2 {
            let store = Store::open(&path).unwrap();
            assert_eq!(store.message_count().unwrap(), 1);
            assert_eq!(store.search_cursor(cursor).unwrap(), Some(3));
            assert_eq!(
                store
                    .channel_sync("200")
                    .unwrap()
                    .unwrap()
                    .last_synced_message_id
                    .as_deref(),
                Some("30")
            );
        }
        let backups: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().contains("backup"))
            .collect();
        assert_eq!(backups.len(), 1);
        let backup = Connection::open(&backups[0]).unwrap();
        assert!(backup.prepare("SELECT message_json FROM messages").is_err());
        assert_eq!(
            backup
                .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        let conn = Connection::open(&path).unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            8
        );
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn versioned_v2_drift_is_not_silently_repaired_by_v3() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("drift.sqlite3");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL, backup_path TEXT); INSERT INTO schema_migrations VALUES(2,'2026-01-01',NULL); PRAGMA user_version=2; DROP TABLE coverage;").unwrap();
        drop(conn);
        assert!(Store::open(&path).is_err());
        let conn = Connection::open(&path).unwrap();
        assert!(conn.prepare("SELECT * FROM coverage").is_err());
    }

    #[test]
    fn v2_upgrade_preserves_rows_and_adds_account_and_snapshot_storage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v2.sqlite3");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL, backup_path TEXT); INSERT INTO schema_migrations VALUES(2,'2026-01-01',NULL); PRAGMA user_version=2; INSERT INTO coverage VALUES('200','1','9');").unwrap();
        drop(conn);
        let store = Store::open(&path).unwrap();
        assert_eq!(store.schema_version().unwrap(), 8);
        assert_eq!(store.coverage("200").unwrap()[0].to_id, "9");
        let conn = store.conn.lock().unwrap();
        for table in [
            "account_inventory",
            "account_targets",
            "account_sync_jobs",
            "inbox_snapshots",
        ] {
            assert!(conn.prepare(&format!("SELECT * FROM {table}")).is_ok());
        }
    }

    #[test]
    fn v7_upgrade_adds_gateway_tables_keeps_discovery_blocks_and_backs_up() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v7.sqlite3");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(
            "DROP TABLE gateway_identifies; DROP TABLE gateway_sessions; DROP TABLE gateway_channel_activity;
             DROP TABLE gateway_holds; DROP TABLE gateway_read_states;
             CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL, backup_path TEXT);
             INSERT INTO schema_migrations VALUES(7,'2026-01-01',NULL); PRAGMA user_version=7;
             INSERT INTO account_discovery_checkpoints VALUES('me','a','{\"blocked\":[\"guild_inventory\"]}','2026-01-01');",
        )
        .unwrap();
        drop(conn);
        for _ in 0..2 {
            let store = Store::open(&path).unwrap();
            assert_eq!(store.schema_version().unwrap(), 8);
        }
        let store = Store::open(&path).unwrap();
        let now = chrono::Utc::now();
        store
            .admit_gateway_identify(now, now, |_| None::<()>)
            .unwrap();
        store
            .record_gateway_hold(gateway_records::GatewayHold::RequiredAction, None, now)
            .unwrap();
        let conn = store.conn.lock().unwrap();
        let state: String = conn
            .query_row(
                "SELECT state_json FROM account_discovery_checkpoints WHERE scope_key='a'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(state.contains("guild_inventory"), "v7 blocks stay");
        let backup: Option<String> = conn
            .query_row(
                "SELECT backup_path FROM schema_migrations WHERE version=8",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(backup.is_some(), "the upgrade backs up first");
    }

    #[test]
    fn open_existing_never_creates_migrates_or_backs_up() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.sqlite3");
        assert!(Store::open_existing(&missing).is_err());
        assert!(!missing.exists(), "nothing is created");

        let old = dir.path().join("v7.sqlite3");
        let conn = Connection::open(&old).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(
            "DROP TABLE gateway_holds;
             CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL, backup_path TEXT);
             INSERT INTO schema_migrations VALUES(7,'2026-01-01',NULL); PRAGMA user_version=7;",
        )
        .unwrap();
        drop(conn);
        let error = Store::open_existing(&old)
            .err()
            .expect("an old schema is refused");
        assert_eq!(error.code(), "CACHE_SCHEMA_MISMATCH", "{error}");
        let version: i64 = Connection::open(&old)
            .unwrap()
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 7, "not migrated");
        let files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.contains("backup") || name.contains("bak"))
            .collect();
        assert!(files.is_empty(), "no backup: {files:?}");

        let current = dir.path().join("current.sqlite3");
        drop(Store::open(&current).unwrap());
        let store = Store::open_existing(&current).unwrap();
        assert_eq!(store.schema_version().unwrap(), 8);
    }

    #[test]
    fn incompatible_schema_fails_without_partial_migration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        legacy_database(&path);
        Connection::open(&path)
            .unwrap()
            .execute_batch("ALTER TABLE messages DROP COLUMN content;")
            .unwrap();
        assert!(Store::open(&path).is_err());
        let conn = Connection::open(&path).unwrap();
        assert!(conn.prepare("SELECT message_json FROM messages").is_err());
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn future_schema_and_versioned_schema_drift_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Store::open(&path).unwrap();
        drop(store);
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "user_version", 999).unwrap();
        assert!(Store::open(&path).is_err());
        conn.pragma_update(None, "user_version", 2).unwrap();
        conn.execute_batch("ALTER TABLE messages DROP COLUMN fetched_at;")
            .unwrap();
        assert!(Store::open(&path).is_err());
    }

    #[test]
    fn migration_backup_includes_uncheckpointed_wal_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        legacy_database(&path);
        let writer = Connection::open(&path).unwrap();
        writer.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
            INSERT INTO messages VALUES ('11','200','100','1','2026-10-07T08:31:00Z',NULL,'wal content');").unwrap();
        let store = Store::open(&path).unwrap();
        assert_eq!(store.message_count().unwrap(), 2);
        let backup = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().contains("backup"))
            .unwrap();
        let backup = Connection::open(backup).unwrap();
        assert_eq!(
            backup
                .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
    }

    #[test]
    fn deletion_failure_preserves_message_and_tombstone_atomically() {
        let store = Store::open_in_memory().unwrap();
        store
            .insert_message(&message("10", "200", "1", "original content"))
            .unwrap();
        store.conn.lock().unwrap().execute_batch("CREATE TRIGGER reject_delete BEFORE DELETE ON messages BEGIN SELECT RAISE(ABORT, 'injected failure'); END;").unwrap();
        assert!(store
            .record_deletion("10", "200", "2026-10-07T09:00:00Z")
            .is_err());
        assert!(store.deletions_after("200", None, 100).unwrap().is_empty());
        assert!(store.get_message("10").unwrap().is_some());
        assert_eq!(
            store.search(&SearchQuery::new("original")).unwrap().len(),
            1
        );
    }

    #[test]
    fn edits_and_deletions_survive_file_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let store = Store::open(&path).unwrap();
        store
            .insert_message(&message("10", "200", "1", "original content"))
            .unwrap();
        store
            .insert_message(&message("10", "200", "1", "edited content"))
            .unwrap();
        assert!(store
            .search(&SearchQuery::new("original"))
            .unwrap()
            .is_empty());
        assert_eq!(store.search(&SearchQuery::new("edited")).unwrap().len(), 1);
        store
            .record_deletion("10", "200", "2026-10-07T09:00:00Z")
            .unwrap();
        drop(store);
        let store = Store::open(&path).unwrap();
        assert_eq!(store.message_count().unwrap(), 0);
        assert_eq!(store.deletions_after("200", None, 100).unwrap().len(), 1);
        assert!(store
            .search(&SearchQuery::new("edited"))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn malformed_cached_metadata_requires_refetch() {
        let store = Store::open_in_memory().unwrap();
        store
            .insert_message(&message("10", "200", "1", "retained content"))
            .unwrap();
        assert_eq!(store.messages_requiring_refetch().unwrap(), 0);
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE messages SET message_json='{broken' WHERE id='10'",
                [],
            )
            .unwrap();
        let row = store.get_message("10").unwrap().unwrap();
        assert!(row.known_view().is_none());
        assert_eq!(row.to_view().metadata_state, "requires_refetch");
        assert_eq!(store.messages_requiring_refetch().unwrap(), 1);
        assert_eq!(row.content, "retained content");
    }

    fn message(id: &str, channel_id: &str, author: &str, content: &str) -> Message {
        Message {
            id: id.into(),
            channel_id: channel_id.into(),
            guild_id: Some("100".into()),
            author: Some(User {
                id: author.into(),
                username: Some(format!("user{author}")),
                ..User::default()
            }),
            content: content.into(),
            timestamp: "2026-10-05T00:00:00.000000+00:00".into(),
            edited_timestamp: None,
            attachments: vec![],
            embeds: vec![],
            message_reference: Some(MessageReference {
                kind: None,
                message_id: Some("999".into()),
                channel_id: None,
                guild_id: None,
                fail_if_not_exists: None,
            }),
            ..Message::default()
        }
    }

    #[test]
    fn insert_and_read_back() {
        let store = Store::open_in_memory().unwrap();
        store
            .insert_message(&message("10", "200", "1", "hello world"))
            .unwrap();

        let row = store.get_message("10").unwrap().unwrap();
        assert_eq!(row.content, "hello world");
        assert_eq!(row.author_name.as_deref(), Some("user1"));
        assert_eq!(store.message_count().unwrap(), 1);
    }

    #[test]
    fn refetch_without_guild_preserves_retained_context_in_columns_and_view() {
        let store = Store::open_in_memory().unwrap();
        let mut original = message("10", "200", "7", "old");
        original.guild_id = Some("42".into());
        store.insert_message(&original).unwrap();
        original.guild_id = None;
        original.content = "fresh".into();
        store.insert_message(&original).unwrap();
        let row = store.get_message("10").unwrap().unwrap();
        assert_eq!(row.guild_id.as_deref(), Some("42"));
        assert_eq!(row.known_view().unwrap().guild_id.as_deref(), Some("42"));
        assert_eq!(row.content, "fresh");
    }

    #[test]
    fn channel_association_distinguishes_unknown_guild_and_direct_messages() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.channel_guild("200").unwrap(), ChannelGuild::Unknown);
        for (kind, guild, expected) in [
            (0, Some("42"), ChannelGuild::Guild("42".into())),
            (1, None, ChannelGuild::NoGuild),
            (3, None, ChannelGuild::NoGuild),
            (0, None, ChannelGuild::Unknown),
        ] {
            let store = Store::open_in_memory().unwrap();
            let channel = serde_json::from_value(
                serde_json::json!({"id":"200","type":kind,"guild_id":guild}),
            )
            .unwrap();
            store.upsert_channel(&channel).unwrap();
            assert_eq!(store.channel_guild("200").unwrap(), expected);
        }
    }

    #[test]
    fn channel_snapshot_keeps_rows_and_coverage_consistent_during_wal_updates() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot.sqlite3");
        let store = Store::open(&path).unwrap();
        let done = Arc::new(AtomicBool::new(false));
        let writer_done = Arc::clone(&done);
        let writer = std::thread::spawn(move || {
            let mut conn = rusqlite::Connection::open(path).unwrap();
            conn.busy_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            for id in 1..=100 {
                let tx = conn.transaction().unwrap();
                tx.execute("INSERT INTO messages(id,channel_id,timestamp,content) VALUES(?1,'200','2026-10-07T08:00:00Z','')",[id.to_string()]).unwrap();
                tx.execute("DELETE FROM coverage WHERE channel_id='200'", [])
                    .unwrap();
                tx.execute(
                    "INSERT INTO coverage(channel_id,from_id,to_id) VALUES('200','1',?1)",
                    [id.to_string()],
                )
                .unwrap();
                tx.commit().unwrap();
            }
            writer_done.store(true, Ordering::SeqCst);
        });
        loop {
            let snapshot = store.channel_snapshot("200").unwrap();
            assert_eq!(
                snapshot.messages.len(),
                snapshot
                    .coverage
                    .first()
                    .map(|range| range.to_id.parse::<usize>().unwrap())
                    .unwrap_or(0)
            );
            if done.load(Ordering::SeqCst) {
                break;
            }
            std::thread::yield_now();
        }
        writer.join().unwrap();
        assert_eq!(store.channel_snapshot("200").unwrap().messages.len(), 100);
    }

    #[test]
    fn reinserting_updates_content_and_fts() {
        let store = Store::open_in_memory().unwrap();
        store
            .insert_message(&message("10", "200", "1", "original text"))
            .unwrap();

        let mut edited = message("10", "200", "1", "rewritten text");
        edited.edited_timestamp = Some("2026-10-05T01:00:00.000000+00:00".into());
        store.insert_message(&edited).unwrap();

        let query = SearchQuery::new("rewritten").limit(10);
        let hits = store.search(&query).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].message.content, "rewritten text");

        let stale = store
            .search(&SearchQuery::new("original").limit(10))
            .unwrap();
        assert!(stale.is_empty(), "old FTS row must be replaced");
    }

    #[test]
    fn pagination_uses_before_message_id() {
        let store = Store::open_in_memory().unwrap();
        for id in ["1", "2", "3", "4", "5", "6", "7", "8", "9"] {
            store
                .insert_message(&message(id, "200", "1", &format!("msg {id}")))
                .unwrap();
        }

        let page1 = store.channel_messages("200", 4, None, None).unwrap();
        let ids: Vec<_> = page1.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["9", "8", "7", "6"]);

        let before = page1.last().unwrap().id.clone();
        let page2 = store
            .channel_messages("200", 4, Some(&before), None)
            .unwrap();
        let ids2: Vec<_> = page2.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids2, ["5", "4", "3", "2"]);
    }

    #[test]
    fn channel_page_bounds_range_seek_the_snowflake_index() {
        let store = Store::open_in_memory().unwrap();
        for id in 1..=500 {
            let id = id.to_string();
            store
                .insert_message(&message(&id, "200", "1", "deep page"))
                .unwrap();
            store
                .insert_message(&message(&format!("9{id}"), "300", "1", "other"))
                .unwrap();
        }
        let conn = store.conn.lock().unwrap();
        conn.execute_batch("ANALYZE").unwrap();
        for (before, after, range) in [
            (true, false, "<?"),
            (false, true, ">?"),
            (true, true, ">? AND"),
        ] {
            let sql = channel_page_sql(before, after);
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let mut rows = statement.raw_query();
            let mut plan = Vec::new();
            while let Some(row) = rows.next().unwrap() {
                plan.push(row.get::<_, String>(3).unwrap());
            }
            assert!(
                plan.iter().any(|row| row.starts_with("SEARCH m")
                    && row.contains("messages_channel_idx")
                    && row.contains(range)),
                "{plan:?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|row| row.starts_with("SCAN m") || row.contains("TEMP B-TREE")),
                "{plan:?}"
            );
        }
        drop(conn);
        let deep = store.channel_messages("200", 3, Some("20"), None).unwrap();
        let ids: Vec<_> = deep.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["19", "18", "17"]);
        let window = store
            .channel_messages("200", 10, Some("20"), Some("17"))
            .unwrap();
        let ids: Vec<_> = window.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["19", "18"]);
        let newer = store.channel_messages("200", 2, None, Some("400")).unwrap();
        let ids: Vec<_> = newer.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["500", "499"]);
    }

    #[test]
    fn coverage_merges_adjacent_ranges_and_keeps_gaps() {
        let store = Store::open_in_memory().unwrap();
        store
            .record_coverage("200", "1", "5", "2026-10-05T00:00:00Z", false)
            .unwrap();
        // Adjacent (5..=9 touches 1..=5): merges into one range.
        store
            .record_coverage("200", "5", "9", "2026-10-05T00:00:01Z", false)
            .unwrap();
        let ranges = store.coverage("200").unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].from_id, "1");
        assert_eq!(ranges[0].to_id, "9");

        // A gap (20..=30) becomes a separate range; the envelope shows gaps.
        store
            .record_coverage("200", "20", "30", "2026-10-05T00:00:02Z", true)
            .unwrap();
        let (from, to, has_gaps) = store.coverage_envelope("200").unwrap().unwrap();
        assert_eq!(from, "1");
        assert_eq!(to, "30");
        assert!(has_gaps, "two disjoint ranges must be reported as a gap");
    }

    #[test]
    fn channel_sync_cursor_advances_monotonically() {
        let store = Store::open_in_memory().unwrap();
        store
            .record_coverage("200", "10", "20", "2026-10-05T00:00:00Z", false)
            .unwrap();
        let row = store.channel_sync("200").unwrap().unwrap();
        assert_eq!(row.last_synced_message_id.as_deref(), Some("20"));
        assert_eq!(row.oldest_synced_message_id.as_deref(), Some("10"));
        assert_eq!(row.backfill, "partial");

        // A later page advances the cursor; an older page must not regress it.
        store
            .record_coverage("200", "21", "30", "2026-10-05T00:00:01Z", false)
            .unwrap();
        store
            .record_coverage("200", "1", "9", "2026-10-05T00:00:02Z", true)
            .unwrap();
        let row = store.channel_sync("200").unwrap().unwrap();
        assert_eq!(row.last_synced_message_id.as_deref(), Some("30"));
        assert_eq!(row.oldest_synced_message_id.as_deref(), Some("1"));
        assert_eq!(row.backfill, "complete");
    }

    #[test]
    fn deletions_are_tombstoned_and_persisted() {
        let store = Store::open_in_memory().unwrap();
        store
            .insert_message(&message("10", "200", "1", "hello"))
            .unwrap();
        store
            .record_deletion("10", "200", "2026-10-05T00:00:00Z")
            .unwrap();
        assert!(store.get_message("10").unwrap().is_none());
        let deletions = store.deletions_after("200", None, 10).unwrap();
        assert_eq!(deletions.len(), 1);
        assert_eq!(deletions[0].0, "10");
    }

    #[test]
    fn message_json_round_trips_the_full_view() {
        let store = Store::open_in_memory().unwrap();
        let mut m = message("10", "200", "1", "hello");
        m.mention_roles = vec!["77".into()];
        m.mention_everyone = Some(true);
        store.insert_message(&m).unwrap();

        let row = store.get_message("10").unwrap().unwrap();
        let view = row.to_view();
        assert_eq!(view.content, "hello");
        assert_eq!(view.content_kind, "text");
        assert_eq!(view.mention_roles, vec!["77".to_string()]);
        assert_eq!(view.mention_everyone, Some(true));
    }

    #[test]
    fn changed_channels_detects_new_activity_without_fetching() {
        let store = Store::open_in_memory().unwrap();
        let channel = discord_api::types::Channel {
            id: "200".into(),
            kind: 0,
            last_message_id: Some("500".into()),
            ..Default::default()
        };
        store.upsert_channel(&channel).unwrap();

        // No sync yet -> channel shows up as changed.
        let changed = store.changed_channels(10).unwrap();
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].0, "200");

        // After syncing past 500, it is quiet again.
        store
            .record_coverage("200", "1", "500", "2026-10-05T00:00:00Z", true)
            .unwrap();
        let changed = store.changed_channels(10).unwrap();
        assert!(changed.is_empty());
    }

    #[test]
    fn search_cursors_resume_offsets() {
        let store = Store::open_in_memory().unwrap();
        let id = store.create_search_cursor("q", 50).unwrap();
        assert_eq!(store.search_cursor(id).unwrap(), Some(50));
        assert!(store.search_cursor(9999).unwrap().is_none());
    }

    // ---- acceptance: differential sync, restart resumption, gap honesty ----

    #[test]
    fn acceptance_sync_resumes_after_restart() {
        // Simulate a first run: fetch 1..=10 of channel 200.
        let store = Store::open_in_memory().unwrap();
        for id in 1..=10 {
            store
                .insert_message(&message(&id.to_string(), "200", "1", "hello"))
                .unwrap();
        }
        store
            .record_coverage("200", "1", "10", "2026-10-05T00:00:00Z", true)
            .unwrap();

        // "Restart": reopen the same database and resume from the cursor.
        let resumed = store.channel_sync("200").unwrap().unwrap();
        assert_eq!(resumed.last_synced_message_id.as_deref(), Some("10"));
        assert_eq!(resumed.backfill, "complete");

        // Differential fetch 11..=15 and confirm the cursor advances, so the
        // next restart continues from 15, not from scratch.
        for id in 11..=15 {
            store
                .insert_message(&message(&id.to_string(), "200", "1", "hello"))
                .unwrap();
        }
        store
            .record_coverage("200", "11", "15", "2026-10-05T00:00:01Z", true)
            .unwrap();
        let resumed = store.channel_sync("200").unwrap().unwrap();
        assert_eq!(resumed.last_synced_message_id.as_deref(), Some("15"));
    }

    #[test]
    fn acceptance_edit_delete_and_unfetchable_are_not_silence() {
        let store = Store::open_in_memory().unwrap();
        store
            .insert_message(&message("1", "200", "1", "original"))
            .unwrap();

        // An edit is visible: the row's content changes and edited_timestamp
        // is set, distinct from "no new messages".
        let mut edited = message("1", "200", "1", "edited text");
        edited.edited_timestamp = Some("2026-10-05T01:00:00Z".into());
        store.insert_message(&edited).unwrap();
        let row = store.get_message("1").unwrap().unwrap();
        assert_eq!(row.content, "edited text");
        assert!(row.edited_timestamp.is_some(), "edit must be observable");

        // A delete leaves a tombstone, distinct from "no new messages".
        store
            .record_deletion("1", "200", "2026-10-05T02:00:00Z")
            .unwrap();
        let deletions = store.deletions_after("200", None, 10).unwrap();
        assert_eq!(deletions.len(), 1, "deletion must be recorded, not silent");
        assert!(store.get_message("1").unwrap().is_none());
    }

    #[test]
    fn acceptance_coverage_envelope_is_numeric_and_reports_gaps() {
        let store = Store::open_in_memory().unwrap();
        assert!(
            store.coverage_envelope("200").unwrap().is_none(),
            "nothing fetched means no coverage claim at all"
        );

        store
            .record_coverage("200", "1", "100", "2026-10-05T00:00:00Z", true)
            .unwrap();
        let (from, to, gaps) = store.coverage_envelope("200").unwrap().unwrap();
        assert_eq!((from.as_str(), to.as_str(), gaps), ("1", "100", false));

        // A gapped later fetch is reported honestly as a gap, not merged away.
        store
            .record_coverage("200", "200", "300", "2026-10-05T00:00:01Z", true)
            .unwrap();
        let (from, to, gaps) = store.coverage_envelope("200").unwrap().unwrap();
        assert_eq!((from.as_str(), to.as_str(), gaps), ("1", "300", true));
    }

    #[test]
    fn acceptance_unfetched_channel_is_distinguishable_from_empty() {
        let store = Store::open_in_memory().unwrap();
        let channel = discord_api::types::Channel {
            id: "200".into(),
            kind: 0,
            last_message_id: Some("999".into()),
            ..Default::default()
        };
        store.upsert_channel(&channel).unwrap();

        // The channel is known to have messages we never fetched: this must
        // show as "changed" (i.e. unchecked), not as "nothing new".
        let changed = store.changed_channels(10).unwrap();
        assert_eq!(changed.len(), 1);
        assert!(
            store.coverage_envelope("200").unwrap().is_none(),
            "no coverage must be reported, not an empty-but-complete claim"
        );
    }
}
