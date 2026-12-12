use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

use crate::sqlite::StoreError;

const VERSION: i64 = 8;
const V4_ADDED_COLUMNS: [(&str, &str); 4] = [
    ("channel_sync", "metadata_fetched_at"),
    ("channel_sync", "body_fetch_attempted_at"),
    ("channel_sync", "body_last_success_at"),
    ("inbox_workflow", "revision"),
];
const V2_ADDED_COLUMNS: [(&str, &str); 3] = [
    ("messages", "message_json"),
    ("messages", "fetched_at"),
    ("channels", "last_message_id"),
];
/// A `.partial` backup this old is left from a migration that did not
/// finish, not one in progress, and is removed.
const STALE_PARTIAL: Duration = Duration::from_secs(15 * 60);
const HISTORY: &str = "CREATE TABLE IF NOT EXISTS schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL, backup_path TEXT)";

pub(crate) fn migrate(conn: &mut Connection, schema: &str) -> Result<(), StoreError> {
    let canonical = Connection::open_in_memory()?;
    canonical.execute_batch(schema)?;
    canonical.execute_batch(HISTORY)?;
    let database: String = conn.query_row(
        "SELECT file FROM pragma_database_list WHERE name='main'",
        [],
        |row| row.get(0),
    )?;
    if !database.is_empty() {
        remove_stale_partials(Path::new(&database));
    }
    let version = schema_version(conn)?;
    if !(0..=VERSION).contains(&version) {
        return Err(StoreError::Schema(format!(
            "unsupported user_version {version}; expected at most {VERSION}"
        )));
    }
    if version == VERSION {
        validate_current(conn, &canonical)?;
        log_schema(conn, &database)?;
        return Ok(());
    }
    if matches!(version, 2..=7) {
        validate_versioned(conn, &canonical, version)?;
        let recorded: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=?1)",
            [version],
            |row| row.get(0),
        )?;
        if !recorded {
            return Err(StoreError::Schema(format!(
                "version {version} has no migration history entry"
            )));
        }
    }
    let has_tables: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%')", [], |row| row.get(0))?;
    if has_tables {
        validate_legacy(conn, &canonical)?;
    }
    let backup = if has_tables && !database.is_empty() {
        Some(backup(conn, &database)?)
    } else {
        None
    };
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current = schema_version(&tx)?;
    if current != version {
        return Err(StoreError::Schema(format!(
            "user_version changed during migration: {version} to {current}"
        )));
    }
    let had_fts = exists(&tx, "messages_fts")?;
    if has_tables {
        for (table, column) in V2_ADDED_COLUMNS.into_iter().chain(V4_ADDED_COLUMNS) {
            if exists(&tx, table)? && !columns(&tx, table)?.iter().any(|c| c.name == column) {
                let declaration = if (table, column) == ("inbox_workflow", "revision") {
                    "INTEGER NOT NULL DEFAULT 1"
                } else {
                    "TEXT"
                };
                tx.execute_batch(&format!(
                    "ALTER TABLE {table} ADD COLUMN {column} {declaration}"
                ))?;
            }
        }
    }
    tx.execute_batch(schema)?;
    tx.execute_batch(HISTORY)?;
    if version < 6
        && columns(&tx, "messages")?
            .iter()
            .any(|column| column.name == "guild_id")
        && columns(&tx, "channels")?
            .iter()
            .any(|column| column.name == "guild_id")
    {
        tx.execute(
            "UPDATE messages
             SET guild_id=(SELECT guild_id FROM channels WHERE id=messages.channel_id)
             WHERE guild_id IS NULL AND EXISTS(
               SELECT 1 FROM channels WHERE id=messages.channel_id AND guild_id IS NOT NULL)",
            [],
        )?;
    }
    if version < 7 && exists(&tx, "account_discovery_checkpoints")? {
        release_discovery_blocks_except_thread_parents(&tx)?;
    }
    if !had_fts {
        tx.execute(
            "INSERT INTO messages_fts(message_id, content) SELECT id, content FROM messages",
            [],
        )?;
    }
    validate(&tx, &canonical)?;
    tx.execute("INSERT INTO schema_migrations(version, applied_at, backup_path) VALUES (?1, strftime('%Y-%m-%dT%H:%M:%fZ','now'), ?2)", rusqlite::params![VERSION, backup.as_ref().map(|p| p.to_string_lossy().into_owned())])?;
    tx.pragma_update(None, "user_version", VERSION)?;
    tx.commit()?;
    log_schema(conn, &database)
}

/// Version 7 repair: before version 7 a rejected credential (HTTP 401) was
/// recorded as a permanent discovery block. Release every block except
/// `thread_parent:*`, so the next discovery cycle checks those resources
/// again. Thread-parent blocks are kept: they are mostly genuine denials, and
/// releasing them would re-probe thousands of parents at once. Checkpoints
/// whose JSON cannot be parsed are left unchanged.
fn release_discovery_blocks_except_thread_parents(conn: &Connection) -> Result<(), StoreError> {
    let rows = {
        let mut stmt = conn.prepare(
            "SELECT account_user_id, scope_key, state_json FROM account_discovery_checkpoints",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    let mut released = 0_usize;
    for (user, scope, encoded) in rows {
        let Ok(mut state) = serde_json::from_str::<serde_json::Value>(&encoded) else {
            continue;
        };
        let Some(blocked) = state
            .get_mut("blocked")
            .and_then(serde_json::Value::as_array_mut)
        else {
            continue;
        };
        let before = blocked.len();
        blocked.retain(|key| {
            key.as_str()
                .is_some_and(|key| key.starts_with("thread_parent:"))
        });
        if blocked.len() == before {
            continue;
        }
        released += before - blocked.len();
        conn.execute(
            "UPDATE account_discovery_checkpoints SET state_json=?3 WHERE account_user_id=?1 AND scope_key=?2",
            rusqlite::params![user, scope, state.to_string()],
        )?;
    }
    tracing::info!(
        released,
        "released discovery blocks other than thread parents (schema version 7)"
    );
    Ok(())
}

/// Check that `conn` is at the current schema, changing nothing.
pub(crate) fn require_current(conn: &Connection, schema: &str) -> Result<(), StoreError> {
    let version = schema_version(conn)?;
    if version != VERSION {
        return Err(StoreError::Schema(format!(
            "schema version {version}, expected {VERSION}; start the daemon once to upgrade it"
        )));
    }
    let canonical = Connection::open_in_memory()?;
    canonical.execute_batch(schema)?;
    canonical.execute_batch(HISTORY)?;
    validate_current(conn, &canonical)
}

fn validate_current(conn: &Connection, canonical: &Connection) -> Result<(), StoreError> {
    validate(conn, canonical)?;
    let recorded: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=?1)",
        [VERSION],
        |row| row.get(0),
    )?;
    if !recorded {
        return Err(StoreError::Schema(
            "current schema has no migration history entry".into(),
        ));
    }
    Ok(())
}

fn schema_version(conn: &Connection) -> Result<i64, StoreError> {
    Ok(conn.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

fn exists(conn: &Connection, name: &str) -> Result<bool, StoreError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1 AND type='table')",
        [name],
        |row| row.get(0),
    )?)
}

#[derive(Debug, PartialEq, Eq)]
struct Column {
    name: String,
    kind: String,
    not_null: bool,
    default: Option<String>,
    primary_key: i64,
}

fn columns(conn: &Connection, table: &str) -> Result<Vec<Column>, StoreError> {
    let mut stmt =
        conn.prepare("SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?1)")?;
    let rows = stmt.query_map([table], |row| {
        Ok(Column {
            name: row.get(0)?,
            kind: row.get::<_, String>(1)?.to_ascii_uppercase(),
            not_null: row.get(2)?,
            default: row.get(3)?,
            primary_key: row.get(4)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn objects(conn: &Connection) -> Result<Vec<(String, String, String)>, StoreError> {
    let mut stmt = conn.prepare("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'")?;
    let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn validate_legacy(conn: &Connection, canonical: &Connection) -> Result<(), StoreError> {
    for table in ["messages", "channels"] {
        if !exists(conn, table)? {
            return Err(StoreError::Schema(format!(
                "legacy cache is missing required table {table}"
            )));
        }
    }
    for (kind, table, _) in objects(canonical)? {
        if kind != "table" || !exists(conn, &table)? {
            continue;
        }
        let actual = columns(conn, &table)?;
        for expected in columns(canonical, &table)? {
            let optional = V2_ADDED_COLUMNS.contains(&(table.as_str(), expected.name.as_str()))
                || V4_ADDED_COLUMNS.contains(&(table.as_str(), expected.name.as_str()));
            match actual.iter().find(|column| column.name == expected.name) {
                Some(column) if column == &expected => {}
                None if optional => {}
                _ => {
                    return Err(StoreError::Schema(format!(
                        "incompatible column {table}.{}",
                        expected.name
                    )))
                }
            }
        }
    }
    Ok(())
}

fn normalize(sql: &str) -> String {
    sql.to_ascii_lowercase()
        .split_whitespace()
        .collect::<String>()
        .replace("ifnotexists", "")
}

fn validate(conn: &Connection, canonical: &Connection) -> Result<(), StoreError> {
    validate_versioned(conn, canonical, VERSION)
}

fn validate_versioned(
    conn: &Connection,
    canonical: &Connection,
    version: i64,
) -> Result<(), StoreError> {
    const V3_OBJECTS: &[&str] = &[
        "account_inventory",
        "account_inventory_user",
        "account_targets",
        "account_targets_fair",
        "account_sync_jobs",
        "inbox_snapshots",
        "account_observations",
        "inbox_workflow",
    ];
    for (kind, name, sql) in objects(canonical)? {
        if (version < 6
            && matches!(
                name.as_str(),
                "messages_recent_idx" | "messages_guild_recent_idx" | "messages_channel_recent_idx"
            ))
            || (version < 5 && name == "account_discovery_checkpoints")
            || (version < 8
                && matches!(
                    name.as_str(),
                    "gateway_identifies"
                        | "gateway_identifies_at"
                        | "gateway_sessions"
                        | "gateway_channel_activity"
                        | "gateway_holds"
                        | "gateway_read_states"
                ))
            || (version == 2 && V3_OBJECTS.contains(&name.as_str()))
            || (version < 4
                && matches!(
                    name.as_str(),
                    "notification_outbox"
                        | "account_gaps"
                        | "account_gaps_scope"
                        | "member_observations"
                        | "account_exclusions"
                ))
        {
            continue;
        }
        if kind == "table" {
            if !exists(conn, &name)? {
                return Err(StoreError::Schema(format!(
                    "missing or incompatible table {name}"
                )));
            }
            let actual = columns(conn, &name)?;
            for expected in columns(canonical, &name)? {
                if version < 4
                    && V4_ADDED_COLUMNS.contains(&(name.as_str(), expected.name.as_str()))
                {
                    continue;
                }
                if !actual.contains(&expected) {
                    return Err(StoreError::Schema(format!(
                        "missing or incompatible column {name}.{}",
                        expected.name
                    )));
                }
            }
        }
        if kind == "index" || name == "messages_fts" {
            let actual: Option<String> = conn
                .query_row(
                    "SELECT sql FROM sqlite_master WHERE name=?1 AND type=?2",
                    rusqlite::params![name, kind],
                    |row| row.get(0),
                )
                .optional()?;
            if actual.as_deref().map(normalize) != Some(normalize(&sql)) {
                return Err(StoreError::Schema(format!(
                    "missing or incompatible {kind} {name}"
                )));
            }
        }
    }
    Ok(())
}

fn backup(conn: &Connection, database: &str) -> Result<PathBuf, StoreError> {
    let source = std::fs::canonicalize(database)?;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| StoreError::Schema(error.to_string()))?
        .as_nanos();
    let mut name = source.as_os_str().to_os_string();
    name.push(format!(".backup-v3-{}-{stamp}.sqlite3", std::process::id()));
    let path = PathBuf::from(name);
    let mut partial_name = path.as_os_str().to_os_string();
    partial_name.push(".partial");
    let partial = PathBuf::from(partial_name);
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(&partial)?;
    // Removes the partial copy on every early return; after the rename it
    // is gone already.
    let _partial = RemoveOnDrop(&partial);
    conn.execute("VACUUM main INTO ?1", [partial.to_string_lossy().as_ref()])?;
    file.sync_all()?;
    let snapshot =
        Connection::open_with_flags(&partial, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let integrity: String = snapshot.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
    if integrity != "ok" {
        return Err(StoreError::Schema(format!(
            "backup integrity check failed: {integrity}"
        )));
    }
    drop(snapshot);
    std::fs::rename(&partial, &path)?;
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(path)
}

/// Removes a file when dropped, unless it is gone already.
struct RemoveOnDrop<'a>(&'a Path);

impl Drop for RemoveOnDrop<'_> {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0);
    }
}

/// Remove the `.partial` backups of `database` that a migration left
/// behind: older than [`STALE_PARTIAL`], so none still being written.
fn remove_stale_partials(database: &Path) {
    let Ok(database) = std::fs::canonicalize(database) else {
        return;
    };
    let (Some(dir), Some(name)) = (
        database.parent(),
        database.file_name().and_then(|name| name.to_str()),
    ) else {
        return;
    };
    let prefix = format!("{name}.backup-v3-");
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(file_name) = file_name.to_str() else {
            continue;
        };
        if !(file_name.starts_with(&prefix) && file_name.ends_with(".sqlite3.partial")) {
            continue;
        }
        let stale = entry
            .metadata()
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| modified.elapsed().is_ok_and(|age| age >= STALE_PARTIAL));
        if stale && std::fs::remove_file(entry.path()).is_ok() {
            tracing::warn!(file = %entry.path().display(), "removed a partial backup an earlier migration left");
        }
    }
}

fn log_schema(conn: &Connection, database: &str) -> Result<(), StoreError> {
    let path = if database.is_empty() {
        ":memory:".to_string()
    } else {
        std::fs::canonicalize(database)?.display().to_string()
    };
    let mut stmt = conn.prepare(
        "SELECT version, applied_at, backup_path FROM schema_migrations ORDER BY version",
    )?;
    let history = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    tracing::info!(database = %path, schema_version = VERSION, migrations = ?history, "cache schema verified");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS messages(id TEXT PRIMARY KEY, channel_id TEXT NOT NULL, content TEXT NOT NULL, message_json TEXT, fetched_at TEXT); CREATE TABLE IF NOT EXISTS channels(id TEXT PRIMARY KEY, last_message_id TEXT); CREATE INDEX IF NOT EXISTS messages_channel_idx ON messages(channel_id, CAST(id AS INTEGER)); CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(message_id UNINDEXED, content, tokenize='trigram');";

    fn partials(dir: &Path) -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|entry| entry.unwrap().file_name().into_string().ok())
            .filter(|name| name.ends_with(".partial"))
            .collect()
    }

    #[test]
    fn a_failed_backup_leaves_no_partial_copy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE t(x); BEGIN;").unwrap();
        assert!(
            backup(&conn, path.to_str().unwrap()).is_err(),
            "VACUUM INTO fails inside a transaction"
        );
        assert!(partials(dir.path()).is_empty());
    }

    #[test]
    fn stale_partial_backups_are_removed_on_the_next_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        let mut conn = Connection::open(&path).unwrap();
        let stale = dir
            .path()
            .join("cache.sqlite3.backup-v3-1-2.sqlite3.partial");
        let fresh = dir
            .path()
            .join("cache.sqlite3.backup-v3-3-4.sqlite3.partial");
        let unrelated = dir
            .path()
            .join("other.sqlite3.backup-v3-1-2.sqlite3.partial");
        for file in [&stale, &fresh, &unrelated] {
            std::fs::write(file, b"partial").unwrap();
        }
        let old = SystemTime::now() - STALE_PARTIAL - Duration::from_secs(60);
        for file in [&stale, &unrelated] {
            std::fs::File::options()
                .write(true)
                .open(file)
                .unwrap()
                .set_modified(old)
                .unwrap();
        }
        migrate(&mut conn, SCHEMA).unwrap();
        let mut left = partials(dir.path());
        left.sort();
        assert_eq!(
            left,
            [
                "cache.sqlite3.backup-v3-3-4.sqlite3.partial",
                "other.sqlite3.backup-v3-1-2.sqlite3.partial"
            ],
            "only this database's stale partial goes"
        );
    }

    #[test]
    fn version_three_mixed_timestamp_does_not_become_body_success() {
        let mut conn = Connection::open_in_memory().unwrap();
        let schema = format!("{SCHEMA} CREATE TABLE IF NOT EXISTS channel_sync(channel_id TEXT PRIMARY KEY,last_fetched_at TEXT,last_synced_message_id TEXT,metadata_fetched_at TEXT,body_fetch_attempted_at TEXT,body_last_success_at TEXT);");
        let old = schema
            .replace("    metadata_fetched_at TEXT,\n", "")
            .replace("    body_fetch_attempted_at TEXT,\n", "")
            .replace("    body_last_success_at TEXT,\n", "")
            .replace(
                ",metadata_fetched_at TEXT,body_fetch_attempted_at TEXT,body_last_success_at TEXT",
                "",
            );
        conn.execute_batch(&old).unwrap();
        conn.execute_batch(HISTORY).unwrap();
        conn.execute_batch("INSERT INTO schema_migrations(version,applied_at) VALUES(3,'2026-01-01'); PRAGMA user_version=3; INSERT INTO channel_sync(channel_id,last_fetched_at,last_synced_message_id) VALUES('1','2026-01-01','10');").unwrap();
        migrate(&mut conn, &schema).unwrap();
        migrate(&mut conn, &schema).unwrap();
        let row: (String, String, bool) = conn.query_row("SELECT last_fetched_at,last_synced_message_id,metadata_fetched_at IS NULL AND body_fetch_attempted_at IS NULL AND body_last_success_at IS NULL FROM channel_sync", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(row, ("2026-01-01".into(), "10".into(), true));
        assert_eq!(schema_version(&conn).unwrap(), VERSION);
    }

    #[test]
    fn version_seven_releases_discovery_blocks_except_thread_parents_with_a_backup() {
        let schema = format!("{SCHEMA} CREATE TABLE IF NOT EXISTS account_discovery_checkpoints(account_user_id TEXT NOT NULL, scope_key TEXT NOT NULL, state_json TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY(account_user_id,scope_key));");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v6.sqlite3");
        let mut conn = Connection::open(&path).unwrap();
        conn.execute_batch(&schema).unwrap();
        conn.execute_batch(HISTORY).unwrap();
        conn.execute_batch("INSERT INTO schema_migrations(version,applied_at) VALUES(6,'2026-01-01'); PRAGMA user_version=6;").unwrap();
        let rows = [
            ("me", "a", serde_json::json!({"pending":[{"Dms":null}],"completed_at":null,"failures":[{"code":"forbidden"}],"blocked":["guild_inventory","dm_inventory","guild:1","channel:2","thread_parent:3","thread_parent:4"]}).to_string()),
            ("me", "b", serde_json::json!({"pending":[],"completed_at":"2026-01-01","failures":[],"blocked":["thread_parent:5","guild_inventory",7]}).to_string()),
            ("me", "c", "not json".to_owned()),
            ("me", "d", serde_json::json!({"pending":[],"failures":[]}).to_string()),
        ];
        for (user, scope, state) in &rows {
            conn.execute(
                "INSERT INTO account_discovery_checkpoints VALUES(?1,?2,?3,'2026-01-01')",
                rusqlite::params![user, scope, state],
            )
            .unwrap();
        }
        migrate(&mut conn, &schema).unwrap();
        migrate(&mut conn, &schema).unwrap();
        let state = |scope: &str| -> String {
            conn.query_row(
                "SELECT state_json FROM account_discovery_checkpoints WHERE scope_key=?1",
                [scope],
                |row| row.get(0),
            )
            .unwrap()
        };
        let a: serde_json::Value = serde_json::from_str(&state("a")).unwrap();
        assert_eq!(
            a["blocked"],
            serde_json::json!(["thread_parent:3", "thread_parent:4"])
        );
        assert_eq!(a["pending"], serde_json::json!([{"Dms":null}]));
        assert_eq!(a["failures"], serde_json::json!([{"code":"forbidden"}]));
        let b: serde_json::Value = serde_json::from_str(&state("b")).unwrap();
        assert_eq!(b["blocked"], serde_json::json!(["thread_parent:5"]));
        assert_eq!(state("c"), "not json");
        assert_eq!(state("d"), rows[3].2);
        assert_eq!(schema_version(&conn).unwrap(), VERSION);
        let backup: Option<String> = conn
            .query_row(
                "SELECT backup_path FROM schema_migrations WHERE version=?1",
                [VERSION],
                |row| row.get(0),
            )
            .unwrap();
        let backup = Connection::open(backup.expect("populated cache is backed up")).unwrap();
        let retained: String = backup
            .query_row(
                "SELECT state_json FROM account_discovery_checkpoints WHERE scope_key='a'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            retained.contains("guild_inventory"),
            "backup keeps the old blocks"
        );
    }

    #[test]
    fn legacy_rows_keep_unknown_metadata_and_migration_is_repeatable() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE messages(id TEXT PRIMARY KEY, channel_id TEXT NOT NULL, content TEXT NOT NULL); CREATE TABLE channels(id TEXT PRIMARY KEY); INSERT INTO messages VALUES('1','2','legacy content');").unwrap();
        migrate(&mut conn, SCHEMA).unwrap();
        migrate(&mut conn, SCHEMA).unwrap();
        let missing: bool = conn
            .query_row(
                "SELECT message_json IS NULL AND fetched_at IS NULL FROM messages",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(missing);
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM schema_migrations", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'legacy'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
    }

    #[test]
    fn malformed_existing_columns_roll_back_all_changes() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE messages(id TEXT PRIMARY KEY, channel_id INTEGER NOT NULL, content TEXT NOT NULL); CREATE TABLE channels(id TEXT PRIMARY KEY);").unwrap();
        assert!(migrate(&mut conn, SCHEMA).is_err());
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('messages') WHERE name='message_json'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn versioned_schema_is_validated_instead_of_silently_repaired() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA user_version=2; CREATE TABLE messages(id TEXT);")
            .unwrap();
        assert!(migrate(&mut conn, SCHEMA).is_err());
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='channels'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }

    #[test]
    fn wrong_index_definition_rolls_back_added_columns() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE messages(id TEXT PRIMARY KEY, channel_id TEXT NOT NULL, content TEXT NOT NULL); CREATE TABLE channels(id TEXT PRIMARY KEY); CREATE INDEX messages_channel_idx ON messages(content);").unwrap();
        assert!(matches!(
            migrate(&mut conn, SCHEMA),
            Err(StoreError::Schema(_))
        ));
        assert!(!columns(&conn, "messages")
            .unwrap()
            .iter()
            .any(|c| c.name == "message_json"));
        assert_eq!(schema_version(&conn).unwrap(), 0);
    }

    #[test]
    fn version_one_and_unversioned_v2_are_adopted_without_resetting_data() {
        for version in [0, 1] {
            let mut conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(SCHEMA).unwrap();
            conn.execute(
                "INSERT INTO messages VALUES ('1','2','cached',NULL,NULL)",
                [],
            )
            .unwrap();
            conn.pragma_update(None, "user_version", version).unwrap();
            migrate(&mut conn, SCHEMA).unwrap();
            assert_eq!(schema_version(&conn).unwrap(), VERSION);
            assert_eq!(
                conn.query_row("SELECT content FROM messages", [], |row| row
                    .get::<_, String>(0))
                    .unwrap(),
                "cached"
            );
        }
    }

    #[test]
    fn unrelated_database_is_rejected_without_changes() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE unrelated(id INTEGER)")
            .unwrap();
        assert!(matches!(
            migrate(&mut conn, SCHEMA),
            Err(StoreError::Schema(_))
        ));
        assert!(!exists(&conn, "messages").unwrap());
    }

    #[test]
    fn version_two_requires_recorded_migration_history() {
        let mut conn = Connection::open_in_memory().unwrap();
        migrate(&mut conn, SCHEMA).unwrap();
        conn.execute("DELETE FROM schema_migrations", []).unwrap();
        assert!(matches!(
            migrate(&mut conn, SCHEMA),
            Err(StoreError::Schema(_))
        ));
    }

    #[test]
    fn adopting_unversioned_v2_preserves_existing_sync_and_cursor_rows() {
        let schema = format!("{SCHEMA} CREATE TABLE IF NOT EXISTS coverage(channel_id TEXT, from_id TEXT, to_id TEXT); CREATE TABLE IF NOT EXISTS channel_sync(channel_id TEXT PRIMARY KEY, last_synced_message_id TEXT); CREATE TABLE IF NOT EXISTS search_cursors(id INTEGER PRIMARY KEY, offset_value INTEGER NOT NULL);");
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(&schema).unwrap();
        conn.execute_batch("INSERT INTO coverage VALUES ('2','10','20'); INSERT INTO channel_sync VALUES ('2','20'); INSERT INTO search_cursors VALUES (1,5);").unwrap();
        for _ in 0..2 {
            migrate(&mut conn, &schema).unwrap();
        }
        assert_eq!(
            conn.query_row("SELECT to_id FROM coverage", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            "20"
        );
        assert_eq!(
            conn.query_row(
                "SELECT last_synced_message_id FROM channel_sync",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
            "20"
        );
        assert_eq!(
            conn.query_row("SELECT offset_value FROM search_cursors", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            5
        );
    }
}
