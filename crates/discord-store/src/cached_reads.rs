//! Cache-only answers for interactive reads served while Discord is unavailable.

use discord_api::types::DmView;
use rusqlite::params;
use serde_json::{json, Value};

use super::{row_to_message, MessageRow, Store, StoreError};

/// Retained per-account key; the discovery checkpoint table is a generic
/// account-scoped JSON store and this key never collides with inventory scopes.
const DM_LIST_KEY: &str = "interactive-dm-list-v1";

/// The DM list Discord last returned for one account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmListSnapshot {
    pub dms: Vec<DmView>,
    pub observed_at: String,
}

impl Store {
    /// Replace the retained DM list of `user` with a complete live observation.
    pub fn save_dm_list_snapshot(
        &self,
        user: &str,
        dms: &[DmView],
        observed_at: &str,
    ) -> Result<(), StoreError> {
        let state = json!({"dm_list": {"observed_at": observed_at, "dms": dms}});
        self.save_account_discovery_checkpoint(user, DM_LIST_KEY, &state, observed_at)
    }

    /// The last complete DM list observed for `user`, or `None` when never observed.
    pub fn dm_list_snapshot(&self, user: &str) -> Result<Option<DmListSnapshot>, StoreError> {
        let Some(state) = self.account_discovery_checkpoint(user, DM_LIST_KEY)? else {
            return Ok(None);
        };
        let invalid = || StoreError::Data("invalid retained dm list".into());
        let list = state.get("dm_list").ok_or_else(invalid)?;
        let observed_at = list["observed_at"].as_str().ok_or_else(invalid)?.to_owned();
        let dms = serde_json::from_value(list.get("dms").cloned().unwrap_or(Value::Null))
            .map_err(|_| invalid())?;
        Ok(Some(DmListSnapshot { dms, observed_at }))
    }

    /// Up to `limit` cached messages of a channel strictly after `after_id`, oldest first.
    pub fn channel_messages_after(
        &self,
        channel_id: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<Vec<MessageRow>, StoreError> {
        let conn = self.conn.lock().expect("store lock");
        let mut stmt = conn.prepare(
            "SELECT m.id, m.channel_id, m.guild_id, m.author_id, m.timestamp,
                    m.edited_timestamp, m.content, u.username, u.global_name,
                    m.message_json, m.fetched_at
             FROM messages m
             LEFT JOIN users u ON u.id = m.author_id
             WHERE m.channel_id = ?1 AND CAST(m.id AS INTEGER) > CAST(?2 AS INTEGER)
             ORDER BY CAST(m.id AS INTEGER) ASC
             LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(params![channel_id, after_id, limit], row_to_message)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_api::types::{AuthorView, Message};

    fn dm(id: &str) -> DmView {
        DmView {
            channel_id: id.into(),
            kind: 1,
            name: None,
            participants: vec![AuthorView {
                id: "7".into(),
                name: "alice".into(),
            }],
            last_message_id: Some("90".into()),
        }
    }

    fn message(id: &str, channel: &str) -> Message {
        Message {
            id: id.into(),
            channel_id: channel.into(),
            timestamp: "2026-10-05T00:00:00Z".into(),
            ..Message::default()
        }
    }

    #[test]
    fn dm_list_distinguishes_never_observed_from_observed_empty() {
        let store = Store::open_in_memory().unwrap();
        assert!(store.dm_list_snapshot("1").unwrap().is_none());
        store
            .save_dm_list_snapshot("1", &[], "2026-01-01T00:00:00Z")
            .unwrap();
        let empty = store.dm_list_snapshot("1").unwrap().unwrap();
        assert!(empty.dms.is_empty());
        assert_eq!(empty.observed_at, "2026-01-01T00:00:00Z");
        assert!(store.dm_list_snapshot("2").unwrap().is_none());
    }

    #[test]
    fn dm_list_snapshot_survives_reopen_and_keeps_discovery_blocks_unaffected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite3");
        {
            let store = Store::open(&path).unwrap();
            store
                .save_dm_list_snapshot("1", &[dm("300")], "2026-01-01T00:00:00Z")
                .unwrap();
            store
                .save_dm_list_snapshot("1", &[dm("301"), dm("302")], "2026-01-02T00:00:00Z")
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        let snapshot = store.dm_list_snapshot("1").unwrap().unwrap();
        assert_eq!(snapshot.dms, vec![dm("301"), dm("302")]);
        assert_eq!(snapshot.observed_at, "2026-01-02T00:00:00Z");
        assert!(store
            .account_discovery_blocked_operations("1")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn messages_after_are_exclusive_oldest_first_and_channel_scoped() {
        let store = Store::open_in_memory().unwrap();
        for (id, channel) in [("8", "200"), ("9", "200"), ("10", "200"), ("11", "200")] {
            store.insert_message(&message(id, channel)).unwrap();
        }
        store.insert_message(&message("12", "201")).unwrap();
        let ids: Vec<_> = store
            .channel_messages_after("200", "8", 2)
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect();
        assert_eq!(ids, ["9", "10"]);
        assert!(store
            .channel_messages_after("200", "11", 10)
            .unwrap()
            .is_empty());
    }
}
