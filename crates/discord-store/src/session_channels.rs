//! Channels a persistent Gateway session reports.
//!
//! Session writes never lower a channel's `last_message_id`: events arrive
//! out of order with REST pages, and a channel object may carry an older id
//! than the cache. Activity from events is also recorded per account, so a
//! target that was never read still counts as having unseen activity.

use discord_api::types::Channel;
use rusqlite::{params, Connection, OptionalExtension};

use super::account::enroll_target;
use super::{persist_channel, Store, StoreError};

/// Write `channel` in full, keeping the higher `last_message_id`.
fn persist_channel_raising(conn: &Connection, channel: &Channel) -> Result<(), StoreError> {
    let held: Option<String> = conn
        .query_row(
            "SELECT last_message_id FROM channels WHERE id=?1",
            [&channel.id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let value = |id: Option<&str>| id.and_then(|id| id.parse::<u64>().ok()).unwrap_or(0);
    if value(held.as_deref()) > value(channel.last_message_id.as_deref()) {
        let mut channel = channel.clone();
        channel.last_message_id = held;
        persist_channel(conn, &channel)
    } else {
        persist_channel(conn, channel)
    }
}

impl Store {
    /// Cache channels the session reports and enroll them as targets of
    /// `user`'s latest inventory generation, in one transaction. Rows never
    /// lose a newer `last_message_id`. Without an inventory nothing is
    /// enrolled. Returns how many targets were enrolled or refreshed.
    pub fn observe_session_channels(
        &self,
        user: &str,
        channels: &[Channel],
        at: &str,
    ) -> Result<usize, StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        let generation: Option<String> = tx
            .query_row(
                "SELECT generation FROM account_inventory WHERE account_user_id=?1 ORDER BY started_at DESC,rowid DESC LIMIT 1",
                [user],
                |row| row.get(0),
            )
            .optional()?;
        let mut enrolled = 0;
        for channel in channels {
            persist_channel_raising(&tx, channel)?;
            if let Some(generation) = generation.as_deref() {
                enrolled += usize::from(enroll_target(&tx, user, generation, channel, at)?);
            }
        }
        tx.commit()?;
        Ok(enrolled)
    }

    /// Raise cached channels' `last_message_id` from session activity, and
    /// record the activity for `user`. Channels without a cached row are
    /// skipped. Returns how many were skipped.
    pub fn raise_channel_activity(
        &self,
        user: &str,
        activity: &[(String, String)],
        at: &str,
    ) -> Result<usize, StoreError> {
        let conn = self.writer()?;
        let tx = conn.unchecked_transaction()?;
        let mut unknown = 0;
        for (channel, message) in activity {
            let known: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM channels WHERE id=?1)",
                [channel],
                |row| row.get(0),
            )?;
            if !known {
                unknown += 1;
                continue;
            }
            tx.execute(
                "UPDATE channels SET last_message_id=?2 WHERE id=?1
                 AND (last_message_id IS NULL OR CAST(last_message_id AS INTEGER)<CAST(?2 AS INTEGER))",
                params![channel, message],
            )?;
            tx.execute(
                "INSERT INTO gateway_channel_activity(account_user_id,channel_id,last_message_id,observed_at) VALUES(?1,?2,?3,?4)
                 ON CONFLICT(account_user_id,channel_id) DO UPDATE SET
                   last_message_id=CASE WHEN CAST(excluded.last_message_id AS INTEGER)>CAST(gateway_channel_activity.last_message_id AS INTEGER)
                     THEN excluded.last_message_id ELSE gateway_channel_activity.last_message_id END,
                   observed_at=excluded.observed_at",
                params![user, channel, message, at],
            )?;
        }
        tx.commit()?;
        Ok(unknown)
    }
}

#[cfg(test)]
mod tests {
    use crate::sqlite::Store;
    use discord_api::types::Channel;
    use serde_json::json;

    fn channel(value: serde_json::Value) -> Channel {
        serde_json::from_value(value).unwrap()
    }

    fn last_message(store: &Store, id: &str) -> Option<String> {
        store
            .reader()
            .unwrap()
            .query_row(
                "SELECT last_message_id FROM channels WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn enrolled(store: &Store, user: &str) -> Vec<(String, Option<String>)> {
        let conn = store.reader().unwrap();
        let mut stmt = conn
            .prepare("SELECT channel_id,parent_id FROM account_targets WHERE account_user_id=?1 ORDER BY channel_id")
            .unwrap();
        stmt.query_map([user], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn session_channels_never_lower_activity_and_enroll_with_the_inventory() {
        let store = Store::open_in_memory().unwrap();
        store
            .upsert_channel(&channel(
                json!({"id":"100","type":0,"guild_id":"42","last_message_id":"95"}),
            ))
            .unwrap();
        let batch = [
            channel(
                json!({"id":"100","type":0,"guild_id":"42","name":"renamed","last_message_id":"90"}),
            ),
            channel(json!({"id":"110","type":11,"guild_id":"42","parent_id":"100"})),
            channel(json!({"id":"4","type":4,"guild_id":"42"})),
        ];
        assert_eq!(
            store.observe_session_channels("7", &batch, "t1").unwrap(),
            0,
            "no inventory yet"
        );
        assert_eq!(last_message(&store, "100").as_deref(), Some("95"));
        store.begin_account_inventory("7", "g1", "t0").unwrap();
        assert_eq!(
            store.observe_session_channels("7", &batch, "t1").unwrap(),
            2
        );
        assert_eq!(
            enrolled(&store, "7"),
            [("100".into(), None), ("110".into(), Some("100".into()))],
            "the thread sits beside its parent; categories are not targets"
        );
        assert_eq!(last_message(&store, "100").as_deref(), Some("95"));
        store
            .observe_session_channels(
                "7",
                &[channel(
                    json!({"id":"100","type":0,"guild_id":"42","last_message_id":"99"}),
                )],
                "t2",
            )
            .unwrap();
        assert_eq!(last_message(&store, "100").as_deref(), Some("99"));
    }

    #[test]
    fn activity_is_raise_only_and_skips_unknown_channels() {
        let store = Store::open_in_memory().unwrap();
        store
            .upsert_channel(&channel(
                json!({"id":"100","type":0,"last_message_id":"95"}),
            ))
            .unwrap();
        let skipped = store
            .raise_channel_activity(
                "7",
                &[("100".into(), "90".into()), ("999".into(), "5".into())],
                "t1",
            )
            .unwrap();
        assert_eq!(skipped, 1);
        assert_eq!(last_message(&store, "100").as_deref(), Some("95"));
        store
            .raise_channel_activity("7", &[("100".into(), "120".into())], "t2")
            .unwrap();
        assert_eq!(last_message(&store, "100").as_deref(), Some("120"));
        let recorded: String = store
            .reader()
            .unwrap()
            .query_row(
                "SELECT last_message_id FROM gateway_channel_activity WHERE account_user_id='7' AND channel_id='100'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(recorded, "120");
        assert_eq!(
            store
                .raise_channel_activity("7", &[("999".into(), "6".into())], "t3")
                .unwrap(),
            1
        );
    }
}
