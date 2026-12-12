//! Persist the latest account read-state observation separately from message history.
//!
//! An observation is saved whole at a READY boundary. A session that follows
//! the account afterwards saves only the read-state rows that changed, beside
//! it; loading overlays them. Each such save holds every row that changed
//! since the one before, so the overlaid observation is as of the newest.

use super::{Store, StoreError};
use discord_api::account_observation::{AccountObservation, ReadStateObservation};
use rusqlite::{params, OptionalExtension};

impl Store {
    /// Persist a source observation without allowing older requests to replace newer state.
    /// Read-state rows saved before it are dropped: it supersedes them.
    pub fn save_account_observation(
        &self,
        observation: &AccountObservation,
    ) -> Result<(), StoreError> {
        let json = serde_json::to_string(observation)
            .map_err(|error| StoreError::Data(error.to_string()))?;
        let conn = self.writer()?;
        let valid: Option<f64> =
            conn.query_row("SELECT julianday(?1)", [&observation.observed_at], |row| {
                row.get(0)
            })?;
        if valid.is_none() {
            return Err(StoreError::Data("invalid observation timestamp".into()));
        }
        let tx = conn.unchecked_transaction()?;
        let saved = tx.execute(
            "INSERT INTO account_observations(account_user_id,observed_at,observation_json) VALUES(?1,?2,?3) ON CONFLICT(account_user_id) DO UPDATE SET observed_at=excluded.observed_at,observation_json=excluded.observation_json WHERE julianday(excluded.observed_at)>=julianday(account_observations.observed_at)",
            params![observation.account_user_id, observation.observed_at, json],
        )?;
        if saved > 0 {
            tx.execute(
                "DELETE FROM gateway_read_states WHERE account_user_id=?1 AND julianday(observed_at)<=julianday(?2)",
                params![observation.account_user_id, observation.observed_at],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Persist the read-state `rows` of `user` that changed since its last
    /// save, as of `observed_at`. Only these rows are written.
    pub fn save_read_state_rows(
        &self,
        user: &str,
        rows: &[ReadStateObservation],
        observed_at: &str,
    ) -> Result<(), StoreError> {
        let conn = self.writer()?;
        let valid: Option<f64> =
            conn.query_row("SELECT julianday(?1)", [observed_at], |row| row.get(0))?;
        if valid.is_none() {
            return Err(StoreError::Data("invalid observation timestamp".into()));
        }
        let tx = conn.unchecked_transaction()?;
        for row in rows {
            let json =
                serde_json::to_string(row).map_err(|error| StoreError::Data(error.to_string()))?;
            tx.execute(
                "INSERT INTO gateway_read_states(account_user_id,channel_id,observed_at,row_json) VALUES(?1,?2,?3,?4)
                 ON CONFLICT(account_user_id,channel_id) DO UPDATE SET observed_at=excluded.observed_at,row_json=excluded.row_json",
                params![user, row.channel_id, observed_at, json],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Return the last saved account observation, preserving missing wire
    /// fields, with the read-state rows saved since overlaid (rows saved at
    /// its own time came after it: older ones were dropped when it was
    /// saved). It and every row are then as of the newest of those saves.
    pub fn load_account_observation(
        &self,
        user: &str,
    ) -> Result<Option<AccountObservation>, StoreError> {
        let conn = self.reader()?;
        let json: Option<(String, String)> = conn
            .query_row(
                "SELECT observation_json,observed_at FROM account_observations WHERE account_user_id=?1",
                [user],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((json, saved_at)) = json else {
            return Ok(None);
        };
        let mut observation: AccountObservation =
            serde_json::from_str(&json).map_err(|error| StoreError::Data(error.to_string()))?;
        let mut stmt = conn.prepare(
            "SELECT observed_at,row_json FROM gateway_read_states
             WHERE account_user_id=?1 AND julianday(observed_at)>=julianday(?2)
             ORDER BY julianday(observed_at)",
        )?;
        let changed = stmt
            .query_map(params![user, saved_at], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let Some(newest) = changed.last().map(|(at, _)| at.clone()) else {
            return Ok(Some(observation));
        };
        for (_, json) in changed {
            let row: ReadStateObservation =
                serde_json::from_str(&json).map_err(|error| StoreError::Data(error.to_string()))?;
            match observation
                .read_states
                .iter_mut()
                .find(|held| held.channel_id == row.channel_id)
            {
                Some(held) => *held = row,
                None => observation.read_states.push(row),
            }
        }
        for row in &mut observation.read_states {
            row.observed_at = newest.clone();
        }
        observation.observed_at = newest;
        Ok(Some(observation))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn observation(user: &str, at: &str) -> AccountObservation {
        serde_json::from_value(json!({
            "account_user_id":user,"observed_at":at,"version":"42","partial":false,
            "channels":[],"inventory_complete":false,
            "read_states":[{"channel_id":"200","last_read_message_id":"100",
                "discord_mention_count":0,"observed_at":at,"version":"42",
                "availability":"available","reason":null}]
        }))
        .unwrap()
    }

    #[test]
    fn observations_survive_reopen_and_are_isolated_by_account() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.sqlite");
        {
            let store = Store::open(&path).unwrap();
            store
                .save_account_observation(&observation("7", "2026-01-01T00:00:00Z"))
                .unwrap();
            store
                .save_account_observation(&observation("8", "2026-01-02T00:00:00Z"))
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        let loaded = store.load_account_observation("7").unwrap().unwrap();
        assert_eq!(loaded.read_states[0].discord_mention_count, Some(0));
        assert_eq!(loaded.version.as_deref(), Some("42"));
        assert_eq!(loaded.observed_at, "2026-01-01T00:00:00Z");
        assert!(store.load_account_observation("9").unwrap().is_none());
    }

    #[test]
    fn older_observations_cannot_replace_newer_state() {
        let store = Store::open_in_memory().unwrap();
        store
            .save_account_observation(&observation("7", "2026-01-02T00:00:00Z"))
            .unwrap();
        store
            .save_account_observation(&observation("7", "2026-01-01T00:00:00Z"))
            .unwrap();
        assert_eq!(
            store
                .load_account_observation("7")
                .unwrap()
                .unwrap()
                .observed_at,
            "2026-01-02T00:00:00Z"
        );
    }

    fn row(channel: &str, count: u64, at: &str) -> ReadStateObservation {
        ReadStateObservation {
            channel_id: channel.into(),
            last_read_message_id: Some("150".into()),
            discord_mention_count: Some(count),
            observed_at: at.into(),
            version: Some("43".into()),
            availability: "available".into(),
            reason: None,
        }
    }

    #[test]
    fn changed_rows_overlay_the_observation_and_a_new_one_supersedes_them() {
        let store = Store::open_in_memory().unwrap();
        store
            .save_account_observation(&observation("7", "2026-01-01T00:00:00Z"))
            .unwrap();
        store
            .save_read_state_rows(
                "7",
                &[row("200", 3, "x"), row("201", 1, "x")],
                "2026-01-01T00:01:00Z",
            )
            .unwrap();
        store
            .save_read_state_rows("7", &[row("201", 2, "x")], "2026-01-01T00:02:00Z")
            .unwrap();
        let loaded = store.load_account_observation("7").unwrap().unwrap();
        assert_eq!(loaded.observed_at, "2026-01-01T00:02:00Z");
        let counts: Vec<(&str, Option<u64>, &str)> = loaded
            .read_states
            .iter()
            .map(|r| {
                (
                    r.channel_id.as_str(),
                    r.discord_mention_count,
                    r.observed_at.as_str(),
                )
            })
            .collect();
        assert_eq!(
            counts,
            [
                ("200", Some(3), "2026-01-01T00:02:00Z"),
                ("201", Some(2), "2026-01-01T00:02:00Z")
            ]
        );
        store
            .save_account_observation(&observation("7", "2026-01-01T00:03:00Z"))
            .unwrap();
        let loaded = store.load_account_observation("7").unwrap().unwrap();
        assert_eq!(loaded.read_states.len(), 1, "the new READY supersedes them");
        assert_eq!(loaded.read_states[0].discord_mention_count, Some(0));
        let left: i64 = store
            .reader()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM gateway_read_states", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0);
    }
}
