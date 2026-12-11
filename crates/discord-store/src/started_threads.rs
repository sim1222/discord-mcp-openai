//! Threads announced by the starter messages of saved history pages.
//!
//! A message that starts a thread carries the thread object. Saving the page
//! caches that thread and enrolls it beside its parent in every account
//! ledger that already holds the parent, so active threads are found without
//! another request.

use discord_api::types::{Channel, Message};
use rusqlite::{params, Connection, OptionalExtension};

use super::{persist_channel, StoreError};

/// Cache and enroll the threads that `messages`, saved as a page of
/// `page_channel`, announce. A thread object that is not a thread of
/// `page_channel` is skipped: it never fails the page.
pub(crate) fn record_started_threads(
    conn: &Connection,
    page_channel: &str,
    messages: &[Message],
    at: &str,
) -> Result<(), StoreError> {
    for mut thread in messages
        .iter()
        .filter_map(|message| thread_of(message.thread.as_ref()?, page_channel))
    {
        if thread.guild_id.is_none() {
            thread.guild_id = conn
                .query_row(
                    "SELECT guild_id FROM channels WHERE id=?1",
                    [page_channel],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten();
        }
        persist_channel(conn, &thread)?;
        // The same row discovery writes, once per ledger holding the parent.
        conn.execute(
            "INSERT INTO account_targets(account_user_id,channel_id,guild_id,parent_id,kind,generation,first_discovered_at,last_seen_at,next_check_at)
             SELECT account_user_id,?1,COALESCE(?2,guild_id),?3,?4,generation,?5,?5,?5 FROM account_targets WHERE channel_id=?3
             ON CONFLICT(account_user_id,channel_id) DO UPDATE SET guild_id=excluded.guild_id,parent_id=excluded.parent_id,kind=excluded.kind,generation=excluded.generation,last_seen_at=excluded.last_seen_at",
            params![thread.id, thread.guild_id, page_channel, thread.kind, at],
        )?;
    }
    Ok(())
}

/// `thread` as a thread of `page_channel`, or `None` when it is not one.
fn thread_of(thread: &Channel, page_channel: &str) -> Option<Channel> {
    let snowflake =
        (1..=20).contains(&thread.id.len()) && thread.id.bytes().all(|b| b.is_ascii_digit());
    let parent = thread.parent_id.as_deref().unwrap_or(page_channel);
    (snowflake && matches!(thread.kind, 10..=12) && parent == page_channel).then(|| Channel {
        parent_id: Some(page_channel.to_owned()),
        ..thread.clone()
    })
}

#[cfg(test)]
mod tests {
    use crate::sqlite::account::TargetCheckpoint;
    use crate::sqlite::{ChannelGuild, Store};
    use discord_api::types::{Channel, Message};
    use serde_json::{json, Value};

    fn channel(id: &str, kind: i64) -> Channel {
        serde_json::from_value(json!({"id":id,"type":kind,"guild_id":"42"})).unwrap()
    }

    fn starter(id: &str, channel_id: &str, thread: Value) -> Message {
        serde_json::from_value(json!({
            "id": id, "channel_id": channel_id,
            "author": {"id": "7", "username": "alice"},
            "content": "starts a thread", "timestamp": "2026-10-05T00:00:00.000000+00:00",
            "thread": thread,
        }))
        .unwrap()
    }

    fn enrolled(store: &Store, parent: &str) {
        store.upsert_channel(&channel(parent, 0)).unwrap();
        store
            .begin_account_inventory("me", "gen-1", "2026-01-01")
            .unwrap();
        store
            .observe_account_targets("me", "gen-1", &[channel(parent, 0)], "2026-01-01")
            .unwrap();
    }

    fn checkpoint() -> TargetCheckpoint {
        TargetCheckpoint {
            backfill_before: Some("500".into()),
            increment_after: Some("500".into()),
            checked_at: "2026-01-03".into(),
            next_check_at: Some("2026-01-03".into()),
            history_status: "partial".into(),
            next_direction: "backfill".into(),
            page_interval: None,
            activity_checked_through: None,
        }
    }

    #[test]
    fn a_saved_starter_message_enrolls_its_thread_beside_the_parent() {
        let store = Store::open_in_memory().unwrap();
        enrolled(&store, "100");
        let page = [starter(
            "500",
            "100",
            json!({"id":"500","type":11,"guild_id":"42","parent_id":"100","name":"design"}),
        )];
        store
            .save_body_page("100", &page, None, "2026-01-02", false)
            .unwrap();
        assert_eq!(
            store.channel_guild("500").unwrap(),
            ChannelGuild::Guild("42".into())
        );
        let targets = store.account_targets("me").unwrap();
        let thread = targets.iter().find(|t| t.channel_id == "500").unwrap();
        assert_eq!(thread.parent_id.as_deref(), Some("100"));
        assert_eq!(thread.guild_id.as_deref(), Some("42"));
        assert_eq!(thread.kind, 11);
        assert_eq!(thread.generation, "gen-1");
        assert_eq!(thread.history_status, "unfetched");
        assert_eq!(thread.first_discovered_at, "2026-01-02");
    }

    #[test]
    fn an_account_page_enrolls_the_threads_it_announces() {
        let store = Store::open_in_memory().unwrap();
        enrolled(&store, "100");
        // Without its own parent_id and guild_id, the thread takes the page's.
        let page = [starter("500", "100", json!({"id":"500","type":11}))];
        store
            .save_account_page("me", "100", &page, &checkpoint())
            .unwrap();
        let targets = store.account_targets("me").unwrap();
        let thread = targets.iter().find(|t| t.channel_id == "500").unwrap();
        assert_eq!(thread.parent_id.as_deref(), Some("100"));
        assert_eq!(thread.guild_id.as_deref(), Some("42"));
        assert_eq!(
            store.channel_guild("500").unwrap(),
            ChannelGuild::Guild("42".into())
        );
    }

    #[test]
    fn a_thread_without_an_enrolled_parent_is_only_cached() {
        let store = Store::open_in_memory().unwrap();
        store.upsert_channel(&channel("100", 0)).unwrap();
        let page = [starter(
            "500",
            "100",
            json!({"id":"500","type":11,"guild_id":"42","parent_id":"100"}),
        )];
        store
            .save_body_page("100", &page, None, "2026-01-02", false)
            .unwrap();
        assert_eq!(
            store.channel_guild("500").unwrap(),
            ChannelGuild::Guild("42".into())
        );
        assert!(store.account_targets("me").unwrap().is_empty());
    }

    #[test]
    fn an_enrolled_threads_retrieval_state_is_left_alone() {
        let store = Store::open_in_memory().unwrap();
        enrolled(&store, "100");
        store
            .observe_account_targets("me", "gen-1", &[channel("500", 11)], "2026-01-01")
            .unwrap();
        store
            .save_account_page("me", "500", &[], &checkpoint())
            .unwrap();
        let page = [starter(
            "500",
            "100",
            json!({"id":"500","type":11,"guild_id":"42","parent_id":"100"}),
        )];
        store
            .save_body_page("100", &page, None, "2026-01-04", false)
            .unwrap();
        let targets = store.account_targets("me").unwrap();
        let thread = targets.iter().find(|t| t.channel_id == "500").unwrap();
        assert_eq!(thread.backfill_before.as_deref(), Some("500"));
        assert_eq!(thread.increment_after.as_deref(), Some("500"));
        assert_eq!(thread.history_status, "partial");
        assert_eq!(thread.next_check_at.as_deref(), Some("2026-01-03"));
        assert_eq!(thread.first_discovered_at, "2026-01-01");
        assert_eq!(thread.last_seen_at, "2026-01-04");
        assert_eq!(thread.parent_id.as_deref(), Some("100"));
    }

    #[test]
    fn thread_objects_that_are_not_threads_of_the_page_are_skipped() {
        let store = Store::open_in_memory().unwrap();
        enrolled(&store, "100");
        let page = [
            // Not a thread kind.
            starter("501", "100", json!({"id":"501","type":0,"parent_id":"100"})),
            // A thread of another channel.
            starter(
                "502",
                "100",
                json!({"id":"502","type":11,"parent_id":"999"}),
            ),
            // Not a snowflake.
            starter(
                "503",
                "100",
                json!({"id":"x&y","type":11,"parent_id":"100"}),
            ),
        ];
        store
            .save_body_page("100", &page, None, "2026-01-02", false)
            .unwrap();
        for id in ["501", "502", "x&y"] {
            assert_eq!(store.channel_guild(id).unwrap(), ChannelGuild::Unknown);
        }
        let targets = store.account_targets("me").unwrap();
        assert_eq!(targets.len(), 1, "{targets:?}");
    }
}
