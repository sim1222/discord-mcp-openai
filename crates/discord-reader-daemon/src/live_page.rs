//! A page of channel history fetched live, validated against the request
//! that produced it, and the coverage it proves once saved.

use discord_api::{endpoints::MAX_MESSAGES_PER_PAGE, types::Message};
use discord_store::{Store, StoreError};

/// Why a live page cannot be trusted as an answer to its request.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum InvalidPage {
    #[error("message page contains a message of another channel")]
    ForeignMessage,
    #[error("message page contains an invalid message id")]
    InvalidId,
    #[error("message page contains a message outside the requested window")]
    OutsideWindow,
    #[error("message page contains more messages than requested")]
    TooManyMessages,
    #[error("message page contains the same message twice")]
    DuplicateMessage,
}

/// One validated `GET` messages page of a channel.
#[derive(Debug)]
pub(crate) struct LivePage {
    channel_id: String,
    messages: Vec<Message>,
    interval: Option<(String, String)>,
    history_end: bool,
}

impl LivePage {
    /// Validate `messages` returned for a request of `channel_id` with the
    /// exclusive message-id cursors `before` / `after` and page size `limit`.
    pub(crate) fn new(
        channel_id: &str,
        messages: Vec<Message>,
        before: Option<u64>,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Self, InvalidPage> {
        let requested = limit.min(u32::from(MAX_MESSAGES_PER_PAGE)) as usize;
        if requested > 0 && messages.len() > requested {
            return Err(InvalidPage::TooManyMessages);
        }
        let mut ids = Vec::with_capacity(messages.len());
        for message in &messages {
            if message.channel_id != channel_id {
                return Err(InvalidPage::ForeignMessage);
            }
            ids.push(snowflake(&message.id).ok_or(InvalidPage::InvalidId)?);
        }
        let mut unique = ids.clone();
        unique.sort_unstable();
        unique.dedup();
        if unique.len() != ids.len() {
            return Err(InvalidPage::DuplicateMessage);
        }
        let history_end = before.is_some() && messages.len() < requested;
        let outside =
            |id: &u64| before.is_some_and(|b| *id >= b) || after.is_some_and(|a| *id <= a);
        if ids.iter().any(outside) {
            return Err(InvalidPage::OutsideWindow);
        }
        let interval = ids.iter().min().zip(ids.iter().max()).map(|(low, high)| {
            let from = after.map_or(*low, |a| a + 1);
            let to = before.map_or(*high, |b| b - 1);
            (from.to_string(), to.to_string())
        });
        Ok(Self {
            channel_id: channel_id.to_owned(),
            messages,
            interval,
            history_end,
        })
    }

    /// The page's messages in the order Discord returned them.
    pub(crate) fn messages(&self) -> &[Message] {
        &self.messages
    }

    /// Save the messages and the coverage they prove, all or nothing.
    pub(crate) fn save(&self, store: &Store) -> Result<(), StoreError> {
        store.save_body_page(
            &self.channel_id,
            &self.messages,
            self.interval
                .as_ref()
                .map(|(low, high)| (low.as_str(), high.as_str())),
            &discord_store::sqlite::now_iso(),
            self.history_end,
        )
    }
}

fn snowflake(id: &str) -> Option<u64> {
    id.parse::<u64>().ok().filter(|id| *id > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(id: &str, channel: &str) -> Message {
        serde_json::from_value(serde_json::json!({
            "id": id, "channel_id": channel,
            "author": {"id": "7", "username": "alice"},
            "content": "hi", "timestamp": "2026-10-05T00:00:00.000000+00:00",
        }))
        .unwrap()
    }

    #[test]
    fn rejects_pages_that_do_not_answer_their_request() {
        let foreign = LivePage::new("200", vec![message("10", "201")], None, None, 50);
        assert_eq!(foreign.unwrap_err(), InvalidPage::ForeignMessage);
        let bad_id = LivePage::new("200", vec![message("x", "200")], None, None, 50);
        assert_eq!(bad_id.unwrap_err(), InvalidPage::InvalidId);
        let before = LivePage::new("200", vec![message("10", "200")], Some(10), None, 50);
        assert_eq!(before.unwrap_err(), InvalidPage::OutsideWindow);
        let after = LivePage::new("200", vec![message("10", "200")], None, Some(10), 50);
        assert_eq!(after.unwrap_err(), InvalidPage::OutsideWindow);
        let two = vec![message("10", "200"), message("11", "200")];
        let too_many = LivePage::new("200", two, None, None, 1);
        assert_eq!(too_many.unwrap_err(), InvalidPage::TooManyMessages);
        let twice = vec![message("10", "200"), message("10", "200")];
        let duplicate = LivePage::new("200", twice, None, None, 50);
        assert_eq!(duplicate.unwrap_err(), InvalidPage::DuplicateMessage);
    }

    #[test]
    fn accepts_empty_and_unordered_pages() {
        assert!(LivePage::new("200", Vec::new(), Some(10), None, 50).is_ok());
        let unordered = vec![message("12", "200"), message("11", "200")];
        assert!(LivePage::new("200", unordered, None, Some(0), 50).is_ok());
    }

    #[test]
    fn saved_pages_cover_up_to_their_cursors() {
        let store = Store::open_in_memory().unwrap();
        let older = vec![message("12", "200"), message("15", "200")];
        LivePage::new("200", older, Some(20), None, 50)
            .unwrap()
            .save(&store)
            .unwrap();
        let newer = vec![message("40", "202")];
        LivePage::new("202", newer, None, Some(30), 50)
            .unwrap()
            .save(&store)
            .unwrap();
        let coverage = store.coverage("200").unwrap();
        assert_eq!(
            (coverage[0].from_id.as_str(), coverage[0].to_id.as_str()),
            ("12", "19")
        );
        let coverage = store.coverage("202").unwrap();
        assert_eq!(
            (coverage[0].from_id.as_str(), coverage[0].to_id.as_str()),
            ("31", "40")
        );

        let newest = LivePage::new("201", vec![message("30", "201")], None, None, 50).unwrap();
        assert_eq!(newest.messages().len(), 1);
        newest.save(&store).unwrap();
        let coverage = store.coverage("201").unwrap();
        assert_eq!(
            (coverage[0].from_id.as_str(), coverage[0].to_id.as_str()),
            ("30", "30")
        );
    }
}
