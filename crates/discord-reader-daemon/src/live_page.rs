//! A page of channel history fetched live, validated against the request
//! that produced it, and the coverage it proves once saved.

use discord_api::types::Message;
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
    /// exclusive cursors `before` / `after` and page size `limit`.
    pub(crate) fn new(
        channel_id: &str,
        messages: Vec<Message>,
        before: Option<&str>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Self, InvalidPage> {
        let mut ids = Vec::with_capacity(messages.len());
        for message in &messages {
            if message.channel_id != channel_id {
                return Err(InvalidPage::ForeignMessage);
            }
            ids.push(snowflake(&message.id).ok_or(InvalidPage::InvalidId)?);
        }
        let history_end = before.is_some() && messages.len() < limit.min(100) as usize;
        let before = before.and_then(|id| id.parse::<u64>().ok());
        let after = after.and_then(|id| id.parse::<u64>().ok());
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
        let before = LivePage::new("200", vec![message("10", "200")], Some("10"), None, 50);
        assert_eq!(before.unwrap_err(), InvalidPage::OutsideWindow);
        let after = LivePage::new("200", vec![message("10", "200")], None, Some("10"), 50);
        assert_eq!(after.unwrap_err(), InvalidPage::OutsideWindow);
    }

    #[test]
    fn saved_pages_cover_up_to_their_cursors() {
        let store = Store::open_in_memory().unwrap();
        let page = vec![message("12", "200"), message("15", "200")];
        LivePage::new("200", page, Some("20"), Some("10"), 50)
            .unwrap()
            .save(&store)
            .unwrap();
        let coverage = store.coverage("200").unwrap();
        assert_eq!(
            (coverage[0].from_id.as_str(), coverage[0].to_id.as_str()),
            ("11", "19")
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
