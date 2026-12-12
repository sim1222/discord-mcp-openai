use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use super::*;

const ME: &str = "7";

fn mention(id: u64, channel: &str, guild: Option<&str>) -> Message {
    serde_json::from_value(json!({
        "id": id.to_string(), "channel_id": channel, "guild_id": guild,
        "author": {"id": "8", "username": "bob"}, "content": format!("<@{ME}> {id}"),
        "timestamp": "2026-12-13T00:00:00.000000+00:00", "mentions": [{"id": ME}],
    }))
    .unwrap()
}

/// Mentions `newest`, `newest - 1`, ... in `channel`, `count` of them.
fn page(newest: u64, count: u64, channel: &str) -> Vec<Message> {
    (0..count)
        .map(|offset| mention(newest - offset, channel, Some("100")))
        .collect()
}

#[derive(Default)]
struct FakeInbox {
    pages: Mutex<VecDeque<Result<Vec<Message>, MentionsPageError>>>,
    asked: Mutex<Vec<(Option<String>, std::time::Instant)>>,
    channels: Mutex<HashMap<String, Result<Channel, ChannelLookupError>>>,
    looked_up: Mutex<Vec<String>>,
    refusal: Option<Duration>,
}

impl FakeInbox {
    fn with_pages(pages: Vec<Vec<Message>>) -> Self {
        Self {
            pages: Mutex::new(pages.into_iter().map(Ok).collect()),
            ..Self::default()
        }
    }

    fn befores(&self) -> Vec<Option<String>> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .map(|(before, _)| before.clone())
            .collect()
    }
}

#[async_trait::async_trait]
impl MentionsSource for FakeInbox {
    async fn page(&self, before: Option<&str>) -> Result<Vec<Message>, MentionsPageError> {
        self.asked
            .lock()
            .unwrap()
            .push((before.map(str::to_owned), std::time::Instant::now()));
        self.pages
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    async fn channel(&self, channel_id: &str) -> Result<Channel, ChannelLookupError> {
        self.looked_up.lock().unwrap().push(channel_id.to_owned());
        self.channels
            .lock()
            .unwrap()
            .remove(channel_id)
            .unwrap_or(Err(ChannelLookupError::InvalidResponse))
    }

    fn budget_refusal(&self) -> Option<Duration> {
        self.refusal
    }
}

fn policy() -> MentionsInboxPolicy {
    MentionsInboxPolicy {
        page_spacing: Duration::ZERO,
        ..MentionsInboxPolicy::default()
    }
}

/// A store that knows guild 100's text channel 200 as a target of `ME`.
fn store_with_channel() -> Arc<Store> {
    let store = Arc::new(Store::open_in_memory().unwrap());
    store
        .begin_account_inventory(ME, "g", "2026-12-01")
        .unwrap();
    let channel: Channel =
        serde_json::from_value(json!({"id":"200","type":0,"guild_id":"100"})).unwrap();
    // As discovery does: the channel row, then the target.
    store.upsert_channel(&channel).unwrap();
    store
        .observe_account_targets(ME, "g", &[channel], "2026-12-01")
        .unwrap();
    store
}

fn state(store: &Store) -> Value {
    store.mentions_inbox_state(ME).unwrap().unwrap()
}

fn held(store: &Store, id: u64) -> bool {
    store.get_message(&id.to_string()).unwrap().is_some()
}

fn api_error(error: discord_api::DiscordError) -> Box<ApiError> {
    Box::new(ApiError::from_discord_error(&error, None))
}

/// Due targets in schedule order, priority lane first.
fn due(store: &Store) -> Vec<discord_store::sqlite::account::AccountTarget> {
    store
        .due_account_schedule(
            ME,
            &discord_store::sqlite::now_iso(),
            Duration::from_secs(7 * 86_400),
            |_| true,
        )
        .unwrap()
        .collect()
}

fn target<'a>(
    targets: &'a [discord_store::sqlite::account::AccountTarget],
    id: &str,
) -> Option<&'a discord_store::sqlite::account::AccountTarget> {
    targets.iter().find(|target| target.channel_id == id)
}

#[tokio::test]
async fn the_first_poll_reads_one_page_saves_it_and_marks_the_channel() {
    let store = store_with_channel();
    let inbox = FakeInbox::with_pages(vec![page(500, 25, "200"), page(475, 25, "200")]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(inbox.befores(), vec![None], "the newest page only");
    assert_eq!(report["status"], "done");
    assert_eq!(report["stored"], 25);
    assert_eq!(report["channels_marked"], 1);
    assert!(held(&store, 500) && held(&store, 476));
    let state = state(&store);
    assert_eq!(state["newest_id"], "500");
    assert_eq!(state["covered_from_id"], "476");
    assert_eq!(state["covers_oldest"], false);
    let targets = due(&store);
    assert_eq!(
        target(&targets, "200")
            .unwrap()
            .known_activity_id
            .as_deref(),
        Some("500"),
        "the round sees unseen activity there"
    );
}

#[tokio::test]
async fn a_saved_mention_leaves_the_checkpoint_so_the_gap_is_still_read() {
    let store = store_with_channel();
    store
        .record_page_coverage("200", ("1", "300"), ("1", "300"), "2026-12-01", false)
        .unwrap();
    let before = store.channel_sync("200").unwrap().unwrap();
    poll(
        &FakeInbox::with_pages(vec![vec![mention(900, "200", Some("100"))]]),
        &JobCache::new(Arc::clone(&store)),
        ME,
        &policy(),
    )
    .await
    .unwrap();
    let after = store.channel_sync("200").unwrap().unwrap();
    assert_eq!(after.last_synced_message_id, before.last_synced_message_id);
    assert_eq!(store.coverage("200").unwrap().len(), 1);
    let changed = store.changed_channels_page(None, None, 10).unwrap();
    assert_eq!(changed, vec![("200".to_string(), Some("900".to_string()))]);
}

#[tokio::test]
async fn a_later_poll_pages_back_until_the_mark_and_stops_there() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    let first = FakeInbox::with_pages(vec![page(100, 25, "200")]);
    poll(&first, &cache, ME, &policy()).await.unwrap();
    rewind_attempt(&store);

    let later = FakeInbox::with_pages(vec![
        page(150, 25, "200"),
        page(125, 25, "200"),
        page(100, 25, "200"),
    ]);
    let report = poll(&later, &cache, ME, &policy()).await.unwrap();
    assert_eq!(
        later.befores(),
        vec![None, Some("126".into()), Some("101".into())]
    );
    assert_eq!(report["reached_held_mark"], true);
    assert_eq!(report["mentions_new"], 50);
    assert_eq!(state(&store)["newest_id"], "150");
    assert_eq!(
        state(&store)["covered_from_id"],
        "76",
        "coverage stays continuous"
    );
}

#[tokio::test]
async fn a_later_poll_that_fails_before_the_mark_keeps_the_mark() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    poll(
        &FakeInbox::with_pages(vec![page(100, 25, "200")]),
        &cache,
        ME,
        &policy(),
    )
    .await
    .unwrap();
    rewind_attempt(&store);

    let later = FakeInbox::with_pages(vec![page(150, 25, "200")]);
    later
        .pages
        .lock()
        .unwrap()
        .push_back(Err(MentionsPageError::Discord(api_error(
            discord_api::DiscordError::Api {
                status: 502,
                body: String::new(),
            },
        ))));
    let report = poll(&later, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["status"], "partial");
    assert_eq!(report["stored"], 25);
    assert!(held(&store, 150));
    // Mentions 101..=125 were not read: the next poll reads down to 100 again.
    assert_eq!(state(&store)["newest_id"], "100");
    assert_eq!(state(&store)["covered_from_id"], "76");
    rewind_attempt(&store);
    let next = FakeInbox::with_pages(vec![
        page(150, 25, "200"),
        page(125, 25, "200"),
        page(100, 25, "200"),
    ]);
    let report = poll(&next, &cache, ME, &policy()).await.unwrap();
    assert_eq!(
        next.befores(),
        vec![None, Some("126".into()), Some("101".into())]
    );
    assert_eq!(report["reached_held_mark"], true);
    assert_eq!(state(&store)["newest_id"], "150");
}

/// Moves the last attempt back past the interval.
fn rewind_attempt(store: &Store) {
    let mut state = state(store);
    state["last_attempt_at"] = json!("2026-01-01T00:00:00Z");
    store
        .save_mentions_inbox_state(ME, &state, "2026-01-01T00:00:00Z")
        .unwrap();
}

#[tokio::test]
async fn pages_are_spaced_like_the_inbox_scrolling() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    poll(
        &FakeInbox::with_pages(vec![page(100, 25, "200")]),
        &cache,
        ME,
        &policy(),
    )
    .await
    .unwrap();
    rewind_attempt(&store);
    let inbox = FakeInbox::with_pages(vec![page(150, 25, "200"), page(120, 25, "200")]);
    let spaced = MentionsInboxPolicy {
        page_spacing: Duration::from_millis(80),
        ..policy()
    };
    poll(&inbox, &cache, ME, &spaced).await.unwrap();
    let asked = inbox.asked.lock().unwrap();
    assert_eq!(asked.len(), 2);
    assert!(asked[1].1 - asked[0].1 >= Duration::from_millis(80));
}

#[tokio::test]
async fn a_poll_within_the_interval_sends_nothing() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    poll(
        &FakeInbox::with_pages(vec![page(100, 3, "200")]),
        &cache,
        ME,
        &policy(),
    )
    .await
    .unwrap();
    let again = FakeInbox::with_pages(vec![page(200, 3, "200")]);
    let report = poll(&again, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["status"], "skipped");
    assert_eq!(report["reason"], "polled_within_interval");
    assert!(again.befores().is_empty());
}

#[tokio::test]
async fn the_page_cap_restarts_coverage_at_the_oldest_mention_read() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    poll(
        &FakeInbox::with_pages(vec![page(10, 3, "200")]),
        &cache,
        ME,
        &policy(),
    )
    .await
    .unwrap();
    assert_eq!(state(&store)["covers_oldest"], true, "a short first page");
    rewind_attempt(&store);
    let inbox = FakeInbox::with_pages(vec![
        page(500, 25, "200"),
        page(475, 25, "200"),
        page(450, 25, "200"),
        page(425, 25, "200"),
        page(400, 25, "200"),
    ]);
    let report = poll(&inbox, &cache, ME, &policy()).await.unwrap();
    assert_eq!(inbox.befores().len(), 4, "at most four pages");
    assert_eq!(report["page_cap_reached"], true);
    let state = state(&store);
    assert_eq!(state["newest_id"], "500");
    assert_eq!(state["covered_from_id"], "401");
    assert_eq!(state["covers_oldest"], false);
}

#[tokio::test]
async fn a_mention_in_an_unknown_thread_is_looked_up_enrolled_and_due() {
    let store = store_with_channel();
    let inbox = FakeInbox::with_pages(vec![vec![mention(900, "300", Some("100"))]]);
    inbox.channels.lock().unwrap().insert(
        "300".into(),
        Ok(serde_json::from_value(
            json!({"id":"300","type":11,"guild_id":"100","parent_id":"200"}),
        )
        .unwrap()),
    );
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(*inbox.looked_up.lock().unwrap(), vec!["300".to_string()]);
    assert_eq!(report["channels_enrolled"], 1);
    assert_eq!(report["channels_marked"], 1);
    assert!(held(&store, 900));
    let targets = due(&store);
    assert_eq!(targets[0].channel_id, "300", "first in the priority lane");
    assert_eq!(targets[0].known_activity_id.as_deref(), Some("900"));
    let recent = crate::recent_mentions::page(
        store.as_ref(),
        ME,
        serde_json::from_value(json!({"since_message_id": "1"})).unwrap(),
        None,
    )
    .unwrap();
    assert_eq!(recent["mentions"][0]["id"], "900", "{recent}");
}

#[tokio::test]
async fn an_excluded_guilds_mentions_are_never_saved() {
    let store = store_with_channel();
    store
        .persist_account_exclusions(ME, &["100".into()], &[], "2026-12-01")
        .unwrap();
    let inbox = FakeInbox::with_pages(vec![vec![
        mention(900, "300", Some("100")),
        mention(899, "200", Some("100")),
    ]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(report["withheld"], 2);
    assert_eq!(report["stored"], 0);
    assert!(
        inbox.looked_up.lock().unwrap().is_empty(),
        "no lookup either"
    );
    assert!(!held(&store, 900) && !held(&store, 899));
}

#[tokio::test]
async fn a_mention_without_its_guild_is_excluded_by_its_channels_guild() {
    let store = store_with_channel();
    store
        .persist_account_exclusions(ME, &["100".into()], &["250".into()], "2026-12-01")
        .unwrap();
    let inbox = FakeInbox::with_pages(vec![vec![
        mention(902, "301", None),
        mention(901, "300", None),
        mention(900, "200", None),
    ]]);
    for (thread, guild, parent) in [("301", "101", "250"), ("300", "100", "200")] {
        inbox.channels.lock().unwrap().insert(
            thread.into(),
            Ok(serde_json::from_value(
                json!({"id":thread,"type":11,"guild_id":guild,"parent_id":parent}),
            )
            .unwrap()),
        );
    }
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(report["withheld"], 3, "{report}");
    assert_eq!(report["stored"], 0);
    assert_eq!(report["channels_enrolled"], 0);
    assert!(!held(&store, 900) && !held(&store, 901) && !held(&store, 902));
    assert!(target(&due(&store), "300").is_none());
    assert!(target(&due(&store), "301").is_none());
}

#[tokio::test]
async fn lookups_beyond_the_cap_wait_for_the_next_poll() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    let inbox = FakeInbox::with_pages(vec![vec![
        mention(903, "303", Some("100")),
        mention(902, "302", Some("100")),
        mention(901, "301", Some("100")),
        mention(900, "200", Some("100")),
    ]]);
    let one_lookup = MentionsInboxPolicy {
        max_channel_lookups: 1,
        ..policy()
    };
    let report = poll(&inbox, &cache, ME, &one_lookup).await.unwrap();
    assert_eq!(report["channel_lookups"], 1);
    assert_eq!(
        *inbox.looked_up.lock().unwrap(),
        vec!["303".to_string()],
        "the newest mention's channel first"
    );
    assert_eq!(report["deferred"], 2);
    assert!(held(&store, 900) && held(&store, 903));
    assert!(!held(&store, 902) && !held(&store, 901));
    // The mark stays below the deferred mentions, so the next poll reads them again.
    assert_eq!(state(&store)["newest_id"], "900");
}

#[tokio::test]
async fn a_spent_budget_sends_nothing_and_keeps_the_interval() {
    let store = store_with_channel();
    let inbox = FakeInbox {
        refusal: Some(Duration::from_secs(120)),
        ..FakeInbox::with_pages(vec![page(100, 3, "200")])
    };
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(report["status"], "paused");
    assert_eq!(report["pause_reason"]["code"], "bridge_rate_limited");
    assert!(inbox.befores().is_empty());
    assert_eq!(store.mentions_inbox_state(ME).unwrap(), None);
}

#[tokio::test]
async fn a_refused_first_page_does_not_spend_the_interval() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    let refused = FakeInbox::default();
    refused
        .pages
        .lock()
        .unwrap()
        .push_back(Err(MentionsPageError::Discord(api_error(
            discord_api::DiscordError::BridgeRateLimited {
                retry_after: Duration::from_secs(30),
            },
        ))));
    let report = poll(&refused, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["status"], "paused");
    assert_eq!(state(&store)["last_attempt_at"], Value::Null);
    let next = FakeInbox::with_pages(vec![page(100, 3, "200")]);
    assert_eq!(
        poll(&next, &cache, ME, &policy()).await.unwrap()["status"],
        "done"
    );
}

#[tokio::test]
async fn a_rejected_credential_stops_the_job() {
    let store = store_with_channel();
    let inbox = FakeInbox::default();
    inbox
        .pages
        .lock()
        .unwrap()
        .push_back(Err(MentionsPageError::Discord(Box::new(
            ApiError::credential_rejected(
                discord_api::CredentialRejection {
                    at: "2026-12-13T00:00:00.000Z".into(),
                    via: discord_api::RejectionEvidence::Gateway { close_code: 4004 },
                },
                None,
            ),
        ))));
    let rejected = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap_err();
    assert_eq!(rejected.0["code"], "credential_rejected");
}

#[tokio::test]
async fn any_other_failure_is_reported_and_spends_the_interval() {
    let store = store_with_channel();
    let inbox = FakeInbox::default();
    inbox
        .pages
        .lock()
        .unwrap()
        .push_back(Err(MentionsPageError::InvalidResponse));
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(report["status"], "failed");
    assert_eq!(report["error"]["code"], "invalid_response");
    assert!(state(&store)["last_attempt_at"].is_string());
    assert_eq!(state(&store)["newest_id"], Value::Null);
}

#[tokio::test]
async fn a_page_with_repeated_ids_is_not_a_success() {
    let store = store_with_channel();
    let inbox = FakeInbox::with_pages(vec![vec![
        mention(900, "200", Some("100")),
        mention(900, "200", Some("100")),
    ]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(report["status"], "failed");
    assert_eq!(report["error"]["code"], "invalid_response");
    assert_eq!(state(&store)["last_success_at"], Value::Null);
    assert!(!held(&store, 900));
}

#[tokio::test]
async fn coverage_reports_the_retained_poll() {
    let store = store_with_channel();
    let before = coverage(&store, ME, Some(&policy())).unwrap();
    assert_eq!(before["last_success_at"], Value::Null);
    assert_eq!(before["enabled"], true);
    poll(
        &FakeInbox::with_pages(vec![page(100, 3, "200")]),
        &JobCache::new(Arc::clone(&store)),
        ME,
        &policy(),
    )
    .await
    .unwrap();
    let after = coverage(&store, ME, Some(&policy())).unwrap();
    assert_eq!(after["newest_mention_id"], "100");
    assert_eq!(after["covered_from_id"], "98");
    assert_eq!(after["covers_oldest"], true);
    assert_eq!(after["last_status"], "done");
    assert_eq!(after["interval_seconds"], 1500);
    let off = coverage(&store, ME, None).unwrap();
    assert_eq!(off["enabled"], false);
    assert_eq!(off["interval_seconds"], Value::Null);
    assert_eq!(off["newest_mention_id"], "100");
}
