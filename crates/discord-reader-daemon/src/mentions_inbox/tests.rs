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

/// Messages that each carry a `mentions` field.
impl From<Vec<Message>> for InboxPage {
    fn from(messages: Vec<Message>) -> Self {
        Self {
            messages,
            without_mentions_field: 0,
        }
    }
}

#[derive(Default)]
struct FakeInbox {
    pages: Mutex<VecDeque<Result<InboxPage, MentionsPageError>>>,
    asked: Mutex<Vec<(Option<String>, std::time::Instant)>>,
    channels: Mutex<HashMap<String, Result<Channel, ChannelLookupError>>>,
    looked_up: Mutex<Vec<String>>,
    refusal: Option<Duration>,
    /// Pages never answer.
    hang: bool,
}

impl FakeInbox {
    fn with_pages(pages: Vec<Vec<Message>>) -> Self {
        Self {
            pages: Mutex::new(
                pages
                    .into_iter()
                    .map(|page| Ok(InboxPage::from(page)))
                    .collect(),
            ),
            ..Self::default()
        }
    }

    /// Pages as Discord would send them, parsed as the poll parses them.
    fn with_raw_pages(pages: Vec<Value>) -> Self {
        Self {
            pages: Mutex::new(
                pages
                    .into_iter()
                    .map(|page| Ok(InboxPage::parse(page).unwrap()))
                    .collect(),
            ),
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
    async fn page(&self, before: Option<&str>) -> Result<InboxPage, MentionsPageError> {
        self.asked
            .lock()
            .unwrap()
            .push((before.map(str::to_owned), std::time::Instant::now()));
        if self.hang {
            std::future::pending::<()>().await;
        }
        self.pages
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Ok(InboxPage::from(Vec::new())))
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
    store_with_channels(&["200"])
}

/// A store that knows guild 100's text channels `ids` as targets of `ME`.
fn store_with_channels(ids: &[&str]) -> Arc<Store> {
    let store = Arc::new(Store::open_in_memory().unwrap());
    store
        .begin_account_inventory(ME, "g", "2026-12-01")
        .unwrap();
    let channels: Vec<Channel> = ids
        .iter()
        .map(|id| serde_json::from_value(json!({"id":id,"type":0,"guild_id":"100"})).unwrap())
        .collect();
    // As discovery does: the channel rows, then the targets.
    for channel in &channels {
        store.upsert_channel(channel).unwrap();
    }
    store
        .observe_account_targets(ME, "g", &channels, "2026-12-01")
        .unwrap();
    store
}

/// A message by user 8 in `channel` of guild 100 that mentions nobody,
/// with `fields` set over it.
fn message(id: u64, channel: &str, fields: Value) -> Message {
    let mut value = json!({
        "id": id.to_string(), "channel_id": channel, "guild_id": "100",
        "author": {"id": "8", "username": "bob"}, "content": "hi",
        "timestamp": "2026-12-13T00:00:00.000000+00:00", "mentions": [],
    });
    let fields = fields.as_object().unwrap().clone();
    value.as_object_mut().unwrap().extend(fields);
    serde_json::from_value(value).unwrap()
}

/// A message by `author` in `channel`, as a reply's embedded target.
fn by(author: &str, id: u64, channel: &str) -> Value {
    json!({
        "id": id.to_string(), "channel_id": channel,
        "author": {"id": author, "username": "someone"}, "content": "earlier",
        "timestamp": "2026-12-12T00:00:00.000000+00:00",
    })
}

/// The account's unread mentions, channel to message id.
fn unread_mentions(store: &Store) -> Option<Value> {
    store
        .account_discovery_checkpoint(ME, "mentioned-v1")
        .unwrap()
        .map(|state| state["mentioned"].clone())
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

#[tokio::test]
async fn a_poll_cut_off_while_its_request_is_out_has_spent_the_interval() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    let stuck = FakeInbox {
        hang: true,
        ..FakeInbox::default()
    };
    let cut = tokio::time::timeout(
        Duration::from_millis(50),
        poll(&stuck, &cache, ME, &policy()),
    )
    .await;
    assert!(cut.is_err(), "the page never answered");
    assert_eq!(stuck.befores(), vec![None], "the request went out");
    assert!(state(&store)["last_attempt_at"].is_string());
    let next = FakeInbox::with_pages(vec![page(100, 3, "200")]);
    let report = poll(&next, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["status"], "skipped");
    assert!(next.befores().is_empty());
}

#[tokio::test]
async fn a_clock_set_back_does_not_let_an_extra_poll_through() {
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
    let set_last_attempt = |at: chrono::DateTime<Utc>| {
        let mut value = state(&store);
        value["last_attempt_at"] = json!(at.to_rfc3339());
        store
            .save_mentions_inbox_state(ME, &value, "2026-12-01T00:00:00Z")
            .unwrap();
    };
    // The last poll ran 10 minutes "ahead" of a clock set back since.
    set_last_attempt(Utc::now() + chrono::Duration::minutes(10));
    let inbox = FakeInbox::with_pages(vec![page(100, 3, "200")]);
    let report = poll(&inbox, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["status"], "skipped");
    // A time more than one interval ahead cannot be the last poll's.
    set_last_attempt(Utc::now() + chrono::Duration::hours(2));
    let report = poll(&inbox, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["status"], "done");
}

/// A Discord client over `mock` whose request budget is `budget`.
fn budgeted_client(
    mock: &crate::api::tests::MockServer,
    budget: discord_api::RequestBudgetConfig,
) -> SharedDiscordClient {
    Arc::new(
        discord_api::DiscordClient::with_options(
            discord_api::Token::new("mentions-test-token").unwrap(),
            discord_api::TokenKind::User,
            mock.base.clone(),
            2,
        )
        .unwrap()
        .with_request_budget(discord_api::RequestBudget::new(budget)),
    )
}

fn discord_inbox(client: &SharedDiscordClient, store: &Arc<Store>) -> DiscordMentions {
    let channels = ChannelDirectory::new(
        Arc::clone(client),
        Arc::clone(store),
        Duration::from_secs(86_400),
    );
    DiscordMentions::new(Arc::clone(client), Arc::new(channels))
}

#[tokio::test]
async fn the_poll_asks_at_background_priority() {
    let mock = crate::api::tests::spawn_routed_mock(Arc::new(|_| {
        Box::pin(async { (200, "[]".to_string()) })
    }))
    .await;
    let store = store_with_channel();
    // Two hourly tokens, one kept for interactive calls.
    let client = budgeted_client(
        &mock,
        discord_api::RequestBudgetConfig {
            burst: 10,
            per_minute: 60,
            per_hour: 2,
            background_burst_reserve: 0,
            background_hour_reserve: 1,
        },
    );
    let inbox = discord_inbox(&client, &store);
    inbox.page(None).await.unwrap();
    match inbox.page(None).await {
        Err(MentionsPageError::Discord(api)) => assert!(api.is_bridge_rate_limited()),
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(inbox.budget_refusal().is_some());
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
    // The token the poll could not take is an interactive call's.
    let messages = DiscordRequest::GetMessages {
        channel_id: "200".into(),
        limit: 1,
        before: None,
        after: None,
        around: None,
    };
    client.execute(messages).await.unwrap();
    assert_eq!(mock.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_429_whose_retry_the_budget_refuses_spends_the_interval() {
    let mock = crate::api::tests::spawn_routed_mock(Arc::new(|_| {
        Box::pin(async { (429, r#"{"retry_after":0.01}"#.to_string()) })
    }))
    .await;
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    // One token: the retry after Discord's 429 needs the next, an hour away.
    let client = budgeted_client(
        &mock,
        discord_api::RequestBudgetConfig {
            burst: 1,
            per_minute: 1,
            per_hour: 1,
            background_burst_reserve: 0,
            background_hour_reserve: 0,
        },
    );
    let report = poll(&discord_inbox(&client, &store), &cache, ME, &policy())
        .await
        .unwrap();
    assert_eq!(mock.requests.lock().unwrap().len(), 1);
    assert_eq!(report["status"], "failed", "{report}");
    assert_eq!(report["error"]["code"], "rate_limited");
    assert!(state(&store)["last_attempt_at"].is_string());
    let again = poll(&FakeInbox::default(), &cache, ME, &policy())
        .await
        .unwrap();
    assert_eq!(again["status"], "skipped", "a request went out");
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

/// Cache `thread` (kind 11 in guild `guild`) with `parent`, as `list_threads`
/// or `get_channel` does, without enrolling it.
fn cache_thread(store: &Store, thread: &str, guild: &str, parent: Option<&str>) {
    let channel: Channel =
        serde_json::from_value(json!({"id":thread,"type":11,"guild_id":guild,"parent_id":parent}))
            .unwrap();
    store.upsert_channel(&channel).unwrap();
}

#[tokio::test]
async fn a_mention_in_a_cached_thread_outside_the_ledger_enrolls_it_without_a_lookup() {
    let store = store_with_channel();
    cache_thread(&store, "300", "100", Some("200"));
    let inbox = FakeInbox::with_pages(vec![vec![
        mention(901, "300", Some("100")),
        mention(900, "200", Some("100")),
    ]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert!(inbox.looked_up.lock().unwrap().is_empty(), "{report}");
    assert_eq!(report["channels_enrolled"], 1, "{report}");
    assert_eq!(report["channels_marked"], 2, "{report}");
    let targets = due(&store);
    let enrolled = target(&targets, "300").expect("enrolled");
    assert_eq!(enrolled.parent_id.as_deref(), Some("200"));
    assert_eq!(enrolled.kind, 11);
    assert_eq!(targets[0].channel_id, "300", "first in the priority lane");
}

#[tokio::test]
async fn a_cached_thread_without_its_parent_is_not_looked_up_and_only_raised() {
    let store = store_with_channel();
    cache_thread(&store, "300", "100", None);
    let inbox = FakeInbox::with_pages(vec![vec![mention(900, "300", Some("100"))]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert!(inbox.looked_up.lock().unwrap().is_empty(), "{report}");
    assert_eq!(report["channel_lookups"], 0, "{report}");
    assert_eq!(report["channels_enrolled"], 0, "{report}");
    assert_eq!(report["channels_marked"], 1, "{report}");
    assert!(held(&store, 900));
    assert!(!store.has_account_target(ME, "300").unwrap());
}

#[tokio::test]
async fn an_uncached_channel_an_exclusion_already_withholds_is_not_looked_up() {
    let store = store_with_channel();
    // A ledger row places thread 300 in guild 100; the cache has no row.
    let thread: Channel =
        serde_json::from_value(json!({"id":"300","type":11,"guild_id":"100","parent_id":"200"}))
            .unwrap();
    store
        .observe_account_targets(ME, "g", &[thread], "2026-12-01")
        .unwrap();
    store
        .persist_account_exclusions(ME, &["100".into()], &[], "2026-12-01")
        .unwrap();
    let inbox = FakeInbox::with_pages(vec![vec![mention(900, "300", None)]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert!(inbox.looked_up.lock().unwrap().is_empty(), "{report}");
    assert_eq!(report["withheld"], 1, "{report}");
    assert!(!held(&store, 900));
}

#[tokio::test]
async fn only_a_mention_of_the_account_or_a_reply_to_it_takes_the_lead() {
    let channels = ["201", "202", "203", "204", "205", "206", "207"];
    let store = store_with_channels(&channels);
    let inbox = FakeInbox::with_pages(vec![vec![
        message(501, "201", json!({"mentions": [{"id": ME}]})),
        message(502, "202", json!({"mention_roles": ["55"]})),
        message(
            503,
            "203",
            json!({"mention_everyone": true, "content": "@everyone"}),
        ),
        message(
            504,
            "204",
            json!({"mention_everyone": true, "content": "@here"}),
        ),
        message(
            505,
            "205",
            json!({"type": 19, "message_reference": {"message_id": "90", "channel_id": "205"},
                   "referenced_message": by(ME, 90, "205")}),
        ),
        message(
            506,
            "206",
            json!({"message_reference": {"type": 1, "message_id": "91", "channel_id": "999"},
                   "referenced_message": by(ME, 91, "999")}),
        ),
        message(
            507,
            "207",
            json!({"type": 19, "mention_everyone": true,
                   "message_reference": {"message_id": "92", "channel_id": "207"},
                   "referenced_message": by("8", 92, "207")}),
        ),
    ]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert_eq!(
        unread_mentions(&store),
        Some(json!({"201": "501", "205": "505"})),
        "a direct mention and a reply to the account; not a role, @everyone, @here, a forward or a reply to another"
    );
    // Every mention is saved and raises its channel's activity, which
    // `channels_marked` counts.
    assert_eq!(report["stored"], 7);
    assert_eq!(report["channels_marked"], 7);
    let targets = due(&store);
    for (offset, channel) in channels.iter().enumerate() {
        assert!(held(&store, 501 + offset as u64));
        assert_eq!(
            target(&targets, channel).unwrap().known_activity_id,
            Some((501 + offset).to_string())
        );
    }
}

#[tokio::test]
async fn a_direct_mention_leads_by_its_own_id_under_a_newer_everyone() {
    let mentions = || {
        vec![
            message(500, "200", json!({"mentions": [{"id": ME}]})),
            message(600, "200", json!({"mention_everyone": true})),
        ]
    };
    let store = store_with_channel();
    poll(
        &FakeInbox::with_pages(vec![mentions()]),
        &JobCache::new(Arc::clone(&store)),
        ME,
        &policy(),
    )
    .await
    .unwrap();
    assert_eq!(unread_mentions(&store), Some(json!({"200": "500"})));
    let activity = |store: &Store| {
        target(&due(store), "200")
            .unwrap()
            .known_activity_id
            .clone()
    };
    assert_eq!(activity(&store).as_deref(), Some("600"));

    // The cache already holds the direct mention: the newer @everyone
    // raises the activity but gives no lead.
    let store = store_with_channel();
    store.insert_messages(&mentions()[..1]).unwrap();
    poll(
        &FakeInbox::with_pages(vec![mentions()]),
        &JobCache::new(Arc::clone(&store)),
        ME,
        &policy(),
    )
    .await
    .unwrap();
    assert_eq!(unread_mentions(&store), None);
    assert_eq!(activity(&store).as_deref(), Some("600"));
}

/// Mentions `newest`, `newest - 1`, ... in channel 200, `count` of them,
/// as Discord would send them, each with a `mentions` field only when
/// `with_mentions_field`.
fn raw_page(newest: u64, count: u64, with_mentions_field: bool) -> Value {
    (0..count)
        .map(|offset| {
            let mut message =
                serde_json::to_value(mention(newest - offset, "200", Some("100"))).unwrap();
            let fields = message.as_object_mut().unwrap();
            fields.insert("content".into(), json!("private words"));
            if !with_mentions_field {
                fields.remove("mentions");
            }
            message
        })
        .collect()
}

#[test]
fn a_page_counts_its_messages_without_a_mentions_field() {
    let page = |raw: Value| InboxPage::parse(raw).unwrap().without_mentions_field;
    assert_eq!(page(raw_page(500, 3, false)), 3);
    assert_eq!(page(raw_page(500, 3, true)), 0);
    let mut empty = raw_page(500, 3, true);
    for message in empty.as_array_mut().unwrap() {
        message["mentions"] = json!([]);
    }
    assert_eq!(page(empty), 0, "an empty array is a field");
    let mut mixed = raw_page(500, 2, true);
    mixed
        .as_array_mut()
        .unwrap()
        .extend(raw_page(400, 1, false).as_array().unwrap().clone());
    assert_eq!(page(mixed), 1);
    assert!(InboxPage::parse(json!({"message": "not a list"})).is_none());
}

#[tokio::test]
async fn pages_without_a_mentions_field_log_one_warning_per_poll_with_counts_only() {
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
    let logs = crate::account_sync::tests::LogCapture::start();
    let inbox = FakeInbox::with_raw_pages(vec![
        raw_page(987_654_150, 25, false),
        raw_page(987_654_125, 25, false),
        raw_page(100, 25, true),
    ]);
    let report = poll(&inbox, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["pages"], 3);
    let text = logs.text();
    let warnings: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("without a mentions field"))
        .collect();
    assert_eq!(warnings.len(), 1, "{text}");
    for field in [
        "pages=3",
        "pages_without_mentions_field=2",
        "messages_without_mentions_field=50",
    ] {
        assert!(warnings[0].contains(field), "{field}: {}", warnings[0]);
    }
    assert!(warnings[0].contains("WARN"), "{}", warnings[0]);
    assert!(
        !text.contains("private words") && !text.contains("987654"),
        "{text}"
    );
    assert_eq!(
        unread_mentions(&store),
        Some(json!({"200": "100"})),
        "without the field, no new mention leads"
    );

    // A page whose messages carry the field, even an empty one, logs nothing.
    rewind_attempt(&store);
    let logs = crate::account_sync::tests::LogCapture::start();
    let mut empty_field = raw_page(987_654_175, 1, true);
    empty_field[0]["mentions"] = json!([]);
    poll(
        &FakeInbox::with_raw_pages(vec![empty_field]),
        &cache,
        ME,
        &policy(),
    )
    .await
    .unwrap();
    assert!(
        !logs.text().contains("without a mentions field"),
        "{}",
        logs.text()
    );
}

#[test]
fn a_mention_the_cache_already_holds_is_not_marked_again() {
    let store = store_with_channel();
    let unread = unread_mentions;
    let page = [mention(900, "200", Some("100"))];
    save_channel_mentions(&store, ME, "200", &page, "900").unwrap();
    assert_eq!(unread(&store), Some(json!({"200": "900"})));
    // A round reads one page of the channel.
    store
        .forget_mentions(ME, &["200".to_owned()], "2026-12-13T00:00:00Z")
        .unwrap();
    assert_eq!(unread(&store), Some(json!({})));
    // A poll that reads the same mention again, its mark not moved.
    save_channel_mentions(&store, ME, "200", &page, "900").unwrap();
    assert_eq!(unread(&store), Some(json!({})));
}

#[tokio::test]
async fn a_cached_thread_under_an_excluded_guild_or_parent_is_not_enrolled() {
    let store = store_with_channel();
    store
        .persist_account_exclusions(ME, &["101".into()], &["250".into()], "2026-12-01")
        .unwrap();
    cache_thread(&store, "300", "100", Some("250"));
    cache_thread(&store, "301", "101", Some("251"));
    let inbox = FakeInbox::with_pages(vec![vec![
        mention(901, "301", None),
        mention(900, "300", None),
    ]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert!(inbox.looked_up.lock().unwrap().is_empty(), "{report}");
    assert_eq!(report["withheld"], 2, "{report}");
    assert_eq!(report["channels_enrolled"], 0, "{report}");
    assert!(!held(&store, 900) && !held(&store, 901));
    for thread in ["300", "301"] {
        assert!(!store.has_account_target(ME, thread).unwrap(), "{thread}");
    }
}

#[tokio::test]
async fn a_cached_thread_without_its_guild_is_not_enrolled_under_its_parents_excluded_guild() {
    let store = store_with_channel();
    store
        .persist_account_exclusions(ME, &["100".into()], &[], "2026-12-01")
        .unwrap();
    // As a starter message's thread object leaves it: no guild.
    let thread: Channel =
        serde_json::from_value(json!({"id":"300","type":11,"parent_id":"200"})).unwrap();
    store.upsert_channel(&thread).unwrap();
    let inbox = FakeInbox::with_pages(vec![vec![mention(900, "300", None)]]);
    let report = poll(&inbox, &JobCache::new(Arc::clone(&store)), ME, &policy())
        .await
        .unwrap();
    assert!(inbox.looked_up.lock().unwrap().is_empty(), "{report}");
    assert_eq!(report["withheld"], 1, "{report}");
    assert_eq!(report["channels_enrolled"], 0, "{report}");
    assert!(!held(&store, 900));
    assert!(!store.has_account_target(ME, "300").unwrap());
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
async fn under_exclusions_a_mention_whose_lookup_failed_for_now_waits_for_the_next_poll() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    // Any exclusion withholds a channel whose scope is unknown.
    store
        .persist_account_exclusions(ME, &["999".into()], &[], "2026-12-01")
        .unwrap();
    let inbox = FakeInbox::with_pages(vec![vec![
        mention(901, "301", Some("100")),
        mention(900, "300", Some("100")),
    ]]);
    inbox.channels.lock().unwrap().insert(
        "300".into(),
        Err(ChannelLookupError::Discord(api_error(
            discord_api::DiscordError::Api {
                status: 502,
                body: String::new(),
            },
        ))),
    );
    // 301's lookup fails for good (an answer that is not a channel).
    let report = poll(&inbox, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["deferred"], 1, "{report}");
    assert_eq!(report["withheld"], 1, "{report}");
    assert!(!held(&store, 900) && !held(&store, 901));
    assert_eq!(state(&store)["newest_id"], "899", "900 is read again");

    rewind_attempt(&store);
    let next = FakeInbox::with_pages(vec![vec![
        mention(901, "301", Some("100")),
        mention(900, "300", Some("100")),
    ]]);
    next.channels.lock().unwrap().insert(
        "300".into(),
        Ok(serde_json::from_value(
            json!({"id":"300","type":11,"guild_id":"100","parent_id":"200"}),
        )
        .unwrap()),
    );
    let report = poll(&next, &cache, ME, &policy()).await.unwrap();
    assert_eq!(report["channels_enrolled"], 1, "{report}");
    assert_eq!(report["stored"], 1, "{report}");
    assert!(held(&store, 900));
    assert_eq!(state(&store)["newest_id"], "901");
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
async fn a_mention_addressed_to_the_account_takes_a_lookup_before_newer_everyone_mentions() {
    let store = store_with_channel();
    let cache = JobCache::new(Arc::clone(&store));
    // Two unknown threads: 301 with only an @everyone, newer; 302 with a
    // direct mention.
    let inbox = FakeInbox::with_pages(vec![vec![
        message(905, "301", json!({"mention_everyone": true})),
        message(904, "302", json!({"mentions": [{"id": ME}]})),
    ]]);
    for thread in ["301", "302"] {
        inbox.channels.lock().unwrap().insert(
            thread.into(),
            Ok(serde_json::from_value(
                json!({"id":thread,"type":11,"guild_id":"100","parent_id":"200"}),
            )
            .unwrap()),
        );
    }
    let one_lookup = MentionsInboxPolicy {
        max_channel_lookups: 1,
        ..policy()
    };
    let report = poll(&inbox, &cache, ME, &one_lookup).await.unwrap();
    assert_eq!(
        *inbox.looked_up.lock().unwrap(),
        vec!["302".to_string()],
        "the addressed mention's channel takes the only lookup"
    );
    assert_eq!(report["channels_enrolled"], 1);
    assert_eq!(report["deferred"], 1);
    assert!(held(&store, 904) && !held(&store, 905));
    assert_eq!(unread_mentions(&store), Some(json!({"302": "904"})));
    // The mark stays below the @everyone, so the next poll reads it again.
    assert_eq!(state(&store)["newest_id"], "904");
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
