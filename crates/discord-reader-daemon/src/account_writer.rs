//! Follows the persistent session's account state into the local store.
//!
//! The writer takes the session's coalesced changes and writes what they
//! name, reading current values from the state. READY is a full flush, which
//! marks the inventory current last. Later read-state changes are written as
//! the changed rows only. Channel writes never lower a `last_message_id`. A
//! failed write puts the changes back and retries after a backoff, so
//! nothing is lost.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use discord_api::account_observation::AccountObservation;
use discord_api::account_state::{AccountChanges, AccountState, GuildPresence};
use discord_api::gateway_session::{SessionState, SessionStatus};
use discord_api::types::{Channel, DmView, Guild, Role};
use discord_store::{Store, StoreError};
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::cache_task;
use crate::live_account::{
    read_account, rendered_read_state, session_read_states, timestamp, AccountSession, LiveAccount,
    WriterHealth,
};

/// Channel rows per transaction.
const CHANNEL_CHUNK: usize = 500;
/// Generation prefix of an inventory a session's READY started.
const SESSION_GENERATION: &str = "gateway-session-";
/// Read states are written at most this often.
const READ_STATE_INTERVAL: Duration = Duration::from_secs(60);
/// The session record is written at least this often while the state holds.
const RECORD_INTERVAL: Duration = Duration::from_secs(600);
/// How often the writer looks at the session without changes.
const TICK: Duration = Duration::from_secs(5);
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(300);
/// Bound of the final drain at shutdown.
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(5);

/// One guild as the store keeps it.
struct GuildRecord {
    row: Option<Guild>,
    roles: Vec<Role>,
    own_roles: Option<Vec<String>>,
}

/// What one write takes from the state, read in one brief borrow.
struct Snapshot {
    user: String,
    observation: Option<AccountObservation>,
    channels: Vec<Channel>,
    guilds: Vec<(String, GuildRecord)>,
    dms: Option<Vec<DmView>>,
}

fn guild_record(state: &AccountState, id: &str) -> GuildRecord {
    let facts = state
        .guild(id)
        .filter(|_| matches!(state.guild_presence(id), GuildPresence::Member { .. }));
    GuildRecord {
        row: facts.and_then(|facts| {
            facts.name.clone().map(|name| Guild {
                id: facts.id.clone(),
                name: Some(name),
                owner: None,
            })
        }),
        roles: facts.map(|facts| facts.roles.clone()).unwrap_or_default(),
        own_roles: facts
            .and_then(|facts| facts.own_member.as_ref())
            .map(|member| member.roles.clone()),
    }
}

fn snapshot(state: &AccountState, changes: &AccountChanges, as_of: &str) -> Snapshot {
    let full = changes.replaced;
    let channels = if full {
        state.channels().cloned().collect()
    } else {
        changes
            .channels
            .iter()
            .filter_map(|id| state.channel(id).cloned())
            .collect()
    };
    let guilds = if full {
        state
            .guilds()
            .map(|facts| (facts.id.clone(), guild_record(state, &facts.id)))
            .collect()
    } else {
        changes
            .guilds
            .iter()
            .map(|id| (id.clone(), guild_record(state, id)))
            .collect()
    };
    Snapshot {
        user: state.me().id.clone(),
        observation: full.then(|| AccountObservation {
            channels: state.channels().cloned().collect(),
            ..session_read_states(state, as_of).observation
        }),
        channels,
        guilds,
        dms: (full || changes.dms).then(|| state.dms().iter().map(DmView::from).collect()),
    }
}

/// Write `snapshot` and `activity`; returns how much activity named
/// channels the store does not know.
async fn write(
    store: Arc<Store>,
    snapshot: Snapshot,
    activity: Vec<(String, String)>,
    at: String,
) -> Result<usize, StoreError> {
    let Snapshot {
        user,
        observation,
        channels,
        guilds,
        dms,
    } = snapshot;
    let inventory = observation
        .as_ref()
        .map(|observation| (observation.partial, observation.inventory_errors.clone()));
    if let Some(observation) = observation {
        let (user, at) = (user.clone(), at.clone());
        cache_task::run(&store, cache_task::PERSIST_BUDGET, move |store| {
            store.save_account_observation(&observation)?;
            // Channels enroll into the latest generation: one must exist.
            if store.account_inventory(&user)?.is_none() {
                let generation = format!(
                    "{SESSION_GENERATION}{}",
                    Utc::now().timestamp_nanos_opt().unwrap_or_default()
                );
                store.begin_account_inventory(&user, &generation, &at)?;
            }
            Ok(())
        })
        .await?;
    }
    if !guilds.is_empty() {
        let (user, at) = (user.clone(), at.clone());
        cache_task::run(&store, cache_task::PERSIST_BUDGET, move |store| {
            let rows: Vec<Guild> = guilds
                .iter()
                .filter_map(|(_, record)| record.row.clone())
                .collect();
            for outcome in store.upsert_guilds(&rows)? {
                outcome?;
            }
            for (id, record) in &guilds {
                for role in &record.roles {
                    store.upsert_role(Some(id), role)?;
                }
                if let Some(own_roles) = &record.own_roles {
                    store.save_member_observation(&user, id, own_roles, &at)?;
                }
            }
            Ok(())
        })
        .await?;
    }
    for chunk in channels.chunks(CHANNEL_CHUNK) {
        let (user, at, chunk) = (user.clone(), at.clone(), chunk.to_vec());
        cache_task::run(&store, cache_task::PERSIST_BUDGET, move |store| {
            store.observe_session_channels(&user, &chunk, &at)
        })
        .await?;
    }
    let mut unknown = 0;
    if !activity.is_empty() {
        let (user, at) = (user.clone(), at.clone());
        unknown = cache_task::run(&store, cache_task::PERSIST_BUDGET, move |store| {
            store.raise_channel_activity(&user, &activity, &at)
        })
        .await?;
    }
    if let Some(dms) = dms {
        let (user, at) = (user.clone(), at.clone());
        cache_task::run(&store, cache_task::PERSIST_BUDGET, move |store| {
            store.save_dm_list_snapshot(&user, &dms, &at)
        })
        .await?;
    }
    // Last: the inventory is current only once everything above is written.
    if let Some((partial, inventory_errors)) = inventory {
        cache_task::run(&store, cache_task::PERSIST_BUDGET, move |store| {
            match store.account_inventory(&user)? {
                Some(begun)
                    if begun.status == "running"
                        && begun.generation.starts_with(SESSION_GENERATION) =>
                {
                    store.finish_account_inventory(&begun.generation, &at, &json!({"source":"discord_gateway_session","complete":false,"partial":partial,"inventory_errors":inventory_errors,"reasons":["thread_and_closed_dm_inventory_not_proven"]}))
                }
                _ => store.touch_account_inventory(&user, &at).map(|_| ()),
            }
        })
        .await?;
    }
    Ok(unknown)
}

/// The persisted session record: what a restarted process needs to know.
/// The last frame only advances while ready, so it is when the session was
/// last live, also after it stopped.
fn record(status: &SessionStatus) -> Value {
    json!({
        "last_live_at": status.last_frame_at.map(timestamp),
        "state": status.state,
        "session_started_at": status.session_started_at.map(timestamp),
        "identifies_last_24h": status.identifies_last_24h,
        "required_action_present": status.required_action_present,
    })
}

/// When the persisted record says its session was last live.
pub fn recorded_live_at(record: &Value) -> Option<DateTime<Utc>> {
    record["last_live_at"].as_str()?.parse().ok()
}

/// Follows a session into the store.
pub(crate) struct AccountWriter {
    session: Arc<dyn AccountSession>,
    store: Arc<Store>,
    health: Arc<WriterHealth>,
    backoff: Option<Duration>,
    /// Channels whose read state changed since it was last written.
    read_states_dirty: BTreeSet<String>,
    read_states_written: Option<Instant>,
    recorded: Option<(Instant, SessionState)>,
}

impl AccountWriter {
    pub(crate) fn new(
        session: Arc<dyn AccountSession>,
        store: Arc<Store>,
        health: Arc<WriterHealth>,
    ) -> Self {
        Self {
            session,
            store,
            health,
            backoff: None,
            read_states_dirty: BTreeSet::new(),
            read_states_written: None,
            recorded: None,
        }
    }

    /// Run until `shutdown` turns true, then drain, bounded.
    pub(crate) async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let changes = tokio::select! {
                changes = self.session.next_changes() => changes,
                _ = shutdown.changed() => break,
                () = tokio::time::sleep(TICK) => AccountChanges::default(),
            };
            if let Err(wait) = self.step(changes, false).await {
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    _ = shutdown.changed() => break,
                }
            }
        }
        let drain = async {
            let changes = self.session.take_changes();
            let _ = self.step(changes, true).await;
        };
        if tokio::time::timeout(SHUTDOWN_DRAIN, drain).await.is_err() {
            tracing::warn!("gateway session writer: final drain timed out");
        }
    }

    /// Write `changes`, then read states and the session record when due.
    /// On a failed write the changes are put back and the backoff returned.
    async fn step(&mut self, changes: AccountChanges, last: bool) -> Result<(), Duration> {
        let now = Utc::now();
        let status = self.session.status();
        let as_of = timestamp(status.last_frame_at.unwrap_or(now));
        let at = timestamp(now);
        let full = changes.replaced;
        if full {
            // The full flush writes every read state.
            self.read_states_dirty.clear();
        } else {
            self.read_states_dirty
                .extend(changes.read_states.iter().cloned());
        }
        let mut wrote = false;
        if !changes.is_empty() {
            self.health.set_pending(true);
            let activity: Vec<(String, String)> = changes
                .activity
                .iter()
                .map(|(channel, message)| (channel.clone(), message.clone()))
                .collect();
            let snapshot = read_account(&*self.session, |state| snapshot(state, &changes, &as_of));
            if let Some(snapshot) = snapshot {
                match write(Arc::clone(&self.store), snapshot, activity, at.clone()).await {
                    Ok(unknown) => self.health.unknown_channels(unknown),
                    Err(error) => return Err(self.failed(changes, &error)),
                }
                wrote = true;
            }
            if full {
                self.read_states_written = Some(Instant::now());
            }
        }
        let read_states_due = !self.read_states_dirty.is_empty()
            && (last
                || self
                    .read_states_written
                    .is_none_or(|at| at.elapsed() >= READ_STATE_INTERVAL));
        if read_states_due {
            if let Err(error) = self.write_read_states(&as_of).await {
                return Err(self.failed(AccountChanges::default(), &error));
            }
            wrote = true;
        }
        let record_due = full
            || last
            || self
                .recorded
                .is_none_or(|(at, state)| state != status.state || at.elapsed() >= RECORD_INTERVAL);
        if record_due {
            match self.write_record(&status, now).await {
                Ok(recorded) => wrote |= recorded,
                Err(error) => return Err(self.failed(AccountChanges::default(), &error)),
            }
        }
        self.backoff = None;
        self.health.write_succeeded();
        self.health.set_pending(false);
        if wrote {
            self.health.flushed(&at);
        }
        Ok(())
    }

    fn failed(&mut self, changes: AccountChanges, error: &StoreError) -> Duration {
        self.session.restore(changes);
        self.health.write_failed();
        self.health.set_pending(true);
        let wait = self
            .backoff
            .map_or(FIRST_BACKOFF, |wait| (wait * 2).min(MAX_BACKOFF));
        self.backoff = Some(wait);
        tracing::warn!(
            code = error.code(),
            retry_in_ms = wait.as_millis() as u64,
            "gateway session writer: store write failed"
        );
        wait
    }

    /// Write the read states that changed, and only those.
    async fn write_read_states(&mut self, as_of: &str) -> Result<(), StoreError> {
        let dirty = &self.read_states_dirty;
        let rows = read_account(&*self.session, |state| {
            let rows: Vec<_> = dirty
                .iter()
                .filter_map(|id| state.read_state(id))
                .map(|facts| rendered_read_state(facts, as_of))
                .collect();
            (state.me().id.clone(), rows)
        });
        if let Some((user, rows)) = rows.filter(|(_, rows)| !rows.is_empty()) {
            let as_of = as_of.to_owned();
            cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
                store.save_read_state_rows(&user, &rows, &as_of)
            })
            .await?;
        }
        self.read_states_dirty.clear();
        self.read_states_written = Some(Instant::now());
        Ok(())
    }

    /// Write the session record; `false` before the first READY, when the
    /// account is not known yet.
    async fn write_record(
        &mut self,
        status: &SessionStatus,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        let Some(user) = read_account(&*self.session, |state| state.me().id.clone()) else {
            return Ok(false);
        };
        let record = record(status);
        // A live session keeps the inventory current, so coverage does not call it stale.
        let live = status.live(now);
        cache_task::run(&self.store, cache_task::PERSIST_BUDGET, move |store| {
            if live {
                store.touch_account_inventory(&user, &timestamp(now))?;
            }
            store.save_gateway_session_record(&user, &record, now)
        })
        .await?;
        self.recorded = Some((Instant::now(), status.state));
        Ok(true)
    }
}

/// A running writer; a panic in it makes the session view not live.
pub struct WriterHandle {
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl WriterHandle {
    /// Start the writer following `live`'s session into `store`.
    pub fn start(live: &LiveAccount, store: Arc<Store>) -> Self {
        Self::spawn(AccountWriter::new(
            live.session(),
            store,
            live.writer_health(),
        ))
    }

    /// Start `writer` with a supervisor turning a panic into a failed writer.
    fn spawn(writer: AccountWriter) -> Self {
        let health = Arc::clone(&writer.health);
        let (shutdown, receiver) = watch::channel(false);
        let inner = tokio::spawn(writer.run(receiver));
        let task = tokio::spawn(async move {
            if let Err(error) = inner.await {
                if error.is_panic() {
                    health.fail();
                    tracing::error!("gateway session writer stopped by an internal error");
                }
            }
        });
        Self { shutdown, task }
    }

    /// Stop the writer after its final drain, bounded.
    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        let _ = tokio::time::timeout(SHUTDOWN_DRAIN + Duration::from_secs(1), self.task).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_account::tests::{channel, live_account, now, FakeSession, ME};
    use crate::live_account::STALLED_AFTER_FAILURES;
    use discord_api::account_events::{AccountEvent, ChannelActivity, MessageActivity};

    fn store() -> Arc<Store> {
        Arc::new(Store::open_in_memory().unwrap())
    }

    fn writer(
        session: &Arc<FakeSession>,
        store: &Arc<Store>,
    ) -> (AccountWriter, Arc<WriterHealth>) {
        let health = live_account(session).writer_health();
        let writer = AccountWriter::new(
            Arc::clone(session) as Arc<dyn AccountSession>,
            Arc::clone(store),
            Arc::clone(&health),
        );
        (writer, health)
    }

    fn last_message(store: &Store, id: &str) -> Option<String> {
        store
            .cached_channel(id)
            .unwrap()
            .and_then(|channel| channel.last_message_id)
    }

    fn message(channel: &str, guild: Option<&str>, id: &str) -> AccountEvent {
        AccountEvent::MessageCreated(MessageActivity {
            channel_id: channel.into(),
            guild_id: guild.map(Into::into),
            message_id: id.into(),
            author_id: Some("8".into()),
            mentioned_user_ids: Vec::new(),
            mention_everyone: false,
            mentioned_role_ids: Vec::new(),
        })
    }

    #[tokio::test]
    async fn ready_is_flushed_in_full() {
        let (session, store) = (FakeSession::live(), store());
        let (mut writer, health) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        let observation = store.load_account_observation(ME).unwrap().unwrap();
        assert_eq!(observation.read_states.len(), 2);
        let inventory = store.account_inventory(ME).unwrap().unwrap();
        assert_eq!(inventory.discovery["source"], "discord_gateway_session");
        assert!(inventory.refreshed_at.is_some());
        let targets = store.account_targets(ME).unwrap();
        let ids: Vec<&str> = targets.iter().map(|t| t.channel_id.as_str()).collect();
        assert_eq!(ids, ["100", "101", "110", "300"]);
        assert_eq!(store.role_name("5").unwrap().as_deref(), Some("mods"));
        let member = store.member_observation(ME, "42").unwrap().unwrap();
        assert_eq!(member.role_ids, ["5"]);
        let dms = store.dm_list_snapshot(ME).unwrap().unwrap();
        assert_eq!(dms.dms.len(), 1);
        assert_eq!(dms.dms[0].participants[0].name, "friend");
        let record = store.gateway_session_record(ME).unwrap().unwrap();
        assert_eq!(record["state"], "ready");
        assert_eq!(recorded_live_at(&record), Some(now()));
        assert_eq!(health.report()["write_errors"], 0);
    }

    #[tokio::test]
    async fn a_stopped_session_keeps_its_last_live_time_on_record() {
        let (session, store) = (FakeSession::live(), store());
        let (mut writer, _) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        session.set_state(SessionState::Stopped, Some(now()));
        writer.step(AccountChanges::default(), true).await.unwrap();
        let (user, record) = store.latest_gateway_session_record().unwrap().unwrap();
        assert_eq!(user, ME);
        assert_eq!(record["state"], "stopped");
        assert_eq!(recorded_live_at(&record), Some(now()));
        let restarted = LiveAccount::new(
            Arc::new(PanickingSession) as Arc<dyn AccountSession>,
            Duration::from_secs(24 * 60 * 60),
            Some((user, now())),
        );
        let skip = restarted.inventory_skip(ME, now() + chrono::Duration::hours(1));
        assert_eq!(skip.unwrap()["reason"], "gateway_session_inventory");
    }

    #[tokio::test]
    async fn activity_raises_known_channels_and_counts_unknown_ones() {
        let (session, store) = (FakeSession::live(), store());
        let (mut writer, health) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        store
            .upsert_channel(&channel("101", Some("42"), 0, Some("120")))
            .unwrap();
        session.apply(&message("100", Some("42"), "95"));
        session.apply(&message("101", Some("42"), "85"));
        session.apply(&message("999", Some("42"), "5"));
        session.apply(&AccountEvent::ChannelActivity(vec![ChannelActivity {
            channel_id: "110".into(),
            last_message_id: "600".into(),
        }]));
        writer.step(session.take_changes(), false).await.unwrap();
        assert_eq!(last_message(&store, "100").as_deref(), Some("95"));
        assert_eq!(
            last_message(&store, "101").as_deref(),
            Some("120"),
            "never lowered"
        );
        assert_eq!(last_message(&store, "110").as_deref(), Some("600"));
        assert_eq!(health.report()["activity_unknown_channel"], 1);
    }

    #[tokio::test]
    async fn a_new_dm_reaches_the_snapshot_and_the_targets() {
        let (session, store) = (FakeSession::live(), store());
        let (mut writer, _) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        let mut dm = channel("301", None, 1, Some("970"));
        dm.recipients = vec![crate::live_account::tests::user("9", Some("new"))];
        session.apply(&AccountEvent::ChannelsUpserted(vec![dm]));
        writer.step(session.take_changes(), false).await.unwrap();
        let dms = store.dm_list_snapshot(ME).unwrap().unwrap();
        let ids: Vec<&str> = dms.dms.iter().map(|dm| dm.channel_id.as_str()).collect();
        assert_eq!(ids, ["301", "300"]);
        assert!(store
            .account_targets(ME)
            .unwrap()
            .iter()
            .any(|target| target.channel_id == "301"));
    }

    #[tokio::test]
    async fn read_states_are_written_at_most_once_a_minute() {
        let (session, store) = (FakeSession::live(), store());
        let (mut writer, _) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        session.apply(&message("300", None, "960"));
        writer.step(session.take_changes(), false).await.unwrap();
        let row = |store: &Store| {
            store
                .load_account_observation(ME)
                .unwrap()
                .unwrap()
                .read_states
                .into_iter()
                .find(|row| row.channel_id == "300")
                .unwrap()
        };
        assert_eq!(row(&store).discord_mention_count, Some(0), "not yet due");
        writer.step(AccountChanges::default(), true).await.unwrap();
        assert_eq!(row(&store).discord_mention_count, None);
        assert_eq!(row(&store).availability, "partial");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_write_backs_off_and_loses_nothing() {
        let (session, store) = (FakeSession::live(), store());
        let (mut writer, health) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        store
            .execute_batch_for_test("ALTER TABLE gateway_channel_activity RENAME TO parked")
            .unwrap();
        session.apply(&message("100", Some("42"), "95"));
        let first = writer
            .step(session.take_changes(), false)
            .await
            .unwrap_err();
        session.apply(&message("101", Some("42"), "85"));
        let second = writer
            .step(session.take_changes(), false)
            .await
            .unwrap_err();
        assert_eq!((first, second), (FIRST_BACKOFF, FIRST_BACKOFF * 2));
        assert_eq!(health.report()["write_errors"], 2);
        assert_eq!(health.report()["pending"], true);
        store
            .execute_batch_for_test("ALTER TABLE parked RENAME TO gateway_channel_activity")
            .unwrap();
        writer.step(session.take_changes(), false).await.unwrap();
        assert_eq!(last_message(&store, "100").as_deref(), Some("95"));
        assert_eq!(last_message(&store, "101").as_deref(), Some("85"));
        assert_eq!(health.report()["pending"], false);
        assert!(writer.backoff.is_none());
    }

    /// A live session whose READY lists `extra` more channels of guild 42,
    /// each with a read state.
    fn live_with_channels(extra: usize) -> Arc<FakeSession> {
        let session = FakeSession::connecting();
        session.set_state(SessionState::Ready, Some(now()));
        let mut ready = crate::live_account::tests::ready();
        for n in 0..extra {
            let id = (1000 + n).to_string();
            ready
                .observation
                .channels
                .push(channel(&id, Some("42"), 0, Some("10")));
            ready
                .observation
                .read_states
                .push(crate::live_account::tests::read_state(&id, "10", 0));
        }
        session.apply(&AccountEvent::Ready(Box::new(ready)));
        session
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_middle_chunk_of_ready_is_retried_and_the_inventory_waits_for_it() {
        let session = live_with_channels(2 * CHANNEL_CHUNK);
        let store = store();
        store
            .execute_batch_for_test(
                "CREATE TRIGGER fail_mid BEFORE INSERT ON channels WHEN NEW.id='1700'
                 BEGIN SELECT RAISE(ABORT,'test'); END;",
            )
            .unwrap();
        let (mut writer, health) = writer(&session, &store);
        writer
            .step(session.take_changes(), false)
            .await
            .unwrap_err();
        let begun = store.account_inventory(ME).unwrap().unwrap();
        assert_eq!(begun.status, "running", "not current before every chunk");
        assert_eq!(begun.refreshed_at, None);
        assert_eq!(health.report()["pending"], true);
        store
            .execute_batch_for_test("DROP TRIGGER fail_mid")
            .unwrap();
        writer.step(session.take_changes(), false).await.unwrap();
        let inventory = store.account_inventory(ME).unwrap().unwrap();
        assert_eq!(inventory.generation, begun.generation);
        assert_ne!(inventory.status, "running");
        assert!(inventory.refreshed_at.is_some());
        assert!(store.cached_channel("1700").unwrap().is_some());
        assert_eq!(
            store.account_targets(ME).unwrap().len(),
            4 + 2 * CHANNEL_CHUNK
        );
        assert_eq!(health.report()["pending"], false);
    }

    /// The same with an inventory from an earlier discovery, the usual case:
    /// the session vouches for it only once every chunk is written.
    #[tokio::test]
    async fn a_failed_middle_chunk_leaves_an_existing_inventory_as_it_was() {
        let session = live_with_channels(2 * CHANNEL_CHUNK);
        let store = store();
        let old = "2026-01-01T00:00:00Z";
        store.begin_account_inventory(ME, "rest-1", old).unwrap();
        store
            .finish_account_inventory("rest-1", old, &json!({"complete":true}))
            .unwrap();
        store
            .execute_batch_for_test(
                "CREATE TRIGGER fail_mid BEFORE INSERT ON channels WHEN NEW.id='1700'
                 BEGIN SELECT RAISE(ABORT,'test'); END;",
            )
            .unwrap();
        let (mut writer, health) = writer(&session, &store);
        writer
            .step(session.take_changes(), false)
            .await
            .unwrap_err();
        let kept = store.account_inventory(ME).unwrap().unwrap();
        assert_eq!(kept.generation, "rest-1");
        assert_eq!(
            kept.refreshed_at.as_deref(),
            Some(old),
            "not vouched for before every chunk"
        );
        assert_eq!(health.report()["pending"], true);
        store
            .execute_batch_for_test("DROP TRIGGER fail_mid")
            .unwrap();
        writer.step(session.take_changes(), false).await.unwrap();
        let touched = store.account_inventory(ME).unwrap().unwrap();
        assert_eq!(touched.generation, "rest-1");
        assert!(touched.refreshed_at.as_deref() > Some(old));
        assert!(store.cached_channel("1700").unwrap().is_some());
        assert_eq!(health.report()["pending"], false);
    }

    #[tokio::test]
    async fn one_ack_writes_one_read_state_row_whatever_the_channel_count() {
        let session = live_with_channels(3_000);
        let store = store();
        let (mut writer, _) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        store
            .execute_batch_for_test(
                "CREATE TRIGGER no_blob_insert BEFORE INSERT ON account_observations
                 BEGIN SELECT RAISE(ABORT,'blob rewritten'); END;
                 CREATE TRIGGER no_blob_update BEFORE UPDATE ON account_observations
                 BEGIN SELECT RAISE(ABORT,'blob rewritten'); END;
                 CREATE TRIGGER one_row BEFORE INSERT ON gateway_read_states WHEN NEW.channel_id<>'100'
                 BEGIN SELECT RAISE(ABORT,'another row'); END;",
            )
            .unwrap();
        session.apply(&AccountEvent::MessageAcked(
            discord_api::account_events::MessageAck {
                channel_id: "100".into(),
                message_id: Some("95".into()),
                mention_count: Some(0),
                version: Some("2".into()),
            },
        ));
        writer.step(session.take_changes(), true).await.unwrap();
        let observation = store.load_account_observation(ME).unwrap().unwrap();
        let row = observation
            .read_states
            .iter()
            .find(|row| row.channel_id == "100")
            .unwrap();
        assert_eq!(row.last_read_message_id.as_deref(), Some("95"));
        assert_eq!(observation.read_states.len(), 2 + 3_000);
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_that_keeps_failing_is_reported_and_not_live() {
        let (session, store) = (FakeSession::live(), store());
        let account = live_account(&session);
        let health = account.writer_health();
        let mut writer = AccountWriter::new(
            Arc::clone(&session) as Arc<dyn AccountSession>,
            Arc::clone(&store),
            Arc::clone(&health),
        );
        writer.step(session.take_changes(), false).await.unwrap();
        assert!(account.live(now()));
        store
            .execute_batch_for_test("ALTER TABLE gateway_channel_activity RENAME TO parked")
            .unwrap();
        for n in 0..STALLED_AFTER_FAILURES {
            session.apply(&message("100", Some("42"), &(95 + n).to_string()));
            writer
                .step(session.take_changes(), false)
                .await
                .unwrap_err();
        }
        let report = account.status_report(now());
        assert_eq!(report["store"]["write_errors"], STALLED_AFTER_FAILURES);
        assert_eq!(report["store"]["stalled"], true, "{report}");
        assert!(!account.live(now()), "a stalled writer is not live");
        store
            .execute_batch_for_test("ALTER TABLE parked RENAME TO gateway_channel_activity")
            .unwrap();
        writer.step(session.take_changes(), false).await.unwrap();
        let report = account.status_report(now());
        assert_eq!(report["store"]["stalled"], false);
        assert_eq!(report["store"]["consecutive_write_errors"], 0);
        assert!(account.live(now()));
    }

    #[tokio::test]
    async fn a_channel_update_that_raises_a_never_read_target_makes_it_unseen() {
        let (session, store) = (FakeSession::live(), store());
        let (mut writer, _) = writer(&session, &store);
        writer.step(session.take_changes(), false).await.unwrap();
        let at = timestamp(Utc::now() + chrono::Duration::hours(1));
        let first = |store: &Store| {
            store
                .due_account_schedule(ME, &at, Duration::ZERO, |_| true)
                .unwrap()
                .next_in_turn()
                .map(|target| target.channel_id)
        };
        assert_eq!(
            first(&store).as_deref(),
            Some("100"),
            "the newest activity leads while nothing is unseen, unfollowed thread 110 last"
        );
        session.apply(&AccountEvent::ChannelsUpserted(vec![channel(
            "101",
            Some("42"),
            0,
            Some("85"),
        )]));
        writer.step(session.take_changes(), false).await.unwrap();
        assert_eq!(first(&store).as_deref(), Some("101"));
    }

    /// A session whose change feed panics.
    struct PanickingSession;

    #[async_trait::async_trait]
    impl AccountSession for PanickingSession {
        fn status(&self) -> SessionStatus {
            crate::live_account::tests::status(SessionState::Ready, Some(now()))
        }
        fn with_state(&self, _read: &mut dyn FnMut(&AccountState)) {}
        async fn next_changes(&self) -> AccountChanges {
            panic!("internal error")
        }
        fn take_changes(&self) -> AccountChanges {
            AccountChanges::default()
        }
        fn restore(&self, _changes: AccountChanges) {}
    }

    #[tokio::test]
    async fn a_writer_panic_fails_the_view() {
        let session = FakeSession::live();
        let account = live_account(&session);
        let writer =
            AccountWriter::new(Arc::new(PanickingSession), store(), account.writer_health());
        let handle = WriterHandle::spawn(writer);
        handle.task.await.unwrap();
        assert!(!account.live(now()));
        assert_eq!(
            account.status_report(now())["store"]["internal_error"],
            true
        );
    }

    #[tokio::test]
    async fn shutdown_drains_pending_changes() {
        let (session, store) = (FakeSession::live(), store());
        let (writer, _) = writer(&session, &store);
        let handle = WriterHandle::spawn(writer);
        session.apply(&message("100", Some("42"), "97"));
        handle.shutdown().await;
        assert_eq!(last_message(&store, "100").as_deref(), Some("97"));
        let observation = store.load_account_observation(ME).unwrap().unwrap();
        assert!(observation
            .read_states
            .iter()
            .any(|row| row.channel_id == "100"));
    }
}
