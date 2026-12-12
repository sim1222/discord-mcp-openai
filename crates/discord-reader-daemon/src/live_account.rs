//! The daemon's view of the persistent Gateway session: whether it is live,
//! and the account facts the API answers from it.
//!
//! The session publishes facts; this module composes the daemon's policy on
//! them: liveness, the read-state rendering, the DM list, the own member, the
//! targets known gone, and the status report.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use discord_api::account_observation::{AccountObservation, ReadStateObservation};
use discord_api::account_state::{
    AccountChanges, AccountState, ChannelPresence, GuildPresence, ReadStateFacts,
};
use discord_api::gateway_session::{SessionMonitor, SessionState, SessionStatus};
use discord_api::types::{Channel, User};
use discord_store::sqlite::account::AccountTarget;
use serde_json::{json, Value};

use crate::account_sync::{GoneReason, KnownGone};

/// The daemon's port to a running persistent session.
#[async_trait::async_trait]
pub trait AccountSession: Send + Sync {
    fn status(&self) -> SessionStatus;
    /// Run `read` on the account state if the session has one; keep it brief.
    fn with_state(&self, read: &mut dyn FnMut(&AccountState));
    /// Wait for changes, then take them all.
    async fn next_changes(&self) -> AccountChanges;
    /// Take the changes pending now, possibly none.
    fn take_changes(&self) -> AccountChanges;
    /// Put back changes that could not be written.
    fn restore(&self, changes: AccountChanges);
}

#[async_trait::async_trait]
impl AccountSession for SessionMonitor {
    fn status(&self) -> SessionStatus {
        SessionMonitor::status(self)
    }
    fn with_state(&self, read: &mut dyn FnMut(&AccountState)) {
        self.read(read);
    }
    async fn next_changes(&self) -> AccountChanges {
        SessionMonitor::next_changes(self).await
    }
    fn take_changes(&self) -> AccountChanges {
        SessionMonitor::take_changes(self)
    }
    fn restore(&self, changes: AccountChanges) {
        SessionMonitor::restore(self, changes)
    }
}

/// `read` applied to the session's account state, if it has one.
pub(crate) fn read_account<R>(
    session: &dyn AccountSession,
    read: impl FnOnce(&AccountState) -> R,
) -> Option<R> {
    let mut read = Some(read);
    let mut answer = None;
    session.with_state(&mut |state| {
        if let Some(read) = read.take() {
            answer = Some(read(state));
        }
    });
    answer
}

/// RFC 3339 with milliseconds, as the store writes times.
pub(crate) fn timestamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The session's read states as the daemon renders them, as of `as_of`.
pub(crate) struct SessionReadStates {
    /// Discord's statements; a row the session saw change since is partial,
    /// without a count.
    pub(crate) observation: AccountObservation,
    /// Per channel with such a row: the mentioning messages seen since, a
    /// lower bound of the change.
    pub(crate) mentions_observed: BTreeMap<String, u32>,
}

/// The read-state policy for one row, as of `as_of`: Discord-stated values
/// only. A row the session saw change since Discord stated it (a mentioning
/// message, or activity without a body) has no count until Discord states
/// one again.
pub(crate) fn rendered_read_state(facts: &ReadStateFacts, as_of: &str) -> ReadStateObservation {
    let mut row = ReadStateObservation {
        observed_at: as_of.to_owned(),
        ..facts.stated.clone()
    };
    if facts.changed_since_stated() {
        row.availability = "partial".into();
        row.discord_mention_count = None;
        row.reason = Some("mention_count_changed_since_observation".into());
    }
    row
}

/// Every read state under [`rendered_read_state`]; channels are left out,
/// as no reader of read states needs them.
pub(crate) fn session_read_states(state: &AccountState, as_of: &str) -> SessionReadStates {
    let mut observation = state.read_state_observation(as_of);
    observation.read_states = state
        .read_states()
        .map(|facts| rendered_read_state(facts, as_of))
        .collect();
    let mentions_observed = state
        .read_states()
        .filter(|facts| facts.changed_since_stated())
        .map(|facts| (facts.stated.channel_id.clone(), facts.mentioning_messages))
        .collect();
    SessionReadStates {
        observation,
        mentions_observed,
    }
}

/// Consecutive failed writes after which the store no longer follows the
/// session: the view stops being live until a write succeeds.
pub(crate) const STALLED_AFTER_FAILURES: u64 = 3;

/// What the writer reports about itself, for liveness and status.
#[derive(Debug, Default)]
pub(crate) struct WriterHealth {
    pending: AtomicBool,
    write_errors: AtomicU64,
    consecutive_write_errors: AtomicU64,
    activity_unknown_channel: AtomicU64,
    failed: AtomicBool,
    last_flush_at: Mutex<Option<String>>,
}

impl WriterHealth {
    pub(crate) fn set_pending(&self, pending: bool) {
        self.pending.store(pending, Ordering::Relaxed);
    }
    pub(crate) fn write_failed(&self) {
        self.write_errors.fetch_add(1, Ordering::Relaxed);
        self.consecutive_write_errors
            .fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn write_succeeded(&self) {
        self.consecutive_write_errors.store(0, Ordering::Relaxed);
    }
    /// The last writes failed: the store does not follow the session.
    pub(crate) fn stalled(&self) -> bool {
        self.consecutive_write_errors.load(Ordering::Relaxed) >= STALLED_AFTER_FAILURES
    }
    pub(crate) fn unknown_channels(&self, count: usize) {
        self.activity_unknown_channel
            .fetch_add(count as u64, Ordering::Relaxed);
    }
    pub(crate) fn flushed(&self, at: &str) {
        *self
            .last_flush_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(at.to_owned());
    }
    /// The writer stopped by an internal error: the view is no longer live.
    pub(crate) fn fail(&self) {
        self.failed.store(true, Ordering::SeqCst);
    }
    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }
    pub(crate) fn report(&self) -> Value {
        json!({
            "pending": self.pending.load(Ordering::Relaxed),
            "write_errors": self.write_errors.load(Ordering::Relaxed),
            "consecutive_write_errors": self.consecutive_write_errors.load(Ordering::Relaxed),
            "stalled": self.stalled(),
            "activity_unknown_channel": self.activity_unknown_channel.load(Ordering::Relaxed),
            "last_flush_at": *self.last_flush_at.lock().unwrap_or_else(PoisonError::into_inner),
            "internal_error": self.failed(),
        })
    }
}

/// How long `me` waits for READY while the session is connecting.
const IDENTITY_WAIT: Duration = Duration::from_secs(5);

/// The account as the persistent session knows it, for the API.
pub struct LiveAccount {
    session: Arc<dyn AccountSession>,
    writer: Arc<WriterHealth>,
    /// The inventory refresh interval: how long a session stays a source of
    /// the inventory after it was last live.
    backing_interval: Duration,
    /// The account a session of an earlier process served, and when that
    /// session was last live.
    recorded: Option<(String, DateTime<Utc>)>,
}

impl LiveAccount {
    /// A view of `session`; `recorded` is the account and last-live time
    /// from the persisted record of an earlier process.
    pub fn new(
        session: Arc<dyn AccountSession>,
        backing_interval: Duration,
        recorded: Option<(String, DateTime<Utc>)>,
    ) -> Self {
        Self {
            session,
            writer: Arc::default(),
            backing_interval,
            recorded,
        }
    }

    pub(crate) fn session(&self) -> Arc<dyn AccountSession> {
        Arc::clone(&self.session)
    }

    pub(crate) fn writer_health(&self) -> Arc<WriterHealth> {
        Arc::clone(&self.writer)
    }

    /// Ready and hearing from Discord, with a working writer.
    pub(crate) fn live(&self, now: DateTime<Utc>) -> bool {
        self.live_in(&self.session.status(), now)
    }

    fn live_in(&self, status: &SessionStatus, now: DateTime<Utc>) -> bool {
        status.live(now) && !self.writer.failed() && !self.writer.stalled()
    }

    /// The account the session serves, or else the recorded one.
    fn account(&self) -> Option<String> {
        read_account(&*self.session, |state| state.me().id.clone())
            .or_else(|| self.recorded.as_ref().map(|(user, _)| user.clone()))
    }

    /// When a session of `user` was last live, in this process or an earlier
    /// one. The last frame only advances while ready, so it is that time.
    fn last_live_at(&self, status: &SessionStatus, user: &str) -> Option<DateTime<Utc>> {
        let serves = read_account(&*self.session, |state| state.me().id == user).unwrap_or(false);
        let current = status
            .last_frame_at
            .filter(|_| serves && !self.writer.failed());
        let recorded = self
            .recorded
            .as_ref()
            .filter(|(account, _)| account == user)
            .map(|(_, at)| *at);
        current.max(recorded)
    }

    /// Whether Discord requires an action of the account; `None` while the
    /// session does not know.
    pub(crate) fn required_action_present(&self) -> Option<bool> {
        self.session.status().required_action_present
    }

    /// The `inventory_refresh_skipped` report while a session of `user` keeps
    /// the inventory current: live, or live within the inventory refresh
    /// interval (also in an earlier process).
    pub(crate) fn inventory_skip(&self, user: &str, now: DateTime<Utc>) -> Option<Value> {
        let status = self.session.status();
        let last_live_at = self.last_live_at(&status, user)?;
        let within = chrono::Duration::from_std(self.backing_interval)
            .is_ok_and(|interval| now.signed_duration_since(last_live_at) <= interval);
        within.then(|| {
            json!({
                "reason": "gateway_session_inventory",
                "last_refreshed_at": timestamp(last_live_at),
                "refresh_interval_seconds": self.backing_interval.as_secs(),
                "session_state": status.state,
            })
        })
    }

    /// The account user as the session knows it now.
    pub(crate) fn user(&self) -> Option<User> {
        read_account(&*self.session, |state| state.me().clone())
    }

    /// The account user; while the session is connecting without a READY
    /// yet, waits up to 5 s for it.
    pub(crate) async fn wait_for_user(&self) -> Option<User> {
        let deadline = tokio::time::Instant::now() + IDENTITY_WAIT;
        loop {
            if let Some(me) = self.user() {
                return Some(me);
            }
            let connecting = self.session.status().state == SessionState::Connecting;
            if !connecting || tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The read states as of the last frame, whether the session is live,
    /// and its state; `None` before the first READY of this process.
    pub(crate) fn read_states(
        &self,
        now: DateTime<Utc>,
    ) -> Option<(SessionReadStates, bool, SessionState)> {
        let status = self.session.status();
        let as_of = timestamp(status.last_frame_at?);
        let view = read_account(&*self.session, |state| session_read_states(state, &as_of))?;
        Some((view, self.live_in(&status, now), status.state))
    }

    /// Open DMs and group DMs, and what they are as of, while live.
    pub(crate) fn dms(&self, now: DateTime<Utc>) -> Option<(Vec<Channel>, String)> {
        let status = self.session.status();
        if !self.live_in(&status, now) {
            return None;
        }
        let as_of = timestamp(status.last_frame_at?);
        read_account(&*self.session, |state| (state.dms(), as_of))
    }

    /// The account's own membership of `guild` while live, with role names.
    pub(crate) fn own_member(&self, guild: &str, now: DateTime<Utc>) -> Option<Value> {
        let status = self.session.status();
        if !self.live_in(&status, now) {
            return None;
        }
        let as_of = timestamp(status.last_frame_at?);
        read_account(&*self.session, |state| {
            if !matches!(state.guild_presence(guild), GuildPresence::Member { .. }) {
                return None;
            }
            let facts = state.guild(guild)?;
            let member = facts.own_member.as_ref()?;
            let roles: Vec<Value> = member
                .roles
                .iter()
                .map(|id| {
                    let name = facts.roles.iter().find(|role| &role.id == id);
                    json!({"id": id, "name": name.and_then(|role| role.name.clone())})
                })
                .collect();
            Some(json!({
                "user_id": state.me().id,
                "guild_id": guild,
                "nick": member.nick,
                "roles": roles,
                "role_membership_status": "observed",
                "role_membership_reason": null,
                "observed_at": as_of,
                "joined_at": member.joined_at,
            }))
        })
        .flatten()
    }

    /// The rule skipping targets the session proves gone, while live.
    pub(crate) fn known_gone(&self, now: DateTime<Utc>) -> Option<Arc<dyn KnownGone>> {
        self.live(now).then(|| {
            Arc::new(SessionKnownGone {
                session: Arc::clone(&self.session),
            }) as Arc<dyn KnownGone>
        })
    }

    /// The `gateway_session` status object.
    pub(crate) fn status_report(&self, now: DateTime<Utc>) -> Value {
        let status = self.session.status();
        json!({
            "mode": "persistent",
            "state": status.state,
            "state_reason": status.state_reason,
            "state_since": timestamp(status.state_since),
            "live": self.live_in(&status, now),
            "as_of": status.last_frame_at.map(timestamp),
            "session_started_at": status.session_started_at.map(timestamp),
            "session_age_seconds": status.session_started_at.map(|at| now.signed_duration_since(at).num_seconds().max(0)),
            "last_live_at": self.account().and_then(|user| self.last_live_at(&status, &user)).map(timestamp),
            "resumes": status.resumes,
            "identifies_last_24h": status.identifies_last_24h,
            "identify_cap_per_24h": status.identify_cap_per_24h,
            "next_attempt_at": status.next_attempt_at.map(timestamp),
            "last_close": status.last_close.as_ref().map(|close| json!({"code": close.code, "reason": close.reason, "at": timestamp(close.at)})),
            "heartbeat": {"opcode": status.heartbeat.opcode, "interval_ms": status.heartbeat.interval_ms, "last_ack_at": status.heartbeat.last_ack_at.map(timestamp)},
            "required_action_present": status.required_action_present,
            "last_event_at": status.last_event_at.map(timestamp),
            "events": status.events,
            "malformed_events": status.malformed_events,
            "store": self.writer.report(),
        })
    }
}

/// Skips targets the session proves gone; see [`gone_reason`].
struct SessionKnownGone {
    session: Arc<dyn AccountSession>,
}

impl KnownGone for SessionKnownGone {
    fn gone(&self, target: &AccountTarget) -> Option<GoneReason> {
        read_account(&*self.session, |state| gone_reason(state, target)).flatten()
    }
}

/// Why the session proves `target` gone: its guild was left, its channel or
/// thread was deleted, or a guild whose channels were all listed lacks it.
/// Absence proves nothing else: an unavailable or unknown guild, a guild
/// with an unparsed channel, a thread, and a DM are never gone.
fn gone_reason(state: &AccountState, target: &AccountTarget) -> Option<GoneReason> {
    let guild = target.guild_id.as_deref()?;
    let thread = matches!(target.kind, 10..=12);
    let presence = state.guild_presence(guild);
    if presence == GuildPresence::Left {
        return Some(GoneReason::LeftGuild);
    }
    match state.channel_presence(&target.channel_id) {
        ChannelPresence::Deleted if thread => Some(GoneReason::DeletedThread),
        ChannelPresence::Deleted => Some(GoneReason::DeletedChannel),
        ChannelPresence::Present => None,
        ChannelPresence::Unknown => (!thread
            && presence
                == GuildPresence::Member {
                    channels_complete: true,
                })
        .then_some(GoneReason::DeletedChannel),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use discord_api::account_events::{
        AccountEvent, ChannelRef, GuildAvailable, GuildFacts, MessageActivity, OwnMember,
        ReadyEvent,
    };
    use discord_api::account_observation::ReadStateObservation;
    use discord_api::gateway_session::HeartbeatStatus;
    use discord_api::types::Role;
    use tokio::sync::Notify;

    pub(crate) const ME: &str = "7";
    pub(crate) const NOW: &str = "2026-12-12T00:00:00Z";

    pub(crate) fn now() -> DateTime<Utc> {
        NOW.parse().unwrap()
    }

    pub(crate) fn channel(id: &str, guild: Option<&str>, kind: i32, last: Option<&str>) -> Channel {
        Channel {
            id: id.into(),
            guild_id: guild.map(Into::into),
            kind,
            last_message_id: last.map(Into::into),
            ..Channel::default()
        }
    }

    pub(crate) fn user(id: &str, name: Option<&str>) -> User {
        User {
            id: id.into(),
            username: name.map(Into::into),
            ..User::default()
        }
    }

    pub(crate) fn read_state(channel: &str, read: &str, count: u64) -> ReadStateObservation {
        ReadStateObservation {
            channel_id: channel.into(),
            last_read_message_id: Some(read.into()),
            discord_mention_count: Some(count),
            observed_at: NOW.into(),
            version: None,
            availability: "available".into(),
            reason: None,
        }
    }

    /// READY for the account `7`: guild 42 (channels 100, 101, thread 110),
    /// guild 43 unavailable, and a DM 300 with user 8.
    pub(crate) fn ready() -> ReadyEvent {
        let mut dm = channel("300", None, 1, Some("950"));
        dm.recipients = vec![user("8", None)];
        let mut thread = channel("110", Some("42"), 11, Some("500"));
        thread.parent_id = Some("100".into());
        ReadyEvent {
            me: user(ME, Some("me")),
            observation: AccountObservation {
                account_user_id: ME.into(),
                observed_at: NOW.into(),
                version: Some("1".into()),
                partial: false,
                read_states: vec![read_state("100", "90", 0), read_state("300", "950", 0)],
                channels: vec![
                    channel("100", Some("42"), 0, Some("90")),
                    channel("101", Some("42"), 0, Some("80")),
                    thread,
                    dm,
                ],
                inventory_complete: false,
                inventory_errors: Vec::new(),
            },
            guilds: vec![
                GuildFacts {
                    id: "42".into(),
                    name: Some("guild".into()),
                    available: true,
                    channels_complete: true,
                    roles: vec![Role {
                        id: "5".into(),
                        name: Some("mods".into()),
                        ..Role::default()
                    }],
                    own_member: Some(OwnMember {
                        roles: vec!["5".into()],
                        nick: Some("nick".into()),
                        joined_at: Some("2020-01-01T00:00:00Z".into()),
                    }),
                },
                GuildFacts {
                    id: "43".into(),
                    name: None,
                    available: false,
                    channels_complete: false,
                    roles: Vec::new(),
                    own_member: None,
                },
            ],
            users: vec![user("8", Some("friend"))],
            guild_list_complete: true,
        }
    }

    pub(crate) fn status(
        state: SessionState,
        last_frame_at: Option<DateTime<Utc>>,
    ) -> SessionStatus {
        SessionStatus {
            state,
            state_reason: None,
            state_since: now(),
            session_started_at: last_frame_at,
            last_frame_at,
            resumes: 0,
            identifies_last_24h: 1,
            identify_cap_per_24h: 6,
            next_attempt_at: None,
            last_close: None,
            heartbeat: HeartbeatStatus {
                opcode: 1,
                interval_ms: Some(41_250),
                last_ack_at: last_frame_at,
            },
            required_action_present: Some(false),
            last_event_at: last_frame_at,
            events: BTreeMap::new(),
            malformed_events: 0,
        }
    }

    /// A session driven by the test: its status, state and changes.
    pub(crate) struct FakeSession {
        pub(crate) status: Mutex<SessionStatus>,
        state: Mutex<Option<AccountState>>,
        pending: Mutex<AccountChanges>,
        changed: Notify,
    }

    impl FakeSession {
        /// Ready and live at [`now`], with [`ready`] folded.
        pub(crate) fn live() -> Arc<Self> {
            let session = Self::connecting();
            *session.status.lock().unwrap() = status(SessionState::Ready, Some(now()));
            session.apply(&AccountEvent::Ready(Box::new(ready())));
            session
        }

        pub(crate) fn connecting() -> Arc<Self> {
            Arc::new(Self {
                status: Mutex::new(status(SessionState::Connecting, None)),
                state: Mutex::new(None),
                pending: Mutex::new(AccountChanges::default()),
                changed: Notify::new(),
            })
        }

        pub(crate) fn apply(&self, event: &AccountEvent) {
            let mut state = self.state.lock().unwrap();
            let changes = match (&mut *state, event) {
                (_, AccountEvent::Ready(ready)) => {
                    let mut fresh = AccountState::from_ready(ready);
                    let changes = fresh.apply(event);
                    *state = Some(fresh);
                    changes
                }
                (Some(state), event) => state.apply(event),
                (None, _) => return,
            };
            self.pending.lock().unwrap().merge(changes);
            self.changed.notify_one();
        }

        pub(crate) fn set_state(&self, state: SessionState, last_frame_at: Option<DateTime<Utc>>) {
            let mut status = self.status.lock().unwrap();
            status.state = state;
            status.last_frame_at = last_frame_at;
        }
    }

    #[async_trait::async_trait]
    impl AccountSession for FakeSession {
        fn status(&self) -> SessionStatus {
            self.status.lock().unwrap().clone()
        }
        fn with_state(&self, read: &mut dyn FnMut(&AccountState)) {
            if let Some(state) = self.state.lock().unwrap().as_ref() {
                read(state);
            }
        }
        async fn next_changes(&self) -> AccountChanges {
            loop {
                let taken = self.take_changes();
                if !taken.is_empty() {
                    return taken;
                }
                self.changed.notified().await;
            }
        }
        fn take_changes(&self) -> AccountChanges {
            std::mem::take(&mut *self.pending.lock().unwrap())
        }
        fn restore(&self, mut changes: AccountChanges) {
            let mut pending = self.pending.lock().unwrap();
            changes.merge(std::mem::take(&mut *pending));
            *pending = changes;
        }
    }

    pub(crate) fn live_account(session: &Arc<FakeSession>) -> LiveAccount {
        LiveAccount::new(
            Arc::clone(session) as Arc<dyn AccountSession>,
            Duration::from_secs(24 * 60 * 60),
            None,
        )
    }

    fn target(channel: &str, guild: Option<&str>, kind: i32) -> AccountTarget {
        AccountTarget {
            account_user_id: ME.into(),
            channel_id: channel.into(),
            guild_id: guild.map(Into::into),
            parent_id: None,
            kind,
            generation: "g".into(),
            first_discovered_at: NOW.into(),
            last_seen_at: NOW.into(),
            last_attempt_at: None,
            last_checked_at: None,
            next_check_at: None,
            backfill_before: None,
            increment_after: None,
            history_status: "pending".into(),
            next_direction: "backward".into(),
            last_error: None,
            known_activity_id: None,
        }
    }

    fn message(channel: &str, guild: Option<&str>, id: &str, mentions: &[&str]) -> AccountEvent {
        AccountEvent::MessageCreated(MessageActivity {
            channel_id: channel.into(),
            guild_id: guild.map(Into::into),
            message_id: id.into(),
            author_id: Some("8".into()),
            mentioned_user_ids: mentions.iter().map(|id| id.to_string()).collect(),
            mention_everyone: false,
            mentioned_role_ids: Vec::new(),
        })
    }

    #[test]
    fn liveness_follows_frames_and_the_writer() {
        let session = FakeSession::live();
        let account = live_account(&session);
        assert!(account.live(now()));
        assert!(
            !account.live(now() + chrono::Duration::seconds(90)),
            "no frames for over two intervals"
        );
        assert!(account
            .inventory_skip(ME, now() + chrono::Duration::hours(23))
            .is_some());
        assert!(account
            .inventory_skip(ME, now() + chrono::Duration::hours(25))
            .is_none());
        assert!(
            account.inventory_skip("other", now()).is_none(),
            "another account"
        );
        account.writer_health().fail();
        assert!(!account.live(now()), "a failed writer is not live");
        assert_eq!(
            account.status_report(now())["store"]["internal_error"],
            true
        );
    }

    #[test]
    fn a_recent_record_keeps_a_restarted_process_session_backed() {
        let session = FakeSession::connecting();
        let recorded = now() - chrono::Duration::hours(2);
        let account = LiveAccount::new(
            Arc::clone(&session) as Arc<dyn AccountSession>,
            Duration::from_secs(24 * 60 * 60),
            Some((ME.to_owned(), recorded)),
        );
        assert!(!account.live(now()));
        let skip = account.inventory_skip(ME, now()).unwrap();
        assert_eq!(skip["reason"], "gateway_session_inventory");
        assert_eq!(skip["session_state"], "connecting");
        assert!(account
            .inventory_skip(ME, recorded + chrono::Duration::hours(25))
            .is_none());
        assert!(
            account.inventory_skip("8", now()).is_none(),
            "a record of another account backs nothing"
        );
    }

    #[test]
    fn changed_read_states_lose_their_count_and_carry_a_lower_bound() {
        let session = FakeSession::live();
        session.apply(&message("300", None, "960", &[]));
        session.apply(&message("100", Some("42"), "95", &[]));
        let (view, live, _) = live_account(&session).read_states(now()).unwrap();
        assert!(live);
        let row = |id: &str| {
            view.observation
                .read_states
                .iter()
                .find(|row| row.channel_id == id)
                .unwrap()
                .clone()
        };
        assert_eq!(row("300").discord_mention_count, None);
        assert_eq!(row("300").availability, "partial");
        assert_eq!(
            row("300").reason.as_deref(),
            Some("mention_count_changed_since_observation")
        );
        assert_eq!(row("300").last_read_message_id.as_deref(), Some("950"));
        assert_eq!(view.mentions_observed.get("300"), Some(&1));
        assert_eq!(
            row("100").discord_mention_count,
            Some(0),
            "a plain message changes nothing"
        );
        assert!(!view.mentions_observed.contains_key("100"));
    }

    #[test]
    fn known_gone_follows_the_three_way_guild_state() {
        let session = FakeSession::live();
        let account = live_account(&session);
        let gone = account.known_gone(now()).unwrap();
        assert_eq!(gone.gone(&target("100", Some("42"), 0)), None);
        assert_eq!(
            gone.gone(&target("199", Some("42"), 0)),
            Some(GoneReason::DeletedChannel),
            "a complete guild lacks it"
        );
        assert_eq!(
            gone.gone(&target("199", Some("42"), 11)),
            None,
            "absent threads prove nothing"
        );
        assert_eq!(
            gone.gone(&target("400", Some("43"), 0)),
            None,
            "unavailable guild"
        );
        assert_eq!(
            gone.gone(&target("500", Some("44"), 0)),
            Some(GoneReason::LeftGuild),
            "absent from a complete READY list"
        );
        assert_eq!(gone.gone(&target("301", None, 1)), None, "DMs stay due");
        session.apply(&AccountEvent::ChannelDeleted(ChannelRef {
            id: "110".into(),
            guild_id: Some("42".into()),
            kind: 11,
        }));
        assert_eq!(
            gone.gone(&target("110", Some("42"), 11)),
            Some(GoneReason::DeletedThread)
        );
        session.apply(&AccountEvent::GuildRemoved {
            guild_id: "43".into(),
            unavailable: false,
        });
        assert_eq!(
            gone.gone(&target("400", Some("43"), 0)),
            Some(GoneReason::LeftGuild)
        );
        session.apply(&AccountEvent::GuildAvailable(Box::new(GuildAvailable {
            facts: GuildFacts {
                id: "46".into(),
                name: Some("partial".into()),
                available: true,
                channels_complete: false,
                roles: Vec::new(),
                own_member: None,
            },
            channels: vec![channel("460", Some("46"), 0, None)],
            members: Vec::new(),
        })));
        assert_eq!(
            gone.gone(&target("461", Some("46"), 0)),
            None,
            "an unparsed channel list proves nothing"
        );
        session.set_state(SessionState::Resuming, Some(now()));
        assert!(
            account.known_gone(now()).is_none(),
            "nothing is skipped when not live"
        );
    }

    #[test]
    fn every_thread_kind_is_a_deleted_thread_and_a_left_guilds_thread_is_left() {
        let session = FakeSession::live();
        let account = live_account(&session);
        let gone = account.known_gone(now()).unwrap();
        for (id, kind) in [("120", 10), ("121", 12)] {
            assert_eq!(
                gone.gone(&target(id, Some("42"), kind)),
                None,
                "absent threads prove nothing: kind {kind}"
            );
            session.apply(&AccountEvent::ChannelDeleted(ChannelRef {
                id: id.into(),
                guild_id: Some("42".into()),
                kind,
            }));
            assert_eq!(
                gone.gone(&target(id, Some("42"), kind)),
                Some(GoneReason::DeletedThread),
                "kind {kind}"
            );
        }
        assert_eq!(
            gone.gone(&target("130", Some("44"), 11)),
            Some(GoneReason::LeftGuild),
            "a thread of a guild absent from READY"
        );
        session.apply(&AccountEvent::GuildRemoved {
            guild_id: "42".into(),
            unavailable: false,
        });
        assert_eq!(
            gone.gone(&target("110", Some("42"), 11)),
            Some(GoneReason::LeftGuild)
        );
    }

    #[test]
    fn own_member_and_dms_come_from_the_session_while_live() {
        let session = FakeSession::live();
        let account = live_account(&session);
        let member = account.own_member("42", now()).unwrap();
        assert_eq!(member["nick"], "nick");
        assert_eq!(member["roles"], json!([{"id":"5","name":"mods"}]));
        assert!(account.own_member("43", now()).is_none());
        let (dms, as_of) = account.dms(now()).unwrap();
        assert_eq!(dms.len(), 1);
        assert_eq!(dms[0].recipients[0].username.as_deref(), Some("friend"));
        assert_eq!(as_of, timestamp(now()));
        session.set_state(SessionState::BackingOff, Some(now()));
        assert!(account.dms(now()).is_none());
        assert!(account.own_member("42", now()).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn identity_waits_for_ready_while_connecting() {
        let session = FakeSession::connecting();
        let account = live_account(&session);
        let started = tokio::time::Instant::now();
        assert!(account.wait_for_user().await.is_none());
        assert!(started.elapsed() >= IDENTITY_WAIT);
        session.apply(&AccountEvent::Ready(Box::new(ready())));
        assert_eq!(account.wait_for_user().await.unwrap().id, ME);
        for state in [
            SessionState::StoppedFatal,
            SessionState::BackingOff,
            SessionState::Capped,
        ] {
            let other = FakeSession::connecting();
            other.set_state(state, None);
            let started = tokio::time::Instant::now();
            assert!(live_account(&other).wait_for_user().await.is_none());
            assert!(started.elapsed() < Duration::from_millis(1), "{state:?}");
        }
        let stopped = FakeSession::connecting();
        stopped.set_state(SessionState::StoppedFatal, None);
        let started = tokio::time::Instant::now();
        assert!(live_account(&stopped).wait_for_user().await.is_none());
        assert!(
            started.elapsed() < Duration::from_millis(1),
            "no wait once stopped"
        );
    }

    #[test]
    fn status_report_carries_the_session_and_the_writer() {
        let session = FakeSession::live();
        session.status.lock().unwrap().required_action_present = Some(true);
        let account = live_account(&session);
        account.writer_health().unknown_channels(2);
        let report = account.status_report(now() + chrono::Duration::seconds(10));
        assert_eq!(report["mode"], "persistent");
        assert_eq!(report["state"], "ready");
        assert_eq!(report["live"], true);
        assert_eq!(report["session_age_seconds"], 10);
        assert_eq!(report["required_action_present"], true);
        assert_eq!(report["heartbeat"]["opcode"], 1);
        assert_eq!(report["store"]["activity_unknown_channel"], 2);
        assert_eq!(account.required_action_present(), Some(true));
    }
}
