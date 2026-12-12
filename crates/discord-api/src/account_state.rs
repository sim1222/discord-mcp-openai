//! The account as one persistent Gateway session reports it.
//!
//! [`AccountState`] starts from READY and folds every later
//! [`AccountEvent`]. It is a pure fold: no I/O, no clock, no policy. It
//! states facts (which guilds the account is in, which channels exist or
//! were deleted, what Discord stated about read positions and what was
//! observed since); callers decide what those facts mean for them. Each
//! [`AccountState::apply`] returns the [`AccountChanges`] a store following
//! the state needs to write.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use crate::{
    account_events::{
        AccountEvent, GuildAvailable, GuildFacts, MessageAck, MessageActivity, ReadyEvent,
    },
    account_observation::{AccountObservation, ReadStateObservation},
    types::{Channel, User},
};

/// Deleted channel ids remembered per session, oldest forgotten first.
pub(crate) const MAX_DELETED_CHANNELS: usize = 4096;

/// Whether the account is in a guild, as far as the session knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuildPresence {
    /// Listed available. `channels_complete`: every channel of the guild was
    /// listed and parsed, so a channel the state lacks does not exist.
    Member { channels_complete: bool },
    /// Listed unavailable (an outage): its channels are kept.
    Unavailable,
    /// The account left, or a complete READY guild list lacks it.
    Left,
    /// Nothing is known.
    Unknown,
}

/// Whether a channel exists, as far as the session knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelPresence {
    Present,
    /// Deleted during this session.
    Deleted,
    /// Not known: never listed, unparsable, or forgotten.
    Unknown,
}

/// A channel's read state: what Discord stated, and what the session
/// observed after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadStateFacts {
    /// Discord's statement, from READY or `MESSAGE_ACK`.
    pub stated: ReadStateObservation,
    /// Messages from other users after the read position that may raise
    /// Discord's mention count: in a DM, mentioning the account,
    /// `@everyone`, or a role the account holds (any role when its roles are
    /// unknown).
    pub mentioning_messages: u32,
    /// Activity seen without a message body above the read position.
    pub unbodied_activity: bool,
    /// Version of the last applied ack.
    ack_version: Option<u64>,
    /// Newest message seen with a body since the statement.
    newest_bodied: Option<String>,
}

impl ReadStateFacts {
    fn stated(stated: ReadStateObservation) -> Self {
        Self {
            stated,
            mentioning_messages: 0,
            unbodied_activity: false,
            ack_version: None,
            newest_bodied: None,
        }
    }

    /// Whether the session observed something after Discord's statement
    /// that may have changed it.
    pub fn changed_since_stated(&self) -> bool {
        self.mentioning_messages > 0 || self.unbodied_activity
    }
}

#[derive(Debug, Clone, Default)]
struct DeletedChannels {
    order: VecDeque<String>,
    ids: HashSet<String>,
}

impl DeletedChannels {
    fn insert(&mut self, id: &str) {
        if self.ids.insert(id.to_owned()) {
            self.order.push_back(id.to_owned());
            if self.order.len() > MAX_DELETED_CHANNELS {
                if let Some(oldest) = self.order.pop_front() {
                    self.ids.remove(&oldest);
                }
            }
        }
    }

    fn remove(&mut self, id: &str) {
        if self.ids.remove(id) {
            self.order.retain(|kept| kept != id);
        }
    }
}

/// What changed since a store last followed the state. Changes coalesce:
/// its size is bounded by the account's channels and guilds, never by the
/// number of events.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountChanges {
    /// READY replaced the whole state: everything is to be written.
    pub replaced: bool,
    /// Channels, threads or DMs to write in full from the state.
    pub channels: BTreeSet<String>,
    /// Channels' newest message ids, raise-only. May name channels the
    /// state does not know.
    pub activity: BTreeMap<String, String>,
    /// Channels whose read state changed.
    pub read_states: BTreeSet<String>,
    /// Guilds whose row, role names or own membership changed.
    pub guilds: BTreeSet<String>,
    /// The DM list changed.
    pub dms: bool,
}

impl AccountChanges {
    /// Whether nothing is to be written.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Fold `later` into these changes.
    pub fn merge(&mut self, later: AccountChanges) {
        self.replaced |= later.replaced;
        self.channels.extend(later.channels);
        for (channel, id) in later.activity {
            match self.activity.get(&channel) {
                Some(held) if !newer(&id, Some(held)) => {}
                _ => {
                    self.activity.insert(channel, id);
                }
            }
        }
        self.read_states.extend(later.read_states);
        self.guilds.extend(later.guilds);
        self.dms |= later.dms;
    }
}

fn snowflake_value(id: &str) -> u64 {
    id.parse().unwrap_or(0)
}

/// Whether `candidate` is a newer message id than `current`.
fn newer(candidate: &str, current: Option<&str>) -> bool {
    current.is_none_or(|current| snowflake_value(candidate) > snowflake_value(current))
}

fn is_dm(channel: &Channel) -> bool {
    channel.guild_id.is_none() && matches!(channel.kind, 1 | 3)
}

/// The account's guilds, channels, DMs and read states.
#[derive(Debug, Clone)]
pub struct AccountState {
    me: User,
    users: HashMap<String, User>,
    guilds: HashMap<String, GuildFacts>,
    guild_list_complete: bool,
    left: HashSet<String>,
    channels: HashMap<String, Channel>,
    read_version: Option<String>,
    read_partial: bool,
    read_states: BTreeMap<String, ReadStateFacts>,
    deleted: DeletedChannels,
}

impl AccountState {
    /// The state READY describes.
    pub fn from_ready(ready: &ReadyEvent) -> Self {
        let mut users: HashMap<String, User> = ready
            .users
            .iter()
            .map(|user| (user.id.clone(), user.clone()))
            .collect();
        users.insert(ready.me.id.clone(), ready.me.clone());
        let observation = &ready.observation;
        Self {
            me: ready.me.clone(),
            users,
            guilds: ready
                .guilds
                .iter()
                .map(|guild| (guild.id.clone(), guild.clone()))
                .collect(),
            guild_list_complete: ready.guild_list_complete,
            left: HashSet::new(),
            channels: observation
                .channels
                .iter()
                .map(|channel| (channel.id.clone(), channel.clone()))
                .collect(),
            read_version: observation.version.clone(),
            read_partial: observation.partial,
            read_states: observation
                .read_states
                .iter()
                .map(|stated| {
                    (
                        stated.channel_id.clone(),
                        ReadStateFacts::stated(stated.clone()),
                    )
                })
                .collect(),
            deleted: DeletedChannels::default(),
        }
    }

    /// Fold `event`, returning what changed. READY replaces the state.
    pub fn apply(&mut self, event: &AccountEvent) -> AccountChanges {
        let mut changes = AccountChanges::default();
        match event {
            AccountEvent::Ready(ready) => {
                *self = Self::from_ready(ready);
                changes.replaced = true;
            }
            AccountEvent::Resumed | AccountEvent::RequiredActionUpdated { .. } => {}
            AccountEvent::ChannelsUpserted(channels) => {
                for channel in channels {
                    let channel = self.upsert_channel(channel.clone(), &mut changes);
                    changes.dms |= is_dm(&channel);
                    changes.channels.insert(channel.id);
                }
            }
            AccountEvent::ChannelUnparsed {
                guild_id,
                channel_id,
            } => {
                if let Some(guild) = self.guilds.get_mut(guild_id) {
                    guild.channels_complete = false;
                    changes.guilds.insert(guild_id.clone());
                }
                if let Some(id) = channel_id {
                    self.deleted.remove(id);
                }
            }
            AccountEvent::ChannelDeleted(deleted) => {
                if let Some(channel) = self.channels.remove(&deleted.id) {
                    changes.dms |= is_dm(&channel);
                }
                if deleted.guild_id.is_some() {
                    self.deleted.insert(&deleted.id);
                }
            }
            AccountEvent::GuildAvailable(guild) => self.guild_available(guild, &mut changes),
            AccountEvent::GuildRemoved {
                guild_id,
                unavailable: true,
            } => {
                if let Some(guild) = self.guilds.get_mut(guild_id) {
                    guild.available = false;
                }
            }
            AccountEvent::GuildRemoved { guild_id, .. } => {
                self.guilds.remove(guild_id);
                self.left.insert(guild_id.clone());
                self.channels
                    .retain(|_, channel| channel.guild_id.as_deref() != Some(guild_id.as_str()));
            }
            AccountEvent::MessageCreated(message) => {
                if self.observe_message(message) {
                    changes.read_states.insert(message.channel_id.clone());
                }
                self.raise_activity(&message.channel_id, &message.message_id, &mut changes);
            }
            AccountEvent::MessageAcked(ack) => {
                if self.ack(ack) {
                    changes.read_states.insert(ack.channel_id.clone());
                }
            }
            AccountEvent::MemberUpdated(update) => {
                if update.user_id == self.me.id {
                    if let Some(guild) = self.guilds.get_mut(&update.guild_id) {
                        guild.own_member = Some(update.member.clone());
                        changes.guilds.insert(update.guild_id.clone());
                    }
                }
            }
            AccountEvent::ChannelActivity(updates) => {
                for update in updates {
                    self.observe_unbodied(
                        &update.channel_id,
                        &update.last_message_id,
                        &mut changes,
                    );
                    self.raise_activity(&update.channel_id, &update.last_message_id, &mut changes);
                }
            }
            AccountEvent::GuildUpdated(update) => {
                if let Some(guild) = self.guilds.get_mut(&update.id) {
                    if update.name.is_some() {
                        guild.name = update.name.clone();
                    }
                    if let Some(roles) = &update.roles {
                        guild.roles = roles.clone();
                    }
                    changes.guilds.insert(update.id.clone());
                }
            }
            AccountEvent::RoleUpserted { guild_id, role } => {
                if let Some(guild) = self.guilds.get_mut(guild_id) {
                    guild.roles.retain(|held| held.id != role.id);
                    guild.roles.push(role.clone());
                    changes.guilds.insert(guild_id.clone());
                }
            }
            AccountEvent::RoleDeleted { guild_id, role_id } => {
                if let Some(guild) = self.guilds.get_mut(guild_id) {
                    guild.roles.retain(|held| &held.id != role_id);
                    changes.guilds.insert(guild_id.clone());
                }
            }
            AccountEvent::UserUpdated(user) => {
                if user.id == self.me.id {
                    self.me = user.clone();
                }
                self.users.insert(user.id.clone(), user.clone());
            }
        }
        changes
    }

    fn guild_available(&mut self, guild: &GuildAvailable, changes: &mut AccountChanges) {
        let id = guild.facts.id.clone();
        let mut facts = guild.facts.clone();
        let own = guild
            .members
            .iter()
            .find(|(user, _)| *user == self.me.id)
            .map(|(_, member)| member.clone());
        facts.own_member =
            own.or_else(|| self.guilds.get(&id).and_then(|old| old.own_member.clone()));
        let mut previous: HashMap<String, Channel> = HashMap::new();
        self.channels.retain(|channel_id, channel| {
            if channel.guild_id.as_deref() == Some(id.as_str()) {
                previous.insert(channel_id.clone(), channel.clone());
                false
            } else {
                true
            }
        });
        for mut channel in guild.channels.iter().cloned() {
            if let Some(old) = previous.remove(&channel.id) {
                raise(&mut channel, old.last_message_id.as_deref());
            }
            self.deleted.remove(&channel.id);
            changes.channels.insert(channel.id.clone());
            self.channels.insert(channel.id.clone(), channel);
        }
        if !facts.channels_complete {
            // An incomplete listing proves nothing about the channels it lacks.
            self.channels.extend(previous);
        }
        self.left.remove(&id);
        changes.guilds.insert(id.clone());
        self.guilds.insert(id, facts);
    }

    fn upsert_channel(&mut self, mut channel: Channel, changes: &mut AccountChanges) -> Channel {
        if let Some(old) = self.channels.get(&channel.id) {
            let raised = channel
                .last_message_id
                .as_deref()
                .is_some_and(|id| newer(id, old.last_message_id.as_deref()));
            raise(&mut channel, old.last_message_id.as_deref());
            if channel.guild_id.is_none() {
                channel.guild_id = old.guild_id.clone();
            }
            if channel.recipients.is_empty() {
                channel.recipients = old.recipients.clone();
            }
            if raised {
                if let Some(id) = channel.last_message_id.clone() {
                    self.observe_unbodied(&channel.id, &id, changes);
                    changes.merge(AccountChanges {
                        activity: BTreeMap::from([(channel.id.clone(), id)]),
                        ..AccountChanges::default()
                    });
                }
            }
        }
        for recipient in &mut channel.recipients {
            if recipient.username.is_some() || recipient.global_name.is_some() {
                self.users.insert(recipient.id.clone(), recipient.clone());
            } else if let Some(known) = self.users.get(&recipient.id) {
                *recipient = known.clone();
            }
        }
        self.deleted.remove(&channel.id);
        self.channels.insert(channel.id.clone(), channel.clone());
        channel
    }

    fn raise_activity(&mut self, channel_id: &str, message_id: &str, changes: &mut AccountChanges) {
        let rose = match self.channels.get_mut(channel_id) {
            Some(channel) if newer(message_id, channel.last_message_id.as_deref()) => {
                channel.last_message_id = Some(message_id.to_owned());
                true
            }
            Some(_) => false,
            None => true,
        };
        if rose {
            changes.merge(AccountChanges {
                activity: BTreeMap::from([(channel_id.to_owned(), message_id.to_owned())]),
                ..AccountChanges::default()
            });
        }
    }

    /// Record a posted message against the channel's read state.
    fn observe_message(&mut self, message: &MessageActivity) -> bool {
        let Some(facts) = self.read_states.get_mut(&message.channel_id) else {
            return false;
        };
        if newer(&message.message_id, facts.newest_bodied.as_deref()) {
            facts.newest_bodied = Some(message.message_id.clone());
        }
        if message.author_id.as_deref() == Some(self.me.id.as_str())
            || !newer(
                &message.message_id,
                facts.stated.last_read_message_id.as_deref(),
            )
        {
            return false;
        }
        let own_roles = message
            .guild_id
            .as_ref()
            .and_then(|guild| self.guilds.get(guild))
            .and_then(|guild| guild.own_member.as_ref())
            .map(|own| &own.roles);
        let mentions_my_roles = !message.mentioned_role_ids.is_empty()
            && own_roles.is_none_or(|roles| {
                message
                    .mentioned_role_ids
                    .iter()
                    .any(|role| roles.contains(role))
            });
        let qualifies = message.guild_id.is_none()
            || message.mentioned_user_ids.contains(&self.me.id)
            || message.mention_everyone
            || mentions_my_roles;
        if qualifies {
            facts.mentioning_messages = facts.mentioning_messages.saturating_add(1);
        }
        qualifies
    }

    /// Record activity seen without a message body.
    fn observe_unbodied(
        &mut self,
        channel_id: &str,
        message_id: &str,
        changes: &mut AccountChanges,
    ) {
        let Some(facts) = self.read_states.get_mut(channel_id) else {
            return;
        };
        let above_read = newer(message_id, facts.stated.last_read_message_id.as_deref());
        let unseen_body = newer(message_id, facts.newest_bodied.as_deref());
        if above_read && unseen_body && !facts.unbodied_activity {
            facts.unbodied_activity = true;
            changes.read_states.insert(channel_id.to_owned());
        }
    }

    /// Apply Discord's statement of a read state, unless an ack with a higher
    /// version was already applied.
    fn ack(&mut self, ack: &MessageAck) -> bool {
        let version = ack.version.as_deref().and_then(|v| v.parse::<u64>().ok());
        let previous = self.read_states.get(&ack.channel_id);
        if let (Some(version), Some(held)) = (version, previous.and_then(|p| p.ack_version)) {
            if version < held {
                return false;
            }
        }
        let count = ack.mention_count;
        let last_read_message_id = ack
            .message_id
            .clone()
            .or_else(|| previous.and_then(|old| old.stated.last_read_message_id.clone()));
        let mut facts = ReadStateFacts::stated(ReadStateObservation {
            channel_id: ack.channel_id.clone(),
            last_read_message_id,
            discord_mention_count: count,
            observed_at: String::new(),
            version: ack.version.clone(),
            availability: if count.is_some() {
                "available"
            } else {
                "partial"
            }
            .into(),
            reason: count.is_none().then(|| "mention_count_not_observed".into()),
        });
        facts.ack_version = version;
        self.read_states.insert(ack.channel_id.clone(), facts);
        true
    }

    /// The account user.
    pub fn me(&self) -> &User {
        &self.me
    }

    /// Whether the account is in guild `id`.
    pub fn guild_presence(&self, id: &str) -> GuildPresence {
        match self.guilds.get(id) {
            Some(guild) if guild.available => GuildPresence::Member {
                channels_complete: guild.channels_complete,
            },
            Some(_) => GuildPresence::Unavailable,
            None if self.left.contains(id) || self.guild_list_complete => GuildPresence::Left,
            None => GuildPresence::Unknown,
        }
    }

    /// Whether channel `id` exists.
    pub fn channel_presence(&self, id: &str) -> ChannelPresence {
        if self.channels.contains_key(id) {
            ChannelPresence::Present
        } else if self.deleted.ids.contains(id) {
            ChannelPresence::Deleted
        } else {
            ChannelPresence::Unknown
        }
    }

    /// What the session knows of guild `id`, if the account is in it.
    pub fn guild(&self, id: &str) -> Option<&GuildFacts> {
        self.guilds.get(id)
    }

    /// Every guild the account is in, available or not.
    pub fn guilds(&self) -> impl Iterator<Item = &GuildFacts> {
        self.guilds.values()
    }

    /// Channel `id`, if known.
    pub fn channel(&self, id: &str) -> Option<&Channel> {
        self.channels.get(id)
    }

    /// Every known channel, thread and open DM.
    pub fn channels(&self) -> impl Iterator<Item = &Channel> {
        self.channels.values()
    }

    /// Read states, as stated and as observed since.
    pub fn read_states(&self) -> impl Iterator<Item = &ReadStateFacts> {
        self.read_states.values()
    }

    /// The read state of channel `id`, if Discord stated one.
    pub fn read_state(&self, id: &str) -> Option<&ReadStateFacts> {
        self.read_states.get(id)
    }

    /// Discord's read states exactly as stated, with `observed_at` set to
    /// `as_of`, and no channels (see [`AccountState::channels`]).
    /// Observations since the statements are not applied: see
    /// [`AccountState::read_states`].
    pub fn read_state_observation(&self, as_of: &str) -> AccountObservation {
        AccountObservation {
            account_user_id: self.me.id.clone(),
            observed_at: as_of.to_owned(),
            version: self.read_version.clone(),
            partial: self.read_partial,
            read_states: self
                .read_states
                .values()
                .map(|facts| ReadStateObservation {
                    observed_at: as_of.to_owned(),
                    ..facts.stated.clone()
                })
                .collect(),
            channels: Vec::new(),
            inventory_complete: false,
            inventory_errors: Vec::new(),
        }
    }

    /// Open DMs and group DMs, newest activity first. Recipients are named
    /// where a name is known; others carry their id only.
    pub fn dms(&self) -> Vec<Channel> {
        let mut dms: Vec<Channel> = self
            .channels
            .values()
            .filter(|channel| is_dm(channel))
            .map(|channel| {
                let mut channel = channel.clone();
                for recipient in &mut channel.recipients {
                    if let Some(known) = self.users.get(&recipient.id) {
                        *recipient = known.clone();
                    }
                }
                channel
            })
            .collect();
        dms.sort_by_key(|channel| {
            std::cmp::Reverse(
                channel
                    .last_message_id
                    .as_deref()
                    .map_or(snowflake_value(&channel.id), snowflake_value),
            )
        });
        dms
    }
}

fn raise(channel: &mut Channel, previous: Option<&str>) {
    if let Some(previous) = previous {
        if channel
            .last_message_id
            .as_deref()
            .is_none_or(|current| newer(previous, Some(current)))
        {
            channel.last_message_id = Some(previous.to_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account_events::tests::{parse, ready_payload};
    use serde_json::{json, Value};

    fn state() -> AccountState {
        let Some(AccountEvent::Ready(ready)) = parse("READY", &ready_payload(), "t0").unwrap()
        else {
            panic!()
        };
        AccountState::from_ready(&ready)
    }

    fn state_from(payload: Value) -> AccountState {
        let Some(AccountEvent::Ready(ready)) = parse("READY", &payload, "t0").unwrap() else {
            panic!()
        };
        AccountState::from_ready(&ready)
    }

    fn apply(state: &mut AccountState, name: &str, d: Value) -> AccountChanges {
        state.apply(&parse(name, &d, "t1").unwrap().expect(name))
    }

    fn facts(state: &AccountState, channel: &str) -> ReadStateFacts {
        state
            .read_states()
            .find(|facts| facts.stated.channel_id == channel)
            .cloned()
            .unwrap()
    }

    fn last_message(state: &AccountState, channel: &str) -> Option<String> {
        state
            .channel(channel)
            .and_then(|c| c.last_message_id.clone())
    }

    fn message(id: &str, channel: &str, guild: Option<&str>, extra: Value) -> Value {
        let mut d = json!({"id":id,"channel_id":channel,"author":{"id":"8"}});
        if let Some(guild) = guild {
            d["guild_id"] = json!(guild);
        }
        for (key, value) in extra.as_object().unwrap() {
            d[key] = value.clone();
        }
        d
    }

    #[test]
    fn ready_gives_discords_statements_as_of_the_requested_time() {
        let state = state();
        let observation = state.read_state_observation("2026-12-12T10:00:00Z");
        assert_eq!(observation.account_user_id, "7");
        assert_eq!(
            observation.read_states[0].observed_at,
            "2026-12-12T10:00:00Z"
        );
        assert_eq!(observation.read_states[0].discord_mention_count, Some(1));
        assert!(
            observation.channels.is_empty(),
            "readers of read states only"
        );
        assert_eq!(state.dms()[0].recipients[0].display_name(), "Alice");
        assert_eq!(
            state
                .guild("42")
                .unwrap()
                .own_member
                .as_ref()
                .unwrap()
                .roles,
            ["555"]
        );
        assert_eq!(state.me().id, "7");
    }

    #[test]
    fn a_new_ready_replaces_everything() {
        let mut state = state();
        apply(
            &mut state,
            "CHANNEL_CREATE",
            json!({"id":"301","type":1,"recipient_ids":["8"]}),
        );
        let changes = apply(&mut state, "READY", ready_payload());
        assert!(changes.replaced);
        assert_eq!(state.channel_presence("301"), ChannelPresence::Unknown);
    }

    #[test]
    fn a_message_raises_activity_and_nothing_ever_lowers_it() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "MESSAGE_CREATE",
            message("95", "100", Some("42"), json!({})),
        );
        assert_eq!(
            changes.activity,
            BTreeMap::from([("100".into(), "95".into())])
        );
        assert!(changes.channels.is_empty());
        let changes = apply(
            &mut state,
            "MESSAGE_CREATE",
            message("93", "100", Some("42"), json!({})),
        );
        assert!(changes.activity.is_empty());
        apply(
            &mut state,
            "CHANNEL_UPDATE",
            json!({"id":"100","type":0,"guild_id":"42","name":"renamed","last_message_id":"91"}),
        );
        assert_eq!(last_message(&state, "100").as_deref(), Some("95"));
    }

    #[test]
    fn activity_for_an_unknown_channel_is_passed_on() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "PASSIVE_UPDATE_V2",
            json!({"updated_channels":[{"id":"999","last_message_id":"5"},{"id":"100","last_message_id":"96"}]}),
        );
        assert_eq!(changes.activity.len(), 2);
        assert_eq!(last_message(&state, "100").as_deref(), Some("96"));
    }

    #[test]
    fn mentioning_messages_are_counted_until_an_ack() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "MESSAGE_CREATE",
            message("301", "300", None, json!({})),
        );
        assert_eq!(changes.read_states, BTreeSet::from(["300".to_owned()]));
        apply(
            &mut state,
            "MESSAGE_CREATE",
            message("302", "300", None, json!({})),
        );
        let seen = facts(&state, "300");
        assert_eq!(seen.mentioning_messages, 2);
        assert_eq!(
            seen.stated.discord_mention_count,
            Some(1),
            "Discord's count is never changed"
        );
        assert!(seen.changed_since_stated());
        let changes = apply(
            &mut state,
            "MESSAGE_ACK",
            json!({"channel_id":"300","message_id":"302","mention_count":0,"version":4}),
        );
        assert!(changes.read_states.contains("300"));
        let acked = facts(&state, "300");
        assert_eq!(acked.stated.discord_mention_count, Some(0));
        assert_eq!(acked.stated.last_read_message_id.as_deref(), Some("302"));
        assert_eq!(acked.stated.version.as_deref(), Some("4"));
        assert!(!acked.changed_since_stated());
    }

    #[test]
    fn plain_own_and_already_read_messages_are_not_counted() {
        let mut state = state();
        apply(
            &mut state,
            "MESSAGE_ACK",
            json!({"channel_id":"100","message_id":"90","mention_count":0}),
        );
        for d in [
            message("95", "100", Some("42"), json!({})),
            message("96", "100", Some("42"), json!({"mention_roles":["999"]})),
            message("97", "300", None, json!({"author":{"id":"7"}})),
            message(
                "98",
                "300",
                None,
                json!({"author":{"id":"7"},"mentions":[{"id":"7"}]}),
            ),
            message("280", "300", None, json!({})),
        ] {
            assert!(apply(&mut state, "MESSAGE_CREATE", d)
                .read_states
                .is_empty());
        }
        assert!(!facts(&state, "100").changed_since_stated());
        assert!(!facts(&state, "300").changed_since_stated());
        for extra in [
            json!({"mentions":[{"id":"7"}]}),
            json!({"mention_roles":["555"]}),
            json!({"mention_everyone":true}),
        ] {
            let mut state = super::tests::state();
            apply(
                &mut state,
                "MESSAGE_ACK",
                json!({"channel_id":"100","message_id":"90","mention_count":0}),
            );
            assert!(
                apply(
                    &mut state,
                    "MESSAGE_CREATE",
                    message("95", "100", Some("42"), extra.clone())
                )
                .read_states
                .contains("100"),
                "{extra}"
            );
        }
    }

    #[test]
    fn role_mentions_count_when_the_accounts_roles_are_unknown() {
        let mut payload = ready_payload();
        payload["merged_members"] = json!([[], []]);
        let mut state = state_from(payload);
        apply(
            &mut state,
            "MESSAGE_ACK",
            json!({"channel_id":"100","message_id":"90","mention_count":0}),
        );
        assert!(apply(
            &mut state,
            "MESSAGE_CREATE",
            message("95", "100", Some("42"), json!({"mention_roles":["999"]}))
        )
        .read_states
        .contains("100"));
    }

    #[test]
    fn activity_without_a_body_above_the_read_position_is_recorded() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "PASSIVE_UPDATE_V2",
            json!({"updated_channels":[{"id":"300","last_message_id":"310"}]}),
        );
        assert!(changes.read_states.contains("300"));
        assert!(facts(&state, "300").unbodied_activity);
        let mut state = super::tests::state();
        apply(
            &mut state,
            "MESSAGE_CREATE",
            message("305", "300", None, json!({"author":{"id":"7"}})),
        );
        apply(
            &mut state,
            "CHANNEL_UNREAD_UPDATE",
            json!({"channel_unread_updates":[{"id":"300","last_message_id":"305"}]}),
        );
        assert!(!facts(&state, "300").unbodied_activity, "the body was seen");
        apply(
            &mut state,
            "CHANNEL_UPDATE",
            json!({"id":"300","type":1,"last_message_id":"306"}),
        );
        assert!(
            facts(&state, "300").unbodied_activity,
            "a channel update that raises activity"
        );
        let mut state = super::tests::state();
        apply(
            &mut state,
            "PASSIVE_UPDATE_V2",
            json!({"updated_channels":[{"id":"300","last_message_id":"285"}]}),
        );
        assert!(
            !facts(&state, "300").unbodied_activity,
            "at or below the read position"
        );
    }

    #[test]
    fn acks_follow_discords_versions_and_counts() {
        let mut state = state();
        apply(
            &mut state,
            "MESSAGE_ACK",
            json!({"channel_id":"300","message_id":"299","mention_count":0,"version":5}),
        );
        assert!(apply(
            &mut state,
            "MESSAGE_ACK",
            json!({"channel_id":"300","message_id":"298","mention_count":3,"version":4})
        )
        .read_states
        .is_empty());
        assert_eq!(facts(&state, "300").stated.discord_mention_count, Some(0));
        apply(
            &mut state,
            "MESSAGE_ACK",
            json!({"channel_id":"300","message_id":"250","version":6}),
        );
        let unread = facts(&state, "300");
        assert_eq!(
            unread.stated.last_read_message_id.as_deref(),
            Some("250"),
            "mark-unread moves back"
        );
        assert_eq!(unread.stated.discord_mention_count, None);
        assert_eq!(unread.stated.availability, "partial");
    }

    #[test]
    fn a_message_never_invents_a_read_state() {
        let mut state = state();
        apply(
            &mut state,
            "MESSAGE_CREATE",
            message("95", "100", Some("42"), json!({"mentions":[{"id":"7"}]})),
        );
        assert!(state
            .read_states()
            .all(|facts| facts.stated.channel_id != "100"));
    }

    #[test]
    fn a_new_dm_appears_with_its_recipient_and_a_closed_dm_leaves() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "CHANNEL_CREATE",
            json!({"id":"301","type":1,"last_message_id":"400","recipients":[{"id":"9","username":"bob"}]}),
        );
        assert!(changes.dms && changes.channels.contains("301"));
        assert_eq!(state.dms()[0].id, "301");
        assert_eq!(state.dms()[0].recipients[0].display_name(), "bob");
        apply(
            &mut state,
            "CHANNEL_CREATE",
            json!({"id":"302","type":1,"recipient_ids":["8"]}),
        );
        let dm = state.dms().into_iter().find(|dm| dm.id == "302").unwrap();
        assert_eq!(dm.recipients[0].display_name(), "Alice");
        apply(
            &mut state,
            "CHANNEL_CREATE",
            json!({"id":"303","type":1,"recipient_ids":["404"]}),
        );
        let dm = state.dms().into_iter().find(|dm| dm.id == "303").unwrap();
        assert_eq!(
            (
                dm.recipients[0].id.as_str(),
                dm.recipients[0].username.as_deref()
            ),
            ("404", None)
        );
        let changes = apply(&mut state, "CHANNEL_DELETE", json!({"id":"301","type":1}));
        assert!(changes.dms);
        assert!(state.dms().iter().all(|dm| dm.id != "301"));
        assert_eq!(
            state.channel_presence("301"),
            ChannelPresence::Unknown,
            "a closed DM is not deleted"
        );
    }

    #[test]
    fn deletions_are_facts_and_reappearing_channels_clear_them() {
        let mut state = state();
        assert_eq!(state.channel_presence("100"), ChannelPresence::Present);
        assert_eq!(state.channel_presence("101"), ChannelPresence::Unknown);
        apply(
            &mut state,
            "THREAD_DELETE",
            json!({"id":"110","guild_id":"42","type":11,"parent_id":"100"}),
        );
        assert_eq!(state.channel_presence("110"), ChannelPresence::Deleted);
        apply(
            &mut state,
            "THREAD_CREATE",
            json!({"id":"110","guild_id":"42","type":11,"parent_id":"100"}),
        );
        assert_eq!(state.channel_presence("110"), ChannelPresence::Present);
    }

    #[test]
    fn guild_presence_tells_members_outages_and_leaves_apart() {
        let mut state = state();
        assert_eq!(
            state.guild_presence("42"),
            GuildPresence::Member {
                channels_complete: true
            }
        );
        assert_eq!(state.guild_presence("43"), GuildPresence::Unavailable);
        assert_eq!(
            state.guild_presence("777"),
            GuildPresence::Left,
            "a complete READY list lacks it"
        );
        apply(
            &mut state,
            "GUILD_DELETE",
            json!({"id":"42","unavailable":true}),
        );
        assert_eq!(state.guild_presence("42"), GuildPresence::Unavailable);
        assert_eq!(state.channel_presence("100"), ChannelPresence::Present);
        apply(&mut state, "GUILD_DELETE", json!({"id":"42"}));
        assert_eq!(state.guild_presence("42"), GuildPresence::Left);
        assert!(state
            .channels()
            .all(|c| c.guild_id.as_deref() != Some("42")));
        apply(
            &mut state,
            "GUILD_CREATE",
            json!({"id":"42","channels":[{"id":"100","type":0}]}),
        );
        assert_eq!(
            state.guild_presence("42"),
            GuildPresence::Member {
                channels_complete: true
            }
        );
    }

    #[test]
    fn an_incomplete_listing_never_proves_absence() {
        let mut payload = ready_payload();
        payload["guilds"]
            .as_array_mut()
            .unwrap()
            .push(json!({"no_id": true}));
        let state = state_from(payload);
        assert_eq!(state.guild_presence("777"), GuildPresence::Unknown);
        let mut payload = ready_payload();
        payload["guilds"][0]["channels"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":"101","type":"bad"}));
        let mut state = state_from(payload);
        assert_eq!(
            state.guild_presence("42"),
            GuildPresence::Member {
                channels_complete: false
            }
        );
        apply(
            &mut state,
            "GUILD_CREATE",
            json!({"id":"42","channels":[{"id":"102","type":[]}]}),
        );
        assert_eq!(
            state.channel_presence("100"),
            ChannelPresence::Present,
            "kept: the listing was incomplete"
        );
    }

    #[test]
    fn an_unparsable_channel_event_makes_its_guilds_listing_incomplete() {
        let mut state = state();
        assert_eq!(
            state.guild_presence("42"),
            GuildPresence::Member {
                channels_complete: true
            }
        );
        apply(
            &mut state,
            "CHANNEL_DELETE",
            json!({"id":"105","guild_id":"42","type":0}),
        );
        let changes = apply(
            &mut state,
            "CHANNEL_CREATE",
            json!({"id":"105","guild_id":"42","type":"not-a-number"}),
        );
        assert_eq!(
            state.guild_presence("42"),
            GuildPresence::Member {
                channels_complete: false
            },
            "a channel the state lacks may exist"
        );
        assert_eq!(
            state.channel_presence("105"),
            ChannelPresence::Unknown,
            "neither present nor deleted"
        );
        assert!(changes.guilds.contains("42"));
    }

    #[test]
    fn a_channel_update_that_raises_activity_reports_it() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "CHANNEL_UPDATE",
            json!({"id":"100","type":0,"guild_id":"42","last_message_id":"97"}),
        );
        assert_eq!(
            changes.activity,
            BTreeMap::from([("100".into(), "97".into())])
        );
        let changes = apply(
            &mut state,
            "CHANNEL_UPDATE",
            json!({"id":"100","type":0,"guild_id":"42","last_message_id":"96"}),
        );
        assert!(changes.activity.is_empty(), "never lowered");
    }

    #[test]
    fn guild_create_adds_channels_roles_and_own_membership() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "GUILD_CREATE",
            json!({
                "id":"44","name":"Other","roles":[{"id":"600","name":"crew"}],
                "channels":[{"id":"200","type":0,"name":"lobby"}],
                "threads":[{"id":"210","type":11,"parent_id":"200"}],
                "members":[{"user":{"id":"7"},"roles":["600"],"nick":null}]
            }),
        );
        assert_eq!(
            changes.channels,
            BTreeSet::from(["200".into(), "210".into()])
        );
        assert_eq!(changes.guilds, BTreeSet::from(["44".into()]));
        let guild = state.guild("44").unwrap();
        assert_eq!(guild.roles[0].name.as_deref(), Some("crew"));
        assert_eq!(guild.own_member.as_ref().unwrap().roles, ["600"]);
        assert_eq!(
            state.channel("210").unwrap().guild_id.as_deref(),
            Some("44")
        );
    }

    #[test]
    fn member_role_guild_and_user_updates_are_folded() {
        let mut state = state();
        assert!(apply(
            &mut state,
            "GUILD_MEMBER_UPDATE",
            json!({"guild_id":"42","user":{"id":"8"},"roles":["1"]})
        )
        .is_empty());
        let changes = apply(
            &mut state,
            "GUILD_MEMBER_UPDATE",
            json!({"guild_id":"42","user":{"id":"7"},"roles":["556"],"nick":"x"}),
        );
        assert_eq!(changes.guilds, BTreeSet::from(["42".into()]));
        assert_eq!(
            state
                .guild("42")
                .unwrap()
                .own_member
                .as_ref()
                .unwrap()
                .roles,
            ["556"]
        );
        apply(
            &mut state,
            "GUILD_ROLE_CREATE",
            json!({"guild_id":"42","role":{"id":"556","name":"new"}}),
        );
        apply(
            &mut state,
            "GUILD_ROLE_UPDATE",
            json!({"guild_id":"42","role":{"id":"555","name":"moderators"}}),
        );
        apply(
            &mut state,
            "GUILD_ROLE_DELETE",
            json!({"guild_id":"42","role_id":"556"}),
        );
        let names: Vec<_> = state
            .guild("42")
            .unwrap()
            .roles
            .iter()
            .map(|r| r.name.clone().unwrap())
            .collect();
        assert_eq!(names, ["moderators"]);
        apply(
            &mut state,
            "GUILD_UPDATE",
            json!({"id":"42","name":"Renamed"}),
        );
        assert_eq!(state.guild("42").unwrap().name.as_deref(), Some("Renamed"));
        apply(
            &mut state,
            "USER_UPDATE",
            json!({"id":"7","username":"me2","global_name":"Me Two"}),
        );
        assert_eq!(state.me().display_name(), "Me Two");
    }

    #[test]
    fn thread_list_sync_upserts_threads_with_their_guild() {
        let mut state = state();
        let changes = apply(
            &mut state,
            "THREAD_LIST_SYNC",
            json!({"guild_id":"42","threads":[{"id":"120","type":11,"parent_id":"100"}]}),
        );
        assert!(changes.channels.contains("120"));
        assert_eq!(
            state.channel("120").unwrap().guild_id.as_deref(),
            Some("42")
        );
    }

    #[test]
    fn resumed_and_required_action_change_nothing_here() {
        let mut state = state();
        assert!(apply(&mut state, "RESUMED", json!({})).is_empty());
        assert!(apply(
            &mut state,
            "USER_REQUIRED_ACTION_UPDATE",
            json!({"required_action":"X"})
        )
        .is_empty());
    }

    #[test]
    fn changes_coalesce_and_keep_the_highest_activity() {
        let mut changes = AccountChanges::default();
        changes.merge(AccountChanges {
            activity: BTreeMap::from([("1".into(), "20".into())]),
            channels: BTreeSet::from(["5".into()]),
            ..AccountChanges::default()
        });
        changes.merge(AccountChanges {
            activity: BTreeMap::from([("1".into(), "10".into()), ("2".into(), "3".into())]),
            channels: BTreeSet::from(["5".into()]),
            dms: true,
            ..AccountChanges::default()
        });
        assert_eq!(changes.activity["1"], "20");
        assert_eq!(changes.activity.len(), 2);
        assert_eq!(changes.channels.len(), 1);
        assert!(changes.dms && !changes.replaced);
    }

    #[test]
    fn the_deleted_set_is_bounded() {
        let mut state = state();
        for id in 1..=(MAX_DELETED_CHANNELS as u64 + 10) {
            apply(
                &mut state,
                "THREAD_DELETE",
                json!({"id": (1000 + id).to_string(), "guild_id": "42", "type": 11}),
            );
        }
        assert_eq!(state.deleted.ids.len(), MAX_DELETED_CHANNELS);
        assert_eq!(state.channel_presence("1001"), ChannelPresence::Unknown);
        let newest = (1000 + MAX_DELETED_CHANNELS as u64 + 10).to_string();
        assert_eq!(state.channel_presence(&newest), ChannelPresence::Deleted);
    }
}
