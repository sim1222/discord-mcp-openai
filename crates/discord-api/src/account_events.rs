//! Typed, content-free events of a user account's Gateway session.
//!
//! Dispatch payloads are parsed into [`AccountEvent`]s inside this crate, so
//! raw payloads never leave it. Message events carry ids, mention facts and
//! nothing else: no content, embeds, attachments or author names.

use serde::Serialize;
use serde_json::Value;

use crate::{
    account_observation::{guild_channels, snowflake, AccountObservation},
    types::{Channel, Role, User},
};

/// One event of the account's session that the account state folds.
#[derive(Debug, Clone)]
pub enum AccountEvent {
    /// A new session's READY: the whole account state.
    Ready(Box<ReadyEvent>),
    /// The session resumed; events missed while disconnected were replayed.
    Resumed,
    /// Channels, threads or DMs created, updated or listed.
    ChannelsUpserted(Vec<Channel>),
    /// A channel or thread of a guild was created or updated, but its
    /// payload did not parse: the guild's channel listing is incomplete.
    ChannelUnparsed {
        guild_id: String,
        channel_id: Option<String>,
    },
    /// A channel, thread or DM deleted (a DM: closed).
    ChannelDeleted(ChannelRef),
    /// A guild became available or was joined, with its channels.
    GuildAvailable(Box<GuildAvailable>),
    /// The account left a guild, or it became unavailable (an outage).
    GuildRemoved { guild_id: String, unavailable: bool },
    /// A message was posted.
    MessageCreated(MessageActivity),
    /// The account's read position in a channel moved, on any client.
    MessageAcked(MessageAck),
    /// A guild member changed; only the account's own entry matters.
    MemberUpdated(MemberUpdate),
    /// Channels' newest message ids, without the messages.
    ChannelActivity(Vec<ChannelActivity>),
    /// A guild's name or roles changed.
    GuildUpdated(GuildUpdate),
    /// A role was created or changed.
    RoleUpserted { guild_id: String, role: Role },
    /// A role was deleted.
    RoleDeleted { guild_id: String, role_id: String },
    /// The account user changed.
    UserUpdated(User),
    /// Whether Discord requires an action of the account (verify, accept
    /// terms). Only the presence of an action, never the action.
    RequiredActionUpdated { present: bool },
}

/// READY, parsed.
#[derive(Debug, Clone)]
pub struct ReadyEvent {
    pub me: User,
    /// Read states and every listed channel, thread and DM. DM recipients
    /// are resolved from READY's deduplicated `users`.
    pub observation: AccountObservation,
    pub guilds: Vec<GuildFacts>,
    /// Users READY lists, for DM participant names.
    pub users: Vec<User>,
    /// Whether READY's guild list was present and every entry had an id, so
    /// a guild it lacks is not one the account is in.
    pub guild_list_complete: bool,
}

/// `GUILD_UPDATE`, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuildUpdate {
    pub id: String,
    pub name: Option<String>,
    /// `None` when the payload did not list roles.
    pub roles: Option<Vec<Role>>,
}

/// What READY or `GUILD_CREATE` says about one guild.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GuildFacts {
    pub id: String,
    pub name: Option<String>,
    pub available: bool,
    /// Whether the payload listed every channel of the guild and each one
    /// parsed, so a channel it lacks does not exist.
    pub channels_complete: bool,
    pub roles: Vec<Role>,
    /// The account's own membership, when the payload carries it.
    pub own_member: Option<OwnMember>,
}

/// The account's own membership of a guild.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct OwnMember {
    pub roles: Vec<String>,
    pub nick: Option<String>,
    pub joined_at: Option<String>,
}

/// `GUILD_CREATE`, parsed.
#[derive(Debug, Clone)]
pub struct GuildAvailable {
    pub facts: GuildFacts,
    pub channels: Vec<Channel>,
    /// Members the payload lists (user id, membership); the fold keeps the
    /// account's own. Only the account's own entry when the account is
    /// known, else at most [`MAX_GUILD_CREATE_MEMBERS`].
    pub members: Vec<(String, OwnMember)>,
}

/// The most member entries kept from one `GUILD_CREATE` when the account
/// is not known yet.
pub(crate) const MAX_GUILD_CREATE_MEMBERS: usize = 16;

/// A deleted channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelRef {
    pub id: String,
    pub guild_id: Option<String>,
    pub kind: i32,
}

/// A posted message, without its content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageActivity {
    pub channel_id: String,
    pub guild_id: Option<String>,
    pub message_id: String,
    pub author_id: Option<String>,
    pub mentioned_user_ids: Vec<String>,
    pub mention_everyone: bool,
    pub mentioned_role_ids: Vec<String>,
}

/// `MESSAGE_ACK`: Discord's statement of a channel's read state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageAck {
    pub channel_id: String,
    pub message_id: Option<String>,
    pub mention_count: Option<u64>,
    pub version: Option<String>,
}

/// `GUILD_MEMBER_UPDATE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberUpdate {
    pub guild_id: String,
    pub user_id: String,
    pub member: OwnMember,
}

/// One channel's newest message id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelActivity {
    pub channel_id: String,
    pub last_message_id: String,
}

/// Dispatch names counted individually; every other name counts as `other`.
pub(crate) const COUNTED_EVENTS: [&str; 27] = [
    "READY",
    "READY_SUPPLEMENTAL",
    "RESUMED",
    "MESSAGE_CREATE",
    "MESSAGE_UPDATE",
    "MESSAGE_DELETE",
    "MESSAGE_DELETE_BULK",
    "MESSAGE_ACK",
    "CHANNEL_CREATE",
    "CHANNEL_UPDATE",
    "CHANNEL_DELETE",
    "THREAD_CREATE",
    "THREAD_UPDATE",
    "THREAD_DELETE",
    "THREAD_LIST_SYNC",
    "GUILD_CREATE",
    "GUILD_DELETE",
    "GUILD_MEMBER_UPDATE",
    "PASSIVE_UPDATE_V1",
    "PASSIVE_UPDATE_V2",
    "CHANNEL_UNREAD_UPDATE",
    "GUILD_UPDATE",
    "GUILD_ROLE_CREATE",
    "GUILD_ROLE_UPDATE",
    "GUILD_ROLE_DELETE",
    "USER_UPDATE",
    "USER_REQUIRED_ACTION_UPDATE",
];

/// The counter key of dispatch `name`.
pub(crate) fn counter_key(name: &str) -> &'static str {
    COUNTED_EVENTS
        .iter()
        .find(|known| **known == name)
        .copied()
        .unwrap_or("other")
}

/// Why a dispatch the fold needs could not be parsed. Never carries payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("gateway dispatch {0} was malformed")]
pub(crate) struct MalformedDispatch(pub(crate) &'static str);

/// Parse dispatch `name` with data `d`, observed at `at` (RFC 3339), for
/// the account `me` when it is known.
///
/// `Ok(None)` for a dispatch the fold does not use: message edits and
/// deletions, and every event this crate does not know.
pub(crate) fn parse(
    name: &str,
    d: &Value,
    at: &str,
    me: Option<&str>,
) -> Result<Option<AccountEvent>, MalformedDispatch> {
    let key = counter_key(name);
    let malformed = || MalformedDispatch(key);
    Ok(Some(match name {
        "READY" => AccountEvent::Ready(Box::new(ready(d, at).ok_or_else(malformed)?)),
        "RESUMED" => AccountEvent::Resumed,
        "READY_SUPPLEMENTAL" => {
            let Some(list) = d["lazy_private_channels"].as_array() else {
                return Ok(None);
            };
            AccountEvent::ChannelsUpserted(list.iter().filter_map(channel).collect())
        }
        "CHANNEL_CREATE" | "CHANNEL_UPDATE" | "THREAD_CREATE" | "THREAD_UPDATE" => {
            match (channel(d), snowflake(&d["guild_id"])) {
                (Some(channel), _) => AccountEvent::ChannelsUpserted(vec![channel]),
                (None, Some(guild_id)) => AccountEvent::ChannelUnparsed {
                    guild_id,
                    channel_id: snowflake(&d["id"]),
                },
                (None, None) => return Err(malformed()),
            }
        }
        "THREAD_LIST_SYNC" => {
            let guild = snowflake(&d["guild_id"]).ok_or_else(malformed)?;
            let threads = d["threads"].as_array().ok_or_else(malformed)?;
            AccountEvent::ChannelsUpserted(
                threads
                    .iter()
                    .filter_map(channel)
                    .map(|mut thread| {
                        thread.guild_id.get_or_insert_with(|| guild.clone());
                        thread
                    })
                    .collect(),
            )
        }
        "CHANNEL_DELETE" | "THREAD_DELETE" => AccountEvent::ChannelDeleted(ChannelRef {
            id: snowflake(&d["id"]).ok_or_else(malformed)?,
            guild_id: snowflake(&d["guild_id"]),
            kind: d["type"]
                .as_i64()
                .and_then(|k| i32::try_from(k).ok())
                .unwrap_or(0),
        }),
        "GUILD_CREATE" => {
            let id = snowflake(&d["id"]).ok_or_else(malformed)?;
            let mut errors = Vec::new();
            let channels = guild_channels(d, &id, &mut errors);
            let parsed_all = errors.is_empty();
            let members = d["members"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|member| {
                    let user =
                        snowflake(&member["user"]["id"]).or(snowflake(&member["user_id"]))?;
                    me.is_none_or(|me| me == user)
                        .then(|| (user, own_member(member)))
                })
                .take(MAX_GUILD_CREATE_MEMBERS)
                .collect();
            AccountEvent::GuildAvailable(Box::new(GuildAvailable {
                facts: guild_facts(d, id, None, parsed_all),
                channels,
                members,
            }))
        }
        "GUILD_DELETE" => AccountEvent::GuildRemoved {
            guild_id: snowflake(&d["id"]).ok_or_else(malformed)?,
            unavailable: d["unavailable"] == true,
        },
        "MESSAGE_CREATE" => AccountEvent::MessageCreated(MessageActivity {
            channel_id: snowflake(&d["channel_id"]).ok_or_else(malformed)?,
            guild_id: snowflake(&d["guild_id"]),
            message_id: snowflake(&d["id"]).ok_or_else(malformed)?,
            author_id: snowflake(&d["author"]["id"]),
            mentioned_user_ids: d["mentions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|user| snowflake(&user["id"]))
                .collect(),
            mention_everyone: d["mention_everyone"] == true,
            mentioned_role_ids: d["mention_roles"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(snowflake)
                .collect(),
        }),
        "MESSAGE_ACK" if d["read_state_type"].as_u64().unwrap_or(0) != 0 => return Ok(None),
        "MESSAGE_ACK" => AccountEvent::MessageAcked(MessageAck {
            channel_id: snowflake(&d["channel_id"]).ok_or_else(malformed)?,
            message_id: snowflake(&d["message_id"]),
            mention_count: d["mention_count"].as_u64(),
            version: number_or_string(&d["version"]),
        }),
        "GUILD_MEMBER_UPDATE" => AccountEvent::MemberUpdated(MemberUpdate {
            guild_id: snowflake(&d["guild_id"]).ok_or_else(malformed)?,
            user_id: snowflake(&d["user"]["id"]).ok_or_else(malformed)?,
            member: own_member(d),
        }),
        "PASSIVE_UPDATE_V1" | "PASSIVE_UPDATE_V2" | "CHANNEL_UNREAD_UPDATE" => {
            let field = match name {
                "PASSIVE_UPDATE_V1" => "channels",
                "PASSIVE_UPDATE_V2" => "updated_channels",
                _ => "channel_unread_updates",
            };
            AccountEvent::ChannelActivity(
                d[field]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|entry| {
                        Some(ChannelActivity {
                            channel_id: snowflake(&entry["id"])?,
                            last_message_id: snowflake(&entry["last_message_id"])?,
                        })
                    })
                    .collect(),
            )
        }
        "GUILD_UPDATE" => AccountEvent::GuildUpdated(GuildUpdate {
            id: snowflake(&d["id"]).ok_or_else(malformed)?,
            name: d["name"].as_str().map(str::to_owned),
            roles: d["roles"]
                .as_array()
                .map(|roles| roles.iter().filter_map(role).collect()),
        }),
        "GUILD_ROLE_CREATE" | "GUILD_ROLE_UPDATE" => AccountEvent::RoleUpserted {
            guild_id: snowflake(&d["guild_id"]).ok_or_else(malformed)?,
            role: role(&d["role"]).ok_or_else(malformed)?,
        },
        "GUILD_ROLE_DELETE" => AccountEvent::RoleDeleted {
            guild_id: snowflake(&d["guild_id"]).ok_or_else(malformed)?,
            role_id: snowflake(&d["role_id"]).ok_or_else(malformed)?,
        },
        "USER_UPDATE" => AccountEvent::UserUpdated(
            serde_json::from_value::<User>(d.clone())
                .ok()
                .filter(|user| user.id.parse::<u64>().is_ok_and(|id| id > 0))
                .ok_or_else(malformed)?,
        ),
        // Only an explicit `null` clears the action; a payload without the
        // key says nothing.
        "USER_REQUIRED_ACTION_UPDATE" => AccountEvent::RequiredActionUpdated {
            present: !d.get("required_action").ok_or_else(malformed)?.is_null(),
        },
        _ => return Ok(None),
    }))
}

fn role(value: &Value) -> Option<Role> {
    Some(Role {
        id: snowflake(&value["id"])?,
        name: value["name"].as_str().map(str::to_owned),
        ..Role::default()
    })
}

fn number_or_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_u64().map(|n| n.to_string()))
}

/// A channel object; `recipient_ids` become id-only recipients, which the
/// fold names from the users it knows.
fn channel(value: &Value) -> Option<Channel> {
    let mut channel = serde_json::from_value::<Channel>(value.clone()).ok()?;
    snowflake(&value["id"])?;
    if channel.recipients.is_empty() {
        channel.recipients = value["recipient_ids"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(snowflake)
            .map(|id| User {
                id,
                ..User::default()
            })
            .collect();
    }
    Some(channel)
}

fn own_member(member: &Value) -> OwnMember {
    OwnMember {
        roles: member["roles"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(snowflake)
            .collect(),
        nick: member["nick"].as_str().map(str::to_owned),
        joined_at: member["joined_at"].as_str().map(str::to_owned),
    }
}

/// What a READY or `GUILD_CREATE` guild object states; `parsed_all` says
/// whether every channel entry of it parsed.
fn guild_facts(guild: &Value, id: String, own: Option<OwnMember>, parsed_all: bool) -> GuildFacts {
    let roles = if guild["data_mode"] == "partial" {
        &guild["partial_updates"]["roles"]
    } else {
        &guild["roles"]
    };
    GuildFacts {
        name: guild["properties"]["name"]
            .as_str()
            .or(guild["name"].as_str())
            .map(str::to_owned),
        available: guild["unavailable"] != true,
        channels_complete: parsed_all
            && guild["unavailable"] != true
            && guild["data_mode"] != "partial"
            && guild["channels"].is_array(),
        roles: roles
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(role)
            .collect(),
        own_member: own,
        id,
    }
}

fn ready(d: &Value, at: &str) -> Option<ReadyEvent> {
    let me: User = serde_json::from_value(d["user"].clone()).ok()?;
    let (mut observation, incomplete_guilds) =
        AccountObservation::from_ready_listing(d, at).ok()?;
    let users: Vec<User> = d["users"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|user| serde_json::from_value::<User>(user.clone()).ok())
        .collect();
    // DEDUPE_USER_OBJECTS: private channels name recipients by id only.
    let recipient_ids: std::collections::HashMap<String, Vec<String>> = d["private_channels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let ids = c["recipient_ids"].as_array()?;
            Some((
                snowflake(&c["id"])?,
                ids.iter().filter_map(snowflake).collect(),
            ))
        })
        .collect();
    for channel in observation
        .channels
        .iter_mut()
        .filter(|c| c.recipients.is_empty())
    {
        if let Some(ids) = recipient_ids.get(&channel.id) {
            channel.recipients = ids
                .iter()
                .map(|id| {
                    users.iter().find(|u| &u.id == id).cloned().unwrap_or(User {
                        id: id.clone(),
                        ..User::default()
                    })
                })
                .collect();
        }
    }
    let guild_list = d["guilds"].as_array();
    // `merged_members` is index-aligned with `guilds`; only a list of the
    // same length can be matched, and only the account's own entry is used.
    let merged = d["merged_members"]
        .as_array()
        .filter(|lists| Some(lists.len()) == guild_list.map(Vec::len));
    let mut guild_list_complete = guild_list.is_some();
    let mut guilds = Vec::new();
    for (index, guild) in guild_list.into_iter().flatten().enumerate() {
        let Some(id) = snowflake(&guild["id"]) else {
            guild_list_complete = false;
            continue;
        };
        let own = merged
            .and_then(|lists| lists.get(index))
            .and_then(Value::as_array)
            .and_then(|members| {
                members
                    .iter()
                    .find(|m| m["user_id"].as_str() == Some(me.id.as_str()))
            })
            .map(own_member);
        let parsed_all = !incomplete_guilds.contains(&id);
        guilds.push(guild_facts(guild, id, own, parsed_all));
    }
    Some(ReadyEvent {
        me,
        observation,
        guilds,
        users,
        guild_list_complete,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    /// [`super::parse`] for the account of [`ready_payload`].
    pub(crate) fn parse(
        name: &str,
        d: &Value,
        at: &str,
    ) -> Result<Option<AccountEvent>, MalformedDispatch> {
        super::parse(name, d, at, Some("7"))
    }

    pub(crate) fn ready_payload() -> Value {
        json!({
            "user": {"id": "7", "username": "me", "global_name": "Me"},
            "session_id": "s", "resume_gateway_url": "wss://gateway-x.discord.gg",
            "users": [{"id": "8", "username": "alice", "global_name": "Alice"}],
            "read_state": {"version": 3, "partial": false, "entries": [
                {"id": "300", "last_message_id": "290", "mention_count": 1}
            ]},
            "private_channels": [{"id": "300", "type": 1, "last_message_id": "299", "recipient_ids": ["8"]}],
            "guilds": [
                {"id": "42", "properties": {"name": "Guild"}, "roles": [{"id": "555", "name": "mods"}],
                 "channels": [{"id": "100", "type": 0, "name": "general", "last_message_id": "90"}],
                 "threads": [{"id": "110", "type": 11, "parent_id": "100"}]},
                {"id": "43", "unavailable": true}
            ],
            "merged_members": [[{"user_id": "7", "roles": ["555"], "nick": "n", "joined_at": "2026-01-01T00:00:00Z"}], []]
        })
    }

    #[test]
    fn ready_resolves_dm_recipients_roles_and_own_membership() {
        let Some(AccountEvent::Ready(ready)) =
            parse("READY", &ready_payload(), "2026-12-12T00:00:00Z").unwrap()
        else {
            panic!("not ready");
        };
        assert_eq!(ready.me.id, "7");
        let dm = ready
            .observation
            .channels
            .iter()
            .find(|c| c.id == "300")
            .unwrap();
        assert_eq!(dm.recipients[0].display_name(), "Alice");
        assert_eq!(ready.guilds[0].roles[0].name.as_deref(), Some("mods"));
        assert_eq!(ready.guilds[0].name.as_deref(), Some("Guild"));
        assert_eq!(ready.guilds[0].own_member.as_ref().unwrap().roles, ["555"]);
        assert!(ready.guilds[0].available && ready.guilds[0].channels_complete);
        assert!(!ready.guilds[1].available && !ready.guilds[1].channels_complete);
        assert!(ready.guild_list_complete);
        assert_eq!(
            ready.observation.read_states[0].discord_mention_count,
            Some(1)
        );
        assert!(ready
            .observation
            .channels
            .iter()
            .any(|c| c.id == "110" && c.guild_id.as_deref() == Some("42")));
    }

    #[test]
    fn message_create_keeps_ids_and_mention_facts_only() {
        let event = parse(
            "MESSAGE_CREATE",
            &json!({"id":"500","channel_id":"100","guild_id":"42","author":{"id":"8","username":"alice"},
                "content":"SECRET-BODY","mentions":[{"id":"7"}],"mention_roles":["555"],"mention_everyone":false,
                "embeds":[{"title":"SECRET-EMBED"}]}),
            "now",
        )
        .unwrap()
        .unwrap();
        let rendered = format!("{event:?}");
        assert!(!rendered.contains("SECRET"), "{rendered}");
        assert!(!rendered.contains("alice"), "{rendered}");
        let AccountEvent::MessageCreated(message) = event else {
            panic!()
        };
        assert_eq!(message.mentioned_user_ids, ["7"]);
        assert_eq!(message.mentioned_role_ids, ["555"]);
        assert!(!message.mention_everyone);
        assert_eq!(message.author_id.as_deref(), Some("8"));
    }

    #[test]
    fn edits_deletions_and_unknown_events_are_not_folded() {
        for name in [
            "MESSAGE_UPDATE",
            "MESSAGE_DELETE",
            "MESSAGE_DELETE_BULK",
            "TYPING_START",
            "SOMETHING_NEW",
        ] {
            assert!(
                parse(
                    name,
                    &json!({"id":"1","channel_id":"2","content":"x"}),
                    "now"
                )
                .unwrap()
                .is_none(),
                "{name}"
            );
        }
        assert_eq!(counter_key("SOMETHING_NEW"), "other");
        assert_eq!(counter_key("MESSAGE_CREATE"), "MESSAGE_CREATE");
    }

    #[test]
    fn channel_events_resolve_recipient_ids_and_deletions_keep_kind() {
        let Some(AccountEvent::ChannelsUpserted(channels)) = parse(
            "CHANNEL_CREATE",
            &json!({"id":"301","type":1,"recipient_ids":["9"]}),
            "now",
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(channels[0].recipients[0].id, "9");
        let Some(AccountEvent::ChannelDeleted(deleted)) = parse(
            "THREAD_DELETE",
            &json!({"id":"110","guild_id":"42","type":11,"parent_id":"100"}),
            "now",
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(
            deleted,
            ChannelRef {
                id: "110".into(),
                guild_id: Some("42".into()),
                kind: 11
            }
        );
    }

    #[test]
    fn passive_updates_and_unread_updates_carry_channel_activity() {
        for (name, field) in [
            ("PASSIVE_UPDATE_V2", "updated_channels"),
            ("PASSIVE_UPDATE_V1", "channels"),
            ("CHANNEL_UNREAD_UPDATE", "channel_unread_updates"),
        ] {
            let Some(AccountEvent::ChannelActivity(updates)) = parse(
                name,
                &json!({"guild_id":"42", field: [{"id":"100","last_message_id":"95"},{"id":"101"}]}),
                "now",
            )
            .unwrap() else { panic!("{name}") };
            assert_eq!(
                updates,
                [ChannelActivity {
                    channel_id: "100".into(),
                    last_message_id: "95".into()
                }]
            );
        }
    }

    #[test]
    fn guild_delete_tells_an_outage_from_a_leave() {
        for (unavailable, expected) in [(json!(true), true), (json!(null), false)] {
            let Some(AccountEvent::GuildRemoved {
                unavailable: seen, ..
            }) = parse(
                "GUILD_DELETE",
                &json!({"id":"42","unavailable":unavailable}),
                "now",
            )
            .unwrap()
            else {
                panic!()
            };
            assert_eq!(seen, expected);
        }
    }

    #[test]
    fn only_the_accounts_own_aligned_merged_member_is_used() {
        let mut payload = ready_payload();
        payload["merged_members"] = json!([[{"user_id": "8", "roles": ["999"]}], []]);
        let Some(AccountEvent::Ready(ready)) = parse("READY", &payload, "now").unwrap() else {
            panic!()
        };
        assert_eq!(
            ready.guilds[0].own_member, None,
            "a foreign member is not the account's"
        );
        payload["merged_members"] = json!([[{"user_id": "7", "roles": ["555"]}]]);
        let Some(AccountEvent::Ready(ready)) = parse("READY", &payload, "now").unwrap() else {
            panic!()
        };
        assert!(
            ready.guilds.iter().all(|g| g.own_member.is_none()),
            "misaligned lists are not matched"
        );
        let supplemental = parse(
            "READY_SUPPLEMENTAL",
            &json!({"merged_members": [[{"user_id": "8", "roles": ["999"]}]], "guilds": [{"id": "42"}]}),
            "now",
        )
        .unwrap();
        assert!(
            supplemental.is_none(),
            "READY_SUPPLEMENTAL members are other users'"
        );
    }

    #[test]
    fn an_unparsable_channel_or_guild_entry_makes_the_listing_incomplete() {
        let mut payload = ready_payload();
        payload["guilds"][0]["channels"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "101", "type": "not-a-number"}));
        payload["guilds"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name": "no id"}));
        let Some(AccountEvent::Ready(ready)) = parse("READY", &payload, "now").unwrap() else {
            panic!()
        };
        assert!(!ready.guilds[0].channels_complete);
        assert!(!ready.guild_list_complete);
        let Some(AccountEvent::GuildAvailable(guild)) = parse(
            "GUILD_CREATE",
            &json!({"id":"44","channels":[{"id":"1","type":0},{"id":"2","type":[]}]}),
            "now",
        )
        .unwrap() else {
            panic!()
        };
        assert!(!guild.facts.channels_complete);
    }

    #[test]
    fn long_session_events_parse_to_facts_only() {
        let Some(AccountEvent::GuildUpdated(update)) = parse(
            "GUILD_UPDATE",
            &json!({"id":"42","name":"Renamed","roles":[{"id":"555","name":"mods"}]}),
            "now",
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(update.name.as_deref(), Some("Renamed"));
        assert_eq!(update.roles.unwrap()[0].id, "555");
        assert!(matches!(
            parse(
                "GUILD_ROLE_UPDATE",
                &json!({"guild_id":"42","role":{"id":"556","name":"x"}}),
                "now"
            )
            .unwrap(),
            Some(AccountEvent::RoleUpserted { .. })
        ));
        assert!(matches!(
            parse(
                "GUILD_ROLE_DELETE",
                &json!({"guild_id":"42","role_id":"556"}),
                "now"
            )
            .unwrap(),
            Some(AccountEvent::RoleDeleted { .. })
        ));
        assert!(matches!(
            parse("USER_UPDATE", &json!({"id":"7","username":"me2"}), "now").unwrap(),
            Some(AccountEvent::UserUpdated(_))
        ));
        let Some(AccountEvent::RequiredActionUpdated { present }) = parse(
            "USER_REQUIRED_ACTION_UPDATE",
            &json!({"required_action":"AGREEMENTS"}),
            "now",
        )
        .unwrap() else {
            panic!()
        };
        assert!(present);
        let Some(AccountEvent::RequiredActionUpdated { present }) = parse(
            "USER_REQUIRED_ACTION_UPDATE",
            &json!({"required_action":null}),
            "now",
        )
        .unwrap() else {
            panic!()
        };
        assert!(!present);
        assert_eq!(
            counter_key("USER_REQUIRED_ACTION_UPDATE"),
            "USER_REQUIRED_ACTION_UPDATE"
        );
    }

    #[test]
    fn a_required_action_update_without_the_key_says_nothing() {
        for d in [json!({}), json!({"other":1}), json!(null)] {
            assert_eq!(
                parse("USER_REQUIRED_ACTION_UPDATE", &d, "now").unwrap_err(),
                MalformedDispatch("USER_REQUIRED_ACTION_UPDATE"),
                "{d}"
            );
        }
    }

    #[test]
    fn an_unparsable_guild_channel_event_names_its_guild() {
        for name in [
            "CHANNEL_CREATE",
            "CHANNEL_UPDATE",
            "THREAD_CREATE",
            "THREAD_UPDATE",
        ] {
            let Some(AccountEvent::ChannelUnparsed {
                guild_id,
                channel_id,
            }) = parse(
                name,
                &json!({"id":"101","guild_id":"42","type":"not-a-number"}),
                "now",
            )
            .unwrap()
            else {
                panic!("{name}")
            };
            assert_eq!(
                (guild_id.as_str(), channel_id.as_deref()),
                ("42", Some("101"))
            );
            assert!(
                parse(name, &json!({"id":"101","type":"not-a-number"}), "now").is_err(),
                "{name} without a guild"
            );
        }
    }

    #[test]
    fn guild_create_finds_the_accounts_member_entry_anywhere_in_the_list() {
        let mut members: Vec<Value> = (100..140)
            .map(|id| json!({"user":{"id":id.to_string()},"roles":[]}))
            .collect();
        members.push(json!({"user":{"id":"7"},"roles":["555"]}));
        let d = json!({"id":"44","channels":[],"members":members});
        let Some(AccountEvent::GuildAvailable(guild)) = parse("GUILD_CREATE", &d, "now").unwrap()
        else {
            panic!()
        };
        assert_eq!(guild.members.len(), 1, "only the account's own entry");
        assert_eq!(guild.members[0].0, "7");
        assert_eq!(guild.members[0].1.roles, ["555"]);
        let Some(AccountEvent::GuildAvailable(unknown)) =
            super::parse("GUILD_CREATE", &d, "now", None).unwrap()
        else {
            panic!()
        };
        assert_eq!(unknown.members.len(), MAX_GUILD_CREATE_MEMBERS);
    }

    #[test]
    fn acks_of_non_channel_read_states_are_ignored() {
        assert!(parse(
            "MESSAGE_ACK",
            &json!({"channel_id":"100","message_id":"5","read_state_type":1}),
            "now"
        )
        .unwrap()
        .is_none());
        assert!(parse(
            "MESSAGE_ACK",
            &json!({"channel_id":"100","message_id":"5","read_state_type":0}),
            "now"
        )
        .unwrap()
        .is_some());
    }

    #[test]
    fn malformed_folded_events_are_reported_without_payload() {
        let error = parse(
            "MESSAGE_CREATE",
            &json!({"channel_id":"x","content":"SECRET"}),
            "now",
        )
        .unwrap_err();
        assert_eq!(error, MalformedDispatch("MESSAGE_CREATE"));
        assert!(!error.to_string().contains("SECRET"));
        assert!(parse("READY", &json!({"user":{"id":"7"}}), "now").is_err());
    }
}
