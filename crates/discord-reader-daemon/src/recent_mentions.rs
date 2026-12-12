//! A bounded cache-only inbox for direct mentions and locally proven replies.

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use discord_api::types::MessageView;
use discord_store::sqlite::recent::{
    RecentCandidates, RecentMessageCandidate, RecentMessageQuery, RecentMessageReader,
};
use discord_store::StoreError;
use serde::Deserialize;
use serde_json::{json, Value};

const SCAN_LIMIT: usize = 200;
/// Index entries one page may walk, excluded rows included.
const VISIT_LIMIT: u32 = 250_000;
pub(crate) const MAX_RESPONSE_BYTES: usize = 12 * 1024;

/// An exclusive message-ID window for a bounded cache-only inbox page.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// Only consider messages newer than this canonical positive snowflake.
    pub since_message_id: String,
    /// Continue older candidates using the preceding page's next_before_message_id.
    #[serde(default)]
    pub before_message_id: Option<String>,
    /// Restrict retained candidates to one server.
    #[serde(default)]
    pub guild_id: Option<String>,
    /// Restrict retained candidates to one channel; intersects with guild_id.
    #[serde(default)]
    pub channel_id: Option<String>,
    /// Maximum returned mentions, from 1 to 50; defaults to 20.
    #[serde(default = "default_limit")]
    pub limit: u32,
}

fn default_limit() -> u32 {
    20
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("{0}")]
    InvalidParams(String),
    #[error(transparent)]
    Cache(#[from] StoreError),
    #[error("recent inbox contains invalid cached message identifiers")]
    InvalidCacheData,
    #[error("one recent mention cannot fit the response budget")]
    ResponseTooLarge,
    #[error("recent inbox processing exceeded its time budget")]
    DeadlineExceeded,
    #[error("recent inbox serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),
}

fn canonical_id(id: &str) -> Option<u64> {
    id.parse::<u64>()
        .ok()
        .filter(|number| *number > 0 && number.to_string() == id)
}

impl Request {
    fn validate(&self) -> Result<(), Error> {
        if !(1..=50).contains(&self.limit) {
            return Err(Error::InvalidParams(
                "limit must be between 1 and 50".into(),
            ));
        }
        for id in std::iter::once(self.since_message_id.as_str())
            .chain(self.before_message_id.as_deref())
            .chain(self.guild_id.as_deref())
            .chain(self.channel_id.as_deref())
        {
            if canonical_id(id).is_none() {
                return Err(Error::InvalidParams(
                    "IDs must be canonical positive u64 snowflakes".into(),
                ));
            }
        }
        if self
            .before_message_id
            .as_deref()
            .is_some_and(|before| canonical_id(before) <= canonical_id(&self.since_message_id))
        {
            return Err(Error::InvalidParams(
                "before_message_id must be newer than since_message_id".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Default, Clone)]
struct ScanEvidence {
    scanned: usize,
    metadata_unknown: usize,
    classification_unresolved: usize,
    out_of_scope: usize,
    fetched_min: Option<DateTime<Utc>>,
    fetched_max: Option<DateTime<Utc>>,
}

impl ScanEvidence {
    fn consume(&mut self, candidate: &RecentMessageCandidate) {
        self.scanned += 1;
        if let Some(at) = candidate
            .row
            .fetched_at
            .as_deref()
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map(|at| at.with_timezone(&Utc))
        {
            self.fetched_min = Some(self.fetched_min.map_or(at, |old| old.min(at)));
            self.fetched_max = Some(self.fetched_max.map_or(at, |old| old.max(at)));
        }
    }
}

struct InboxPage<'a> {
    request: &'a Request,
    mentions: Vec<Value>,
    evidence: ScanEvidence,
    last_consumed: Option<String>,
    newest_candidate: Option<String>,
    /// Continue below this ID once every candidate is consumed (visit budget exhausted).
    visited_floor: Option<String>,
    mentions_inbox: Option<Value>,
}

impl InboxPage<'_> {
    fn response(&self, has_more: bool) -> Value {
        self.response_with_cursor(has_more, self.last_consumed.as_ref(), false)
    }

    fn response_with_cursor(
        &self,
        has_more: bool,
        cursor: Option<&String>,
        visit_budget_exhausted: bool,
    ) -> Value {
        let mut response = json!({
            "mentions":self.mentions,
            "source":"cache",
            "complete":false,
            "coverage_reason":"cache_only_not_live",
            "pagination_mode":"live_keyset",
            "since_message_id":self.request.since_message_id,
            "next_before_message_id":if has_more {cursor} else {None},
            "newest_candidate_message_id":self.newest_candidate,
            "has_more":has_more,
            "scanned":self.evidence.scanned,
            "scan_limit":SCAN_LIMIT,
            "visit_limit":VISIT_LIMIT,
            "visit_budget_exhausted":visit_budget_exhausted,
            "metadata_unknown":self.evidence.metadata_unknown,
            "classification_unresolved":self.evidence.classification_unresolved,
            "out_of_scope":self.evidence.out_of_scope,
            "cache_freshness":"not_live_verified",
            "cache_fetched_at_min":self.evidence.fetched_min.map(|at|at.to_rfc3339()),
            "cache_fetched_at_max":self.evidence.fetched_max.map(|at|at.to_rfc3339()),
            "read_state_evaluated":false,
            "read_status_reason":"not_observed_by_fast_path",
            "excluded_kinds":["role","everyone","dm_without_direct_mention","self_authored"],
        });
        if let Some(inbox) = &self.mentions_inbox {
            response["mentions_inbox"] = inbox.clone();
        }
        response
    }
}

fn reply_match(view: &MessageView, candidate: &RecentMessageCandidate, user: &str) -> (bool, bool) {
    let Some(reference) = &view.reply_to else {
        return (false, false);
    };
    if reference.reference_type == Some(1)
        || !view.message_snapshots.is_empty()
        || reference.status == "deleted"
        || reference
            .channel_id
            .as_deref()
            .is_some_and(|channel| channel != view.channel_id)
        || canonical_id(&reference.message_id).is_none()
    {
        return (false, false);
    }
    let embedded_author = reference
        .referenced
        .as_deref()
        .filter(|target| target.id == reference.message_id && target.channel_id == view.channel_id)
        .map(|target| target.author.id.as_str())
        .filter(|id| canonical_id(id).is_some());
    let author = embedded_author.or(candidate
        .reply_author_id
        .as_deref()
        .filter(|id| canonical_id(id).is_some()));
    (author == Some(user), author.is_none())
}

fn preview(view: &MessageView, candidate: &RecentMessageCandidate, matched_by: &str) -> Value {
    json!({
        "id":candidate.row.id,
        "channel_id":candidate.row.channel_id,
        "guild_id":candidate.row.guild_id,
        "author":{"id":view.author.id,"name":view.author.name.chars().take(80).collect::<String>()},
        "timestamp":candidate.row.timestamp.chars().take(64).collect::<String>(),
        "preview":view.content.chars().take(256).collect::<String>(),
        "preview_truncated":view.content.chars().nth(256).is_some(),
        "matched_by":matched_by,
        "read_status":"unknown",
    })
}

/// One page of cached direct mentions and replies. `mentions_inbox`, the
/// inbox poll's coverage when there is one, is part of the answer and of its
/// byte limit.
pub(crate) fn page(
    source: &impl RecentMessageReader,
    user: &str,
    request: Request,
    mentions_inbox: Option<Value>,
) -> Result<Value, Error> {
    request.validate()?;
    let started = Instant::now();
    let RecentCandidates {
        candidates,
        visited_floor,
        newest_visited,
    } = source.recent_candidates(&RecentMessageQuery {
        account_user_id: user.to_owned(),
        since_message_id: request.since_message_id.clone(),
        before_message_id: request.before_message_id.clone(),
        guild_id: request.guild_id.clone(),
        channel_id: request.channel_id.clone(),
        limit: (SCAN_LIMIT + 1) as u32,
        max_visited: VISIT_LIMIT,
    })?;
    let mut output = InboxPage {
        request: &request,
        mentions: Vec::new(),
        evidence: ScanEvidence::default(),
        last_consumed: None,
        newest_candidate: newest_visited
            .or_else(|| candidates.first().map(|candidate| candidate.row.id.clone())),
        visited_floor,
        mentions_inbox,
    };
    for candidate in candidates.iter().take(SCAN_LIMIT) {
        if started.elapsed() >= Duration::from_secs(2) {
            return Err(Error::DeadlineExceeded);
        }
        if output.mentions.len() == request.limit as usize {
            break;
        }
        let row = &candidate.row;
        if canonical_id(&row.id).is_none()
            || canonical_id(&row.channel_id).is_none()
            || row
                .guild_id
                .as_deref()
                .is_some_and(|id| canonical_id(id).is_none())
        {
            return Err(Error::InvalidCacheData);
        }
        let prior_evidence = output.evidence.clone();
        let prior_cursor = output.last_consumed.clone();
        output.evidence.consume(candidate);
        output.last_consumed = Some(row.id.clone());
        if request
            .guild_id
            .as_ref()
            .is_some_and(|guild| row.guild_id.as_ref() != Some(guild))
        {
            output.evidence.out_of_scope += 1;
            continue;
        }
        let Some(view) = row.known_view().filter(|view| {
            view.id == row.id
                && view.channel_id == row.channel_id
                && canonical_id(&view.author.id).is_some()
        }) else {
            output.evidence.metadata_unknown += 1;
            continue;
        };
        if view.author.id == user {
            continue;
        }
        let matched_by = if view.mentions.iter().any(|mention| mention.id == user) {
            Some("direct")
        } else {
            let (matches, unresolved) = reply_match(&view, candidate, user);
            output.evidence.classification_unresolved += usize::from(unresolved);
            matches.then_some("reply")
        };
        if let Some(matched_by) = matched_by {
            output.mentions.push(preview(&view, candidate, matched_by));
            if serde_json::to_vec(&output.response(true))?.len() > MAX_RESPONSE_BYTES {
                output.mentions.pop();
                output.evidence = prior_evidence;
                output.last_consumed = prior_cursor;
                if output.evidence.scanned == 0 {
                    return Err(Error::ResponseTooLarge);
                }
                break;
            }
        }
    }
    let all_consumed = output.evidence.scanned == candidates.len();
    let response = match output.visited_floor.as_ref().filter(|_| all_consumed) {
        Some(floor) => output.response_with_cursor(true, Some(floor), true),
        None => output.response(!all_consumed),
    };
    if serde_json::to_vec(&response)?.len() > MAX_RESPONSE_BYTES {
        return Err(Error::ResponseTooLarge);
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use discord_store::sqlite::recent::{
        RecentCandidates, RecentMessageCandidate, RecentMessageQuery, RecentMessageReader,
    };
    use discord_store::{MessageRow, StoreError};
    use serde_json::json;

    struct Cached(Vec<RecentMessageCandidate>);

    impl RecentMessageReader for Cached {
        fn recent_candidates(
            &self,
            query: &RecentMessageQuery,
        ) -> Result<RecentCandidates, StoreError> {
            let mut candidates: Vec<_> = self
                .0
                .iter()
                .filter(|candidate| {
                    let row = &candidate.row;
                    row.id.parse::<u64>().unwrap() > query.since_message_id.parse::<u64>().unwrap()
                        && query.before_message_id.as_ref().is_none_or(|before| {
                            row.id.parse::<u64>().unwrap() < before.parse::<u64>().unwrap()
                        })
                        && query
                            .channel_id
                            .as_ref()
                            .is_none_or(|channel| &row.channel_id == channel)
                        && (query.channel_id.is_some()
                            || query
                                .guild_id
                                .as_ref()
                                .is_none_or(|guild| row.guild_id.as_ref() == Some(guild)))
                })
                .map(|candidate| RecentMessageCandidate {
                    row: candidate.row.clone(),
                    reply_author_id: candidate.reply_author_id.clone(),
                })
                .collect();
            candidates.sort_by_key(|candidate| {
                std::cmp::Reverse(candidate.row.id.parse::<u64>().unwrap())
            });
            candidates.truncate(query.limit as usize);
            Ok(RecentCandidates {
                newest_visited: candidates.first().map(|candidate| candidate.row.id.clone()),
                candidates,
                visited_floor: None,
            })
        }
    }

    /// Returns its candidates once, then reports that the visit budget stopped at `floor`.
    struct VisitBudget {
        floor: &'static str,
    }

    impl RecentMessageReader for VisitBudget {
        fn recent_candidates(
            &self,
            query: &RecentMessageQuery,
        ) -> Result<RecentCandidates, StoreError> {
            assert_eq!(query.max_visited, VISIT_LIMIT);
            let candidates = match query.before_message_id.as_deref() {
                None => vec![candidate(900, false), candidate(800, true)],
                Some(before) => {
                    assert_eq!(before, self.floor);
                    vec![candidate(5, true)]
                }
            };
            let visited_floor = query
                .before_message_id
                .is_none()
                .then(|| self.floor.to_owned());
            Ok(RecentCandidates {
                newest_visited: candidates.first().map(|candidate| candidate.row.id.clone()),
                candidates,
                visited_floor,
            })
        }
    }

    fn request(limit: u32) -> Request {
        Request {
            since_message_id: "1".into(),
            before_message_id: None,
            guild_id: None,
            channel_id: None,
            limit,
        }
    }

    fn candidate(id: u64, direct: bool) -> RecentMessageCandidate {
        let value = json!({
            "id":id.to_string(), "channel_id":"20", "guild_id":"30",
            "author":{"id":"8","name":"sender"}, "timestamp":"2026-10-30T00:00:00Z",
            "content":"hello", "content_kind":"text", "metadata_state":"available",
            "mentions":if direct {json!([{"id":"7","name":"me"}])} else {json!([])}
        });
        RecentMessageCandidate {
            row: MessageRow {
                id: id.to_string(),
                channel_id: "20".into(),
                guild_id: Some("30".into()),
                author_id: Some("8".into()),
                author_name: None,
                timestamp: "2026-10-30T00:00:00Z".into(),
                edited_timestamp: None,
                content: "hello".into(),
                message_json: Some(value.to_string()),
                fetched_at: Some("2026-10-30T00:01:00Z".into()),
            },
            reply_author_id: None,
        }
    }

    fn edit_metadata(candidate: &mut RecentMessageCandidate, edit: impl FnOnce(&mut Value)) {
        let mut value: Value =
            serde_json::from_str(candidate.row.message_json.as_ref().unwrap()).unwrap();
        edit(&mut value);
        candidate.row.message_json = Some(value.to_string());
    }

    #[test]
    fn empty_pages_have_bounded_scan_and_can_continue_to_a_match() {
        let mut rows: Vec<_> = (3..=203).map(|id| candidate(id, false)).collect();
        rows.push(candidate(2, true));
        let source = Cached(rows);
        let first = page(&source, "7", request(20), None).unwrap();
        assert_eq!(first["mentions"], json!([]));
        assert_eq!(first["scanned"], 200);
        assert_eq!(first["has_more"], true);
        let mut next = request(20);
        next.before_message_id = Some(first["next_before_message_id"].as_str().unwrap().into());
        let last = page(&source, "7", next, None).unwrap();
        assert_eq!(last["mentions"][0]["id"], "2");
        assert_eq!(last["has_more"], false);
        assert_eq!(last["complete"], false);
    }

    #[test]
    fn count_limit_never_consumes_the_first_match_of_the_next_page() {
        let source = Cached((2..=5).map(|id| candidate(id, true)).collect());
        let first = page(&source, "7", request(2), None).unwrap();
        assert_eq!(
            first["mentions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|hit| hit["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["5", "4"]
        );
        let mut next = request(2);
        next.before_message_id = Some(first["next_before_message_id"].as_str().unwrap().into());
        let last = page(&source, "7", next, None).unwrap();
        assert_eq!(
            last["mentions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|hit| hit["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["3", "2"]
        );
        assert_eq!(last["has_more"], false);
    }

    #[test]
    fn the_inbox_coverage_counts_toward_the_byte_limit() {
        let mut rows: Vec<_> = (2..=51).map(|id| candidate(id, true)).collect();
        for row in &mut rows {
            edit_metadata(row, |value| value["content"] = json!("x".repeat(1024)));
        }
        let source = Cached(rows);
        let inbox = json!({"enabled": true, "note": "y".repeat(2048)});
        let result = page(&source, "7", request(50), Some(inbox.clone())).unwrap();
        assert_eq!(result["mentions_inbox"], inbox);
        assert!(serde_json::to_vec(&result).unwrap().len() <= MAX_RESPONSE_BYTES);
        assert_eq!(result["has_more"], true);
    }

    #[test]
    fn byte_limited_unicode_and_escaped_previews_have_lossless_paging() {
        let mut rows: Vec<_> = (2..=51).map(|id| candidate(id, true)).collect();
        for row in &mut rows {
            edit_metadata(row, |value| {
                value["content"] = json!("\u{0001}".repeat(1024))
            });
        }
        let source = Cached(rows);
        let mut req = request(50);
        let mut all = Vec::new();
        loop {
            let result = page(&source, "7", req.clone(), None).unwrap();
            assert!(serde_json::to_vec(&result).unwrap().len() <= MAX_RESPONSE_BYTES);
            for hit in result["mentions"].as_array().unwrap() {
                all.push(hit["id"].as_str().unwrap().to_owned());
                assert_eq!(hit["preview"].as_str().unwrap().chars().count(), 256);
                assert_eq!(hit["preview_truncated"], true);
            }
            if result["has_more"] == false {
                break;
            }
            req.before_message_id = Some(result["next_before_message_id"].as_str().unwrap().into());
        }
        assert_eq!(
            all,
            (2..=51).rev().map(|id| id.to_string()).collect::<Vec<_>>()
        );
        let mut unicode = candidate(2, true);
        edit_metadata(&mut unicode, |value| {
            value["content"] = json!("猫🦀".repeat(300))
        });
        let result = page(&Cached(vec![unicode]), "7", request(1), None).unwrap();
        assert_eq!(
            result["mentions"][0]["preview"]
                .as_str()
                .unwrap()
                .chars()
                .count(),
            256
        );
    }

    #[test]
    fn only_direct_and_proven_replies_match_without_broadcast_or_self_posts() {
        let direct = candidate(9, true);
        let mut reply = candidate(8, false);
        reply.reply_author_id = Some("7".into());
        edit_metadata(&mut reply, |value| {
            value["reply_to"] = json!({"message_id":"2","channel_id":"20","status":"unknown"})
        });
        let mut forwarded = candidate(7, false);
        forwarded.reply_author_id = Some("7".into());
        edit_metadata(&mut forwarded, |value| {
            value["reply_to"] = json!({"message_id":"2","reference_type":1,"status":"resolved"})
        });
        let mut deleted = candidate(6, false);
        deleted.reply_author_id = Some("7".into());
        edit_metadata(&mut deleted, |value| {
            value["reply_to"] = json!({"message_id":"2","status":"deleted"})
        });
        let mut unknown = candidate(5, false);
        edit_metadata(&mut unknown, |value| {
            value["reply_to"] = json!({"message_id":"2","status":"unknown"})
        });
        let mut broadcast = candidate(4, false);
        edit_metadata(&mut broadcast, |value| {
            value["mention_everyone"] = json!(true);
            value["mention_roles"] = json!(["123"]);
        });
        let mut own = candidate(3, true);
        own.row.author_id = Some("7".into());
        edit_metadata(&mut own, |value| value["author"]["id"] = json!("7"));
        let mut legacy = candidate(2, true);
        legacy.row.message_json = None;
        let result = page(
            &Cached(vec![
                direct, reply, forwarded, deleted, unknown, broadcast, own, legacy,
            ]),
            "7",
            request(20),
            None,
        )
        .unwrap();
        assert_eq!(
            result["mentions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|hit| hit["matched_by"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["direct", "reply"]
        );
        assert_eq!(result["classification_unresolved"], 1);
        assert_eq!(result["metadata_unknown"], 1);
        assert_eq!(result["read_state_evaluated"], false);
    }

    #[test]
    fn many_newer_excluded_rows_do_not_hide_an_older_mention_on_the_first_page() {
        let store = discord_store::Store::open_in_memory().unwrap();
        let message = |id: u64, guild: &str| {
            serde_json::from_value::<discord_api::types::Message>(json!({
                "id": id.to_string(), "channel_id": if guild == "30" {"20"} else {"21"},
                "guild_id": guild, "author": {"id": "8"}, "content": "hi",
                "timestamp": "2026-10-30T00:00:00Z", "mentions": [{"id": "7"}],
            }))
            .unwrap()
        };
        store.insert_message(&message(100, "30")).unwrap();
        for id in 1_000..1_300 {
            store.insert_message(&message(id, "31")).unwrap();
        }
        store
            .persist_account_exclusions("7", &["31".into()], &[], "2026-01-01")
            .unwrap();
        let result = page(&store, "7", request(20), None).unwrap();
        assert_eq!(result["mentions"].as_array().unwrap().len(), 1);
        assert_eq!(result["mentions"][0]["id"], "100");
        assert_eq!(result["has_more"], false);
        assert_eq!(result["scanned"], 1);
        assert_eq!(result["visit_budget_exhausted"], false);
        assert_eq!(result["newest_candidate_message_id"], "1299");
        assert!(result.get("excluded").is_none());
    }

    #[test]
    fn an_exhausted_visit_budget_continues_below_the_visited_floor() {
        let source = VisitBudget { floor: "700" };
        let first = page(&source, "7", request(20), None).unwrap();
        assert_eq!(first["mentions"][0]["id"], "800");
        assert_eq!(first["has_more"], true);
        assert_eq!(first["visit_budget_exhausted"], true);
        assert_eq!(first["next_before_message_id"], "700");
        let mut next = request(20);
        next.before_message_id = Some("700".into());
        let last = page(&source, "7", next, None).unwrap();
        assert_eq!(last["mentions"][0]["id"], "5");
        assert_eq!(last["has_more"], false);
    }

    #[test]
    fn invalid_requests_fail_before_any_store_query() {
        struct Never;
        impl RecentMessageReader for Never {
            fn recent_candidates(
                &self,
                _: &RecentMessageQuery,
            ) -> Result<RecentCandidates, StoreError> {
                panic!("invalid request queried store")
            }
        }
        for invalid in ["0", "01", "-1", "18446744073709551616", "x"] {
            let mut req = request(20);
            req.since_message_id = invalid.into();
            assert!(matches!(
                page(&Never, "7", req, None),
                Err(Error::InvalidParams(_))
            ));
        }
        for limit in [0, 51] {
            assert!(page(&Never, "7", request(limit), None).is_err());
        }
        let mut req = request(20);
        req.before_message_id = Some("1".into());
        assert!(page(&Never, "7", req, None).is_err());
    }

    #[test]
    fn guild_and_channel_form_an_intersection_and_unproven_reference_does_not_match() {
        let mut foreign = candidate(4, true);
        foreign.row.guild_id = Some("31".into());
        let mut bad_reference = candidate(3, false);
        bad_reference.reply_author_id = Some("7".into());
        edit_metadata(&mut bad_reference, |value| {
            value["reply_to"] = json!({"message_id":"2","channel_id":"21","status":"unknown"})
        });
        let source = Cached(vec![foreign, bad_reference, candidate(2, true)]);
        let mut req = request(20);
        req.guild_id = Some("30".into());
        req.channel_id = Some("20".into());
        let result = page(&source, "7", req, None).unwrap();
        assert_eq!(result["mentions"].as_array().unwrap().len(), 1);
        assert_eq!(result["mentions"][0]["id"], "2");
    }
}
