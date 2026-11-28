# Inbox query contract

## Bounded connector polling

`list_recent_mentions` is a separate cache-only path for low-latency connectors.
It never refreshes Discord, enumerates channels, loads all read-state rows, or
resolves role membership. Initialize the authenticated identity with `get_me`
after daemon startup; otherwise this tool returns `IDENTITY_NOT_INITIALIZED`.

The required `since_message_id` is an exclusive positive canonical `u64`
snowflake. Optional `guild_id` and `channel_id` intersect. `limit` defaults to
20 and accepts 1..50. Queries seek global/guild/channel indexes, inspect at
most 200 cached candidates, and return direct mentions and locally provable
replies. Own posts, role/everyone-only posts, and DMs without a direct mention
or proven reply are excluded. This is a selected notification stream, not the
full Discord mention badge. Read status remains `unknown`; an old unread badge
does not trigger history retrieval.

The response has at most 12 KiB of compact UTF-8 JSON, including counters and
cursor fields. Previews have at most 256 Unicode characters and report
`preview_truncated`; full bodies remain available through `get_message`.
Oversized (>64 KiB) or missing cached metadata is counted in `metadata_unknown`,
and unproven replies in `classification_unresolved`. No nested message history
or per-channel coverage arrays are returned. The escaped successful MCP response
fits within 32 KiB for ordinary JSON-RPC request IDs. The daemon stops waiting
after two seconds, and the MCP tool after three seconds; scheduling, transport,
and connector overhead are additional. Cache-lock contention returns retryable
`CACHE_BUSY`. These are waiting budgets, not a guarantee that a live Discord
notification will be available within that time.

Rows whose guild, channel, or (for a cached thread) parent channel is in the
account's persisted exclusions are consumed as scanned candidates, counted in
`excluded`, and never returned. They still use the 200-candidate scan budget,
so a page dominated by excluded rows can be empty with `has_more=true`.

`has_more` means candidates remain, not necessarily matches. Continue with
`before_message_id = next_before_message_id`, preserving `since_message_id`
and both scope filters, even after an empty page. A matched candidate rejected
by the count/byte budget is not consumed. All bounds are exclusive. Pages read
a changing cache, not the immutable snapshots used by `list_mentions`.

For polling, retain the first page's `newest_candidate_message_id` as a proposed
next lower bound, finish the current round before advancing it, then omit
`before_message_id` for the next round. A first poll can start at a chosen
cutoff snowflake (for example an already observed recent message ID) to ignore
the old backlog. This checkpoint is independent of Discord's read position.
Late-fetched older messages, edits, and deletions are not guaranteed by ID-only
polling; use a deliberate overlap and deduplicate by message ID if needed.

All results retain `complete=false` and `coverage_reason=cache_only_not_live`.
`cache_fetched_at_min/max` describe consumed rows, not live channel freshness.
Sync a selected scope separately before polling when current Discord data is
needed. A full-account refresh must not be coupled to this short request path.

`list_mentions` and `list_replies` assess cached observations for the current
account. An empty result is meaningful only together with classification counts
and evidence for the requested window. Neither result count nor retained
message count proves that all relevant Discord history was retrieved.

## Scope and time

`channel_id` selects one channel. If `guild_id` is supplied too, both must
match; the guild argument does not override observed associations. A known
different guild or known direct-message channel produces nonretryable
`scope_mismatch`. Rows with no verifiable guild association are counted in
`checked.messages_scope_unverified`, excluded from matches, and prevent
complete coverage. Cached rows associated with another guild are counted in
`messages_out_of_scope` and excluded. A cached association provides context,
not evidence of current membership or permissions.

Without `channel_id`, the scan walks retained messages newest-first across the
whole cache (or the guild's rows when `guild_id` is set, by the row's recorded
guild). It does not discover every channel currently visible in Discord, so
complete guild-wide or account-wide coverage is not claimed. Rows recorded in
another guild are not visited by a guild-only scan, so `messages_out_of_scope`
is only populated for channel+guild scopes.

Persisted account exclusions (guild IDs and channel IDs; a cached thread whose
parent channel is excluded is excluded too) are applied in SQL. Excluded rows
inside the window are counted in `checked.messages_excluded`, never classified
or returned, and add the coverage reason `account_exclusions_applied`. A
requested `guild_id`/`channel_id` that is itself excluded (or whose cached
guild/parent is) short-circuits: no rows are read, `checked.scope_excluded=true`
and coverage carries `scope_excluded`.

`after` and `before` are RFC3339 instants, with timezone offsets and subseconds
preserved in comparisons. Both boundaries are inclusive. Equal bounds select
that instant; reversed bounds are invalid parameters. Omitted bounds remain
open. Invalid cached timestamps fail as cache data errors.

With `refresh=false` (the default) the scan performs no network request at all.
The account identity must already be cached in the daemon (call `get_me` after
startup); otherwise the tools return `IDENTITY_NOT_INITIALIZED`.

`refresh=true` requires `channel_id` or `guild_id` (an unscoped refresh is
`invalid_params`). It fetches up to 100 recent messages for the requested
channel, or for at most the 10 most recently active non-excluded listed
channels of the guild, before the cached scan. A failed channel refresh is
recorded in `checked.refresh_failures` (`channel_id`, `rpc_code`, structured
`error`) and adds the coverage reason `refresh_failed` instead of aborting the
scan; successful ones are listed in `checked.refreshed_channels`. Only the
refresh path may resolve the identity with a live GET. This is bounded
retrieval, not a requested-time backfill.

## Classification and paging

Mention classification uses confirmed matches in order: `direct`, `reply`,
`role`, `everyone`, then incoming `dm` or `group_dm`. Replies require the referenced author's identity; cached
target authors can supply that evidence. Unknown authors remain unresolved.
An explicitly deleted reference is not an unresolved author lookup, and
forwarded references are not classified as replies. `list_replies` considers
only replies. Self-authored messages are not categorically excluded.

Role membership is never fetched by the scan. It comes only from the persisted
member observation for the message's actual guild (falling back to retained
channel context), which `get_member` and account sync record. That observation
is historical: role hits carry `classification_evidence.role_membership_observed_at`
and `role_membership_source="member_observation_cache"`. An observed `roles=[]`
is a known empty membership. A missing observation leaves the message
unresolved with reason `role_membership_not_cached` (or `role_guild_unknown`
without any guild association); it does not imply that the account has no
roles. A confirmed direct or reply hit does not need a role lookup.
`checked.unresolved_reasons` counts unresolved messages by their final reason
(`role_membership_not_cached`, `role_guild_unknown`, `reply_target_not_cached`).

Both tools return matches in `mentions`, newest first. `limit` bounds returned
matches, not rows classified. The first call persists an immutable result
snapshot of every match found by the (budgeted) scan.
`next_cursor` is an opaque snapshot/offset cursor when more matches exist;
pass it unchanged with the same scope, window and list mode. Continuation rejects
`refresh=true` and another account. The cursor is not a Discord message ID.

`checked` separates:

| Field | Meaning within the requested time window |
| --- | --- |
| `messages_with_known_metadata` | Rows whose normalized metadata is available |
| `messages_classified` | Rows with a confirmed match or confirmed negative |
| `messages_requiring_refetch` | Legacy or invalid metadata requiring retrieval |
| `messages_unresolved` | Available metadata whose role/reply classification is uncertain |
| `messages_scope_unverified` | Rows whose requested guild association cannot be verified |
| `messages_out_of_scope` | Rows excluded because their observed guild differs |
| `refetch_channels` | Per-channel unknown metadata counts (first 100; `refetch_channels_total` has the full count) |
| `messages_prefiltered` | Rows proven non-matching in SQL; included in `messages_classified` |
| `messages_excluded` | Rows withheld by persisted account exclusions; not classified |
| `rows_examined` / `rows_visited` | Non-excluded rows read / index entries visited, any timestamp |

`channels_scanned` counts channels with available messages classified in the
window; `channels_skipped` counts coverage-evidence channels without such
messages. Neither is a temporal completeness certificate.
Rows are read in bounded batches, each in its own short cache read; coverage
ranges and member observations are read afterwards. Different batches can
observe different cache states during initial capture; later result pages
return the same persisted observations. The scan is not a single snapshot of
all classification dependencies.

## Bounded scan (revision 5)

The scan walks the v6 recent-message indexes (`messages_recent_idx`,
`messages_guild_recent_idx`, `messages_channel_recent_idx`) newest-first by
zero-padded message ID, 1000 index entries per batch, each batch under a short
store lock inside a blocking worker. Window filtering stays exact: every
visited row is checked against the RFC3339 bounds in Rust. Snowflake bounds
only skip rows: the main walk covers IDs whose snowflake time lies inside the
window, and two residual walks visit rows outside that ID range whose stored
timestamp may still be inside the window (SQLite `julianday` within one second,
or an unparseable timestamp; the older residual is located with a conservative
two-day date prefix on `messages_timestamp_idx`). A row whose timestamp lies in
the window is therefore never skipped because of an inconsistent ID. `after` is
not defaulted; an open window walks the whole cache under the budgets below.

A SQL prefilter labels rows before Rust parses JSON. A row reaches the
classifier only if its metadata contains the account ID as an `"id"` value,
`"mention_everyone":true`, a `mention_roles` or `reply_to` key, or belongs to a
cached DM/group DM channel (`list_replies`: only rows with `reply_to`), or if
its top-level `metadata_state` is not literally `available` (legacy rows
without the key are parsed). Missing metadata, or metadata over 256 KiB, counts
as `messages_requiring_refetch` without parsing. Every other row is
well-formed available metadata without any marker that could produce a direct,
reply, role, everyone or DM match, or an unresolved classification; it is
counted as classified without a hit (`messages_prefiltered`). The prefilter
relies on metadata being written by the daemon's compact serializer.

Budgets per scan: 50,000 examined rows, 2,000,000 visited index entries,
64 MiB of parsed metadata, 1,000 matches and 15 s of wall clock. When a budget
stops the scan with rows possibly remaining, the response keeps every match
found so far (newest first) and sets `checked.scan_truncated=true`,
`checked.truncated_reason` (`rows_budget`, `time_budget`, `hits_budget` or
`metadata_budget`) and `checked.oldest_examined_message_id`; coverage carries
`scan_budget_exhausted` and `complete=false`. Unexamined rows are never counted.
`checked.budgets` echoes the limits. Narrow the window or scope to finish.

Coverage evidence (`cached_history`, `channels_total_known`) is evaluated only
for channels that had in-window examined rows, plus the requested channel, or
for a guild scope the guild's listed non-excluded channels (at most 2000).
Read state, workflow and delivery evidence are loaded only for matches, with
read positions indexed by channel. Each scan logs one `inbox scan finished`
event with kind, row and hit counts, truncation reason and per-stage
milliseconds; no IDs or contents.

## Requested-window evidence

The `coverage` object contains `requested_window`, `requested_id_window`,
`checked_ranges`, `uncovered_ranges`, `cached_history`, `channels_checked`,
`channels_total_known`, `complete`, `history_complete`, `observation_scope`,
and `reasons`.

`requested_window` records normalized UTC bounds, inclusive boundary flags,
and `scope` (`time_window` or `cached_history` for two omitted bounds).
`requested_id_window` maps timestamps to snowflake IDs using the Discord epoch
and includes every possible ID in each boundary millisecond. Fractional
milliseconds deliberately require the whole boundary millisecond; this can
leave coverage incomplete even when the narrower actual interval was fetched.
Valid future timestamps beyond the 64-bit snowflake horizon are accepted. ID
bounds are clamped to the last representable millisecond; the original time
condition is preserved. `requested_id_window.clamped`, `after_clamped`, and
`before_clamped` disclose the mapping. `window_outside_snowflake_horizon`
prevents complete coverage, even if every representable ID is covered.
Pre-Discord-epoch lower bounds clamp to ID zero.

Confirmed ID intervals are normalized and intersected with the requested ID
interval to form `checked_ranges`; their complement forms `uncovered_ranges`.
Every interval has channel ID, inclusive endpoints, and
`representation: "message_id"`. ID evidence is not presented as an observed
timestamp range. `channels_checked` counts channels with any intersecting
confirmed interval, not channels whose entire request is proven.

`cached_history` separately reports each channel's unfiltered stored ID ranges,
envelope, gap flag, and classification uncertainty. A cached range outside the
window can therefore coexist with `channels_checked=0`, no checked ranges,
and a fully uncovered requested interval.

`complete=true` requires all of the following: both timestamp bounds supplied,
explicit channel scope, confirmed ID intervals covering every possible ID in
the conservative window, and no unknown metadata, unresolved classification,
or unverified guild association. Fully classified zero matches can satisfy
this condition; zero rows alone cannot. Guild-wide cached discovery does not
prove a complete channel inventory.

Reasons include `open_window_bound`, `unknown_channel_inventory`,
`no_confirmed_coverage`, `uncovered_requested_range`,
`metadata_requires_refetch`, `classification_unresolved`,
`guild_unverified`, the scan-level `scan_budget_exhausted`,
`account_exclusions_applied`, `scope_excluded` and `refresh_failed`, plus `window_outside_snowflake_horizon` for later-than-
representable timestamps. A complete retrieval interval can still have classification
uncertainty: empty `uncovered_ranges` alone does not imply `complete=true`.

`observation_scope` is `cached_observations`. Evidence describes stored
retrieval and classification, not current live edits, deletions, or permissions.
`history_complete` remains false. Migration never manufactures retrieval
intervals from retained message IDs or sets backfill complete without evidence.

## Related probes and failures

`list_changed_channels` performs a cached comparison, without HTTP. Refresh
`list_channels` when fresh activity observations are needed. `never_synced`
means no sync cursor; `newer_activity` means the observed activity ID exceeds
that cursor. New retrieval timestamps do not make historical activity new.
Neither reason detects edits or deletions by itself.

`messages_after` has a separate exclusive ID boundary and
`next_after_message_id`. Do not substitute the inbox cursor. Refetch jobs have
their own per-channel `next_refetch_before` boundaries, which the client must
retain to continue across process restarts. Other sync scopes retrieve recent
pages rather than the whole inbox time window.

Errors are machine-readable under `data.error`, mirrored as JSON in the RPC
`message` for compatibility. They identify `error_source`, stable `code`,
invoked-method `operation`, and `retryable`; external GET context may appear in
`request_operation`. Scope and argument errors are nonretryable. SQLite schema
mismatch is nonretryable `CACHE_SCHEMA_MISMATCH` with RPC code `-32004`.
Retrieval and coverage-write failures do not become successful empty results.

Local tests exercise scope intersection, inclusive time comparisons, unknown
metadata/classification, paging, and coverage arithmetic. Previously reported
live direct/reply/everyone positives remain valid observations. Acceptance of
this revision, including role positives, user-authenticated thread searches,
rate limits, edits/deletions, and restart behavior, needs separate live testing.

## Revision 4 immutable inbox pages

`next_cursor` is now an opaque persisted snapshot ID and offset, replacing the
old exclusive message-ID cursor. Keep scope, window and list mode unchanged;
refresh-on-resume fails. Entries, coverage, read evidence and explicit local
workflow are frozen at capture; edits/new messages do not change subsequent pages.
Snapshots survive restart and currently have no automatic pruning.
Incoming confirmed DM/group DM messages are classified as `dm`/`group_dm` when
there is no stronger direct/reply match. Unknown channel kind is not guessed.
Fresh independently observed Gateway ACK positions can supply read comparison;
notification delivery and deletion status are still unknown. Explicit local
workflow never follows from read state. See [account reading contract](account-reading-contract.md).
