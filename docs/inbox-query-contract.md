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
and connector overhead are additional. The page's cache read runs on the
blocking pool under that two-second limit: once it elapses (or the client
disconnects) the running SQL is interrupted and its read connection returned,
and the call fails with retryable `RECENT_MENTIONS_TIMEOUT`. When no read
connection is idle the call fails at once with retryable `CACHE_BUSY`. These are waiting budgets, not a guarantee that a live Discord
notification will be available within that time.

Rows whose guild, channel, or (for a cached thread) parent channel is in the
account's persisted exclusions are removed in SQL before the candidate limit,
so they neither use the 200-candidate scan budget nor appear as `scanned`.
They are not counted (the former `excluded` counter was dropped, because
counting skipped rows would need an extra walk). One page walks at most
`visit_limit` (250,000) index entries, excluded rows included, in short
4,096-entry statements; the remaining index is read only (no metadata). If that
budget stops the walk first, the page returns the candidates found so far with
`visit_budget_exhausted=true`, `has_more=true` and `next_before_message_id` set
to the oldest visited ID, so a backlog of millions of excluded rows costs a few
pages rather than one page per 200 rows. Each probe uses the full
`account_exclusions` key (separate guild and channel lookups); the index chunk
count and its row read share one read transaction.

`has_more` means candidates remain, not necessarily matches. Continue with
`before_message_id = next_before_message_id`, preserving `since_message_id`
and both scope filters, even after an empty page. A matched candidate rejected
by the count/byte budget is not consumed. All bounds are exclusive. Pages read
a changing cache, not the immutable snapshots used by `list_mentions`.

For polling, retain the first page's `newest_candidate_message_id` (the newest
row visited, excluded rows included, so an excluded backlog is not walked
again next round) as a proposed next lower bound, finish the current round before advancing it, then omit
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
parent channel is excluded is excluded too) are applied in SQL before each
batch limit (`AND NOT EXISTS` against `account_exclusions`). Excluded rows are
never classified or returned and do not count toward `rows_examined`,
`rows_visited` or the key-ordered batch size. `checked.messages_excluded`
counts excluded rows whose message ID lies in the window's snowflake range,
from index arithmetic (index entries of a chunk minus the non-excluded rows
read), plus excluded rows of the older residual timestamp walk, counted by a
separate statement over the key range each residual batch covered (at most
50,000 per batch call, so the count is then a lower bound). Excluded rows of
the newer residual walk (IDs above the window) are skipped uncounted. A non-zero count adds the
coverage reason `account_exclusions_applied`. A requested
`guild_id`/`channel_id` that is itself excluded (or whose cached guild/parent
is) short-circuits: no rows are read, `checked.scope_excluded=true` and
coverage carries `scope_excluded`.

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
channels of the guild, before the cached scan. All channel fetches share one
20 s budget (less when the request deadline below leaves less): a fetch still
running when it ends is cancelled, and channels not tried are skipped. Each failed or skipped channel is recorded in
`checked.refresh_failures` (`channel_id`, `reason` = `request_failed` or
`refresh_budget_exhausted`, `attempted`, `rpc_code`, structured `error`; when
the guild's channels cannot be listed because the cache is busy, one entry with
`guild_id`, `channel_id=null` and `reason="refresh_targets_unavailable"`) and
adds the coverage reason `refresh_failed` instead of aborting the scan;
successful ones are listed in `checked.refreshed_channels`. Only the
refresh path may resolve the identity with a live GET. This is bounded
retrieval, not a requested-time backfill.

### Request deadline

Each `list_mentions` / `list_replies` call has one absolute deadline 60 s after
the daemon starts it, well below the 80 s RPC deadline, shared by identity
resolution, refresh, the cached scan, coverage, enrichment and the snapshot
write. Identity resolution and refresh must leave 25 s for the cached part; an
identity GET still running then fails the call with `DAEMON_DEADLINE_EXCEEDED`
(`deadline_ms` is the 35 s identity limit).
The scope check, the refresh channel listing, snapshot continuation and the
cached scan run on the blocking pool with the request's cache limit: dropping
the request (client disconnect, RPC deadline) interrupts running SQL, abandons
connection and lock waits, and rolls back an uncommitted snapshot (a commit
hook rejects the commit itself once the request is cancelled), so a client
that disconnects before the snapshot commits never leaves one behind. A
disconnect after the commit, while the response is in flight, keeps it. Inside the cached part
each phase ends at its own instant, then later phases still run:

| Phase | Ends at | When it ends |
| --- | --- | --- |
| Walk | 15 s after it starts, at most 8 s before the deadline | `truncated_reason="time_budget"` |
| Coverage reads and evaluation | 3 s before the deadline | reason `coverage_time_budget`, `complete=false`; channels not assessed are left out (`channels_evaluated`) |
| Enrichment | 20 s after the walk starts, at most 3 s before the deadline | hits returned with `enriched=false` |
| Snapshot write | 1 s before the deadline | first page without a snapshot (below) |

A phase also ends when the cache stays busy (no read connection, or the writer
held by other work) until its end; this is reported exactly like running out
of time, so a busy cache yields a partial response, not an error. If even the
exclusion generation cannot be read in time, nothing is scanned:
`scan_truncated=true`, `truncated_reason="time_budget"`,
`account_exclusions_generation=null`.

When the snapshot cannot be written before its phase ends, the response is
still the first page of the observation: `snapshot_unavailable=true`,
`snapshot_id`, `snapshot_created_at` and `next_cursor` are `null` and
`has_more=false`. Matches beyond the first page are not returned
(`checked.mentions_withheld`); when there are any, coverage gets
`complete=false` with reason `snapshot_unavailable`. Retry later, or narrow
the scope, to page through all matches. Saved responses carry
`snapshot_unavailable=false` and `mentions_withheld=0`.

## Classification and paging

Mention classification uses confirmed matches in order: `direct`, `reply`,
`role`, `everyone`, then incoming `dm` or `group_dm`. Replies require the referenced author's identity; cached
target authors (the referenced row in the same channel) can supply that
evidence. An embedded target is used only when its ID matches the reference
(and its channel, when present, is the message's channel), and a reference
that names another channel proves nothing. Reply hits report it in `classification_evidence.reply_target_author_id`
and `reply_target_author_source` (`embedded_reference` or `cached_target_row`);
`message.reply_to.referenced` stays as observed and can be `null` for a hit
proven from the cached target row. Unknown authors remain unresolved.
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
Each snapshot records `checked.account_exclusions_generation`, the number of
the account's persisted exclusions read before the scan touched any row
(exclusions are append-only). The snapshot is only inserted in a write
transaction that first re-reads that count. If an exclusion was added while
the scan ran, nothing is saved and the scan is repeated once when walk time
remains; otherwise (or if it changes again) the response carries no matches at
all (any of them may be excluded now; `checked.mentions_withheld` counts them),
no snapshot (`snapshot_unavailable=true`), coverage reason
`exclusions_changed_during_scan` and `complete=false`. A response returned
without a snapshot because the write could not run in time is checked the same
way through a read connection first, with three outcomes. Same: the first page
is returned (`snapshot_unavailable=true`). Changed: as above, no matches and
reason `exclusions_changed_during_scan`. Unverified (the re-check could not
finish before the deadline, e.g. all readers were busy, or the scan-start
generation was never read): no matches (`checked.mentions_withheld` counts
them), no per-channel evidence (`coverage.cached_history`, `checked_ranges`,
`uncovered_ranges` and `checked.refetch_channels` are empty and
`coverage.evidence_withheld=true`), `complete=false` and coverage reason
`exclusion_generation_unverified`. Retrying later is safe. Continuation compares
the recorded generation with the current count, so after a new exclusion (for
example through `start_account_sync`) a cursor fails with `invalid_params`
("account exclusions changed since this inbox snapshot; start a new scan")
instead of replaying excluded matches. `get_read_state` snapshots are not
affected.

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
| `messages_excluded` | Excluded rows skipped inside the window's snowflake ID range; not classified |
| `rows_examined` / `rows_visited` | Non-excluded rows read / non-excluded index entries visited, any timestamp |
| `enrichment_truncated` / `mentions_unenriched` | The enrichment phase ended before every hit got read, workflow and delivery evidence |
| `response_truncated` / `mentions_dropped` | The oldest hits dropped so the snapshot fits its byte budget |
| `mentions_withheld` | Matches not returned because no snapshot could be saved for later pages |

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
zero-padded message ID, each batch in its own read transaction on a pooled read
connection inside a blocking worker. A batch reads one chunk of 1000 index entries (counted from the index
alone), then the non-excluded rows of that chunk, both in one read
transaction; chunks made only of excluded rows are skipped, up to 50,000
excluded entries or 64 chunk statements per batch call, before control returns
to the budget checks. The older residual walk also skips excluded rows before
its 1000-row limit (they do not count as visited) and counts them separately. Window filtering stays exact: every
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

Budgets per scan: 50,000 examined rows, 2,000,000 visited non-excluded index
entries, 64 MiB of parsed metadata, 1,000 matches and 15 s of wall clock for
the walk. Coverage is assessed next, then enrichment: hits whose read, workflow
and delivery evidence would be loaded after the enrichment phase ends (see the
request deadline) are still returned, marked `enriched=false` with
`read_status="unknown"`, `read_status_reason="enrichment_time_budget"`,
`notification_status` and `completion_status` `unknown` and null workflow
fields, and `checked.enrichment_truncated=true`. Enrichment reads use the read
connections, never the writer. The serialized snapshot, with room reserved for the paging
fields, is capped at 2 MiB: the oldest hits are dropped to fit, `checked.response_truncated=true`
and `mentions_dropped` report it, and coverage gets `complete=false` with
reason `response_size_budget`. When a budget
stops the scan with rows possibly remaining, the response keeps every match
found so far (newest first) and sets `checked.scan_truncated=true`,
`checked.truncated_reason` (`rows_budget`, `time_budget`, `hits_budget` or
`metadata_budget`) and `checked.oldest_examined_message_id`; coverage carries
`scan_budget_exhausted` and `complete=false`. Unexamined rows are never counted.
`checked.budgets` echoes the limits (`time_ms`, `total_time_ms`,
`response_bytes` included). Narrow the window or scope to finish.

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
`channels_evaluated`, `channels_total_known`, `complete`, `history_complete`, `observation_scope`,
and `reasons`. Listed evidence is bounded: at most 1,000 `checked_ranges` and
1,000 `uncovered_ranges` entries, at most 200 `cached_history` channels, and 10
stored ranges per channel (`ranges_total` has the count). The totals
`checked_ranges_total`, `uncovered_ranges_total` and `cached_history_total`
and `evidence_truncated` report the cut; completeness and reasons are still
evaluated over every channel assessed before the coverage phase ends
(`channels_evaluated` of `channels_total_known`; fewer adds
`coverage_time_budget`).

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
`account_exclusions_applied`, `scope_excluded`, `refresh_failed`,
`response_size_budget`, `coverage_time_budget`, `snapshot_unavailable`,
`exclusions_changed_during_scan` and `exclusion_generation_unverified`, plus `window_outside_snowflake_horizon` for later-than-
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
Snapshots survive restart and have no time-based pruning. Snapshot deletion is
not implemented: a new account exclusion leaves existing snapshots stored but
makes their cursors fail (generation rejection, see above).
Incoming confirmed DM/group DM messages are classified as `dm`/`group_dm` when
there is no stronger direct/reply match. Unknown channel kind is not guessed.
Fresh independently observed Gateway ACK positions can supply read comparison;
notification delivery and deletion status are still unknown. Explicit local
workflow never follows from read state. See [account reading contract](account-reading-contract.md).
