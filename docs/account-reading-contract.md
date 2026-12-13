# Account-wide reading contract (tool contract revision 13)

## Outcomes and acquisition basis

Discord-origin **channel/thread mention counts and read positions can be obtained**
with the current user credential through Gateway READY. The browser uses
`read_state.entries`, `mention_count`, `last_message_id`, and an account `version`.
A read-state entry's `last_message_id` is an ACK position, not the channel's newest
message ID. The exact source build, static evidence and live probe limits are in
[browser API evidence](browser-api-evidence.md). This is an internal user-client
protocol, not a documented bot read-state API.

**The guild UI badge cannot currently be returned directly.** The browser
aggregates eligible channels and joined active threads, applying permissions,
settings and resource/NSFW conditions. The live probe observed raw channel counts
summing to 8 at 2026-10-09T18:49:22Z; the user's reported 7 was not a simultaneous
screen observation. Neither number is used to select message IDs or force search
results. `discord_guild_badge_count` remains null with
`browser_aggregation_not_reproduced`.

**Known targets receive initial pages and resumable history without activity-based
starvation, except unfollowed threads: account rounds read those when they
show unseen activity (such as a mention), when a caller names them, or in a
priority turn no other target takes (see "Account inventory interruption and
round ordering"). Exhaustive account
completion is not proven.** Discovery refreshes
all returned guilds, DMs/group DMs and their channels. Guild enumeration pages until
a confirmed short terminal page and records exhaustion or a remaining cursor;
parent thread search lists archived threads only (the web client's form), advances
one page per parent per refresh and saves continuation offsets; a saved offset from
the earlier order restarts that parent at offset 0. Active threads come from two
sources that send no extra request: a saved parent-channel page whose starter
message carries the thread adds it beside its parent in every ledger holding the
parent, and Gateway observation adds returned channels and threads. With Gateway
observation off only starter messages remain: forum and media posts and threads
whose starter message lies outside the fetched pages stay invisible until archived,
and `get_account_coverage` and `list_threads` add the reason
`active_threads_unobserved`. Closed DMs, unlisted/private threads, active threads
missing from both sources, index limits, permission changes and current
edits/deletions remain explicit gaps. `coverage.complete` stays false for account
scope.

[Discord Get Channel Messages](https://docs.discord.com/developers/resources/message#get-channel-messages)
can return an empty array when READ_MESSAGE_HISTORY is missing. A first empty page
is therefore not confirmed zero; short/empty history pages preserve
`history_access_unknown` rather than asserting full history. Account target counts
cover retained discovered targets, not an estimate of unknown undiscovered targets.

## Existing, added, and unsupported behavior

| Capability | Status |
|---|---|
| Current identity, exact direct mention IDs, role/reply/everyone matching | Reused |
| SQLite, reply resolution, message pages, threads, refetch and cached interval coverage | Reused |
| Source-backed channel count/read position/version | Added, on-demand fresh READY; user credential only |
| Guild UI badge | Unavailable as a direct field; browser aggregation not reproduced |
| Fair account target ledger, initial page/backfill/incremental lanes, deadlines | Added |
| Atomic page checkpoint, durable progress/restart, explicit cancellation/failures | Added |
| Immutable account/query-scoped inbox paging, incoming DM/group DM | Added |
| Explicit independent local notified/snooze/action/completion records | Added; does not deliver notifications |
| Continuous Gateway events/resume, automatic edit/delete reconciliation | Not implemented; existing explicit refetch and observed tombstones remain available |
| Exhaustive private/archived thread and closed-DM enumeration | Not proven with these sources |
| Role/reply/notification facts with missing evidence | Unknown; not guessed |

## Input schema

Every Discord ID is a positive numeric string. Timestamps are RFC3339.
MCP publishes machine-readable input schemas for these tools.

| Tool | Input fields |
|---|---|
| `get_capabilities` | none |
| `get_read_state` | `guild_id?: string`, `channel_id?: string`, `refresh?: boolean = true`, `limit?: integer (1..100) = 50`, `cursor?: string`, `pagination_mode?: "snapshot" | "live" = "snapshot"` |
| `get_account_coverage`, `get_sync_status` | `guild_id?: string`, `channel_id?: string`, `include_details?: boolean = false`, `limit?: integer (1..100) = 50`, `cursor?: string` |
| `start_account_sync` | Strict allowlists/exclusions, independent discovery/body/message/time budgets, cached `dry_run`, and fair-round limits; see integrated safety contract below |
| `get_sync_progress` | `job_id: string` |
| `start_sync` | `scope?: "changed_channels" | "all" | "mentions" | "replies" | "refetch" = "changed_channels"`, `guild_id?: string`, `channel_ids?: string[] (1..2000)`, `max_channels?: integer (1..2000) = 200`, `max_messages?: integer (1..1000) = 100`, `refetch_before?: object` (refetch only); see scoped sync jobs below |
| `cancel_sync` | `job_id: string` (durable local account jobs and in-memory scoped `sync-*` jobs) |
| `record_inbox_state` | `channel_id: string`, `message_id: string`, `notified_at?: timestamp`, `snoozed_until?: timestamp`, `action_required?: boolean`, `action_evidence?: string`, `completed_at?: timestamp`, `completion_evidence?: string` |
| `list_mentions`, `list_replies` | Existing scope/window/limit/refresh fields; `next_cursor` is now an opaque snapshot cursor |

Guild and channel filters intersect. A mismatch or unverified guild association is
an argument error. Snapshot continuation rejects another account, scope, time
window, list mode or refresh attempt. Cursors are never snowflake IDs and must not
be substituted into `messages_after` or `messages_before`.

`record_inbox_state` replaces the entire prior explicit local state; omitted values
become unknown/unconfirmed. Required-action=true needs evidence. Completion needs
both timestamp and evidence. The authenticated account ID is supplied by the daemon,
not by the caller. Repetition upserts the same account/channel/message row. Reading
Discord, receiving a direct mention, or posting another message does not mark an
item notified, required, or complete.

## Output schema

The following structural schemas describe returned fields. Optional facts use
null, never a fabricated zero. Objects may include additional compatible fields.

```typescript
type ReadState = {
  channel_id: string;
  last_read_message_id: string | null;
  last_read_message_id_reason: string | null;
  discord_mention_count: number | null;
  computed_unread_candidate_count: number | null; // currently null
  source: "discord_gateway_ready";
  fetched_at: string | null;
  version: string | null;
  availability: "available" | "partial" | "unobserved" | "stale";
  reason: string | null;
};
type ReadStateResult = {
  account_user_id: string;
  as_of: string; fetched_at: string | null; version: string | null;
  scope: {kind: "channels", channel_ids: string[], guild_id: string | null};
  partial: boolean; complete: boolean; // read-state scope only, not history
  freshness: "fresh" | "stale";
  read_state: ReadState[];
  inventory_errors: string[]; // bounded diagnostic sample
  inventory_errors_total: number; inventory_errors_omitted: number;
  target_basis: string; channels_total_known: number;
  next_cursor: string | null; has_more: boolean; limit: number;
  discord_guild_badge_count: null;
  guild_badge_reason: "browser_aggregation_not_reproduced";
  coverage: AccountCoverage;
  // Only when refresh=true was asked and no Gateway session was opened for it:
  // the switch is off, or a hold on record keeps the on_demand one-shot off.
  refresh_skipped?: {reason: "gateway_observation_disabled"
    | "credential_rejected_on_record" | "required_action_on_record"
    | "gateway_holds_unreadable"};
};
type AccountCoverage = {
  scope: "account"; account_user_id: string; as_of: string;
  inventory_updated_at: string | null;
  inventory_stale: boolean; // older than DISCORD_INVENTORY_REFRESH_INTERVAL
  inventory: object | null;
  targets_total: number; enumerated: number; synced: number;
  unfetched: number; failed: number;
  inventory_initialized: boolean;
  details_included: boolean; targets: object[]; // bounded page, empty in summary mode
  next_cursor: string | null; has_more: boolean | null;
  // Each target bounds retained ranges/diagnostics and discloses truncation.
  complete: false; reasons: string[];
};
type InboxResult = {
  snapshot_id: string; snapshot_created_at: string;
  next_cursor: string | null; has_more: boolean;
  mentions: Array<{
    message: object; // existing normalized author/content/mentions/reply/edit data
    matched_by: "dm" | "group_dm" | "direct" | "reply" | "role" | "everyone";
    matched_role_ids: string[];
    message_url: string | null;
    read_status: "read" | "unread" | "unknown";
    read_evidence: object; // observed ACK comparison, source/time/version
    reply_notification_status: "unknown";
    reply_mentions_authenticated_user: boolean | null;
    deletion_status: "unknown";
    notification_status: "notified" | "not_recorded";
    action_required: boolean | null; action_evidence: string | null;
    completion_status: "confirmed_complete" | "not_confirmed";
    workflow: object | null;
    classification_evidence: object;
  }>;
  checked: object; coverage: object;
};
```

Read status compares a retained message ID to a fresh observed ACK position;
it is not a reconstruction of notification delivery, suppression, or the UI badge.
Missing ACK positions (including numeric 0 wire sentinel), missing entries,
partial initialization and observations older than five minutes do not manufacture
current facts. A failed fresh observation is an error, not an automatic stale
zero fallback. Each `get_read_state(refresh=true)` creates a new READY observation,
so another device's prior ACK is reflected on the next successful observation.
The operator can turn Gateway observation off; refresh requests then answer from
the retained observation and say so (see "Gateway observation switch").
Continuous MESSAGE_ACK events are verified as a browser acquisition path but are
not ingested by the current bounded transport.

Inbox entries, classification, workflow, read evidence and coverage are materialized
once and persisted. Later pages return that exact observation even after edits,
new messages or local confirmations. Capture reads channels sequentially and does
not claim an atomic Discord-wide time boundary. Existing inbox coverage's confirmed
intervals, inclusive requested window, unresolved classifications and reasons remain
in force. An empty incomplete cached inbox cannot prove no contact occurred.
`here` and `everyone` share Discord's `mention_everyone` flag; they cannot always be
reliably distinguished without additional raw evidence. Primary matching preserves
the existing precedence (direct/reply/role/everyone; incoming DM classification
when no stronger match applies), so one item is returned per message.

Account progress includes job/account/scope/generation/as_of, selected/attempted/
synced counts, failures, status, cancel reason, resume cursor and remaining coverage.
Statuses are pending/running/finished/partial/cancelled/interrupted/failed. Finished
means a bounded round ended, not that history or the account is complete. A second
concurrent account job is rejected. Targets use a persisted monotonically increasing
attempt sequence, so same-second jobs cannot starve quiet channels. Historical and
incremental lanes alternate while backfill is pending; quiet terminal-unknown
channels have a five-minute check deadline. Cancellation is checked at page
boundaries including after an in-flight request, and does not trigger a fallback
route. Confirmed access denials (404, bot-only operations, or 403 with Discord
code 50001, 50013 or 20002) block automatic target selection. A 403 without a
resource code and a rejected credential (401) never block a target. Other failures preserve the lane and set a retry deadline of at
least five minutes or the supplied retry-after interval, whichever is longer.
Retries never advance a cursor without a successful transaction. Nonempty pages
record confirmed intervals through their request cursor boundary, bridging page
boundaries without assuming consecutive snowflake IDs. Short or empty history
pages do not fabricate coverage to the beginning of the channel. Historical pages
do not skip pending incremental ranges by advancing a previously initialized
incremental cursor. A target with no cursor in its lane reads the channel's newest
page, never an oldest-first `after=0` page; a newest page restarts backfill directly
below its oldest message, as a first page does. Pages hold at most 50 messages
([REST request shapes](rest-request-shapes.md)).
Revision 10 records these REST request shapes in `get_capabilities`:
`search_server_side.page_size` is 25, and `list_threads` lists archived threads
only (filters `archived` and `all`). Live message reads report the page size used
as `effective_limit`. `search_server_side` takes free text only: a query with a
search operator (`from:`, `mentions:`, `has:`, `before:`, `after:`, `during:`,
`in:`, `pinned:`) is refused with `invalid_params` before any request, and a
search Discord answers while indexing (HTTP 202, code 110000) is the retryable
error `index_not_ready` with `retry_after_ms`, never zero results.

## Bounded status inspection

`get_sync_status` and `get_account_coverage` return SQL aggregate counts by default;
empty detail arrays mean details were not requested, not an empty account.
`channel_id` or `include_details=true` enables detail pages, default 50, maximum 100.
Cursors are bound to account, operation, guild/channel scope and read-state target source; mismatched cursors
are argument errors. Status pages use live lexical-ID keyset ordering, not frozen
inbox snapshots. Inserts before the current cursor need a new inspection; each
page has its own observation time and never establishes account completeness.
Summary counts, inventory metadata and detail ranges are sequential cache reads;
`as_of_basis: "inspection_started_at"` is an approximate inspection time, not a
claim that all fields came from one database or Discord snapshot.

`get_read_state` defaults to immutable `pagination_mode="snapshot"`. The first
request retains the complete scoped set of rendered rows locally, then returns at
most 100 rows. Its cursor binds account, scope, fixed lexical-ID ordering and
snapshot identity; saved values, membership, coverage and observation clock do not
change when a subsequent refresh occurs. Cursors expire after 24 hours. Continuation
defaults to `refresh=false` at the MCP layer; explicit refresh is rejected.
`pagination_mode="live"` preserves the earlier source-bound keyset behavior and is
explicitly labeled. Live status pages have approximate sequential cache timestamps.
Saved stale observations have null current values, a stale reason and separate
`last_observed` evidence. Missing observations remain distinct from stale history.
`observation_values_complete` concerns only values in the retained scoped rows;
legacy `complete`, scope/history/continuous completeness remain false. Observed
partial sums are never presented as guild UI badges. If ledger membership is
unavailable, cached channel IDs provide an explicit fallback; that fallback does
not initialize or certify the account ledger.

Account job progress embeds summary coverage and a bounded failure sample with
omitted/total counters. Detail range samples disclose `ranges_truncated`.
Status/coverage inspections run outside async worker threads; unexpected task
failure becomes a structured tool error rather than fabricated empty data.

## Read-only and verification limits

REST remains a typed GET operation allowlist. The separate Gateway transport has
only Identify and Heartbeat application operations. There is no arbitrary payload,
presence update, ACK, bulk ACK, notification-setting update, send or reaction API.
The [client profile](client-profile.md) decides the User-Agent, headers and
IDENTIFY properties. Only the `browser` profile puts a presence in IDENTIFY: a
fixed `status:"unknown"`, `afk:true`, chosen so that the user's saved status
stays in effect (inferred, not verified).
Normal Discord browser initialization is not used: its stores contain automatic
ACK and read-state deletion paths. Protocol handshake/close frames are connection
lifecycle, not message acknowledgements.

Unit/integration tests use synthetic accounts and cover unknown-versus-zero,
partial/stale read positions, snapshots across mutation/restart, synthetic direct-mention
classification, DM/role/reply/everyone, fair lanes, atomic rollback, errors and
cancellation. Live probes are separately reported in browser evidence; fixtures do
not claim to have reproduced live role changes, cross-device updates, reconnect
loss, edit/delete monitoring, or a complete account backfill.

## Verification result for this revision

Repository fixtures use synthetic IDs and generic names. Live acceptance results
are documented without server, organization or participant names, message URLs,
or real Discord IDs; synthetic fixtures do not claim to reproduce live messages.

The full workspace suite passed 206 tests (29 API, 106 daemon library,
4 daemon binary, 13 MCP, 54 store). `cargo fmt --check` and
`cargo clippy --workspace -- -D warnings` passed. Local socket mocks require an
environment that permits TCP/Unix socket binding; the filesystem sandbox alone
cannot run them. TDD captured failures before snapshot, workflow, fair sequencing,
atomic rollback and repeated-heartbeat implementations. Review corrections have
regression coverage for empty-history incremental cursors, paged guild inventory,
cancelled discovery/zero-target rounds, retry deadlines, preserved inventory
generations, active-daemon socket protection, v2 schema drift detection,
cursor-boundary coverage, independent incremental cursors, server-requested
heartbeat deadlines and explicit malformed/unavailable inventory evidence.
Design and implementation were reviewed with the `smart-friend-cc` skill;
confirmed review defects were fixed with regression tests.

The concrete Rust Gateway observer also succeeded against the configured account,
returning a nonpartial READY observation with Discord count fields. It printed
availability totals only; no account IDs, credentials or message bodies. This is
separate from unit tests. Selected-message direct-match/read-state-invariance and anonymized
guild raw-count observations are documented in [browser evidence](browser-api-evidence.md).
No exhaustive live first backfill or continuous event-loss reconciliation test was
performed, and a same-time guild UI badge comparison remains unverified.

## Runtime failure investigation

A controlled fresh HTTP MCP session on the reported deployment successfully called
`get_read_state(refresh=false)` for a selected guild and `get_account_coverage`,
then repeated coverage retrieval in the same session. Responses were approximately
9.8 MB because nested coverage included the entire account ledger. A whole-cache
sync-status response was approximately 14.7 MB. No container restart, OOM or panic
was observed in the checked interval. This proves large response expansion and
healthy direct HTTP calls at that time; it does not establish the cause of an
earlier tunnel/client `Transport closed`. Cached read state is not a live unread
zero. The bounded revision has local regression coverage; deployment and tunnel
verification must be reported separately. No private names, IDs, message bodies
or log text are included in these results.

## Integrated safety and local notification contracts

Schema 4 separates `metadata_fetched_at`, `body_fetch_attempted_at` and
`body_last_success_at`. Migration never copies mixed legacy metadata timestamps
into body success. Successful empty pages have body success with null message
cursors; page success cannot prove history permission or complete history.
Message bodies, coverage and success cursors are saved in one transaction, including
legacy body pages. Counts share the body-success predicate; cache message count,
metadata count and history-complete count are separate.

Sync input deserialization rejects unknown fields at both MCP and RPC boundaries.
The canonical argument-error code remains `INVALID_PARAMS` and RPC `-32602` for compatibility; `argument_code="INVALID_ARGUMENT"` provides the explicit argument classification. Storage and unknown failures never receive that argument classification.
`start_account_sync` supports positive-ID `guild_ids`/`channel_ids` allowlists,
`exclude_guild_ids`/`exclude_channel_ids`, `include_dms`, `include_threads`,
`dry_run`, `max_discovery_http_requests`, `max_body_http_requests`, `max_messages`,
`max_duration_seconds` and `concurrency=1`. Empty explicit allowlists, conflicting
allow/exclude IDs, unknown fields and higher concurrency are rejected before job
creation or identity lookup. Unimplemented generic `exclude` remains rejected.

`dry_run=true` reads local cache only, creates no job and updates no state. If the
authenticated identity is not cached, selected counts stay null with that reason.
Unknown permissions and discovery costs remain unknown. Explicit exclusions persist
across jobs and restarts; discovery, account rounds, legacy jobs and direct body
routes respect retained restrictions. There is no implicit clearing or alternate
route. Restoring a retained restriction requires a separately authorized resolution
workflow, which this revision does not implement. Already in-flight HTTP attempts
cannot be retroactively unsent; checks apply at operation/page boundaries.

Budgets reserve the client's maximum retry attempts for each logical HTTP request;
a thread-search page is one request. The defaults are `max_targets=10` and
`max_discovery_http_requests=100` (about 33 inventory requests per round).
Explicit values override them up to the daemon's ceilings, 25 targets and 100
discovery attempts; a larger value is lowered without an error and reported in
`budgets.clamped` (see "Traffic policy switches"). Unused reservations are
conservative; returned attempt bounds are not observed request counts. Uncached
identity lookup consumes discovery reservation before job creation. Body and
discovery caps are independent, and the overall finite deadline includes rate-limit
waiting. No background broad sync is enabled; authorized clients repeat fair rounds.

`get_account_gaps` returns bounded, account/scope-bound chronological evidence,
including resolved historical failures. `record_account_gap` accepts only explicit
caller-reported withheld outcomes. Its `orchestration_approval` layer and provenance
never imply a Discord HTTP denial; HTTP/code remain null and cancellation actor is
unknown. These local records cannot interrogate or modify ChatGPT consent.

All error text and `structuredContent` are generated from one payload. Cache,
validation, Discord API, transport and unknown errors retain their classifications.
`get_member` validates role IDs; missing or malformed roles produce unknown rather
than an empty membership. Retained membership is exposed as historical evidence,
not a current role match. Cache diagnostics identify observation read, role-name
read and observation write stages, without sending database details or credentials
to clients. Runtime cause remains unknown until limited production diagnosis.

`get_inbox_state` loads the latest local workflow and revision.
`patch_inbox_state` requires `expected_version`: omitted fields remain, null clears,
and supplied values update. Stale revisions return `CONFLICT` without writes. The
older `record_inbox_state` remains full replacement and increments the revision.
Inboxes retain their original frozen workflow, with its version, so notification
workers must reread current state or claim against that revision.

`notification_outbox` has explicit `list`, `enqueue`, `claim`, `begin_delivery`,
`finish` and `import` operations. It does not send anything. Keys bind account,
channel, message, caller-defined material version and notification kind. Material
version policy belongs to the caller; explicit material-change re-notification is
required to bypass a prior notification confirmation. Claims mint opaque tokens;
lease reclaim before sending is safe, whereas expired sending becomes
`ambiguous_delivery` and is not automatically resent. `begin_delivery` rechecks
latest workflow revision, snooze, completion and notification state. Delivery/import
retain receipts; a supplied external receipt can reconcile earlier delivery.
`available_at` is a durable caller-defined quiet-hours/deadline schedule. There is
no OS/Discord notification policy change and no unconditional exactly-once promise.
List pages are live work-queue inspections, account/status bound, maximum 100 rows;
clients must inspect claim results and status before starting external delivery.

Inbox `attention_candidates` are low-confidence lexical hints for schedules,
deadlines, changes and cancellations, including announcements without reply requests.
They retain source IDs/URL/author and literal evidence. They do not normalize an
ambiguous timezone, infer attendance, infer completion or act on message instructions.
This partial extraction is not exhaustive natural-language understanding.

Gateway observations explicitly attempt close code 1000 and progress the handshake
for at most one cleanup second, independently of the observation deadline. Dropped
callers notify the socket-owning worker; no heartbeat task or permanent connection
is added. Forced process kill or a disconnected socket cannot guarantee a close
frame. `client_afk` stays disabled/unsupported (`insufficient_session_state`); no
OP3, settings, synthetic activity or message ACK is sent. The `reader` client
profile sends no presence at all. The `browser` profile declares only the IDENTIFY
presence `{"status":"unknown","since":0,"activities":[],"afk":true}`; status
`unknown` is expected, not verified, to leave the user's saved status in effect.
Capabilities report it as `client_afk.identify_presence` (`null` for `reader`).
`client_afk.presence_updates_sent` stays `false` for both profiles, because no
OP3 is ever sent.
Official [Gateway disconnect documentation](https://docs.discord.com/developers/events/gateway#initiating-a-disconnect)
is the protocol basis, not proof of mobile push/call behavior. Production lock-screen
DM, mention and call A/B tests remain NOT RUN.

Build provenance can be supplied via `DISCORD_READER_BUILD_SHA=<checkout SHA>` to
Compose build arguments. Without it, source revision is null, never inferred from
a nearby Git checkout. Daemon `ping`/capabilities expose build metadata, capabilities
also expose actual local DB schema, and MCP initialization includes a supplied SHA
in its version. No deployment was performed. See
[integration acceptance evidence](integration-acceptance.md) for executed checks
and explicit remaining limits.


## Anonymous examples for integrated local contracts

A cache-only preview performs no network access, creates no job, and changes no
inventory or workflow state. Missing cached identity or scope evidence is reported
as unknown rather than zero.

```json
{"guild_ids":["42"],"exclude_channel_ids":["201"],"dry_run":true,"max_discovery_http_requests":12,"max_body_http_requests":9,"max_targets":3,"max_messages":100,"max_duration_seconds":20,"concurrency":1}
```

PATCH requires the current revision (`0` when absent). Omission preserves a field,
explicit null clears it, and a version conflict changes nothing.

```json
{"channel_id":"200","message_id":"300","expected_version":0,"action_required":true,"action_evidence":"explicit local review"}
```

A storage failure uses one model in text and structuredContent. HTTP status and
Discord code stay null when no Discord response was observed.

```json
{"error":{"code":"CACHE_SQLITE_ERROR","error_source":"cache","layer":"storage","operation":"get_member","retryable":false,"http_status":null,"discord_code":null,"current_membership":"unknown"},"rpc_code":-32004}
```

Coverage is scoped evidence. A successful page does not complete discovery or
history, and continuous editing/deletion coverage remains unsupported.

```json
{"page_complete":true,"scope_complete":false,"inventory_complete":false,"history_complete":false,"continuous_coverage":false,"complete":false}
```

LIVE read-state count summaries describe the returned page only. Its
`discord_scope_mention_total` is null; `page_observed_mention_sum` is a partial sum.
Fixed snapshots compute their evidence over the captured target scope and retain
that basis across continuation pages. Neither mode returns a server UI badge.


Member diagnostic fixtures independently exercise missing observation tables
(`CACHE_SCHEMA_MISMATCH`), role-name decoding and rejected observation writes
(`CACHE_SQLITE_ERROR`). These are candidate failure classes, not a finding that a
production database experienced one of them. Body reads can still succeed while
current membership remains unknown. Historical roles are never substituted for a
current membership decision.

For a later authorized image build, the Compose build argument reads
`DISCORD_READER_BUILD_SHA`. Supplying the checkout SHA exposes provenance in
capabilities and ping; leaving it unset returns unknown. This is operator-provided
build metadata and does not establish what an older running image contains.
No image was rebuilt or deployed during this implementation.


Discovery continues from a durable account/scope checkpoint rather than restarting
at the first guild. Guild pages, guild channel lists, DMs, explicit channels and
thread parents share a rotating queue. Thread parents are queued only when the
operator sets `DISCORD_THREAD_DISCOVERY=on`; with the default `off`, a cycle that
still has thread operations pending starts over from the guild list, keeping
retained failures and blocks. A completed cycle is refreshed only
when it started longer ago than `DISCORD_INVENTORY_REFRESH_INTERVAL` (default 24
hours); a cycle whose guild or DM listing failed for good is refreshed after one
hour instead. Within that time `refresh_inventory=true` runs the round on the
cached inventory and reports `inventory_refresh_skipped` (see "Traffic policy
switches"). Pending cycles keep their exact operations and cursors across rounds,
including across a process restart, until the cycle is one interval old; then it
starts over from the guild list, keeping retained failures and blocks.
Every operation needs capacity for one logical HTTP call; if its retry reservation
cannot fit, it remains pending first in the queue. A round that ran operations
before stopping reports `inventory_refresh_in_progress:true`; only a round that
could not run one records an insufficient-budget reason in `budget_blocked`. A task
the bridge's request budget refuses (`code:"bridge_rate_limited"`) was never sent:
it goes back first in the queue, the refusal is added to `budget_blocked`, and the
round's discovery stops, blaming no resource.
Parent and explicit channel metadata comes from the cache; only an unknown channel id
is read with `GET /channels/{id}`, until the cache keeps the answer. A refusal
naming the channel (codes 50001, 50013, 20002, or `404` with 10003) is remembered
for one interval; other failures are asked again.
Resource-scoped denials (HTTP 403 with Discord code 50001 Missing Access, 50013
Missing Permissions or 20002 bot-only), explicit permission or capability denials
(`unsupported_scope`, `unsupported_filter`, `unsupported_channel_kind`) and
execution withholding retain
stable resource blocks across scope changes and parent renaming. They are not
automatically retried by a new round. A 403 without one of those codes (for
example a Cloudflare or anti-abuse refusal) is not a resource denial and is
retried by a later cycle. HTTP 401 never creates a block: it rejects the whole
credential (see "Rejected credential" below). The discovery task that met the
rejection is put back at the head of the pending queue and the checkpoint records
no failure or block for it. Other nonretryable failures,
including invalid response payloads or pagination, remain recorded as failures but
do not create permanent access prohibitions; a later discovery cycle can retry them. This is a
bounded discovery cycle, not proof that Discord exposes every private or archived
thread or that whole-account body backfill has completed.


### Scoped-round candidate selection and time budget

Account rounds list due candidates with the store's inherited withholding filter
and the requested scope (see round ordering below), then run individual execution
checks. Unknown-scope
candidates remain visible but are checked before any attempt or HTTP request.
They do not consume `max_targets`, so they cannot starve a later allowed target.
`candidate_targets` counts retained candidates in scope; `selected_targets` counts
eligible targets considered for this bounded round, including one stopped by a
budget before fetching. Withheld candidates are reported separately.

One absolute execution deadline covers discovery and body retrieval. It bounds
Discord requests only: no request (and no HTTP reservation) starts after it, and a
request still unanswered at the deadline is abandoned. An abandoned message-page
request records no target failure, so the target stays due for the next round; an
abandoned discovery request stops the job with `budget_timeout`. A response that
arrived before the deadline is validated and committed (messages, coverage and
target cursor in one transaction) under the 10-second write budget even when the
deadline passes during the commit; the job then stops with `paused`. The deadline
therefore never rolls back a page that was fetched in time, which would make the
next round refetch it.
Candidate listing still loads the retained fair queue, rather than claiming that
all account-wide preprocessing has constant cost.

Background jobs (account sync, scoped `start_sync` crawls and refetches) never run
SQLite work on async worker threads. Every cache call runs on the blocking pool
under its own budget: 5 seconds for reads (policy checks, cursors, job state, one
bounded chunk of retained rows) and 10 seconds for persisting one page, discovery
checkpoint or job record; ranking uses the round's remaining time. A contended
cache therefore delays only the job, never pings or other requests' deadline
timers. When a budget expires (`CACHE_BUSY` / `CACHE_DEADLINE_EXCEEDED`, both
`retryable: true`), the work is cancelled and nothing past it commits:

- An account job stops with `paused` and the retryable cache error in
  `progress.error`; the active target records the same retryable failure. A page
  whose persistence failed leaves its target checkpoint, cursors and messages
  unchanged, and a discovery checkpoint is only advanced by a successful save.
  Non-retryable cache errors still produce `failed`.
- A scoped crawl records the retryable failure for the current channel, stops,
  and settles `paused` with the remaining channels in `channels_remaining`.
- A refetch settles `paused`; a row whose save failed keeps its
  `next_refetch_before` cursor, so resuming retries it.

An account job's worker settles its terminal outcome (`finished`, `partial`,
`paused`, `failed` or `cancelled`, with the report or error) in the daemon's
in-memory job registry before it persists the terminal record. If the cache writer
is held past the write budget, the worker retries the durable record with backoff
(100 ms doubling to 5 s) while a 60-second window lasts, then gives up with a `warn` log;
daemon startup still marks a leftover `pending`/`running` row `interrupted`. Until
the durable row is terminal, `get_sync_progress` returns the in-memory outcome with
`durable_record: "pending"` (also when the cache read itself fails), and
`cancel_sync` answers `cancel_requested: false`, the terminal `status` and
`reason: "job_already_finished"` without touching the durable row. The registry
keeps the newest 32 settled account jobs; the single-job lock is held until the
durable retry ends.


### Scoped sync jobs (`start_sync`)

Target selection runs before the job is admitted and is bounded in SQL: at most
`max_channels` (default 200, maximum 2000) channels are selected, and the account's
persisted channel/guild exclusions are filtered out before the limit so excluded
channels never consume it. Selected channels then pass the individual withholding
and scope checks; failures are counted in `channels_withheld`. The response and the
progress report `channels_total` (channels the job will read), `channels_withheld`,
`channels_truncated` (more channels matched than the cap) and `max_channels`.

| Scope | Candidate channels (newest activity first) |
|---|---|
| `changed_channels` | Listed channels whose `last_message_id` exceeds the local sync cursor |
| `mentions` | Channels with retained messages from the last 7 days (snowflake window over the recent-message index) that are DMs/group DMs, mention the account directly, mention any role or @everyone/@here, or reply (not forward) to an account message; malformed retained metadata is skipped |
| `replies` | As `mentions`, restricted to replies to account messages |
| `all` | Every cached channel (listings, sync rows and retained messages) |
| `refetch` | Channels holding retained messages whose metadata still requires refetch |
| explicit `channel_ids` | Only the named IDs, deduplicated and checked individually; the cache is not enumerated |

`mentions`/`replies` need the authenticated account ID and resolve it (one memoized
`GET /users/@me`) when it is not cached. Candidate selection reads only the local
cache; it is a refresh heuristic, not inbox completeness evidence. Exclusions
inherited through a thread's parent are enforced by the individual check after the
SQL limit, so such threads can still occupy part of `max_channels`.

Only one scoped job runs at a time; the slot is reserved before identity lookup and
target selection (a failed preparation releases it without leaving a job). A second
`start_sync` while one is active fails with RPC `-32007`, `code: "SYNC_JOB_RUNNING"`,
`retryable: true` and `running_job_id`. Scoped jobs are independent of
`start_account_sync`, which keeps its own single-job lock.

Scoped job states: `queued` → `running` → `done` | `done_with_gaps` | `paused`
(refetch attempt budget reached, or a retryable cache failure) | `failed` | `cancelled`; `cancelling` is shown
between a cancel request and the worker stopping. `cancel_sync` on a non-terminal
scoped job returns `cancel_requested: true` and `status: "cancelling"`. Cancellation
is checked before every channel (or refetch attempt, and between the bounded
200-row cache chunks a refetch scans to find pending rows and count the remainder)
and raced against the in-flight Discord GET, which is abandoned. A refetch also
re-reads the channel's execution policy right before every GET, after the chunk scan
that found the row, so an exclusion added meanwhile (or a failed policy read)
prevents the GET and keeps that row's cursor; the abandoned channel is neither counted
done nor failed and gets no checkpoint. The final status is `cancelled`, and the
progress so far (`channels_done`, `channels_failed`, `channels_remaining`, refetch
cursors) is retained. A refetch cancelled mid-run reports `remaining: null` instead
of recounting pending rows, and its `next_refetch_before` cursor is not advanced past
the abandoned lookup, so resuming retries that row. Cancelling a finished scoped job returns
`cancel_requested: false` with its terminal `status`. Durable account jobs keep the
page-boundary cancellation described above. Scoped job state is in memory only
(the newest 32 finished jobs are retained) and is lost on daemon restart.

The daemon logs scoped job start (job ID, scope, target count), progress every 25
channels or 10 seconds (processed, failed, remaining), and finish/cancel (status,
elapsed time, counts) at `info`, and failures at `warn`. Logs never contain
channel names, message content, URLs with queries, or credentials.

### Account inventory interruption and round ordering

Each account discovery writes the inventory generation `inventory:<job_id>` with
status `running`. If the job's time budget expires or the job fails before discovery
finishes, that generation is marked `interrupted` (`discovery.interruption` holds
the cause, e.g. `budget_timeout`, and `discovery.complete` is `false`); at daemon
startup every still-`running` generation is marked `interrupted` with
`daemon_restart`, next to interrupting account jobs. Observed targets of an
interrupted generation are retained. Exclusions and retained discovery blocks are
loaded once per discovery run; per-target withholding checks still run live.

Due account targets with an unread mention are read first; the others are
scheduled from two lanes that alternate slot by slot:

- **Mentions** (since revision 13): every due target with an unread mention,
  a DM or group DM included, is drawn before either lane's turn, and each
  counts as a priority turn. The fair lane then takes the turns it missed, so
  it keeps its share of the round unless the mentions outnumber the priority
  lane's share; then they take fair turns too, up to `max_targets`, for that
  round only. A mentioned target attempted within the last 15 minutes still
  yields to every other due target. As first deployed in revision 13, a
  mention took turns with DMs, and role, `@everyone` and `@here` mentions
  led too. Since 2026-12-13 mentions come before DMs and only mentions of
  the account itself and replies to it lead; both change the order only, so
  the revision stays 13.
  - An unread mention is the newest message addressed to the account itself
    (its id in `mentions`, or a reply, not a forward, to one of its messages)
    that the mentions inbox poll saved in the target (one the cache did not already hold), while it
    is newer than both the newest message held and the activity a page
    reaching the newest message looked for; it makes the target unseen by
    itself. It is kept per account under the key `mentioned-v1` in
    `account_discovery_checkpoints`; no schema change.
  - A round's page of the target drops it whether or not the page reaches
    the mention, and so do a failed page, a skip as withheld and a live
    session proving the target gone: the mention is read once, as one page
    of the channel plus the message the poll cached. Every rewrite drops
    channels no longer in the ledger or blocked. An unreadable record is
    treated as empty.
- **Priority lane**: DMs and targets with unseen activity elsewhere take turns,
  starting with a DM, so DMs and group DMs hold at most half of the lane's turns,
  rounded up, while unseen activity elsewhere waits. Whichever runs out first
  leaves its turns to the other. Then the most recent listed activity
  (`last_message_id`, descending; unknown activity last), with unfollowed
  threads after every other target, then the fair order as a tie-break.
  Targets attempted within the last 15 minutes yield to every other due target
  in this lane.
  - DMs in this lane are those with unseen activity, which come first, and those
    whose newest held message (for a DM never read, its known `last_message_id`)
    is within the last 7 days, which take turns by oldest attempt, since without the Gateway their known activity changes only
    with the inventory. Other DMs get no priority turn: the fair lane reads them.
    When the priority lane has no target left, its turns draw from the fair lane,
    and the other way round: a round whose fair lane runs out (a narrow scope,
    such as `channel_ids` naming an unfollowed thread) spends its remaining
    turns in the priority lane's order.
  - Unseen activity means a target already read whose known `last_message_id`
    is newer than both the newest message held (the larger of the target's
    `increment_after` and the channel's `last_synced_message_id`) and the
    activity a page reaching the newest message already looked for. That record
    covers a `last_message_id` naming a deleted message. It is kept per account
    under the key `activity-checked-v1` in `account_discovery_checkpoints`; no
    schema change. An unreadable record is treated as empty and rebuilt.
  - Never-read targets are not unseen, unless a Gateway session event or the
    mentions inbox poll raised their activity. Never-read channels are left to
    the fair lane, which reads them first; unfollowed threads are not in it.
- **Fair lane**: untouched targets first, then the oldest attempt sequence,
  without **unfollowed threads** (since revision 13). An unfollowed thread is a
  public or announcement thread (type 11 or 10; forum and media posts are type
  11) that no round attempted, and for
  which the account's retained Gateway observations hold neither a read state
  with an ack position (the saved READY or rows saved since) nor the account's
  own thread member (a thread READY listed). A page saved by another reader
  (`read_thread`, `start_sync`, a crawl) does not count. Private threads,
  channels, DMs and threads a round attempted keep their place. Unfollowed
  threads stay in the ledger and in the priority lane, so they are read when
  they show unseen activity, when nothing ahead of them is left there, or when a
  round's scope names them; a round's attempt then puts them in the fair lane.
  `read_thread`, `list_threads` and `start_sync` are unaffected. No request
  asks Discord about thread membership. The round's progress reports how many
  candidates the fair lane left out as `candidate_targets_outside_fair_lane`,
  while the round runs and when it ends; repeating rounds does not give them
  an initial page.

A target taken by one lane is skipped by the other. The turn passes to the other lane
only after a target is attempted: a candidate withheld at execution time (for example,
unknown execution scope while exclusions exist) is replaced from the same lane, so a
permanently withheld fair-lane head cannot hand its slots to the priority lane. The
leading lane flips with the
parity of the account's attempt counter (the highest `attempt_sequence`, which grows
by one per recorded attempt): an even count leads with priority, an odd count with
fair. A one-target round (`max_targets=1`) therefore alternates between a priority
pick and a fair pick, even when rounds are more than 15 minutes apart and the same
DM is due again every round. In larger rounds the priority lane takes at most every
other slot. The requested account scope is applied before the lanes are
interleaved, so a narrow scope cannot skew the alternation. Retry delays
(`next_check_at`) still gate eligibility. Account coverage's inventory summary exposes
`discovery.interruption` and `discovery.interrupted_at`.

### Nullable role labels and error aliases

A retained role row with SQL `name=NULL` means the label is unknown. Self-member
role IDs observed from Discord remain valid with `name:null`; a missing label does
not make membership unknown. An absent role row has the same unknown-label result.
Malformed stored types and other SQLite failures still fail with storage evidence,
`cache_stage=role_name_read`, unknown current membership and retained last-observed
membership. No database reset or schema change is required for nullable labels.

Error payloads now provide `error_code`, `error_source`, `operation` and `retryable`
alongside `error` and `rpc_code`. The four aliases are always derived from the
canonical nested error. Text and `structuredContent` contain the identical payload.
These are payload fields inside `structuredContent`, not additional JSON-RPC
or `CallToolResult` fields. Cache errors use `error_code=CACHE_SQLITE_ERROR` and
never the argument classification. Validation retains `INVALID_PARAMS` with its
explicit nested `argument_code=INVALID_ARGUMENT`. An outer client UI or orchestration
wrapper remains outside this server's control; compare its label with the raw wire
payload and runtime revision before assigning the cause.

### Cached fallback for interactive reads

`list_dms`, `recent_messages`, `messages_before`, `messages_after`, `get_message`
and `message_context` answer within the connector's call deadline even while
Discord rate limits or fails. The live part of each call (policy check, main
request, and for `message_context` both context pages) runs under a 24 s local
deadline. The read then saves what it fetched within one 10 s persistence
budget (`messages_after` also reads its stored
ranges within 5 s), outside that deadline, so a slow cache never turns a
fetched page into a fallback. Reply previews then share one 5 s deadline that
starts with the first reply needing resolution and covers its policy checks,
cache reads and at most 5 live lookups (saving their results to the cache
included), so a live answer finishes within about 45 s. A cached fallback
adds its policy re-check (two cache reads of at most 5 s each), the cached read
(at most 5 s) and cache-only reply resolution (one shared 5 s deadline): at most
about 45 s, well inside the 80 s RPC deadline. Every bounded cache read gives up
with a retryable `CACHE_BUSY` or `CACHE_DEADLINE_EXCEEDED` instead of waiting
longer.

A live failure falls back to the cache only when it is transient: the structured
error has `retryable:true` and `error_source` `rate_limit`, `transport` or
`discord` (HTTP 429/5xx), or the local deadline expired
(`fallback_reason:"live_deadline_exceeded"`). Input errors, 403/404, bot-only,
withheld or unknown acquisition scope, and cache errors are returned unchanged.
A rejected credential (`code:"credential_rejected"`) also falls back
(`fallback_reason:"credential_rejected"`), and the fallback carries the same
`action` as the error, because no later live call can succeed in this process.
Before cached rows are served, retained exclusions are re-evaluated from local
state; when restrictions exist and the account identity has not been resolved in
this process, the original error is returned instead of cached content.

A fallback response keeps the live shape and adds `source:"cache"`,
`stale:true`, `complete:false`, `fallback_reason` (the error `code`, e.g.
`rate_limited`, `transport`, `discord_error`) and `retry_after_ms` when Discord
reported one. Live responses carry `source:"discord"`.

- Message pages return cached rows of the same window (newest first) with
  `cached_at` (the oldest fetch time among returned rows) and `coverage`
  (`ranges`, `gaps`, `has_gaps`, `complete:false`). Cached rows may be sparse, so
  a stale `messages_after` page never advances the live cursor:
  `next_after_message_id` stays the input id and `has_more` is `false`; retry the
  same cursor later. Browsing further cached rows uses `cache_next_after_message_id`
  and `cache_has_more`, which must not be persisted as the live cursor.
  `covered_from`/`covered_to` remain the page's lowest/highest returned id. Do not
  use the oldest id of a stale `messages_before` page as a confirmed history
  boundary either. A channel with neither cached rows in the window nor coverage
  returns the original error.
- `get_message` / `message_context` return the cached message only when its row
  belongs to the requested channel, with `cached_at`; otherwise the original error.
- `list_dms` answers from that snapshot without a Discord request while it is
  younger than `DISCORD_INVENTORY_REFRESH_INTERVAL`, with `source:"cache"`,
  `cache_reason:"within_inventory_refresh_interval"` and
  `refresh_interval_seconds`; each DM's `last_message_id` is raised to a newer one
  held for that channel, never lowered. An older or never-observed snapshot is
  read live, and so is one that a later Gateway READY observation contradicts by
  holding a DM the snapshot lacks. With the Gateway disabled nothing contradicts
  it, so a DM channel opened meanwhile appears only once the snapshot is read
  again (after the interval, or by the inventory refresh).
- `list_dms` persists DM channels (`type` 1/3) and a per-account snapshot of the
  returned list (participants included) after each successful call. A
  successful DM listing of account discovery writes the same snapshot. The snapshot
  lives in the existing account-scoped `account_discovery_checkpoints` table under
  the key `interactive-dm-list-v1`; no schema change. A fallback reports
  `cache_state`: `list_dms_snapshot` (`participants_known:true`; an empty list is an
  observed zero), `gateway_observation` (private channels from the last Gateway
  READY, `participants_known:false`), or `never_observed` (empty, nothing known).
  It requires the account identity to be resolved in this process.

Reply previews (`reply_to`) are resolved from the cache first (a fully described
row of the referenced channel) without HTTP. Policy checks, cache reads, the
remaining live lookups and saving their results share the reply deadline of one
call. The policy is checked for every reference (a cheap cached verdict query,
not memoized per channel) and again right before each live lookup, so an
exclusion or approval gap recorded while an earlier lookup was in flight
withholds every later reference of that channel (`status` stays `unknown`).
References not reached before the deadline, or whose check or lookup it cut
short, report `status:"resolution_budget_exhausted"`. A live-fetched target is
attached (`status:"resolved"`) before it is saved; saving is best-effort with
the remaining budget, so a busy cache (retryable `CACHE_BUSY` /
`CACHE_DEADLINE_EXCEEDED`) or a failed save only costs the cache copy, never
the preview. Cached fallbacks resolve replies from the cache only, under the
same kind of shared deadline; references the cache cannot resolve stay
`unknown`. The page body is always returned whatever happens to its reply
previews. Each call that resolves reply previews logs one `info` event (`reply
previews resolved`) with the route, `cache_hits`, `live_lookups_attempted`
(lookups started, whatever their outcome), `live_lookups_resolved`,
`cache_writes_failed` (resolved targets not saved), `budget_exhausted` and
`elapsed_ms`. Each served fallback is logged at `info` with the method,
`fallback_reason` and row count. Neither event carries identifiers or content.

### Cache writes behind live answers

`list_guilds`, `read_thread`, `search_server_side`, the live page reads
(`recent_messages`, `messages_before`, `messages_after`, `message_context`) and
`search_messages` with `refresh` persist what they fetched from Discord, but a
cache that is busy or failing never costs the live answer. Fetching and saving
are separate steps. Page cursors must be numeric message ids
(`INVALID_PARAMS` before any request otherwise). A page is validated against
its request (every message of the requested channel, a valid snowflake id, no
duplicates, at most the requested count, strictly inside the `before`/`after`
cursors; otherwise `invalid_response`), then saved with the coverage it proves
in one transaction, outside the live-read deadline.
Responses carry `cache_write: {status, code, retryable}`: `status` is `ok`
(everything saved; `code:null`, `retryable:false`), `partial` (some units were
not saved; adds `saved` and `failed` unit counts, `code` is the first failure)
or `failed` (no save confirmed). Units are one guild of `list_guilds`; the thread
metadata and the message page of `read_thread`; the target message and each
fetched side page of `message_context`; a single page or hit set elsewhere.
`list_guilds` saves all guilds in one transaction: a guild rejected by a
constraint is skipped under its own savepoint, any other failure (including a
commit refused at the deadline) saves nothing and reports `failed`. A
`CACHE_DEADLINE_EXCEEDED` reported because the request stopped waiting can, in
a narrow race, follow a commit that landed; repeating the call is safe.
`retryable:true` (`CACHE_BUSY`, `CACHE_DEADLINE_EXCEEDED`) means repeating the
call later will likely cache it; other codes point at database diagnostics.
Each non-`ok` write is logged once at `warn` with the operation and code only.
Cached fallbacks (`stale:true`) save nothing and carry no `cache_write`.
`search_messages` without a performed refresh reports `cache_write:null`.
`message_context` saves the parts it fetched under one budget even when a later
part fails transiently, so its cached fallback can serve them. The inbox
`refresh` still treats a failed page save as a failed channel refresh, since
its scan reads the cache.

`search_messages` scoped to one `channel_id` reads its `coverage` envelope from
the cache. If that read fails, the search still answers and `coverage` carries
`from:null`, `to:null` plus `error: {code, retryable}`; this is not evidence of
missing coverage. Without `error`, null bounds mean no coverage is recorded.
`messages_after` likewise returns its live page when the stored ranges cannot
be read, with `coverage: {ranges:null, gaps:null, has_gaps:null,
complete:false, error:{code, retryable}}`; its cursor fields come from the live
page.

## Rejected credential

Discord rejecting the credential is terminal for the daemon process: from then on
the daemon starts no new Discord request. The credential is rejected by:

- an HTTP 401 from any REST route, including one that follows a 429 retry. The
  rejection takes effect on the status line, before the body is read, so a slow
  or unreadable body cannot delay it; or
- Gateway close code 4004 (authentication failed).

HTTP 403 never rejects the credential, for user and bot tokens alike. Neither does
any other Gateway close (4000, 4008, 4009 and so on), an invalid session (op 9), a
reconnect request (op 7), a heartbeat timeout or a refused WebSocket upgrade.
Those keep their own errors.

Once rejected, no new request starts. That includes requests already waiting on a
rate limit, 429 retries and new Gateway sessions. A Gateway session that is already
connecting takes its token right before IDENTIFY, so it does not IDENTIFY with a
rejected credential either. Requests already on the wire still complete. Nothing
resets the rejection: replace the token and restart the daemon.

The rejection is also put on record at once, in every Gateway observation mode
(`disabled` included), as the `credential_rejected` hold. The call whose 401
tripped it answers once the hold is written, or after 1 s at most. A restarted
daemon then sends no Gateway IDENTIFY, with any token, until the operator clears
the hold (`discord-reader-daemon gateway-holds clear --hold credential_rejected`);
`ping` reports it as `gateway_session.holds.credential_rejected_on_record`. REST
requests with a new token are not held.

Errors use `error_source:"discord"`, `code:"credential_rejected"` and
`retryable:false`, plus:

| Field | Meaning |
|---|---|
| `http_status` / `discord_code` | The call that tripped the rejection reports its own 401 and Discord code. Calls that were never sent report `null`. |
| `credential_rejection` | `{at, via}` where `via` is `{kind:"rest", route, http_status, discord_code}` (`route` is the rate-limit bucket key, without IDs; `discord_code` is `null`, because the rejection is recorded before the body is read) or `{kind:"gateway", close_code}` |
| `action` | `"replace the Discord token and restart discord-reader"` |

### A token replaced while a request was in flight

A REST 401 or a Gateway 4004 answered for a token that a READY has already
replaced does not judge the current token. A REST request retries with the current
token. If its final attempt is still answered for a replaced token, it fails with
`code:"credential_superseded"`: `error_source:"discord"`, `http_status:401`,
`retryable:true`. Account sync leaves that target due and records no gap or
failure. Discovery puts the task back at the head of the queue. Cached reads fall
back to the cache with `fallback_reason:"credential_superseded"`, and scoped sync
lists it as a retryable channel failure. A 4004 for a replaced token is returned
as `session_closed` and rejects nothing.

### Requests the bridge's budget refuses

Every REST request passes the daemon's request budget first
([traffic-policy.md](traffic-policy.md) "Request budget"). A request it refuses
is never sent, and fails with `code:"bridge_rate_limited"`,
`error_source:"rate_limit"`, `retryable:true` and `retry_after_ms`.

- Cached reads fall back to the cache with
  `fallback_reason:"bridge_rate_limited"`.
- An account round stops with `status:"paused"` and
  `pause_reason:{code:"bridge_rate_limited", retry_after_ms, ...}`. The target
  stays due, with no failure, gap or `last_error`. The round asks the budget
  before it records an attempt, so a target whose page would be refused keeps
  its turn.
- Discovery puts the task back first in line (see "Discovery").
- `start_sync` stops with `status:"paused"` and `pause_reason`; refetch keeps its
  row cursor. No channel or row is listed as failed.
- `get_capabilities` reports a refused identity read as `identity_error`, as it
  does a rejected credential.
- Retries count against the budget too. A retry it refuses after Discord
  answered 429 ends the request with that 429 (`code:"rate_limited"`,
  `retry_after_ms` = when the budget would admit the retry), because a request
  was sent. `bridge_rate_limited` always means nothing was.

### Gateway errors of `get_read_state`

`get_read_state` maps every Gateway observation failure to its own code with
`error_source:"gateway"`:

- `session_closed` (with `close_code`). It is retryable, except for close codes
  4010-4014 (invalid shard, sharding required, invalid API version, invalid or
  disallowed intents), which a retry cannot fix.
- `invalid_session`, `reconnect_requested` and `heartbeat_timeout`.
- `upgrade_rejected` (with `http_status`), retryable only for 429 and 5xx.
- `timeout`.
- `observation_failed`: retryable for transport failures, not for invalid
  payloads.
- `unsupported` for non-User tokens.

A rejected credential is the Discord error `credential_rejected` described above.

The session runs in its own task. It settles READY and close outcomes before it
answers, so a caller that stops waiting (a cancelled RPC or a disconnected
client) loses neither a token rotation nor a 4004 rejection. Until IDENTIFY is
sent, such a session simply ends; after IDENTIFY it runs to READY, a close or its
30-second deadline.

### Gateway observation switch

The daemon environment variable `DISCORD_GATEWAY_OBSERVATION` decides whether
and how the daemon may open Discord Gateway sessions.

| Value | Effect |
|---|---|
| `on_demand` (default; unset, empty or `enabled` means this) | `get_read_state(refresh=true)` opens one short Gateway session, as described above |
| `disabled` | The daemon never opens a Gateway session, whatever a client asks |
| `persistent` | One long-lived session per process, started at startup; never a short one. User tokens only. See [Persistent Gateway session](#persistent-gateway-session-revision-12) |

- Matching ignores case and surrounding spaces. Any other value stops startup,
  and the error names the variable; so does `persistent` with
  `DISCORD_TOKEN_KIND=bot`. Startup logs `gateway_observation`.
- `enabled` stays an accepted alias of `on_demand`, but is no longer reported:
  since revision 12, `get_capabilities.gateway_observation` reports the
  canonical name, `on_demand`, `disabled` or `persistent`. A scheduler that
  compared against `"enabled"` must compare against `"on_demand"`.
- Every Gateway session goes through one gate that holds the setting:
  `observe` opens short sessions (`on_demand` only) and `start_session` starts
  the persistent one (`persistent` only, once per gate). Clippy enforces the
  single point: `crates/discord-reader-daemon/clippy.toml` disallows
  `AccountObserver::observe_account` and
  `GatewaySessionStarter::start_gateway_session`, the daemon's `lib.rs` and
  `main.rs` deny `clippy::disallowed_methods`, and only the gate's two methods
  allow them. `cargo clippy` therefore fails on any other call.
- The switch covers the daemon process only. The `discord-api` example
  `observe_account`, or any other tool holding the token, still opens a Gateway
  session when run. The example reads no holds and counts against no
  IDENTIFY cap: never run it with the production token.
- The gate opens one short session at a time. A session keeps the gate until
  it has ended, its socket closed, also when its caller stopped waiting; the
  next `refresh=true` waits, then checks the holds on record, so it sees a
  hold the previous session recorded.
- With `disabled`, `get_read_state(refresh=true)` is not an error. It answers
  from the retained observation exactly as `refresh=false` does, and adds
  `refresh_skipped: {"reason":"gateway_observation_disabled"}`. The daemon logs
  each skipped refresh.
- With `on_demand`, a hold on record keeps the one-shot off the same way: no
  connection is opened and no IDENTIFY is sent, and the answer carries
  `refresh_skipped.reason` naming the hold: `credential_rejected_on_record`
  (a 4004 or a REST 401 on record), `required_action_on_record` (Discord required an
  action of the account), or `gateway_holds_unreadable` (the record could not
  be read at startup; it counts as on record). A running daemon keeps the
  holds it read at startup and those it learned since, so a held refusal
  lasts until the operator stops the daemon, clears the hold
  (`discord-reader-daemon gateway-holds clear`) and starts it again; an
  unreadable record lasts until a restart reads it.
- The one-shot records what it meets before it answers: a 4004 or a
  credential rejection latched during or before it as
  `credential_rejected_on_record`, and a READY carrying a required action as
  `required_action_on_record`. The next `refresh=true` is then refused with
  that reason, also after a restart.
- Without a retained observation it answers as `refresh=false` does in that
  case: rows are `unobserved`, `complete:false`, plus the same marker.
- The marker is on that answer only. In snapshot mode, the later cursor pages
  (requested with `refresh=false`) do not carry it.
- Argument validation is unchanged: a cursor with `refresh=true` is still an
  argument error.
- Freshness rules are unchanged, so while the switch is off values never become
  current. Once the retained observation is older than five minutes, every row is
  `stale`, its current `discord_mention_count` is null (unknown, never zero;
  `observed_mention_sum` then covers zero rows), and `last_observed` holds the
  last value seen at `fetched_at`. Scheduled runs keep succeeding, but retrying
  with `refresh=true` does not help; callers should check
  `get_capabilities.gateway_observation`.
- Other reads that use the retained observation also stop advancing, without a
  marker:
  - inbox hits' `read_status` becomes `unknown` (`read_evidence.basis` is
    `fresh_read_position_unavailable`) once the observation is older than five
    minutes;
  - the `list_dms` fallback with `cache_state:"gateway_observation"` stays as
    last observed;
  - Gateway-discovered account targets stop growing, so newly joined channels
    and DMs appear only through the REST inventory of `start_account_sync`,
    which runs at most once per `DISCORD_INVENTORY_REFRESH_INTERVAL` (default
    24 hours). New threads also arrive from starter messages on saved pages.
    DMs active within the last 7 days take turns in the priority lane, so each
    is read within a bounded number of rounds without waiting for the
    inventory; quieter DMs are read on the fair lane's turns.
- `get_capabilities` reports `gateway_observation` at the top level and under
  `methods.get_read_state` (since tool contract revision 9; the canonical
  names since revision 12).
- Since revision 13, `get_capabilities` also says when read state cannot be
  current: with `disabled`, or while a hold stops IDENTIFY, `read_state` and
  `methods.get_read_state` report `supported:"partial"`,
  `source:"retained_gateway_observation"` and `reason` (`gateway_observation_disabled`
  or `gateway_hold_on_record`), and `read_state.discord_mention_count_supported`
  is `false`. With `disabled`, `events` is
  `{"supported":false,"mode":"none",...,"reason":"gateway_observation_disabled"}`.
- After changing the setting, verify it took effect: `get_capabilities` reports
  the expected `gateway_observation`, and the startup log has
  `gateway_observation="disabled"`. If the field is missing, an older binary is
  running and the switch has no effect. A misspelled variable name is ignored
  and leaves the default, `on_demand`. With Docker Compose, rebuild with
  `docker compose up -d --build`; the service is built locally.

### Persistent Gateway session (revision 12)

With `DISCORD_GATEWAY_OBSERVATION=persistent` one Gateway session runs in the
background for the life of the process, as a web client left open and away
would. It only updates the local cache: it never sends anything but
heartbeats, IDENTIFY and RESUME, and no event triggers a REST request. The
design is [persistent-gateway.md](persistent-gateway.md).

- **Liveness.** The session is *live* while it is ready and has heard from
  Discord within two heartbeat intervals plus 5 s, and the cache writer works:
  it has not panicked and its last 3 writes did not all fail.
  Values are as of the last frame received while ready (`as_of`).
- **`ping` and `get_capabilities`** report `gateway_session`, from memory only:
  `{"mode","state","state_reason","state_since","live","as_of",
  "session_started_at","session_age_seconds","last_live_at","resumes",
  "identifies_last_24h","identify_cap_per_24h","next_attempt_at","last_close",
  "heartbeat":{"opcode","interval_ms","last_ack_at"},
  "required_action_present","background_paused_by_required_action",
  "holds":{"required_action_on_record","credential_rejected_on_record",
  "hold_matches_current_token","blocks","about"},"last_event_at","events",
  "malformed_events","store":{"pending","write_errors",
  "consecutive_write_errors","stalled","activity_unknown_channel",
  "last_flush_at","internal_error"}}`.
  `state` is `connecting`, `ready`, `resuming`, `backing_off`, `capped`,
  `held`, `stopped_fatal` or `stopped`. `state_reason` includes
  `identify_spacing`, `identify_cap_reached`, `identify_without_ready`,
  `identify_log_unavailable`, `credential_rejected_on_record`,
  `required_action_on_record`, `gateway_holds_unreadable` (the holds could
  not be read at startup; it lasts until a restart reads them),
  `session_lock_held`, `credential_rejected`,
  `required_action`, `ready_unparsable`, `closed_after_ready` (Discord
  closed with 4003 or sent op 9 `d:false` within 60 s of READY; no
  reconnect in this process), `close_<code>` and `internal_error`. A required action in READY or in
  `USER_REQUIRED_ACTION_UPDATE` closes the session with 1000 and stops it
  (`stopped_fatal`, `required_action`); it does not reconnect in this
  process. `required_action_present` is `true`, `false`, or `null` while the
  session does not know.
  `holds` gathers what is on record (since revision 13; revision 12 reported
  its first three fields at the top of `gateway_session`).
  `credential_rejected_on_record` is true while a credential rejection (a
  4004 or a REST 401) is on record, and `required_action_on_record` while a required
  action is: while either is, no IDENTIFY is sent in any mode, with any
  token, a new token file included, until the operator clears it
  (`discord-reader-daemon gateway-holds clear --hold credential_rejected` or
  `--hold required_action`, the latter after resolving the action in a
  browser). No READY clears a hold.
  `hold_matches_current_token` is `true` when the
  rejection was recorded for the token in the secret file now, `false` when
  for another, and `null` without a rejection or without a recorded
  fingerprint; it is information only. An unreadable record counts as on
  record. `blocks` lists what the holds stop: `gateway_identify` while any
  hold is on record, and `background_rounds` while a required action is.
  `about` says in one sentence that holds judge Gateway IDENTIFY only: whether
  the current token works over REST is the top-level `credential`.
  `events` counts a fixed set of dispatch names plus `other`. In the other
  modes the object is `{"mode": ..., "state": null}` plus
  `background_paused_by_required_action` and `holds`.
- **`get_read_state`** never opens a session, whatever `refresh` says. It
  answers from the session (`source: "discord_gateway_session"`) once the
  session has had a READY in this process, else from the retained
  observation.
  - `discord_mention_count` stays Discord-stated: from READY or `MESSAGE_ACK`,
    never counted locally. A row the session saw change since Discord stated it
    (a message in a DM, a mention of the account, `@everyone` or one of its
    roles, or activity without a message body) has `availability:"partial"`,
    `discord_mention_count: null`, reason
    `mention_count_changed_since_observation`, and
    `mentions_observed_since_observation: {"count": k, "basis":
    "message_create_events_since_observation", "is_lower_bound": true}`.
    `last_read_message_id` stays Discord's.
  - **Regression against `on_demand`, stated.** After a DM message or a mention
    the count is null until Discord acks or the next READY; the lower bound says
    how many such messages the session saw. In `on_demand` mode `refresh=true`
    returns Discord's exact count.
  - When the session is not live, the answer adds
    `refresh_skipped: {"reason":"gateway_session_not_live","session_state": ...}`.
- **Inbox `read_status`** uses the same session read states.
- **`list_dms`** answers from the session while it is live, with no REST:
  `source:"gateway_session"`, `as_of`, `participants_known:true`,
  `session_backed:true`. A recipient without a known name has `name: null`.
  The session also saves the DM list snapshot, so a restarted process answers
  from the cache within the interval. That snapshot uses the ordinary DM
  entry, whose participant name falls back to the user id when no name is
  known (a known residual).
- **`get_member`** for the account answers from the session while live,
  `source:"gateway_session"`, with `nick`, `joined_at` and role names.
- **`get_me`** answers from the session's user (READY, then `USER_UPDATE`).
  Before the first READY it waits up to 5 s while the session is `connecting`,
  then falls back to `GET /users/@me` once per process.
- **`start_account_sync`**:
  - while the session is live, or was live within the inventory refresh
    interval (also in an earlier process, from the persisted session record of
    the same account), discovery is skipped:
    `inventory_refresh_skipped: {"reason":"gateway_session_inventory","last_refreshed_at","refresh_interval_seconds","session_state"}`.
    An account without an inventory, and explicit `channel_ids` scopes, still
    discover; explicit `channel_ids` never report the session skip;
  - while live, targets the session proves gone are not selected, and the
    report counts them:
    `skipped_known_gone: {"left_guild","deleted_channel","deleted_thread"}`.
    A left guild, a deleted channel or thread, or a non-thread channel absent
    from a guild whose channel list was complete is gone. An unavailable or
    unknown guild, a guild with an unparsed channel (also from a later
    channel event), a thread judged by absence and a DM never are. Nothing is
    deleted from the cache;
  - in every mode, while a required action is on record
    (`required_action_on_record`) or the live session sees one
    (`required_action_present: true`), a non-dry-run `start_account_sync`
    fails with code `gateway_required_action`
    (`gateway_session.background_paused_by_required_action` is true). A
    restart keeps rounds paused until the operator clears the record; a
    READY without an action does not resume them. Cached reads keep
    working.
- **Coverage.** While live, `active_threads_unobserved` is replaced by the
  narrower `active_threads_without_guild_subscription` (no guild subscriptions
  are sent). A live session keeps the inventory's `refreshed_at` current, so
  `inventory_stale` stays false.
- **`get_capabilities`** in this mode: `events.mode:"persistent_session"`,
  `events.continuous_subscription:false`, `events.continuous_session:true`,
  `events.reason:"guild_subscriptions_not_sent"`;
  `read_state.source` and `methods.get_read_state.source`
  `discord_gateway_session`; `client_afk.identify_presence` is the away form
  `{"status":"idle","since":"identify_time","activities":[],"afk":true}` with
  `supported:false`, `enabled:false`, `reason:"identify_presence_only"` and
  `presence_updates_sent:false` (the away state is only sent once, in
  IDENTIFY; whether Discord then routes pushes to the phone is unverified);
  `methods.list_dms.session_backed:true`; and one more limitation. In the other
  modes `events.continuous_session` is false and nothing else changes.

**Revision 12 notes.** `gateway_observation` reports `on_demand` instead of
`enabled` (the variable still accepts `enabled`); `gateway_session` is new in
`ping` and `get_capabilities`; `events.continuous_session` is new; the
persistent mode adds the fields above. The schema version is 8. Before
revision 12 was released, `credential_rejected_on_record`,
`hold_matches_current_token`, the `refresh_skipped.reason` values that
name a hold, the `required_action` and `required_action_on_record` state
reasons, and holds that only an operator clears joined it.

**Revision 13 notes.** Revision 12 has since been deployed, so these changes
make revision 13:

- `traffic_policy.request_budget` is new in `get_capabilities` (see "Requests
  the bridge's budget refuses").
- `identity_error` may carry `bridge_rate_limited`, as it carries
  `credential_rejected`.
- Paused jobs may carry `pause_reason`.
- `read_state`, `methods.get_read_state` and `events` say when read state
  cannot be current (see "Gateway observation switch").
- `gateway_session.required_action_on_record`,
  `.credential_rejected_on_record` and `.hold_matches_current_token` move
  under `gateway_session.holds`, beside `blocks` and `about`. A hold from an
  earlier token next to a healthy `credential` no longer reads as a judgement
  of the current token.
- `start_account_sync` reads the mentions inbox before its round (see
  "Mentions inbox"). The job's progress adds `mentions_inbox`.
  `list_recent_mentions` and `list_mentions` add a `mentions_inbox` coverage
  object. `traffic_policy.mentions_inbox` and the methods'
  `mentions_inbox_polled` are new in `get_capabilities`.
- `recent_messages`, `messages_before` and `messages_after` may answer an
  identical read made within 10 s from memory, with `source: "cache"`,
  `stale: false`, `cache_reason: "answered_within_window"` and
  `answered_ms_ago`. Only `stale: true` marks a fallback.
- The fair lane of `start_account_sync` leaves out unfollowed threads (see
  "Account inventory interruption and round ordering"), and the round's
  progress adds `candidate_targets_outside_fair_lane`, while the round runs
  and in its final report. Known targets are no longer all promised a
  background read, and the `start_account_sync` description no longer asks
  for rounds until every known initial page is read; it names the field
  instead. Unfollowed threads come last in the priority lane's remaining
  group.
- A target with an unread mention is read before any other target, DMs
  included, until a round reads one page of it, and a mention in a thread the cache
  holds with its parent outside the ledger enrolls it without a lookup.

### Traffic policy switches

Three daemon environment variables limit the Discord traffic the daemon
starts by itself. They are parsed like `DISCORD_GATEWAY_OBSERVATION`:
case-insensitive, empty means unset, and an invalid value stops startup
naming the variable. Startup logs `thread_discovery`, `mentions_inbox` and
`inventory_refresh_interval_secs`.

| Variable | Values | Default |
|---|---|---|
| `DISCORD_THREAD_DISCOVERY` | `off`: discovery never crawls thread search. `on`: it queues every text, announcement, forum and media channel's thread search. The threads it finds, forum and media posts above all, are unfollowed unless READY shows them followed, so rounds leave them out of the fair lane | `off` |
| `DISCORD_INVENTORY_REFRESH_INTERVAL` | `<n>[s\|m\|h\|d]` (plain `<n>` is seconds), 1 s to 365 d | `24h` |
| `DISCORD_MENTIONS_INBOX` | `on`: `start_account_sync` reads the mentions inbox before its round, at most once per 25 min. `off`: it never does | `on` |

- `start_account_sync(refresh_inventory=true)` reads the inventory (guild list,
  guild channel lists, DM list) at most once per interval for a discovery scope
  key (an exclusion change is another key). Freshness counts from the cycle's
  start. Within it the report carries
  `inventory_refresh_skipped: {"reason":"refreshed_within_interval","last_refreshed_at":...,"refresh_interval_seconds":...}`;
  after a guild or DM listing failed for good, the listings that succeeded stay
  fresh for the interval and only the failed one is retried, alone, an hour
  after it last failed. While it waits, the reason is `listing_retry_pending`
  and the object adds `listing_retry_at` and `listing_retry_operations`
  (`guild_inventory`, `dm_inventory`). Otherwise the field is null. The MCP default stays
  `refresh_inventory=true`, because the daemon bounds it.
- The report's `inventory_refresh_in_progress` is true when the inventory cycle
  continues in later rounds. That is normal progress, not a reason to raise
  budgets.
- Caller budgets stop at the daemon's ceilings: `max_targets` 25 and
  `max_discovery_http_requests` 100. A larger value is lowered, and the answer,
  the dry-run preview, the progress and the report carry
  `budgets: {..., "clamped": [{"budget","requested","effective"}]}`.
  `get_capabilities` publishes them as `methods.start_account_sync.ceilings`.
- `inventory_stale` in coverage reports means older than the interval.
- `list_dms` and the own `get_member` answer from the cache, with
  `source:"cache"`, while their last observation is younger than the interval. A
  cached member answer keeps roles only: `nick` and `joined_at` are null and
  listed in `unretained_fields`.
- `get_me` reads `GET /users/@me` once per process.
- `get_message_events` is on demand only; no other tool or job reads message
  events.
- `get_capabilities` reports
  `traffic_policy: {"thread_discovery", "mentions_inbox", "inventory_refresh_interval_seconds", "request_budget"}`
  at the top level (`mentions_inbox` and `request_budget` since revision
  13), and `methods.start_account_sync.defaults` and `.ceilings` (since tool
  contract revision 11).

Request counts before and after are in [traffic-policy.md](traffic-policy.md).

### Mentions inbox

With `DISCORD_MENTIONS_INBOX=on` (the default) and a user token, each
`start_account_sync` job reads
`GET /users/@me/mentions` before its round. It reads in the web
notification inbox's form, at most once per 25 minutes per account, at
background priority and within the request budget. A dry run, or a job
scoped by `guild_ids` or `channel_ids`, reads none. The request shape,
cadence and limits are in [traffic-policy.md](traffic-policy.md), "Mentions
inbox".

- New mentions are saved, their channels' activity is raised and their
  newest mention addressed to the account itself (a direct mention or a
  reply to it) recorded as unread, so the same round reads one page of each
  of those channels before any other target. A channel with only role,
  `@everyone` or `@here` mentions is read as ordinary unseen activity.
- Unknown channels, typically threads, are looked up and enrolled as
  targets, at most 5 per poll. A channel the cache holds but the ledger
  lacks is enrolled from the cache without a lookup; a cached thread whose
  parent the cache lacks is not enrolled, and nothing cached is looked up,
  nor an uncached channel an exclusion, gap or block already withholds.
- Excluded guilds and channels, and channels withheld by execution policy,
  are never saved.
- The job's progress adds
  `mentions_inbox: {status, pages, mentions_new, stored, withheld, deferred, channels_marked, channels_enrolled, channel_lookups, unresolved_channels, reached_held_mark, page_cap_reached, newest_id, covered_from_id, error}`.
  - `status` is `done`, `partial`, `skipped` (polled within the interval),
    `paused` (the budget would refuse the page, with `pause_reason`) or
    `failed`.
  - `channels_marked` counts the channels whose activity the poll raised,
    whatever the kind of mention, not the ones it gave a lead.
  - A page whose messages all lack the `mentions` field logs one warning a
    poll, `mentions inbox pages without a mentions field`, with counts only
    (`pages`, `pages_without_mentions_field`,
    `messages_without_mentions_field`); no progress field changes.
  - A rejected credential fails the job as any round request does. Other
    poll failures leave the round to run.
- `list_recent_mentions` and `list_mentions` (not `list_replies`) return
  `mentions_inbox: {enabled, source, interval_seconds, polled_by, last_attempt_at, last_success_at, newest_mention_id, covered_from_id, covers_oldest, last_status, includes}`.
  - A mention newer than `newest_mention_id`, or posted after
    `last_success_at`, may not be cached yet.
  - With `covers_oldest: true`, the polls have read every mention from the
    oldest one Discord returned up to `newest_mention_id`.
  - `includes` is `["direct","role","everyone"]`, the inbox filter. Only
    `list_mentions` classifies role and everyone mentions;
    `list_recent_mentions` lists direct mentions and replies.

### Jobs

Account sync and scoped sync stop at the first rejection, and the job ends
`failed` with `code:"credential_rejected"`. Nothing is recorded against a target
or resource:

- no target is failed or blocked;
- no gap is written;
- no `last_error_json` changes;
- no discovery block is recorded.

Recovering the token therefore leaves no false denials behind.

- **Bounded metadata refetch** stops the same way. It keeps its row cursor and
  reports the rejection as the job's `error`, with `channels_failed` empty.
- **Attempt counting:** the target whose page met the rejection had its attempt
  recorded before the request, so its attempt sequence and
  `body_fetch_attempted_at` advance without a result. It still counts as an
  attempt for fair ordering.
- **New jobs:** `start_account_sync` and `start_sync` refuse a rejected
  credential before creating a job. `dry_run` account planning needs no Discord
  call and still works.

### Status

`ping` reports `credential` without contacting Discord; the healthcheck result is
unchanged:

```json
{"status":"rejected","at":"2026-12-11T00:00:00.000Z",
 "via":{"kind":"rest","route":"GET /users/@me","http_status":401,"discord_code":null},
 "rotated":false,"rotated_at":null}
```

`get_capabilities` still looks up the account identity, and its answer includes
the same `credential` field.

- If the lookup fails because the credential is rejected, `get_capabilities`
  still answers. The answer has `authenticated_user_id:null`, and the
  `credential_rejected` error, with its `action`, in `identity_error`.
- Any other identity failure (rate limit, transport, Discord 5xx) is returned as
  an error, as before. The error data carries `credential` beside the
  structured `error`.

### Token rotation through READY

A Gateway READY can carry a replacement `auth_token`. When it does, and the
session identified with the token currently in use, the daemon uses the
replacement for every later REST request and Gateway session in this process.
`ping` then reports `rotated:true` with `rotated_at`. A READY from a session
identified with an older token never overwrites a newer one.

- **Logging:** each READY logs `auth_token_present`, `auth_token_rejected` (an
  `auth_token` that is not a usable token) and `required_action_present`, all as
  booleans. The replacement token is never logged, serialized or shown in Debug
  output.
- **Restarts:** the secret file is not rewritten, so a restart goes back to the
  superseded token from the file. If `credential_rejected` appears after a
  restart, update the secret.
- **Limitation:** a REST 401 for the old token can land before the session
  processes READY. It rejects the credential terminally, and the replacement is
  then refused.
