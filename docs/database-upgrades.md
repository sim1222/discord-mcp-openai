# SQLite cache upgrades

The cache preserves fetched data across daemon upgrades. Opening an existing
database never implies that its message history was fetched contiguously.

## Startup and migration

`Store::open` resolves SQLite's actual main database filename. Startup diagnostics
log its canonical path, `PRAGMA user_version`, and migration history (version,
timestamp, backup path). The daemon does not bind its RPC socket until opening,
migrating, and validating the database succeeds.

Version 8 accepts a fresh database, the original unversioned schema, and the
previous unversioned v2 schema. Version 1 is also accepted when its shape is
compatible. Higher versions and incompatible schemas fail startup. Each open
checks required column types, nullability, defaults, primary keys, declared
indexes, and the FTS definition against a fresh canonical schema. Version 8
must also have its migration history entry; drift is not silently repaired.

Before changing a populated database, SQLite `VACUUM INTO` creates a consistent
snapshot, including committed WAL data. The snapshot is written to a unique
file beside the actual database, with mode 0600 on Unix and a `.partial` suffix.
Only a successfully checked and synced snapshot becomes a completed backup.
Insufficient space, permissions, or backup failure stops startup, and the
`.partial` file is removed. A `.partial` left by a process that died while
writing it (`<database>.backup-v3-*.sqlite3.partial`, older than 15 minutes)
is removed at the next start. Completed backups are retained for manual
recovery and are never overwritten.

Migration runs in an IMMEDIATE transaction, rechecks the version under its
write lock, adds the three nullable legacy columns, creates the other current tables
and indexes, validates the complete schema, and records version 8 and its
backup path atomically. Missing FTS is rebuilt from retained message content;
existing compatible FTS is preserved. Validation failure rolls back the schema
and history. Reopening a migrated database does not migrate again or create a
new backup.

Version 6 also upgrades version 5 with three recent-message indexes: global,
guild, and channel. Each uses a zero-padded 20-digit message-ID expression so
exclusive keyset ranges seek directly without signed-integer overflow or a
full sort. Index construction and the backup happen at startup, outside the
connector request path; allow upgrade time and disk space for large caches.
The bounded recent-message query fails quickly with retryable `CACHE_BUSY` when
no read connection is idle or SQLite reports lock contention, instead of waiting
behind other cache work.
Migration also fills missing message guild associations from known channel
metadata. Subsequent channel observations maintain those missing associations
transactionally; explicit conflicting message guild observations are preserved.

Stop other writers before upgrade. The consistent backup precedes the migration
transaction: another writer could commit in between. A daemon started with a
wrong database path can still open a valid but different cache; compare startup
diagnostics and cache counts with the expected deployment before proceeding.

## Concurrent access: WAL, read connections, deadlines

After migration `Store::open` switches the file database to `journal_mode=WAL`
(persistent; startup fails if SQLite refuses it) and sets `synchronous=NORMAL`
on the writer. NORMAL keeps the database consistent but a power loss can drop
the most recent commits; everything in the cache can be fetched again.
Migration and its `VACUUM INTO` backup run before the switch, and the backup
includes committed WAL content of an already converted database. Keep the
database on a local filesystem and copy it only through such a backup (or with
the daemon stopped): the `-wal` and `-shm` files belong to the database.

The store owns one writer connection and two read-only connections
(`SQLITE_OPEN_READ_ONLY`, verified at startup by reading the schema). Reads —
cached pages and fallbacks, coverage, channel snapshots, target policy checks,
status and sync-status inspection, recent and inbox candidates — use a read
connection and see the last committed state; WAL lets them run while a write
transaction is open, and writes are not held up by long reads. Each read lease
is one read transaction, so one store call observes a single snapshot, as it
did when all access was serialized on one connection. In-memory
databases (tests) have a single connection; reads then share the writer with
`PRAGMA query_only` enforced for the duration of the read.

RPC handlers never call the store on an async worker thread: their cache work
runs on the blocking thread pool under a budget (`cache_task`), so the
request's own deadline and the client disconnect watcher stay responsive while
another job holds the writer or every read connection is leased. Budgets:

- 5 s for cached fallbacks, policy checks and small lookups (`get_inbox_state`,
  `get_account_gaps`, `list_changed_channels`, `get_sync_progress`,
  `get_capabilities`, `get_member` observation and role-name reads, cached
  read-state observation, reply-preview cache reads);
- 10 s for persisting what a request fetched or changed (pages, messages,
  `list_guilds`/`list_channels`/`list_threads`/`read_thread` metadata, search
  hits, `get_member` observation, read-state Gateway observation,
  `record_inbox_state`, `patch_inbox_state`, `record_account_gap`,
  `notification_outbox`, `start_account_sync` exclusions and job creation,
  `cancel_sync`);
- 20 s for caller-driven queries over larger parts of the cache
  (`search_messages`, `get_account_coverage`, `get_read_state` inspection and
  snapshot pages, `start_sync` target selection, `start_account_sync` dry runs)
  and for `get_sync_status`;
- 1 s for the best-effort body-attempt marker.

Best-effort writes behind live answers (`list_guilds`, `read_thread`, search
hits, live message pages of `recent_messages`, `messages_before`,
`messages_after`, `message_context` and refreshing `search_messages`) report an
expired budget in `cache_write` and log it; every other handler returns it as
an error. A background
account sync ranks its due targets on the blocking pool within the remaining
round time. The inbox handlers (`list_mentions`, `list_replies`,
`list_recent_mentions`) have their own budgets, described in the inbox query
contract.

Bounded cache work is cancellable: when a request ends — deadline, timeout or
disconnect — the bounded store handle interrupts its running query through a
SQLite progress handler and makes pending connection, writer-lock and SQLite
file-lock waits give up, so abandoned work neither runs on nor commits writes
later. Every store method reaches SQLite only through these leases (a read
lease or the writer lease), never through the raw writer connection, so no
method — outbox claims and delivery transitions, workflow records and patches,
account exclusions, inventory, gap and job records, observations — can wait
past its limit for a writer another job holds. A bounded writer lease also
installs a commit hook: a commit (an explicit transaction or a single
autocommit statement) attempted after the limit passed or the request was
cancelled is rolled back and fails with `CACHE_DEADLINE_EXCEEDED`, so a caller
that already received a retryable error never leaves behind a claim token or
revision it could not see. An interrupted or refused write is rolled back as a
whole; a write that committed before the limit was observed stays committed. Work outside these
bounded paths — background sync rounds other than target ranking, startup
migration — is not cancelled this way.

The writer lock is handed over to callers that wait for it. A bounded caller
polls for the writer (every 20 ms at most), while an unbounded caller blocks.
A caller that takes the writer, releases it and takes it again at once (a
bulk write of many short transactions, such as the Gateway session's READY
flush) would otherwise win almost every time, and a bounded waiter, such as
the IDENTIFY ledger with its 4 s bound, would give up as `CACHE_BUSY`. So a
caller about to take the writer while another one waits for it first lets
the waiter go: it pauses for two poll intervals (40 ms). A caller with less
than that left does not pause; it tries the writer at once, so it never
sleeps out its limit. Waiters count whether they poll (bounded) or block in
the lock (unbounded, such as the IDENTIFY ledger's ready, stable, hold and
release writes). A caller that does not wait (`try` reads) never pauses.

- `CACHE_BUSY` (retryable): no read connection or writer lock became free
  within the budget, or SQLite lock contention outlasted it (bounded leases cap
  `busy_timeout` at the remaining time).
- `CACHE_DEADLINE_EXCEEDED` (retryable): a query was interrupted at its
  deadline or because its request was cancelled, or the budget had already
  expired when the work would have started.

`get_sync_status` no longer scans all message JSON unboundedly. The pending
metadata count runs in 5,000-message keyset chunks per channel within a 3 s
share of the status budget, in the same read snapshot as the other counts. `messages_requiring_refetch` is exact when
`checks_truncated` is false; otherwise it is a lower bound over
`metadata_check.messages_checked` messages (`metadata_check` also reports
`channels_checked` and `channels_total`, the number of scoped channels, which is
always listed before the first chunk). Exceeding the overall status budget is an
error, not a truncated result.

## Retained data and unknown metadata

Legacy messages retain their IDs, content, timestamps, and author associations.
`message_json`, `fetched_at`, and channel `last_message_id` remain NULL until
observed from Discord. Migration does not infer `coverage`, sync cursors, or
backfill completeness from message IDs. Existing proven ranges and cursors are
preserved when adopting an unversioned v2 database.

Normalized legacy messages carry `metadata_state: "requires_refetch"`.
Available API metadata carries `metadata_state: "available"` (also the default
when reading previously stored v2 JSON). Invalid cached JSON requires retrieval
as well. Missing mentions or replies on incomplete rows do not mean confirmed
absence.

`list_mentions` and `list_replies` report classified, known-metadata,
requiring-refetch, unresolved-classification, and unverified-scope counts in
`checked`, for the requested time window. They scan retained history and page
an immutable result snapshot with an opaque continuation cursor. Refreshing a recent page does not erase
the unknown status of older retained rows. Missing role membership and unknown
reply authors remain unresolved; successful `roles=[]` is a known empty set.
RFC3339 timestamps are compared as instants, including subseconds and offsets;
both time boundaries are inclusive. Equal bounds are valid, reversed bounds
are rejected. Self-authored messages are not categorically excluded.
Channel discovery includes retained messages even without sync history or a
cached channel listing, but does not establish a complete live inventory.
Guild and channel filters intersect. A known conflicting guild or known DM
fails with `scope_mismatch`; unknown guild associations are not filled from the
search argument and remain unverified. Invalid timestamps return a cache data
error. See [Inbox query contract](inbox-query-contract.md).

`coverage.requested_window` identifies the current query. Its conservative
snowflake bounds include every possible ID in each boundary millisecond.
`checked_ranges` and `uncovered_ranges` are intersections and subtractions of
confirmed ID intervals, labelled `representation: "message_id"`; they do not
fabricate timestamp observations. `cached_history` separately describes
retained whole-cache ranges. A closed requested window can be complete only for
explicit channel scope, full ID interval coverage, and certain metadata,
classification, and guild scope. Open bounds and cached-only channel discovery
cannot be complete. `observation_scope: "cached_observations"` does not certify
current live edits or deletions; `history_complete` remains false.
Each channel's messages, guild association, and coverage evidence are read in
one SQLite read transaction. This consistent per-channel observation does not
freeze other channels, subsequent inbox pages, or Discord itself.
Role-member GET requests and reply-author cache lookups occur outside the
target-message transaction; those classification dependencies can be newer.
Valid timestamps beyond the snowflake horizon are accepted with clamped ID
bounds, disclosed by `requested_id_window.clamped` and per-bound flags. Their
time conditions are retained, and `window_outside_snowflake_horizon` prevents
`complete=true` even when all representable IDs are covered.

`get_sync_status` exposes `schema_version` and the
`messages_requiring_refetch` count (bounded; see `checks_truncated` above). `cached_messages` counts retained rows;
`channels_tracked` and `coverage` describe recorded sync evidence, not every
channel with cached messages. Thus 18,384 cached messages with zero tracked
channels and empty coverage is possible for a legacy cache and is not proof of
data loss.

`list_changed_channels` makes no HTTP requests; it probes stored activity and
sync cursors. Refresh the activity observation with `list_channels` first when
needed. `reason: "never_synced"` means no sync cursor, even for an old channel;
`reason: "newer_activity"` means an observed activity ID exceeds that cursor.
The listing's current retrieval time does not make old activity new. Neither
reason proves edit or deletion detection.
Changed-channel paging filters by guild and uses the last activity ID/channel
ID pair as a cursor, probing one additional row for continuation. Synchronizing
a returned channel does not shift the next page. This is a changing activity
listing, not a frozen snapshot: activity added above the cursor is found by
starting a new scan. `messages_after` keeps its exclusive
Discord boundary and returns `next_after_message_id` (highest returned ID, or
the input on an empty page). A full page sets `has_more=true` conservatively;
the next page may be empty. A message page never replaces Discord's observed
channel `last_message_id` with its own maximum.

## User-authenticated message observation

The `MessageLookup` boundary observes one exact channel/message pair without
writing coverage, history cursors, or deletion tombstones. With user credentials,
`get_message`, `get_message_raw`, `get_attachment`, the focal message in
`message_context`, and reply resolution use `GET /channels/{id}/messages` with
`around={message_id}` and select only the matching ID and channel. Bot
credentials use the direct single-message GET route. Raw retrieval preserves
unknown fields from the selected wire object and reports the actual operation.

An absent target produces structured `message_not_observed`, not a declaration
of deletion. HTTP 403 with Discord code 20002 is `bot_only`; other permission
failures are `forbidden`. Reply views distinguish `resolved`, `deleted`,
`forbidden`, `bot_only`, `not_observed`, `unavailable`, and `unknown`. A missing
`referenced_message` field leaves reference state unknown; explicit null on a
reply establishes a deleted reference and avoids an unnecessary lookup.
Forwarded references do not receive that deleted-reply inference. These wire
semantics follow the [Discord message reference](https://github.com/discord/discord-api-docs/blob/main/developers/resources/message.mdx).
Neither a missing around target nor an unknown-channel response creates a
tombstone or removes retained data. All remote operations remain GET-only.

## Activity and differential-page contracts

`list_channels` returns explicit nullable `last_message_id` and
`last_activity_at`, plus `last_fetched_at`, listing-level `fetched_at`, and
`last_message_id_source` (`discord`, `cache`, or `unknown`). Null activity is
unknown or inapplicable, not proof that a channel is empty. A cached source
indicates retained activity evidence when the fresh channel object lacks it.
Activity time is derived from the message snowflake and describes creation,
not an edit or deletion. The observed activity also feeds
`list_changed_channels` and must agree with its cached channel record.

`messages_after` formally uses `next_after_message_id`, not `next_cursor`.
Pass it as the next call's exclusive `after_message_id`. Results are newest
first and continuation is the maximum observed ID, retaining the input on an
empty page. Page `covered_from`/`covered_to` are minimum/maximum observed
message IDs, or null for an empty page. Nested `coverage.ranges` and
`coverage.gaps` describe recorded observations and unproven intervals between
them; `coverage.has_gaps` reports those gaps. `coverage.complete` remains false.
No internal gap does not prove coverage outside the recorded ranges, and an
empty differential response alone is not a historical completeness certificate.

## Bounded legacy metadata refetch

REST message responses that omit `guild_id` preserve the retained row's guild
context (or the cached channel's guild). Both the SQL column and normalized
message metadata retain it, so refetch does not remove guild search/scan targets.

`start_sync` with `scope: "refetch"` processes retained rows whose metadata is
unknown, including rows with invalid cached JSON. Optional `guild_id` filters
known cached associations; optional `channel_ids` selects explicit targets.
`max_messages` bounds network lookup attempts per job (default 100, range
1..1000). It retrieves exact messages through `MessageLookup`, persists
successful full metadata, and leaves unavailable rows pending. It does not
synthesize empty mentions, infer deletion, advance history cursors, or add
coverage from isolated observations.

`get_sync_progress` reports `attempted`, `refetched`, `remaining`,
`remaining_channels`, `next_refetch_before`, and structured `failures` (also
`channels_failed`).
Remaining is initially unknown and can be null after a cache failure. States
are `running`, `done`, `paused` (attempt bound reached with work pending, or a
retryable cache failure such as `CACHE_BUSY` / `CACHE_DEADLINE_EXCEEDED`),
`done_with_gaps` (unavailable rows remain), or `failed` (non-retryable cache
failure). A retryable cache failure stops the refetch before the next lookup; the
row whose save or policy check failed keeps its `next_refetch_before` cursor, so
continuing with the returned map retries that row. The channel's execution policy
is re-read right before every lookup, and retained rows are scanned in 200-row
chunks that range-seek the per-channel snowflake index, so deep continuation
cursors do not rescan newer rows.
Successful row updates survive restart. Job IDs and live progress are in memory;
restart requires a new `start_sync` with the same target filters. The durable
pending rows form the continuation queue, so already refreshed rows are skipped.
To advance past attempted unavailable rows, pass the returned per-channel
`next_refetch_before` map as `start_sync.refetch_before`. Values are exclusive
message-ID boundaries; they advance only for attempted rows. The client must
retain this map across a daemon restart. Omitting it retries all pending rows
newest first, including earlier failures. Both map keys (channel IDs) and values
must be positive numeric ID strings, and the argument is valid only for
`scope: "refetch"`. Advancing a boundary neither confirms nor deletes skipped
unavailable rows. Their counts remain in `remaining` and `remaining_channels`;
an exhausted selected range with pending rows elsewhere is `done_with_gaps`.
A zero remaining count proves metadata
availability only for retained rows in scope, not complete channel history.

`max_messages` and `refetch_before` exist in the current source. Old client
discovery alone cannot establish whether a deployment exposes them. After
updating, inspect a fresh `tools/list` schema for both properties. Other sync
scopes fetch the latest 50 messages per selected channel; they do not backfill
all history or support a requested time period.

## Parent-scoped thread search

`list_threads` requires a parent `channel_id` and verifies channel kinds
0 (text), 5 (announcement), 15 (forum), or 16 (media). It searches
`GET /channels/{id}/threads/search` in the web client's archived-thread form,
so it lists archived threads for `archived` and `all`; `active`, guild-only
scope, `joined`, and unsupported parent kinds return explicit failures
([REST request shapes](rest-request-shapes.md)). Optional guild scope must match the observed parent.

Every page is 25 threads, returned as `effective_limit`.
Continuation uses a parent/filter-scoped consumed-offset cursor with a maximum
offset of 9975. Cursors now carry the tag `archived_threads`; a `threads:` cursor
from an earlier build counted the old order, so `list_threads` refuses it with
`invalid_cursor`, and a discovery checkpoint holding one restarts that parent at
offset 0. Search results can change between requests; no immutable
snapshot or full history is promised. Permission, bot-only, rate-limit, search
index, and malformed-result failures remain errors rather than empty results.
When the final supported page still reports more upstream results, the page is
returned with `has_more=true`, `next_cursor=null`,
`search_window_exhausted=true`, and the corresponding coverage reason.
Unavailable continuation is not proof that the listing is complete.
Endpoint shape and limits do not establish compatibility with the particular
user credential; live verification is still pending. The route, page limit,
and offset bound follow the [Discord OpenAPI specification](https://github.com/discord/discord-api-spec/blob/main/specs/openapi.json)
entry for `/channels/{channel_id}/threads/search`. That specification is not
evidence of compatibility with a user credential.

## Failures and validation limits

Cache failures use RPC code `-32004`, `error_source: "cache"`, a stable code,
the RPC method as `operation`, and `retryable`. Schema mismatches are
`CACHE_SCHEMA_MISMATCH` and nonretryable; lock contention is `CACHE_BUSY` and
retryable, as is `CACHE_DEADLINE_EXCEEDED` for interrupted or cancelled queries. Startup migration errors identify the database in local diagnostics.
Structured cache data is also in the JSON-RPC `data` field, with the existing
JSON-encoded `message` retained for compatibility with deployed MCP clients.
All dispatched errors use `data.error` with `error_source`, `code`, `operation`,
`retryable`, and `message`. `operation` names the invoked RPC method;
`request_operation` retains external GET context when present. Local argument
errors use `INVALID_PARAMS` from `client`; unexpected daemon failures use
`INTERNAL_ERROR`. MCP transport failures use retryable `DAEMON_UNAVAILABLE` or
`DAEMON_TIMEOUT`; invalid RPC responses use nonretryable `RPC_PROTOCOL_ERROR`.
Discord bad requests remain nonretryable `invalid_request`, and bounded
validation details omit submitted values. A rejected credential (HTTP 401 or
Gateway close 4004) is nonretryable `credential_rejected` from `discord`, with
`credential_rejection` evidence and an operator `action`; calls refused without
being sent report `http_status:null`. A final 401 for a token that a Gateway READY
had already replaced is retryable `credential_superseded`. See "Rejected
credential" in `account-reading-contract.md`.
RPC errors do not expose filesystem paths. Coverage writes fail the request
instead of logging a warning and returning apparent success. Deletion of a
cached message, its FTS row, and its tombstone update is transactional.

Regression tests cover fresh and populated legacy databases, backup/WAL,
rollback, repeated opens, preserved cursors, unknown metadata, known mentions
and replies, changed-channel paging, after boundaries, edits/deletions, and
GET-only mock requests. These are local automated tests, not live Discord
verification. Mock tests additionally exercise user-authenticated around
lookup, exact selection, raw preservation, bot-only versus permissions errors,
deleted-reference null versus absence, bounded metadata refetch, and continuation
from durable pending rows. Live verification of these updated message routes,
user-authenticated threads, raw messages, attachments/events, sync jobs,
positive inbox examples, actual role membership, 429 handling, observed edits
and deletions, restart continuation, and requested-window coverage remains separate from
the local regression suite. No production refetch is performed by these tests.

## Version 3 account-reading state

Version 3 adds account inventory generations, a target ledger with fair scheduling
sequence and alternating historical/incremental directions, durable sync jobs,
immutable inbox snapshots, read-state observations, and explicit local inbox workflow
records. Version 2 databases receive a consistent backup before these additive
changes. Existing messages, FTS rows, coverage intervals and legacy cursors remain
unchanged; migration never manufactures channel discovery or confirmed history.
The current version and its migration history entry are validated on reopen.
Messages, FTS, observed coverage, and account target checkpoints for each account
sync page commit in one transaction. Saving a page also caches the threads its
starter messages announce and adds them beside their parent in each ledger that
holds the parent, without touching an existing target's checkpoint. Targets whose
`increment_after` came from the earlier oldest-first walk (`after=0`) keep paging
forward with `after=` that message until they reach the present; coverage stays
contiguous. On restart pending/running account jobs are
marked interrupted; starting another account round uses their persisted target
checkpoints. Snapshot and workflow records survive restart. Snapshot retention is
currently unbounded and must be considered when sizing the local cache.

## Version 4 observation and delivery state

Version 4 separates channel metadata acquisition from body attempts and successful
body observations. Metadata timestamps are never copied into a body-success field.
Existing rows without evidence remain unknown. A successful empty body page can
record body success without inventing a message cursor or complete history.
Account failure gaps preserve their original successful cursor and remain distinct
from later successes or caller-reported execution restrictions.

The upgrade also adds a workflow revision column, defaulting retained workflow rows
to revision 1, and a durable notification outbox. A missing workflow has revision 0.
Existing full-replacement writes retain their replacement semantics and increment
the revision. Partial writes distinguish omitted fields, explicit null, and values;
they commit only when expected_version matches the current revision. The workflow
JSON remains compatible with existing readers.

Outbox identity includes account, channel, message, material version, and notification
kind. Claims and workflow eligibility checks use IMMEDIATE transactions, including
between independent database connections. Each claim receives a fresh opaque token.
A claim that expires before delivery starts may be reclaimed. A delivery that starts
and then loses its worker becomes ambiguous_delivery when its expired claim is
inspected, and cannot be claimed again. External receipt import can reconcile that
state; repeated import of the same receipt preserves the first delivery observation.
An explicit not_sent result allows retry only when the caller has evidence that no
external delivery occurred. The reader does not send notifications itself.

available_at preserves quiet-hours deferral across restart. Claim and delivery-start
operations recheck the latest workflow revision, completion, snooze, and prior
notification state. Material-change renotification is an explicit caller policy;
the caller must supply a stable material version and avoid changing it for minor
edits. A completed workflow remains ineligible even for material changes. There is
no unconditional exactly-once guarantee across an external service.

Schema validation, backup, rollback, and preservation of existing message, cursor,
and snapshot state continue to apply. No upgrade deletes or resets the database.
Local migration and reopen fixtures are separate from production runtime checks;
this implementation session has not upgraded a production database.

Outbox queue inspection uses bounded live row-ID keyset pages. Its default view
excludes delivered history, while an explicit status filter can inspect that
history separately. Continuation binds account and filter in the RPC adapter.
Concurrent status changes can alter membership; restart the inspection round to
find entries whose membership changed behind the cursor. Database rebuild or row-ID
renumbering maintenance also requires a new round. This queue cursor is not an
immutable delivery or workflow snapshot.

Inbox delivery evidence can aggregate outbox states across all retained material
versions and notification kinds for the exact account/channel/message. It exposes
counts and the latest historical delivery observation without receipts or claim
tokens. A prior delivered or imported item is labelled prior_delivery_recorded;
current-material delivery remains unknown unless that material version is supplied
and checked separately. No local record is proof that other notification paths have
not delivered the item. Latest-time ordering uses SQLite datetime precision and
discloses that basis.

Each outbox write advances a local entry revision. Revalidation/rescheduling is an
explicit queued-only operation requiring both expected_entry_version and the
current expected_workflow_version. It updates available_at and the workflow
reference under one IMMEDIATE transaction while preserving the material key and
renotification policy. This lets a caller clear a snooze, reread current versions,
and explicitly revalidate the same queued candidate. Stale writers conflict;
claimed, sending, ambiguous, and delivered entries cannot be revalidated or reset.
Existing retained JSON without a revision starts at revision 1 when loaded.


## Version 5 resumable discovery

Version 5 adds account- and scope-bound discovery checkpoints. Remaining guild
pages, channel discovery and thread parents can survive bounded rounds and database
reopening. It preserves version-4 body timestamps, workflow revisions, gaps, member
observations and notification records. Checkpoint JSON never contains credentials.

The checkpoint table is also a generic per-account JSON store. Later state uses
new keys in it instead of new columns, so it needs no version bump:

- `interactive-dm-list-v1`: the retained `list_dms` answer.
- `activity-checked-v1`: per target, the known activity a page reaching the newest
  message looked for (`{"checked": {channel_id: message_id}}`), used by the
  priority lane.

Inventory checkpoints gained `started_at` and `listing_retry` (the failed guild or
DM listings waiting to be retried, with the time of the last failure), both
optional. A checkpoint written before them reads as "start unknown" with no
retry waiting: a completed cycle counts from `completed_at`, and an unfinished
one starts over once.

An `activity-checked-v1` value that cannot be read is treated as empty and
rewritten by the next page that records a check; no repair step is needed.

## Version 7 discovery block repair

Before version 7, an HTTP 401 during discovery was recorded as a permanent resource
block in `account_discovery_checkpoints.state_json.blocked`. A rejected credential
could therefore leave guild inventory, DM inventory, guild and channel discovery
blocked for good after the token was replaced.

Version 7 changes no table. In the same migration transaction, after the backup, it
removes every `blocked` key that does not start with `thread_parent:` from every
discovery checkpoint. A later discovery cycle checks those resources again and
blocks them only if Discord returns a resource-scoped denial (403 with code 50001,
50013 or 20002). Checkpoints whose JSON cannot be parsed are left unchanged. The
number of released keys is logged once at `INFO`.

Thread-parent blocks are kept. Most are genuine denials, and releasing them would
re-check thousands of parents at once. To release them too, stop the daemon, take a
backup, and run:

```sql
UPDATE account_discovery_checkpoints
SET state_json = json_set(state_json, '$.blocked', json('[]'))
WHERE json_valid(state_json);
```

This clears every discovery block, so the next cycles re-check every blocked
thread parent.

Operational notes:

- **No rollback without the backup.** Version 7 only changes data, but an older
  binary refuses a version 7 database (unsupported `user_version`). To roll back,
  restore the backup taken by this upgrade.
- **Backup size.** Each upgrade writes a full-size backup beside the database;
  allow the disk space, and remove old backups by hand once they are no longer
  needed.
- **Released keys are retried with the next cycle.** Blocked tasks were dropped
  from the pending queue when they were blocked. A released key is therefore
  checked again only when the current discovery cycle completes and a new one is
  seeded, at the earliest one inventory refresh interval after the cycle started
  (`DISCORD_INVENTORY_REFRESH_INTERVAL`, default 24 hours; fifteen minutes
  before the traffic policy), or one hour when its guild or DM listing failed.
- **Stale counts until then.** The inventory summary's
  `blocked_discovery_resources` keeps the old count until the next discovery run
  finishes.

### Targets frozen by a 403 without a resource code

Before version 7, any HTTP 403 suspended an account target
(`account_targets.history_status='blocked'`), including a 403 without a
resource-scoped Discord code, such as a proxy or anti-abuse refusal. Version 7
changes the rule for new failures but does not repair such targets: whether
any exist in a given database has not been checked. To release them, stop the
daemon, take a backup, and run:

```sql
UPDATE account_targets
SET history_status = 'unfetched', next_check_at = NULL
WHERE history_status = 'blocked'
  AND json_valid(last_error_json)
  AND json_extract(last_error_json, '$.http_status') = 403
  AND COALESCE(json_extract(last_error_json, '$.discord_code'), 0)
      NOT IN (50001, 50013, 20002);
```

The status a target had before it was blocked was not kept, so this sets the
default `unfetched`; its cursors are unchanged. Targets blocked by a 404, a
`not_found` or `bot_only` code, or a resource-scoped 403 stay blocked. The
statement is not part of the automated test suite.

## Version 8 persistent Gateway state

Version 8 adds five tables for the persistent Gateway session
([persistent-gateway.md](persistent-gateway.md)). It changes no existing table
and no existing row.

| Table | Holds | Written by |
|---|---|---|
| `gateway_identifies(identified_at, ready, stable, waived)` | one row per IDENTIFY admitted (removed again if op 2 was certainly not sent); `ready` once its session's first heartbeat ACK after READY arrived, on the READY's connection or after RESUMED on a resumed one (at READY when READY carries a required action; before 2026-12-13, at READY); `stable` once the session lasted long enough to count as healthy; `waived` once an operator waived it for the two-without-READY rule | the session, before every IDENTIFY; the rolling 24-hour cap (6) and the spacing count every row, the two-without-READY rule skips waived rows. `gateway-holds clear --hold identify_without_ready` marks `waived` the rows of the last 24 h after the newest READY one that never reached READY, and keeps them |
| `gateway_holds(hold, token_fingerprint, recorded_at)` | `credential_rejected` (a 4004 or another credential rejection; the secret-file token's 16-hex-digit SHA-256 prefix is kept for information, never the token) and `required_action` (Discord requires an action of the account; it also pauses background rounds). Either blocks every IDENTIFY in any mode, with any token, until an operator clears it; no READY clears it | the persistent session and the `on_demand` one-shot; read at every IDENTIFY admission and at startup. List and clear them with `discord-reader-daemon gateway-holds list` / `clear --hold …` while the daemon is stopped ([persistent-gateway.md](persistent-gateway.md) §9) |
| `gateway_read_states(account_user_id, channel_id, observed_at, row_json)` | the read-state rows that changed since the retained observation was saved, one per channel | the cache writer, at most once a minute; a newer observation deletes the rows it supersedes |
| `gateway_sessions(account_user_id, record_json, updated_at)` | the last session record per account: `last_live_at`, state, `session_started_at`, `identifies_last_24h`, `required_action_present` | the cache writer, on state changes, every 10 minutes and at shutdown |
| `gateway_channel_activity(account_user_id, channel_id, last_message_id, observed_at)` | the newest message id the session saw per channel, raise-only | the cache writer, from message events |

- **Upgrading from version 7** runs the usual steps: the full `VACUUM INTO`
  backup, then one transaction that creates the five tables and records
  version 8. The version 7 discovery block repair does not run again;
  thread-parent blocks and any other blocks stay as they are. A database older
  than version 7 gets both changes in the same transaction.
- **Backup cost.** The backup is a full copy of the database, written beside
  it before the migration. For the production cache (about 30 GB) that means
  about 30 GB of free space on the same file system and the time to write it,
  during which the daemon does not answer. Check `df` before deploying.
- **No rollback without the backup.** An older binary refuses a version 8
  database (unsupported `user_version`). To roll back, restore the backup
  taken by this upgrade; data cached since then is lost. Editing a version 8
  database back to version 7 by hand (`PRAGMA user_version=7`) is not
  supported. A version 7 binary would accept it, since it validates only its
  own objects and the version 7 history row exists, but upgrading again
  later fails: recording version 8 in `schema_migrations` a second time
  violates its primary key. No such path is tested.
- **`waived` was added inside version 8.** Version 8 was not released before
  the column was added, so it keeps its number. A database created by an
  earlier version 8 build lacks `gateway_identifies.waived` and is refused at
  open as an incompatible schema; restore the version 7 backup taken by that
  build and upgrade again.
- **The session lock.** In `persistent` mode the daemon holds an exclusive
  transaction on a sidecar SQLite file, `<database>.gateway-session.lock`, so
  that only one process per database runs a Gateway session. The file is
  empty and may stay; the OS releases the lock when the process exits.
- **The tables are written only in `persistent` mode** (`DISCORD_GATEWAY_OBSERVATION`).
  In the other modes they stay empty, and the priority lane reads an empty
  `gateway_channel_activity` as no session activity.
