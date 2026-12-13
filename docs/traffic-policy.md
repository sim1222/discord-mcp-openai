# Traffic policy: what the daemon asks Discord for by itself

[`daemon-request-behavior.md`](daemon-request-behavior.md) measured where
the daemon's Discord traffic came from. Almost all of it was the
`start_account_sync` discovery crawl: every scheduled run paged
`GET /channels/{id}/threads/search` across about 11,000 parent channels and
sent a `GET /channels/{id}` before every page (§3.2, §5.2 there). Inventory
listings and `/users/@me` were also read more often than needed.

The traffic policy limits what the daemon starts by itself. Tools a caller
asks for explicitly, such as `list_threads`, `list_channels` or
`get_message_events`, still work on demand.

## Settings

| Variable | Values | Default | Effect |
|---|---|---|---|
| `DISCORD_THREAD_DISCOVERY` | `off`, `on` | `off` | Whether account discovery crawls thread search (below) |
| `DISCORD_INVENTORY_REFRESH_INTERVAL` | `<n>[s\|m\|h\|d]`, plain `<n>` is seconds, 1 s to 365 d | `24h` | How long inventory read from Discord answers from the cache |
| `DISCORD_MENTIONS_INBOX` | `off`, `on` | `on` | Whether `start_account_sync` reads the mentions inbox before its round (see "Mentions inbox") |

The variables are parsed like the other daemon settings. An empty value
means unset, and values are case-insensitive. An invalid value fails startup
with an error that names the variable.

**An interval shorter than one cycle never completes one.** A cycle that has
not finished one interval after it started starts over (see "Unfinished
cycles"). The default cycle is about 138 requests, 33 per round: about 5
rounds, so about 2.5 hours at a 30-minute schedule. With an interval below
that, such as `1h`, later guilds are never listed and the inventory never
becomes fresh. Keep the interval well above the cycle time.

- The startup log records `thread_discovery`, `mentions_inbox` and
  `inventory_refresh_interval_secs`.
- `get_capabilities` reports them as
  `traffic_policy: {thread_discovery, mentions_inbox, inventory_refresh_interval_seconds, request_budget}`
  (since tool contract revision 11; `mentions_inbox` and `request_budget`
  since revision 13).
- `TrafficPolicy::default()` has the mentions inbox `off`, so tests and
  embedders opt in; the daemon binary turns it `on` unless the variable says
  `off`.
- `main.rs` builds the `TrafficPolicy` and hands it to
  `DaemonApi::with_traffic_policy`. The API builds each account-sync job's
  options under it (`rpc::account_sync_options(params, policy)`), so a job
  carries the policy in `AccountSyncOptions::traffic`; there is no global and
  no default that a later step overwrites.

### Ceilings on caller budgets

`TrafficPolicy` also holds two fixed ceilings that no caller can exceed:

| Budget | Default | Ceiling |
|---|---|---|
| `max_targets` | 10 | 25 |
| `max_discovery_http_requests` | 100 | 100 |

- A larger caller value is lowered to the ceiling without an error. The RPC
  still rejects values outside its own contract (for example
  `max_targets > 1000`).
- The lowering is reported. The `start_account_sync` answer, the dry-run
  preview, the job progress and the final report all carry
  `budgets: {max_targets, max_discovery_http_requests, ..., clamped: [...]}`.
  Each `clamped` entry is
  `{"budget": "max_targets", "requested": 50, "effective": 25}`.
- `get_capabilities` publishes the ceilings under
  `methods.start_account_sync.ceilings`.
- The ceilings are constants, not settings.

## Request budget

Every REST request the daemon sends goes through one budget, whoever asks:
tool calls, account rounds, `start_sync` and refetch jobs alike. It is a
constant (`REQUEST_BUDGET` in `main.rs`), not a setting:

| | Value | Web-client comparison |
|---|---|---|
| Burst after a quiet period | 10 requests | Opening the app or a few channels in a row |
| Sustained rate | 15 a minute (one every 4 s) | A person switching channels every few seconds |
| Hourly allowance | 180 sustained | About 3 a minute averaged over the hour; the web client's idle usage is about 5 GETs a minute, with gaps ([mcp-to-discord-traffic.md](mcp-to-discord-traffic.md) §3) |
| Left to tool calls | 3 of the burst, 30 of the hour | Background jobs never take these |

Both buckets start full, so the true bounds are:

- at most about 25 requests in any one minute (the burst plus a minute of
  refill);
- at most about 360 in any one hour (the full allowance plus an hour of
  refill), which only the first hour after a quiet spell can reach;
- 180 an hour sustained.

The test `the_daemon_rates_bound_any_minute_and_any_hour` checks these. The
budget counts attempts, so a client retry after a 429 takes a token too. A
retry the budget refuses ends the request with Discord's 429
(`code: "rate_limited"`, `retry_after_ms` = when the budget would admit the
retry): a request was sent. `bridge_rate_limited` always means nothing was.

The reserves keep a floor of tokens for tool calls, not a share of the
refill. Background work alone can therefore reach the daemon-wide figures:
about 330 requests in the first hour after a quiet one, then 180 an hour.
Tool calls still find at least 3 tokens. The test
`background_work_alone_can_reach_the_daemon_bounds` checks this.

- **Tool calls** (interactive) wait for their slot when it comes within
  their wait budget (10 s). Past that they are refused at once, before
  anything is sent:
  - a read that has a cached answer returns it, marked `source: "cache"`,
    `stale: true`, `fallback_reason: "bridge_rate_limited"` and
    `retry_after_ms`;
  - other calls fail with `error_source: "rate_limit"`,
    `code: "bridge_rate_limited"`, `retryable: true` and `retry_after_ms`.
- **Background jobs** take a token only while more than the reserve is left,
  and wait up to their own wait budget (60 s). Past that the job pauses and
  blames nothing:
  - an account round stops with `status: "paused"` and
    `pause_reason: {code: "bridge_rate_limited", retry_after_ms}`. The
    target stays due, with no `last_error` and no gap. The round asks the
    budget before it records an attempt, so a target whose page would be
    refused keeps its place in the fair lane;
  - discovery puts the task back first in line, records the refusal in
    `budget_blocked`, and stops;
  - `start_sync` and refetch jobs end `paused` with `pause_reason`. No
    channel or row is listed as failed, and refetch keeps its cursor.
- **Identical requests in flight at once** (same priority, path and query)
  send one request and share its answer.
- `get_capabilities` reports the budget under
  `traffic_policy.request_budget`: `{enabled, burst, per_minute, per_hour,
  background_burst_reserve, background_hour_reserve, available_now:
  {interactive, background}, over_budget}`. A refused identity read appears
  as `identity_error: {code: "bridge_rate_limited", ...}` rather than failing
  the call.
- The startup log records `request_budget_burst`,
  `request_budget_per_minute` and `request_budget_per_hour`.
  `get_sync_status.metrics` counts `budget_refusals`, `budget_waits`,
  `budget_wait_ms` and `coalesced`.

A scheduled round fits well inside the budget: the largest one (33
discovery requests and 10 targets, see "Request estimate per scheduled run")
takes the 7 background burst tokens at once and the rest at 15 a minute,
about 2.5 minutes. With `max_duration_seconds: 60` (the default) such a round
pauses, and the next round continues from its checkpoint.

## Thread discovery

**`off` (default):**

- Account discovery never enqueues a `Threads` task. Explicit `channel_ids`
  read each channel's metadata (from the cache when known) and search no
  threads.
- A persisted cycle that still has `Threads` tasks pending, for example one
  started with `on` or by an older build, starts over from the guild list.
  Finishing it without those pages would stamp a fresh `completed_at` on
  listings that may be days old, and the refresh gate would then skip the
  inventory for a whole interval. The restart keeps retained failures and
  blocks, and costs one inventory cycle.
- Thread targets already in the ledger stay targets. Most are public
  threads no round attempted, forum and media posts included (they are
  type 11 threads), so they are unfollowed threads outside the fair lane:
  the message round reads one only when a mention or other activity marks
  it, when `channel_ids` names it, or in a priority turn no other target
  takes (see "Fair lane, now").
- New thread targets still arrive without the crawl. Unless READY shows the
  account following one, a new public thread is unfollowed too:
  - **Gateway READY** (when `DISCORD_GATEWAY_OBSERVATION` is `on_demand` or
    `persistent`) lists the active threads it sees. The persistent session
    also enrolls threads it learns of from `THREAD_CREATE` and
    `THREAD_LIST_SYNC`.
  - **Starter messages.** A saved history page whose message started a
    thread carries the thread object. Saving the page caches the thread and
    enrolls it beside its parent (`started_threads.rs`, since `3b395f9`).
    This includes archived threads, and works with the Gateway disabled.
- `list_threads` and `read_thread` keep working for one channel or thread on
  request.

**`on`:** discovery queues a thread-search crawl for every text,
announcement, forum and media channel it lists, as it did before. One page
is now one request, because the parent channel metadata comes from the
cache (next section). Most threads the crawl finds, forum and media posts
above all, stay out of the rounds' fair lane: a thread it finds is
unfollowed unless READY shows the account following it, so the message
round reads it only when a mention or other activity marks it, when
`channel_ids` names it, or in a priority turn no other target takes.

A cycle that has not finished one interval after it started starts over
(see "Unfinished cycles" below). The default discovery budget allows 33
requests per round. With a 30-minute schedule that is about 1,600 requests a
day, spent mostly on threads the rounds leave out of the fair lane. A crawl
that needs more than that within one interval therefore never reaches its
last parents: each day it starts over from the guild list. Use
`on` only for short crawls, or with a longer interval.

The switch is deliberately not the scope's `include_threads`. That flag is
part of the discovery scope key and filters thread targets out of the round.
The switch only decides whether discovery crawls for new threads.

## Mentions inbox

With the Gateway disabled, nothing tells the daemon where the account was
mentioned. A mention in a thread or in a channel the round has not read for
months stayed out of the cache
([mcp-to-discord-traffic.md](mcp-to-discord-traffic.md) §5). Before its round,
`start_account_sync` now reads the account's mentions inbox. A mention
anywhere then reaches the cache within one round.

**What is sent.** It is the notification inbox's own request. In web build
692354 that is `fetchRecentMentions`, module 378939, read statically:

```text
GET /api/v9/users/@me/mentions?limit=25&roles=true&everyone=true&feature=notifications-inbox
GET /api/v9/users/@me/mentions?before={oldest mention read}&limit=25&roles=true&everyone=true&feature=notifications-inbox
```

- The keys and their order are the web client's. The web client also passes
  `guild_id: null`, which its HTTP layer drops (`web@989250`), so neither
  client sends it.
- `roles` and `everyone` are the inbox filter's defaults (`true`).
- The request runs at background priority and goes through the request
  budget. When the budget would refuse the page, the poll reports `paused`
  and sends nothing. The interval is then not spent.

**When.**

- A poll runs at most once per 25 minutes per account
  (`MentionsInboxPolicy::interval`), counted from the last poll that sent a
  request. On a 30-minute schedule that is once per round. A job that
  starts sooner reports `status: "skipped"`.
- The web client preloads the inbox's first page once per Gateway connection
  (module 226459: `hasPreloaded`, auto-load, throttled to 5 s). It drops the
  mentions it holds at `CONNECTION_OPEN`.
- While connected, the web client does not poll the endpoint, because new
  mentions arrive over the Gateway. The daemon's cadence is therefore that
  of **a person reopening the app about twice an hour**, not that of a
  client left open.
- There is no poll in these cases:
  - a dry run;
  - a bot token (bots have no inbox);
  - a job scoped by `guild_ids` or `channel_ids`, which reads only what the
    caller named;
  - `DISCORD_MENTIONS_INBOX=off`.
- The poll counts against the job's `max_duration_seconds`. If the deadline
  passes during the poll, the poll stops and the job pauses, as it does
  wherever the deadline finds it.

**How far.**

- The first poll reads one page: the newest 25 mentions.
- A later poll reads newest first and stops at whichever comes first:
  - the first mention an earlier poll already held (the mark);
  - a short page;
  - 4 pages (100 mentions).
- Pages are 1.5 s apart, the inbox's scroll throttle.
- A poll that reaches 4 pages reports `page_cap_reached`. Its coverage
  restarts at the oldest mention it read. Mentions between that one and the
  old mark are not read.
- A poll that fails before it reaches the mark (`status: "partial"`) keeps
  what it read but leaves the mark where it was. The next poll reads down to
  the mark again.
- The interval counts from the last poll that sent a request. The poll
  writes the time before it sends, so a poll cut off by the job's deadline,
  a crash or a restart has spent it. A page the budget refuses unsent gives
  it back. A 429 whose retry the budget refuses does not, because a request
  went out.
- After a clock is set back, a last poll that looks up to one interval
  ahead still counts as recent. A time further ahead cannot be the last
  poll's, and the next job polls.

**What it saves.**

- New mentions, those above the mark, are saved as messages, channel by
  channel.
- Each channel's activity is raised to its newest mention, of any kind.
  The newest one addressed to the account itself, a direct mention or a
  reply to it, is recorded as unread (`mentioned-v1`, see "Mentions
  first"). The round then reads one page of that channel before any other
  target, in the same round, because the poll runs first ("Mentions, before
  both lanes"). A channel with only role, `@everyone` or `@here` mentions
  is read as ordinary unseen activity.
- A channel the cache does not know, typically a thread, is looked up
  through `ChannelDirectory` (`GET /channels/{id}`, background priority).
  The channel is then enrolled as an account target.
- A channel the cache holds but the ledger lacks (a thread `list_threads` or
  `get_channel` cached) is enrolled from the cache, without a request. A
  cached thread without its parent is neither looked up nor enrolled: its
  activity is only raised. Only a channel the cache lacks is looked up,
  which is also how its scope becomes known while any exclusion is on
  record; not one an exclusion, gap or block on it or a known ancestor
  already withholds, since the save would withhold its mentions whatever
  the lookup returned.
- At most 5 channels are looked up per poll. Channels with a message
  addressed to the account (a direct mention or a reply to it) go first,
  then the others; within each group, the newest mention first. So a newer
  `@everyone` in another unknown thread cannot push a direct mention past
  the cap. A lookup past the cap, or one the budget refuses, waits for the
  next poll. The mark stays below the waiting mentions, so the next
  poll reads them again.
- Mentions in excluded guilds and channels (`account_exclusions`) are never
  saved, nor are mentions in channels the execution policy withholds. Both
  are counted in `withheld`.
  - The channel's own guild and parent decide, because a message may omit
    its guild.
  - A looked-up or cached channel in an excluded guild, or under an excluded
    parent, is not enrolled.
  - While any exclusion is on record, a channel whose scope is unknown is
    withheld. When its lookup failed retryably (a 5xx or a timeout), its
    mentions wait for the next poll instead, and the mark stays below them.
    A lookup that keeps failing so keeps each poll reading down to them,
    still at most 4 pages. A lookup that fails for good withholds them.
- A saved mention leaves the channel's checkpoint and coverage as they were.
  The round and `list_changed_channels` still see the messages between the
  last page read and the mention as unread.
- A rejected credential stops the job, as any other round request does. Any
  other failure goes into the report, and the round still runs.

**Reports.**

- The job's progress has `mentions_inbox`, with these fields:
  - `status`: `done`, `partial`, `skipped`, `paused` or `failed`;
  - `pages`, `mentions_new`, `stored`, `withheld` and `deferred`;
  - `channels_marked`, `channels_enrolled`, `channel_lookups` and
    `unresolved_channels`. `channels_marked` counts the channels whose
    activity the poll raised, whatever the kind of mention, not the ones
    it gave a lead;
  - `reached_held_mark`, `page_cap_reached`, `newest_id`,
    `covered_from_id` and `error`.
- The log line `mentions inbox polled` carries the counts. It names no
  channel and no content.
- **A guard on the payload.** Whether Discord sends `mentions` on this
  route is not verified: the parser reads an absent field as an empty list,
  so no direct mention would lead. A page whose messages all lack the field
  (absent, not an empty array) makes the poll log one warning, `mentions
  inbox pages without a mentions field`, at `WARN`, once per poll, with
  `pages`, `pages_without_mentions_field` and
  `messages_without_mentions_field` only: no id, no content. The first live
  poll shows whether the route sends the field.
- `list_recent_mentions` and `list_mentions` return `mentions_inbox`, with
  these fields:
  - `enabled`, `source`, `interval_seconds` and `polled_by`;
  - `last_attempt_at`, `last_success_at` and `newest_mention_id`;
  - `covered_from_id`, `covers_oldest`, `last_status` and `includes`.

  A mention newer than `newest_mention_id` may not be in the cache yet. In
  `list_recent_mentions`, the object counts toward the 12 KiB limit.
- `get_capabilities` reports `traffic_policy.mentions_inbox`. It also sets
  `mentions_inbox_polled` on `list_mentions` and `list_recent_mentions`.
- The poll's state is kept per account in the store
  (`mentions_inbox_state`, key `mentions-inbox-v1`).

## Channel metadata

Before, `GET /channels/{id}` was sent:

- before every thread-search page in discovery;
- for every explicit `channel_ids` discovery target;
- before every `list_threads` page;
- by every `read_thread` call.

`ChannelDirectory` (`channel_metadata.rs`) now answers all of these. It
works in this order:

1. **Cache.** It answers from the `channels` table when the row has a known
   channel type (`Store::cached_channel`).
2. **Remembered refusal.** A recent refusal of this id (step 4) is answered
   again without a request.
3. **Fetch.** Otherwise it sends one `GET /channels/{id}` and writes a
   successful answer to the cache.
   - Lookups of one id take turns, and the cache is checked again after
     waiting. Concurrent callers for the same id therefore send one request.
   - Lookups of different ids never wait for each other. The turn is per id,
     and the map of turns is locked only to find or drop an entry, never
     across a request.
   - A success lives only in the cache. If the cache write failed, the next
     lookup fetches and saves the channel again; nothing in memory hides the
     missing row.
4. **Remembering refusals.** Only Discord refusing this channel is
   remembered:
   - a resource-scoped code (50001, 50013 or 20002), or
   - `404` with code 10003 (Unknown Channel).

   It is remembered for one inventory refresh interval, for at most 4,096
   ids; past that the oldest is forgotten first. A `403` without a code (for
   example from a proxy), a credential failure and any retryable failure are
   not remembered, so the next call asks again.

An answer for a different channel id, or one without a `type`, is rejected
as an invalid response and is not remembered.

`search_server_side` resolves an unknown channel's guild through the same
directory (since `3b395f9` it sent its own `GET /channels/{id}`).

## Inventory refresh interval

Inventory means three listings:

- `GET /users/@me/guilds`
- `GET /guilds/{id}/channels`
- `GET /users/@me/channels`

Each subsection below covers one way the daemon reads or skips this
inventory.

### `start_account_sync`

`refresh_inventory=true` runs discovery only when the last discovery cycle
for the same scope is no longer fresh. The scope is the checkpoint's scope
key, so the bound is one cycle per interval **per scope key**: changing an
exclusion, or another caller passing a different scope, starts a cycle of
its own (review item S6).

- **Freshness counts from the cycle's start** (`started_at` in the
  checkpoint). A cycle that took several rounds is no fresher than its first
  listing. A checkpoint saved before `started_at` existed counts from
  `completed_at`.
- **Within the interval:** the round runs on the cached inventory. Its report
  carries the following object; the field is `null` when discovery ran:

  ```json
  "inventory_refresh_skipped": {
    "reason": "refreshed_within_interval",
    "last_refreshed_at": "...",
    "refresh_interval_seconds": 86400
  }
  ```

- **Failed listing.** A cycle whose guild list or DM list failed for good
  (not retryable, for example an invalid response or a `403` without a
  Discord code) still completes, and what it did list stays fresh for the
  whole interval. Only the failed listing is retried, alone, one hour after
  it last failed (or after the interval, if shorter). A listing that keeps
  failing therefore costs one request an hour, not a new cycle. A guild list
  that succeeds on retry then queues the channel lists of the guilds it
  found, so the cycle reopens until they are read.
  - While the retry waits, the skip reason is `listing_retry_pending`, and the
    skip object adds when and what is retried:

    ```json
    "inventory_refresh_skipped": {
      "reason": "listing_retry_pending",
      "last_refreshed_at": "...",
      "refresh_interval_seconds": 86400,
      "listing_retry_at": "...",
      "listing_retry_operations": ["dm_inventory"]
    }
    ```

    `refresh_interval_seconds` stays the whole interval: it is how long the
    listings that succeeded stay fresh.
  - A restart while the retry still waits starts the new cycle without that
    listing and keeps the retry's time, so a restart never asks for it
    sooner.
  - A listing that fails **retryably** (for example a `5xx`) stays queued in
    the unfinished cycle and is tried again in every round, so about twice an
    hour at a 30-minute cadence, until the cycle restarts after one interval.
  - Earlier versions of this rule restarted the whole cycle an hour after it
    started. A cycle of several rounds was then already stale when it
    completed, so it relisted everything, about 138 requests every 2.5 hours
    (review item R1).
- **Unfinished cycles** continue in every round until they complete, within
  each round's discovery budget. A round that ran tasks and stopped at the
  budget reports `inventory_refresh_in_progress: true` at the top of its
  report and in the inventory summary. That is normal progress, not a reason
  to raise the budget. Only a round that could not run a single task records
  a `budget_blocked` entry (`insufficient_discovery_budget` or
  `execution_time_budget_exhausted`).
- **Restart.** A cycle starts over from the guild list, keeping its retained
  failures and blocks (and a listing retry that still waits, as above), when:
  - it completed and is no longer fresh;
  - it is unfinished and started one interval ago or longer, or its start is
    unknown. This covers a task that fails retryably in every round, which
    would otherwise keep the cycle open forever and never refresh the guild
    or DM lists;
  - it still has thread tasks while thread discovery is `off`.

  Before this change a completed cycle restarted after 15 minutes.

**MCP default.** The MCP tool keeps `refresh_inventory=true`. The daemon's
gate already bounds the traffic to one cycle per interval. A default of
`false` would leave scheduled callers with no routine path that ever
refreshes the inventory.

### Coverage

`inventory_stale` in coverage and status reports now means older than the
interval. It used to mean older than 15 minutes.

### `list_dms`

`list_dms` answers from the retained DM list when the last list read from
Discord is younger than the interval.

- **Marking:** the answer carries `source: "cache"`,
  `cache_reason: "within_inventory_refresh_interval"` and
  `refresh_interval_seconds`.
- **Activity:** a DM's `last_message_id` is raised to a newer one in the
  `channels` table, never lowered. With the Gateway on, READY keeps that
  table current; the persistent session keeps it current with every message
  event. With `DISCORD_GATEWAY_OBSERVATION=disabled`, only the
  inventory refresh, live DM reads and message rounds update it.
- **Persistent session:** while the session is live, `list_dms` answers from
  it and sends nothing; a new DM appears with its first event. See
  [persistent-gateway.md](persistent-gateway.md) §6.3.
- **New DM channels:** a Gateway READY observation made after the list was
  retained that holds a DM or group DM the list lacks sends `list_dms` to
  Discord. An observation made before the list proves nothing (the DM may
  have been closed since).
  - **With the Gateway disabled** there is no such observation. A DM channel
    opened after the list was retained appears only once the list is read
    again: when it is older than the interval, or when the inventory refresh
    reads the DM list. The refresh writes the same retained list.
- **Empty list:** a list observed to be empty counts as observed.
- **When Discord is asked:** a list that was never observed, one older than
  the interval, or one a later observation contradicts is read live and
  retained again.

### `get_me`

`get_me` asks for `GET /users/@me` once per process. The answer is shared
with `get_capabilities` and every tool that needs the account id; later
calls answer from memory.

### `get_member`

The own-member answer is served from `member_observations` while its last
observation is younger than the interval. No request is sent.

- **What the cached answer keeps:** only roles are retained. It carries
  `nick: null`, `joined_at: null`, `unretained_fields: ["nick", "joined_at"]`,
  `source: "cache"` and `observed_at`.
- **When Discord is asked:** a stale or missing observation sends
  `GET /users/@me/guilds/{id}/member` and retains the answer.

## What can still reach each endpoint

| Endpoint | Sent by |
|---|---|
| `GET /users/@me` | Once per process: the first tool that needs the identity |
| `GET /users/@me/guilds` | Discovery, at most one cycle per interval; `list_guilds` on every call |
| `GET /guilds/{id}/channels` | Discovery, at most one cycle per interval; `list_channels` on every call |
| `GET /users/@me/channels` | Discovery, at most one cycle per interval; `list_dms` when its cache is stale or was never observed |
| `GET /users/@me/guilds/{id}/member` | `get_member` only, when the own-member observation is stale or missing |
| `GET /channels/{id}/messages/{id}/events` | `get_message_events` only. No routine path or background job calls it |
| `GET /channels/{id}` | `ChannelDirectory`, for an unknown id: once while the cache keeps the answer; a refusal is asked again after one interval |
| `GET /channels/{id}/threads/search` | `list_threads` on request; discovery only with `DISCORD_THREAD_DISCOVERY=on` |
| `GET /channels/{id}/messages` | The message round (below), `start_sync` and the live message tools |
| `GET /users/@me/mentions` | The mentions inbox poll before an account round: at most one poll per 25 min, 1 page typical, at most 4 |

`list_guilds` and `list_channels` remain live reads. They are explicit
tools, not part of the routine account round.

## Message round: activity check and budgets

The round reads the due targets with an unread mention first, then picks
due targets from two alternating lanes (`Store::due_account_schedule`).

**Priority lane, before:** targets not attempted in the last 15 minutes came
first, then DMs, then the newest known activity
(`COALESCE(channels.last_message_id, channel_sync.last_message_id)`). A
target with nothing new could still lead the lane, because it was recently
active or was a DM.

**Mentions, before both lanes (since the owner's decision of
2026-12-13).** A due target with an **unread mention** is drawn before
either lane's turn, a DM or group DM included: mentioned DMs first, then
newest known activity first. An unread mention is the newest message
addressed to the account itself that the mentions inbox poll saved in the
target, while it is newer than both the newest message held and the checked
activity (below), and no round has read a page of the target since. It makes
the target unseen even when its known activity does not.

- Each mention read counts as a priority turn. The fair lane then takes the
  turns it missed, and the lanes alternate again from the round's leader.
  A default round (`max_targets=10`) with 3 mentions and 2 active DMs due
  reads the 3 mentions as its first 3 targets, then 3 fair targets, then
  the lanes alternate: the fair lane still gets 5 turns, at either parity.
- **When the mentions outnumber the priority lane's share** of a round of
  `n = max_targets` targets (ceil(n/2) when the priority lane leads,
  floor(n/2) when the fair lane leads: 5 of a default round, 13 or 12 at
  the ceiling of 25), they take fair turns too, up to `max_targets`, and
  the fair lane gets the turns they leave: 3 with 7 mentions, none with 10
  or more. This holds for that round only:
  each mention leads until one page of it, so the next round's fair lane
  has its share back unless new mentions arrive. The rule follows from
  "mentions first, up to the round's `max_targets`" and needs no other one:
  a round cut short by its deadline or budget has spent its requests on
  the mentions. The fair lane loses turns only while more channels are
  newly mentioned than half a round reads; while more than `max_targets`
  are newly mentioned per round, it gets none.
- **Only a message addressed to the account leads** (the owner's
  decision, 2026-12-13): the account's id in its `mentions`, or a reply,
  not a forward (`message_reference.type` 1), whose `referenced_message`
  author is the account. Role, `@everyone` and `@here` mentions, which the
  poll reads with `roles=true` and `everyone=true`, are still saved and
  still raise the channel's activity. The channel is then read as ordinary
  unseen activity, by age, in an unseen turn; it does not lead. A channel
  with a direct mention and a newer `@everyone` leads by the direct
  mention, and its activity is raised to the `@everyone`.
- A mentioned target attempted in the last 15 minutes still comes last, as
  every recent attempt does. A round reads a target once; only rounds
  closer than 15 minutes apart, or an attempt whose page neither saved nor
  failed, meet this.
- A round reads as many targets as before: mentions first changes the
  order, not the request count.

**Priority lane, now:** targets attempted in the last 15 minutes still come
last. The others fall into three groups:

- **DMs:** DMs and group DMs with unseen activity, or whose newest held
  message is within the last 7 days (`TrafficPolicy::DM_ACTIVE_WINDOW`). A DM
  never read yet counts its known `last_message_id` instead, so a new DM with
  recent messages takes priority turns at once. Unseen DMs come first. The
  rest take turns: never attempted first, then the oldest attempt.
- **Unseen activity elsewhere:** a target already read whose known
  `last_message_id` is newer than both of these:
  - the newest message held, which is the larger of
    `account_targets.increment_after` and
    `channel_sync.last_synced_message_id`;
  - the activity a page that reached the newest message already looked for
    (below).

  Newest known activity first.
- **Everything else,** newest known activity first, with **unfollowed
  threads** (below) after every other target.

The lane alternates the first two groups, starting with a DM: DM, unseen,
DM, unseen, and so on. DMs therefore hold at most half of the lane's turns,
rounded up, while unseen activity elsewhere waits. Whichever group runs out
first leaves its turns to the other. Everything else follows.

A DM without unseen activity and without a held message from the last 7
days gets no priority turn; it waits for the fair lane. When the priority
lane has nothing left to offer, its turns draw from the fair lane, and the
other way round. The fair lane leaves unfollowed threads out (below), so it
can run out first: in a round scoped to a few channels, or to unfollowed
threads alone, its remaining turns go down the priority lane's order.

- **Why DMs take turns.** With `DISCORD_GATEWAY_OBSERVATION=disabled`,
  nothing but the daily inventory refresh updates a DM's `last_message_id`; a
  saved page does not. So a new DM message would not look unseen for up to a
  day, and ordering DMs by that frozen activity would read the same few every
  round. Taking turns reads every active DM about once per (number of active
  DMs ÷ DM turns per round) rounds. A round has about `max_targets / 2`
  priority turns: 5 by default (review item S3), less the mentions read
  first.
- **Why DMs get only half the lane (review item R3).** Production has 151 DM
  channels (114 DMs and 37 group DMs), 19 of them active in the last 7 days.
  When DMs led the lane, any account with at least 5 due DMs filled it with
  DMs every round, and unseen guild activity waited for the fair lane's turn,
  hundreds of rounds away. With the split, unseen guild activity gets every
  other priority turn. The 19 active DMs take turns in the rest and in any
  turn unseen activity leaves free. The 132 quiet DMs are read only on the
  fair lane's turns.
- **A new message in a quiet DM** is noticed, with the Gateway disabled, when
  the next DM list raises the DM's known `last_message_id`, up to one interval
  later. The DM then has unseen activity and leads the priority lane. While
  the DM list keeps failing (see "Failed listing"), such a DM waits for the
  fair lane.
- **The split is over the lane's order.** The fair lane may already have
  taken an unseen target in the same round; the priority lane then skips it,
  so two DMs can follow each other there. A candidate the round rejects (for
  example a withheld one) is replaced by the next in the lane's order, which
  may also be a DM.
- **Mentions first.** Without it, a mentioned target competed by age with
  every other unseen target: when the same job's inventory refresh showed
  newer messages in 4 channels already read, they took the 2 unseen turns
  of a default round and the mention waited rounds.
  - First (`902c270`) a mention led the other unseen targets but still took
    turns with DMs: the first or second priority turn. With DMs due, a
    default round read 2 mentioned targets and the rest waited a round each.
    The owner then decided (2026-12-13): "I notice DMs myself, but I rarely
    notice mentions, so read mentions first." Mentions now come before DMs
    and before both lanes (above).
  - The record is a per-account JSON map, channel to newest saved mention
    id, under the key `mentioned-v1` in `account_discovery_checkpoints`; no
    schema change. The poll writes it when it saves a channel's mentions
    and raises the channel's activity (`Store::mark_mentioned`), for a
    ledger target that is not blocked, with the newest message there
    addressed to the account itself.
  - **One read, not more.** The owner's rule: a mention must not hold the
    head of the lane, or cost requests, beyond reading it once. The poll
    already caches the mention message itself, so "read in the same round"
    means one page of the channel plus that cached message, not a page that
    reaches the mention. A round's page of the target ends the lead whether
    or not it reaches the mention; so does a failed page (a 5xx, a timeout, a
    403 without a resource code, an invalid page), a skip as withheld, and a
    live session proving the target gone. The target then ranks as ordinary
    unseen activity while its known activity is above what is held, and the
    message stays cached. A poll that reads the same mention again (its mark
    not moved) does not mark it again: only a mention the cache did not
    already hold is marked.
  - The ranking query also compares it with the target's held cursor and
    checked activity, so a mention read on request ends its lead at once.
  - Every rewrite of the map drops channels no longer in the ledger or
    blocked, so it holds only mentions no round has read yet.
  - The ranking reads `activity-checked-v1` and `mentioned-v1` through one
    CTE, `marks`, joined by key. With one CTE for each, SQLite scanned the
    checked activity for every target: 10.5 s instead of 1.5 s at 139,439
    targets and 2,000 checked entries (release build, in memory). A test
    pins the keyed search. The plan holds without `sqlite_stat1`; production
    has not been checked with `EXPLAIN QUERY PLAN`.
  - `gateway_channel_activity` could not serve: the Gateway writes it for any
    message, so it cannot tell a mention from other activity.
  - An unreadable map is treated as empty and rebuilt by the next mention;
    its mentions then rank as other unseen activity.
- **Never-read targets** do not count as unseen, unless a Gateway event or
  the mentions inbox poll raised their activity, or it saved a mention
  there. They fall into "everything else", so they cannot crowd DMs or
  active channels out of the priority lane. Never-read channels are left to the fair lane's never-attempted-first
  order; unfollowed threads, including threads found in starter messages, are
  not in the fair lane at all (below).
- **Phantom activity.** Discord's `last_message_id` may name a deleted
  message, which no page will ever return.
  - A page that reached the newest message records the target's known
    activity as checked: a newest page, or an incremental page shorter than
    its limit.
  - The record lives in a per-account JSON map in
    `account_discovery_checkpoints`, under the key `activity-checked-v1`, so
    no schema change was needed. It is written in the same transaction as the
    page.
  - An entry is dropped once the target's held cursor passes it.
  - A map that cannot be read is treated as empty and rebuilt by the next
    page that records a check, with a warning in the log. The ranking query
    reads an unreadable map as empty too. Losing the map only lets checked
    activity look unseen again, so it costs extra reads, not missed ones.
  - Entries of targets that are no longer listed stay until their target is
    read past them. Targets are never deleted, so the map holds at most one
    entry per retained target.
  - Activity at or below the record no longer looks unseen. Without the
    record, such a target led the lane every round with the same empty
    `after=` request.

**Fair lane, before:** every due target. Never-attempted targets come
first, then the oldest attempt, so quiet targets are not starved.

**Fair lane, now:** the same order, without **unfollowed threads**
(proposal 2 of [mcp-to-discord-traffic.md](mcp-to-discord-traffic.md) §5,
approved by the owner on 2026-12-13). An unfollowed thread is a public (type
11) or announcement (type 10) thread with all of these. Forum and media posts
are type 11 threads, so the rule covers them too:

- no round ever attempted it (`account_targets.last_attempt_at` is null);
- no sign in the account's Gateway observations that it follows the thread:
  - no read state with an ack position for it, neither in the saved READY
    observation (`account_observations.observation_json`, `$.read_states`)
    nor in the rows a persistent session saved since (`gateway_read_states`).
    Such a read state means the account acknowledged a message there. A read
    state without one, as a mention alone may leave, does not count;
  - READY did not list it with the account's own thread `member`
    (`$.channels[].member`).

Everything else keeps its place: text, voice, announcement and stage
channels, DMs, group DMs, private threads (type 12, where membership is
implied), and every thread a round attempted, forum and media posts
included.

A page saved by another reader (`read_thread`, `start_sync`, the live
message tools, a bulk crawl) does not count by itself. On 2026-12-13
production held such a page for 29,503 public and 21 announcement threads
no round had attempted, almost all from the bulk thread crawl of
2026-11-26/27, not from the owner following them. Keeping them would have
tripled the fair lane.

- **Why.** On 2026-12-12 production held 139,439 targets. 125,667 of them
  were public or announcement threads never attempted, so the fair lane's
  cycle, about 5 targets a round, was over a year. The owner reads mentions
  and channels that turn unread; threads they never joined and never opened
  are not worth a request. Without them the fair lane holds about 13,800
  targets: 12,291 channels, DMs and private threads, 1,481 threads a round
  attempted, and the 16–30 public threads the saved READY shows followed
  (production, 2026-12-13; mcp-to-discord-traffic.md §7.6 has the query).
  The delays before and after are in the same section.
- **Nothing is deleted.** The ranking query decides each round. A later
  READY that carries the thread's read state or membership, or a round's
  attempt, puts the thread back in the fair lane without a write.
- **What still reads an unfollowed thread:**
  - A mention. The mentions inbox poll raises a mentioned thread's activity
    and records the mention, so the same round reads one page of it before
    every other target, DMs included ("Mentions, before both lanes").
    It enrolls a thread the ledger lacks: one it looks up because the cache
    lacks it, or one the cache already holds with its parent (from
    `list_threads` or `get_channel`), without a request. After that the
    thread has been attempted and is in the fair lane.
  - The priority lane, when the thread shows other unseen activity.
  - The priority lane's "everything else" group, where unfollowed threads
    come after every other target. A priority turn reaches one only when
    DMs, unseen activity and every other due target are taken, which in a
    full round of about 13,800 other targets does not happen. Ranked by
    known activity among the channels, as first built, a free turn could
    draw a thread there, and its attempt would put it in the fair lane for
    good: the exclusion would have worn away.
  - A round whose fair lane runs out, typically one scoped by `channel_ids`:
    the fair lane lends its turns, so a named thread is read whichever lane
    leads. A round scoped to a small guild can spend its spare turns on the
    guild's unfollowed threads the same way.
  - The explicit tools: `read_thread`, `list_threads`, `start_sync` with
    `channel_ids`, and the live message tools. A page they save does not
    put the thread in the fair lane; a later mention brings it back through
    the priority lane.
- **No membership request.** Nothing asks Discord whether the account joined
  a thread: no `GET /channels/{id}/thread-members/@me`, no per-thread
  `GET /channels/{id}`. With the Gateway disabled, the only evidence is the
  last READY observation saved, which does not change until the next READY.
- **Report.** The round's progress carries `candidate_targets_outside_fair_lane`,
  how many of `candidate_targets` the fair lane left out, while the round
  runs and in its final report. The `start_account_sync` description no
  longer asks for rounds until every target has an initial page, since
  these never get one by design. The log line
  `account sync round finished` carries it as `outside_fair_lane`.
- **Cost.** No request. The ranking query builds the followed set once per
  round: about 0.1 s of 1.5 s at 139,439 targets and 12,000 read states
  (release build, in memory, re-measured on 2026-12-13 with the `marks`
  CTE: 1.48–1.50 s with 0, 2,000 or 10,000 checked-activity entries and 100
  mentions; 1.39 s without the followed set).

**Default budgets:**

| Option | Before | Now |
|---|---|---|
| `max_targets` | 50 | **10** |
| `max_discovery_http_requests` | 3000 | **100** |
| `max_duration_seconds` | 60 | 60 |

Explicit caller values override the defaults up to the ceilings above.

- **Reservations, not counts.** Budgets reserve the client's retry maximum,
  3 attempts per logical request. A discovery budget of 100 therefore allows
  33 inventory requests per round.
- **When the budget runs out:** the next task goes back to the front of the
  queue and the round moves on to its messages. The report says
  `inventory_refresh_in_progress: true`, or records a `budget_blocked` entry
  when no task fit at all (see "Unfinished cycles" above).

## Request estimate per scheduled run

The stated production pattern is in `daemon-request-behavior.md` §5.1. Its
callers pass `max_duration_seconds=600` and no `max_targets`. The account
has about 146 guilds, 136 of them included.

| | Before (`de9e7fe`) | Now (defaults) |
|---|---|---|
| Discovery | ≥ 292–298 measured, ≤ 1,000 by code; a new cycle every 15 min | 0 while the inventory is fresh. When stale: one cycle of about 138 requests (1 guild page, 1 DM list, about 136 channel lists), at most 33 per round, so about 5 rounds, then nothing for the rest of the interval |
| Channel metadata | 1 per thread page and per explicit channel | 0 for known channels; 1 per unknown id until the cache keeps it |
| Message round | 0 (`budget_timeout`) to 50 | ≤ 10 |
| `list_dms` ×2 | 2 | 0 while the DM list is fresh; 1 per interval |
| `GET /users/@me` | 0–1, plus 1 per `get_me` call | 1 per process |
| Mentions inbox | — | 1 typical; ≤ 4 pages and ≤ 5 channel lookups |
| Gateway sessions (`get_read_state` ×2) | 2 | 2; 0 with `DISCORD_GATEWAY_OBSERVATION=disabled` or `persistent` |
| **REST per run** | **about 300 to about 1,050** | **≤ 11 typical; ≤ about 44 in the few rounds that refresh inventory** |

At a 30-minute cadence the daily total comes to these figures:

- **Now:** at most about 48 × 11 + 138 + 1 + 1 ≈ **670 REST requests**.[^estimate]
- **Before:** about 14,400–48,000 REST requests.
- **Gateway:** unchanged. The Gateway switch is separate
  (`DISCORD_GATEWAY_OBSERVATION`).
- **With `DISCORD_GATEWAY_OBSERVATION=persistent`** and the session live all
  day, inventory, `list_dms`, the own `get_member` and `/users/@me` cost
  nothing, so the total is about **530 REST requests**: the message rounds
  and their inbox polls. The Gateway side is one IDENTIFY per process (at most 6 a day) and a
  heartbeat every ~41 s. See [persistent-gateway.md](persistent-gateway.md)
  §6.8.

[^estimate]: The estimate covers only the scheduled pattern on its default
    budgets. It leaves out:
    - live `list_guilds` and `list_channels` calls by other callers;
    - extra discovery cycles per scope key (S6): a changed exclusion or
      another caller's scope starts its own cycle;
    - inbox reads with `refresh=true`;
    - `start_sync`;
    - multi-day cycles under `DISCORD_THREAD_DISCOVERY=on`, which restart
      daily (see "Thread discovery");
    - retries of a failed guild or DM listing: one request an hour while the
      listing keeps failing for good, about two an hour while it fails
      retryably;
    - `list_dms` reads sent live because a later READY observation holds a
      new DM;
    - the extra `max_targets` a caller may ask for, up to the ceiling of 25;
    - inbox polls past the first page (more than 25 new mentions since the
      last poll) and their channel lookups.
