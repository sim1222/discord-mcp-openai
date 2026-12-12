# MCP calls and the Discord traffic they cause

Audit A, 2026-12-13. It answers one question for every MCP tool: whatever the
MCP clients (ChatGPT, Muse) send, how much Discord traffic can follow, does it
still look like a person using the web client, and is the answer right?

- **Code:** `61a0a3e` (branch `sim1222/investigate-token-expiry`), the build
  deployed to production.
- **Settings:** the deployed ones.
  - `DISCORD_GATEWAY_OBSERVATION=disabled`, so REST only;
  - `DISCORD_CLIENT_PROFILE=browser`;
  - `DISCORD_THREAD_DISCOVERY=off` (default);
  - `DISCORD_INVENTORY_REFRESH_INTERVAL=24h` (default);
  - `DISCORD_MAX_CONCURRENT_REQUESTS=4` (default).
- **Sources:** code read at `61a0a3e`, plus the measurements in
  [daemon-request-behavior.md](daemon-request-behavior.md) and the web-client
  evidence in [web-client-request-behavior.md](web-client-request-behavior.md)
  ("W1"). Labels [L], [S] and [I] are W1's: first-party bundle, third-party
  source, inferred.
- **Method:** no Discord token was used and nothing was sent to Discord. The
  only bundle read is the web build 692354 main bundle that W1 fetched (SHA-256
  `f0e7f375…c649`), read locally.

§1–§6 describe `61a0a3e`. §7 lists what this branch changes.

## 1. Per tool: requests per call

"Identity" is one `GET /users/@me`, sent once per process and then memoized.
"Replies" means up to 5 extra `GET /channels/{c}/messages?limit=1&around=M`
lookups within 5 s, one per reply target the cache lacks
(`cached_reads::REPLY_BUDGET`).

"Web" says whether the web client sends the same request (W1 summary table):
**yes**, **narrowly** (only in a specific situation), **B** (not called in the
code W1 read) or **A** (never: no route in the client).

| Tool | Discord requests per call | Worst case per call | Answered without Discord when | Web |
|---|---|---|---|---|
| `get_capabilities` | identity | 1 | always, once identity is memoized | identity: side paths only |
| `get_me` | identity | 1 | always, after the first | as above |
| `get_read_state` | none (no Gateway session in `disabled`) | 0 | always | — |
| `get_account_coverage`, `get_sync_status`, `get_sync_progress`, `cancel_sync` | none | 0 | always | — |
| `list_recent_mentions`, `list_changed_channels` | none | 0 | always (cache only) | — |
| `get_inbox_state`, `patch_inbox_state`, `notification_outbox`, `get_account_gaps`, `record_account_gap`, `record_inbox_state` | none (identity on a cold process) | 0 | always | — |
| `search_messages` | none; with `refresh=true` and `channel_id`: 1 × `messages?limit=50` | 1 | `refresh=false` (the MCP default) | yes |
| `list_mentions`, `list_replies` | none; with `refresh=true`: up to 10 × `messages?limit=50`, sequential, within 20 s | 10 | `refresh=false` (the MCP default) | yes (shape) |
| `list_dms` | none within the 24 h interval; else 1 × `GET /users/@me/channels` | 1 | the retained DM list is younger than the interval | B |
| `get_member` (own) | none within 24 h; else 1 × `GET /users/@me/guilds/{g}/member` | 1 per guild per day | the own-member observation is younger than the interval | **A** |
| `list_guilds` | 1 × `GET /users/@me/guilds?limit=200` | 1 | never | **A** |
| `list_channels` | 1 × `GET /guilds/{g}/channels` | 1 | never | B |
| `recent_messages`, `messages_before`, `messages_after` | 1 × `messages?limit≤50` (+`before`/`after`) + replies | 6 | never; the cache answers only after a failed or late live read | yes |
| `get_message` | 1 × `messages?limit=1&around=M` + replies | 6 | never; as above | yes |
| `get_message_raw`, `get_attachment` | 1 × `messages?limit=1&around=M` | 1 | never; no cached fallback at all | yes |
| `message_context` | 3 sequential (`around`, `before`, `after`) + replies | 8 | never; cache fallback as above | yes |
| `read_thread` | 0–1 × `GET /channels/{t}` (unknown thread only) + 1 × `messages?limit≤50` | 2 | never | yes |
| `list_threads` | 0–1 × `GET /channels/{c}` + 1 × `threads/search?archived=true&…&limit=25&offset=N` | 2 | never | yes |
| `search_server_side` | 0–1 × `GET /channels/{c}` + 1 × guild or DM `messages/search` | 2 | never | yes (guild route; DM route) |
| `get_message_events` | 1 × `GET /channels/{c}/messages/{m}/events` | 1 | never | **A**, and not a documented route |
| `start_account_sync` | a background round: ≤ 25 message pages (default 10) and, when the inventory is stale, ≤ 33 inventory requests; + identity | ≤ 58 | `dry_run=true` | mixed: inventory routes are A/B |
| `start_sync` | a background job: ≤ 2,000 × `messages?limit=50`, sequential; `refetch` ≤ 1,000 × `limit=1&around` | 2,000 | never | yes (shape), not the volume |

Notes:

- `get_read_state` with `refresh=true` opens nothing in `disabled` mode; it
  answers from the retained observation (§4, M2).
- Live message reads fall back to the cache only when Discord fails
  transiently, the credential is rejected, or the read runs past 24 s
  (`cached_reads::live_read`). A healthy Discord means a request on every call.
- `ChannelDirectory` answers `GET /channels/{id}` from the cache for known
  channels and remembers refusals; concurrent lookups of one id send one
  request. Identity is fetched once per process under a lock. Nothing else
  coalesces identical concurrent requests or reuses a recent answer.

## 2. What bounds repeated, parallel and unusual call patterns

**Before this branch, nothing bounds the number of requests per minute.**

What exists:

- a global cap of 4 requests in flight; background work may hold 3
  (`rate_limit.rs`);
- Discord's own per-route buckets, honoured reactively (only after Discord
  says so);
- one account job and one scoped job at a time;
- per-call caps (50 messages a page, 10 channels per inbox refresh, 25
  targets per round, 2,000 channels per `start_sync`);
- the 24 h inventory cache (`list_dms`, own `get_member`, discovery).

What does not exist:

- a request rate or count budget across calls;
- spacing between jobs: the next `start_account_sync` or `start_sync` may start
  the moment the last one finished;
- a freshness window: calling `recent_messages` twice on one channel sends
  two requests;
- coalescing of identical concurrent requests (apart from identity and
  channel metadata).

**Pace.** A sequential loop of calls runs at Discord's answer speed. Measured
paces (daemon-request-behavior §3.5) were about **1.5 req/s** for the account
round and about **3.5 req/s** for discovery tasks. Parallel MCP calls run up to
4 at a time.

Worst cases under the deployed settings:

| Pattern | Requests | Time at 1.5–3.5 req/s | Web client equivalent |
|---|---|---|---|
| `get_message` on 1,000 ids, cold cache | 1,000, plus up to 5,000 reply lookups | 5 min to over an hour of continuous traffic | One `limit=1&around` per "jump to message" click |
| `messages_before` from the newest message to the start of a 100k-message channel | 2,000 pages, plus up to 10,000 reply lookups | 10 min to 2 h | Scroll pages of ≤ 30, one per scroll gesture; nobody scrolls 2,000 pages |
| `search_server_side` in a loop (new query or offset each time) | 1 per call | unbounded | One per Enter or results page; Discord's search bucket is stricter |
| `list_threads` on every parent channel | about 11,170 thread searches, plus `GET /channels/{c}` for parents the cache lacks | 1–2 h | One page per thread-browser open or scroll |
| `list_channels` on every guild, repeated | 146 per pass, every pass | under 2 min per pass | Never (B): channels come from READY |
| `list_guilds` in a loop | 1 per call | unbounded | Never (A) |
| `get_member` on every guild | ≤ 146 a day (then cached) | — | Never (A) |
| `get_message_events` in a loop | 1 per call | unbounded | Never (A); not a documented route |
| `start_sync` on 2,000 channels, restarted when done | 2,000 per job, back to back | about 5,000–12,600 an hour, for as long as it is restarted | None |
| `start_account_sync` in a loop | ≤ 25 pages (+ ≤ 33 inventory) per round, rounds back to back | about 75–150 a minute | None |
| `list_mentions(refresh=true)` in a loop | ≤ 10 per call | about 30 a minute | The inbox: 5 channels per batch, 1.5 s apart, while the user scrolls |
| `recent_messages` on one channel in a loop | 1 + replies per call | unbounded | Nothing: a loaded channel is served from memory; a stale refetch is throttled to one per channel per 10 s |
| `get_read_state`, `list_dms`, `get_me`, `get_capabilities` in a loop | 0 | — | — |

**Unusual order.** Only identity depends on order: with execution
restrictions on record, a cold process sends identity before the first
message read. Starting rounds and jobs repeatedly is the expensive unusual
order (rows above).

## 3. Compared with the web client

From W1 §5 and §7 (code mechanics, no capture):

- The web client has **no polling timer** for messages, guilds or channels.
  Its REST GETs are tied to user actions: opening an uncached channel, one
  scroll page, one search, one thread-browser page.
- A user clicking through about 5 channels a minute makes about **5 GETs a
  minute** [I]. With acks and telemetry that is 10–30 requests a minute, mostly
  POSTs, and only for minutes at a time [I].
- Its fastest built-in batch is the notification inbox: at most 5 channel
  reads per batch, throttled to one batch per **1.5 s** [L].
- It never sends `GET /users/@me/guilds`, `GET /users/@me/guilds/{g}/member`
  or `…/messages/{m}/events` (Tier A). It never GETs a guild's channel list or
  the DM list in the code W1 read (Tier B).

So:

- **A single MCP loop exceeds the web client by an order of magnitude.** At
  1.5–3.5 req/s, it is 90–210 GETs a minute against about 5, sustained for
  hours instead of minutes. The worst cases in §2 are none of them
  human-like.
- **Tier A/B endpoints can be called on every tool call.** `list_guilds`,
  `list_channels`, `get_message_events` and a stale `get_member` each send a
  request the web client never sends. Calls in a loop multiply that.
- **The scheduled pattern itself is within bounds.** About 620 REST requests a
  day, ≤ 58 per round (traffic-policy.md), in short bursts every 30 min. The
  risk is in what a client may do beyond the schedule.

## 4. Answers that are wrong or misleading in the current mode

**M1. A Gateway hold reads like a rejected token.** `ping` and
`get_capabilities` report, in production since 2026-12-12 19:12 UTC:

```json
"credential": {"status": "ok", …},
"gateway_session": {"mode": "disabled", "state": null,
  "credential_rejected_on_record": true, "hold_matches_current_token": false, …}
```

- The hold records token #5's close 4004 and is kept on purpose, as a guard
  against any IDENTIFY.
- An AI client reads `credential_rejected_on_record: true` as "the token is
  rejected" and may tell the user to replace a healthy token, or stop calling
  tools.
- The REST credential state is the top-level `credential.status`, which is
  `ok`.

**M2. Read state looks supported while it can never be current.**

- With the Gateway disabled, the retained observation is never refreshed.
  After five minutes every `get_read_state` row is `stale` with
  `discord_mention_count: null`, forever.
- `refresh_skipped` explains this only when `refresh=true` was asked.
- `get_capabilities` still says `read_state.supported: true` and
  `discord_mention_count_supported: true`, with `reason: null`.
- Inbox hits always have `read_status: "unknown"` for the same reason. That
  is correct, but nothing in capabilities warns of it.

**M3. Activity-based answers lag by up to a day.** `list_changed_channels`
and the round's priority lane compare against `channels.last_message_id`.
With the Gateway disabled, only the daily inventory, DM list and saved pages
raise it, so a channel changed this morning may not show as changed until
tomorrow. `live_checked: false` is stated; the lag is not.

**M4. Mentions are only as fresh as the channel reads.** `list_mentions`,
`list_replies` and `list_recent_mentions` scan the cache. A mention reaches
it only when the round or a live read happens to fetch that channel's page
(§5). Their coverage says what was scanned, not how late a new mention can
arrive.

**M5. `get_message_raw` and `get_attachment` fail instead of using the
cache.** They have no cached fallback, unlike `get_message`. A transient
failure becomes an error even when the message is cached.

**M6. Minor.**

- `get_capabilities.limitations` says "no background crawling; data is
  fetched on demand", while `start_account_sync` and `start_sync` run
  background rounds.
- `events.mode` says `on_demand_ready_snapshot` in `disabled` mode, where no
  snapshot is ever taken.

## 5. How late a new message reaches the cache

The settings above, a 30-minute schedule and `max_targets=10`. Production
`account_targets` on 2026-12-12 (never attempted / total, by channel kind):

| Kind | Never attempted / total |
|---|---|
| Public thread (11) | 123,572 / 124,909 |
| Text (0) | 10,757 / 10,952 |
| News thread (10) | 2,095 / 2,239 |
| Voice (2) | 875 / 909 |
| Announcement (5) | 222 / 228 |
| DM (1) | 89 / 114 |
| Stage (13) | 39 / 40 |
| Group DM (3) | 32 / 37 |
| Private thread (12) | 11 / 11 |

The fair lane reads about 5 targets a round, about 240 a day. The
never-attempted backlog alone, about 137,700 targets, takes well over a
year.

How late a new message reaches the cache, by where it is posted:

| Where the new message is | What reads it | Delay |
|---|---|---|
| A DM active in the last 7 days (19 of 151) | Priority lane, about 3 DM turns a round | about 6–7 rounds, about 3–3.5 h |
| A quieter DM | The next DM list (≤ 24 h) raises its activity; then the priority lane | up to about 24.5 h |
| A guild channel already read | The next channel list (≤ 24 h) raises its activity; then the priority lane (about 2–3 unseen turns a round, newest activity first) | ≥ 24 h, plus the backlog of other unseen channels |
| A guild channel never read | Fair lane only | months |
| A thread, read or not | Nothing raises a thread's `last_message_id` without the Gateway: thread discovery is off and channel lists do not carry threads. Fair lane, or an explicit `read_thread` | months to years |
| A new thread | Its starter message on a parent page that is read anyway; forum and media posts stay invisible until archived, and with thread discovery off, after that too | as the parent, or never |
| A mention of the account anywhere | Whatever reads the channel it is in | as the row above that matches |

**This is the largest correctness gap.** With the Gateway disabled,
mentions in threads and in rarely read channels effectively never reach the
cache unless someone calls a live tool on that channel.

### Web-client-like ways to close it

The web client learns about activity from the Gateway: READY read states and
`MESSAGE_CREATE`. W1 found no GET that returns read states or acks: acks are
POSTs, and read state comes from READY [L]. Within REST and the traffic
goal, ranked by value per request:

1. **The notification inbox's mentions read,
   `GET /users/@me/mentions`** [L, read for this audit]. Module 378939
   `fetchRecentMentions` is called by the notification inbox (module 706341,
   `loadMoreInbox`, throttled to 1.5 s). Module 226459 also preloads the
   inbox once per connection: `hasPreloaded`, throttled to 5 s,
   `loadingTrigger: AUTO_LOAD`. The preload fetches mentions only, no
   channels.

   ```text
   GET /api/v9/users/@me/mentions?limit=25&roles=true&everyone=true&feature=notifications-inbox
   GET /api/v9/users/@me/mentions?before={oldest held}&limit=25&roles=true&everyone=true&feature=notifications-inbox
   ```

   - The query is `{before, limit:25, guild_id, roles, everyone, feature}`.
     Null keys are dropped (`web@989250`). `roles` and `everyone` come from
     the persisted filter, default `true`. The inbox passes no `guild_id`.
   - The first page is the newest 25 mentions. Scrolling pages older with
     `before` = the oldest mention held. `hasMoreAfter` is a full page of 25.
   - `CONNECTION_OPEN` clears the held mentions, so every app load starts
     again from the newest page. New mentions then arrive over the Gateway.
   - One request covers every guild. Whether it also returns DM messages
     is not established [I]; DMs keep their own lane.
   - The web client has no periodic poll: page 1 loads once per app load.
     **Implemented on this branch (§7.4)** at the cadence of a person
     reopening the app.
2. **Narrow the fair lane to what the owner reads.** The owner does not need
   threads they are not in. About 125,000 of the 140,000 targets are public
   threads, most of them archived. Leaving never-read threads out of the fair
   lane's never-attempted-first order (they would still be read on request, or
   once a mention or starter message points at them) shrinks the fair
   lane's cycle from over a year to about 60 days for the remaining ~15,000
   targets. Costs no request. **Not done**: it changes the ranking query and
   the account contract.
3. **The inbox's channel batch** [L]: at most 5 channel reads a batch, 1.5 s
   apart, `limit=50`, skipping channels whose last message is more than a week
   old. The web client picks the channels from its read states, which REST
   cannot see; the priority lane already picks by known activity. **Nothing to
   add** beyond (1).
4. **Guild search, newest first** [L: the web client builds `min_id` from
   `after:`]. One `GET /guilds/{g}/messages/search?…&min_id=…` per guild
   would show which channels and threads had messages since `min_id`. It is a
   user-initiated action in the web client, and 136 guilds per pass is not a
   human cadence. **Needs a bundle read of the exact parameters**; not
   recommended beyond a few hot guilds.
5. **`GET /channels/{id}` per thread** returns its `last_message_id` [L, but
   only for unknown ids, once per connection]. Polling it per thread is not
   web-like. **Not recommended.**
6. **The Gateway (stage 2)** is how the web client learns everything above.
   It is blocked on token risk ([persistent-gateway.md](persistent-gateway.md)
   §15).

## 6. Gaps ranked by risk to the token

| # | Gap | Risk | On this branch |
|---|---|---|---|
| G1 | No daemon-wide request budget: any MCP loop (§2) sends 1.5–3.5+ req/s for as long as it runs, 10–40× a browsing user, for hours | **Critical** | Fixed: request budget (§7.1) |
| G2 | Restartable jobs: `start_sync` (2,000 pages) and `start_account_sync` can be restarted back to back | **High** | Bounded by the budget at background priority (§7.1) |
| G3 | Tier A/B endpoints on every call, without a cache window: `list_guilds` (A), `get_message_events` (A, undocumented), `list_channels` (B), a stale own `get_member` (A) | **High** | Rate-bounded by the budget; the endpoints themselves are left (§8) |
| G4 | Repeated identical reads each go to Discord; identical concurrent requests are all sent | **Medium** | Fixed: coalescing and a freshness window (§7.2) |
| G5 | Reply previews multiply each read up to 6× | **Medium** | Bounded by the budget; left otherwise (§8) |
| G6 | The Gateway hold reads like a rejected token (M1); a client may push the operator to rotate a healthy token | **Medium** (indirect) | Fixed (§7.3) |
| G7 | New messages reach the cache hours to years late (§5); mentions in threads effectively never | Correctness | Mentions: fixed by the inbox poll (§7.4). Channel and thread activity: proposals only (§5) |
| G8 | Read state reported as supported while never current (M2) | Correctness | Fixed in capabilities (§7.3) |
| G9 | `get_message_raw` and `get_attachment` have no cached fallback (M5) | Correctness | Left (§8) |

## 7. Changes on this branch

Commits after `01c65b8` (this audit), in order: `5d25b2e`, `59828af`,
`9d94852`, `6522b2b`, `dd9acf7`, the freshness window (`b903b83`), then
the mentions inbox poll with these two sections (`bebaeeb`) and its
exclusion, scope and deadline fixes (the commit after it). Tool contract revision 13 carries the visible changes
([account-reading-contract.md](account-reading-contract.md), "Revision 13
notes").

### 7.1 One request budget for the whole daemon (G1; bounds G2, G3, G5)

- `discord-api` gains `RequestBudget`, opt-in through
  `DiscordClient::with_request_budget`. Every attempt passes it before it is
  sent, retries included; `attempt_all` holds the client's only send.
- The daemon runs under `REQUEST_BUDGET` (`main.rs`): a burst of 10, refilled
  at 15 a minute, and 180 an hour. Background work leaves 3 of the burst and
  30 of the hour to tool calls.
- **True bounds.** Both buckets start full, so these hold:
  - about 25 requests in any minute;
  - at most about 360 in any hour, and only in the first hour after a quiet
    one;
  - 180 an hour sustained.
- **A tool call** waits for its slot when it comes within its 10 s wait
  budget. Otherwise it is refused at once and nothing is sent.
  - A live read with a cached answer returns it with `source: "cache"`,
    `stale: true`, `fallback_reason: "bridge_rate_limited"` and
    `retry_after_ms`.
  - Any other call fails with `code: "bridge_rate_limited"`,
    `error_source: "rate_limit"` and `retryable: true`.
  - `bridge_rate_limited` always means nothing was sent. Retries count
    against the budget too. A retry the budget refuses after Discord
    answered 429 ends the request with that 429 (`rate_limited`), with
    `retry_after_ms` set to when the budget would admit the retry.
- **Background work** takes only tokens above the reserves.
  - The account round, discovery, the scoped crawl and metadata refetch
    pause with `pause_reason`. No target, channel or discovery task is
    blamed.
  - A round the budget would refuse attempts nothing, so its targets keep
    their turn.
  - The reserves keep a floor of tokens for tool calls, not a share of the
    refill. Background work alone can therefore reach the daemon-wide
    bounds: about 330 requests in the first hour after a quiet one, then 180
    an hour (`background_work_alone_can_reach_the_daemon_bounds`). Tool calls
    still find at least 3 tokens.
- `get_capabilities` reports `traffic_policy.request_budget`.
  `get_sync_status.metrics` counts `budget_refusals`, `budget_waits` and
  `budget_wait_ms`.
- **Effect on §2.** Every row is capped at about 25 a minute and 180 an hour
  sustained. A `start_sync` restart loop drops from 5,000–12,600 an hour to
  about 330 in its first hour and 180 an hour after that. An MCP loop now looks like a person clicking steadily: 15 a
  minute at most, 3 a minute on average over an hour. That is still above a
  person's 5 a minute during active minutes; see §8.

### 7.2 Coalescing and a freshness window (G4)

- Identical requests in flight at the same time send once and share the
  answer, error included. "Identical" means the same priority, path and
  query. They are counted in `coalesced`.
- `recent_messages`, `messages_before` and `messages_after` keep Discord's
  answer for **10 s**. That is the web client's stale-refetch throttle, one
  per channel per 10 s (W1 §3.7).
  - An identical read within that time (same channel, cursor and limit)
    sends nothing. It gets the same answer back, marked `source: "cache"`,
    `stale: false`, `cache_reason: "answered_within_window"` and
    `answered_ms_ago`.
  - A channel the caller may no longer read is not answered from memory.
  - At most 64 answers are kept (`fresh_answers.rs`).

### 7.3 Status that says what it means (G6, G8, M1, M2, M6)

- **Holds (G6, M1).** The Gateway holds move under `gateway_session.holds`:
  `required_action_on_record`, `credential_rejected_on_record`,
  `hold_matches_current_token`, `blocks` and `about`. `blocks` lists what a
  hold stops: `gateway_identify`, plus `background_rounds` for a required
  action. The top-level `credential.status` stays the REST verdict. A hold
  from token #5 beside `credential.status: "ok"` no longer reads as "the
  token is rejected".
- **Read state (G8, M2).** With the Gateway disabled or a hold on record,
  `read_state` and `methods.get_read_state` report `supported: "partial"`,
  `source: "retained_gateway_observation"`, a `reason` and
  `discord_mention_count_supported: false`.
- **Minor (M6).** In disabled mode, `events` reports `supported: false`,
  `mode: "none"`. The limitation text says there is no automatic background
  crawling, and that `start_account_sync` and `start_sync` run bounded rounds
  only when called.

### 7.4 The mentions inbox poll (G7 for mentions, M4)

Specified in [traffic-policy.md](traffic-policy.md), "Mentions inbox".

- Before its round, each `start_account_sync` job reads
  `GET /users/@me/mentions` in the inbox's own form: the newest 25 mentions,
  roles and everyone included. It reads at most once per 25 minutes per
  account, at background priority and within the budget.
- Later polls read newest first and stop at the last mention held, at most
  4 pages, 1.5 s apart.
- New mentions are saved. Their channels are marked as having unseen
  activity, so the same round reads them.
- Unknown channels, typically threads, are looked up and enrolled, at most
  5 a poll.
- Exclusions and execution policy are honoured. Exclusion is decided by the
  channel's own guild, because a message may omit it.
- Jobs scoped by `guild_ids` or `channel_ids` do not poll. The poll stops at
  the job's deadline.
- `list_recent_mentions` and `list_mentions` report `mentions_inbox`: how far
  the polls reached and when.
- **Latency.** The §5 row "A mention of the account anywhere" changes from
  "months to never" to **the next round, about 30 minutes**. Any thread or
  channel counts, read before or not. The cost is about 48 requests a day,
  plus up to 5 channel lookups a poll when mentions land in unknown threads.
- **Cadence.** The web client loads page 1 once per app load and then
  relies on the Gateway. Two loads an hour is a person reopening the app,
  not an open client.

### 7.5 Tests added

- `discord-api`:
  - `request_budget`: refill, burst and reserves, the true bounds
    (`the_daemon_rates_bound_any_minute_and_any_hour`), what background work
    alone reaches (`background_work_alone_can_reach_the_daemon_bounds`),
    `wait_for` reserving nothing;
  - `client`: refusal unsent, coalescing with a dropped leader,
    `a_background_refusal_is_known_before_asking`, and
    `a_retry_the_budget_refuses_ends_with_discords_429` (retries count
    against the budget);
  - `endpoints`: `recent_mentions_use_the_notification_inbox_form`.
- `discord-store`: the mentions inbox state round trip and refusals.
- `discord-reader-daemon`:
  - `api/request_budget_tests.rs`: cache fallbacks past the burst, an error
    with nothing cached, 6 identical reads → 1 request, capabilities with
    and without a budget;
  - `account_sync`: a refused round blames no target, refused discovery
    keeps its task first, a round that would be refused attempts nothing;
  - `scoped_sync`, `metadata_refetch`: a refusal pauses without blaming;
  - capabilities: holds, read state that cannot be current, `traffic_policy`
    with `mentions_inbox` and `mentions_inbox_polled`;
  - `mentions_inbox/tests.rs` (22 tests):
    - the first poll, paging to the mark, the page cap, a failure before the
      mark;
    - spacing, the interval, budget refusal before and at the first page;
    - a rejected credential, exclusions (also for messages without a guild,
      known channels and looked-up threads), unknown threads looked up,
      enrolled and due, the lookup cap;
    - invalid pages, which are not a success; a saved mention leaving the
      checkpoint; coverage;
    - a mention whose lookup failed for now waiting under exclusions; the
      interval written before the request goes out; a clock set back;
    - over a real client: the poll asking at background priority, and a 429
      whose retry the budget refuses spending the interval;
  - `a_round_reads_the_mentions_inbox_first_and_the_mention_tools_report_it`:
    the request line, poll before the first page, the tools' coverage, the
    second job skipped;
  - `a_scoped_round_leaves_the_mentions_inbox_alone` and
    `the_mentions_inbox_poll_stops_at_the_jobs_deadline`;
  - `recent_mentions`: the inbox coverage counts toward the 12 KiB limit;
  - `fresh_answers` (2) and
    `an_identical_page_read_within_the_window_sends_nothing`;
  - `main.rs`: the budget constants in the startup log, the daemon's client
    built with the budget (`the_daemons_discord_client_runs_under_the_request_budget`),
    `DISCORD_MENTIONS_INBOX` parsing.

## 8. Gaps left, and why

| Gap | State | Why it is left |
|---|---|---|
| G2: `start_sync` and `start_account_sync` can still be restarted back to back | Bounded by the daemon-wide budget: about 330 requests in the first hour, 180 an hour sustained. Tool calls keep a floor of 3 tokens, not a share of the refill | The budget already makes a restart loop cost what one long job costs. Spacing between jobs would add a second rule without lowering the bound |
| G3: `list_guilds`, `get_message_events`, `list_channels` and a stale `get_member` still send Tier A/B requests on every call | Rate-bounded only | Caching them is a contract change: `list_guilds` and `list_channels` are live reads by contract. The natural next step is the `list_dms` treatment, an answer from the cache within the inventory interval |
| G5: reply previews add up to 5 lookups a read | Each lookup goes through the budget; the 10 s freshness window repeats none | Previews are a documented feature. Cache-only previews, or a smaller cap, change answers |
| G7 for channels and threads: new messages that mention nobody still reach the cache hours to years late | Unchanged; proposals 2–6 in §5 | Proposal 2, narrowing the fair lane to what the owner reads, costs no request. It changes the ranking and the account contract, so it needs the owner's decision. Proposals 4–6 are not web-like or are blocked on stage 2 |
| G9 / M5: `get_message_raw` and `get_attachment` have no cached fallback | Unchanged | It needs a decision on what a cached raw answer may claim; not traffic |
| M3: activity-based answers lag by up to a day, and the lag is not stated | Unchanged; for mentions, the inbox poll closes it | Stating the lag needs a per-channel "last checked" in `list_changed_channels`, a contract change |
| Freshness window covers three page reads only | `get_message`, `message_context`, `read_thread` and `list_threads` still send each call, through the budget and coalescing | These have cursors or compound answers whose repetition the audit did not measure. The page reads were the loop pattern in §2 |
| The budget is a constant, per process | A restart refills it, at most about 6 restarts a day | A setting invites raising it. Persisting the buckets across restarts was not worth a schema change at that restart rate |
| The inbox poll's cadence is above an open web client's | The web client loads page 1 once per connection, then relies on the Gateway. The daemon polls about 48 times a day for as long as it runs. Deploying the branch turns the poll on | Without the Gateway, a poll is the only way a mention reaches the cache. Twice an hour matches a person reopening the app. `DISCORD_MENTIONS_INBOX=off` turns it off. The interval is a constant (`MentionsInboxPolicy`, 25 min) |
| More than 100 new mentions between two polls | Reported as `page_cap_reached`; mentions between the 4th page and the old mark are not read | 4 pages is a person scrolling the inbox; reading further is not web-like |
| Web evidence is static | Build 692354 main bundle only; lazy chunks were not read; no network capture | The audit's rule: no Discord token, nothing sent to Discord. Request shapes and cadences rest on modules 378939, 706341 and 226459 of that bundle |
| No third-party cross-check of `/users/@me/mentions` | Not checked against public documentation such as userdoccers | The bundle is the primary source. A public page could confirm the parameters but could not override the bundle |
