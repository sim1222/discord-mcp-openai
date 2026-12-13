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

This table assumes a 30-minute schedule. §7.6 recomputes it after this
branch for that schedule and for the observed one, about every 6 hours.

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
   targets. Costs no request. **Done on this branch (§7.6)**, approved by the
   owner on 2026-12-13. About 60 days holds only on a 30-minute schedule; the
   observed schedule is every ~6 h, where it is about two years.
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
| G7 | New messages reach the cache hours to years late (§5); mentions in threads effectively never | Correctness | Mentions: fixed by the inbox poll (§7.4). The fair lane leaves out threads nobody follows (§7.6). Other channel and thread activity: proposals only (§5) |
| G8 | Read state reported as supported while never current (M2) | Correctness | Fixed in capabilities (§7.3) |
| G9 | `get_message_raw` and `get_attachment` have no cached fallback (M5) | Correctness | Left (§8) |

## 7. Changes on this branch

Commits after `01c65b8` (this audit), in order: `5d25b2e`, `59828af`,
`9d94852`, `6522b2b`, `dd9acf7`, the freshness window (`b903b83`), then
the mentions inbox poll with these two sections (`bebaeeb`) and its
exclusion, scope and deadline fixes (the commit after it), then the fair
lane without unfollowed threads (§7.6). Tool contract revision 13 carries the visible changes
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
- New mentions are saved, and their channels are marked as having unseen
  activity. A channel whose new mentions include one addressed to the
  account itself (a direct mention, or a reply to it) also gets an unread
  mention, so the same round reads one page of it before any other target
  (§7.6, "Mentions first", "Mentions before DMs" and "Only mentions of the
  account lead"). Role, `@everyone` and `@here` mentions are read as
  ordinary unseen activity.
- Unknown channels, typically threads, are looked up and enrolled, at most
  5 a poll: channels with a direct mention or a reply to the account first,
  then the others, each by newest mention. A thread the cache holds with its parent but the ledger lacks is
  enrolled without a lookup; a cached thread without its parent is only
  raised, never looked up. An uncached channel an exclusion, gap or block
  already withholds is not looked up either; one whose scope is merely
  unknown while any exclusion is on record still is, since the lookup is
  what makes the scope known.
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

### 7.6 The fair lane leaves out threads nobody follows (G7, proposal 2)

The owner decided on 2026-12-13: threads they have not joined and never
read are not worth reading; mentions and channels that turn unread are what
matter. Specified in [traffic-policy.md](traffic-policy.md), "Fair lane,
now".

- **The rule.** The fair lane leaves out **unfollowed threads**: public and
  announcement threads (types 11 and 10; forum and media posts are type 11
  threads) that no round attempted and the
  account's Gateway observations show neither an acknowledged read state nor
  own thread membership for. Every other target keeps its place: channels of
  every kind, DMs, group DMs, private threads (type 12), and threads a round
  attempted, forum and media posts included.
- **A saved page alone does not count.** The first version (`c6bbab9`,
  `331b87b`) also kept a thread of which any reader had saved a page. On
  production that kept 29,503 public and 21 announcement threads, almost all
  from the bulk thread crawl of the token #2 era (23,681 pages saved on
  2026-11-26 and 4,535 on 2026-11-27, about 28,700 in November; a few
  hundred in December). They say nothing about the owner following those
  threads, and they would have tripled the fair lane (about 43,300 targets).
- **Only the ranking changes.** No target is deleted and nothing is written.
  The ranking query decides each round, so a later READY or a round's
  attempt brings a thread back.
- **What still reads them.**
  - A mention: the inbox poll (§7.4) raises the thread's activity, records
    the mention, and enrolls a thread the ledger lacks (looked up, or taken
    from the cache when it holds the thread's parent); the round reads one
    page of it before any other target, in the same round ("Mentions first"
    and "Mentions before DMs" below).
  - The priority lane's "everything else" group, where unfollowed threads
    come after every other target, once DMs, unseen activity and every other
    due target leave a turn free. In a full round that does not happen. As
    first built (`c6bbab9`..`fe7437f`) they ranked by known activity among
    the channels there, so a free turn could draw one, and its attempt put
    it in the fair lane for good: the exclusion wore away.
  - A round whose fair lane runs out, typically one scoped by `channel_ids`:
    a lane with nothing left now lends its turns to the other lane, so a
    named thread is read whichever lane leads. Without that, a fair turn
    would find the fair lane empty and end the round. A round scoped to a
    small guild can spend its spare turns on that guild's unfollowed threads
    the same way.
  - `read_thread`, `list_threads`, `start_sync` with `channel_ids`, and the
    live message tools are untouched. A page they save does not put the
    thread in the fair lane; a later mention still brings it back through
    the priority lane.
- **Report.** The round's progress adds `candidate_targets_outside_fair_lane`
  while the round runs and in its final report (revision 13, not yet
  deployed). The `start_account_sync` description no longer says to repeat
  rounds until known initial pages are obtained, which these targets never
  are; it names the field.
- **Cost.** No request. The followed set costs about 0.1 s of a 1.5 s
  ranking at 139,439 targets and 12,000 read states (release build,
  re-measured on 2026-12-13 after the `marks` CTE below).

**"Joined" evidence in the store.**

- `gateway_read_states` (schema v8) is not where a READY's read states go. A
  READY is saved whole in `account_observations.observation_json`:
  - `$.read_states` holds READY's `read_state.entries` of type 0 (channel id,
    ack position, mention count);
  - `$.channels` holds READY's guild channels and `guilds[].threads`, each
    with its thread `member` when READY sent one.

  `gateway_read_states` holds only the rows a persistent session saved after
  its READY, and a newer full save deletes them.
- Two signs are used, from both tables:
  - a read state with an ack position (`last_read_message_id` set): the
    account acknowledged a message in the thread ("has read"). A read state
    without one, which a mention alone may create, does not count;
  - READY listing the thread with the account's own `member`: the web client
    counts a thread as joined when `ThreadMemberStore.joinTimestamp` is set
    (module 863005, [browser-api-evidence.md](browser-api-evidence.md),
    "Exact active joined thread evidence").
- Not usable:
  - `channels`: no membership column, and `persist_channel` drops `member`;
  - `account_targets`: it does not record where a thread came from;
  - `gateway_channel_activity`: it records activity, not membership. It is
    one of the things that make a mentioned thread unseen.
- **Unverified [I].** Whether READY carries read states for archived threads
  is not established (browser-api-evidence.md, "Not verified"), and no
  production READY was read for this change.
- **Production, 2026-12-13.** The query below was run read-only on the
  production database (2 s). Nothing asks Discord for
  membership: no `thread-members/@me`, no per-thread GET.

  | Type | Never attempted | `read_state_acked` | `read_state_without_ack` | `joined` | `page_saved` |
  |---|---|---|---|---|---|
  | 10 (announcement thread) | 2,095 | 0 | 0 | 0 | 21 |
  | 11 (public thread) | 123,572 | 16 | 0 | 14 | 29,503 |

  READY evidence keeps between 16 and 30 public threads (the query counts
  the two signs apart; their overlap is not known) and no announcement
  thread. `page_saved` keeps none (above).

  ```sql
  -- Never-attempted public and announcement threads, by sign. Only
  -- read_state_acked and joined keep one in the fair lane;
  -- read_state_without_ack and page_saved are shown for comparison.
  WITH rs(id, acked) AS (
    SELECT json_extract(e.value,'$.channel_id'),
           json_extract(e.value,'$.last_read_message_id') IS NOT NULL
    FROM account_observations a, json_each(a.observation_json,'$.read_states') e
    UNION ALL SELECT channel_id,
           json_extract(row_json,'$.last_read_message_id') IS NOT NULL
    FROM gateway_read_states),
  joined(id) AS (
    SELECT json_extract(e.value,'$.id')
    FROM account_observations a, json_each(a.observation_json,'$.channels') e
    WHERE json_type(e.value,'$.member')='object')
  SELECT t.kind, COUNT(*) AS never_attempted,
    SUM(t.channel_id IN (SELECT id FROM rs WHERE acked)) AS read_state_acked,
    SUM(t.channel_id IN (SELECT id FROM rs WHERE NOT acked)) AS read_state_without_ack,
    SUM(t.channel_id IN (SELECT id FROM joined)) AS joined,
    SUM(s.body_last_success_at IS NOT NULL OR s.last_synced_message_id IS NOT NULL
        OR t.increment_after IS NOT NULL) AS page_saved
  FROM account_targets t LEFT JOIN channel_sync s ON s.channel_id=t.channel_id
  WHERE t.kind IN (10,11) AND t.last_attempt_at IS NULL
  GROUP BY t.kind;
  ```

  `SELECT account_user_id, observed_at FROM account_observations` shows
  which READY the signs come from. The first round after the deploy reports
  how many due candidates the fair lane left out as
  `candidate_targets_outside_fair_lane`.

**Mentions first (after the review of `fe7437f`).** The owner wants
mentions read first. A mentioned target used to compete by age with every
other unseen target: when the same job's inventory refresh showed newer
messages in 4 channels already read, those took the 2 unseen turns of a
default round and the mention waited.

- **The record.** The smallest one that tells a mention from other
  activity: a per-account JSON map, channel to the newest mention id the
  inbox poll saved there, under the key `mentioned-v1` in
  `account_discovery_checkpoints` (`Store::mark_mentioned`). No schema
  change. The poll writes it when it saves a channel's mentions and raises
  the channel's activity, only for a mention the cache did not already hold
  and only for a ledger target that is not blocked; since 2026-12-13 only
  for a message addressed to the account itself (below).
- **Why not `gateway_channel_activity`.** The poll raises it, but so does
  every Gateway message, so it cannot tell a mention from other activity.
  The poll's own state holds one newest id for the whole inbox, not one per
  channel.
- **The ranking.** A target is mentioned while the recorded id is above
  both its held cursor and its checked activity: the same marks that decide
  unseen activity. A mentioned target is unseen even when its known activity
  is not. As first committed it led the other unseen targets but still took
  turns with DMs, so the mention was the round's first or second priority
  turn; "Mentions before DMs" below replaced that.
- **One read, not more (after the re-review of `7670604`).** The owner's
  rule: a mention must not hold the head of the lane, or cost requests,
  beyond reading it once. The poll already caches the mention message, so
  "read in the same round" means one page of the channel plus that message,
  not a page that reaches the mention. A busy channel whose cursor is far
  behind the mention would otherwise have held the first unseen turn for
  dozens of rounds.
  - A round's page of the target drops the entry, whether or not it reaches
    the mention, in the page's transaction; so does a failed page (5xx,
    timeout, 403 without a resource code, an invalid page), in the failure's
    transaction.
  - A round that skips the target as withheld drops it, and so does a live
    session proving the target gone (`KnownGone`), when the round ranks.
  - The target then ranks as ordinary unseen activity while its known
    activity is above what is held.
  - A mention read on request ends the lead through the held cursor.
  - A poll that reads the same mention again (its mark not moved, a lookup
    deferred) does not mark it again: only a mention the cache did not
    already hold is marked.
  - Every rewrite of the map drops channels no longer in the ledger or
    blocked. An unreadable map reads as empty and the next mention rebuilds
    it.
- **One CTE for both marks.** As first committed (`902c270`), the ranking
  read `activity-checked-v1` and `mentioned-v1` through two CTEs. SQLite
  then scanned the checked activity for every target ("SCAN k LEFT-JOIN"),
  about 5 ms per entry at 139,439 targets. Now one CTE, `marks`, groups both
  by channel and is joined by an automatic index ("SEARCH k USING AUTOMATIC
  COVERING INDEX").

  | Ranking, release build, in memory, 139,439 targets, 12,000 read states, 100 mentions | Time |
  |---|---|
  | Two CTEs, 2,000 checked entries | 10.4–10.6 s |
  | `marks`, 0 checked entries | 1.48–1.50 s |
  | `marks`, 2,000 checked entries | 1.47–1.50 s |
  | `marks`, 10,000 checked entries | 1.48–1.55 s |
  | `marks`, 2,000 checked entries, no followed set | 1.38–1.40 s |

  `the_ranking_reaches_each_targets_activity_marks_by_key` pins the plan.
  It holds without `sqlite_stat1`; before deploying, run `EXPLAIN QUERY
  PLAN` of the ranking read-only on production and count the entries of
  `activity-checked-v1`.

**Mentions before DMs (the owner's decision, 2026-12-13).** "I notice DMs
myself, but I rarely notice mentions, so read mentions first." With DMs
due, the rule above gave mentions 2 of a default round's 5 priority turns,
and more mentioned targets waited a round each.

- **The order.** Every due mentioned target is drawn before either lane's
  turn, a DM included (`AccountSchedule`, `PriorityStanding::Mentioned`).
  The DM/unseen alternation then continues with the priority turns left.
- **The fair lane.** Each mention read counts as a priority turn; the fair
  lane then takes the turns it missed, and the lanes alternate again from
  the round's leader. A default round with 3 mentions and 2 active DMs
  reads the 3 mentions as its first 3 targets and still gives the fair lane
  5 turns, at either parity.
- **When mentions alone fill the priority lane.** More mentions than the
  priority lane's share of the round (ceil(`max_targets`/2) when the
  priority lane leads, floor(`max_targets`/2) when the fair lane leads; 5
  of a default round) take fair turns
  too, up to `max_targets`: the fair lane gets what they leave, 3 with 7
  mentions and none with 10 or more. Chosen as the least surprising rule:
  - it is "mentions first, up to `max_targets`" with nothing added;
  - it holds for that round only, because each mention leads until one page
    of it;
  - a round cut short by its deadline or budget has spent its requests on
    the mentions.

  The fair lane loses turns only while more channels are newly mentioned
  than half a round reads. A poll runs before each round, so while more
  than `max_targets` channels are newly mentioned per round, the fair lane
  gets nothing for as long as that lasts. Only mentions of the account
  itself and replies to it count (below), so `@everyone` announcements and
  role pings in busy guilds do not fill the lane.
- **Unchanged.** A mentioned target attempted in the last 15 minutes still
  comes last. A lead still ends after one page, a failure or a withheld
  skip. A round reads as many targets as before, so the request count does
  not change. No progress field changes; the contract stays at revision
  13.

**Only mentions of the account lead (the owner's decision, 2026-12-13).**
The poll reads the inbox with `roles=true` and `everyone=true`, so as first
built every role, `@everyone` and `@here` mention also took the lead, and a
busy guild's announcements could fill the priority lane.

- **The rule.** A saved message leads only when it is addressed to the
  account itself: the account's id is in its `mentions`, or it is a reply,
  not a forward (`message_reference.type` 1), whose `referenced_message`
  author is the account (`addresses_account` in `mentions_inbox.rs`).
- **What the others still get.** Role, `@everyone` and `@here` mentions
  are still saved, and they still raise the channel's activity, so the
  channel is read as ordinary unseen activity, by age, in an unseen turn.
- **Two marks per channel.** The activity is raised to the newest mention
  of any kind; the lead and its "not already cached" check use the newest
  one addressed to the account. A channel with a direct mention and a newer
  `@everyone` leads by the direct mention, and gets no lead when the cache
  already held the direct mention.
- **No contract change.** `channels_marked` keeps its meaning: the channels
  whose activity the poll raised, not the ones given a lead. Entries an
  earlier poll recorded for role or `@everyone` mentions end after one page
  as before, so nothing is migrated.
- **The unverified field.** Every field is parsed with a default, the test
  payloads are written by hand, and no real inbox page is captured in the
  repository. If the route omitted `mentions`, no direct mention would
  lead, silently. So a page whose messages all lack the field (absent, not
  an empty array) logs one warning per poll, `mentions inbox pages without
  a mentions field`, with counts only. The first live poll shows whether
  the route sends it. The stored messages cannot settle it beforehand:
  `message_json` holds a `MessageView`, which drops an empty `mentions`
  array, and a later channel page rewrites the row.

**How late a new message reaches the cache, before and after.**

- **The schedule.** The MCP clients were observed to call one
  `start_account_sync` about every 6 hours (23:37 and 05:40 UTC on
  2026-12-12/13), not every 30 minutes as §5 assumed. Both are shown.
- **The arithmetic.** The default `max_targets=10` gives the fair lane about
  5 targets a round: 240 a day at 30 minutes, 20 a day at 6 hours. Target
  counts are production's on 2026-12-12; the READY signs are from the query
  above (16–30 threads):

| | Before | After |
|---|---|---|
| Targets in the fair lane | 139,439 | 13,788–13,802: 12,291 channels, DMs and private threads; 1,481 threads a round attempted; 16–30 threads READY shows followed |
| Never attempted among them | 137,692 | 12,041–12,055 |
| Left out | 0 | 125,637–125,651 public and announcement threads |

| Where the new message is | What reads it | 30-minute schedule | 6-hour schedule |
|---|---|---|---|
| A mention of the account anywhere, or a reply to it | The inbox poll before the round caches the mention; the round then reads one page of the channel before any other target, DMs included, the fair lane yielding the turns past the priority lane's 5. A role, `@everyone` or `@here` mention is cached the same way, but its channel waits as ordinary unseen activity (the guild-channel row below, without the channel list's delay) | next round, ≤ 30 min, for every mentioned channel up to `max_targets` (was: 2 while DMs were due, the rest a round each later) | next round, ≤ 6 h, for every mentioned channel up to `max_targets` (was: as on the left) |
| A DM active in the last 7 days (19 of 151) | Priority lane, about 3 DM turns a round, 6–7 rounds per DM. A round with mentions has fewer priority turns left: with 5 or more mentioned channels in a default round, DMs and other unseen activity get none that round | 3–3.5 h in rounds without mentions (unchanged) | 36–42 h in rounds without mentions (unchanged) |
| A quieter DM | The next DM list (≤ 24 h) raises its activity; then the priority lane | ≤ about 24.5 h (unchanged) | ≤ about 30 h (unchanged) |
| A guild channel already read | The next channel list raises its activity; then the priority lane, 2–3 unseen turns a round (fewer in a round with mentions) | ≥ 24 h plus the unseen backlog (unchanged) | ≥ 24–30 h plus the unseen backlog (unchanged) |
| A guild channel never read | Fair lane, behind the never-attempted backlog | was ≤ 574 days (1.6 years), now ≤ **50 days** | was ≤ 19 years, now ≤ **600 days** |
| A thread a round attempted | Fair lane, behind the backlog, then by oldest attempt. Without the Gateway, the priority lane reads it sooner only when the inbox poll saves a mention there, or a page of its parent carries its starter message with a newer `last_message_id` | was about 581 days, now about **57 days** | was about 19 years, now about **690 days** |
| A thread no round attempted that READY shows followed (16–30 on production) | Fair lane, behind the never-attempted backlog | was ≤ 574 days, now ≤ **50 days** | was ≤ 19 years, now ≤ **600 days** |
| A thread nobody follows (no round attempt, no READY sign), including one only crawled or read on request, and a new one found by its starter message | A mention, an explicit tool call, or a priority turn every other target left free (after them all in the priority lane; not in a full round) | was ≤ 574 days, now **when mentioned or asked for** | was ≤ 19 years, now **when mentioned or asked for** |
| A forum or media post (a type 11 thread) not yet in the ledger | Nothing finds it with thread discovery off and the Gateway disabled: it has no starter message on a parent page; a mention enrolls it | never, unless mentioned (unchanged) | never, unless mentioned (unchanged) |
| A forum or media post in the ledger (the November crawl found most) | As a thread a round attempted, a thread READY shows followed, or a thread nobody follows (above) | as those rows | as those rows |

- **On a 6-hour schedule the fair lane does not deliver.** About 600 days
  to read every channel once is not a freshness path. What reaches the
  cache in useful time is mentions (≤ 6 h), active DMs (≤ 2 days) and the
  explicit tools. Proposal 2 is still the cheapest gain: it removes 90 % of
  the queue for no request. Keeping the crawled threads would have left
  about 41,500 never-attempted targets: about 173 days on a 30-minute
  schedule and 5.7 years on a 6-hour one.
- **A larger round shortens it linearly.** `max_targets=25` (the ceiling)
  gives 12–13 fair turns a round. The never-read backlog then takes about 20
  days and a revisit about 23 on a 30-minute schedule, about 240 and 275 days
  on a 6-hour one. It costs up to 15 more page requests a round.
- The starter message of a new thread is on its parent's page, so it is
  cached whenever the parent is read. Only the thread's later messages wait.

**Tests added.**

- `discord-store` (`account.rs`):
  - `never_read_public_threads_nobody_follows_are_left_out_of_the_fair_lane`:
    types 11 and 10 out; 0, 2, 5, 13, 1, 3 and 12 in; the ledger and the
    candidates unchanged;
  - `a_rounds_attempt_keeps_a_thread_in_the_fair_lane_and_a_saved_page_alone_does_not`:
    a round's attempt keeps one; a saved page and a saved empty page do not;
    a mention then brings a thread read on request to the head of the
    priority lane;
  - `threads_the_gateway_shows_the_account_follows_stay_in_the_fair_lane`:
    a READY read state, a read state saved since, a READY thread with the
    account's own member, each alone; a listed thread without a member, a
    read state without an ack position (in either table) and another
    account's read state do not count;
  - `an_unreadable_observation_shows_nothing_followed_and_stops_nothing`;
  - `a_thread_found_in_a_starter_message_stays_out_of_the_fair_lane`: the
    ledger row and the starter message kept; without unseen activity it
    follows every other target of the priority lane;
  - `an_unfollowed_thread_with_unseen_activity_is_drawn_in_the_next_round_at_either_parity`;
  - `a_lane_with_nothing_left_lends_its_turn_to_the_other`.
- `discord-reader-daemon`:
  - `a_round_naming_an_unfollowed_thread_reads_it_whichever_lane_leads`;
  - `the_round_reports_the_candidates_the_fair_lane_leaves_out`;
  - `a_mention_in_a_thread_nobody_follows_is_read_in_the_same_round`: the
    poll enrolls the unknown thread, and a 2-target round among 20 never-read
    targets reads it.
- Added after the review of `fe7437f`:
  - `discord-store`:
    `a_mention_leads_the_dms_and_the_unseen_until_a_round_reads_one_page`
    (an active DM, held and never-read targets; a page short of the mention
    ends the lead and the DM leads again, and an empty page settles through
    `activity_checked_through`),
    `a_failed_page_ends_a_mentions_lead_and_leaves_the_target_unseen`,
    `rewriting_the_mentions_keeps_only_ledger_targets_not_blocked`,
    `the_ranking_reaches_each_targets_activity_marks_by_key`,
    `a_mention_alone_puts_its_target_at_the_head_of_the_priority_lane`,
    `an_unreadable_mention_record_is_rebuilt_and_ranks_nothing`,
    `unfollowed_threads_follow_every_other_target_in_the_rest_of_the_priority_lane`,
    `a_thread_a_free_priority_turn_or_a_lent_turn_reads_joins_the_fair_lane`
    (both parities),
    `an_unreadable_gateway_read_state_shows_nothing_followed_and_stops_nothing`;
  - `discord-reader-daemon`:
    `a_mention_is_read_in_the_same_round_ahead_of_competing_unseen_channels`
    (5 already-read channels with newer messages than the mention, a
    4-target round, priority lane leading and fair lane leading),
    `a_mention_in_a_cached_thread_outside_the_ledger_enrolls_it_without_a_lookup`,
    `a_cached_thread_under_an_excluded_guild_or_parent_is_not_enrolled`,
    `a_cached_thread_without_its_guild_is_not_enrolled_under_its_parents_excluded_guild`,
    `a_cached_thread_without_its_parent_is_not_looked_up_and_only_raised`,
    `a_mention_the_cache_already_holds_is_not_marked_again`,
    `an_uncached_channel_an_exclusion_already_withholds_is_not_looked_up`,
    `a_mentioned_target_skipped_as_withheld_loses_its_lead`,
    `a_mentioned_target_a_live_session_proves_gone_loses_its_lead`,
    `the_progress_during_a_round_reports_the_candidates_the_fair_lane_leaves_out`.
- Added for "Mentions before DMs":
  - `discord-reader-daemon`:
    `a_round_reads_every_mention_before_any_dm_and_keeps_the_fair_lanes_share`
    (2 active DMs, 3 mentioned channels, one with unseen activity, a
    10-target round; the mentions are its first 3 reads and the fair lane
    gets 5, at either parity),
    `mentions_beyond_max_targets_fill_the_round_and_lead_the_next` (12
    mentions, two 10-target rounds: the first reads 10 mentions, the 2 it
    did not reach keep their lead and open the second, then the fair lane
    takes back their 2 turns, at either parity);
  - `discord-store`:
    `mentions_beyond_the_priority_lanes_share_take_the_fair_lanes_turns`
    (7 mentions in a round of 10 leave the fair lane 3, at either parity,
    with an unseen target that heads the priority lane and trails the fair
    lane, so the turns past the share are seen to go to the fair lane; a
    rejected mention is replaced by the next one; after a round of 5, the 2
    mentions it did not reach lead the next one),
    `a_mentioned_dm_ranks_with_the_mentions_and_a_recent_attempt_still_yields`.
- Added for "Only mentions of the account lead" (`mentions_inbox/tests.rs`):
  - `only_a_mention_of_the_account_or_a_reply_to_it_takes_the_lead`: a
    direct mention and a reply to the account lead; a role mention,
    `@everyone`, `@here`, a forward of the account's message and a reply to
    another user with `@everyone` do not. All 7 are saved, all 7 channels'
    activity is raised, and `channels_marked` is 7;
  - `a_direct_mention_leads_by_its_own_id_under_a_newer_everyone`: the
    lead is the direct mention, the activity the newer `@everyone`; with
    the direct mention already cached, there is no lead;
  - `a_page_counts_its_messages_without_a_mentions_field` (an empty array
    is a field);
  - `pages_without_a_mentions_field_log_one_warning_per_poll_with_counts_only`:
    3 pages, 2 without the field, log one `WARN` with the counts and no id
    or content; a page with an empty field logs nothing;
  - `a_mention_addressed_to_the_account_takes_a_lookup_before_newer_everyone_mentions`:
    with one lookup left, an unknown thread with a direct mention is looked
    up and leads, and a newer `@everyone`-only thread waits for the next
    poll.

## 8. Gaps left, and why

| Gap | State | Why it is left |
|---|---|---|
| G2: `start_sync` and `start_account_sync` can still be restarted back to back | Bounded by the daemon-wide budget: about 330 requests in the first hour, 180 an hour sustained. Tool calls keep a floor of 3 tokens, not a share of the refill | The budget already makes a restart loop cost what one long job costs. Spacing between jobs would add a second rule without lowering the bound |
| G3: `list_guilds`, `get_message_events`, `list_channels` and a stale `get_member` still send Tier A/B requests on every call | Rate-bounded only | Caching them is a contract change: `list_guilds` and `list_channels` are live reads by contract. The natural next step is the `list_dms` treatment, an answer from the cache within the inventory interval |
| G5: reply previews add up to 5 lookups a read | Each lookup goes through the budget; the 10 s freshness window repeats none | Previews are a documented feature. Cache-only previews, or a smaller cap, change answers |
| G7 for channels and threads: new messages that mention nobody still reach the cache days to years late | Proposal 2 done (§7.6): about 50 days for a channel never read and 57 for a revisit on a 30-minute schedule, about 600 and 690 days on the observed 6-hour one. Threads nobody follows are read when mentioned or asked for, and otherwise only in a priority turn every other target left free. Mentions are read first, before DMs. Proposals 4–6 left | Nothing left in REST is both web-like and cheap: proposals 4–6 are not web-like or are blocked on stage 2. On a 6-hour schedule the fair lane is too slow to matter; mentions (§7.4) and the explicit tools carry the freshness. A faster schedule or a larger `max_targets` (ceiling 25) shortens it linearly, at a cost in requests |
| G9 / M5: `get_message_raw` and `get_attachment` have no cached fallback | Unchanged | It needs a decision on what a cached raw answer may claim; not traffic |
| M3: activity-based answers lag by up to a day, and the lag is not stated | Unchanged; for mentions, the inbox poll closes it | Stating the lag needs a per-channel "last checked" in `list_changed_channels`, a contract change |
| Freshness window covers three page reads only | `get_message`, `message_context`, `read_thread` and `list_threads` still send each call, through the budget and coalescing | These have cursors or compound answers whose repetition the audit did not measure. The page reads were the loop pattern in §2 |
| The budget is a constant, per process | A restart refills it, at most about 6 restarts a day | A setting invites raising it. Persisting the buckets across restarts was not worth a schema change at that restart rate |
| The inbox poll's cadence is above an open web client's | The web client loads page 1 once per connection, then relies on the Gateway. The daemon polls about 48 times a day for as long as it runs. Deploying the branch turns the poll on | Without the Gateway, a poll is the only way a mention reaches the cache. Twice an hour matches a person reopening the app. `DISCORD_MENTIONS_INBOX=off` turns it off. The interval is a constant (`MentionsInboxPolicy`, 25 min) |
| More than 100 new mentions between two polls | Reported as `page_cap_reached`; mentions between the 4th page and the old mark are not read | 4 pages is a person scrolling the inbox; reading further is not web-like |
| Web evidence is static | Build 692354 main bundle only; lazy chunks were not read; no network capture | The audit's rule: no Discord token, nothing sent to Discord. Request shapes and cadences rest on modules 378939, 706341 and 226459 of that bundle |
| No third-party cross-check of `/users/@me/mentions` | Not checked against public documentation such as userdoccers | The bundle is the primary source. A public page could confirm the parameters but could not override the bundle |
