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
   `fetchRecentMentions` is called only by the notification inbox (module
   706341, `loadMoreInbox`, throttled to 1.5 s):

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
   - One request covers every guild and DM. **Implemented on this branch
     (§7.4).**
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

*Filled in as the changes land.*

## 8. Gaps left, and why

*Filled in as the changes land.*
