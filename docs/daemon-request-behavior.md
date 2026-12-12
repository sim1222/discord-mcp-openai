# Daemon request behavior: what discord-reader sends to Discord

This document describes, from the daemon's side, every kind of traffic
`discord-reader-daemon` sends to Discord, and what production data shows about
it. It is meant to be read next to the description of the official web client,
so the two can be compared.

> **Stale in parts.** This audit describes `de9e7fe`. Two later changes
> alter what it reports, and the estimates in §5 are for the code before
> both of them.
>
> - **REST request shapes** were aligned with the web client;
>   [REST request shapes](rest-request-shapes.md) describes the current ones.
>   These parts describe the earlier shapes:
>   - §1.1 and §6.1 item 2: the `/api/v10` base (now `/api/v9`);
>   - §1.3: the `GetMessages` limits and order, the `ListChannelThreads` and
>     `SearchChannelMessages` shapes, and `GetReactions` (removed);
>   - §2: `read_thread`, `list_mentions` / `list_replies` refresh and
>     `start_account_sync` at 100 messages (now at most 50), and the
>     `search_server_side` route;
>   - §3.1–§3.3 and §6.2: `page_size=100`, the discovery thread search, and
>     the `after=0` request (now a newest page).
> - **The traffic policy** ([traffic-policy.md](traffic-policy.md)) changes
>   what the daemon sends by itself:
>   - it turns off the thread-search crawl of §3.2 by default;
>   - it removes the per-page `GET /channels/{id}`;
>   - it refreshes the inventory at most once a day;
>   - it lowers the §3.1 defaults to `max_targets=10` and
>     `max_discovery_http_requests=100`, and caps caller values at 25 and
>     100.

Scope and evidence labels:

- **Code** facts describe commit `de9e7fe`, which has been running since
  2026-12-11 16:48:31 UTC. They are cited as `path:line`.
- **DB** facts come from the production cache, opened read-only. They are
  cited as `(qN)`, and the queries are in Appendix A. The last account job in
  the DB was created at 2026-12-11 12:04 UTC, before `de9e7fe` was deployed.
  Every DB fact therefore describes **older builds**: the `reader` profile, no
  latch after a 401, and no adoption of the READY `auth_token`. Where code and
  DB differ, both are stated.
- **Log** facts come from `docker logs` of the current containers (Appendix B).
  Logs from earlier containers no longer exist.
- Statements marked *inference* are not established by the evidence.

Crate paths are abbreviated: `api/` = `crates/discord-api/src/`, `d/` =
`crates/discord-reader-daemon/src/`, `mcp/` = `crates/discord-reader-mcp/src/`,
`store/` = `crates/discord-store/src/`.

## Summary

- **The daemon runs no scheduler of its own.** All traffic follows an RPC call
  (`d/main.rs:453-455` spawns only the RPC server). Background work starts
  only from `start_account_sync` or `start_sync`.
- **Most traffic was the account-sync discovery crawl.** From 2026-11-27 21:12
  to 2026-12-10 02:17 UTC, almost every scheduled run spent its whole 600 s
  budget in discovery and ended in `budget_timeout` (q10). Those runs fetched
  no message-history page (q3).
  - **Measured window.** Of 34 consecutive runs on 2026-12-09 (02:03 to
    20:48 UTC), 32 fetched 146–149 pages of
    `GET /channels/{id}/threads/search`, each page preceded by
    `GET /channels/{id}` (q16). That is at least 292–298 requests per run,
    about one page every 4 s. The 14:47 and 19:47 runs stopped discovery
    early, after 10 and 109 pages (§3.2, q19).
  - **Other runs.** Request counts are not measurable from the DB. Every
    `budget_timeout` run sent at most 1,000 logical requests: a run that
    exhausts the 3,000-attempt discovery budget returns normally and goes on
    to the message round, so a timed-out run never reached it (§3.1).
  - **Cycle length.** One full discovery cycle took 58 runs, ending
    2026-12-08 01:10 and 2026-12-09 20:57 UTC (q17).
- **Interactive calls in the stated production pattern are cheap.** Per run
  they cost 2 × `GET /users/@me/channels` and 2 short Gateway sessions
  (`get_read_state` with `refresh=true`). These are stated-pattern figures:
  the one logged run made 1 of each (log-mcp).
  - `GET /users/@me` is sent once per daemon process, because the identity is
    memoized, and again on every `get_me` call.
  - Every other tool in the pattern is cache-only at its defaults.
- **Estimated volume:** see §5.2.
  - Per run: about 300 REST requests (the measured lower bound) up to the
    code ceiling of about 1,050, plus 2 Gateway sessions.
  - Per day at the hourly cadence (until 2026-12-09 06:03 UTC): about 7,200
    if every run matched the measured window, at most about 24,000.
  - Per day at the 30-minute cadence: about 14,400, at most about 48,000.
  - IDENTIFYs: 48 a day at the hourly cadence, 96 at the 30-minute cadence.
- **After the token was rejected, older builds kept going.** In the first
  four runs after the rejection, discovery sent about 440–500 requests each
  in about 2 minutes, all answered 401. Every later run still sent 50
  message-page requests, all answered 401 (q3, q18).
- **The last token was used twice.** Its traffic was one REST request
  (`GET /api/v10/users/@me`, answered 200) and one Gateway IDENTIFY in the
  browser profile, 7 s later, answered with close 4004 (log-reader). It never
  sent any crawl traffic.

## 1. Outbound REST requests

### 1.1 Envelope

| Property | Value | Source |
|---|---|---|
| Base URL | `https://discord.com/api/v10`; callers cannot change the host or version | `api/endpoints.rs:13` |
| Method | `GET` only, re-checked on every attempt | `api/endpoints.rs:16`, `api/client.rs:159-164`, `api/client.rs:342` |
| HTTP version | HTTP/1.1 only. `reqwest` is built with `default-features = false` and without `http2`, and `Cargo.lock` has no `h2` crate | `Cargo.toml:21` |
| TLS | rustls 0.23, not a Chromium/BoringSSL ClientHello. ALPN can offer only `http/1.1` | `Cargo.toml:21`, `Cargo.lock` |
| Compression | No `Accept-Encoding` header. No gzip, brotli or zstd feature is enabled, so `reqwest` sends none | `Cargo.toml:21` |

The HTTP version, TLS, ALPN and compression rows are derived from the build
features. They were not captured on the wire.
| Cookies | None. There is no cookie store and no prior page load, so there is no `__dcfduid`, `__sdcfduid`, `__cfruid` or `cf_clearance` | `api/client.rs:583-598` |
| `Authorization` | The raw user token, with no prefix, marked sensitive | `api/client.rs:273-289` |
| Per-request HTTP timeout | 30 s | `api/client.rs:595` |
| Token | After a Gateway READY, the token that READY issued (since `d127527`) | `api/credential.rs:1-8` |

### 1.2 Headers per client profile

The REST `User-Agent` and headers come from one `ClientProfile`
(`api/client_profile.rs:82-110`). The default profile is `reader`
(`api/client_profile.rs:15`, `docker-compose.yaml:33`). Production switched to
`browser` with the 16:48 UTC restart on 2026-12-11 (log-reader). Every request
before 2026-12-11 14:27 UTC went out with the `reader` profile, because the
profile code arrived in `d2b8270` at that time. Until `de9e7fe`, the
repository's compose file left `DISCORD_CLIENT_PROFILE` commented out, which
means `reader`. That makes the `reader` profile likely up to the 16:48 restart
as well, unless the server's compose file was edited by hand.

| Header | `reader` | `browser` (production values from log-reader) |
|---|---|---|
| `User-Agent` | `discord-reader/0.1.0 (read-only; +https://github.com/openai/discord-reader)` (`api/client_profile.rs:271-275`) | `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0` |
| `X-Super-Properties` | — | base64 JSON with 20 keys, in web-client order (`api/client_profile.rs:220-251`, `308-329`): `os:"Linux"`, `browser:"Edge"`, `device:""`, `device_model_name:""`, `system_locale:"ja"`, `has_client_mods:false`, `browser_user_agent:<UA>`, `browser_version:"159.0.0.0"`, `os_version:""`, `referrer:""`, `referring_domain:""`, `referrer_current:""`, `referring_domain_current:""`, `release_channel:"stable"`, `client_build_number:692354`, `client_event_source:null`, `client_launch_id:<uuid>`, `launch_signature:<uuid, mod bits cleared>`, `client_heartbeat_session_id:<uuid>`, `client_app_state:"unfocused"`. The UUIDs are generated once per process |
| `X-Discord-Locale` | — | `ja` |
| `X-Discord-Timezone` | — | `Asia/Tokyo` |
| `X-Debug-Options` | — | `bugReporterEnabled` |
| `Accept-Language` | — | `ja` (a locale with no region gets no q-list) |
| `Referer` | — | always `https://discord.com/channels/@me`, for every route (`api/client_profile.rs:279`) |
| `Sec-CH-UA`, `-Mobile`, `-Platform` | — | GREASEd brand list for Edge 159, `?0`, `"Linux"` |
| `Sec-Fetch-Dest/Mode/Site` | — | `empty` / `cors` / `same-origin` |
| `Origin` | — | none (`api/client_profile.rs:91`) |

Headers `reqwest` adds itself: `Accept: */*` and `Host`. There is no
`Accept-Encoding`, as §1.1 explains.

### 1.3 Request catalogue

All variants are in `api/endpoints.rs:24-114`. Query strings are built in
`api/endpoints.rs:289-358`, in the order shown.

| Request | Path and query as sent | Sent by |
|---|---|---|
| `GetCurrentUser` | `/users/@me` | identity lookup, memoized per process (`d/api.rs:375-390`); `get_me` sends it on every call (`d/api.rs:393-412`) |
| `ListGuilds` | `/users/@me/guilds?limit=200[&after=G]` | `list_guilds`, one page only (`d/api.rs:1074-1083`); discovery, paged by `after` (`d/account_sync.rs:376-386`, `1385-1406`) |
| `GetGuildChannels` | `/guilds/{g}/channels` | `list_channels` (`d/api.rs:1103-1110`); discovery, once per guild (`d/account_sync.rs:1413-1423`) |
| `GetChannel` | `/channels/{c}` | `read_thread` (`d/api.rs:1340-1346`); before **every** thread-search page (`d/thread_listing.rs:320-337`); discovery with explicit `channel_ids` (`d/account_sync.rs:1424-1430`) |
| `GetMessages` | `/channels/{c}/messages?limit=N[&before=M][&after=M][&around=M]` | interactive pages (`d/api.rs:305-315`, `limit≤100`); single-message lookup for user tokens, `limit=1&around=M` (`d/message_lookup.rs:103-110`); account round, `limit=100` (`d/account_sync.rs:476-493`); scoped sync, `limit=50` (`d/scoped_sync.rs:600-606`) |
| `ListUserDmChannels` | `/users/@me/channels` | `list_dms` (`d/api.rs:1426-1430`); discovery (`d/account_sync.rs:1412`) |
| `GetOwnGuildMember` | `/users/@me/guilds/{g}/member` | `get_member` (`d/api.rs:2275-2279`) |
| `ListChannelThreads` | `/channels/{c}/threads/search?[archived=true|false&]sort_by=creation_time&sort_order=desc&limit≤25&offset=N` | `list_threads` (one page per call); discovery (`limit=25`, no `archived`, `offset` stepping by 25 up to 9975) (`d/thread_listing.rs:101`, `109`, `125-134`, `254`; `d/account_sync.rs:1180-1190`) |
| `SearchChannelMessages` | `/channels/{c}/messages/search?content=Q&offset=N&limit≤25[&sort_by][&sort_order]` | `search_server_side` only (`d/api.rs:1969-1978`) |
| `GetMessageEvents` | `/channels/{c}/messages/{m}/events` | `get_message_events` (`d/api.rs:2347-2352`) |
| `GetMessage` | `/channels/{c}/messages/{m}` | **bot tokens only** (`d/message_lookup.rs:111-114`). For a user token the path is built only to validate the IDs (`d/message_lookup.rs:92-102`) |
| `GetRecentMentions` (added after this measurement) | `/users/@me/mentions?[before=M&]limit=25&roles=true&everyone=true&feature=notifications-inbox` | the mentions inbox poll before an account round, user tokens only (`d/mentions_inbox.rs`; see [traffic-policy.md](traffic-policy.md), "Mentions inbox") |

**Defined but never sent** (no non-test call site): `GetGuild`,
`GetGuildActiveThreads`, `GetThread`, `ListPublicArchivedThreads`,
`ListPrivateArchivedThreads`, `ListJoinedPrivateArchivedThreads` and
`GetReactions`. A grep over the non-test code in `d/` finds no use of them.

### 1.4 Concurrency, rate limiting, retries, pacing

- **Global cap:** 4 requests in flight (`api/rate_limit.rs:32`), configurable
  through `DISCORD_MAX_CONCURRENT_REQUESTS` (`d/main.rs:418-422`). Production
  runs with 4 (log-reader).
- **Priorities:** background requests may hold at most `n-1` = 3 permits
  (`api/rate_limit.rs:183-195`). A background request yields 25 ms, up to 40
  times, while an interactive request waits (`api/rate_limit.rs:39-40`,
  `216-223`). Every sync and discovery request is background
  (`d/account_sync.rs:383`, `463`, `1063`, `1165`; `d/thread_listing.rs`
  `background()`; `d/scoped_sync.rs:609`). Tool calls are interactive.
- **The sync loops are sequential.** Discovery awaits each task before the
  next (`d/account_sync.rs:1305-1537`). The account round fetches one target
  at a time, and only `concurrency=1` is accepted (`d/rpc.rs:634-636`). The
  scoped crawl and refetch are sequential loops (`d/scoped_sync.rs:590-650`,
  `d/metadata_refetch.rs:280`). So background traffic has **at most 1
  request in flight**, even though the cap is 4.
- **Buckets:** keyed by route template plus major ID (channel or guild); the
  `/users/@me...` routes share one bucket (`api/endpoints.rs:170-198`).
- **Reactive only:** a bucket is blocked only when Discord says so, either
  `X-RateLimit-Remaining: 0` until `reset-after`, or a `retry-after`
  (`api/rate_limit.rs:268-286`). A global 429 blocks every request
  (`api/client.rs:493-507`, `api/rate_limit.rs:289-295`). There is no fixed
  delay, no jitter and no proactive spacing. Requests go back to back while
  the bucket has room (`api/rate_limit.rs:15`).
- **Retries:** at most 3 attempts per logical request, and only after a 429,
  or after a 401 for a token that was already replaced
  (`api/client.rs:34`, `372-491`). A 429 without `retry_after` waits 1 s
  (`api/client.rs:37`). 5xx and transport errors are not retried by the
  client.
- **Wait budgets:** interactive requests may wait up to 10 s within a 25 s
  deadline; background requests up to 60 s within 90 s
  (`api/client.rs:55-68`).
- **Request budget (opt-in, `api/request_budget.rs`):** a client built
  `with_request_budget` admits every attempt, retries included, through two
  token buckets: a burst refilled per minute, and an hourly allowance.
  - An interactive attempt reserves its slot and waits for it within its
    wait budget. If the wait would be longer, it is refused at once and
    nothing is sent: `DiscordError::BridgeRateLimited`, which surfaces as
    `error_source: "rate_limit"`, `code: "bridge_rate_limited"`,
    `retryable: true` and `retry_after_ms`.
  - A background attempt takes a token only above the reserves kept for
    interactive calls. It never reserves ahead, and it waits or is refused
    the same way.
  - Retries count too: each attempt is admitted. A retry the budget refuses
    after Discord answered 429 ends the request with that 429
    (`rate_limited`), so `bridge_rate_limited` always means nothing was
    sent.
  - Refusals and waits are counted in the client metrics (`budget_refusals`,
    `budget_waits`, `budget_wait_ms`). For the daemon's rates, see
    [traffic-policy.md](traffic-policy.md).
- **Coalescing:** identical requests in flight at the same time (same
  priority, path and query) send one request and share its answer, error
  included (`coalesced` in the metrics). If the request in flight is dropped,
  a waiting caller sends its own.
- **Freshness window (`d/fresh_answers.rs`):** `recent_messages`,
  `messages_before` and `messages_after` keep Discord's answer for 10 s, the
  web client's least spacing between two refetches of one channel. An
  identical read within that time (same method, channel, cursor and limit)
  sends nothing. It gets the same answer back, marked `source: "cache"`,
  `stale: false`, `cache_reason: "answered_within_window"` and
  `answered_ms_ago`. A channel the caller may no longer read is not answered
  from memory. At most 64 answers are kept.
- **After a rejection (since `d127527`):** after a 401 or a Gateway close
  4004, no new request starts until the process restarts
  (`api/client.rs:345-347`, `389`, `407-438`). Older builds kept sending
  (§5.3).

## 2. MCP tools and the Discord traffic each one triggers

The MCP server sends every tool to the daemon as one RPC (`mcp/tools/mod.rs:64-73`).
"Identity" means one `GET /users/@me`, sent only if this process has not
memoized the user ID yet (`d/api.rs:375-390`). "Reply previews" means up to 5
live lookups of the form `GET messages?limit=1&around=M`, within 5 s, sent
only for reply targets missing from the cache (`d/cached_reads.rs:30-33`,
`d/cached_reads/replies.rs:148-160`).

| MCP tool (defaults) | Discord requests, in order | Cache-only? |
|---|---|---|
| `get_capabilities` | identity (`d/api.rs:1842`) | yes, once identity is memoized |
| `get_me` | `GET /users/@me`, every call (`d/api.rs:1494-1497`) | no |
| `list_guilds` | `GET /users/@me/guilds?limit=200` | no |
| `list_channels` | `GET /guilds/{g}/channels` | no |
| `list_dms` | `GET /users/@me/channels`, then identity for the snapshot (`d/api.rs:1424-1445`, `553-554`) | no |
| `recent_messages` (`limit=50`) | `GET messages?limit=50` + reply previews (`d/api.rs:1126-1152`) | no |
| `messages_before` / `messages_after` (`limit=50`) | `GET messages?limit=50&before=M` or `&after=M` + reply previews | no |
| `get_message`, `get_message_raw`, `get_attachment` | `GET messages?limit=1&around=M` (+ reply previews for `get_message`) | no |
| `message_context` (`before=20`, `after=20`) | `GET messages?limit=1&around=M`, then `limit=20&before=M`, then `limit=20&after=M`: 3 sequential requests + reply previews (`d/api.rs:1199-1215`, `mcp/tools/messages.rs:177-178`) | no |
| `read_thread` (`limit=100`) | `GET /channels/{t}`, then `GET messages?limit=100` (`d/api.rs:1339-1360`) | no |
| `list_threads` (`limit=50`) | `GET /channels/{c}`, then `GET threads/search?...&limit=25&offset=N`; one page per call | no |
| `search_server_side` | `GET /channels/{c}/messages/search?content=…` | no |
| `get_member` | identity + `GET /users/@me/guilds/{g}/member` | no |
| `get_message_events` | `GET /channels/{c}/messages/{m}/events` | no |
| `search_messages` (`refresh=false`) | none: local FTS (`mcp/tools/search.rs:94`, `d/api.rs:1256-1337`) | **yes** |
| `search_messages` with `refresh=true` and `channel_id` | `GET messages?limit=50` (`d/api.rs:1260-1267`) | no |
| `list_mentions`, `list_replies` (`refresh=false`) | none. The identity must already be memoized; otherwise the call fails with `IDENTITY_NOT_INITIALIZED` (`mcp/tools/inbox.rs:70`, `97`; `d/api.rs:759-765`) | **yes** |
| `list_mentions`, `list_replies` with `refresh=true` | identity + up to 10 × `GET messages?limit=100`, sequential, within 20 s (`d/api.rs:104-106`, `624-683`) | no |
| `list_recent_mentions`, `list_changed_channels`, `get_account_coverage`, `get_sync_progress`, `cancel_sync`, local-state tools | none (some need identity) | **yes** |
| `get_sync_status` (summary) | none (`d/api.rs:2099-2105`) | **yes** |
| `get_read_state` (`refresh=true` unless a cursor is given) | identity + **one Gateway session** (§4). Sessions are serialized by a lock (`mcp/tools/account.rs:86`, `d/api.rs:1551-1557`) | no |
| `get_read_state` with `refresh=false` | none | **yes** |
| `start_account_sync` (`refresh_inventory=true`, `max_targets=50`, `page_size=100`) | identity, then a background job (§3) | no |
| `start_account_sync` with `dry_run=true` | none | **yes** |
| `start_sync` (default scope `changed_channels`, `max_channels=200`) | background job (§3.4) | no |

Live tools fall back to the cache when the live read fails or exceeds its
24 s deadline (`d/cached_reads.rs:27`). A fallback does not add requests.

## 3. Background jobs

### 3.1 `start_account_sync`: one round

1. Validate the arguments, take the single-job lock, resolve identity, and
   persist the job (`d/api.rs:1729-1803`). The defaults are in
   `d/rpc.rs:652-671`:
   - `max_targets=50`, `page_size=100`;
   - `max_discovery_http_requests=3000`, `max_body_http_requests=3000`,
     `max_messages=100000`;
   - **`max_duration_seconds=60`**.
   - Production jobs record `max_duration_seconds: 600` (q4), so the callers
     pass 600 explicitly. The MCP tool adds only `refresh_inventory=true`
     (`mcp/tools/account.rs:119`).
2. If `refresh_inventory`, run **discovery** (§3.2) under the job deadline
   (`d/account_sync.rs:726-731`).
   - If a request is still in flight when the deadline passes, discovery
     fails with `budget_timeout` (`d/account_sync.rs:1461-1465`).
   - The `?` at `d/account_sync.rs:730` then **skips the message round
     entirely**.
3. Otherwise run the **message round** (§3.3) in the time that is left
   (`d/account_sync.rs:741`).

The budgets are reservations, not counts. Each logical request reserves 3
attempts, the client's retry maximum (`d/account_sync.rs:125-142`).

- **Discovery:** the 3000 reservation allows at most **1000 logical
  requests**. A thread page is 2 requests, so it reserves 6 attempts, and at
  most 500 pages fit in one job.
  - A run that ends in `budget_timeout` never exhausted this budget: an
    exhausted budget makes discovery return normally, and the message round
    then runs. Such a run therefore sent at most 1000 logical requests.
  - A thread task whose first request fails stops there, so it sends fewer
    requests than it reserved.
- **Message round:** `body_http_attempt_upper_bound = 150` for 50 targets
  (q3) is a reservation, not traffic.

### 3.2 Discovery

The task queue is a FIFO deque, and its state is persisted after every task
(`d/account_sync.rs:1072-1146`, `1305-1537`). The order is:

1. `GET /users/@me/guilds?limit=200`. Each guild not excluded enqueues a
   `GuildChannels` task; a full page of 200 enqueues the next guild page
   (`d/account_sync.rs:1369-1407`).
2. `GET /users/@me/channels` (DMs) (`d/account_sync.rs:1135-1137`, `1412`).
3. `GET /guilds/{g}/channels`, once per guild. Each text (0), announcement
   (5), forum (15) or media (16) channel enqueues a `Threads` task
   (`d/account_sync.rs:1413-1423`, `1469-1479`).
4. For each `Threads` task: `GET /channels/{parent}`, then
   `GET /channels/{parent}/threads/search?sort_by=creation_time&sort_order=desc&limit=25&offset=N`
   (`d/account_sync.rs:1175-1191`, `d/thread_listing.rs:320-360`).
   - If `has_more`, the next offset is pushed to the **back** of the queue
     (`d/account_sync.rs:1443-1448`). Thread pages are therefore fetched
     breadth-first, round-robin across parents.
   - Every page repeats the parent `GET /channels/{parent}`.
   - Offsets stop at 9975 (`d/thread_listing.rs:254`).

Restart and blocking rules:

- A cycle whose `completed_at` is more than 15 min old restarts from step 1
  (`d/account_sync.rs:1275-1286`). At a 30-minute cadence, every run after a
  completed cycle starts a new one.
- A resource-scoped denial, such as 403/50001 or 404/10003, blocks that
  resource for later cycles (`d/account_sync.rs:1231-1241`, `1523-1527`).

Cost per guild: 1 × `GET /guilds/{g}/channels`, then 2 requests per page for
every eligible parent channel, including channels the account cannot open.

The production account's inventory (q5):

| Item | Count |
|---|---|
| Distinct guilds among targets | 146 |
| Excluded guilds | 10 (q4) |
| Text and announcement targets (possible parents) | about 11,170 |
| Public threads found | 124,909 |
| Thread parents blocked in the current checkpoint | 1,966 |

Most of the 1,966 blocks were not denials by Discord:

- **At least 1,441, and probably about 1,940, came from HTTP 401 answers.**
  These arrived in the first four runs after the token was rejected, under
  older builds that treated a 401 as a resource denial (q18). `d127527`
  changed that handling and kept the `thread_parent` blocks it found.
- **622 of the blocked parents have child threads in the cache (q17).** So
  they had been readable earlier.
- **Real denials were recorded too.** Among the 100 oldest failures kept in
  the checkpoint, 24 are 403/50001 (Missing Access) and 30 are 404/10003
  (Unknown Channel) (q11). The checkpoint keeps only the first 100 failures.

Cycle length:

- **Predicted:** a full cycle needs at least one page per parent, about
  11,200, and up to about 16,000 pages (124,909 threads ÷ 25 more). That is
  roughly 22,000–32,000 requests, minus any blocked parents.
- **Observed:** cycles completed at 2026-12-08 01:10 and 2026-12-09 20:57
  UTC. The cycle between them took 58 runs: 29 hourly and 29 half-hourly
  (q17).
- **Restart:** the next run, at 21:17, began a new cycle. It made the guild
  and channel listings, then a first pass over parents, touching 45 parents
  and 330 threads (q16).
- **Pace in the first pass is unknown.** A parent with no threads, or a page
  that failed, leaves no trace in the DB, and `last_seen_at` keeps only the
  latest sighting. Runs in that phase (2026-12-08, and 2026-12-09 21:17
  onwards) show only 0–1,697 threads each (q16). That means their traffic
  cannot be measured, not that they sent less.
- **Two runs stopped early.** In the measured window, the 14:47 and 19:47
  runs ended discovery without a timeout. They had reserved 66 and 684
  attempts, which is 11 and 114 thread tasks (q19). Neither recorded a budget
  block (q19), which rules out the time and attempt budgets. The DB records
  no reason. In current code the other exits are a task repeated within the
  job or a cancellation (`d/account_sync.rs:1347-1349`). Both jobs then ran
  the message round for one target and paused with `CACHE_DEADLINE_EXCEEDED`,
  a local cache error (q16, q19).

### 3.3 Message round (account targets)

- **Target choice:** due targets (`next_check_at <= now`, not blocked or
  withheld) come from two alternating lanes (`store/account.rs:741-777`).
  - Priority lane: targets not attempted in the last 15 min first, then DMs,
    then the newest `last_message_id`.
  - Fair lane: never-attempted targets first, then the oldest attempt.
- **Requests:** at most `max_targets` = 50 per round, **one request each**,
  sequential (`d/account_sync.rs:789-976`). Before each request the round
  writes the attempt and its progress to SQLite
  (`d/account_sync.rs:819-826`).
- **Request shape:** `GET /channels/{c}/messages?limit=100` plus a cursor that
  depends on the target's state (`d/account_sync.rs:476-493`, `898-928`):

| Target state | Request | Next state |
|---|---|---|
| new (`unfetched`, `backfill`, no cursor; the schema default, `store/sqlite.rs:462`) | `?limit=100`: the newest page | `partial`, `incremental`, due now |
| `partial`, `incremental` | `?limit=100&after={newest}` | `backfill`, due now |
| `partial`, `backfill` | `?limit=100&before={oldest}` | `incremental`, due now if the page was full |
| backfill page shorter than 100 | — | `history_access_unknown`, `incremental`, due in 5 min |
| `incremental`, no `increment_after` | `?limit=100&after=0`, which asks for the channel's oldest messages | |

- **What this adds up to:** the round alternates `after=` polls with
  `before=` pages until it reaches the start of each channel's history. By
  design it walks the full history of every target.
- **Production state (q13):** 139,282 targets were still `unfetched` and 93
  had been paged. Two of the paged ones are empty channels in the `after=0`
  state. The round barely ran in production, because discovery used the
  whole budget (§5.3).

### 3.4 Scoped sync and refetch (`start_sync`)

- Scopes `changed_channels`, `all`, `mentions` and `replies`: one
  `GET messages?limit=50` per selected channel, sequential, at most
  `max_channels` channels (default 200, maximum 2000)
  (`d/scoped_sync.rs:20`, `576-657`; `d/rpc.rs:363`).
- Scope `refetch`: one `GET messages?limit=1&around=M` per legacy row, at
  most `max_messages` rows (default 100, maximum 1000)
  (`d/metadata_refetch.rs:280`, `d/api.rs:2201`).
- Only one scoped job runs at a time (`d/api.rs:2152-2158`).

### 3.5 Burst shape

- **Discovery, healthy token, measured window (q16):** 146–149 thread
  pages in 9.5–10 minutes, in 32 of the 34 runs on 2026-12-09 between 02:03
  and 20:48 UTC. The other two stopped early (§3.2).
  - Each page is two back-to-back requests: one parent `GET /channels/{c}`
    and one `threads/search`.
  - That is about one page every 4.0 s, or about 0.5 req/s, for 10 minutes,
    followed by 20 to 50 minutes of silence until the next run.
  - The evidence does not establish what sets this pace. Candidates are
    Discord bucket cooldowns and the SQLite checkpoint write after each task;
    that checkpoint reached 3.99 MB in an earlier scope (q5).
  - Pace in other phases is unknown (§3.2).
- **Discovery, rejected token (401 era, q18):**
  - In each of the first three runs, all 500 reservable thread tasks went out
    in about 125–142 s. Each task stopped at its first request, which drew a
    401, so that is about 500 requests at about 3.5 req/s.
  - The fourth run sent about 440 tasks in about 110 s.
  - This is the fastest discovery traffic observed.
- **Message round (401 era, q3):** 50 requests in about 33 s, about 1.5 req/s.
- **Interactive calls:** they run alongside the background job, at
  interactive priority. With the scheduled callers, interactive traffic is
  issued one call at a time.

## 4. The Gateway observation (`get_read_state`)

| Aspect | `reader` | `browser` |
|---|---|---|
| URL | `wss://gateway.discord.gg/?v=9&encoding=json` | `wss://gateway.discord.gg/?encoding=json&v=9`, without `compress=zlib-stream` (`api/client_profile.rs:112-119`) |
| Upgrade headers besides the protocol's own | none: no `User-Agent`, no `Origin` | `User-Agent` (Edge), `Origin: https://discord.com`, `Pragma`/`Cache-Control: no-cache`, `Accept-Language`, `Accept-Encoding: gzip, deflate, br, zstd` (`api/client_profile.rs:122-134`) |
| TLS | rustls with webpki roots (`crates/discord-api/Cargo.toml:13`) | same |

IDENTIFY (op 2) is sent right after HELLO (`api/account_observation.rs:661-686`):

```json
{"op":2,"d":{"capabilities":1734653,"client_state":{"guild_versions":{}},
  "compress":false,
  "presence":{"activities":[],"afk":true,"since":0,"status":"unknown"},
  "properties":{...},"token":"…"}}
```

- `presence` is sent by the `browser` profile only
  (`api/client_profile.rs:73-80`).
- `properties`:
  - `reader`: `{"os":"linux","browser":"Discord Reader","device":"Discord Reader"}`.
  - `browser`: the same fields as `X-Super-Properties`, plus
    `is_fast_connect:false` and `gateway_connect_reasons:"AppSkeleton"`
    (`api/client_profile.rs:143-156`).
- Keys are serialized in alphabetical order. `serde_json` is built without
  `preserve_order` (docs/client-profile.md:255).
- `capabilities` is 1734653 in both profiles. It includes bit 8, which makes
  Discord put a replacement `auth_token` in READY
  (`api/client_profile.rs:281-298`).
  - Since `d127527` (authored 2026-12-11 15:01 UTC), the credential adopts
    that token in memory (`api/account_observation.rs:703-713`).
  - **Older builds requested the refresh but ignored the token.** In the
    `d127527^` tree, `account_observation.rs` does not mention `auth_token`.

Lifetime and close:

- **Deadline:** 30 s for connect plus READY (`api/account_observation.rs:271`,
  `288-293`).
- **Heartbeat:** the first one is scheduled a full `heartbeat_interval` after
  HELLO, with no jitter (`api/account_observation.rs:661-667`). When READY
  arrives first, which is the normal case, **no heartbeat is ever sent**.
  Discord's usual 41.25 s interval exceeds the 30 s deadline in any case. That
  interval is a typical value, not one measured here.
- **Op 1:** an op 1 heartbeat request from Discord is answered.
- **Close:** on READY, the session parses READY, sends a close frame **1000**
  with an empty reason, flushes, and waits at most 1 s for the peer's close
  (`api/account_observation.rs:434-469`).
- **Never sent:** op 3 (presence), op 4, op 6 (RESUME), op 8/14/37 (member
  and guild subscriptions) and any analytics.
- **Session length:** each `get_read_state` call opens a fresh session, which
  lasts about as long as READY takes to arrive. The production READY is
  large and uncompressed: 13,529 channels and 7,697 read states (q12).
- **Rejection:** a close 4004 after IDENTIFY rejects the credential
  (`api/credential.rs:23`, `api/account_observation.rs:722-745`).

## 5. The production pattern

### 5.1 Cost of the stated pattern

The stated pattern is the ChatGPT and Muse scheduled runs. The table assumes
`de9e7fe` code, a valid token, identity memoized, and
`max_duration_seconds=600` as production passes it.

| Call | Discord traffic |
|---|---|
| `get_capabilities` | 0. The first run after a restart sends 1 × `GET /users/@me` |
| `start_account_sync` (`refresh_inventory=true`) | background: discovery, then the message round (§3) |
| `get_sync_status` | 0 |
| `list_mentions`, `list_replies` (`refresh=false`) | 0 |
| `list_dms` ×2 | 2 × `GET /users/@me/channels` |
| `get_read_state` ×2 (`refresh=true`) | 2 Gateway sessions: connect, IDENTIFY, READY, close 1000 |
| `search_messages` ×3 (`refresh=false`) | 0 |

The one run captured in mcp logs (2026-12-11 16:20 UTC, token already
rejected) was not exactly this. It called:

- `get_capabilities`, `start_account_sync`, `get_sync_status`;
- `list_mentions`, `list_replies`, `list_dms` ×1, `get_read_state` ×1;
- **`get_me`**, which is a `GET /users/@me` on every call;
- `search_messages` ×3, then `list_mentions` and `list_replies` again
  (log-mcp).

### 5.2 Estimates

Each figure is a bracket, not a point. The low end is the measured window
(34 runs on 2026-12-09 02:03–20:48 UTC: 5 hourly runs, then 29 half-hourly,
q16); the high end is what the code allows under the production budget. Runs
outside the measured window are only known to lie inside the bracket.

| Regime | REST per run | Gateway per run | Runs a day | REST a day | IDENTIFY a day |
|---|---|---|---|---|---|
| Measured window (32 of 34 runs, q16) | ≥ 292–298 discovery + 2 `list_dms` (stated pattern) + 0–1 `/users/@me` + a few other message reads ≈ **≥ 300** | 2 (stated pattern) | 24 hourly / 48 half-hourly | **≈ 7,200 / ≈ 14,400** if every run matched the window | 48 / 96 |
| Any `budget_timeout` run (`max_duration_seconds=600`, `max_discovery_http_requests=3000`) | ≤ 1,000 discovery + 0 round + 2–3 ≈ **≤ 1,003** | 2 | 24 / 48 | ≤ about 24,000 / ≤ about 48,000 | 48 / 96 |
| Code ceiling for one run (discovery finishes, then the round runs) | ≤ 1,000 discovery + ≤ 50 round + 2–3 ≈ **≤ 1,053** logical (≤ about 3,160 HTTP attempts with 429 retries) | 2 | 48 | ≤ about 50,500 | 96 |
| Code default, `max_duration_seconds=60` (caller omits it) | about 30 discovery at the measured pace + 4 | 2 | 48 | about 1,600 | 96 |

Notes on the rows:

- **Discovery count:** "≥ 292–298" is 2 × the minimum thread pages
  attributed to each run in the measured window (146–149 pages, q16). When a
  run starts a new cycle, add 1 + 1 + about 136 for the guild, DM and channel
  listings. Outside the window, per-run traffic cannot be measured (§3.2):
  low thread counts there do not mean fewer requests.
- **Gateway sessions:** the 2 `list_dms` and 2 `get_read_state` per run come
  from the stated pattern, not from a log. q12 returns one observation row,
  so the DB cannot confirm them.
- **Lower bounds:** `account_targets.last_seen_at` (q9, q16) and the
  `channel_sync` columns keep only the latest value per row, and a thread
  page that found no thread leaves no row. The measured counts are therefore
  lower bounds.
- **Other message reads:** this is the observed 60–170 a day of
  `body_fetch_attempted_at` updates outside the account round (q15). They are
  not explained by the stated pattern. They cluster at the start of the
  `:17` runs (q8), at up to 11 per minute.
- **Other callers' list_channels:** the `:17` caller also appears to call
  `list_channels`. On 2026-12-09 at 12:17 and 13:17, 1,064 and 2,001
  `channel_sync.last_fetched_at` values across 5 guilds were written in the
  same minute (q8). In code only `list_channels` writes them that way
  (`d/api.rs:983`). That is about 5 more `GET /guilds/{g}/channels` per such
  run.
- **Ceiling arithmetic:** the 1,000 discovery requests are 500 thread pages
  under the 3000 attempt reservation (×3 per logical request); 50 is the
  round's `max_targets`. A `budget_timeout` run skips the round (§3.1).

### 5.3 Validation against the production DB

Timeline of `account_sync_jobs` (q2, q3, q10):

| Period (UTC) | Cadence | Duration | Outcome | Discord traffic per run |
|---|---|---|---|---|
| 2026-10-30, 2026-11-13 | a handful of runs | 25–600 s | round ran; 403 failures | small |
| 2026-11-24 19:03 → 2026-11-25 18:03 | hourly, at about `:03` | 600 s | almost all `budget_timeout` in discovery; `attempted` null | discovery only (≤ 1,000), 0 message pages |
| 2026-11-26 → 2026-11-27 21:12 | no runs on 11-26, 3 on 11-27 | | | |
| 2026-11-27 21:12 → 2026-12-09 06:03 | hourly, continuous | 600 s | same | same |
| 2026-12-09 06:47 → 2026-12-10 02:17 | every 30 min at `:17` / `:47` | 600 s | same; 3 runs ended discovery without a timeout (§3.2, q16) | same |

The measured window (2026-12-09 02:03–20:48, §5.2) spans the last 5 hourly
runs and the first 29 half-hourly ones. In 32 of its 34 runs, discovery sent
at least 292–298 requests (q16).
| 2026-12-10 02:47 → 2026-12-11 12:04 | every 30 min (a few gaps) | about 33 s for the round | first four runs: discovery reserved 3000, 3000, 3000 and 2,652 attempts (≈ 500, 500, 500, 442 requests, all 401) in about 110–142 s; then 6, 6, then 0 (q18). Round: **50 targets, all HTTP 401** | 4 × about 500 discovery requests, then 50 × 401 per run, about 3,150 round requests in total |

The token was therefore rejected between 2026-12-10 02:17 and 02:47 UTC.
Older builds kept sending requests with the rejected token for about 33 hours
(q3, q18; q11: 1,601 targets have a stored 401).

Discovery cycles completed at 2026-12-08 01:10 and 2026-12-09 20:57 UTC, 58
runs apart (q17). The 2026-12-09 21:17 run started the next cycle.

Discovery is the steady-state load. In the measured window, every run that
used its full 600 s saw 146–149 thread pages (q16), while the number of
distinct parents per run fell from 147 to 5. That fall is the breadth-first
queue draining down to parents with many pages. Outside the window, the DB
cannot measure per-run traffic (§3.2), so the window's pace is not known to
hold there.

On 2026-12-11, a token was valid again at about 07:37 UTC:

- `list_dms` succeeded at 07:37:44 (the DM snapshot checkpoint, q12);
- a Gateway READY succeeded at 07:37:49, with 13,529 channels (q12);
- the next scheduled round, at 07:47:42, received HTTP 401 for all 50
  targets (q3).

That build sent IDENTIFY with the token-refresh capability but ignored the
READY `auth_token` (§4). *Inference, not established:* if Discord rotated the
token at that READY and then invalidated the old one, REST calls with the old
token would answer 401 within minutes. The DB does not record whether READY
carried an `auth_token`. Builds since `d127527` log `auth_token_present` at
READY (`api/account_observation.rs:707-712`).

### 5.4 The last token: 7 seconds (log-reader)

```
16:48:31Z starting discord-reader-daemon ... client_profile="browser" max_concurrent_requests=4
16:48:31Z presenting as the Discord web client ... browser="Edge" ... Edg/159.0.0.0
          client_build_number=692354 client_locale="ja" client_timezone="Asia/Tokyo"
16:49:18Z rpc completed method="get_me" elapsed_ms=364 outcome="ok"
16:49:25Z ERROR Discord rejected the credential ... close_code=4004
16:49:25Z WARN gateway closed the session close_code=4004 reason=Authentication failed.
16:49:25Z rpc completed method="get_read_state" elapsed_ms=456 outcome="error" ... "credential_rejected"
```

All of this token's traffic:

- one `GET https://discord.com/api/v10/users/@me` in the browser profile,
  answered 200;
- 7 s later, one WebSocket upgrade to `gateway.discord.gg`, HELLO, and
  IDENTIFY, answered with close 4004.

There was no sync, discovery or crawl. These two calls did not come through
the MCP server (log-mcp has nothing after 16:21:49). Before 16:48, the mcp
log shows the reader already answering `credential_rejected`. That error
code exists only since `d127527`, so a latching build was running earlier
too; its logs are gone.

## 6. What a server-side observer would find unusual

The traits below are judged from the traffic's own shape. The comparison
with the official web client belongs to the parallel document.

- The first group is visible on any token's first REST request and first
  IDENTIFY. Items 1–3 and 5 describe the `browser` profile, which is all the
  last token ever sent (one REST request and one IDENTIFY). Item 4 describes
  the `reader` profile that earlier tokens used.
- The second group is the steady state of earlier tokens.
- Neither group is shown to be the cause of any revocation.

### 6.1 Visible on the first REST request and the first IDENTIFY

1. **The transport contradicts the claimed browser.** The `browser` profile
   claims Edge 159 on Linux (`User-Agent`, `Sec-CH-UA`, super properties),
   but REST is:
   - HTTP/1.1 only, over a rustls ClientHello, with ALPN `http/1.1`;
   - without `Accept-Encoding`;
   - without any cookie;
   - with no page or asset load and no other bootstrap traffic first
     (§1.1).

   The WebSocket upgrade claims `Accept-Encoding: gzip, deflate, br, zstd`,
   but the REST client does not.
2. **API v10 for REST, Gateway v9.** The REST base is fixed at `/api/v10`
   (`api/endpoints.rs:13`); the Gateway asks for `v=9`.
3. **The Gateway use is short and bare.** IDENTIFY uses:
   - `compress:false` and no `zlib-stream`;
   - `client_state` with only `guild_versions:{}`;
   - capabilities 1734653;
   - a declared `afk:true` / `status:"unknown"` presence (browser).

   The session closes with 1000 as soon as READY arrives, sends no heartbeat,
   and never resumes. A new IDENTIFY is made for every `get_read_state`,
   twice per run.
4. **The `reader` profile announced automation.** Every request before
   2026-12-11 14:27 UTC used this profile, and very likely every request up
   to 16:48 UTC (§1.2). It sent:
   - the REST `User-Agent` `discord-reader/0.1.0 (read-only; +https://github.com/openai/discord-reader)`;
   - Gateway properties `browser/device: "Discord Reader"`;
   - an upgrade with no `User-Agent`.

   All of this was sent with a user token.
5. **The super properties are frozen.** `client_app_state` is always
   `"unfocused"`. `client_heartbeat_session_id` is present, but no analytics
   heartbeat is ever sent. `Referer` is always `/channels/@me`.

### 6.2 Steady state (earlier tokens)

6. **Systematic crawl of the thread search.** For every text and
   announcement channel of about 136 guilds, the daemon sent
   `GET /channels/{c}` followed by
   `threads/search?sort_by=creation_time&sort_order=desc&limit=25&offset=N`,
   paging the offset in steps of 25 toward 9975, breadth-first. It filled the
   600 s budget of almost every run, sending at least 292–298 requests per
   run in 32 of the 34 runs of the measured window (q16). A full pass took
   58 runs (q17) and has found 124,909 threads (§3.2, q5).
7. **Probing channels the account cannot open.** Discovery queues every
   eligible channel that `GET /guilds/{g}/channels` returns, whether or not
   the account can read it. Among the oldest 100 retained discovery failures
   are 24 × 403/50001 (Missing Access) and 30 × 404/10003 (q11). The 1,966
   blocked parents in the current checkpoint are mostly artifacts of the 401
   era, not of 403/404 answers (§3.2, q17, q18).
8. **REST calls for data a client normally gets from the Gateway:**
   - `GET /users/@me/guilds`;
   - `GET /guilds/{g}/channels` for every guild;
   - `GET /users/@me/channels`, twice per run plus once per discovery cycle;
   - `GET /channels/{c}` for guild channels, before every thread page;
   - `GET messages?limit=1&around=M` to read one message.

   All of this ran while **no Gateway session was open**, apart from the
   short READY snapshots of `get_read_state`.
9. **A machine cadence.** Account sync started hourly from 2026-11-27 21:12
   to 2026-12-09 06:03 UTC (earlier hourly runs on 11-24/25, none on 11-26),
   then every 30 minutes at `:17` and `:47`. Until 2026-12-10 02:17, each
   run made 600 s of requests
   followed by silence, around the clock with no daily pattern (q2, q10).
10. **Message history crawling is the design.** The account round would walk
    each channel's whole history with `before=` pages, alternating with
    `after=` polls, and can send `after=0` (§3.3). 139,282 targets were
    queued for it. In production it barely ran, because discovery used the
    budget.
11. **Traffic continued after rejection (older builds).** The first four
    runs after the rejection each sent about 440–500 discovery requests in
    about 2 minutes, all answered 401 (q18). After that, for about 33 hours,
    every run sent 50 message-page requests that all received 401 (q3). The
    IDENTIFY also requested token refresh while the daemon ignored the
    `auth_token` it was given (§4, §5.3). Since `d127527`, the daemon stops
    at the first 401 or 4004.
12. **Uniform pacing.** Requests are sent back to back, with no jitter.
    Background requests are retried after a 429 with waits of up to 60 s.
    In the measured window, discovery ran at about one thread page every
    4 s, nearly constant between runs (q16). In the 401 era, failed requests
    came back faster, at about 3.5 requests a second (§3.5).

## Appendix A: production queries

Each query below was run read-only with:

```
ssh dell-server 'docker run --rm -i -v discord-mcp-openai_reader-data:/data:ro alpine:3 sh -c "apk add -q sqlite >/dev/null 2>&1; sqlite3 file:/data/discord.sqlite3?mode=ro"' < qN.sql
```

The text is verbatim except q4, which is rewritten without job IDs. No production identifiers are reproduced in this document.

### q1

Table list, schemas, and the job count (407).

```sql
.tables
.schema account_sync_jobs
.schema channel_sync
.schema account_discovery_checkpoints
.schema account_targets
.schema account_inventories
SELECT count(*) FROM account_sync_jobs;
```

### q2

Jobs by status, and per day.

```sql
.schema account_inventory
.mode tabs
.headers on
SELECT status, count(*), min(created_at), max(created_at) FROM account_sync_jobs GROUP BY status;
SELECT substr(created_at,1,10) d, count(*) n, sum(json_extract(progress_json,'$.attempted')) att, sum(json_extract(progress_json,'$.body_http_attempt_upper_bound')) body_ub, sum(json_extract(progress_json,'$.messages_saved')) msgs FROM account_sync_jobs GROUP BY d ORDER BY d;
```

### q3

Every job since 2026-12-08, with fields from `progress_json`.

```sql
.mode tabs
.headers on
SELECT job_id, status, created_at, updated_at, json_extract(progress_json,'$.attempted') att, json_extract(progress_json,'$.synced') synced, json_extract(progress_json,'$.messages_saved') msgs, json_extract(progress_json,'$.body_http_attempt_upper_bound') body_ub, json_extract(progress_json,'$.candidate_targets') cand, json_extract(progress_json,'$.failures_total') fails, json_extract(progress_json,'$.budgets.max_duration_seconds') dur, json_extract(progress_json,'$.budgets.max_discovery_http_requests') disc, json_extract(progress_json,'$.error.code') err, json_extract(progress_json,'$.failures[0].error.code') f0 FROM account_sync_jobs WHERE created_at >= '2026-12-08' ORDER BY created_at;
```

### q4

Full `progress_json` of the newest job, and of the last `budget_timeout` job before 2026-12-10. The run selected these two jobs by ID; the text below is an ID-free equivalent, checked to select the same two rows.

```sql
SELECT progress_json FROM account_sync_jobs ORDER BY created_at DESC LIMIT 1;
SELECT '-----';
SELECT progress_json FROM account_sync_jobs
  WHERE json_extract(progress_json,'$.error.code') = 'budget_timeout'
    AND created_at < '2026-12-10'
  ORDER BY created_at DESC LIMIT 1;
```

### q5

Discovery checkpoints, the newest inventory rows, and `account_targets` grouped by kind, guild and history state.

```sql
.mode tabs
.headers on
SELECT account_user_id, substr(scope_key,1,60) sk, updated_at, length(state_json) len, json_array_length(state_json,'$.pending') pending, json_extract(state_json,'$.completed_at') completed, json_array_length(state_json,'$.failures') failures, json_array_length(state_json,'$.blocked') blocked FROM account_discovery_checkpoints;
SELECT generation, started_at, refreshed_at, status, json_extract(discovery_json,'$.discovery_http_attempt_upper_bound') ub, json_extract(discovery_json,'$.pending_discovery_operations') pend, json_extract(discovery_json,'$.discovery_cycle_completed_at') cyc FROM account_inventory ORDER BY started_at DESC LIMIT 15;
SELECT status, count(*) FROM account_inventory GROUP BY status;
SELECT kind, count(*) FROM account_targets GROUP BY kind;
SELECT count(DISTINCT guild_id) FROM account_targets;
SELECT history_status, next_direction, count(*) FROM account_targets GROUP BY 1,2;
```

### q6

`account_targets.last_seen_at` per hour, and `first_discovered_at` per day.

```sql
.mode tabs
.headers on
SELECT substr(last_seen_at,1,13) h, count(*) n, sum(kind IN (10,11,12)) threads, sum(kind NOT IN (10,11,12)) nonthreads FROM account_targets WHERE last_seen_at >= '2026-12-09T00' GROUP BY h ORDER BY h;
SELECT substr(first_discovered_at,1,10) d, count(*) FROM account_targets GROUP BY d ORDER BY d;
```

### q7

`channel_sync` timestamps per hour.

```sql
.mode tabs
.headers on
.schema account_observations
SELECT substr(body_fetch_attempted_at,1,13) h, count(*) FROM channel_sync WHERE body_fetch_attempted_at >= '2026-12-08' GROUP BY h ORDER BY h;
SELECT substr(last_fetched_at,1,13) h, count(*) FROM channel_sync WHERE last_fetched_at >= '2026-12-08' GROUP BY h ORDER BY h;
SELECT substr(body_last_success_at,1,13) h, count(*) FROM channel_sync WHERE body_last_success_at >= '2026-12-01' GROUP BY h ORDER BY h;
```

### q8

`channel_sync` timestamps per minute in selected windows.

```sql
.mode tabs
.headers on
SELECT substr(s.last_fetched_at,1,16) m, count(*) n, count(DISTINCT c.guild_id) guilds, sum(s.body_last_success_at = s.last_fetched_at) body FROM channel_sync s LEFT JOIN channels c ON c.id=s.channel_id WHERE s.last_fetched_at >= '2026-12-09T12' AND s.last_fetched_at < '2026-12-09T14' GROUP BY m ORDER BY m;
SELECT substr(body_fetch_attempted_at,1,16) m, count(*) FROM channel_sync WHERE body_fetch_attempted_at >= '2026-12-09T06' AND body_fetch_attempted_at < '2026-12-09T09' GROUP BY m ORDER BY m;
SELECT substr(body_last_success_at,1,16) m, count(*) FROM channel_sync WHERE body_last_success_at >= '2026-12-10T02' AND body_last_success_at < '2026-12-10T03' GROUP BY m ORDER BY m;
SELECT substr(body_fetch_attempted_at,1,16) m, count(*) FROM channel_sync WHERE body_fetch_attempted_at >= '2026-12-10T02' AND body_fetch_attempted_at < '2026-12-10T03' GROUP BY m ORDER BY m;
```

### q9

Thread pages per run, 2026-12-09 06:40–21:00 (superseded by q16, which attributes threads to the job that saw them).

```sql
.mode tabs
.headers on
WITH t AS (SELECT parent_id, last_seen_at, substr(last_seen_at,1,13) || CASE WHEN CAST(substr(last_seen_at,15,2) AS INT) BETWEEN 17 AND 46 THEN ':17' ELSE ':47' END run FROM account_targets WHERE kind IN (10,11,12) AND last_seen_at >= '2026-12-09T06:40' AND last_seen_at < '2026-12-09T21:00'),
p AS (SELECT run, parent_id, count(*) n, min(last_seen_at) first, max(last_seen_at) last FROM t GROUP BY run, parent_id)
SELECT run, count(*) parents, sum(n) threads, sum((n+24)/25) min_pages, 2*sum((n+24)/25) min_requests, min(first) first_seen, max(last) last_seen FROM p GROUP BY run ORDER BY run;
```

### q10

Jobs grouped by day, status, error and budget, with start times and mean duration.

```sql
.mode tabs
.headers on
SELECT substr(created_at,1,10) d, status, json_extract(progress_json,'$.error.code') err, json_extract(progress_json,'$.budgets.max_duration_seconds') dur, json_extract(progress_json,'$.failures[0].error.http_status') f0http, count(*) n, min(substr(created_at,12,5)) first, max(substr(created_at,12,5)) last, avg((julianday(updated_at)-julianday(created_at))*86400) avg_secs FROM account_sync_jobs GROUP BY 1,2,3,4,5 ORDER BY 1;
```

### q11

Discovery failures and blocked resources in the current checkpoint, and stored target errors.

```sql
.mode tabs
.headers on
SELECT json_extract(f.value,'$.error.http_status') http, json_extract(f.value,'$.error.discord_code') dcode, json_extract(f.value,'$.error.code') code, json_extract(f.value,'$.task') IS NOT NULL has_task, count(*) FROM account_discovery_checkpoints c, json_each(c.state_json,'$.failures') f WHERE c.updated_at >= '2026-12' GROUP BY 1,2,3,4;
SELECT substr(b.value,1,13) kind, count(*) FROM account_discovery_checkpoints c, json_each(c.state_json,'$.blocked') b WHERE c.updated_at >= '2026-12' GROUP BY 1;
SELECT json_extract(last_error_json,'$.http_status') http, json_extract(last_error_json,'$.discord_code') dcode, json_extract(last_error_json,'$.code') code, count(*) FROM account_targets WHERE last_error_json IS NOT NULL GROUP BY 1,2,3;
```

### q12

The Gateway observation, target activity on 2026-12-11 07:00–08:00, and the DM-list checkpoint.

```sql
.mode tabs
.headers on
SELECT account_user_id, observed_at, json_extract(observation_json,'$.partial') partial, json_array_length(observation_json,'$.read_states') rs, json_array_length(observation_json,'$.channels') ch FROM account_observations;
SELECT min(last_seen_at), max(last_seen_at), count(*) FROM account_targets WHERE last_seen_at >= '2026-12-11T07' AND last_seen_at < '2026-12-11T08';
SELECT updated_at FROM account_discovery_checkpoints WHERE scope_key='interactive-dm-list-v1';
SELECT min(body_fetch_attempted_at), max(body_fetch_attempted_at) FROM channel_sync WHERE body_fetch_attempted_at >= '2026-12-11T07' AND body_fetch_attempted_at < '2026-12-11T08';
```

### q13

Targets by paging state. The second statement failed (`channels` has no column `type`); q14 reruns it.

```sql
.mode tabs
.headers on
SELECT next_direction, increment_after IS NULL inc_null, backfill_before IS NULL bf_null, history_status, count(*) FROM account_targets GROUP BY 1,2,3,4;
SELECT c.type kind, count(*) FROM channel_sync s LEFT JOIN channels c ON c.id=s.channel_id WHERE s.body_fetch_attempted_at >= '2026-12-01' AND s.body_fetch_attempted_at < '2026-12-10T02:40' GROUP BY 1;
```

### q14

Message-page reads outside the account round, 2026-12-01 to 2026-12-10 02:40.

```sql
.mode tabs
.headers on
SELECT c.kind kind, (c.guild_id IS NULL) is_dm, count(*) n FROM channel_sync s LEFT JOIN channels c ON c.id=s.channel_id WHERE s.body_fetch_attempted_at >= '2026-12-01' AND s.body_fetch_attempted_at < '2026-12-10T02:40' GROUP BY 1,2;
SELECT count(*) FROM account_targets t WHERE t.last_attempt_at >= '2026-12-01' AND t.last_attempt_at < '2026-12-10T02:40';
```

### q15

Those reads per day, with distinct minutes and the busiest minute.

```sql
.mode tabs
.headers on
SELECT substr(body_fetch_attempted_at,1,10) d, count(*) n, count(DISTINCT substr(body_fetch_attempted_at,1,16)) minutes, max(cnt) max_per_minute FROM (SELECT body_fetch_attempted_at, count(*) OVER (PARTITION BY substr(body_fetch_attempted_at,1,16)) cnt FROM channel_sync WHERE body_fetch_attempted_at >= '2026-11-24' AND body_fetch_attempted_at < '2026-12-10T02:40') GROUP BY d ORDER BY d;
```

### q16

Threads and minimum thread pages attributed to each job between its start and end, 2026-12-08 to 2026-12-10 03:00.

```sql
.mode tabs
.headers on
WITH j AS (SELECT created_at, updated_at, status, json_extract(progress_json,'$.error.code') err, json_extract(progress_json,'$.attempted') att FROM account_sync_jobs WHERE created_at >= '2026-12-08' AND created_at < '2026-12-10T03'),
t AS (SELECT j.created_at run, a.parent_id, count(*) n, max(a.last_seen_at) last FROM j JOIN account_targets a ON a.kind IN (10,11,12) AND a.last_seen_at >= j.created_at AND a.last_seen_at <= j.updated_at GROUP BY j.created_at, a.parent_id)
SELECT j.created_at, j.updated_at, j.err, j.att, count(t.parent_id) parents, coalesce(sum(t.n),0) threads, coalesce(sum((t.n+24)/25),0) min_pages, max(t.last) last_thread_seen FROM j LEFT JOIN t ON t.run=j.created_at GROUP BY j.created_at ORDER BY j.created_at;
```

### q17

Inventory rows (discovery cycles, attempt upper bound) for the same period; blocked thread parents with child threads.

```sql
.mode tabs
.headers on
SELECT started_at, refreshed_at, status, json_extract(discovery_json,'$.discovery_http_attempt_upper_bound') ub, json_extract(discovery_json,'$.pending_discovery_operations') pend, json_extract(discovery_json,'$.discovery_cycle_completed_at') cyc, json_array_length(discovery_json,'$.budget_blocked') bb FROM account_inventory WHERE started_at >= '2026-12-08' AND started_at < '2026-12-10T03' AND status != 'interrupted' ORDER BY started_at;
SELECT status, count(*) FROM account_inventory WHERE started_at >= '2026-11-24' AND started_at < '2026-12-10T02:40' GROUP BY status;
WITH b AS (SELECT substr(value, length('thread_parent:')+1) id FROM account_discovery_checkpoints c, json_each(c.state_json,'$.blocked') WHERE c.updated_at >= '2026-12' AND value LIKE 'thread_parent:%')
SELECT count(*) blocked, sum(EXISTS(SELECT 1 FROM account_targets t WHERE t.parent_id=b.id)) with_child_threads FROM b;
```

### q18

Inventory rows since 2026-12-10 02:40 (the 401 era).

```sql
.mode tabs
.headers on
SELECT started_at, refreshed_at, status, json_extract(discovery_json,'$.discovery_http_attempt_upper_bound') ub, json_extract(discovery_json,'$.pending_discovery_operations') pend, json_extract(discovery_json,'$.discovery_cycle_completed_at') cyc, json_array_length(discovery_json,'$.budget_blocked') bb, json_array_length(discovery_json,'$.blocked_discovery_resources') blk FROM account_inventory WHERE started_at >= '2026-12-10T02:40' ORDER BY started_at;
```

### q19

Inventory rows for every run in the measured window, and the two jobs that ended discovery early.

```sql
.mode tabs
.headers on
SELECT started_at, refreshed_at, status, json_extract(discovery_json,'$.discovery_http_attempt_upper_bound') ub, json_extract(discovery_json,'$.pending_discovery_operations') pend, json_extract(discovery_json,'$.discovery_cycle_completed_at') cyc, json_extract(discovery_json,'$.budget_blocked') bb, json_extract(discovery_json,'$.interruption') intr FROM account_inventory WHERE started_at >= '2026-12-09T02' AND started_at < '2026-12-09T21' ORDER BY started_at;
SELECT created_at, updated_at, status, json_extract(progress_json,'$.error.code') err, json_extract(progress_json,'$.attempted') att FROM account_sync_jobs WHERE (created_at >= '2026-12-09T14:40' AND created_at < '2026-12-09T14:50') OR (created_at >= '2026-12-09T19:40' AND created_at < '2026-12-09T19:50');
```

## Appendix B: logs

- **log-reader:** `ssh dell-server 'docker logs --timestamps discord-mcp-openai-discord-reader-1'`.
  The container was created 2026-12-11 16:48:30 UTC, so its log starts there.
- **log-mcp:** `ssh dell-server 'docker logs --timestamps discord-mcp-openai-discord-mcp-1'`.
  The container was created 2026-12-11 15:39:50 UTC; its log has 14 lines.

Neither the containers nor the database were modified.
