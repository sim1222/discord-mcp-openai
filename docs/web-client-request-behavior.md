# How the official Discord web client uses the daemon's endpoints: evidence

Research task W1, read-only. Captured **2026-12-12** (UTC) with the repository at `de9e7fe`.
The web build is **692354**, the same build pinned in `docs/client-profile-evidence.md`. The main bundle's SHA-256 is unchanged.
This document records evidence only. It changes no code.

The question: how far does the daemon's REST and Gateway traffic deviate from what Discord's own web client sends with a user session?
For each endpoint in `crates/discord-api/src/endpoints.rs`, it answers whether the web client calls it, with which API version and parameters, on which user action, and how the client gets the data when it does not call it.

## Labels

| Label | Meaning |
|---|---|
| **[L]** | Read statically from the first-party web bundle of build 692354, fetched 2026-12-11/12. |
| **[S]** | Third-party: userdoccers (`bbd05352`, 2026-11-01) or discord.py-self (`f3301d9a`, 2026-12-08). |
| **[I]** | Inferred: reasoning from [L]/[S] facts, or a value no source states. |

**Two kinds of "never".** A static read can only prove absence within the code it read.

- **Tier A, no route.** The path does not exist in the client's route table (`Endpoints`), and no raw substring of it appears in any chunk read. The web client cannot build this URL through its normal HTTP layer. This is a strong [L] "never".
- **Tier B, no call site found.** The route constant exists, but no `GET` call site was found in the 1,060 chunks read (§1.2). These may still be called from a chunk that was not read. Report them as "not called in the code read", not as "never".

No value here comes from a recorded network capture. §10 names the one capture that would settle the open points.

The daemon's side of the comparison (what it sends, when, and how much, with production data) is in `docs/daemon-request-behavior.md`, written separately. This document cites daemon code only to say whether a request variant has a call site.

---

## Summary table

"Daemon request" is a variant of `DiscordRequest` in `endpoints.rs`. "Daemon call site" says whether any code outside `endpoints.rs` builds that variant (repo grep at `de9e7fe`). A variant with no call site is representable but never sent. All web-client calls use **`https://discord.com/api/v9`** [L] (§2).

| # | Daemon request | Web client calls it with a user session? | Ver. | Web-client params (typical) | Trigger in the web client | Daemon call site |
|---|---|---|---|---|---|---|
| 1 | `GET /users/@me` | **Not at startup.** Only in side paths: a missing READY `analytics_token`, the account switcher's token check, SSO verify, and an iOS workaround. The data comes from READY `user` [L]. | v9 | `with_analytics_token=true` (analytics path only) | No routine trigger | Yes: `client.rs:991,1195`, `api.rs:381,396` |
| 2 | `GET /users/@me/guilds?limit=200` | **Never** (Tier A) [L] | — | — | Data comes from READY `guilds` | Yes: `account_sync.rs:378`, `api.rs:1077` |
| 3 | `GET /guilds/{id}` | **Not called in the code read** (Tier B). `GUILD` is used only for `PATCH` [L]. | — | — | Data comes from READY/`GUILD_CREATE` | **None** |
| 4 | `GET /guilds/{id}/channels` | **Not called in the code read** (Tier B). Used only for `POST` (create) and `PATCH` (reorder) [L]. | — | — | Data comes from READY guild `channels`. Op 38 resyncs obfuscated channels | Yes: `account_sync.rs:1414,3599`, `api.rs:1106` |
| 5 | `GET /guilds/{id}/threads/active` | **Never** (Tier A) [L]. userdoccers: "not usable by user accounts" [S]. | — | — | Op 37 `threads:true`, which yields `THREAD_LIST_SYNC` | **None** (`api.rs:1925` refuses it) |
| 6 | `GET /channels/{id}` | **Yes, narrowly** [L] | v9 | none | A thread or channel URL is opened whose channel is not in the store. Once per id per connection | Yes: `api.rs:1342`, `thread_listing.rs:322,329`, `account_sync.rs:1164,1426` |
| 7 | `GET /channels/{id}/messages` | **Yes: the main read call** [L] | v9 | `before`/`after`/`limit`/`around` (+`preload`, `feature`). Initial `limit` is **10–30, from the window height**, about 12 at 1080p. Scroll page ≤ 30. Jump 30. Inbox 50 | Open a channel; scroll; jump to a message; open the notification inbox | Yes: `account_sync.rs:478`, `scoped_sync.rs:600`, `api.rs:307`, `message_lookup.rs:104`, `client.rs:904` |
| 8 | `GET /channels/{id}/messages/{id}` | **Not called in the code read** (Tier B). `MESSAGE` is used only for `PATCH`/`DELETE` [L]. userdoccers: "not usable by user accounts" [S]. | — | The client uses `GET …/messages?limit=1&around={id}` instead [L] | — | Bot tokens only (`message_lookup.rs:111`); user tokens use #7 with `around` |
| 9 | `GET /users/@me/channels` | **Not called in the code read** (Tier B). `USER_CHANNELS` is used only for `POST` (open a DM) [L]. | — | — | Data comes from READY `private_channels` | Yes: `account_sync.rs:1412`, `api.rs:1428` |
| 10 | `GET /users/@me/guilds/{id}/member` | **Never** (Tier A) [L] | — | — | Data comes from READY `merged_members` | Yes: `api.rs:2277` |
| 11 | `GET /channels/{id}/threads/search` | **Yes** [L] | v9 | Archived list: `archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset=N` (+`tag`, `tag_setting`). Forum search: `name`, `tag`, `tag_setting` | Thread browser / forum archived list (scroll); forum search box (350 ms debounce) | Yes: `thread_listing.rs:126` |
| 12 | `GET /channels/{id}/messages/search` | **Only for DMs and group DMs** [L] | v9 | Query tokens (`content`, `author_id`, `mentions`, `has`, `channel_id`, `min_id`/`max_id`, `pinned`, …), `sort_by=timestamp&sort_order=desc`, `offset` in steps of 25. **No `limit`** | Pressing Enter in the search bar, or paging | Yes, for any channel: `api.rs:1971` |
| 13 | `GET /channels/{tid}/threads/{tid}` | **Never** (Tier A). The route is not in the web table and not in userdoccers [L][S]. | — | — | One thread comes from `GET /channels/{thread_id}` or `POST /threads/bulk` | **None** |
| 14 | `GET /channels/{id}/messages/{id}/events` | **Never** (Tier A). The route is not in the web table and not in userdoccers [L][S]. | — | — | Events come from `GET /guilds/{id}/scheduled-events` and Gateway events | Yes, on demand: `api.rs:2348` |
| 15 | `GET /channels/{id}/threads/archived/public` | **Not called in the code read** (Tier B). The constant `ALL_ARCHIVED_THREADS` exists with no call site [L]. | — | — | Archived browsing uses #11 | **None** |
| 16 | `GET /channels/{id}/threads/archived/private` | As #15 (Tier B) | — | — | As #15 | **None** |
| 17 | `GET /channels/{id}/users/@me/threads/archived/private` | As #15. The constant `MY_ARCHIVED_THREADS` exists with no call site (Tier B) [L]. | — | — | As #15 | **None** |
| 18 | `GET /channels/{id}/messages/{id}/reactions/{emoji}` | **Yes** [L] | v9 | Hover tooltip: `limit=3&type=0` (or `type=1` for burst). Full list: `limit`, `after`, `type` | Hovering a reaction, once per (message, emoji, type) per connection; opening the reactors list | **None** |

Daemon call sites are in `crates/discord-reader-daemon/src/` except `client.rs` (`crates/discord-api/src/`).

**Version: every web REST call uses v9, and the daemon uses v10 on every call** (§2).

---

## 1. Sources and method

### 1.1 Pinned sources

| Source | Version / hash | Cited as |
|---|---|---|
| `https://discord.com/login` `GLOBAL_ENV` | fetched 2026-12-12: `BUILD_NUMBER:"692354"`, `API_VERSION:9`, `API_ENDPOINT:"//discord.com/api"`, `GATEWAY_ENDPOINT:"wss://gateway.discord.gg"` | `login` |
| `assets/web.1ce45d3f9a21eb47.js` | SHA-256 `f0e7f375…c649`, identical to `client-profile-evidence.md` | `web@<byte offset>` |
| `assets/fast-connect.4d386a18d9d1e0f3.js` | SHA-256 `f0e19b6e…d129`, identical | `fc@<offset>` |
| Lazy chunks | `<chunk id>` as named by the webpack chunk map (`web@13285035`) | `chunk <id>@<offset>` |
| libdiscore WASM `assets/4e382ce920233ca7.module.wasm` | SHA-256 `45b8684d…2406`, 1,179,207 bytes | `wasm` |
| userdoccers | master `bbd05352` (2026-11-01): `pages/resources/{channel,message,guild,guild-scheduled-event,user}.mdx` | [S] |
| discord.py-self | master `f3301d9a` (2026-12-08): `discord/http.py`, `discord/abc.py` | [S] |

Module ids are webpack module ids, e.g. "module 138399".
Key modules:

- 652215: the route table `Endpoints`, `ny=Object.freeze({…})` at `web@2358847`, exported as `Rsh` (`web@2642304`).
- 620632: the HTTP client (superagent wrapper), at `web@986817`.
- 710612: the request hook that adds the base URL and headers, at `web@3102837`.

### 1.2 Coverage

The build has **7,004** JS chunks (webpack chunk map, `web@13285035`). The following were read:

- the **382** chunks `discord.com/login` references, including `web.js`;
- the **671** chunks the lazy route component `Channel` (module 679528, 665 chunks) and the lazy `Search` page (module 804227, 18 chunks) load;
- the **7** chunks of the thread context-menu module 949488;
- the libdiscore WASM.

That is **1,060 chunks**, which include all of the main bundle. A browser downloads the same lazy sets the first time a user opens a channel or the search UI.

- Route constants were matched by the access pattern `Rsh.<KEY>`. The route table is exported only under `Rsh`.
- Tier A absence rests on **raw substring greps** over all 1,060 chunks, with parameter-agnostic patterns. Grepping the route-table dump alone would not be enough, because some table entries are `KEY:function(){…}` forms.
- The libdiscore WASM does issue HTTP: it bundles reqwest and imports `fetch`. Its only URL strings are `cdn.discordapp.com/bad-domains/…`. None of its strings matches any daemon route [L, `wasm` strings].

**Method and safety.** Static read only; nothing was executed. Bundle text was treated as data. No Discord API request was made, and no request carried credentials.

Traffic from this machine to `discord.com`, all unauthenticated static GETs:

| Requests | What | `User-Agent` |
|---|---|---|
| 1 | `discord.com/login` HTML | Chrome 159 UA |
| 382 | Initial chunks | bare `Mozilla/5.0` |
| 671 | Lazy chunks. 468 of them used the wrong file name (`<id>.<hash>.js`) and got the SPA's HTML fallback | Edge 159 UA |
| 468 | The same 468, refetched as `<hash>.js` | Edge 159 UA |
| 7 | Thread context-menu chunks | Edge 159 UA |
| 1 | libdiscore WASM | Edge 159 UA |

That is **about 1,530 requests** in total, in short bursts with up to 8 in parallel. userdoccers and discord.py-self were read through the GitHub API.

---

## 2. API version

| Fact | Evidence | Label |
|---|---|---|
| Every REST URL that starts with `/` gets the base `"https:"+GLOBAL_ENV.API_ENDPOINT+"/v"+GLOBAL_ENV.API_VERSION`, which is `https://discord.com/api/v9`. The hook adds it in one place, `prepareRequest`: `"/"===e.url[0]` then `e.url=(0,w.TP)()+e.url` | `web@3105973` (module 710612); `TP()` in module 620632 (`web@993190`); `login` `API_VERSION:9` | [L] |
| The string `v10` (`/v10`, `api/v10`) appears in **none** of the 1,060 chunks | grep | [L] |
| The Gateway uses `v=9` too | `client-profile-evidence.md` §2.5 | [L] |
| discord.py-self pins `INTERNAL_API_VERSION = 9` for REST and Gateway | `http.py:146` | [S] |
| The daemon: `API_BASE = "https://discord.com/api/v10"` on every request | `endpoints.rs:13` | repo |

The version claim does not depend on reading the lazy chunks. The base URL is assembled once and applied to every relative URL. **Every daemon REST request differs from the web client in its path prefix** [L].

---

## 3. Per-endpoint findings

### 3.1 `GET /users/@me`

- **Web: not a startup call.** READY carries `user`. The READY handler destructures `users`, `guilds`, `merged_members`, `private_channels`, `read_state`, `user_settings_proto`, `experiments` and `guild_experiments` [L, `web@7632395`, module 890662].
- `GET ME` call sites [L]:
  - `fetchCurrentUser({withAnalyticsToken})` sends `?with_analytics_token=true`. A hook calls it only when the user is authenticated and has no analytics token (`web@4782179`, module 269815; function in module 803306 `web@2839454`). READY normally supplies `analytics_token` [I].
  - Account switcher: `MULTI_ACCOUNT_VALIDATE_TOKEN` checks a *stored other* account with that account's `Authorization`, `retries:3` (`web@8996031`, module 429707).
  - SSO token verify (`web@2669301`) and an iOS-only invalid-token workaround (`web@7655717`).
- **The daemon** calls it first at startup, in v10, without the query [repo `client.rs:991`, `api.rs:381`]. A browser session's first REST requests do not include it [I].

### 3.2 `GET /users/@me/guilds` — Tier A, never

- No route-table entry. The only `@me/guilds` routes are `GUILD_LEAVE` (`/users/@me/guilds/${e}`), `USER_GUILD_SETTINGS(_BULK)`, `DM_SETTINGS_UPSELL_ACK`, `INTEGRATION_APPLICATION_IDS_FOR_MY_GUILDS` and the boost-slot routes. No chunk contains `@me/guilds"` or `` @me/guilds` `` [L].
- The guild list comes from READY `guilds` (up to 200 guilds per userdoccers [S]); later changes arrive as `GUILD_CREATE`/`GUILD_DELETE` [L].
- userdoccers documents the route as usable by users (`limit` 1–200, default 200) [S]. "Never" here means the web client does not use it, not that it fails.

### 3.3 `GET /guilds/{id}` — Tier B

- The `GUILD` constant (`/guilds/${e}`) is used only with `Bo.patch`: icon, settings, moderation and ownership transfer (`web@8122725`–`8125496`, module 727419) [L].
- The data comes from READY `guilds` and `GUILD_CREATE` [L].
- userdoccers: usable ("User must be a member") [S].
- The daemon's variant `GetGuild` has **no call site** outside `endpoints.rs` [repo].

### 3.4 `GET /guilds/{id}/channels` — Tier B

- `GUILD_CHANNELS` appears with `Bo.post` (create channel: `web@2686551` module 308528, `web@2700160`/`2700738` module 755584) and `Bo.patch` (batch reorder: `web@2737202` module 778858). No GET [L].
- Channels arrive in READY guild objects [L/S].
- For channels the client cannot see, op 38 `GUILD_CHANNELS_RESYNC` sends `{guild_id, obfuscated_channel_ids}` (`web@7640357`) [L]. This relates to IDENTIFY capability bit 15 (`client-profile-evidence.md` §2.6).

### 3.5 `GET /guilds/{id}/threads/active` — Tier A, never

- No route entry, and no chunk contains `threads/active` [L].
- userdoccers: "This endpoint is not usable by user accounts" [S]. The daemon already records it as bot-only (20002) and has no call site for it [repo `api.rs:1925`].
- **How the web client gets active threads:**
  - The Gateway. `GuildSubscriptionsStore.subscribeToGuild()` enqueues `{typing:true, activities:true, threads:true}` for the **selected** guild and flushes it as op 37 (§8). The server answers with `THREAD_LIST_SYNC`, which the stores consume (e.g. `web@7262191`) [L].
  - READY/`GUILD_CREATE` guild `threads` [S/I].

### 3.6 `GET /channels/{id}` — yes, narrowly

- `ThreadLoader.loadThread(id)`, module 353202 (`web@10931868`, GET at `web@10932627`) [L]:
  - It runs only when the channel id is absent from the store and the socket is connected.
  - Each id is fetched at most once per connection. A `LOADING`/`LOADED`/`NOT_FOUND` cache is cleared on `CONNECTION_OPEN`.
  - On 404 it dispatches `CHANNEL_DELETE`.
- For many ids at once the client uses `POST /threads/bulk` with `{thread_ids}`, not N GETs (`loadThreadsBulk`, same module) [L].
- `PrivateChannelActions.fetchChannel/openChannel` (module 308528, `web@2686712`) is another GET path [L]; its callers were not traced.
- **Trigger:** following a link to, or opening, a thread the client has not seen; then `CONNECTION_OPEN` when the selected channel is unknown [L].

### 3.7 `GET /channels/{id}/messages` — the main read call

**Builder** `MessageActionCreators.fetchMessages`, module 138399 (`web@2773348`–`2774350`) [L]:

```text
GET /api/v9/channels/{id}/messages?before=&after=&limit=&around=&preload=&feature=
```

- **Query order.** Null keys are dropped (`delete t[e]` when null; `web@989250`), so a typical URL is `?limit=N` or `?before=ID&limit=N`. superagent serialises object keys in insertion order: `before`, `after`, `limit`, `around` [L/I]. The daemon sends `limit` first [repo `endpoints.rs:308`].
- **Retries:** `retries:2`, applied only to 502/504/507/522/523/524/598/599 (§5) [L].
- **Local cache first.** `_tryFetchMessagesCached` returns without a request when the channel's messages are cached and ready [L].

**`limit` values** [L]:

| Use | `limit` | Where |
|---|---|---|
| Open a channel (initial fetch), open a thread's start, unread thread, stale refetch | `max(10, min(30, ceil(1.05 × ceil(H / (R × fontSize/16)))))`, where `H = max(window.innerHeight − 145, 400)` and `R` = 91 px (cozy) or 65 px (compact) | module 326337 `h()` (`web@8889350`), called by `MessageManager` module 123363 (`web@8861892`) |
| Scroll up/down ("load more") | `min(30, 2 × that value)` | chunk 695221@172727 |
| Jump to message, focus message, jump to present after a cache miss | 30 | `web@2772401`–`2773051` |
| Notification inbox "load more": up to **5 channels per batch**, `feature=notifications-inbox`, throttled **1,500 ms**; skips channels whose last message is older than 1 week | 50 | module 706341 (`web@9060143`), module 849077 |
| Media-thread viewer | 100 | `web@6019881` |
| Single message lookup | `limit=1&around={id}` | `fetchMessage`, `web@2773348` |

Worked values for `limit` (default 16 px font, browser chrome excluded) [I, arithmetic]:

| Window inner height | Cozy | Compact | Scroll page (cozy) |
|---|---|---|---|
| 720 px | 10 | 10 | 20 |
| 900 px | 10 | 13 | 20 |
| 1080 px | 12 | 16 | 24 |
| 1440 px | 16 | 21 | 30 |

**The classic `limit=50` is used only by the inbox batch** [L]. discord.py-self defaults to 50 because the API does [S].

**Triggers and pacing** [L]. `MessageManager` (module 123363) fetches on:

- `CONNECTION_OPEN` (the selected channel only);
- `CHANNEL_SELECT`;
- `CHANNEL_PRELOAD`;
- `THREAD_CREATE`/`CHANNEL_CREATE` for the selected channel;
- `GUILD_CREATE`, `THREAD_LIST_SYNC`, `CHANNEL_DELETE`, but only if the selected channel is not loaded;
- `LOAD_MESSAGES_SUCCESS` with `isStale`. This stale refetch is throttled to **one per channel per 10 s** (`D=10*SECOND`).

There is **no polling timer** for messages in this module.

**`after=0`.** No web call site passes `after` except from loaded message ids (`fetchMessages` callers listed above) [L]. The daemon's incremental page request falls back to `after=0` when a target has no increment cursor yet; that reads the **oldest** messages of the channel [repo `account_sync.rs:487`]. How often that fallback fires in production is in `docs/daemon-request-behavior.md`, not here. A browser never reads a channel oldest-first from its beginning [I].

### 3.8 `GET /channels/{id}/messages/{id}` — Tier B, not called

- `MESSAGE` is used with `Bo.patch` (suppress embeds, flags, attachments, edit) and `Bo.del` only (`web@2793768`–`2794607`, `web@4188737`) [L].
- userdoccers: "This endpoint is not usable by user accounts" [S].
- The web client and discord.py-self (`http.py` `get_message` → `logs_from(limit=1, around=id)`) both use `messages?limit=1&around={id}` [L][S].
- **The daemon already does this for user tokens.** `message_lookup.rs:104` builds `GetMessages{limit:1, around}` for `TokenKind::User`; `GetMessage` is used only for bot tokens [repo]. Both send `limit=1&around=…` in that order (web: `query:{limit:1,around:n}`) [L]. The only difference left is the API version (§2).

### 3.9 `GET /users/@me/channels` — Tier B, not called

- `USER_CHANNELS` appears only with `Bo.post`, to open or create a DM or group DM (`web@2680369`, `web@2681588`, module 308528) [L].
- DMs come from READY `private_channels`; updates arrive as `CHANNEL_CREATE`/`CHANNEL_DELETE` [L].
- userdoccers documents the GET as usable [S].

### 3.10 `GET /users/@me/guilds/{id}/member` — Tier A, never

- No route entry, and no `@me/guilds/${x}/member` string; only `…/member/ack-dm-upsell-settings` (a POST) exists [L].
- The current user's member object comes from READY `merged_members` (`web@7558333`, `web@7632395`), then `GUILD_MEMBER_UPDATE` [L].
- userdoccers lists the route with the OAuth2 scope `guilds.members.read` [S]. It is an OAuth2-app route, not a client route [I].

### 3.11 `GET /channels/{id}/threads/search`

Two callers, both in module 7909 (thread actions, `web@10934074`) [L].

**Archived list.** `loadArchivedThreads` (`web@10939149`) sends:

```text
?archived=true&sort_by=last_message_time&sort_order=desc&limit=25&tag=…&tag_setting=…&offset=N
```

- `retries:2`.
- It is skipped while a load for the same (channel, sort, tags) is in flight (`isLoading`).
- `sort_by` and `sort_order` are **fixed**: the `sortOrder` argument only keys the store.
- The caller is a hook in chunk 895851@1300. It requires `READ_MESSAGE_HISTORY` and fires on first render and on scroll ("can load more" uses the store's `nextOffset`) [L].

**Forum search box.** `searchThreads` (`web@10940137`) sends `?name=&tag=&tag_setting=`, with no `archived`, `limit` or `offset`.

- The caller debounces **350 ms** (`web@7268120`, module 435470) [L].

**Comparison with the daemon.** The daemon sends `archived` (`true`, `false` or omitted), `sort_by=creation_time`, `sort_order=desc`, `limit`, `offset` [repo `thread_listing.rs:126`].

- `sort_by=creation_time` and `archived=false` never occur in the web client [L].
- userdoccers' sort-mode table lists only `last_message_time` (default), `archive_time` and `relevance`. A footnote implies `creation_time` is also accepted, for `min_id`/`max_id` pagination [S].
- Limits: 1–25 (default 25); offset max 9,975 [S].

### 3.12 `GET /channels/{id}/messages/search`

The search UI lives in lazy chunks 369501, 220803 and 288507 [L].

**Search scope (`searchContext`), chunk 288507:**

- Inside a guild, the context is `GUILD`, with `guildId`. Under one special condition (`(0,s.ai)(guildId)`, not resolved), a guild channel gives `GUILD_CHANNEL` instead.
- Inside a DM or group DM, the context is `CHANNEL`. When a user setting (`r.Hu`, not resolved) is on, it is `DMS`.

**Endpoint**, legacy fetcher `MS`, chunk 369501 module 954687:

| Context | Request |
|---|---|
| `GUILD` and `GUILD_CHANNEL` | `GET /guilds/{guild_id}/messages/search`. `GUILD_CHANNEL` resolves the channel's guild first |
| `CHANNEL` (private channels only) | `GET /channels/{id}/messages/search` |
| `DMS` | tabbed fetcher `DX`: `POST /users/@me/messages/search/tabs` with JSON `{include_nsfw, channel_ids, tabs:{messages:{…, limit:25}}, track_exact_total_hits:true, …}` |

The dispatcher sends only `DMS` to the tabbed path (chunk 220803@20728).

**So for a guild channel the web client never calls `/channels/{id}/messages/search`.** It searches the guild and restricts it with `channel_id` from an `in:` token [L]. The daemon calls the channel-scoped route for guild channels too [repo `api.rs:1971`].

**Query**, built by module 822382 (`web@10454449`) [L]:

| Parameter | Source |
|---|---|
| `content` | Free text, joined |
| `author_id` | `from:` |
| `mentions` | `mentions:` |
| `has` | `has:` |
| `channel_id` | `in:`, an array |
| `min_id` / `max_id` | `before:`/`after:`/`on:`, converted to snowflakes |
| `pinned` | `pinned:` |
| `author_type` | — |
| Link, file type, file name filters | Keys taken from the token table |
| `sort_by`, `sort_order` | `nm()`: newest gives `timestamp`/`desc` (default), oldest `timestamp`/`asc`, relevance `relevance`/`desc` |
| `offset` | Pages of 25 |
| `include_nsfw` | Only after the user agreed to the guild's NSFW gate |
| `search_everywhere` | Optional |
| `search_session_id`, `search_query_id` | Only for discoverable guilds |

There is **no `limit` parameter** on the GET path. Pages are 25 (`getLimit:()=>25` on the tab path; the server default otherwise) [L/S].

**Indexing.** On HTTP 202 the fetcher retries after `Retry-After` seconds, or 5 s when that is 0 or absent, at most **5 attempts** (chunk 369501) [L].

**Trigger.** The user presses Enter in the search bar, or pages the results; each is one request [L]. Opening the search UI alone sends nothing to this endpoint [I]. The search chunks also contain `POST SUGGESTED_SEARCHES` with `{channel_ids, limit:20}` (chunk 220803) [L]; its trigger was not traced.

**Comparison with the daemon.** The daemon sends `content`, `offset`, `limit` (1–25), `sort_by`, `sort_order` [repo `endpoints.rs:340`]. The web client never sends `limit` on this GET, and it orders the parameters differently [L].

### 3.13 `GET /channels/{tid}/threads/{tid}` — Tier A, never

- No route `/channels/${x}/threads/${y}` exists in the table or in any chunk [L]. userdoccers has no such route either; its thread routes are `threads/search`, `threads/archived/*` and `thread-members` [S].
- The daemon's variant `GetThread` builds it with the **same id twice** (`endpoints.rs:237`–`242`). The variant has **no call site** outside `endpoints.rs`, so the daemon never sends it [repo].
- The web client gets one thread from `GET /channels/{thread_id}` (§3.6), `POST /threads/bulk`, READY/`THREAD_LIST_SYNC`, or `THREAD_CREATE`/`THREAD_UPDATE` [L].

### 3.14 `GET /channels/{id}/messages/{id}/events` — Tier A, never

- No route and no substring `messages/${x}/events` [L]. userdoccers has no such route [S].
- Scheduled events come from:
  - `GET /guilds/{id}/scheduled-events` (`fetchGuildEventsForGuild`, module 496092, `web@8077742`);
  - `GET /guilds/{id}/scheduled-events/{id}` (`fetchGuildEvent`);
  - Gateway `GUILD_SCHEDULED_EVENT_*` [L].

### 3.15–3.17 Archived-thread routes — Tier B

- `ALL_ARCHIVED_THREADS: (e,t) => /channels/${e}/threads/archived/${t}` and `MY_ARCHIVED_THREADS: e => /channels/${e}/users/@me/threads/archived/private` exist in the table (`web@2367084`, `web@2367151`). No call site was found in the 1,060 chunks [L].
- The client's archived-thread list uses `threads/search?archived=true` (§3.11) [L].
- userdoccers documents all three routes as usable:
  - public archived threads need `READ_MESSAGE_HISTORY`;
  - private archived threads need `MANAGE_THREADS` as well;
  - `before` is an ISO-8601 timestamp; `limit` is 2–100, default 50 [S].
- discord.py-self calls them and omits `limit` when it is 50 [S].
- The daemon's variants for #15–#17 have **no call site** outside `endpoints.rs`, so the daemon never sends them [repo]. The variants would always send `limit` (`endpoints.rs:350`).

### 3.18 `GET /channels/{id}/messages/{id}/reactions/{emoji}`

- `getReactors` (`ao`, module 649963, `web@10241092`) sends `GET REACTIONS(channel, message, "name:id" | unicode)` with `{limit, after, type}`; `type` is 0 for normal and 1 for burst [L].
- `MessageReactionsStore.getReactions(…, limit, type)` (`web@12225999`) fetches **once** per (message, emoji, type) per connection; the cache resets on `CONNECTION_OPEN`. It sends nothing while the user is lurking the guild [L].
- **Hover tooltip:** `limit=3` (chunk 254506@11963). The poll "voters" variant uses `POLL_ANSWER_VOTERS` instead [L].
- **The full reactors list** was not traced to a caller. userdoccers gives `limit` 1–100, default 25 [S].
- **The daemon's** variant `GetReactions` would send `limit` only, with no `type` [repo `endpoints.rs:352`]. It has **no call site** outside `endpoints.rs`, so the daemon never sends it [repo].

---

## 4. What the client fetches at startup and right after READY

A static read shows which handlers fire on `CONNECTION_OPEN` / `POST_CONNECTION_OPEN`. It does not show their exact wire order: handlers run in dispatcher order, and requests overlap. The order below is **[I]** unless marked.

**This list is a lower bound.** It traces the handlers that matter for the comparison. Other modules that handle `CONNECTION_OPEN` also contain REST calls whose triggers were not traced (row 16).

| # | When | Request | Method | Condition / note | Label |
|---|---|---|---|---|---|
| 0 | Page load | `discord.com/app` or `/channels/@me` HTML and about 380 asset chunks | GET | Static; no token | [L] login HTML |
| 1 | Store init without a stored token; after logout; on login reset | `/api/v9/experiments?with_guild_experiments=true` | GET | `AuthenticationStore` (module 46653) calls `et()` from `initialize()` only when `getToken()` is null (`web@11990428`), from logout (`web@11989684`), and from `LOGIN_RESET`/`FINGERPRINT` handlers. It obtains a fingerprint and sends `X-Fingerprint`/`X-Super-Properties` (`web@11988458`). A logged-in session gets `experiments`/`guild_experiments` in READY | [L] |
| 2 | Immediately | Gateway `wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream`, op 2 IDENTIFY, op 40 heartbeats | WS | See `client-profile-evidence.md` §2.5–2.7 | [L] |
| 3 | READY / READY_SUPPLEMENTAL | Guilds, channels, DMs, own members, read state, settings, experiments, relationships, users | WS | This replaces endpoints #1–#5, #9 and #10 (§3) | [L] `web@7632395` |
| 4 | `CONNECTION_OPEN` | op 37 `GUILD_SUBSCRIPTIONS_BULK` for the **selected** guild only: `typing`, `activities`, `threads:true`, plus member-list `channels` ranges when the member list is shown | WS | Module 661670 (`web@12121209`). Nothing is sent if no guild is selected | [L] |
| 5 | `CONNECTION_OPEN` | `/channels/{selected}/messages?limit=10..30` | GET | Only if a channel is selected and its messages are not cached (`MessageManager` G()) | [L] |
| 6 | `CONNECTION_OPEN` | `/channels/{id}` | GET | Only if the selected channel id is unknown, e.g. a deep link to a thread | [L] |
| 7 | `CONNECTION_OPEN` | `/science` | POST | The analytics store records the token, then flushes queued events through `requestIdleCallback` with a 1,500 ms timeout. A `CLIENT_HEARTBEAT` event is tracked immediately when foregrounded (module 903063) | [L] |
| 8 | `CONNECTION_OPEN` | `/users/@me/affinities/guilds` | GET | Only if the persisted `lastFetched` is older than 24 h (module 504047, `web@12074743`) | [L] |
| 9 | When consented | `/users/@me/affinities/v2/users` | GET | Requires `PERSONALIZATION` consent and `shouldFetch()` (module 404885) | [L]; [I] timing |
| 10 | When needed | `/users/@me/settings-proto/{type}` | GET | Loaded only for settings types not already in READY (`loadIfNecessary`, module 594061) | [L]; [I] timing |
| 11 | When a channel is read | `/channels/{id}/messages/{id}/ack` and bulk ack | POST | Read-state module 217366 | [L] endpoints; [I] timing |
| 12 | About 2 min | `/metrics/v2` | POST | Every 120 s, or at 100 queued metrics, only if any metric is queued (`web@8993780`) | [L] |
| 13 | 5 min after `POST_CONNECTION_OPEN` | `/users/@me/meaningfully-online` | POST | Status online/streaming; setting-gated; at most once per hour (persisted cooldown) (module 486917, `web@9046543`) | [L] |
| 14 | Hourly ± 6 min (first within 1–60 min) | `/science` with `CLIENT_TELEMETRY` | POST | `web@325326` | [L] |
| 15 | Every 15 min while foregrounded | `CLIENT_HEARTBEAT` event, sent in the next `/science` batch | POST | Module 903063 (`D=15*MINUTE`) | [L] |
| — | Sampled | `HTTP_REQUEST` analytics event | POST | Experiment `2026-04-http-request-sample`: sample rate 0 by default, 1e-4 in the variation (`web@3104834`) | [L] |
| 16 | Not traced | `GET /users/@me/billing/subscriptions` (module 379170), `GET /users/@me/billing/checkout-recovery` (908162), `GET /discoverable-guilds` (808097), `GET`/`POST` `/users/@me/gravity-*` (4106), `POST /dismissible-content/arbitrate` (971932) | GET/POST | These modules handle `CONNECTION_OPEN` and contain these calls. Whether the calls fire at startup was not traced | [L] presence; trigger unknown |

**Not on this list** [L]:

- `GET /users/@me`
- `GET /users/@me/channels`
- `GET /users/@me/guilds`
- `GET /guilds/{id}` or `GET /guilds/{id}/channels`

Within the traced handlers, a browser's REST traffic after READY is telemetry POSTs and acks plus one message GET for the open channel. Row 16 may add a few GETs (billing, discovery, gravity) [I]. None of them is a daemon endpoint. The daemon never sends any of the POSTs.

---

## 5. Client-side throttling and queueing (HTTP layer)

Module 620632 (`web@986817`–`993500`) [L]:

- **No proactive rate-limit bucket.** No chunk read contains the string `x-ratelimit` (case-insensitive), so the client never reads `X-RateLimit-*` headers to delay requests [L]. It reacts only to 429/503.
- **429/503.** A per-**exact-URL** queue (`g = new Map()`, keyed by `t.url`, the path without the query) holds further requests to that URL until `Retry-After` expires.
  - The wait is the header value, else the body `retry_after`, else 5 s.
  - It uses exponential backoff between 1 s and 60 s.
  - With `failImmediatelyWhenRateLimited`, the caller gets the error instead of a queued retry.
- **5xx retries** only for 502, 504, 507, 522, 523, 524, 598 and 599, with a backoff, only when the caller passes `retries`. Retries add `X-Failed-Requests: <n>`.
- **Feature-level pacing:**
  - stale message refetch: 10 s per channel;
  - inbox load-more: 1.5 s throttle;
  - forum search: 350 ms debounce;
  - archived-thread loads: one in flight per key;
  - reactor lists: once per key per connection;
  - search 202: ≤ 5 retries.
- Message loads are tied to UI events, so a user's request rate is bounded by how fast they click and scroll [I].

---

## 6. Request headers per call class

This confirms `client-profile-evidence.md` §2.4 against the hook in module 710612 (`web@3105973`–`3107000`) [L]. It adds two findings.

| Header | Which calls | Note | Label |
|---|---|---|---|
| `Authorization` | Every `/`-relative call | From the token store, unless the caller sets its own (account switcher) | [L] |
| `X-Super-Properties` | Every call | Recomputed per request | [L] |
| `X-Fingerprint` | Only while a fingerprint is stored | Normally logged-out only. `AuthenticationStore` removes it (`ei()`) on `LOGIN_SUCCESS` and `REGISTER_SUCCESS` (module 46653, `web@11992253`) | [L] |
| `X-Installation-ID` | When known | — | [L] |
| `X-Discord-Locale`, `X-Discord-Timezone`, `X-Debug-Options` | Every call | Timezone only when it resolves | [L] |
| `X-Routing-Key` | Only when set (developer option) | — | [L] |
| **`X-Discord-TC: sl-v1`** | Every call, **only in some experiment buckets** | Set from user experiments `2026-12-super-lettuce` (variation 1) or `2026-12-mega-lettuce` (variations 2–10). Absent for other users. **Not in the evidence doc §2.4** | [L]; the operator's bucket is unknown [I] |
| `Accept-Language` | **Set by JS only on desktop** (`isPlatformEmbedded`) | On the web, the browser supplies it. This resolves the "condition not resolved" note in the evidence doc §2.4 | [L] |
| `X-Context-Properties` (base64 JSON, e.g. `{"location":…}`) | Only calls that pass `context` | E.g. `POST /users/@me/channels` (open DM), `GET /experiments`. **None of the 18 GETs in the table pass it** | [L] |
| `X-Failed-Requests` | Retries after 5xx | — | [L] |
| `x-science-test: <uuid>` | The **first** `/science` POST of a page | — | [L] |
| `X-Captcha-Key`, `-Rqtoken`, `-Session-Id` | Replay after a 400 `captcha_key` | — | [L] |
| `prefetchKey` | Message GET only on a "nitro prefetch" path | Rare | [L] |
| `User-Agent`, `Sec-CH-UA*`, `Sec-Fetch-*`, `Referer`, `Accept-Encoding`, `Priority` | Browser-supplied | No `Origin` on same-origin GETs | [L] Fetch standard / [S] |

All 18 endpoint calls share one header class: the common hook headers, with no per-call extras.

---

## 7. Request volume of a normal session

No capture exists. These are code mechanics [L], with rates inferred from them [I].

### Idle, window focused, one channel open

| Traffic | Rate | Label |
|---|---|---|
| REST GET | No polling timer was found for messages, guilds or channels; updates arrive on the Gateway [L]. Other periodic GETs (§4 row 16) were not traced, so the idle GET rate is **not established**. It is likely low [I] | [L]/[I] |
| `POST /science` | Event-driven: one `CLIENT_HEARTBEAT` every 15 min and `CLIENT_TELEMETRY` hourly. About 0.1/min | [L] timers; [I] rate |
| `POST /metrics/v2` | At most 1 per 2 min, only when metrics are queued | [L] |
| Gateway op 40 | One per HELLO `heartbeat_interval` [S]. The commonly seen value is 41.25 s, about 1.5/min [I]. Also on each active-state change [L] | [L]/[S]/[I] |

### Browsing (switching channels and scrolling)

| Action | Requests | Label |
|---|---|---|
| Open an uncached channel | 1 × `GET …/messages?limit=10–30`. Cached channels send nothing | [L] |
| Open a channel in another guild | Adds 1 × op 37 | [L] |
| Read to the bottom | About 1 × `POST …/ack` | [I] |
| Scroll a page | 1 × `GET …/messages?before=…&limit≤30` | [L] |
| UI events | `POST /science` batches every ~1.5 s while events flow | [L] mechanism; [I] rate |
| Open a thread browser / forum and scroll | 1 × `GET threads/search` per page of 25 | [L] |
| Run a search | 1 × `GET …/messages/search` per query or page | [L] |

A user clicking through about 5 channels a minute produces roughly 5 GETs, about 5 ack POSTs and a few to 20 science POSTs. That is about **10–30 requests per minute**, with POSTs likely the majority, and only for minutes at a time [I].

### Daemon, for comparison

- `client-profile-evidence.md` §3.1 worked with an estimate of about 50 REST calls per 30 min. `docs/daemon-request-behavior.md` measured more: on 2026-12-09, account-sync runs sent at least 292–298 v10 GETs each, mostly `threads/search` pages each preceded by `GET /channels/{id}`, about one page every 4 s. A browser sends one `threads/search` page per user scroll (§3.11).
- Its startup requests include endpoints the web client does not GET (§4 "Not on this list") [I]. The daemon's actual order and rates are in `docs/daemon-request-behavior.md`.

---

## 8. Gateway session behaviour that matters for the comparison

| Topic | Web client | Label |
|---|---|---|
| URL / compression | `?encoding=json&v=9&compress=zlib-stream`, with one inflate context per connection | [L] (evidence doc §2.5) |
| Heartbeat | Op 40 `QOS_HEARTBEAT` `{seq, qos:{active, ver:32, reasons:["foregrounded"\|"rtc_connected"]}}`, sent every interval and immediately when the active state changes (`web@4722128`) | [L] |
| Op 41 | `{initialization_timestamp, session_id, client_launch_id}`, followed by an immediate heartbeat. Sent when the client heartbeat session (`client_heartbeat_session_id`) is created or replaced; that session expires after **30 min** unused (module 604594) | [L] `web@7647793`, module 903063 |
| Op 37 | Sent on `CONNECTION_OPEN`/`RESUMED`, guild or channel select, and member-list scrolling | [L] |
| Op 37 scope | Only the **selected** guild gets `typing/activities/threads:true`. Other guilds' subscriptions are cleared on `IDLE` and on reconnect | [L] |
| Op 37 framing | Payloads are split at 15,360 bytes | [L] `web@7639101` |
| Op 37 member ranges | Member-list `channels` ranges are kept per guild | [L] |
| Op 14 | `GUILD_SUBSCRIPTIONS` is in the opcode enum, but no sender was found. The client uses op 37 only | [L] |
| Op 34 `REQUEST_LAST_MESSAGES` `{guild_id, channel_ids}` | A sender exists on the socket; no caller was found in the chunks read | [L] |
| Op 43 `REQUEST_CHANNEL_INFO` | Sent as `{guild_id, fields:["status","voice_start_time"]}` once per guild (`hasRequestedStatuses`), for voice-channel statuses (module 52074, `web@5222188`). Its caller was not traced | [L] |
| Session lifetime | No timed re-IDENTIFY. RESUME when the last ACK was ≤ 3 min ago, else IDENTIFY. Reconnects come from op 7/9, network changes and wake from sleep | [L] (evidence doc §2.7, §5.1) |
| Session lifetime, practical | A browser tab lives for the tab's lifetime: hours to days, one IDENTIFY per page load | [I] |
| Lazy guild data | Data for unsubscribed guilds arrives through READY and `PASSIVE_UPDATE_V2`, not through REST | [S] (evidence doc §5.3) |

---

## 9. Implications for the daemon

All of these are [I], built on the [L]/[S] facts above. They are ordered by how often the difference shows on the wire.

1. **API version.** Every daemon request uses `/api/v10`; every web request uses `/api/v9`.
2. **Endpoints the web client never calls (Tier A):** #2 `/users/@me/guilds`, #5 `/guilds/{id}/threads/active` (also bot-only [S]), #10 `/users/@me/guilds/{id}/member`, #13 `/channels/{id}/threads/{id}`, #14 `/channels/{id}/messages/{id}/events`.
   - #13 and #14 are not documented Discord routes at all [S].
   - Of these, the daemon has call sites for #2, #10 and #14 (summary table). #5 and #13 are representable but never sent.
   - A user token that requests #2, #10 or #14 does something no official client does.
3. **Startup data the web client takes from READY instead of REST:** #1 `GET /users/@me` (side paths only), and Tier B #9 `/users/@me/channels`, #4 `/guilds/{id}/channels`, #3 `/guilds/{id}`.
   - The daemon has call sites for #1, #9 and #4; #3 is never sent.
   - Token #3's first recorded calls were `get_me` and `list_dms` (`client-profile-evidence.md` §3.1). A browser gets the same data from READY, without REST.
4. **Parameter shapes the web client never produces:**
   - `GET messages` with `after=0`, when a sync target has no cursor yet (oldest-first read);
   - `limit` of 50 on channel reads, and up to 100 (the web client uses 10–30, and 50 only for the inbox batch);
   - channel-scoped `messages/search` on guild channels;
   - `messages/search` with `limit`;
   - `threads/search` with `sort_by=creation_time` or `archived=false`.
5. **Volume shape.** A browser's traced REST traffic is telemetry and ack POSTs, with message GETs tied to clicks (§4, §7). The daemon's is GET-only, driven by RPC-started sync jobs, and spans many channels per job (`docs/daemon-request-behavior.md`). The nearest web analogue, the notification inbox, reads at most **5 channels per batch, 1.5 s apart, `limit=50`, `feature=notifications-inbox`**.
6. **Gateway.** Covered by the evidence doc. This document adds that the web client subscribes (op 37) only to the guild on screen. It never sends op 14.

## 10. Open points and how to close them

- **Tier B endpoints** (#3, #4, #8, #9, #15–#17) could still be called from one of the 5,944 chunks not read. Reading all chunks, or a capture, would settle this.
- **The exact startup order** and real request rates need a capture: a HAR from the operator's Edge, logged in, 10 min idle then 10 min browsing. Strip `Authorization` and cookies before sharing.
  The same capture also confirms:
  - `X-Discord-TC` (the experiment bucket);
  - the `limit` the operator's window produces;
  - whether `GET /experiments` occurs on a logged-in load.
- **The callers of op 34/43**, and the full-list caller of the reactors endpoint, were not found in the chunks read.
