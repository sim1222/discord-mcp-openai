# REST request shapes

This document describes the parameters the daemon sends on its Discord REST
requests, and why. The daemon stays GET-only and builds every URL from
`DiscordRequest` (`crates/discord-api/src/endpoints.rs`). Within those limits,
each request uses the form the official web client produces for the same
endpoint.

The web client's behaviour comes from a static read of web build 692354
([web client request behavior](web-client-request-behavior.md), research task
W1). No value here was confirmed by a network capture. Facts that the static
read could not settle are marked *inferred*. The daemon's earlier shapes are
recorded in [daemon request behavior](daemon-request-behavior.md).

## API version

- Every REST request goes to `https://discord.com/api/v9` (`API_BASE`). The web
  client uses v9 for every REST call, and the Gateway connection already uses
  `v=9`.
- `API_BASE` is the only place the REST version is set.
- **v9 and v10 response shapes.** The daemon parses these fields:
  - users, guilds, channels and threads, including `thread_metadata` and the
    thread member;
  - messages: references, snapshots, reactions, embeds, attachments,
    `interaction`, `flags`;
  - thread search: `threads` and `has_more`;
  - message search: `messages` and `total_results`;
  - error bodies and 429 bodies: `code`, `message`, `errors`, `retry_after`,
    `global`.

  Discord kept v10's changes small apart from the message-content restriction
  ([discord-api-docs discussion #4510](https://github.com/discord/discord-api-docs/discussions/4510)).
  That restriction applies to bots, and the daemon reads with a user token. No
  field listed above changes between v9 and v10.
  - This check is documentary: it was not compared against live responses.
  - No v9-specific shape was found, so no v9 fixture was added. Unknown fields
    are ignored, as before.

## Message history pages (`GET /channels/{id}/messages`)

**Page size.** A request never asks for more than 50 messages
(`MAX_MESSAGES_PER_PAGE`).

- **Accepted deviation.** A plain channel read of 50 is not a web shape.
  - The web client sends `limit=50` only in its notification-inbox batch. That
    request also carries `feature=notifications-inbox` and covers at most 5
    channels per batch, 1.5 s apart.
  - Its plain channel reads use 10–30, and its scroll pages at most 30.
  - The daemon keeps 50 for every class below, so `?limit=50` and
    `?before=M&limit=50` stay outside the web client's distribution. Capping
    the account round at 30 would cost about 1.7 times as many backfill
    requests.
  - The daemon never adds the `feature` parameter: it would pose as the inbox.
- `DiscordRequest::path()` refuses a larger page (`MessagePageTooLarge`) before
  anything is sent. It also refuses a `before`, `after` or `around` cursor that
  is not a snowflake.
- Callers clamp their own page size to 50 before they build the request. They
  validate the answer against that same size, so a full page of 50 is never
  mistaken for the start of a channel.

| Call class | `limit` sent | Default |
|---|---|---|
| `recent_messages`, `messages_before`, `messages_after` | the caller's `limit`, at most 50 | 50 |
| `read_thread` | the caller's `limit`, at most 50 | 50 (was 100) |
| `message_context` sides | `before` / `after`, at most 50 each | 20 each |
| `search_messages` with `refresh=true` | 50 | — |
| `list_mentions` / `list_replies` with `refresh=true` | 50 per channel (the web inbox batch size) | — (was 100) |
| `start_account_sync` message round | `page_size`, at most 50 | 50 (was 100) |
| `start_sync` recent scopes | 50 | — |
| Single message: `get_message`, reply previews, refetch | `limit=1&around=M` | — |

The tools still accept `limit` and `page_size` up to 100, so existing callers
keep working, but one read returns at most 50 messages. `recent_messages`,
`messages_before`, `messages_after` and `read_thread` report the size used as
`effective_limit`, and their cached fallbacks return at most 50 messages too.

**Parameter order.** The daemon follows the web client's key order: `before`,
`after`, `limit`, `around`. Absent keys are left out. Typical requests:

- `?limit=50`
- `?before=M&limit=50`
- `?after=M&limit=50`
- `?limit=1&around=M`

### Paging direction of the account round

The web client reads a channel newest page first, pages backwards with
`before=`, and sends `after=` only from a message it has already loaded. The
account round now does the same.

- A target with no cursor in its lane reads the channel's **newest page**
  (no `before` / `after`). Earlier builds sent `after=0` for an `incremental`
  target that had never observed a message, which read the channel's oldest
  messages. That request is gone.
- A newest page starts the target's history exactly as an unfetched target's
  first page does:
  - The page proves coverage from its oldest to its newest message.
  - `increment_after` becomes the newest message, unless an incremental cursor
    already exists. An existing cursor is kept, so a pending range above it is
    never skipped.
  - `backfill_before` becomes the oldest message, replacing any older value, so
    the backfill continues directly below the page.
  - A full page leaves history `partial`, and backfill continues with `before=`.
  - A short page leaves history `history_access_unknown`. It claims no coverage
    below its oldest message.
  - An empty page moves no cursor. A never-observed target keeps both unset
    and is checked again in five minutes with the same newest-page request;
    an existing cursor is kept.
- Pages with a cursor are unchanged: `before=` backfill pages and `after=`
  incremental pages alternate while history is pending.
- **Targets from the `after=0` era.** A target that already holds an
  `increment_after` from the oldest-first walk keeps paging forward with
  `after=` that message until it reaches the present.
  - `after=` from a message already seen is a web shape, and coverage stays
    contiguous.
  - It is still a forward crawl of the whole history: a volume pattern, not a
    request shape.
  - A `partial` target with an incremental cursor but no backfill cursor reads
    one newest page, then alternates as usual.

## Thread listing (`GET /channels/{id}/threads/search`)

Every thread search uses the web client's archived-thread list form:

```text
?archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset=N
```

- `limit` is always 25. `offset` advances by the rows consumed, like the web
  client's `nextOffset`.
- `sort_by=creation_time` and `archived=false` are no longer sent. Neither
  occurs in the web client.

**What callers lose: active threads.**

- `list_threads` with `filter="active"`, or with `include_archived=false`, now
  fails with `unsupported_filter` and sends nothing.
- `filter="all"`, the default, lists archived threads only. Its coverage
  reasons include `active_threads_not_listed`.
- `limit` below 25 no longer trims the page; `effective_limit` is 25.
- Account discovery used the search without `archived`, which returned active
  and archived threads. Its thread search now finds archived threads only.

**How active threads are still found, with no extra request.**

- **Starter messages.** A message that starts a thread carries the thread
  object (`Message.thread`).
  - Saving a page of a parent channel that the daemon fetched anyway caches
    each thread the page announces. This covers the account round,
    `recent_messages`, `messages_before`/`after`, `message_context`, refreshes
    and `start_sync`.
  - The thread also becomes an account target beside its parent, for every
    account whose ledger already holds the parent. It takes the parent
    target's generation and guild, as a discovered thread would.
  - An existing target keeps its cursors, status and schedule.
  - A thread object that is not a thread (kind 10–12) of the page's channel is
    skipped without failing the page.
  - Scope filters are not applied when the thread is added; the round applies
    them when it selects targets.
  - Archived threads announced on a page are enrolled too. A deep backfill of
    a busy channel can therefore add many due thread targets at once, where
    discovery adds at most 25 per parent per refresh.
- **Gateway observation** (`get_read_state` with `refresh=true`) records
  READY's guild `threads`. Whether READY lists every active thread a user
  account can see is not established (*inferred*: probably not).
- **What stays invisible until it is archived:** forum and media posts, whose
  parent has no message pages to carry a starter, and threads whose starter
  message falls outside the pages fetched.
- With `DISCORD_GATEWAY_OBSERVATION=disabled`, only starter messages remain.
  `list_threads` and `get_account_coverage` then add the coverage reason
  `active_threads_unobserved`.

**Cursors of the old order.** List cursors now carry the tag
`archived_threads`. A `threads:…` cursor from an earlier build counted its
offset in the old order (creation time, active and archived), so resuming at it
could skip threads.

- `list_threads` refuses such a cursor with `invalid_cursor`.
- Account discovery restarts that parent at offset 0, so a cycle interrupted
  across the upgrade re-reads the parent's first pages instead of skipping
  threads.

## Message search

The daemon routes a search the way the web client does.

| Channel | Request |
|---|---|
| Server channel or thread | `GET /guilds/{guild_id}/messages/search?content=Q&channel_id=C&sort_by=…&sort_order=…&offset=N` |
| DM or group DM | `GET /channels/{channel_id}/messages/search?content=Q&sort_by=…&sort_order=…&offset=N` |

- **Free text only.** `content` is the caller's query, unchanged.
  - The web client parses the operators `from:`, `mentions:`, `has:`,
    `before:`, `after:`, `during:`, `in:` and `pinned:` into parameters of
    their own (`author_id`, `mentions`, `has`, `min_id`/`max_id`, …) and sends
    only the remaining text. Sent as text, an operator would not filter.
  - The daemon does not parse them. A query with an operator at the start of
    any word, in any case, is refused with `invalid_params` before any request,
    the guild lookup included. A colon inside a word (`login:`) is free text.
  - The query is encoded as one query value, so `&` or `=` in it cannot add a
    parameter.
- **The channel's guild** comes from the cache.
  - For a channel the cache does not know, one `GET /channels/{id}` finds the
    guild, as the web client does for an unknown channel. The answer is
    cached.
  - A channel without a guild must be a DM (1) or group DM (3).
- **No `limit` is sent.**
  - Discord's page is 25 results (`MESSAGE_SEARCH_PAGE`), and `next_cursor`
    steps by 25.
  - `offset` (RPC only) and `next_cursor` must be multiples of 25; anything else
    is an `invalid_params` error with nothing sent.
  - `search_server_side` still accepts `limit` (1–25) but returns the whole
    page.
- **Order.** Only the web client's three orders are accepted:
  - `timestamp`/`desc`, the default;
  - `timestamp`/`asc`;
  - `relevance`/`desc`.

  Any other pair is an `invalid_params` error.
- **Parameter order** (*inferred*). It follows the order of the evidence table:
  `content`, `channel_id`, `sort_by`, `sort_order`, `offset`. The static read
  did not settle the exact order, or whether the web client sends `offset=0`
  on the first page. The daemon sends it.
- **Index not ready.** While Discord indexes a guild it answers HTTP 202 with
  code 110000 and `retry_after`.
  - `search_server_side` then returns the retryable error `index_not_ready`
    with `discord_code` and `retry_after_ms`, as thread listing does, instead of
    zero results. A body without `total_results` gets the same error, with
    `discord_code` null.
  - The daemon does not retry. The web client retries after `Retry-After`
    (5 s by default) up to 5 times; a caller can do the same.

## Mentions inbox (`GET /users/@me/mentions`)

The mentions inbox poll (`DiscordRequest::GetRecentMentions`) sends the
notification inbox's form of `fetchRecentMentions` (module 378939):

```text
?limit=25&roles=true&everyone=true&feature=notifications-inbox
?before=M&limit=25&roles=true&everyone=true&feature=notifications-inbox
```

- The web client builds the query as
  `{before, limit, guild_id, roles, everyone, feature}`. Null keys are
  dropped (`web@989250`). The inbox passes no `guild_id` and no `before` on
  the first page, so the daemon sends neither.
- `limit` is always 25 (`RECENT_MENTIONS_PAGE`). A page shorter than 25 is
  the last, as the web client's `hasMoreAfter: n.length >= 25` has it.
- `before` is the oldest mention the poll has read. It is validated as a
  snowflake, like every other cursor.
- `roles` and `everyone` are `true`, the inbox filter's defaults. A person
  can turn them off in the inbox; the daemon has no such setting (*inferred*:
  most accounts keep the defaults).
- The route has no major parameter. It shares the `GET /users/@me/mentions`
  bucket key with nothing else.
- The web client sends it with `retries: 2`, which apply only to 502, 504,
  507, 522, 523, 524, 598 and 599 (see
  [web client request behavior](web-client-request-behavior.md) §3.7 and
  §5). The daemon does not retry a 5xx; the next poll reads again.

## Removed request

`GetReactions` (`GET …/reactions/{emoji}`) had no call site and sent a shape
the web client never sends (`limit` without `type`). It was removed, together
with its emoji path encoding.

## Unchanged

- `GET /users/@me/guilds?limit=200` (discovery and `list_guilds`) still sends
  `limit=200`. The web client never calls this route. Discovery requests
  belong to a separate change.
- The other variants without a call site (`GetGuild`,
  `GetGuildActiveThreads`, `GetThread` and the three archived-thread routes)
  are unchanged.
