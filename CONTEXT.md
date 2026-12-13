# discord-reader

A read-only window into Discord servers, channels, messages and threads for
LLM clients (MCP). It fetches on demand, caches what it fetched, and never
touches Discord's read state or writes anything.

## Language

### Reading and freshness

**Fetch**:
One on-demand retrieval of data from Discord. Fetching never marks anything read.
_Avoid_: crawl, sync, poll (for a single retrieval)

**Coverage**:
Message-ID intervals in a channel supported by contiguous retrieval
observations. Coverage is evidence of retrieval, not a claim of current live state.
_Avoid_: history, backlog

**Gap**:
An interval without confirmed retrieval evidence. A gap means "unknown",
never "nothing there" or proof that a message was lost.
_Avoid_: hole, missing (too vague)

**Backfill**:
Fetching a channel's older history, backwards from a known point. A channel's
backfill is `complete` only when we have reached the channel's first message.
_Avoid_: history scan

**Differential sync**:
Observing changes since a prior reading position. Only actually observed new
messages, edits or deletions count as changes; a recent-page refresh is not a complete history comparison.
_Avoid_: incremental fetch, delta

**Cursor**:
A resumable position within a specific listing or retrieval scope. Keeping
that position does not imply that an interrupted job restarts automatically.
_Avoid_: offset, bookmark

**Requested-window completeness**:
Retrieval evidence covers the specified channels and time bounds, and the
relevant observations can be classified without uncertainty. This does not imply complete history or current live state.
_Avoid_: fully synced (does not specify scope)

**Activity probe**:
A comparison of observed channel activity with prior reading progress.
Unobserved or never-read activity is not necessarily recent activity.
_Avoid_: new-message check (implies freshness)

**Metadata refetch**:
Retrieving missing addressing information for retained messages. It is
distinct from discovering older messages through backfill.
_Avoid_: full resync

**Tombstone**:
A recorded deletion: a message ID we observed being removed, kept so a later
diff can report "deleted" instead of silently omitting it.
_Avoid_: delete marker

### Addressing the user

**Inbox**:
The cross-server set of messages directed at the current user: direct
mentions, replies to their messages, role mentions that apply to them, and
@everyone/@here. Authorship alone does not exclude a message addressed to this account.
_Avoid_: feed, notifications (Discord's notification state is out of scope)

**Match kind**:
Why an inbox item matched: `direct` (mentioned by ID), `reply` (replies to the
user's message), `role` (mentions a role the user holds), `everyone`
(@everyone/@here). One message can match for several reasons; the strongest is
reported first.
_Avoid_: reason, type (overloaded)

### Auth and capability

**Credential kind**:
Whether the daemon authenticates as a `user` account or a `bot`. Endpoints
Discord restricts to one kind (e.g. bot-only search) are declared, not guessed.
_Avoid_: auth mode

**Capability**:
Declared support and limitations of a reader operation under a credential
kind. A capability does not prove current permissions or successful live acceptance.
_Avoid_: feature flag

**Client profile**:
How the daemon presents itself to Discord: `reader` names the daemon openly,
`browser` mimics the Discord web client. One profile sets the REST headers, the
Gateway handshake and IDENTIFY for the whole process. It is separate from the
credential, which can rotate. Its Gateway `capabilities` bitfield is not a
**Capability**.
_Avoid_: fingerprint (only the browser profile has one), user-agent mode

**Gateway observation switch**:
The operator's setting that decides whether and how the daemon may open
Discord Gateway sessions: `on_demand` (one short session per requested
refresh), `disabled` (none) or `persistent` (one **persistent session**).
When no session may be opened, a requested refresh is skipped, not failed:
the answer comes from the retained observation and says it was not refreshed.
_Avoid_: kill flag

**Persistent session**:
The one long-lived Gateway session of a process in `persistent` mode. It
behaves like a web client left open and away: it only listens, resumes after
a drop, and folds what it hears into the cache. It never causes a REST
request.
_Avoid_: listener, bot connection, subscription (it subscribes to no guild)

**Live**:
The **persistent session** is ready, has heard from Discord within two
heartbeat intervals plus a margin, and its cache writer works (it has not
panicked, and its recent writes did not all fail). Only a live
session answers for Discord; otherwise the daemon falls back as if there were
no session and says so.
_Avoid_: connected (a connected session may be stale), online (a presence)

**Session-backed**:
An answer, or a skipped refresh, that relies on a **persistent session** of
the same account having been **live**: now, or within one **inventory refresh
interval** (also in an earlier process, from its persisted record).
_Avoid_: cached (a cached answer may come from REST)

**Known gone**:
A target the live **persistent session** proves no longer readable: its guild
was left, or its channel or thread was deleted, or it is absent from a guild
whose channels were all listed. Absence alone proves nothing anywhere else.
Known-gone targets are skipped, never deleted.
_Avoid_: stale target, dead channel

**Traffic policy**:
The operator's limits on the Discord traffic the daemon starts by itself:
whether account discovery crawls thread search (**thread discovery**), and how
long the **inventory** answers from the cache before Discord is asked again
(the **inventory refresh interval**). It also fixes the **ceilings** a
caller's account-sync budgets are lowered to. Tools a caller invokes
explicitly are not limited by it.
_Avoid_: rate limit (Discord's 429 handling is separate), throttle

**Inventory cycle**:
One pass of account discovery over the **inventory**, possibly split across
rounds. It is fresh for one **inventory refresh interval** from its start. A
guild or DM listing that failed for good is retried alone an hour after it
failed, while the rest of the cycle stays fresh.
_Avoid_: crawl (that is the thread-search crawl), scan

**Unseen activity**:
A target already read whose known last message is newer than both what is
held and what a page reaching the newest message already looked for; or a
never-read target where the **persistent session** or the mentions inbox poll
saw a message newer than any such page; or a target with an unread mention
(the newest mention of the account itself or reply to it the poll saved
there, above both marks, until a round reads one page of the target; role,
@everyone and @here mentions only raise activity). A round reads every mentioned target first,
before DMs and both lanes; the other unseen activity takes turns with active
DMs in the priority lane.
_Avoid_: unread (that is the account's read state)

**Unfollowed thread**:
A public or announcement thread (forum and media posts included) no account
round has read, for which the
account's retained Gateway observations hold neither an acknowledged read
state nor the account's own thread membership. A page saved on request or by
a crawl does not make it followed. The fair lane leaves it out; it stays a target, and is
read when it shows **unseen activity** (such as a mention), when a round names
it, on request, or in a priority turn every other target has left free; it
comes last in the priority lane's remaining group.
_Avoid_: unjoined thread (membership is not asked for, only inferred), ignored thread

**Inventory**:
What the account can see, as read from Discord's listings: its guilds, each
guild's channels, and its DM channels. It says where messages may be, not what
they contain.
_Avoid_: index, catalogue

### Failure

**Error source**:
The origin of a reading failure, such as Discord, transport, input validation
or the cache. A failed observation never means a completed empty observation.
_Avoid_: error type (too generic)

**Retryable**:
Whether retrying the identical request may succeed later. Rate limits and
transport blips are retryable; permission errors and bot-only endpoints are not.
_Avoid_: transient

**Rejected credential**:
Discord refused the credential itself (HTTP 401, or Gateway close 4004), not one
resource. It is terminal for the process: no new Discord request starts, and it
never blames, blocks or records a gap for the target being read.
_Avoid_: unauthorized target, 401 block
