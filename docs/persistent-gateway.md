# Persistent Gateway session

**Status: implemented; code-reviewed (two scopes), review fixes applied;
not deployed.** This was the amended plan after the plan review (CONDITIONAL
GO); it now describes the code. Where the code differs from the plan, the
section says so (§5.4 mention bound, §6.3 DM snapshot, §6.4 identity, §10
ports). §14 maps every review item, of the plan review and of the code
review, to where it is folded in, or why it is deferred.

**Amended 2026-12-13 after the stage 2 attempt of 2026-12-12 (§15).** The
`browser` profile's persistent session was closed with 4003 162 ms after
READY, 61 ms after it turned `ready`. Since then the persistent session heartbeats with op 1 under every
profile (§3.4); every frame sent and every op received except a dispatch is
logged at `info` (§8.2); and the store lets a waiting bounded caller take the
writer between another caller's back-to-back writes (§3.6). The cause of the
4003 is not established. **Decided 2026-12-13 (§15.4):** an IDENTIFY counts
as ready only at its session's first heartbeat ACK after READY (§3.6), and a 4003 or an op 9 `d:false` within the first minute after READY
stops the session for the life of the process (`closed_after_ready`, §3.7).

Base: branch `sim1222/persistent-client-like-gateway`, fast-forwarded from
`de9e7fe` to `1e6cbeb` (gateway-off switch, P3 request shapes, P1+P2 traffic
policy).

Labels [L], [S] and [I] are those of
[client-profile-evidence.md](client-profile-evidence.md): live first-party,
third-party, and inferred.

## 1. Goal

Behave like a web client that is left open and away:

- one Gateway session per process;
- IDENTIFY once, RESUME on reconnect;
- no presence updates;
- fold READY and dispatch events into the local cache, so REST is used only
  where activity is known.

The daemon stays read-only towards Discord. The session writes only to the
local SQLite.

**What turning it on tests (S17).** Tokens #3 (reader profile) and #4
(browser profile) died on, or right after, a **single** IDENTIFY.
`persistent` mode cuts IDENTIFYs from up to 96 a day to about 1, but the first
IDENTIFY after the switch is the same payload. Enabling `persistent` therefore
tests whether one IDENTIFY from this client is fatal, and it may cost the
token. The rollout (§9) is gated for that reason.

**Non-goals in this iteration:**

- op 37 guild subscriptions (§4);
- storing message bodies from events (§5.3);
- zlib-stream transport compression and the `qos_token`;
- activity-gated rounds (Q7, deferred; only the narrow S13 change is made,
  §6.7);
- answering `list_guilds` and `list_channels` from the session (N7,
  follow-up).

## 2. Mode (requirement 1)

`DISCORD_GATEWAY_OBSERVATION` takes `disabled | on_demand | persistent`.
`enabled` stays accepted as an alias of `on_demand`. Matching ignores case and
surrounding spaces, and an empty value counts as unset. Any other value stops
startup and names the variable.

| Value | Gateway sessions |
|---|---|
| `on_demand` (default; also `enabled`, unset or empty) | Unchanged: `get_read_state(refresh=true)` opens one short session |
| `disabled` | Unchanged: never |
| `persistent` | Exactly one long-lived session per process, started at startup. No one-shot session ever |

- **The default stays `on_demand`,** as the task requires. Production sets
  `disabled` today; the rollout (§9) decides when to move it.
- **Reported value (Q5).** `get_capabilities.gateway_observation` reports the
  canonical name: `on_demand`, `disabled` or `persistent`. `enabled` stays an
  accepted alias but is no longer reported. The revision 12 notes in the
  contract list the rename, so schedulers comparing against `"enabled"` are
  updated.
- **`persistent` requires `DISCORD_TOKEN_KIND=user`.** With a bot token,
  startup stops with an error naming the variable.

### One session, enforced

`GatewayObservation` (`crates/discord-reader-daemon/src/gateway_observation.rs`)
stays the single gate.

- **The gate is a non-`Copy` struct built once in `main` (S16).** It owns the
  mode, the once-flag (`AtomicBool`) and the one-shot's slot (a
  `tokio::sync::Mutex`). No process-wide `static`, so tests do
  not depend on each other's order.
- It has two entry points:

  | Entry point | `on_demand` | `disabled` | `persistent` |
  |---|---|---|---|
  | `observe(observer, ledger)` (one-shot) | takes the slot, then calls `observe_account` unless a hold is on record | refused | refused |
  | `start_session(starter, ledger, …)` | `None` | `None` | takes the session lock, then starts the session, **at most once per gate** |

- **One per client, one per database.** Below the gate, a `DiscordClient`
  starts at most one session (a second call fails with
  `SessionStartError::AlreadyStarted`), and the session ledger lets one
  process per database IDENTIFY (§3.2, S-4).
- **Clippy.** `crates/discord-reader-daemon/clippy.toml` already disallows
  `AccountObserver::observe_account`. It also disallows
  `GatewaySessionStarter::start_gateway_session`. `lib.rs` and `main.rs` keep
  `#![deny(clippy::disallowed_methods)]`, and only the two gate methods carry
  `#[allow]`.
- **`observe` refuses without touching the observer.** It answers
  `Observed` or `Refused(reason)`: `gateway_observation_disabled` outside
  `on_demand`, else the hold on record that keeps the one-shot from
  IDENTIFYing (§3.7): `gateway_holds_unreadable`,
  `credential_rejected_on_record` or `required_action_on_record`, in that
  order. The ledger is a parameter, so no caller can reach `observe_account`
  without its holds. `observe_account` takes the ledger as a `HoldLedger`
  and records there what the one-shot meets (§3.7).
- **One one-shot at a time, until its task ends (A N1).** `observe` takes the
  slot's owned guard before it checks the holds and hands it to
  `observe_account` as the session's `lease`. The session's task keeps the
  lease until the session has ended, its socket closed, also when the caller
  stopped waiting after IDENTIFY. The next `refresh=true` therefore waits,
  then sees a hold the previous session recorded, and two one-shots never
  overlap. A caller that stops waiting before IDENTIFY still abandons the
  session (nothing sent), which frees the slot at once. The task is bounded:
  30 s for connect and READY (`OBSERVATION_TIMEOUT`), at most 1 s per hold
  write, and 1 s for the close. `get_read_state` serializes its callers on
  `api.rs`'s `observation_lock`. A caller whose predecessor gave up holds
  that lock while it waits for the slot, so the calls queued behind it,
  `refresh=false` included, can wait up to that bound longer than before.
  `ping` and the other tools do not take either lock.
- **Persistent consumers.** In `persistent` mode `observe` is refused, so
  `get_read_state` and every other observation consumer reads the live session
  state (§6).

## 3. Session lifecycle (requirement 2)

### 3.1 States

| State | Meaning |
|---|---|
| `connecting` | Opening the socket, waiting for HELLO, or IDENTIFY sent and READY not yet received |
| `ready` | READY or RESUMED received; dispatches flow |
| `resuming` | Reconnecting to `resume_gateway_url`, or RESUME sent and RESUMED not yet received |
| `backing_off` | Waiting before the next connect, RESUME or IDENTIFY |
| `capped` | The next step would IDENTIFY, but a cap defers it: the daily cap, or two IDENTIFYs in the window without READY (§3.6) |
| `held` | The session ledger holds IDENTIFYs off: a credential rejection or a required action on record or counted in this process, holds unreadable at startup, or another process holds the session lock (§3.2, §3.7). Looked at again every 10 minutes; never connects meanwhile |
| `stopped_fatal` | Fatal close, rejected credential, a required action, a READY that does not parse, or an internal error (§3.7). Never reconnects in this process |
| `stopped` | Shut down with the daemon |

`ready` is the state, not the health. Whether the session is **live** is
decided from evidence (§6.1, B2).

### 3.2 Startup

- The session starts once, after the store has opened and the RPC socket is
  bound, and only in `persistent` mode.
- **It never connects with a rejected credential.** The latch is checked
  before every connect, right before IDENTIFY or RESUME, and at every
  heartbeat (§3.7, S5). While the session waits (`backing_off`, `capped`,
  `held`), it wakes at least once a minute to check the latch, so a REST
  rejection stops it within a minute (N8).
- **Admission before connect (§3.6).** Before it opens a socket for an
  IDENTIFY, the session asks its `SessionLedger` to admit the IDENTIFY. The
  session lock of another process holds it (`held`, `session_lock_held`);
  so does a hold, first as this process counts it (`ping`'s view: holds
  unreadable at startup, `gateway_holds_unreadable`, until a restart reads
  them, or a hold learned here whose write failed), then as the store has
  it (A N4); the cap or the spacing defers it; a ledger that cannot answer
  keeps it disconnected (`backing_off`, `identify_log_unavailable`).
- **One process per database (S-4).** The daemon's ledger holds a lock: the
  SQLite sidecar `<database>.gateway-session.lock`, held in an exclusive
  transaction for the life of the process (the OS releases it if the process
  dies). The gate's `start_session` takes it before it starts the session
  (B N-4), so a session that stops before its first admission (a credential
  latched at start) still holds it. Taking it there is best effort: another
  holder or a store error is logged, and every admission tries again. A
  second daemon on the same database stays `held` (`session_lock_held`) and
  never connects. An in-memory database always gets the lock.
- The connect uses the profile's Gateway URL and handshake headers, the same
  as the one-shot. Messages and frames above 128 MiB are refused by the
  socket (a transport error).

### 3.3 IDENTIFY and presence

- IDENTIFY uses the configured client profile: `capabilities`, `properties`,
  `compress:false`, `client_state:{"guild_versions":{}}`.
- **Presence (S18b, coordinator default, user to confirm).** Every persistent
  IDENTIFY, for both profiles, carries:

  ```json
  {"status":"idle","since":<IDENTIFY time, Unix ms>,"activities":[],"afk":true}
  ```

  - The user asked for "always away". `idle` with `since > 0` and `afk:true`
    is what an AFK web client reports [L] (evidence §2.6, §5.2). The
    third-party default `unknown` is never sent by the web client, and if it
    resolves to the saved status the account would show online 24/7 [I].
  - `afk:true` keeps mobile push notifications flowing [S]/[I].
  - Whether `idle` overrides a saved `dnd` or `invisible` status is [I].
  - The value is built in one function (`client_profile::away_presence`), so
    changing it is a one-line change.
  - This deviates from the task text, which fixed
    `{"status":"unknown","since":0,…}`; the coordinator chose `idle` (§12).
- **Q1.** `persistent` is allowed with both profiles. `reader` + `persistent`
  has a web-like lifecycle, but its identity is openly non-web (no `Origin`, no
  `User-Agent`, reader properties). The `reader` one-shot IDENTIFY stays pinned
  byte-for-byte; only the persistent IDENTIFY adds the presence.
- No operation after IDENTIFY ever changes presence (no op 3).

### 3.4 Heartbeat

- **Dialect: op 1 under every profile (amended 2026-12-13, §15).** The
  persistent session sends `{"op":1,"d":<seq>}` with the last sequence, also
  under the `browser` profile, which sent op 40 here until 2026-12-12. Its
  first persistent session was closed with 4003 162 ms after READY (§15).
  Public sources name no prerequisite for op 40 (§15.2). However, the web
  client pairs it with an IDENTIFY `qos_token` and op 41, and this client
  sends neither. No public client is shown keeping that combination alive.
  op 1 is documented as accepted from every client [S], so it removes that
  variable. **It is not a proven fix.** It is a named deviation (§12).
  - The `on_demand` one-shot of the `browser` profile keeps op 40 [L]:
    `{"op":40,"d":{"seq":<seq>,"qos":{"active":false,"ver":32,"reasons":[]}}}`.
    The shape and `ver:32` are [L]. The web client's `reasons` holds only
    `foregrounded` and `rtc_connected`, and `active` is whether `reasons` is
    non-empty, so an unfocused tab without a call sends exactly this [L]
    (§15.2). The one-shot lives under a minute and has not met a 4003.
  - `reader`: op 1, as before.
- **Interval.** From HELLO `heartbeat_interval`, which must be within
  1–600 s (N13). A first frame that is not HELLO, a HELLO without a valid
  interval, or no HELLO within 30 s closes the socket with 4000 and counts as
  a transport failure; nothing was sent, and the IDENTIFY admission is
  released. The first heartbeat is sent after `interval × jitter`, jitter
  uniform in [0, 1) [S]. Later beats follow every `interval`.
- **op 1 from Discord.** Answered at once with a heartbeat: op 1 in the
  persistent session, the dialect's in the one-shot. This resets the next
  beat to `interval` later.
- **Zombie connection.** If a beat is due while the previous one is still
  unacknowledged (no op 11), the session closes the socket with **4000**, which
  keeps the Gateway session resumable, and reconnects (§3.5).
- **Bounded sends (B2).** Every send and close has a timeout (10 s for a
  frame, 1 s for a close). A timeout is a transport failure. A stuck socket
  can therefore never stop the loop.
- **Latch check (S5).** At every beat the session checks the credential latch.
  If REST latched it, the session closes with 1000 and stops in
  `stopped_fatal` (`credential_rejected`).
- **Frames that are not JSON (N10).** A text frame that does not parse closes
  the socket with 4000, which keeps the session resumable, and the session
  RESUMEs. Binary frames are ignored (no compression is negotiated).

### 3.5 Reconnect: RESUME first, IDENTIFY when the session is invalid or stale

**Decision (Q2, S6): the web client's 3-minute rule, a named deviation from
the task's literal rule.** A reconnect RESUMEs while a session exists **and**
the last op 11 (or READY/RESUMED) is at most 3 minutes old. Otherwise it
IDENTIFIES. The reason is boundedness: under the literal rule, a Gateway that
closes every RESUME without op 9 would be resumed forever (about 288 connects a
day, none counted). The IDENTIFY cap (§3.6) still bounds the IDENTIFYs.

| Trigger | Next step | Delay before it | Counts against the IDENTIFY cap |
|---|---|---|---|
| Transport error, EOF, close without a code, a send timeout | RESUME | transport backoff | no |
| Zombie (no op 11) | close 4000, RESUME | transport backoff | no |
| op 7 RECONNECT | close 4000, RESUME | transport backoff (1 s on the first) | no |
| op 9 `d:true` | close 4000, RESUME | at least 1–5 s jitter [S] | no |
| **Close 4003 or op 9 `d:false` within 60 s of the last READY** | close (echo, or 4000 after op 9); stop (`closed_after_ready`, §3.7) | — | its IDENTIFY stays counted; without READY unless an ACK came first |
| Close 1000, 1001, 4000–4003, 4005, 4008, other unlisted codes | RESUME | transport backoff (4008: at least 60 s) | no |
| A text frame that is not JSON | close 4000, RESUME | transport backoff | no |
| No HELLO, an invalid HELLO, or an interval outside 1–600 s | close 4000; then as a transport error | transport backoff | no (the admission is released) |
| Last ACK older than 3 min at the next attempt | IDENTIFY | IDENTIFY spacing | **yes** |
| **op 9 `d:false`**, including in answer to RESUME | IDENTIFY | IDENTIFY spacing | **yes** |
| **Close 4007 (invalid seq) or 4009 (session timed out)** | IDENTIFY | IDENTIFY spacing | **yes** |
| No session yet (startup, or failure before READY) | IDENTIFY | IDENTIFY spacing; at most two without READY per window (§3.6) | **yes** |
| READY that does not parse | close 1000, stop (`ready_unparsable`, §3.7) | — | its IDENTIFY stays counted, without READY |
| Close 4004 | stop, credential latched, rejection recorded (§3.7) | — | — |
| Close 4010–4014 | stop | — | — |
| Close 4015 (too many user sessions) | stop, not latched (Q3) | — | — |
| WebSocket upgrade refused (non-101) | as a transport error | transport backoff | no |

- **RESUME** is op 6 `{token, session_id, seq}`. The token comes from the
  credential port right before it is sent, so a READY rotation is used (§3.8).
- **The generation reported on a close (S4)** is the generation of the token
  the connection holds: the one sent by IDENTIFY **or RESUME**, and after a
  READY that rotated the token, the rotated one (`on_ready` returns it, F2). A
  4004 after a rotation, on the same socket or after a RESUME, therefore
  latches the rotated token.
- **Resume URL (N3).** Only READY `resume_gateway_url`'s host is used: it must
  be `wss://` and the host `discord.gg` or under `.discord.gg`. Any path or
  query READY supplies is dropped, and the profile's query
  (`?v=9&encoding=json` or `?encoding=json&v=9`) is appended once. Otherwise
  the session resumes through the default Gateway URL.
- **IDENTIFY** always connects to the profile's default Gateway URL.
- **Discord ending a session right after READY (§15, decided §15.4).** A
  close 4003, or an op 9 `d:false` (on the READY's connection or in answer
  to a RESUME), less than 60 s after the last READY stops the session
  (§3.7). The web client would RESUME or IDENTIFY instead [L], a named
  deviation (§12). Later than that, a 4003 is resumed like the other
  4000–4003 closes, and an op 9 `d:false` leads to an IDENTIFY after the
  spacing. The 60 s are measured when the connection has ended, which is at
  most the 1 s close handshake after the frame.

**Transport backoff:** full jitter over `min(1 s × 2^(n−1), 5 min)`, with a
floor of 1 s. `n` counts consecutive connection failures. It resets once a
connection stays ready for 60 s. It lives in memory: RESUMEs never IDENTIFY,
so a restart cannot turn it into an IDENTIFY burst.

**IDENTIFY spacing (B1): derived from the persisted ledger, before every
IDENTIFY, including a process's first.**

- `k` = the IDENTIFYs in the window that were **not** marked stable. A session
  is marked stable once it stayed ready for 10 minutes after its READY, so
  routine deploys do not escalate the spacing.
- `not_before = last logged IDENTIFY + spacing(k) × (1 + jitter/2)`, with
  `spacing = 0, 30 s, 2 min, 8 min, 32 min, 2 h` for `k = 0, 1, 2, 3, 4, ≥5`.
  The jitter is drawn once per pending IDENTIFY, so waking up again does not
  push `not_before` out (N5).
- A Docker restart loop therefore cannot burst: six crash-restarts span at
  least 30 s + 2 min + 8 min + 32 min + 2 h, and then the cap holds.

**Never a tight loop:** every path back to a connect goes through the
transport backoff or the IDENTIFY spacing, and the minimum delay is 1 s.

### 3.6 The daily IDENTIFY cap

- **Cap: 6 IDENTIFYs per rolling 24 hours,** counted at admission, the
  startup IDENTIFY included. Every restart, deploys included, counts (N4).
- **Persisted in schema v8 (Q4, S14).** Table `gateway_identifies`
  (`identified_at` UTC, `ready` and `stable` flags), and `gateway_holds` for
  the holds of §3.7. Both are read and written through the port
  `SessionLedger` (§10). A `database-upgrades.md` section describes v8.
- **Admission, off the socket task (S7, F4).** Before the socket is opened
  for an IDENTIFY, the ledger admits it in one SQLite write transaction:
  it checks the holds, runs the policy below over the window, and logs the
  IDENTIFY when nothing defers it. The call runs on `spawn_blocking` with a
  5 s timeout (`LEDGER_TIMEOUT`). An error or a timeout fails closed: **the
  session does not connect at all**, state `backing_off`, reason
  `identify_log_unavailable`, retried after the transport backoff. A broken
  ledger therefore never becomes a connect–HELLO–close loop.
- **The writer is handed over (2026-12-13, §15.3).** The store has one
  writer connection. A bounded call such as the ledger's polls for it every
  20 ms. A READY flush takes the writer and releases it once per step and
  per role, microseconds apart, so a poller could miss every gap until its
  bound ran out. On 2026-12-12 an admission during a flush failed that way
  (`CACHE_BUSY`, then `identify_log_unavailable`). Now a caller about to take
  the writer while another one waits for it lets the waiter go first (two
  poll intervals, 40 ms). That counts unbounded waiters, which block in the
  lock, such as the ledger's ready, stable, hold and release writes. A
  caller with less than 40 ms left does not pause; it tries the writer at
  once. A single store step that holds the writer longer than the 4 s bound
  still fails closed and is retried.
- **An admission the session gave up on never counts (A-R1).** A timeout
  does not stop the blocking call, so it could still log an IDENTIFY that
  was never sent. Two guards:
  - the store ledger bounds its own work, session lock included, at 4 s from
    the call's start (`AccessLimit`): a commit past it is refused and rolls
    back;
  - the session keeps the timed-out call. Before it asks for another
    admission it waits for that one (up to 5 s at a time; meanwhile it counts
    as `identify_log_unavailable`) and releases it if it was admitted. A call
    still running at shutdown, or when the session task is aborted, is
    handed to a task of its own that does the same when it lands. So there
    is never more than one admission in flight, and a stalled store cannot
    turn into `identify_without_ready`.
- **Release.** When op 2 was certainly not sent (the connect failed, HELLO
  was missing or invalid, the latch tripped before IDENTIFY), the admission
  is released and does not count. Once the send started, it counts. The
  release gets 1 s; past that it keeps running and lands later (logged as
  "still running"), and only a store error leaves the IDENTIFY counted
  (logged as "still logged").
- **The first ACK after READY marks the entry (decided 2026-12-13,
  §15.4).** A READY that parses does not mark its IDENTIFY yet. The pending
  mark belongs to the session, not the socket. The session's first
  heartbeat ACK (op 11) on a connection that has had READY or RESUMED marks
  it `ready`. A session whose READY connection ended before that ACK and
  that RESUMEd is therefore marked at the first ACK after RESUMED. An ACK
  before READY, or before RESUMED on a resumed connection, does not count. A
  session that Discord ends after READY but before that ACK (the first beat
  goes out up to one interval after HELLO), and that is not resumed,
  therefore counts as an IDENTIFY without READY. A READY without a
  `session_id` makes no session, so its IDENTIFY is never marked. The one exception is a READY
  that carries a required action: it is marked at READY, since the client
  ends that session itself (§3.7). A session that stays ready for 10 minutes
  marks its IDENTIFY `stable`.
- **IDENTIFYs without READY (F5): two, then wait for the window.** When the
  two newest IDENTIFYs in the window both lack READY, the session is `capped`
  (`identify_without_ready`) until the older of the two leaves the window. A
  token or a payload that fails between IDENTIFY and the first ACK after
  READY (a close, a timeout, an oversized or unparsable READY, a session
  ended right after READY) therefore spends about two IDENTIFYs per rolling
  24 hours, never the whole cap, also across restarts.
  Chosen over an escalating backoff because a restart could reset an
  in-memory backoff, while the ledger survives it. An operator who knows the
  cause can leave early with `gateway-holds clear --hold
  identify_without_ready` (§9), which marks those rows `waived` (B F-2):
  this rule skips waived rows, while the daily cap and the spacing still
  count them, since they were sent. The cap stays a hard bound on IDENTIFYs
  per rolling 24 h.
- **At the cap** (`identify_cap_reached`), the session stays disconnected in
  state `capped`:
  - `next_attempt_at` is when the oldest logged IDENTIFY leaves the window;
  - one warning is logged on entering `capped`;
  - when a slot frees, the spacing rule applies, then it IDENTIFIES.
- **The count in the status** (`identifies_last_24h`) is recomputed from the
  logged times whenever the status is read, so it falls as entries leave the
  window (N4).
- **Clock steps (N2).** Times are stored in UTC. An entry dated in the future
  (the clock was stepped back) still counts inside the window: that errs on
  the side of fewer IDENTIFYs.
- The cap applies to `persistent` mode only.

### 3.7 Fatal stops

- **4004** is reported through `GatewayCredential::on_close` with the
  generation of §3.5. That trips the latch (unless the token was already
  rotated past it), and the session stops in `stopped_fatal`
  (`credential_rejected`).
- **The rejection is kept across restarts and blocks every token (F6, S-2,
  B-R3).** The session records it in `gateway_holds` (`credential_rejected`).
  While it is on record, no admission succeeds, whatever the token: a restart
  stays `held` (`credential_rejected_on_record`) and never connects, also
  with a new token file. Only the operator lifts it (§9). Strict fail-closed
  was chosen over clearing on a new token: a token file can change without
  anyone deciding that the account may connect again.
- **A REST 401 records the rejection at once, in every mode.** `main` gives
  the client the same ledger as the API (`DiscordClient::with_hold_ledger`),
  in `disabled`, `on_demand` and `persistent` alike. The request whose 401
  trips the latch starts the `credential_rejected` write right away (one
  write of at most 1 s, below), before it reads the body, and answers once
  the write is done or the bound is reached; a caller that stops waiting
  loses nothing. Only the request that tripped the latch writes: concurrent
  401s write once, and a 401 for a token READY had already replaced writes
  nothing. A restart in any mode, also after a switch to `persistent`, is
  then held (`credential_rejected_on_record`) instead of IDENTIFYing with a
  token REST saw rejected, and `ping` reports the hold at once. A running
  persistent session or a later one-shot that finds the latch tripped
  records the same hold again; the write is an upsert.
  - The record carries the fingerprint of the token as the client sends it
    (surrounding whitespace of the token file trimmed): the first 8 bytes of
    its SHA-256, in hex, never the token itself. It is information only:
    `ping` reports `hold_matches_current_token` (§8.1).
  - The fingerprint is that of the **secret-file token**, also when READY
    had rotated in another token and Discord rejected that one (A-R5). The
    file token may then show as matching although Discord never answered it.
  - **Every hold gets one write of at most 1 s** (`record_hold`, shared by
    the session, the one-shot and the REST 401). Past that the write keeps running and
    lands later unless the store fails or the process exits first (logged at
    `warn`, "still being recorded"); a store error is logged at `error`
    ("could not be recorded"), and then a restart would IDENTIFY again
    (§12). Either way the hold counts in this process at once:
    `record_hold` calls the ledger's non-blocking `note_hold` when it is
    called, before the write is spawned (B N-1), so a starved blocking pool
    cannot delay the in-memory view.
- **No IDENTIFY is sent in any mode while a hold is on record (B-R3, scope
  of option A).** Both holds, the credential rejection and the required
  action, refuse every admission of the persistent session (`held`, with
  `credential_rejected_on_record` or `required_action_on_record`, the
  rejection named first). The `on_demand` one-shot of
  `get_read_state(refresh=true)` goes through the gate (§2), which reads the
  holds the daemon read at startup and keeps current. With a hold on record,
  or with holds that could not be read, it opens no connection and answers
  from the retained observation with `refresh_skipped.reason` naming the
  hold (`credential_rejected_on_record`, `required_action_on_record`,
  `gateway_holds_unreadable`).
- **The one-shot records what it meets.** A 4004, a rejection latched while
  it runs, or a rejection latched before it started (it then does not
  connect) is recorded as `credential_rejected`, with the secret-file
  token's fingerprint; a READY that plainly carries a required action, also
  one that does not parse otherwise, is recorded as `required_action`. The
  write runs in the one-shot's own task before it answers, so a caller that
  stopped waiting loses nothing; it gets the same 1 s bound. A failed write
  is logged at `error`; the credential latch and the ledger's in-memory view
  still keep this process from IDENTIFYing again.
- **A READY that does not parse is fatal (F1).** The session publishes no
  state (a reader gets nothing; the previous session's state is dropped, never
  served as live), forgets its session id and sequence, closes with 1000 and
  stops in `stopped_fatal` (`ready_unparsable`). `required_action_present` is
  then `true` only if the READY plainly carried an action, otherwise `null`
  (unknown), never `false`.
  - **Fatal, not a bounded retry.** A READY this client cannot read is most
    likely a change of format that a retry would not fix, and each retry is a
    new IDENTIFY. The restart is the retry, and its IDENTIFY counts under the
    two-without-READY rule of §3.6, so restarts cannot spend the cap either.
  - **Only structure fails READY.** READY fails only without a valid user id,
    without `read_state`, or when its entries are not a list. A read-state
    entry with an invalid id is skipped, every entry of an id listed twice is
    dropped, and either makes the read states `partial`; a channel entry that
    does not parse makes its guild's listing incomplete.
- **A required action stops the session and is kept until the operator
  clears it (S-3, decision (b)).** A READY or a `USER_REQUIRED_ACTION_UPDATE`
  that says Discord requires an action of the account closes the connection
  with 1000, records the `required_action` hold (one write of at most 1 s,
  as above) and stops in `stopped_fatal` (`required_action`); the session
  never reconnects in this process. A parsed READY still marks its IDENTIFY
  ready first, so a later restart does not count it as one without READY. A
  READY that does not parse but plainly carries an action stops as
  `ready_unparsable` and records the hold too. Nothing Discord says lifts the
  hold: only `gateway-holds clear --hold required_action` does, after the
  operator resolved the action in a browser (§9). At startup the daemon
  reads it in every mode; while it is on record, or the live session sees an
  action, background rounds stay paused (§8.1). A read error counts as on
  record (fail closed). This matches the stage-2 stop rule, which reverts to
  `disabled` on a required action anyway.
- **`USER_REQUIRED_ACTION_UPDATE` (F3).** Any value but an explicit
  `"required_action": null` is a required action and stops the session as
  above; `null` sets `required_action_present` to `false` and records
  nothing. An update without the key is malformed: counted in
  `malformed_events`, and the flag is unchanged.
- **Discord ends the session within a minute of READY (decided
  2026-12-13, §15.4).** A close 4003, or an op 9 `d:false`, less than 60 s
  after the last READY stops the session in `stopped_fatal`
  (`closed_after_ready`), logged at `warn` and then at `error`. The session
  does not RESUME or IDENTIFY again in this process. Nothing is recorded in
  `gateway_holds`: a restart is the retry. Its IDENTIFY is bounded by the
  rule on IDENTIFYs without READY (§3.6), because the stopped session's
  IDENTIFY counts as one unless an ACK came before the close. This is the
  2026-12-12 incident (§15): with it, that day ends after one IDENTIFY and no
  reconnect.
- **4010–4014** stop in `stopped_fatal` (`close_<code>`) without latching.
- **4015** stops without latching too, visible in the status; a restart is the
  retry (Q3). Hourly retries refused for "too many sessions" would look
  automated.
- **A REST latch** while live closes the socket with 1000 and stops (S5).
- **A panic** in the session task (the fold runs there) is caught by a
  supervisor task: `stopped_fatal` with reason `internal_error`, no in-process
  restart, visible in `ping` (B2).
- A stopped session never reconnects in this process.

### 3.8 READY `auth_token` rotation

READY is settled through `GatewayCredential::on_ready(generation, replacement)`
with the generation of the IDENTIFY, before READY's body is parsed. It returns
the generation the connection now holds, which a later close reports (F2). A
later RESUME or IDENTIFY takes the current token from the port, so it uses the
replacement. The READY log line
keeps three booleans (`auth_token_present`, `auth_token_rejected`,
`required_action_present`).

**Residual (S17).** After a rotation, any restart (deploy or crash) IDENTIFIES
with the superseded token from the secret file; the web client would have
discarded it. The README tells the operator to check `credential.rotated`
before any planned restart.

## 4. Outbound allowlist (requirement 3)

- The send boundary is one function, `gateway_protocol::send(socket,
  &GatewayOperation, profile)`, in the crate-private module
  `gateway_protocol` (F7). It takes only the allowlisted operation type:
  - `Heartbeat{seq, dialect}`: op 1, or op 40 in the `browser` one-shot;
  - `Identify{token, profile, presence}`, op 2;
  - `Resume{token, session_id, seq}`, op 6.

  It refuses a kind the profile may not send (`SendError::NotAllowed`) before
  anything reaches the socket. There is no generic "send this JSON" path, and
  no other code writes frames: the one-shot and the persistent session both
  call it. **Change outside `persistent` mode:** the `on_demand`
  one-shot of the `browser` profile now heartbeats with op 40 (it sent
  op 1 before); the `reader` one-shot is unchanged. Every frame it writes is
  logged at `info` by opcode and kind only (§8.2).
- **The allowlist is profile-aware (S18a):** `reader` {1, 2, 6}, `browser`
  {1, 2, 6, 40}: op 1 for the persistent session (§3.4), op 40 for the
  one-shot. The persistent session sends only {1, 2, 6} under either
  profile. Pinned three times:
  - the kinds are declared once by a macro that also generates
    `OperationKind::ALL`, and the unit test walks that list, not a hand-built
    array, for both profiles;
  - a wire test of the browser one-shot asserts it sends only op 2 and op 40;
  - a wire test per profile runs a full scripted lifecycle (IDENTIFY, beats,
    op 1, zombie, RESUME, op 9, re-IDENTIFY) and asserts that every frame the
    client sent has an op in {1, 2, 6}, within the profile's set. No op 3, 4,
    8, 14, 37 or 40 ever appears.

### What not sending op 37 costs

The web client sends op 37 only for the guild on screen [L]. A tab parked on
`/channels/@me` sends none (web §4 row 4). This iteration sends none.

| Effect | Consequence | Label |
|---|---|---|
| `THREAD_LIST_SYNC` | The answer to op 37 `threads:true`; without op 37 expected only when access to channels changes. Treated as almost never arriving | [L] trigger; [I] rarity |
| Active threads | Known from READY guild `threads`, `THREAD_CREATE`/`UPDATE` where Discord dispatches them unsubscribed, and starter messages on saved pages. In large guilds new active threads may go unseen | [S]/[I] |
| `MESSAGE_CREATE` in large guilds | Not delivered without a subscription above a threshold (250 by userdoccers, or 75,000 by discord.py-self's doc [S]; unresolved). Whether a message mentioning the account is still delivered is [unverified] | [S] |
| Activity in large guilds | `PASSIVE_UPDATE_V2.updated_channels[{id,last_message_id}]` (capability bit 14 is set) [S]. Folded as an activity signal, and it marks the read state (§5.4, S1). That it arrives is **unverified**: its counter is a post-deploy check | [S]; [I] |
| DMs and group DMs | Always delivered | [I] |

Coverage keeps the narrower reason `active_threads_without_guild_subscription`
while live (Q6, §6.6).

## 5. Events folded into the cache (requirement 4)

### 5.1 Typed, content-free events

`discord-api` parses each dispatch into a typed `AccountEvent` before it is
folded. The events carry ids, kinds, flags, channel objects and read-state
numbers only. Message events carry **no** `content`, embeds, attachments or
author names. "No message content in logs or the store" is structural.

### 5.2 The account state lives in `discord-api` and publishes facts (S16)

- **The fold runs in `discord-api`,** on the session task: `AccountState`
  (module `account_state`) is a pure fold of READY and events. No daemon code
  ever runs on the socket task.
- **Publication.**
  - The state is published through a `tokio::sync::watch` channel as an
    `Arc` snapshot. A reader clones the `Arc` and releases the lock at once,
    then reads the snapshot at leisure; the fold copies on write
    (`Arc::make_mut`). A slow reader therefore never delays the fold or a
    heartbeat (N9). tokio's lock ignores poisoning.
  - Changes are published as a **coalesced dirty set** (`AccountChanges`:
    channel ids, guild ids, activity per channel, read-state and DM-list
    flags, a `replaced` flag for READY) plus a `Notify`. The writer takes the
    set. It cannot overflow: its size is bounded by the account's channels.
    The writer reads current values from the state when it writes.
- **Facts, not policy.** `discord-api` exposes:
  - `guild_presence(id) -> Member{channels_complete} | Unavailable | Left | Unknown` (B3);
  - `channel_presence(id) -> Present | Deleted | Unknown`;
  - read-state facts: Discord's stated values, plus what was observed since
    (§5.4);
  - the DM list, own memberships, role names, guild names, the account user;
  - a typed `SessionStatus`.

  The daemon composes the skip rule (§5.5), the mention-count policy (§5.4) and
  the JSON (§8).
- **Guild states (B3).**
  - `Member{channels_complete}`: READY or `GUILD_CREATE` listed the guild
    available. `channels_complete` holds only when `data_mode` is full, the
    channel list is present, and **every** channel entry parsed.
  - `Unavailable`: listed unavailable, or `GUILD_DELETE` with
    `unavailable:true`. Its channels are kept.
  - `Left`: `GUILD_DELETE` without `unavailable`, or absent from a READY guild
    list that parsed completely.
  - `Unknown`: anything else.
- **Memory.** O(guilds + channels + active threads + read states + DM
  recipients); the deleted-channel set is capped at 4,096 ids.

### 5.3 Per-event effects

"Store" means the local SQLite, written by the writer (§7). It never means
Discord. **No event ever triggers a REST request (N8).**

| Event | In-memory state | Store |
|---|---|---|
| `READY` | Replace everything: user, guilds and their states, channels, threads, DMs and their users, `read_state`, own memberships (`merged_members`, S8), role and guild names | Full flush (§7.2) |
| `READY_SUPPLEMENTAL` | `lazy_private_channels` only. Its `merged_members` are other users' and are ignored (S8) | DMs as channel rows; DM list |
| `RESUMED` | Nothing; the state continues | Session record |
| `MESSAGE_CREATE` | Raise the channel's `last_message_id`; record the message as observed since the stated read state when it qualifies (§5.4) | Raise-only activity; read states coalesced |
| `MESSAGE_UPDATE`, `MESSAGE_DELETE`, `MESSAGE_DELETE_BULK` | Counted only | Nothing |
| `MESSAGE_ACK` | Read state ← Discord's values (S2 rules) | Read states coalesced |
| `CHANNEL_CREATE`, `CHANNEL_UPDATE` | Upsert, keeping the higher `last_message_id`; an update that raises it counts as activity without a body (S1) and as event activity (§6.7, N-8). A new DM appears in the DM list at once. A guild channel whose payload does not parse makes its guild's listing incomplete, so its absence proves nothing (F9) | Channel row (raise-only) and enrollment; event activity; DM list |
| `CHANNEL_DELETE` | Guild channel: remove it, mark it deleted. DM or group DM: remove it from the DM list only (§5.5) | DM list; nothing deleted |
| `THREAD_CREATE`, `THREAD_UPDATE`, `THREAD_LIST_SYNC` | Upsert the thread(s) | Channel row and enrollment beside the parent |
| `THREAD_DELETE` | Remove it, mark it deleted | Nothing deleted |
| `GUILD_CREATE` | Add or replace the guild with its channels, threads, roles, name and own membership (the account's entry wherever it is in the member list; other members are dropped, N2) | Guild row, channel rows, enrollment, role names, member observation |
| `GUILD_UPDATE` (S9) | Guild name and roles | Guild row, role names |
| `GUILD_ROLE_CREATE`, `GUILD_ROLE_UPDATE`, `GUILD_ROLE_DELETE` (S9) | Role names (a deleted role is dropped from the guild's list) | Role names (rows are kept) |
| `GUILD_DELETE` `unavailable:true` | `Unavailable`; channels kept | Nothing |
| `GUILD_DELETE` otherwise | `Left`; its channels removed | Nothing deleted |
| `GUILD_MEMBER_UPDATE` for the account | Own membership of that guild | Member observation |
| `USER_UPDATE` (S9) | The account user | Nothing (identity is served from memory) |
| `USER_REQUIRED_ACTION_UPDATE` (S10) | An action: `required_action_present:true`, close 1000 and stop (§3.7); `null`: `false`; without the key: malformed, unchanged (F3) | `gateway_holds` (`required_action`) on an action only; own counter |
| `PASSIVE_UPDATE_V1`/`V2`, `CHANNEL_UNREAD_UPDATE` | Raise `last_message_id`; activity without a body (S1) | Raise-only activity |
| Any other event | Ignored | Nothing; counted under `other`, never logged with content |

**Message bodies are not stored (decision).** Events are an activity signal
only. The unseen-activity priority lane then fetches the new messages over
REST and saves them as ordinary pages. Edits and deletions are counted, not
applied; the capabilities keep `edits: explicit_refetch_only` and
`deletions: explicit_evidence_only`.

**Raise-only writes (N6).** Every channel write from the session, the READY
full flush included, keeps the higher `last_message_id`.
`MESSAGE_CREATE` and the passive updates go through a one-column raise-only
update; an unknown channel id writes nothing and counts
`activity_unknown_channel`.

### 5.4 Read states

- **`discord_mention_count` stays Discord-stated only.** It comes from READY or
  `MESSAGE_ACK`, never from local counting. The pin
  `ready_preserves_discord_counts_and_never_invents_missing_state` holds.
- **Facts kept per channel since Discord last stated it:**
  - `mentioning_messages`: `MESSAGE_CREATE`s from other users after
    `last_read_message_id` that may raise Discord's count: in a DM or group DM,
    mentioning the account, `mention_everyone`, or a role the account holds
    (any role mention when the account's roles in that guild are unknown);
  - `unbodied_activity` (S1): activity seen without a message body (a passive
    update, an unread update, or a `CHANNEL_UPDATE` that raised
    `last_message_id`) above `last_read_message_id`.
- **How the daemon renders a row with either fact (policy):**
  `availability:"partial"`, `discord_mention_count:null`, reason
  `mention_count_changed_since_observation`, plus a labelled lower bound
  (S3): `mentions_observed_since_observation: {"count": k, "basis":
  "message_create_events_since_observation", "is_lower_bound": true}`. The
  plan had a bare number beside a `basis` field; one object keeps the label
  with the number. `last_read_message_id` is still Discord's.
- **`MESSAGE_ACK` (S2).**
  - An absent `mention_count` gives `null` and `partial`.
  - It is applied only if its `version` is at least the held version.
  - A non-channel read-state type (`read_state_type` present and not 0) is
    ignored.
  - An ack that moves `last_read_message_id` backwards (manual mark-unread) is
    accepted.
  - An applied ack clears both facts.
- **`computed_unread_candidate_count`** stays `null`.
- **Persisted per row (S-1).** The writer writes only the read states that
  changed since its last write, one row each, into `gateway_read_states`, at
  most once a minute and at shutdown. The retained observation (the blob in
  `account_observations`) is written only by the READY full flush, which
  supersedes and deletes older rows. Loading the observation overlays the rows
  saved since. The per-minute write therefore grows with the read states that
  changed, not with the account's channels.
- **Freshness (B2).** Each row's `observed_at` is the session's **as-of time**:
  the time of the last frame received from Discord while ready (a dispatch or
  op 11). It does not advance on its own, so values go stale 300 s after the
  session stops hearing from Discord, as they do today.
- **Regression against `on_demand` (S3), stated.** After a DM message or a
  mention, the count is `null` until an ack or the next READY; the lower bound
  says how many such messages the session saw. In `on_demand` mode
  `refresh=true` gives Discord's exact count. The contract documents this.

### 5.5 Deleted channels and left guilds (B3)

There is no target-delete path, and none is added. Instead, account-sync
selection skips what the session proves gone, through the `include` predicate
`due_account_schedule` already takes. The rule lives in the daemon. While the
session is **live**:

- a target whose guild is `Left` is skipped (`left_guild`);
- a channel or thread target whose channel is `Deleted` is skipped
  (`deleted_channel`, `deleted_thread`);
- a non-thread guild-channel target whose channel is `Unknown` is skipped only
  when its guild is `Member{channels_complete:true}` (`deleted_channel`);
- nothing else is skipped: an `Unavailable` or `Unknown` guild, a guild with
  any unparsed channel (in READY, `GUILD_CREATE`, or a later
  `CHANNEL_CREATE`/`CHANNEL_UPDATE`, F9), and threads judged by absence are
  never skipped.
- thread targets of every thread kind (10, 11, 12) count as
  `deleted_thread`, and a thread of a `Left` guild as `left_guild`.

The round report carries `skipped_known_gone:{left_guild, deleted_channel,
deleted_thread}`.

**DMs.** `CHANNEL_DELETE` of a DM means it was closed; its messages are still
readable. It leaves `list_dms`, and its target stays due.

## 6. REST interplay (requirement 5)

### 6.1 Session health (B2)

| Term | Definition |
|---|---|
| `last_frame_at` | When the session last received a frame from Discord while ready |
| **live** | State `ready` **and** `now − last_frame_at ≤ 2 × heartbeat_interval + 5 s` |
| `as_of` | `last_frame_at` |
| **Session-backed** | live, or `now − last_live_at ≤` the inventory refresh interval, for the same account |

- `last_live_at` is persisted per account in the schema v8 table
  `gateway_sessions` (Q4). The session record always carries the last frame
  received while ready, whatever the state when it is written, so a clean
  shutdown keeps it. The writer writes the record on every state transition,
  every 10 minutes and in the final drain. A restart therefore keeps the REST
  inventory off while the previous session was recently live.
- At startup `main` reads the newest record. It counts only for the account
  it names: the sync's account (the daemon's identity, from the session or
  `/users/@me`) must be that account, so a record left by another token backs
  nothing. The current session counts likewise only while its READY user is
  that account.
- A writer panic or a session panic makes the view not live
  (`internal_error`). So do 3 consecutive failed writes (`store.stalled`),
  until a write succeeds (N-4).

### 6.2 Inventory refresh

- **While session-backed,** and only when the account already has an
  inventory: `start_account_sync(refresh_inventory=true)` skips discovery. An
  account without an inventory still discovers over REST. The report carries
  `inventory_refresh_skipped:{reason:"gateway_session_inventory", last_refreshed_at, refresh_interval_seconds, session_state}`.
- **Coverage freshness (S11).** The writer advances the inventory's
  `refreshed_at` at READY and with each session record while live, so
  `inventory_stale` stays false while the session keeps the inventory current.
- Explicit `channel_ids` scopes still run their cache-first per-channel tasks,
  and never report the session's `inventory_refresh_skipped`.
- **Fallback.** Once the session has not been live for longer than the
  interval, the existing checkpoint logic runs unchanged.

### 6.3 `list_dms`

- While live, `list_dms` answers from the session's DM list without
  REST: `source:"gateway_session"`, `as_of`, `participants_known:true`,
  `session_backed:true`. A recipient without a known name is listed with its
  `id` and `name:null` (N1).
- **The writer saves the DM list snapshot (S12)** at READY and on every DM
  change, with a Gateway source. After a restart, or while the session is not
  live, the retained list answers within the interval without REST.
  **Residual:** the snapshot uses the ordinary DM entry, whose participant
  name falls back to the user id when no name is known, so a cached answer
  may show an id where the live one shows `null`.

### 6.4 Own member (`get_member`) and identity

- `get_member` for the account, while live, answers from the live
  own membership (`source:"gateway_session"`), with role names from the
  session and `nick`/`joined_at` from `merged_members`. A guild without an
  own membership in the session falls back to the cache, then REST.
- **Identity** comes from READY `user` (and `USER_UPDATE`), read fresh from the
  session on every call once a READY arrived, so a renamed account shows at
  once. Before the first READY a caller waits up to 5 s while the session is
  `connecting`; otherwise it falls back to the existing one-time
  `GET /users/@me` (0–1 per process).

### 6.5 Read state, inbox read status

- `get_read_state` in `persistent` mode never opens a session, whatever
  `refresh` says. It renders the session's read states (§5.4).
- When not live, the answer adds
  `refresh_skipped:{"reason":"gateway_session_not_live","session_state":…}`;
  values are as of `last_frame_at`, or from the retained observation if this
  process never reached READY.
- Inbox `read_status` uses the same session snapshot.

### 6.6 Coverage (Q6)

While live, `active_threads_unobserved` is replaced by the narrower
`active_threads_without_guild_subscription`. It stays in `disabled` and
`on_demand` modes, and while not live. Coverage keeps `complete:false`.

### 6.7 Priority lane (S13, the narrow slice of Q7)

- The lane's ranking is unchanged for read targets: unseen when
  `known > max(held, checked)`.
- **New:** a never-read target counts as unseen when the session observed
  activity on it (an event, not READY) above its checked activity. The writer
  records event activity in the v8 table `gateway_channel_activity`. A thread
  enrolled from `THREAD_CREATE` that then gets a `MESSAGE_CREATE` is read in
  the next round, ahead of the never-attempted backlog.

### 6.8 REST per day estimate

The scheduled pattern of `traffic-policy.md`: 48 runs a day, default budgets,
session live all day.

| Source | `disabled` today (rev 11) | `persistent`, session live |
|---|---|---|
| Inventory (guilds, channel lists, DM list) | ≤ ~138 per interval | 0 |
| `list_dms` | ≤ 1 | 0 |
| `GET /users/@me` | 1 per process | 0 (READY); 1 if no READY came within 5 s of the first `get_me` |
| `get_member` (own) | ≤ 1 per guild per interval | 0 |
| Channel metadata (`GET /channels/{id}`) | ~0 | ~0 |
| Message rounds | ≤ 10 × 48 = 480 | ≤ 10 × 48 = 480, aimed at unseen activity first |
| **REST total** | **≈ 620** | **≈ 480** |
| Gateway | 0 | 1 IDENTIFY per process (≤ 6 per 24 h), a heartbeat every ~41 s (~2,100 a day), RESUMEs as needed |

`list_guilds` and `list_channels` stay REST (N7). The message round is bounded
by `max_targets` per run, not by activity (Q7).

## 7. Failure isolation (requirement 6)

### 7.1 Tasks

| Task | Owns | May block on |
|---|---|---|
| Session task (`discord-api`) | Socket, heartbeat, reconnect state machine, the fold | The socket (bounded), its timers, the `SessionLedger` admission on `spawn_blocking` with a timeout (raced against shutdown), a brief state lock |
| Session supervisor (`discord-api`) | Turns a session panic into `stopped_fatal(internal_error)`, and a cancelled session task into `stopped` | The session task |
| Ledger tasks (`discord-api`) | `mark_ready` and `mark_stable` (detached, each bounded by the 5 s timeout); `record_hold` (a rejection or a required action, awaited at most 1 s, not retried) | The store, on `spawn_blocking` |
| Writer (daemon) | SQLite writes from the dirty set | The store, through `cache_task` budgets |
| Writer supervisor (daemon) | Turns a writer panic into not-live (`internal_error`) | The writer |
| RPC tasks | Answers | Brief borrows of the published state |

### 7.2 The writer (S15)

- **Dirty set, no overflow.** The writer waits on the `Notify`, then **takes**
  the set (swap with empty) **before** reading the state. A change that lands
  after the swap is in the next set, so none is lost.
- **Full flush only at READY** (the `replaced` flag), in this order (N-5):
  1. the retained observation (channels included), and an inventory
     generation `gateway-session-…` begun if the account has none, so the
     channels can enroll;
  2. guild rows, role names and own member observations; channel rows in
     chunks of 500 per transaction (raise-only, with enrollment); activity;
     the DM list snapshot;
  3. **last**, the inventory: the generation this flush began is finished,
     otherwise the latest one is touched. The inventory is therefore never
     current before every chunk is written; a failed chunk retries the whole
     flush, and the generation stays `running` meanwhile.
  Then the session record.
- **Deltas** write only what the set names. Read states: only the rows that
  changed (S-1, §5.4), at most once a minute and at shutdown.
- **Budget.** Each chunk runs under `cache_task::PERSIST_BUDGET`.
- **Errors.** A failed write merges the taken set back, logs the error code
  (no content), counts `store.write_errors`, and retries after an exponential
  backoff (1 s doubling to 5 min). Success resets the backoff.
- **Stalled (N-4).** After 3 consecutive failed writes, `store.stalled` is true
  and the view is not live, so REST takes over as when the session is down. A
  successful write resets `store.consecutive_write_errors`.
- **`store.last_flush_at`** moves only when a step wrote something; an idle
  tick leaves it.

### 7.3 Memory bound

- The state is O(account size); the dirty set is bounded by it too.
- No message bodies, member lists or presences; the deleted set is capped.
- **READY's transient peak (N5).** Parsing READY into a `serde_json::Value`
  takes several times its size for a moment; for a large account that is tens
  of MB once per IDENTIFY. It is parsed on the session task.

### 7.4 Shutdown

On SIGTERM or SIGINT, `main`:

- stops the session: close **1000** within 1 s, no reconnect. If the session
  task does not end within 3 s (for example while it waits on the ledger), the
  task itself is aborted, then the supervisor; no socket stays open (F8);
- then stops the writer: it drains the dirty set, flushes read states and the
  session record (bounded by 5 s; a timeout is logged and the rest is lost,
  to be rebuilt by the next READY);
- the status ends in `stopped`.

## 8. Observability (requirement 7)

### 8.1 `gateway_session` status

`ping` and `get_capabilities` report a `gateway_session` object, from memory
only:

```json
"gateway_session": {
  "mode": "persistent",
  "state": "ready",
  "state_reason": null,
  "state_since": "…",
  "live": true,
  "as_of": "…",
  "session_started_at": "…",
  "session_age_seconds": 3600,
  "last_live_at": "…",
  "resumes": 2,
  "identifies_last_24h": 1,
  "identify_cap_per_24h": 6,
  "next_attempt_at": null,
  "last_close": {"code": 4000, "reason": "…", "at": "…"},
  "heartbeat": {"opcode": 1, "interval_ms": 41250, "last_ack_at": "…"},
  "required_action_present": false,
  "background_paused_by_required_action": false,
  "holds": {
    "required_action_on_record": false,
    "credential_rejected_on_record": false,
    "hold_matches_current_token": null,
    "blocks": [],
    "about": "Holds are records only an operator clears …"
  },
  "last_event_at": "…",
  "events": {"READY": 1, "MESSAGE_CREATE": 120, "other": 30},
  "malformed_events": 0,
  "store": {"pending": false, "write_errors": 0, "consecutive_write_errors": 0, "stalled": false, "activity_unknown_channel": 0, "last_flush_at": "…", "internal_error": false}
}
```

- `heartbeat.opcode` is 1 under every profile (§3.4).
- `required_action_present` is `true`, `false`, or `null` while the session
  does not know (before READY, or after an unparsable one). Never the action
  itself (S10).
- `holds` gathers the records of §3.7 (since contract revision 13; revision
  12 reported its first three fields at the top of `gateway_session`).
  `blocks` lists what they stop: `gateway_identify` while any hold is on
  record, plus `background_rounds` while a required action is. `about` says
  that a hold does not judge the current token's REST access; the top-level
  `credential` does.
- `holds.required_action_on_record` is the value on record, read at startup and
  kept current by what this process learned (§3.7): while it is, no
  IDENTIFY is sent in any mode, with any token, and rounds stay paused;
  `background_paused_by_required_action` says whether rounds are paused now.
- `holds.credential_rejected_on_record` says whether a credential rejection is on
  record: while it is, no IDENTIFY is sent in any mode, with any token
  (§3.7). `holds.hold_matches_current_token`
  is `true` when the recorded fingerprint is that of the token in the secret
  file now, `false` when it is another one's, and `null` without a rejection
  or without a recorded fingerprint. An unreadable hold counts as on record,
  with `null`.
- `state_reason` names why the session waits or stopped:
  `identify_spacing`, `identify_cap_reached`, `identify_without_ready`,
  `identify_log_unavailable`, `credential_rejected_on_record`,
  `required_action_on_record`, `session_lock_held`, `credential_rejected`,
  `required_action`, `ready_unparsable`, `closed_after_ready`,
  `close_<code>`, `internal_error`, and the transport reasons.
- The `events` keys are a fixed set of 27 dispatch names plus `other`; `t`
  never becomes a key. A key appears once its event arrived.
- `as_of` is the last frame received while ready; `last_live_at` is the same
  instant, or, before this process was ever ready, the persisted record's
  `last_live_at` of the same account.
- `malformed_events` counts known dispatches whose payload did not parse; they
  are skipped, never fatal.
- `store.internal_error` is true once the writer task panicked; the session
  then counts as not live for the rest of the process.
- In `on_demand` and `disabled` modes the object is `{"mode": "...",
  "state": null}` plus the four hold fields above.

**`required_action` pauses background rounds (S10, S-3).** In every mode,
`start_account_sync` (non-dry-run) refuses with code `gateway_required_action`
while a required action is on record or the live session sees one
(`required_action_present: true`). A READY without an action does not
resume rounds; only clearing the record does (§9). Cached reads keep
working; the `on_demand` one-shot is refused (§3.7).

### 8.2 Logs

- Transitions at `info`; closes, the cap and write errors at `warn`; fatal
  stops at `error`.
- **Frames on the wire (2026-12-13, §15).** So that an incident shows what
  went out between READY and a close:
  - every frame written through `gateway_protocol::send`, by the persistent
    session and the one-shot alike: `info` "gateway op sent" with `op` and
    `kind` (`heartbeat`, `identify`, `resume`, `qos_heartbeat`); a write
    that fails: `warn` "gateway op could not be sent", same fields;
  - every close the client sends: `info` "gateway close sent" with
    `close_code`. When Discord closed first, the WebSocket library refuses
    the client's code and echoes Discord's: `info` "gateway close echoed",
    after the `warn` "gateway closed the session" that names Discord's code.
    A close that cannot be written: `warn` "gateway close could not be
    sent" with `close_code`;
  - every op the persistent session receives except a dispatch (op 0),
    a first frame that is not a valid HELLO included: `info` "gateway op
    received" with `op`. A valid HELLO adds `heartbeat_interval_ms` and
    op 9 adds `resumable`. A frame without an op is logged as such.

  At a 41.25 s interval that is about 4,200 lines a day (a beat and its ACK).
- Never logged: the token (only its 16-hex-digit fingerprint is stored, never
  logged), the payload of any frame (IDENTIFY and RESUME included), event
  payloads, message content or channel names. A test drives a session with a
  fake token and a fake message body and asserts neither reaches a
  trace-level capture.

### 8.3 Contract revision 12

`tool_contract_revision` goes from 11 to 12.

| Field | `persistent` | Other modes |
|---|---|---|
| `gateway_observation` | `persistent` | `on_demand` / `disabled` (was `enabled` / `disabled`) |
| `gateway_session` | §8.1 | `{"mode","state":null}` plus `background_paused_by_required_action` and `holds` (revision 13; revision 12 had the three hold fields at the top) |
| `events.mode` | `persistent_session` | `on_demand_ready_snapshot`; `none` with `disabled` (revision 13) |
| `events.continuous_subscription` | `false`; `continuous_session: true` | `false`, `continuous_session: false` |
| `events.reason` | `guild_subscriptions_not_sent` | unchanged |
| `client_afk` | `identify_presence` = the away form; `presence_updates_sent:false`; `reason:"identify_presence_only"` | unchanged |
| `read_state.source`, `methods.get_read_state.source` | `discord_gateway_session` | `discord_gateway_ready` |
| `methods.list_dms` | adds `session_backed:true` | unchanged |
| `limitations` | adds "in persistent mode one Gateway session runs in the background and only updates the local cache" | unchanged |
| `get_read_state` `refresh_skipped.reason` | `gateway_session_not_live` | `on_demand` adds `credential_rejected_on_record`, `required_action_on_record`, `gateway_holds_unreadable` (§3.7); `disabled` keeps `gateway_observation_disabled` |

## 9. Configuration, docs and rollout (requirement 8)

**Configuration:** `docker-compose.yaml`, `.env.example`,
`systemd/discord-reader-daemon.service`, the usage text in `main.rs`.

**Docs:** `README.md` (Japanese), `CONTEXT.md`, the contract, `traffic-policy.md`,
`client-profile.md`, `database-upgrades.md` (v8), and this document.

**Deploy note.** Schema v8 makes a migration backup at the first start: the
production database is about 30 GB, so the volume needs about as much free
space again.

**Staged rollout (README), with stop criteria (S17):**

1. **Stage 1:** deploy with `DISCORD_GATEWAY_OBSERVATION=disabled`. Check that
   `tool_contract_revision` is 12 or later (13 since the request budget), `gateway_observation` is `disabled` and
   `gateway_session.state` is `null`. Stage 1 runs **at least 7 days with the
   token alive** before stage 2.
2. **Stage 2,** only with the user's explicit go-ahead: set `persistent` and
   recreate the service. Check, in order:
   - the startup log has `gateway_observation="persistent"`;
   - within a minute `ping.gateway_session.state` is `ready`, `live` is true,
     `identifies_last_24h` is 1, `events.READY` is 1, and
     `required_action_present` is false;
   - after an hour `identifies_last_24h` is still 1 and `credential.status` is
     `ok`;
   - `events.MESSAGE_CREATE` and `events.PASSIVE_UPDATE_V2` grow;
   - a scheduled `start_account_sync` shows
     `inventory_refresh_skipped.reason = "gateway_session_inventory"`;
   - `list_dms` answers with `source:"gateway_session"`.
3. **Stop criteria:** `gateway_session.last_close.code == 4004`, a close
   4003 or an op 9 `resumable=false` within the first hour (§15),
   `gateway_session.state == "stopped_fatal"` with `state_reason`
   `credential_rejected`, `required_action`, `ready_unparsable` or
   `closed_after_ready` (§3.7),
   `state == "held"`, `credential.status:"rejected"`,
   `required_action_present:true`, or a hold on record
   (`credential_rejected_on_record` or `required_action_on_record`). Pause
   and investigate if `identifies_last_24h` reaches 3. On any of them, set
   `disabled` and recreate. Do not retry, with this token or the next,
   without a new decision.
4. **Before any planned restart,** check `credential.rotated` (§3.8). At most 6
   restarts per 24 h fit under the cap (N4). After a start, do not restart
   before `gateway_session.heartbeat.last_ack_at` is later than READY (up to
   one heartbeat interval, about 41 s). An IDENTIFY counts as ready only at
   that ACK (§3.6), and two that never reached it cap the session for 24 h.
5. **Back out:** set `disabled` and recreate. Nothing in the store needs
   repair, except a hold on record (below): either hold keeps every mode
   from IDENTIFYing with any token until it is cleared, and a required
   action on record also keeps background rounds paused.

**Holds on record and how to clear them (B-R1, A-R6).** A rejection (4004
or a REST 401, in any mode) and a required action stay on record across restarts (§3.7); a new token
file lifts neither, and no READY lifts the required action. Clear a
required action only after resolving it in a browser. Two IDENTIFYs without READY keep the
session `capped` for up to 24 h (§3.6). The daemon binary lists and clears
them, so the image needs no `sqlite3`:

```
discord-reader-daemon [--database <PATH>] gateway-holds list
discord-reader-daemon [--database <PATH>] gateway-holds clear --hold required_action|credential_rejected|identify_without_ready
```

- It opens the existing database at the current schema only: no file is
  created, migrated or backed up (`Store::open_existing`).
- It never loads the credential and never prints the token or its
  fingerprint.
- It takes the Gateway session lock (§3.2) for its duration and refuses while
  another process holds it. A `persistent` daemon holds that lock from its
  session's start until it exits, also after its session stopped for good
  (the `SessionHandle` keeps the ledger). Only a `persistent` daemon takes
  it, so a running `disabled` or `on_demand` daemon is not detected; and a
  running daemon keeps the holds it read at startup. **Stop the service first** and
  start it again afterwards.
- `clear --hold identify_without_ready` marks `waived` only the IDENTIFYs
  of the last 24 h (the session's window) logged after the newest one that
  reached READY and not READY themselves: the rows behind the deferral. The
  rows stay. The rule on IDENTIFYs without READY skips them; the daily cap
  and the spacing still count them, so a restart after the clear may wait
  in `identify_spacing` or `identify_cap_reached`. Older ones defer nothing
  and are left as they are.

Docker Compose (service `discord-reader`; the image's entrypoint drops to uid
10001; `DATABASE_URL` comes from the service):

```sh
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml stop discord-reader
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml run --rm --no-deps discord-reader /usr/local/bin/discord-reader-daemon gateway-holds list
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml run --rm --no-deps discord-reader /usr/local/bin/discord-reader-daemon gateway-holds clear --hold credential_rejected
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml up -d discord-reader
```

systemd (as the database's owner, so no root-owned WAL or lock file is left):

```sh
sudo systemctl stop discord-reader-daemon
sudo -u discord-reader /usr/local/bin/discord-reader-daemon --database /var/lib/discord-reader/discord.sqlite3 gateway-holds clear --hold required_action
sudo systemctl start discord-reader-daemon
```

**Files beside the database.** `<database>.gateway-session.lock` is the
session lock (§3.2): leave it; it is empty, and the lock is released when the
process exits. `<database>.backup-v3-*.sqlite3.partial` is an interrupted
migration backup: it is removed on failure, and on the next start once older
than 15 minutes. A migration that fails after its backup succeeded leaves one
complete `<database>.backup-v3-*.sqlite3` per restart; if startup keeps
failing, stop the service and remove the extra ones (N-C).

## 10. Module boundaries and traits

Dependencies point down only: daemon → discord-store → discord-api.

### `discord-api`

| Module | Responsibility (one sentence) | Visibility |
|---|---|---|
| `gateway_protocol` | The only outbound Gateway operations, the heartbeat dialects and the close-code classification | `pub(crate)` |
| `account_observation` | One short READY observation; uses `gateway_protocol` | as today |
| `account_events` | Parses dispatches into typed, content-free `AccountEvent`s | `pub` types, `pub(crate)` parser |
| `account_state` | Folds READY and events into the account's facts and the dirty set | `pub` |
| `gateway_session` | Runs one persistent session: connect, IDENTIFY/RESUME, heartbeat, backoff, spacing, cap, fatal stops; publishes the state; `Hold`, `HoldLedger` and the bounded `record_hold` the one-shot shares | `pub` API, private internals |

```rust
pub trait GatewaySessionStarter {
    fn start_gateway_session(&self, ledger: Arc<dyn SessionLedger>, config: SessionConfig)
        -> Result<SessionHandle, SessionStartError>;
}

/// What keeps every IDENTIFY off until an operator clears it.
pub enum Hold { CredentialRejected, RequiredAction }

/// Keeps holds across restarts. The persistent session and the one-shot
/// (`AccountObserver::observe_account(holds, lease)`) both record here,
/// through `record_hold`: `note_hold` at once, then the write on
/// spawn_blocking, bounded to 1 s.
pub trait HoldLedger: Send + Sync {
    fn note_hold(&self, hold: Hold); // in memory, never blocks
    fn record_hold(&self, hold: Hold, at: DateTime<Utc>) -> Result<(), LedgerError>;
}

/// What the session keeps across restarts (schema v8): its IDENTIFYs and
/// holds. Called on spawn_blocking with a timeout (`LEDGER_TIMEOUT`, 5 s);
/// an implementation finishes or rolls back its own work within it.
pub trait SessionLedger: HoldLedger {
    /// Atomically: unless a hold forbids IDENTIFYs, run `policy` over the
    /// IDENTIFYs logged since `since`, and when it defers nothing, log one at `at`.
    fn admit_identify(&self, since: DateTime<Utc>, at: DateTime<Utc>,
        policy: &mut dyn FnMut(&[LoggedIdentify]) -> Option<Deferral>)
        -> Result<Admission, LedgerError>; // Admitted | Deferred(Deferral) | Held(reason)
    fn release_identify(&self, at: DateTime<Utc>) -> Result<(), LedgerError>;
    fn mark_ready(&self, at: DateTime<Utc>) -> Result<(), LedgerError>;
    fn mark_stable(&self, at: DateTime<Utc>) -> Result<(), LedgerError>;
}

pub struct SessionHandle { /* unique: monitor(), async shutdown(self) */ }
pub struct SessionMonitor {
    /* Clone: status() -> SessionStatus (with live(now)), read(|&AccountState| ..),
       async next_changes(), take_changes(), restore(changes) */
}
```

Crate-private seams for tests: `Connector`, `Clock`, `Jitter`.

### `discord-store`

- schema v8: `gateway_identifies`, `gateway_holds`, `gateway_sessions`,
  `gateway_channel_activity`, `gateway_read_states`;
- `raise_channel_activity(user, &[(channel, message_id)], at) -> usize`:
  raises `channels.last_message_id` and records the event activity of §6.7;
  returns how many channels were unknown to the cache (skipped and counted in
  `store.activity_unknown_channel`);
- `observe_session_channels(user, channels, at)`: raise-only rows and
  enrollment, threads beside their parent;
- `admit_gateway_identify` (one IMMEDIATE transaction: holds, policy, log;
  any rejection on record refuses it),
  `release_gateway_identify`, `gateway_identifies_since`,
  `mark_gateway_identify_ready`, `mark_gateway_identify_stable`;
- `unready_gateway_identifies`, `waive_unready_gateway_identifies` (§9;
  `gateway_identifies.waived` marks the rows an operator waived);
- `open_existing(path)`: an existing database at the current schema, never
  created, migrated or backed up (operator tools);
- `record_gateway_hold`, `clear_gateway_hold`, `gateway_hold`;
  `try_gateway_session_lock` (the sidecar lock of §3.2);
- `save_read_state_rows` (S-1); `save_account_observation` deletes the rows
  it supersedes, `load_account_observation` overlays the newer ones;
- `save_gateway_session_record`, `gateway_session_record`;
- `touch_account_inventory(user, at)` (S11).

### `discord-reader-daemon`

| Module | Responsibility |
|---|---|
| `gateway_observation` | The operator's mode and the single gate for both kinds of session |
| `session_ledger` (new) | `StoreSessionLedger`: the `SessionLedger` and `HoldLedger` ports over the store, with the token fingerprint, the session lock and a 4 s admission bound; `HoldsOnRecord`, the holds as last read or learned, for `ping`, the pause and the gate |
| `gateway_holds` (new) | The operator's `gateway-holds list` / `clear` over an existing database, under the session lock |
| `live_account` (new) | Reads the session's state for the API: liveness, read-state policy, DM list, own member, skip rules, status JSON |
| `account_writer` (new) | Drains the dirty set into the store; full flush at READY; session record; backoff |
| `api.rs` | Consults the live account for read state, DMs, own member, identity, coverage, inventory skip, target selection and `required_action` |

```rust
/// The daemon's port to a running session; SessionMonitor implements it,
/// tests use a fake.
#[async_trait]
pub trait AccountSession: Send + Sync {
    fn status(&self) -> SessionStatus;
    fn with_state(&self, read: &mut dyn FnMut(&AccountState));
    async fn next_changes(&self) -> AccountChanges;
    fn take_changes(&self) -> AccountChanges;
    fn restore(&self, changes: AccountChanges);
}

/// The daemon's policy over one session: liveness (with the writer's
/// health), what counts as session-backed, and the answers built from it.
pub struct LiveAccount { /* session, writer health, refresh interval, persisted record */ }

pub struct WriterHandle { /* start(&LiveAccount, Arc<Store>), async shutdown(self) */ }
```

`DaemonApi` holds `Option<Arc<LiveAccount>>`, `None` outside `persistent`
mode, and the `StoreSessionLedger` that `main` also gives the session: its
holds in every mode, and where the one-shot records. `DaemonApi::new` takes
that ledger as a required argument, and a `StoreSessionLedger` always reads
the holds on record when it is built, so no API exists whose ledger reads
none (B F-1). The client records a REST 401 in the same ledger
(`with_hold_ledger`). The session modules are `pub(crate)`; `lib.rs`
re-exports what `main` wires. `main.rs` wires store → ledger → client →
gate → session → `LiveAccount` → writer → API, and shuts down session, then
writer (final drain, bounded to 5 s). No test runs `main` itself: the API
tests of rows 78 and 79 wire the ledger the same way.

The plan had `dyn LiveAccount` as the port. The port is now the narrower
`AccountSession` trait, and the policy over it is one concrete struct, so the
API tests and the writer tests share one fake session.

## 11. Test plan

Every item has a test; §11.1 names them. Session tests use a scripted fake
Gateway through `Connector`, a paused tokio clock and fixed jitter.

| # | Test | Req. |
|---|---|---|
| 1 | IDENTIFY once; after a 4000 close, RESUME to `resume_gateway_url` with `session_id` and last `seq` | 2 |
| 2 | Sessions that reach their first ACK and are then closed 4009 re-IDENTIFY after the spacing; the 7th within 24 h is not sent (`capped`), and it IDENTIFIES once a slot frees | 2 |
| 3 | A persisted full log caps at startup without connecting; an unreadable or unwritable log never IDENTIFIES | 2 |
| 4 | Zombie: closed with 4000 and RESUMEd | 2 |
| 5 | 4004 latches and stops; nothing reconnects | 2 |
| 6 | 4010–4015 stop without latching | 2 |
| 7 | READY `auth_token` is adopted; the RESUME carries it | 2 |
| 8 | Allowlist per profile: exhaustive mapping (`reader` {1,2,6}, `browser` {1,2,6,40}); a wire lifecycle test per profile sends only {1,2,6} | 3 |
| 9 | Presence: the persistent IDENTIFY carries the away form for both profiles; the reader one-shot pin is unchanged | 2 |
| 10 | First beat at `interval × jitter`; op 1 answered at once; the `browser` persistent session beats and answers with op 1 (§15) | 2 |
| 11 | 20 transport failures never closer than 1 s | 2 |
| 12 | A resume URL off `*.discord.gg` or not `wss://` is not used; the query is not duplicated (N3) | 2 |
| 13 | `AccountState`, one per event of §5.3 | 4 |
| 14 | Read-state facts: ack, mentioning messages, plain messages, own messages, unbodied activity (S1), ack rules (S2) | 4 |
| 15 | Writer: each folded event updates the store as specified | 4 |
| 16 | A new DM appears in `list_dms` without REST | 4, 5 |
| 17 | `get_read_state` in `persistent` never opens a session | 1 |
| 18 | The gate starts at most one session; `observe` is `None` in `persistent` | 1 |
| 19 | Inventory skipped while session-backed, also after a restart with a recent record; falls back after the interval | 5 |
| 20 | Own member and identity from the session without REST | 5 |
| 21 | `active_threads_without_guild_subscription` while live, `active_threads_unobserved` otherwise | 5 |
| 22 | Selection skips per §5.5, reported in `skipped_known_gone`, nothing when not live | 4, 5 |
| 23 | Backpressure: a flood of dispatches does not delay heartbeats; a blocked writer loses nothing | 6 |
| 24 | Shutdown: close 1000, no reconnect, the writer flushes | 6 |
| 25 | `ping`/`get_capabilities` report `gateway_session` and revision 12; logs carry neither a fake token nor a fake body | 7 |
| 26 | Config parsing; `persistent` with a bot token fails | 1 |

**Additions from the review:**

| # | Test | Item |
|---|---|---|
| 27 | Spacing from the persisted log across restarts: two sessions over one log; six restarts span at least the sum of the spacings | B1 |
| 28 | A panic in the fold gives `stopped_fatal(internal_error)`, not live, no reconnect; a writer panic gives not live | B2 |
| 29 | A send that never completes is a transport failure within the timeout | B2 |
| 30 | No frames for more than 2 intervals: not live, and the as-of stops advancing | B2 |
| 31 | An `unavailable` guild in READY, or one unparsable channel, skips nothing; `GUILD_DELETE` without `unavailable` skips, counted | B3 |
| 32 | Rotation, RESUME, then 4004 latches | S4 |
| 33 | A REST latch closes the live session; nothing reconnects | S5 |
| 34 | RESUME closed every time without op 9: IDENTIFY after 3 min, the cap holds | S6 |
| 35 | A foreign `merged_members` entry is ignored | S8 |
| 36 | `inventory_stale` is false after more than 24 h while live | S11 |
| 37 | `list_dms` sends no REST after a restart within the interval | S12 |
| 38 | An event-enrolled thread with event activity leads the priority lane ahead of a never-attempted backlog | S13 |
| 39 | A failed write retries with backoff; a change during a write is not lost | S15 |
| 40 | op 7 → RESUME; op 9 `d:true` → RESUME after ≥ 1 s; 4008 waits ≥ 60 s; 4007/4009 IDENTIFY, counted; 4015 stops | §3.5 |
| 41 | A scripted event stream (READY, GUILD_CREATE, MESSAGE_CREATE in an unknown channel, THREAD_CREATE, CHANNEL_CREATE DM) sends zero REST requests | N8 |
| 42 | `required_action` is surfaced as a boolean and pauses `start_account_sync` | S10 |

**Additions from the code review** (scope A: `discord-api`, scope B: daemon
and store):

| # | Test | Item |
|---|---|---|
| 43 | An unparsable READY, first or after a good one: nothing served as live, stopped, `required_action` kept only when plainly present; a duplicated read state does not fail READY | F1, A1 |
| 44 | A 4004 on the socket whose READY rotated the token latches the rotated token | F2, A2 |
| 45 | `USER_REQUIRED_ACTION_UPDATE` without the key changes nothing | F3, A3 |
| 46 | An unavailable ledger never connects and backs off | F4, A4, B5 |
| 47 | IDENTIFYs without READY stop after two until the next day, an oversized READY included | F5, A5 |
| 48 | A rejection and `required_action` on record hold every IDENTIFY of a restart; a new token file lifts neither, nor does a READY; `ping` says whether it was the current token's | F6, S-2, S-3, B2, B3, B-R3 |
| 49 | The allowlist test walks the generated kind list; the browser one-shot sends only op 2 and op 40 | F7, A12 |
| 50 | Shutdown while the ledger blocks stops the runner; no socket stays open | F8, A8 |
| 51 | An unparsable `CHANNEL_CREATE` makes its guild's listing incomplete | F9, A13 |
| 52 | One ack writes one read-state row and leaves the observation blob untouched, with 3,000 channels | S-1, B7 |
| 53 | A second daemon on the same database is held; a client starts one session only | S-4, B4 |
| 54 | A failed backup leaves no `.partial`; a stale one is removed on the next open | S-5 |
| 55 | A latch between connect and IDENTIFY sends no op 2 and releases the admission | A6 |
| 56 | A missing or invalid HELLO, or an interval out of range, sends nothing and logs nothing | A7, A14 |
| 57 | A non-JSON frame closes 4000 and RESUMEs; binary frames are ignored | A9 |
| 58 | A reader holding a snapshot never delays the session | A10 |
| 59 | `GUILD_CREATE` keeps the account's member entry past the sixteenth | A11 |
| 60 | Before the first READY, `refresh=true` answers from the retained observation with `session_state:"connecting"` and no request | B1 |
| 61 | A failed middle chunk of the READY flush is retried; the inventory is not current before it succeeds | B6 |
| 62 | Explicit `channel_ids` keep their tasks while session-backed | B8 |
| 63 | Every thread kind is a deleted thread; a thread of a left guild is `left_guild` | B9 |
| 64 | A `CHANNEL_UPDATE` that raises a never-read target makes it unseen | B10, N-8 |
| 65 | `get_member` falls back for a guild without an own member in the session | B11 |
| 66 | A writer that keeps failing is reported `stalled` and not live; a success resets it | B12, N-4 |
| 67 | An admission that lands after its timeout (5.3 s and 55 s stalls) is released before the next; one that outlives the store ledger's bound rolls back; at shutdown it is released when it lands | A-R1 |
| 68 | The record saved with a terminal status already holds `inventory_refresh_skipped`, `skipped_known_gone`, `budgets` and `coverage`; the session-backed skip is logged; a failed final write ends the job `failed` | B-R2 |
| 69 | `gateway-holds list` and `clear` over an existing database; refused while a session holds the lock; no database is created, migrated or backed up | B-R1, A-R6 |
| 70 | A slow required-action write does not keep the session from stopping; it lands later | A-R2 |
| 71 | Shutdown aborts a runner stuck outside a select; the F8 tests fail rather than hang; a session stopped for good keeps its ledger (and lock) until shutdown | A-R3, B-R1 |
| 72 | A bounded ledger call tells a failure from a slow call | A-R4, N-D |
| 73 | A failed middle chunk leaves an existing inventory's `refreshed_at` as it was | N-B |
| 74 | With a credential rejection or a required action on record, or unreadable holds, the `on_demand` one-shot opens no connection and answers with `refresh_skipped.reason` naming the hold | Scope of the strict hold (option A) |
| 75 | A required action in READY or in an update closes with 1000, records the hold and stops in `stopped_fatal` (`required_action`) without reconnecting; a READY still marks its IDENTIFY ready; `null` records nothing | Decision (b) |
| 76 | The one-shot records a 4004, a rejection latched during or before it, and a READY's required action (also in a READY that does not parse) before it answers, also for a caller that stopped waiting; a slow write holds the answer back 1 s at most; a failed write is logged at `error` and the latch stays | One-shot records holds |
| 77 | A hold counts in this process even when its write failed; the one-shot's rejection carries the configured token's fingerprint; what a one-shot recorded keeps the next one off | One-shot records holds |
| 78 | A REST 401 that trips the latch records `credential_rejected` before it answers, in every mode, with the configured token's fingerprint; `ping` shows it at once and a restarted ledger is held; a caller that stopped waiting loses nothing; concurrent 401s write once and a superseded 401 writes nothing; a slow write holds the answer back 1 s at most; a failed write is logged at `error` without the token | REST records the rejection |
| 79 | `DaemonApi::new` takes the ledger, which always reads the holds on record: built as `main` builds it, `refresh=true` in `on_demand` opens no session while a hold is on record | B F-1 |
| 80 | `gateway-holds clear --hold identify_without_ready` marks the rows `waived` and keeps them; the rule on IDENTIFYs without READY skips them, the cap and the spacing still count them | B F-2 |
| 81 | `record_hold` notes the hold in memory when it is called, before any write starts | B N-1 |
| 82 | A one-shot whose caller gave up keeps the gate until its task ends; the next one waits, then is refused by the hold the first recorded | A N1 |
| 83 | The persistent start takes the session lock before the session runs; other modes leave it free | B N-4 |
| 84 | Holds unreadable at startup, or a hold counted in memory whose write failed, hold the persistent admission too; a restart that reads the store admits | A N4 |
| 85 | Every frame sent (op 1, 2, 6, 40) and every client close is logged at `info` by opcode and kind, never with the token or a session id; a close after Discord's is logged as its echo, not as the code asked for | §15 |
| 86 | Every op received except a dispatch is logged at `info`: HELLO with its interval, op 11, op 1, op 7, op 9 with `resumable`, and a first frame that is not a valid HELLO by its op; no op 0, no token | §15 |
| 87 | A 4003 past the first minute after READY: the client echoes the close and RESUMEs to the resume URL with the session id and seq; an op 9 `d:false` then leads to an IDENTIFY to the default URL; the first IDENTIFY counts as ready; the log reads Discord's 4003, the echo, then the client's 4000 | §15 (Q3) |
| 88 | A bounded caller waiting for the writer gets it between back-to-back holds of a bounded or an unbounded caller; the ledger admits an IDENTIFY while another caller takes the writer again every 5 ms | §15 (Q4) |
| 89 | Replay of 17:38: READY, close 4003 162 ms later, a scripted RESUME and op 9 `d:false`. The session stops (`closed_after_ready`) at the 4003 with exactly one IDENTIFY, not marked ready, and no reconnect for 48 h | §15.4 |
| 90 | op 9 `d:false` within the first minute after READY stops the session, on the READY's connection and in answer to a RESUME | §15.4 |
| 91 | An IDENTIFY is marked ready at the first ACK after READY, not at READY nor at an ACK before it; two sessions closed (4009) after READY but before their first ACK cap the session (`identify_without_ready`) for 24 h | §15.4 |
| 92 | Across restarts: two starts that each meet the incident stop (`closed_after_ready`), 37.5 s apart; the third start is capped (`identify_without_ready`) for 24 h without connecting. Restarts after the first ACK keep the spacing and reach `identify_cap_reached` | §15.4, N4 |
| 93 | A session whose READY connection ends (op 7, or a dropped socket) before the first ACK and that RESUMEs is marked ready at the first ACK after RESUMED, not at an ACK before it | Review r5 F1 |
| 94 | An unbounded caller blocked on the writer counts as a waiter, so back-to-back holds let it in; a caller with less than a handover left tries the writer at once | Review r5 N2, N5 |

### 11.1 Where the tests are

Files: `gw` = `discord-api/src/gateway_session.rs`, `proto` =
`gateway_protocol.rs`, `state` = `account_state.rs`, `events` =
`account_events.rs`; `writer` = `discord-reader-daemon/src/account_writer.rs`,
`live` = `live_account.rs`, `api` = `api/persistent_session_tests.rs`, `switch` =
`api/gateway_switch_tests.rs`, `gate` =
`gateway_observation.rs`, `ledger` = `session_ledger.rs`, `holds` =
`gateway_holds.rs`, `main` = `main.rs`;
`obs` = `discord-api/src/account_observation.rs`, `credential` =
`credential.rs`, `client` = `client.rs`; `store` =
`discord-store/src/account.rs`, `session_channels.rs`, `sqlite.rs`,
`records` = `gateway_records.rs`, `observations` = `observations.rs`,
`migration` = `migration.rs`, `access` = `access.rs`; `sqlite` = its tests.

| # | Tests |
|---|---|
| 1 | gw `identifies_once_away_then_resumes_and_publishes_the_state` |
| 2 | gw `ready_sessions_reidentify_spaced_from_the_log_until_the_cap` |
| 3 | gw `a_persisted_full_log_caps_at_startup_without_connecting`, `an_unavailable_ledger_never_connects_and_backs_off` |
| 4 | gw `heartbeats_start_jittered_answer_op1_at_once_and_a_zombie_is_resumed` |
| 5 | gw `close_4004_latches_the_credential_and_stops` |
| 6 | gw `closes_4010_to_4015_stop_without_latching` |
| 7 | gw `a_4004_after_a_rotation_and_a_resume_latches_the_rotated_token` (the RESUME carries the rotated token) |
| 8 | proto `the_wire_can_carry_only_heartbeats_identify_and_resume`; gw `the_wire_carries_only_the_profiles_opcodes` |
| 9 | proto `away_identify_carries_the_exact_away_presence_for_both_profiles`, `reader_identify_is_pinned_byte_for_byte` |
| 10 | gw `heartbeats_start_jittered_answer_op1_at_once_and_a_zombie_is_resumed`, `the_browser_profile_identifies_away_and_heartbeats_with_op_1`; proto `heartbeats_and_resume_keep_the_web_clients_key_order` |
| 11 | gw `immediate_transport_failures_never_loop_tighter_than_a_second` |
| 12 | gw `a_resume_url_off_discord_is_not_used_and_its_query_is_replaced`; proto `resume_urls_stay_on_discord_with_the_profile_query` |
| 13 | state: 20 tests, one or more per event family; events: 11 parser tests |
| 14 | state `mentioning_messages_are_counted_until_an_ack`, `plain_own_and_already_read_messages_are_not_counted`, `role_mentions_count_when_the_accounts_roles_are_unknown`, `activity_without_a_body_above_the_read_position_is_recorded`, `acks_follow_discords_versions_and_counts`; events `acks_of_non_channel_read_states_are_ignored` |
| 15 | writer `ready_is_flushed_in_full`, `activity_raises_known_channels_and_counts_unknown_ones`, `a_new_dm_reaches_the_snapshot_and_the_targets`, `read_states_are_written_at_most_once_a_minute` |
| 16 | api `a_new_dm_is_listed_without_rest` |
| 17 | api `read_state_comes_from_the_session_without_any_discord_request` |
| 18 | gate `persistent_starts_one_session_per_gate`, `only_on_demand_calls_the_observer`, `other_modes_never_start_a_session` |
| 19 | api `a_live_session_keeps_an_old_inventory_from_going_stale`, `an_old_record_falls_back_to_rest_inventory`, `an_account_without_an_inventory_discovers_over_rest`; live `a_recent_record_keeps_a_restarted_process_session_backed`; writer `a_stopped_session_keeps_its_last_live_time_on_record` |
| 20 | api `own_member_and_identity_come_from_the_session`; live `identity_waits_for_ready_while_connecting` |
| 21 | api `coverage_names_the_narrower_thread_reason_while_live` |
| 22 | api `a_scheduled_round_skips_inventory_and_targets_known_gone`, `nothing_is_skipped_when_the_session_is_not_live` |
| 23 | gw `a_dispatch_flood_does_not_delay_heartbeats`, `restored_changes_are_kept_with_later_ones` |
| 24 | gw `shutdown_closes_with_1000_and_never_reconnects`, `shutdown_while_backing_off_stops_at_once`; writer `shutdown_drains_pending_changes` |
| 25 | api `capabilities_and_ping_describe_the_persistent_session`; gw `logs_carry_neither_the_token_nor_message_content` |
| 26 | main: the `DISCORD_GATEWAY_OBSERVATION` parsing tests (every mode, `persistent` needs a user token, invalid values) |
| 27 | gw `restarts_keep_the_spacing_and_the_cap_of_the_persisted_log` |
| 28 | gw `a_panic_in_the_fold_stops_the_session_for_good`; writer `a_writer_panic_fails_the_view` |
| 29 | gw `a_send_that_never_completes_is_a_transport_failure` |
| 30 | gw `liveness_needs_ready_and_a_recent_frame`, `a_silent_gateway_freezes_the_as_of_and_ends_liveness`; live `liveness_follows_frames_and_the_writer` |
| 31 | state `guild_presence_tells_members_outages_and_leaves_apart`, `an_incomplete_listing_never_proves_absence`; events `guild_delete_tells_an_outage_from_a_leave`, `an_unparsable_channel_or_guild_entry_makes_the_listing_incomplete`; live `known_gone_follows_the_three_way_guild_state` |
| 32 | gw `a_4004_after_a_rotation_and_a_resume_latches_the_rotated_token` |
| 33 | gw `a_rest_latch_closes_the_live_session` |
| 34 | gw `resumes_without_acks_turn_into_an_identify_after_three_minutes` (the IDENTIFY is logged against the cap) |
| 35 | events `only_the_accounts_own_aligned_merged_member_is_used` |
| 36 | api `a_live_session_keeps_an_old_inventory_from_going_stale`; store `touching_the_inventory_only_moves_refreshed_at_forward` |
| 37 | api `a_restart_within_the_interval_lists_dms_from_the_retained_snapshot` |
| 38 | store `never_read_targets_with_session_event_activity_are_unseen`, `session_channels_never_lower_activity_and_enroll_with_the_inventory` |
| 39 | writer `a_failed_write_backs_off_and_loses_nothing`; gw `restored_changes_are_kept_with_later_ones` |
| 40 | gw `op7_and_resumable_op9_resume`, `session_ending_closes_reidentify_and_the_rest_resume`, `closes_4010_to_4015_stop_without_latching`; proto `close_codes_map_to_resume_reidentify_or_stop` |
| 41 | api `an_event_stream_sends_no_discord_request` |
| 42 | gw `a_required_action_in_ready_stops_the_session_and_is_recorded`; api `required_action_is_reported_and_pauses_background_rounds` |
| 43 | gw `an_unparsable_first_ready_stops_and_keeps_a_present_action`, `an_unparsable_ready_after_a_good_one_clears_the_state`, `a_duplicated_read_state_does_not_fail_ready`; obs `bad_or_duplicated_read_state_entries_are_dropped_and_make_it_partial` |
| 44 | gw `a_4004_on_the_socket_whose_ready_rotated_the_token_latches_it`; credential `on_ready_reports_the_generation_the_connection_now_holds` |
| 45 | events `a_required_action_update_without_the_key_says_nothing`; gw `a_required_action_update_stops_the_session_and_is_recorded` |
| 46 | gw `an_unavailable_ledger_never_connects_and_backs_off`; ledger `a_broken_table_makes_the_ledger_unavailable` |
| 47 | gw `identifies_without_ready_stop_after_two_until_the_next_day`, `identifies_without_ready_defer_until_the_older_leaves_the_window` |
| 48 | gw `holds_on_record_keep_identify_off_until_cleared`; ledger `a_rejection_on_record_holds_every_token_until_an_operator_clears_it`, `a_rejection_without_a_fingerprint_matches_no_token`, `unreadable_holds_count_as_on_record`, `a_required_action_holds_every_identify_across_restarts_until_an_operator_clears_it`, `fingerprints_tell_tokens_apart_without_containing_them`, `a_resaved_token_file_keeps_its_fingerprint`; records `a_rejection_on_record_holds_every_token_until_cleared`, `a_required_action_on_record_holds_every_identify_until_cleared`, `holds_are_recorded_and_cleared`; api `a_required_action_on_record_pauses_rounds_even_when_a_ready_says_none`; switch `a_required_action_on_record_pauses_rounds_in_every_mode`, `ping_reports_a_credential_rejection_on_record_and_whose_it_was` |
| 49 | proto `the_wire_can_carry_only_heartbeats_identify_and_resume`; obs `the_browser_one_shot_sends_only_identify_and_qos_heartbeats` |
| 50 | gw `shutdown_while_the_ledger_is_blocked_stops_the_runner_at_once`, `shutdown_closes_with_1000_and_never_reconnects` |
| 51 | events `an_unparsable_guild_channel_event_names_its_guild`; state `an_unparsable_channel_event_makes_its_guilds_listing_incomplete` |
| 52 | writer `one_ack_writes_one_read_state_row_whatever_the_channel_count`; observations `changed_rows_overlay_the_observation_and_a_new_one_supersedes_them` |
| 53 | ledger `a_second_daemon_on_the_same_database_is_held`; records `one_holder_of_the_session_lock_per_database_file`; client `a_client_starts_one_persistent_session_only` |
| 54 | migration `a_failed_backup_leaves_no_partial_copy`, `stale_partial_backups_are_removed_on_the_next_open` |
| 55 | gw `a_latch_between_connect_and_identify_sends_no_identify_and_releases_it` |
| 56 | gw `a_missing_or_invalid_hello_sends_nothing_and_logs_nothing` |
| 57 | gw `a_non_json_frame_closes_4000_and_resumes_and_binary_frames_are_ignored` |
| 58 | gw `a_reader_holding_a_snapshot_never_delays_the_session` |
| 59 | gw `guild_create_keeps_the_accounts_member_entry_past_sixteen`; events `guild_create_finds_the_accounts_member_entry_anywhere_in_the_list` |
| 60 | api `before_the_first_ready_a_refresh_answers_from_the_retained_observation` |
| 61 | writer `a_failed_middle_chunk_of_ready_is_retried_and_the_inventory_waits_for_it` |
| 62 | api `explicit_channels_keep_their_tasks_while_session_backed` |
| 63 | live `every_thread_kind_is_a_deleted_thread_and_a_left_guilds_thread_is_left` |
| 64 | writer `a_channel_update_that_raises_a_never_read_target_makes_it_unseen`; state `a_channel_update_that_raises_activity_reports_it` |
| 65 | api `own_member_falls_back_for_a_guild_without_one_in_the_session` |
| 66 | writer `a_writer_that_keeps_failing_is_reported_and_not_live` |
| 67 | gw `an_admission_that_lands_after_its_timeout_is_released`, `shutdown_while_the_ledger_is_blocked_stops_the_runner_at_once`; ledger `an_admission_past_its_limit_logs_no_identify`, `an_admission_ends_before_the_session_gives_up_on_it`; access `a_bounded_write_never_commits_after_its_limit_was_exceeded` |
| 68 | api `a_terminal_status_is_saved_only_in_the_complete_record`, `a_round_whose_record_cannot_be_written_ends_failed_not_running` |
| 69 | holds `list_names_every_hold_without_the_fingerprint`, `clear_removes_only_the_named_hold`, `a_running_persistent_daemon_keeps_the_command_off`, `a_missing_database_is_refused_and_not_created`, `hold_names_parse_and_unknown_ones_are_refused`; main `gateway_holds_commands_are_parsed`; records `identifies_without_ready_since_the_last_ready_one_are_counted_and_cleared`; sqlite `open_existing_never_creates_migrates_or_backs_up` |
| 70 | gw `a_slow_required_action_write_lands_after_the_stop` |
| 71 | gw `shutdown_aborts_a_runner_stuck_outside_a_select`, `shutdown_while_the_ledger_is_blocked_stops_the_runner_at_once`, `a_session_stopped_for_good_keeps_its_ledger_until_shutdown` |
| 72 | gw `a_ledger_call_without_an_answer_is_failed_or_slow` |
| 73 | writer `a_failed_middle_chunk_leaves_an_existing_inventory_as_it_was` |
| 74 | gate `a_hold_on_record_keeps_the_short_session_off`; ledger `a_hold_or_an_unreadable_record_refuses_any_identify`; switch `on_demand_refresh_with_a_hold_on_record_opens_no_session` |
| 75 | gw `a_required_action_in_ready_stops_the_session_and_is_recorded`, `a_required_action_update_stops_the_session_and_is_recorded`, `an_unparsable_first_ready_stops_and_keeps_a_present_action` |
| 76 | obs `a_required_action_in_ready_is_recorded_before_the_answer`, `a_required_action_in_a_ready_that_does_not_parse_is_recorded`, `a_ready_without_an_action_records_nothing`, `a_slow_hold_write_holds_the_answer_back_for_a_second_at_most`; client `close_4004_rejects_the_credential_even_when_the_caller_stopped_waiting`, `a_rest_401_before_hello_keeps_identify_off_the_wire`, `an_observation_after_a_rejection_records_it_without_connecting`, `a_hold_that_cannot_be_recorded_is_logged_and_the_latch_stays` |
| 77 | ledger `a_hold_learned_counts_in_this_process_even_when_recording_it_failed`, `a_rejection_is_recorded_with_the_configured_tokens_fingerprint`; gate `what_a_short_session_learns_keeps_the_next_one_off` |
| 78 | client `a_401_records_a_credential_rejected_hold_before_it_is_answered`, `a_401_dropped_while_its_body_is_read_still_records_its_hold`, `concurrent_401s_record_one_hold`, `a_final_401_for_a_replaced_token_is_superseded_not_rejected`, `a_slow_hold_record_delays_the_401_answer_by_at_most_its_bound`, `a_hold_that_cannot_be_recorded_logs_one_error_without_the_token`; credential `rejection_is_terminal_and_first_evidence_wins`, `rejection_of_a_superseded_token_does_not_trip_the_current_one`; api `a_rest_401_puts_a_credential_hold_on_record_in_every_mode` |
| 79 | switch `an_api_built_as_main_builds_it_keeps_the_short_session_off_a_hold` |
| 80 | store `identifies_without_ready_since_the_last_ready_one_are_counted_and_waived`; gw `waived_identifies_skip_the_without_ready_rule_but_count_for_cap_and_spacing`; ledger `waived_identifies_reach_the_policy_as_waived`; holds `clear_removes_only_the_named_hold` |
| 81 | obs `a_hold_is_noted_when_its_record_is_asked_for_before_the_write_starts`; ledger `a_noted_hold_counts_at_once_and_writes_nothing` |
| 82 | gate `a_short_session_keeps_the_gate_after_its_caller_gave_up`; obs `the_session_keeps_its_lease_until_its_task_ends` |
| 83 | gate `a_persistent_start_takes_the_session_lock_at_once` |
| 84 | ledger `the_holds_this_process_counts_hold_the_admission_too` |
| 85 | proto `sends_and_client_closes_are_logged_by_op_and_kind_only`, `kinds_have_log_names_without_payloads`, `closing_after_the_peer_closed_is_logged_as_its_echo`; gw `logs_carry_neither_the_token_nor_message_content` |
| 86 | gw `every_frame_sent_and_every_op_received_is_logged_at_info`, `a_first_frame_that_is_not_a_valid_hello_is_logged_by_its_op` |
| 87 | gw `a_4003_past_the_first_minute_resumes_and_an_invalid_session_reidentifies` |
| 88 | access `a_waiting_caller_gets_the_writer_between_back_to_back_holds`; ledger `an_admission_gets_the_writer_between_back_to_back_writes` |
| 89 | gw `the_17_38_incident_ends_with_one_identify_and_no_reconnect` |
| 90 | gw `an_invalid_session_within_a_minute_of_ready_stops_the_session` |
| 91 | gw `an_identify_counts_as_ready_only_after_its_first_ack`, `sessions_ended_after_ready_before_their_first_ack_cap_after_two` |
| 92 | gw `restarts_after_sessions_ended_right_after_ready_cap_at_the_third`, `restarts_keep_the_spacing_and_the_cap_of_the_persisted_log` |
| 93 | gw `an_identify_resumed_before_its_first_ack_counts_as_ready_at_the_resumed_ack` |
| 94 | access `an_unbounded_waiter_gets_the_writer_between_back_to_back_holds`, `a_caller_with_less_than_a_handover_left_tries_the_writer_at_once` |

Also from the code review: gw `a_latch_while_capped_stops_within_a_minute`
(N8), `the_spacing_jitter_is_drawn_once_per_identify` (N5),
`the_identify_count_follows_the_window` (N4); proto
`heartbeats_and_resume_keep_the_web_clients_key_order` (N1).

**Not covered end to end (N-10):** no test runs a whole session over
`StoreSessionLedger` on a file database that is then reopened by a second
session. Persistence is covered in parts: the session over a ledger fake,
and the ledger over a reopened file database (`ledger` tests above).

Also: store `v7_upgrade_adds_gateway_tables_keeps_discovery_blocks_and_backs_up`
(schema v8) and `activity_is_raise_only_and_skips_unknown_channels`.

## 12. Deviations from the web client and residuals (named)

| Behaviour | Web client | This design | Why |
|---|---|---|---|
| Heartbeat (`reader`) | op 40 [L] | op 1 | The reader profile's dialect; ~2,100 a day is a **new, constant** signal (S18a) |
| Heartbeat (`browser`, persistent) | op 40, `active`/`reasons` from focus [L]; never op 1 [L] | op 1 (since 2026-12-13) | Rules out op 40 without `qos_token` and op 41 as the cause of the 4003 (§15). About 2,100 op 1 a day under a browser identity is a **new, constant** signal that no web client sends |
| Heartbeat (`browser`, one-shot) | As above | op 40, `active:false`, `reasons:[]` | An unfocused tab [L]. `seq` is `null` before the first dispatch, where the web client sends 0 [L] (residual) |
| RESUME vs IDENTIFY | IDENTIFY when the last ACK is older than 3 min [L] | The same rule | Adopted (Q2); deviates from the task's literal rule, for bounded resumes |
| 4003 or op 9 `d:false` within 60 s of READY | Reconnects on every close but 4004; op 9 `d:false` IDENTIFIES [L] | Stops for the life of the process (`closed_after_ready`) | Fail closed after the 2026-12-12 incident (§15.4) |
| Presence | User's status; `idle`, `since>0`, `afk:true` when AFK [L] | `idle`, `since` = IDENTIFY time, `afk:true` from IDENTIFY on | "Always away"; user to confirm (S18b); deviates from the task's `unknown` |
| op 37 | For the guild on screen [L] | Never | Nothing is on screen |
| Shutdown close | Tab close: 1001 or none [I] | 1000 | Ends the session cleanly; the next start IDENTIFIES like a reload |
| Telemetry | `/science`, `/metrics` POSTs, acks while open (web §4 rows 7, 12, 14) | None | Read-only daemon (S18c) |
| Transport | `compress=zlib-stream`, `qos_token`, op 41 [L] | None | Existing residual mismatches (S18c) |
| `client_heartbeat_session_id` | Rotated after 30 min unused [L] | Constant for the process, days | Residual (S18c) |
| `reader` handshake | Browser `Origin` and `User-Agent` | Neither | The reader identity is openly non-web (Q1, S18c) |
| Restart after a rotation | Discards the old token | IDENTIFIES with the secret-file token | Residual; README check (S17) |
| `client_afk` | Away when idle, via op 3 [L] | Away declared once in IDENTIFY; `client_afk.supported:false` with `reason:"identify_presence_only"` | No op 3 is ever sent; whether pushes reach the phone is unverified |

**New on the wire compared with base `1e6cbeb` (code review, scope A §5).**
Unchanged: the URL queries, the handshake headers per profile, IDENTIFY
`properties` and `capabilities`. New, each a residual this design accepts:

| # | New on the wire | Web client | Status |
|---|---|---|---|
| 1 | The persistent IDENTIFY's presence, both profiles: `idle`, `since` = IDENTIFY time, `afk:true` (reader sent none; the browser one-shot sends `unknown`) | IDENTIFYs with the saved status and `afk:false`, then goes idle through op 3 [L]. An IDENTIFY already AFK at connect is not web behaviour [I] | Accepted (S18b, user to confirm) |
| 2 | op 40 heartbeats in the **browser one-shot** (it sent op 1) | op 40 [L] | Closer to the web client |
| 3 | About 2,100 op 1 heartbeats a day, both profiles (`browser` since 2026-12-13, §15) | op 40 [L] | Named above (S18a) |
| 4 | RESUME (op 6) frames and connections to `resume_gateway_url` hosts | The same [L] | Web-like |
| 5 | Client close **4000** on a zombie, op 7, op 9, a non-JSON frame and a bad HELLO | Its exact code is not in the evidence [unverified] | Residual |
| 6 | op 9 `d:false` answered by a new socket and IDENTIFY, not an IDENTIFY on the same socket | Unknown [S]/[I] | Residual |
| 7 | JSON key order: op 1, op 40 and op 6 in the web client's order (`op` first, then `d` in insertion order); IDENTIFY's keys alphabetical | Insertion order [L] | IDENTIFY's order is a residual, as before |
| 8 | Days-long sockets with no op 41, no `qos_token`, no zlib-stream, and a constant `client_heartbeat_session_id` | Present or rotated [L] | Named above (S18c) |
| 9 | Failure patterns, now bounded: no connect without an admitted IDENTIFY (F4), and at most about two IDENTIFYs without READY per rolling 24 h (F5) | — | Bounded by §3.6 |
| 10 | Close 1000 at shutdown | 1001 or none [I] | Named above |
| 11 | Close 1000 right after a READY that does not parse, then silence until a restart | — | Residual; fatal by design (§3.7) |
| 11a | Close 1000 right after a READY or an update that carries a required action, then silence until an operator clears the hold and restarts | Stays connected and shows the action [I] | Residual; fail closed by decision (b) (§3.7) |
| 12 | Messages and frames up to 128 MiB accepted; a larger READY ends the connection before READY | Unknown | Counted under §3.6's pre-READY rule |

Implementation residuals (not web-client deviations):

- The cause of the 4003 of 2026-12-12 is not established (§15). op 1 rules
  out one suspect; the other, an invalidation on Discord's side, is
  unaffected by it.
- An IDENTIFY whose session ends before its first ACK, and is not resumed,
  stays without READY, whoever ends it: Discord, or an operator restart
  within one heartbeat interval of READY (§3.6). A blip followed by a clean
  RESUME is marked at the first ACK after RESUMED. This errs on the side of
  fewer IDENTIFYs: two such in a window cap the session until the older
  leaves it (§9 step 4).
- A `mark_ready` that fails (a store error, or past the 5 s ledger bound)
  leaves its row unready, also if the session later turns stable (N11).
- A session that Discord ends within a minute of READY, but after its first
  ACK, stops (`closed_after_ready`) with its IDENTIFY counted as ready. Each
  restart may then IDENTIFY once more, bounded by the spacing and the cap.
- The 60 s of `closed_after_ready` are measured when the connection has
  ended, up to 1 s (the close handshake) after Discord's frame.

- The cached DM list snapshot shows an unknown recipient's id as its name
  (§6.3).
- `list_guilds` and `list_channels` stay REST (N7, deferred).
- A known dispatch whose payload does not parse is skipped and counted in
  `malformed_events`; its fact is lost until the next READY. A guild channel
  event that does not parse at least marks its guild's listing incomplete
  (F9).
- A hold on record (a rejection or a required action) blocks every token,
  in every mode (the `on_demand` one-shot included), and is cleared only by
  hand (§9), never by time, by a new token file or by a READY. A rejection is
  recorded under the
  secret-file token's fingerprint, also when Discord rejected a token READY
  had rotated in (A-R5); the fingerprint is information only.
- The `on_demand` one-shot records a rejection latched before it started
  although it met none itself, and the persistent session records a
  rejection whatever latched it: after a REST 401, which records its own,
  the same hold is written again (an upsert). This also covers a REST write
  that failed.
- Recording a hold gets one write of at most 1 s, in the session, the
  one-shot and the REST 401 alike, and is not retried. A write past that keeps running and
  lands unless the store fails or the process exits first (`warn`, "still
  being recorded"). A store error (`error`, "could not be recorded") leaves
  nothing on record: this process still keeps the hold (the session stops,
  the latch and the in-memory view stay), but a restart would IDENTIFY
  again (A-R4, A-R7, N-D).
- A release that takes longer than 1 s lands later; only a store error
  leaves a never-sent IDENTIFY counted (A-R4).
- `mark_ready` and `mark_stable` run as detached tasks, each bounded by the
  5 s ledger timeout (N11); a write they lose makes the ledger more cautious,
  never less.
- No session runs end to end over a reopened file database in a test (N-10,
  §11.1).
- `tungstenite` logs frames through the `log` crate at trace level; `main`
  caps transport logging (`TRANSPORT_LOG_CAPS`), and the log test captures
  `tracing` events only.
- The one-shot gate and `ping` use the holds read at startup plus what this
  process learned; they do not re-read the table on each call, so a hold
  another process writes later is not seen (B N-3; one daemon per
  database). Holds unreadable at startup stay refused until a restart, in
  the one-shot, the rounds and now also the persistent admission (A N4).
- `examples/observe_account.rs` reads no holds and counts against no cap:
  a development tool, never to be run with the production token (B N-2,
  A N3).
- Pre-existing (A N2): while an account sync settles, `get_sync_progress`
  can already show its terminal status although the job still holds the
  sync permit until `run_account_sync` returns. A `start_account_sync` in
  that window gets "an account sync job is already running" as
  `invalid_params`; a caller should retry shortly. The tests wait for the
  permit too.
- `gateway_identifies.waived` was added inside v8, which is unreleased: a
  database created by an earlier v8 build lacks the column and is refused
  at open (`database-upgrades.md`).

## 13. Decisions (Q1–Q7)

- **Q1:** both profiles allowed; away presence always sent; reader+persistent
  is a web-like lifecycle with an openly non-web identity.
- **Q2:** the web client's 3-minute ACK rule, named as a deviation; the cap
  still applies.
- **Q3:** 4015 stops without latching, visible in status; a restart retries.
- **Q4:** schema v8 tables, with a `database-upgrades.md` section and the
  backup disk cost in the README.
- **Q5:** report `on_demand`; `enabled` stays an accepted alias; the rename is
  in the revision 12 notes.
- **Q6:** `active_threads_without_guild_subscription` while live.
- **Q7:** activity-gated rounds deferred; S13 done now.

## 14. Review items

| Item | Folded into |
|---|---|
| B1 IDENTIFY burst on crash loops | §3.5 spacing from the log; §3.6; test 27 |
| B2 liveness from evidence | §3.4 bounded sends; §3.7 supervisor; §5.4 as-of; §6.1; §7.1; tests 28–30 |
| B3 absence is not deletion | §5.2 guild states; §5.5; test 31 |
| S1 unbodied activity | §5.4; test 14 |
| S2 ack rules | §5.4; test 14 |
| S3 null counts | §5.4 lower bound and stated regression |
| S4 generation after RESUME | §3.5; test 32 |
| S5 REST latch while live | §3.4, §3.7; test 33 |
| S6 unbounded RESUME | §3.5 (Q2); test 34 |
| S7 log off the socket task | §3.6 |
| S8 `merged_members` | §5.3; test 35 |
| S9 long-session events | §5.3 |
| S10 `required_action` | §5.3, §8.1; test 42 |
| S11 `inventory_stale` | §6.2; test 36 |
| S12 DM list snapshot | §6.3; test 37 |
| S13 event-enrolled threads | §6.7; test 38 |
| S14 checkpoint table readers | §3.6 (Q4) |
| S15 flush cost and ordering | §7.2; test 39 |
| S16 architecture | §2 gate; §5.2; §10 |
| S17 rollout | §1, §3.8, §9 |
| S18 detection residuals | §3.3, §3.4, §4, §12 |
| N1 unknown recipient names | §6.3 |
| N2 clock steps | §3.6 |
| N3 resume URL query | §3.5; test 12 |
| N4 restarts count | §3.6, §9 |
| N5 READY peak | §7.3 |
| N6 raise-only full flush | §5.3 |
| N7 `list_guilds`/`list_channels` | Deferred: a follow-up; the estimate keeps them as REST |
| N8 events never trigger REST | §5.3; test 41 |

**Code review (two scopes).** Committing with `persistent` off: no objection.
Stage 2 was NO-GO until these were fixed:

| Item | Folded into |
|---|---|
| F1 unparsable READY served stale state | §3.7 (fatal, documented choice; only structure fails); test 43 |
| F2 4004 after a READY rotation on the same socket | §3.5, §3.8; test 44 |
| F3 `USER_REQUIRED_ACTION_UPDATE` without the key | §3.7, §5.3; test 45 |
| F4 unwritable log looped connect–HELLO–close | §3.6 admission before connect; test 46 |
| F5 IDENTIFYs without READY spent the cap daily | §3.6 (two, then wait for the window); test 47 |
| F6, S-2, S-3 latch and `required_action` lost on restart | §3.7 `gateway_holds` with the token fingerprint; §8.1; §9 operator clear; test 48 |
| F7 untyped send boundary, hand-built allowlist test | §4; test 49 |
| F8 shutdown left the runner | §7.4; test 50 |
| F9 unparsable `CHANNEL_CREATE` left the guild complete | §5.3, §5.5; test 51 |
| S-1 per-minute read-state write rewrote the observation | §5.4, §7.2; test 52 |
| S-4 two daemons on one database | §2, §3.2 session lock; test 53 |
| S-5 `.partial` backups left behind | §9, `database-upgrades.md`; test 54 |
| A1–A14, B1–B12 missing negative tests | §11 tests 43–66 |
| Nits A: N1 key order, N2 own member, N3 one channel parse, N4 count, N5 jitter, N6 visibility, N7 latch before admission, N8 latch while waiting, N9 `Arc` snapshot and read-state view without channels, N10 non-JSON close, N12 `CloseFailed`, N13 HELLO bound | Done; N11 named in §12 |
| Nits B: N-1 (= A N4), N-2/N-3 README, N-4 stalled writer, N-5 flush order, N-6/N-7 docs, N-8 activity, N-9 visibility and target enrollment | Done |
| N-9 typed session record, shared timestamp formatter | Deferred: they cross crates and add no safety now |
| N-10 end-to-end ledger test | Named in §11.1 and §12 |

**Stage 2 incident (2026-12-12).** §15 analyses it; the changes are folded
into §3.4, §3.5, §3.6, §4, §8.2, §9, §11 (tests 85–88) and §12.

## 15. The stage 2 incident of 2026-12-12: 4003 right after READY

### 15.1 What happened

Profile `browser`, mode `persistent`, a fresh token. Times are UTC, from the
daemon's log:

| Time | Event |
|---|---|
| 17:38:42.738 | IDENTIFY admitted by the ledger |
| 17:38:45.931 | READY: no `auth_token`, `required_action_present` false |
| 17:38:46.032 | State `ready` (after the READY was folded) |
| 17:38:46.093 | Discord closes with **4003** "Not authenticated.": 162 ms after READY, 61 ms after `ready` |
| 17:38:47.095 | `resuming` after the transport backoff |
| 17:38:47.723 | `backing_off`, `session_invalidated`: the RESUME got op 9 `d:false` |
| 17:38:52.849 | The ledger answers `CACHE_BUSY`; "not connecting" |

The operator then set `disabled`. The log of that build had no line for a
frame sent, for HELLO or for its interval, so it cannot show what went out
between READY and the close. §8.2 now logs all of these.

### 15.2 What was sent, and why Discord might answer 4003 (Q1, Q2)

**What the client can send.** From the code (§4): one opening frame per
socket (op 2 or op 6, never both, never twice), heartbeats (on the timer,
or in answer to op 1), and close frames. The WebSocket library also answers
pings and closes at the protocol level. After Discord's 4003 the client asked
for a 1000, but the library refuses a second close and echoes Discord's
4003 instead (test 87), so no 1000 reached Discord before the RESUME. Every frame is serialized from a
typed operation, so a malformed frame cannot be sent.

Between READY (45.931) and the close (46.093), the only frame the client
could have sent is its **first heartbeat, which was op 40 then**. It goes
out at HELLO + interval × jitter, jitter uniform in [0, 1) (§3.4). HELLO
came between the admission (42.738) and READY. At 41.25 s, a beat by 46.09
needs a jitter below (46.09 − HELLO) / 41.25, which is at most about 0.08. Suppose the beat fell due while the
READY was being parsed and folded (synchronous, about 100 ms). It then
left when the loop came back at about 46.03, and a 4003 one round trip
later fits. That is possible, but a priori unlikely, and the old log
cannot tell either way.

**Public sources on op 40** (no login, no token, no Gateway contact):

- userdoccers, master
  [`bbd05352`](https://github.com/discord-userdoccers/discord-userdoccers/tree/bbd05352523ca466e8a1b36cea7897aa5e6c941e)
  (`pages/gateway/using-gateway.mdx`, `gateway-events.mdx`,
  `opcodes-and-close-codes.mdx`):
  - op 1 and op 40 "are functionally the same in regards to the Gateway
    lifecycle"; op 40 "is recommended for all clients, but is not
    required";
  - the QoS payload is `{ver, active, reasons}`, `ver` "currently 31", and
    `reasons` is `foregrounded` and `rtc_connected`;
  - op 41 is sent on connect and every 30 minutes, "recommended, but not
    required";
  - 4003: "You sent us a payload prior to identifying, or this session has
    been invalidated";
  - no capability bit, `qos_token` or op 41 is named as a prerequisite of
    op 40.
- The web client, build 693686 (version hash `95e50e24…`), fetched
  2026-12-12 17:43 UTC. Assets `web.7313b47fcaa51471.js` (SHA-256
  `738c2dd2…b69198`) and `fast-connect.f8c8d09df0319f09.js` (`d4c4719b…e49b2f`),
  read statically:
  - `_sendHeartbeat` sends op 40 `{seq, qos}`, also in answer to an op 1
    from Discord. It never sends op 1;
  - the QoS payload is `{active: reasons.length > 0, ver: 32, reasons}`,
    and `reasons` holds only `foregrounded` (window focused) and
    `rtc_connected`, so an unfocused tab sends `active:false, reasons:[]`;
  - the first beat comes after `Math.random() × interval`, as here;
  - `seq` starts at 0 (ours is `null` until the first dispatch);
  - IDENTIFY carries `capabilities` 1767421 and a `qos_token`, a protobuf
    `QosToken {client_provided {is_active}, derived {claims, signature,
    key_id}}`, whose derived part comes from READY's `qos_token`. The web
    client also sends op 41;
  - `_handleClose` treats only 4004 as terminal. Every other close, 4003
    included, reconnects through resume-or-identify, and op 9 `d:false`
    IDENTIFIES.
- [userdoccers#627](https://github.com/discord-userdoccers/discord-userdoccers/issues/627):
  a fresh web client sends `qos_token:"CgA="`, an empty `client_provided`.
- [userdoccers#406](https://github.com/discord-userdoccers/discord-userdoccers/issues/406)
  (2025-07-22, confirmed by the discord.py-self maintainer): a Python
  client heartbeating with op 40 only gets op 11. Discord also sends op 1
  from time to time, and the client must answer it.
- discord.py-self at
  [`f3301d9a`](https://github.com/dolfies/discord.py-self/blob/f3301d9a0a8561885c926a98524db37734b4cf67/discord/gateway.py):
  - commit [`4c260b9cc4`](https://github.com/dolfies/discord.py-self/commit/4c260b9cc4)
    (2026-03-20, "Implement QoS heartbeat", `ver` 27, `active:true`,
    `foregrounded`) sends op 40 from HELLO on, before IDENTIFY;
  - commit [`d0de36789f`](https://github.com/dolfies/discord.py-self/commit/d0de36789f)
    (2026-03-23) adds op 41 with op 40 at READY. Its comment mirrors the
    client and does not claim a server requirement;
  - it sends no `qos_token`, and its issue tracker has no 4003 report
    about op 40.
- [arikawa#242](https://github.com/diamondburned/arikawa/issues/242): a 4003
  caused by a frame sent before IDENTIFY (a data race). That cannot happen
  here, because each socket's first frame is op 2 or op 6.

**Conclusion.** No public source names a prerequisite whose absence makes
op 40 fatal. Still, our combination (`ver` 32, `active:false`, no
`qos_token`, no op 41) is not shown accepted by any public client, and op 40
was the only frame that could have reached Discord after READY. The
persistent session now sends op 1 (§3.4). This **rules out a suspect; it is
not a proven fix.** The other explanation is just as plausible: Discord
invalidated the session on its side (the 4003 text covers it), which fits
the RESUME being answered op 9 `d:false`. op 1 does nothing for that case.
Whether the token still works over REST after the incident is not known
here.

### 15.3 The reconnect and the `CACHE_BUSY` (Q3, Q4)

**The reconnect was as designed then (Q3).** On 2026-12-12 a 4003 was
resumable at any time (§3.5), as in the web client. The client echoed the
4003 close and RESUMEd to `resume_gateway_url` with the session id and seq.
The op 9 `d:false` closed with 4000 and backed off for the IDENTIFY spacing
(`identify_spacing`), and the next IDENTIFY would have gone to the default
URL 30–45 s after the first. It did not loop: every IDENTIFY went through
the ledger's spacing and cap. But each of those IDENTIFYs reached READY, so
the rule on IDENTIFYs without READY never fired. §15.4 changed both on
2026-12-13. The session now stops at the 4003, as test 89 shows by
replaying the incident, and test 90 covers an op 9 `d:false` in answer to a
RESUME. Past the first minute, test 87 still RESUMEs as above.

**The `CACHE_BUSY` was real (Q4).** The starvation below is proven by
test 88; that it is what happened at 52.849 is inferred from the timing [I].
The alternative is a single store step that held the writer for more than
4 s, which the fix does not cover. The READY's flush (§7.2) was likely still
writing. It takes the store's one writer and releases it per step, per role
and per 500 channels, microseconds apart. The ledger's admission is bounded
(4 s, §3.6), and a bounded caller only polls for the writer every 20 ms
(`try_lock` on an unfair mutex). It missed every gap and gave up as
`CACHE_BUSY`, which the session reports as `identify_log_unavailable` and
fails closed on. A normal startup is not affected: a process's first
admission precedes any flush, and RESUME never asks the ledger. A
re-IDENTIFY, and the ready, stable and release writes, could be hit. The
fix (§3.6) hands the writer to a waiting caller (test 88). Test 88 was red
without the fix, in the store test and in the ledger test.

### 15.4 Decision: a session ended right after READY

**The problem.** Until 2026-12-13 a Gateway that ended every session right
after READY spent the whole cap. Each IDENTIFY reached READY, so it counted
as ready. The 2-without-READY rule (§3.6) never fired, and the session sent
all 6 IDENTIFYs of a rolling 24 h within about 2.7–4 h, and again the next
day. Test 2 pinned that behaviour. The options were:

- **(a) Recommended:** mark an IDENTIFY `ready` only once its session has
  had a heartbeat ACK after READY (or has stayed ready for a short
  while). A session killed right after READY then counts as without READY,
  and the existing rule stops at two per rolling 24 h. This is a small
  change to when `mark_ready` runs.
- (b) Stop in `stopped_fatal` after a 4003 or an op 9 `d:false` that comes
  within a short time of READY, like `ready_unparsable`. The operator then
  has to act.
- (c) Keep the current rule: at most 6 IDENTIFYs a day.

**Decided 2026-12-13: (a) and (b) together.**

- (a) An IDENTIFY is marked ready at its session's first heartbeat ACK
  after READY, on the READY's connection or after a RESUME (§3.6). A session ended before that ACK counts as an
  IDENTIFY without READY, so two in a row cap the session for 24 h, across
  restarts.
- (b) A close 4003, or an op 9 `d:false`, less than 60 s after the last
  READY stops the session in `stopped_fatal` (`closed_after_ready`, §3.7).
  It does not IDENTIFY again in this process.

The 17:38 sequence now ends with one IDENTIFY and no reconnect (test 89).
The stop criteria (§9) name `closed_after_ready`, and also a 4003 or an op 9
`resumable=false` within the first hour.
