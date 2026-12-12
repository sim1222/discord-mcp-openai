# Why tokens die at the first Gateway IDENTIFY from this daemon: research and plan

Research for the token-revocation question raised on 2026-12-12. Written
2026-12-12 (UTC). The repository was at `61a0a3e`. This document is
research and a plan only; it changes no product code.

No Discord token was used. Nothing logged in, opened a Gateway connection
or called an authenticated endpoint. Discord was contacted only for the
public, unauthenticated web client: the `discord.com/login` HTML and its
JS bundles, read statically. The TLS measurements in §2.1 were made
against a listener on `127.0.0.1`.

## Labels

| Label | Meaning |
|---|---|
| **[L]** | First-party and read directly: Discord's web client (fetched 2026-12-12 19:26 UTC, build 693686), or this repository's code at `61a0a3e`. |
| **[M]** | Measured on this machine on 2026-12-12, with the daemon's exact TLS crates, against a local listener. No Discord contact. |
| **[S]** | Third-party: GitHub issues and code of selfbot or third-party clients, userdoccers, the press, the phoenix-extractor data. |
| **[I]** | Inferred. Reasoning, or a browser behaviour not captured here. |

Automating a user account is against Discord's Terms of Service whatever
the client looks like. Nothing below makes it permitted. Every further
revocation is also a risk to the account itself (§3.2, dpys #930: an
account disabled after token reuse).

---

## 0. Summary

**One new hard fact.** The daemon's TLS is not "unknown bot TLS". It is,
byte for byte at the JA4 level, the TLS of Discord's own new Rust desktop
client, Phoenix [M]/[S]:

| Connection | Daemon (rustls 0.23.45, aws-lc-rs) [M] | Phoenix stable, client 687742 [S] |
|---|---|---|
| Gateway WebSocket | `t13d101000_61a7ad8aa9b6_0d308c48d2a3` | `t13d101000_61a7ad8aa9b6_0d308c48d2a3` (identical) |
| REST | `t13d1011h1_61a7ad8aa9b6_0d308c48d2a3` (ALPN `http/1.1`) | `t13d1011h2_61a7ad8aa9b6_0d308c48d2a3` (ALPN `h2,http/1.1`) |
| REST with reqwest's `http2` feature | `t13d1011h2_61a7ad8aa9b6_0d308c48d2a3` (identical) | same |
| Edge/Chrome (BoringSSL), for contrast | — | `t13d1517h2_8daaf6152771_…` [S, FoxIO JA4 reference] |

Phoenix is built on the same crates: rustls 0.23.46 with aws-lc-rs,
reqwest 0.13.5, hyper 1.12, h2 and tokio-tungstenite 0.30 [S]. So the
daemon's inconsistency is "a first-party Rust transport that says it is
Edge (or `Discord Reader`)", not "a scripting library's TLS".

**The client side has not changed.** `Cargo.lock` has pinned rustls
0.23.45, reqwest 0.13.5 (HTTP/1.1 only) and, since `a9d8e00` (2026-10-10),
tokio-tungstenite 0.28 for every commit [L]. Tokens #1 and #2 lived on
the same TLS, the same IP and, for #3, the same `reader` identity. A
cause that explains "#1/#2 lived, #3–#5 died" therefore needs a change. Only
two candidates exist:

- **A state change on our side of Discord's ledger:** #2 was revoked on
  2026-12-10 between 02:17 and 02:47 UTC. The daemon then sent about 33 h
  of 401 traffic (about 2,000 discovery and 3,150 round requests) before
  #3 [L, daemon-request-behavior.md §5.3].
- **A change on Discord's side around 2026-12-10:** Phoenix early access
  was announced that day (21:44 UTC) [S]. The web bundle carries two
  per-user experiments named `2026-12-super-lettuce` and
  `2026-12-mega-lettuce` that add `X-Discord-TC: sl-v1` to every REST call
  [L]. Neither is shown to touch token handling [I].

**Ranking (§4), best fit first:**

1. **Account (or account-plus-IP) risk state** after #2's revocation and
   the 401 storm: any new session of this account is revoked at its first
   non-official-client signal. It explains the escalation (30 d → 12 d →
   10 min → seconds) and #3, which followed the community's best practice
   (fresh InPrivate login, window closed) and still died.
2. **A server-side rule introduced around 2026-12-10** that revokes a
   session whose transport contradicts the client it claims. It explains
   the date, #2's death mid-run, and #4 dying 7 s after a successful REST
   call. No public report backs it.
3. **Per-context rejection rather than revocation** (dpys #950): Discord
   refuses the token from this daemon only. It is not a cause but changes
   what every test means, and it can be checked with no token.
4. Concurrent use with the open browser (ruled out for #3), IP reputation
   alone, stale or missing IDENTIFY fields, READY `auth_token`, op 40: each
   fails fact 1 or a recorded fact.

**Recommended next step.** No more IDENTIFY with this account for now.
First the zero-token checks in §5 step 0: the Devices list, whether the
#4/#5 windows were open, `X-Discord-TC`. Then let token #6 run REST-only at
the stage-1 volume. As of 19:41 UTC on 12-12 it had sent nothing [coordinator],
so the REST-vs-IDENTIFY question is still open. If the operator owns a
second account, the most informative single test is §5 test T1:
the unchanged daemon on that account. It separates "this account" from
"this daemon" without spending one more token of the main account.

---

## 1. Facts and timeline

| When (UTC) | Event | Label |
|---|---|---|
| 2026-10-05 | First commit; rustls 0.23.45 + aws-lc-rs, reqwest 0.13.5 without `http2` | [L] `Cargo.lock` history |
| 2026-10-10 | Gateway IDENTIFY path added (tokio-tungstenite 0.28, `Discord Reader`, capabilities 1734653) | [L] `a9d8e00` |
| ~2026-11 | Token #1 lives about a month | operator |
| 2026-11-19 | InfoQ reports Discord rewriting desktop and mobile clients in Rust ("Phoenix"); "the browser client keeps rendering HTML with the application logic layer compiled to WebAssembly" | [S] |
| ~2026-11-28 | Token #2 loaded; about 96 IDENTIFYs a day plus the thread-search crawl | [L] daemon-request-behavior.md |
| 2026-12-02 / 12-03 | discord-client-rs #24 publishes Phoenix TLS/H2 fingerprints; dpys #951 asks for them | [S] |
| 2026-12-10 02:17–02:47 | Token #2 rejected during a scheduled run | [L] daemon-request-behavior.md §5.3 |
| 2026-12-10 → 12-11 12:04 | About 33 h of 401 traffic from the daemon with dead #2 | [L] ibid. |
| 2026-12-10 21:44 | MacRumors: Phoenix early access for Nitro subscribers "over the next few days" | [S] |
| 2026-12-11 07:37 | Token #3 (reader, one-shot). READY 07:37:49; all 401 by 07:47:54. Taken from an **InPrivate** window that was **closed before the server started** | [L]/operator via coordinator |
| 2026-12-11 20:19 | Web build 693686 goes live (`Last-Modified` of `/login`) | [L] |
| 2026-12-12 16:49 | Token #4 (browser, one-shot): `GET /users/@me` 200 at :18, IDENTIFY → close 4004 at :25 | [L] daemon-request-behavior.md §5.4 |
| 2026-12-12 17:38 | Token #5 (browser, persistent, op 40): READY at 45.931, close 4003 at 46.093, RESUME → op 9 `d:false` | [L] persistent-gateway.md §15 |
| 2026-12-12 19:12 | Token #5 retry: 4004 at IDENTIFY | memory / coordinator |
| 2026-12-12 19:16 | Token #6 installed, REST-only; **no request sent as of 19:41** | coordinator |

Still unknown (asked, §5 step 0): whether the #4/#5 windows were open;
whether the browser was logged out when #3–#5 died; whether those sessions
still show under Settings → Devices; whether the operator's REST requests
carry `X-Discord-TC`.

---

## 2. Question 1: what the web client sends, and what the daemon sends

Columns: **Web** is the Discord web client in Edge/Chrome, build 693686.
**Phoenix** is Discord's Rust desktop client, stable Linux client 687742,
as phoenix-extractor recorded it against a fake backend [S]. **Ours**
is this repository at `61a0a3e`. `web@N` is a byte offset into
`web.7313b47fcaa51471.js` (SHA-256 `738c2dd2…b69198`), `fc@N` into
`fast-connect.f8c8d09df0319f09.js` (`d4c4719b…e49b2f`), and `login@N` into
the `/login` HTML (`858a4c45…dcd264`), all fetched 2026-12-12 19:26 UTC.

### 2.1 Transport

| Item | Web | Phoenix | Ours, `browser` | Ours, `reader` |
|---|---|---|---|---|
| TLS library | BoringSSL [I] | rustls 0.23.46 + aws-lc-rs [S] | rustls 0.23.45 + aws-lc-rs [L] | same |
| Gateway JA4 | BoringSSL family, `t13d15xx…_8daaf6152771_…` [S/I]; ALPN for a WebSocket likely `http/1.1` [I] | `t13d101000_61a7ad8aa9b6_0d308c48d2a3` [S] | **`t13d101000_61a7ad8aa9b6_0d308c48d2a3`** [M] | same [M] |
| REST JA4 | `t13d1517h2_8daaf6152771_…` [S] | `t13d1011h2_61a7ad8aa9b6_0d308c48d2a3` [S] | `t13d1011h1_61a7ad8aa9b6_0d308c48d2a3` [M] | same [M] |
| GREASE, extension shuffling | yes / yes [S, FoxIO] | no / yes [S] | no / yes (order differed on all 3 captures) [M] | same |
| `supported_groups` order | X25519MLKEM768 first [I] | `29,23,24,4588` (X25519 first, ML-KEM last) [S] | `4588,29,23,24` (rustls `prefer-post-quantum`, a default feature) [M] | same |
| REST HTTP version | h2 (or h3 via `alt-svc: h3`) [L header]/[I] | HTTP/2 [S] | **HTTP/1.1 only** (reqwest built without `http2`, no `h2` crate in the lock) [L] | same |
| HTTP/2 SETTINGS | Chrome's [I] | `2:0;4:2097152;5:16384;6:16384\|5177345\|0\|m,s,a,p` [S] = hyper 1.x defaults (5 MiB conn window, 2 MiB stream, 16 KiB frame and header list) [L hyper source] | none (HTTP/1.1) | none |
| WebSocket HTTP version | HTTP/1.1 (a new connection to a host the page has no H2 connection to) [I] | HTTP/1.1 [S] | HTTP/1.1 [L] | HTTP/1.1 |
| REST cookies | `__dcfduid`, `__sdcfduid` (set by `/login`, 5 years), plus Cloudflare cookies [L headers] | not recorded | **none** [L] | none |
| REST `Accept-Encoding` | `gzip, deflate, br, zstd` [I] | `zstd,gzip,deflate,br` [S] | none (reqwest without decoders) [L] | none |

**Reading [I].** At the TLS layer the daemon is indistinguishable from
Phoenix on the Gateway, and differs from Phoenix only in ALPN on REST. It
is plainly not Chromium on either. The browser profile claims Edge 159 in
every header and property. A server that keys on JA4 sees "Phoenix
transport, Edge claims". Before Phoenix shipped, that JA4 meant "some
rustls program".

phoenix-extractor's author warned on 2026-12-11 that Phoenix's HTTP/2
fingerprint "is going to change" [S]. The match is a snapshot.

### 2.2 WebSocket upgrade

| Item | Web | Phoenix | Ours, `browser` | Ours, `reader` |
|---|---|---|---|---|
| URL | `wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream` [L `login@32394`, `web@7673533`] | `/?encoding=json&v=9&compress=zstd-stream` [S] | `/?encoding=json&v=9` [L `client_profile.rs:112`] | `/?v=9&encoding=json` |
| Header order and case | Chromium's: `Host, Connection, Pragma, Cache-Control, User-Agent, Upgrade, Origin, Sec-WebSocket-Version, Accept-Encoding, Accept-Language, Sec-WebSocket-Key, Sec-WebSocket-Extensions` [I] | tungstenite's: `Host, Connection, Upgrade, Sec-WebSocket-Version, Sec-WebSocket-Key, Origin, user-agent` [S] | tungstenite's: `Host, Connection, Upgrade, Sec-WebSocket-Version, Sec-WebSocket-Key`, then `user-agent, Origin, pragma, cache-control, accept-language, accept-encoding` in lower case except `Origin` [L tungstenite 0.28 `generate_request`, `client_profile.rs:122`] | the five protocol headers only |
| `Origin` | `https://discord.com` [L Fetch standard] | same [S] | same [L] | none |
| `User-Agent` | Edge 159 [I] | Electron-style `discord/0.0.120 Chrome/152… Electron/44.12.0` [S] | Edge 159 [L] | none |
| `Sec-WebSocket-Extensions` | `permessage-deflate; client_max_window_bits` [S dpys] | none [S] | none [L] | none |
| `Accept-Language` | Edge's list for a `ja` UI, e.g. `ja,en;q=0.9,…` [I] | none | `ja` [L] | none |
| Cookies | none: `discord.com` cookies are not sent to `discord.gg` [I, cookie scoping] | none | none | none |

Under the browser profile our upgrade matches neither Web (order, case,
extensions, compression) nor Phoenix (claimed UA, extra headers,
compression) [I].

### 2.3 IDENTIFY

| Key | Web, main path | Web, fast-connect path | Phoenix | Ours, `browser` | Ours, `reader` |
|---|---|---|---|---|---|
| Source | `_doIdentify` `web@7682846`, payload `web@7684098` [L] | `fc@32232` [L] | [S] | `gateway_protocol.rs:159` [L] | same |
| Key order | `token, capabilities, properties, presence, compress, client_state, qos_token` [L] | `token, capabilities, properties, client_state` [L] | as Web main [S] | **alphabetical**, also inside `properties` (serde_json without `preserve_order`) [L] | alphabetical |
| `capabilities` | 1767421 [L] | 1767421 [L] | 1767421 [S] | **1734653** (bit 15 off on purpose) [L `client_profile.rs:303`] | 1734653 |
| `properties` | super properties + `client_app_state` + `is_fast_connect:false` + `gateway_connect_reasons` + `installation_id` when known [L `web@7572910`] | super properties + `is_fast_connect:true` + `installation_id` when known [L] | desktop properties (`browser:"Discord Client"`, `client_version`, `os_arch`, `distro`, …) [S] | Edge super properties (build 692354), `is_fast_connect:false`, `gateway_connect_reasons:"AppSkeleton"`, `client_app_state:"unfocused"`, **no `installation_id`** [L] | `{os:"linux", browser:"Discord Reader", device:"Discord Reader"}` |
| `presence` | `SelfPresenceStore.getLocalPresence()` [L `web@7570069`] | **absent** [L] | `{unknown, 0, [], afk:false}` [S] | one-shot `{unknown, 0, [], afk:true}`; persistent `{idle, <now>, [], afk:true}` [L] | none (one-shot); idle (persistent) |
| `compress` | `false` [L] | absent [L] | `false` [S] | `false` [L] | `false` |
| `client_state` | `{guild_versions:{}}`, or cache versions [L] | `{guild_versions:{}}` [L] | same [S] | `{guild_versions:{}}` [L] | same |
| `qos_token` | always: protobuf `QosToken`, base64; `"CgA="` on a fresh client [L `web@7684230`, S userdoccers#627] | **absent** [L] | `"CgIIAQ=="` (`is_active:true`) [S] | **absent** | absent |
| `client_build_number` | 693686 since 2026-12-11 20:19 [L] | same | 687742 (its own numbering) [S] | 692354 (a tab not reloaded since 12-11 would still send this) [L] | n/a |
| `client_launch_id`, `launch_signature`, `client_heartbeat_session_id` | per launch; heartbeat id rotated after 30 min unused [L/S] | same | same [S] | one per process, signature with the client-mod bits cleared [L] | n/a |

**Combinations the official web client never produces [L/I]:**

- `is_fast_connect:false` without `qos_token`. The main path of build
  693686 always sends `qos_token` [L]; it was first reported on
  2026-09-10 (userdoccers#627) [S].
- Capabilities 1734653 with any current web build.
- A presence with `since:0` and `afk:true` and status `unknown`. The web
  client sends its settings status, `afk:false` until its AFK timer fires.
- No `installation_id` for a session created by a login that ran
  `GET /experiments` first (§2.4), since that call returns `installation`
  [L `web@12029226`]. A browser whose localStorage lost it could omit it
  [I].

The reader profile claims no web client, so none of these combinations
applies to tokens #1–#3.

### 2.4 Sequence around IDENTIFY

From build 693686 [L]:

1. **A logged-out page load** (the InPrivate login) runs
   `AuthenticationStore.initialize()` [`web@12030796`]. With no token it
   calls `GET /api/v9/experiments?with_guild_experiments=true` with
   `X-Super-Properties` [`web@12028619`, `web@12028984`]. The answer carries `fingerprint`
   (sent as `X-Fingerprint` until login succeeds) and `installation`
   (stored as `installation_id_v3`). Without an installation id it then
   fetches installation experiments.
2. **Login.** `POST /auth/login` with `X-Fingerprint`, after the CAPTCHA
   here. `LOGIN_SUCCESS` stores the token and drops the fingerprint
   [`web@12032876`].
3. **IDENTIFY follows at once** on the main socket with `installation_id`,
   `qos_token`, presence and capabilities 1767421. `SESSION_START_CLIENT`
   is tracked at the same moment [`web@7684431`]; `/science` batches follow.
4. **Every later page load with a stored token** opens the socket from an
   inline script in the HTML, before the main bundle runs, and sends the
   fast-connect IDENTIFY [`login@32050`–`32900`, `fc@32232`]. **No REST
   call precedes it.**

So an IDENTIFY with no REST before it is normal for the web client
(every reload). What a browser never does is present a token from a
second, unrelated client context: no cookies, no installation id, a
different TLS stack, a new `client_launch_id`, minutes after the login that
created it [I]. That is what the daemon does, under every profile.

The daemon's own sequences: #3 `get_me`, `list_dms`, IDENTIFY; #4
`get_me`, then IDENTIFY 7 s later; #5 IDENTIFY first [L].

### 2.5 Compression, `qos_token`, op 40 and op 41

| Item | Web | Ours |
|---|---|---|
| Transport compression | `zlib-stream` (pako `Inflate`, one context per connection) [L `web@7624400`]; `zstd-stream` only with `DiscordNative` | none |
| Heartbeat | op 40 `{seq, qos:{active, ver:32, reasons}}`, also in answer to op 1; first beat after `random × interval`; `seq` starts at 0 [L, client-profile-evidence.md §8] | persistent: op 1 since `d0e5a26`; one-shot browser: op 40 `active:false` |
| op 41 | sent when the client heartbeat session is created or replaced, then op 40 [L] | never |
| `X-Discord-TC: sl-v1` (REST) | every request, but only for users in `2026-12-super-lettuce` variation 1 or `2026-12-mega-lettuce` variations 2–10 [L `web@3116909`, `web@3119481`]; also present in build 692354 [L] | never |

---

## 3. Question 2: public evidence

Searched on 2026-12-12: the issue trackers of discord.py-self (dpys),
discord.js-selfbot-v13, userdoccers, arikawa, endcord, dissent, abaddon,
discordo, discord-client-rs and Vesktop; GitHub issue search for "user
token invalidated" and "4004 Authentication failed selfbot" since
2026-06; web search. One web query about evading TLS detection was refused
by the search tool and not pursued.

### 3.1 TLS, JA3/JA4 and HTTP/2 fingerprints

| Source | Date | What it says | What it does not show |
|---|---|---|---|
| [dpys #500](https://github.com/dolfies/discord.py-self/issues/500), maintainer | 2023-05-06, 07-03, 09-09 | "Discord utilizes TLS fingerprinting as part of anti-spam now"; "It's not done by Discord, it's done by Cloudflare, and they do look at gateway traffic"; "They don't look at it as much, but it is for sure looked at" | token revocation; the symptom was a 403 |
| [dpys #744](https://github.com/dolfies/discord.py-self/issues/744) | 2024-10 | 403 on `fetch_user` from a rented server, fixed by the curl_cffi branch | revocation |
| [dpys PR #767](https://github.com/dolfies/discord.py-self/pull/767) | merged 2025-04-13 | switch to curl_cffi for REST and Gateway; "Will significantly reduce encountered captchas" | revocation |
| [userdoccers #497](https://github.com/discord-userdoccers/discord-userdoccers/issues/497), maintainer of dpys | 2026-02-24 | "Discord also utilizes TLS fingerprinting"; the reporter's account was *locked* on opening DMs | revocation at IDENTIFY |
| [dpys #951](https://github.com/dolfies/discord.py-self/issues/951), [discord-client-rs #24](https://github.com/UwUDev/discord-client-rs/issues/24), [phoenix-extractor](https://github.com/UwUDev/phoenix-extractor) | 2026-12-02 to 12-12 | Phoenix's TLS and H2 fingerprints; the dpys maintainer will add them "once phoenix starts rolling out properly" (2026-12-10) | that Discord enforces anything new |

**No source found shows a token revoked for a TLS or HTTP/2 mismatch.**
The documented effects are 403s and CAPTCHAs. dpys (curl_cffi) and the
daemon can no longer be compared on TLS: dpys looks like Chrome, the daemon
looks like Phoenix.

### 3.2 One token, two client contexts

| Source | Date | What it says |
|---|---|---|
| [dpys #930](https://github.com/dolfies/discord.py-self/issues/930) | 2026-07-12 to 07-15 | Account **disabled with a "suspicious activity" email** a few hours after a nickname-guard selfbot ran, token copied from the desktop app, same IP. Maintainer: "this can often happen if the ip location and/or client info of a token changes rapidly"; "will likely disappear once you stop reusing your token in the desktop app + the library. grab a new one from incognito". Another user: "this issue was not happening before now … it revoke the token disable account". Another: "they are cracking down on user token acitivty after not caring for ages" |
| [endcord FAQ](https://github.com/sparklost/endcord/blob/main/docs/faq.md) | current (repo active 2026-12-11) | "Do not use endcord at the same time with the client from which you copied token from"; "Do not use same token across different third party clients" |
| [userdoccers #497](https://github.com/discord-userdoccers/discord-userdoccers/issues/497) | 2026-02-17 | reporter: "I've been leaving the original Discord tab open which is probably suspicious behavior" |
| [dpys #950](https://github.com/dolfies/discord.py-self/issues/950) | 2026-11-28, reply 12-08 | token 401 from network B while **still valid in the browser on network A**. Maintainer: "There isn't an explicit IP binding for tokens, but behavior like this may occur when Discord's anti abuse systems suspect token stealing or spam" |

This is the most direct support for "client info changing on one token is
a trigger". But in #930 the outcome was an account disable with an email,
which did not happen here. And #3 followed exactly the advice given there
(InPrivate login, window closed) [coordinator].

#950 also shows that **a 401 or 4004 seen by one client is not proof of
revocation**: the same token kept working in the browser.

### 3.3 Stale build numbers and missing IDENTIFY fields

| Source | Date | What it says |
|---|---|---|
| dpys `HeadersContext` | master `f3301d9a`, 2026-12-08 | falls back to build `9999` when scraping fails; "configuring your own header context from scratch is not recommended, as it may lead to account termination by anti-abuse systems" [client-profile-evidence.md §2.1] |
| [dpys #903](https://github.com/dolfies/discord.py-self/issues/903) | 2026-03-25 | `launch_signature` "Discord now expects it"; not reproduced, no consequence reported |
| [userdoccers #627](https://github.com/discord-userdoccers/discord-userdoccers/issues/627) | 2026-09-10 to 09-25 | `qos_token` appeared in IDENTIFY; "it was causing issues for me" (unspecified) |
| endcord | current | IDENTIFY without `qos_token` or `client_state`, capabilities 30717, op 1 with a `qos` body, Python OpenSSL TLS, no impersonation; its FAQ says "using it as-is is pretty much enough" |

No source reports revocation for a stale build number or a missing field.

### 3.4 IP reputation

Only indirect: dpys #950 (above); userdoccers on sessions tracking their
last location [client-profile-evidence.md §3.2]; endcord: "Do not use
public proxy, like VPN or especially TOR". Nothing ties a revocation to IP
reputation alone. Login and daemon share one IP here.

### 3.5 Late-2026 reports of tokens dying at the first IDENTIFY

**None found.** dpys's latest token issue is #950 (REST, IP change).
discord.js-selfbot-v13's tracker has been quiet since 2025-10. arikawa's
newest token issue is from 2024. endcord, dissent, abaddon, discordo and
discord-client-rs have no report of logouts or 4004 since 2026-12-01. The
trackers are small and the window since 12-10 is two days, so this is weak
evidence. Most of those clients use their own TLS (Python OpenSSL, Go,
C++), so their silence argues against a broad rule against non-browser
TLS. It says nothing about a rule aimed at rustls/Phoenix JA4 with
non-Phoenix claims.

---

## 4. Question 3: hypotheses, ranked

Fact 1: #1 and #2 lived about 30 and 12 days with about 96 IDENTIFYs a
day, reader identity, this TLS, this IP. Fact 2: #3–#5 died at or right
after their first IDENTIFY. Every hypothesis must name what changed between
them.

| Rank | Hypothesis | Fact 1 | Fact 2 | What changed | Evidence for | Against |
|---|---|---|---|---|---|---|
| 1 | **H-A. Account or account-plus-IP risk state.** After #2 was revoked and the daemon then sent ~33 h of 401s, Discord treats any session of this account that shows a non-official-client signal as stolen | yes: risk was low then | yes, under every profile, and faster each time | #2's revocation and the 401 storm [L, confirmed] | the escalating lifetimes; #3 followed the InPrivate-and-close practice and still died; dpys #930 ("suspicious activity detection"); the login CAPTCHA shows Discord already rates the login risky | no email, lock or reset (#930 had one); no source documents such a state [I] |
| 2 | **H-B. A server-side rule from about 2026-12-10** that revokes a session whose transport contradicts its claim (now that Phoenix ships rustls, "rustls JA4 + Edge/Reader claims" is a clean signal) | yes: before the rule | yes | the rule, dated by #2's death (12-10 02:17–02:47) and the Phoenix rollout (announced 12-10 21:44) [I] | timing; dpys maintainer: Cloudflare scores Gateway traffic; Phoenix-JA4 identity is new in December | two date points; no public report; silence from non-impersonating clients weakens the broad version (§3.5); #2 died before the public Phoenix announcement |
| 3 | **H-C. Per-context rejection, not revocation.** Discord refuses the token from the daemon's context; the token stays valid elsewhere | — | — | — | dpys #950 | the 90-minute retry of #5 also got 4004, but from the same context |
| 4 | **H-D. Concurrent use** with the open browser tab | only if the browser was closed for #1/#2 | **no for #3**: window closed before the server started; unknown for #4/#5 | — | dpys #930, endcord FAQ | operator fact for #3 |
| 5 | **H-E. IP reputation alone** | no: same IP for #1/#2 | — | only if the 401 storm worsened the IP's score, which folds into H-A | CAPTCHAs at login | the browser on the same IP works |
| 6 | **H-F. Stale build, missing or impossible IDENTIFY fields** (§2.3) | no: the reader IDENTIFY had fewer fields and lived | not for #3 (reader) | only via H-B | userdoccers/dpys "matters to anti-abuse" | #3 |
| 7 | **H-G. READY `auth_token` rotation, op 40** | — | no | — | — | #5's READY had no `auth_token`; #4 died before any heartbeat; #5's retry got 4004 |

**How H-A and H-B differ in prediction.**

- Under H-A, a clean second account with the *unchanged* daemon survives;
  REST-only #6 may die too, because any non-official signal counts; waiting
  may help.
- Under H-B, the clean account dies at its first IDENTIFY as well; REST-only
  #6 survives if the rule sits on the Gateway; a transport-consistent client
  survives.

**What #4 says.** `GET /users/@me` returned 200, and the IDENTIFY 7 s later
got 4004. Either the REST call triggered an asynchronous revocation within
7 s, or the IDENTIFY was refused synchronously for this context (H-C), or
the token was dying anyway. #6's first REST calls separate the first case
from the others.

**What #5 says.** READY arrived, so the IDENTIFY was accepted. The session
was then invalidated 162 ms later, and the token was dead 90 minutes later.
That looks like an asynchronous evaluation of the new session, finishing
within about 3 s of IDENTIFY [I].

---

## 5. Question 4: plan, smallest first

Two costs are kept apart: **tokens at risk** (each revocation may escalate
to account action, §3.2) and **implementation cost**.

### Step 0. Zero tokens, zero code (do first)

| Check | Who | Confirms | Rejects |
|---|---|---|---|
| Settings → Devices in the operator's own client: are the sessions created for #3, #4 and #5 still listed? | operator | listed and the token works in that browser → **H-C**: the daemon's context is refused, the account is fine | gone → revoked (H-A or H-B) |
| Were the #4/#5 InPrivate windows still open when the daemon started? | operator | open → H-D possible for #4/#5 | closed → H-D out everywhere |
| Is the operator's everyday session (other devices) unaffected? | operator | unaffected → the rule is per session, not "revoke the account" | — |
| DevTools: does REST carry `X-Discord-TC: sl-v1`? Also a HAR with WebSocket frames from one fresh InPrivate login, `Authorization` and cookies stripped | operator | present → the operator is in a December experiment bucket the daemon never matches (weak support for H-B); the HAR turns §2's [I] rows into recorded facts | absent → drop the lettuce line |

### Step 1. REST-only on token #6 (already installed, no new token)

Stage 1 as planned: gateway `disabled`, low REST volume, at least until
2026-12-19. Its first request is also the first data point.

- **#6 dies on its first REST calls** → REST alone triggers it: H-A, or
  REST fingerprint (HTTP/1.1, no cookies, rustls). No Gateway work can help
  until that is fixed.
- **#6 lives ≥ 7 days** → the Gateway path is the trigger (H-B or H-F on
  the Gateway). Keep the Gateway off, or go to step 3.

Cost: none. Risk: #6 only, which is already committed to this.

### Step 2. Code only, no token: make transport and claims consistent

Whichever identity is chosen, transport and claims must say the same
thing. Two coherent targets exist; a mix is worse than either.

**2a. Chromium-consistent (matches the Edge login that created the token).**

- REST and WebSocket through a BoringSSL client with Chrome emulation:
  [wreq](https://github.com/0x676e67/wreq) (Apache-2.0, 6.0.0-rc.31 and
  0.16.5, updated 2026-11-25) with
  [wreq-util](https://github.com/0x676e67/wreq-util) emulation profiles,
  which include WebSocket over HTTP/1.1 and HTTP/2. Its newest profiles on
  2026-12-12 are **Chrome157 and Edge148**: Edge 159 cannot be matched
  today. Chromium's TLS rarely changes between nearby majors [I], but the
  UA, `Sec-CH-UA` and super properties must then claim the emulated
  version, which no longer matches the login browser's.
- Alternative: a curl-impersonate sidecar
  ([lexiforest/curl-impersonate](https://github.com/lexiforest/curl-impersonate)
  v2.4.2, 2026-12-07), for example through curl_cffi, which dpys uses for
  REST and the Gateway. That adds a second runtime and an IPC boundary.
- Plus the client-level fields: `zlib-stream`, capabilities 1767421,
  `qos_token` (`"CgA="`, then the derived part from READY), op 40 with
  `foregrounded` while "active", op 41, the live build number scraped from
  `/login`, insertion-ordered JSON, Chromium's upgrade headers and
  `permessage-deflate`.
- Cost: medium to large. It replaces reqwest and tokio-tungstenite in
  `discord-api`; BoringSSL needs cmake, clang and Go in the Docker build,
  plus `prefix-symbols` against openssl-sys conflicts. Still missing:
  cookies, `installation_id`, `/science`.

**2b. Phoenix-consistent (matches the transport we already have).**

- Enable reqwest's `http2`, which gives Phoenix's REST JA4 [M] and,
  through hyper's defaults, Phoenix's H2 SETTINGS [L/S]. Set the rustls
  key-exchange order to Phoenix's (X25519 first). Ask for `zstd-stream`.
  Send Phoenix's properties, `qos_token` `"CgIIAQ=="`, op 40
  `active:true`, capabilities 1767421.
- Cost: small to medium (a zstd stream decoder, properties, a profile).
- Caveats [I]:
  - the token comes from an Edge login, so the session's client info would
    jump from Edge to "Discord Client", the #930 pattern;
  - Phoenix is early access (Nitro; Mac and iPhone per the press, Linux
    AppImages exist), so a Phoenix session on an account that never ran
    Phoenix may itself be unusual;
  - Phoenix's fingerprint is moving (§2.1).

**Recommendation for step 2:** do not build either until steps 0 and 1
report. If step 1 points at the Gateway, prefer 2a, because it agrees with
the login that created the session.

### Step 3. Token-risking tests, one token each, ordered by information per token

| Test | What it costs | Confirms | Rejects |
|---|---|---|---|
| **T1. A second account the operator owns, unchanged daemon** (browser profile, one-shot, same server). It risks that account's token, none of the main account's. Note that the two accounts would share an IP | operator consent; no code | dies at first IDENTIFY → **H-B** (the daemon is the trigger) | lives for days → **H-A** (this account's state) |
| **T2. Real Chromium on the server** (headed under Xvfb, a persistent profile, InPrivate-equivalent fresh login, window kept as the only client) | a few hours of setup; one main-account token | dies → no fingerprint work can help: H-A or IP. Stop Gateway work | lives → the daemon's client-level fingerprint is the trigger; go to T3 |
| **T3. Step 2's consistent client**, fresh InPrivate login, window closed, first IDENTIFY after a quiet hour | step 2's cost; one main-account token | lives ≥ 7 days → H-B/H-F, fixed | dies → H-A, or a signal not yet matched (cookies, installation id, `/science`) |
| **T4. Headless browser holding the Gateway** for the daemon (last resort): the daemon reads READY and dispatches from a real Chromium page through CDP | large: a browser process, a bridge, ongoing upkeep; one token | — | — |

Run at most one token-risking test at a time, at least a day apart, and
stop at the first revocation. Each revocation costs a login and may
escalate.

### The smallest plan of all

Keep the Gateway `disabled` permanently and accept the trade-offs already
accepted for stage 1 (DMs up to 24 h late, active forum threads hidden
until archived). This is only viable if step 1 shows that REST alone keeps
a token alive.

---

## 6. Reproducing the measurements

- **Bundle.** `curl https://discord.com/login`, then fetch
  `/assets/web.7313b47fcaa51471.js` and `/assets/fast-connect.f8c8d09df0319f09.js`;
  check the SHA-256 values in §2 and grep the offsets.
- **JA4 [M].** A scratch crate with `reqwest = "=0.13.5"` (`rustls`,
  without and with `http2`), `tokio-tungstenite = "=0.28.0"`
  (`rustls-tls-webpki-roots`) and the repository's `Cargo.lock`. Resolve
  `discord.com` and `gateway.discord.gg` to a `127.0.0.1` listener that
  records the first TLS record, then compute JA4 from it. Three captures
  per stack gave one JA4 each and a different extension order each time.
  The raw JA4 strings equal phoenix-extractor's `ja4_r` apart from the ALPN
  field.
- **Phoenix [S].**
  `UwUDev/phoenix-extractor/builds/latest-stable-linux-x64/`
  (`tls_fingerprints.json`, `websocket_handshakes.json`,
  `gateway_identify.json`, `http2_fingerprint.json`, `rust_libraries.json`),
  read 2026-12-12.

## 7. Sources

- Discord web client, build 693686, fetched 2026-12-12 19:26 UTC:
  https://discord.com/login, https://discord.com/assets/web.7313b47fcaa51471.js,
  https://discord.com/assets/fast-connect.f8c8d09df0319f09.js; build 692354:
  https://discord.com/assets/web.1ce45d3f9a21eb47.js
- Phoenix: https://github.com/UwUDev/phoenix-extractor,
  https://github.com/UwUDev/discord-client-rs/issues/24,
  https://www.macrumors.com/2026/12/10/discord-rebuilt-app/ (2026-12-10),
  https://www.infoq.com/news/2026/11/discord-rust-rewrite-gpui-zed (2026-11-19)
- JA4 reference: https://github.com/FoxIO-LLC/ja4 (README, Chrome example)
- discord.py-self: https://github.com/dolfies/discord.py-self issues
  [#500](https://github.com/dolfies/discord.py-self/issues/500),
  [#744](https://github.com/dolfies/discord.py-self/issues/744),
  [#903](https://github.com/dolfies/discord.py-self/issues/903),
  [#930](https://github.com/dolfies/discord.py-self/issues/930),
  [#950](https://github.com/dolfies/discord.py-self/issues/950),
  [#951](https://github.com/dolfies/discord.py-self/issues/951), PR
  [#767](https://github.com/dolfies/discord.py-self/pull/767)
- userdoccers: [#497](https://github.com/discord-userdoccers/discord-userdoccers/issues/497),
  [#627](https://github.com/discord-userdoccers/discord-userdoccers/issues/627)
- endcord: https://github.com/sparklost/endcord (`docs/faq.md`, `endcord/gateway.py`)
- wreq: https://github.com/0x676e67/wreq, https://github.com/0x676e67/wreq-util;
  curl-impersonate: https://github.com/lexiforest/curl-impersonate
- This repository: [client-profile-evidence.md](client-profile-evidence.md),
  [web-client-request-behavior.md](web-client-request-behavior.md),
  [daemon-request-behavior.md](daemon-request-behavior.md),
  [persistent-gateway.md](persistent-gateway.md) §15
