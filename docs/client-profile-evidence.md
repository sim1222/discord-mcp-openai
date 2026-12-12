# Discord web client fingerprint, user-token invalidation, and persistent Gateway sessions: evidence

Research for Workstream C of the user-token expiry plan. Captured **2026-12-11** (UTC). The repository was at `c816f4b`.
This document records evidence only. It changes no code.

## How to read the labels

Every value carries one of three labels:

| Label | Meaning |
|---|---|
| **[L]** | Verified from a first-party Discord or vendor source fetched on 2026-12-11. This means one of: Discord's own `discord.com/login` HTML, the first-party web JS bundle and its chunks read statically, Google's Chrome version feed, Mozilla's Firefox version feed, Microsoft's Edge update feed, or Microsoft's Edge documentation. |
| **[S]** | Verified from a third-party source: discord.py-self, discord.js-selfbot-v13, the unofficial userdoccers API docs, the discord.py-self "info API" (cordapi), or a GitHub issue. |
| **[I]** | Inferred: reasoning, a browser-standard behaviour not captured here, or a value not seen in any source. |

> **Important limitation.** No header or payload here was captured from a real, logged-in official client's network traffic. [L] values for headers and IDENTIFY come from a *static read* of the first-party bundle (build 692354). They show what the code sends, not a recorded wire capture. §6 describes a cheap operator capture that would turn the key values into recorded facts.

## Sources (pinned)

| Source | Version / date | Notes |
|---|---|---|
| `https://discord.com/login` `window.GLOBAL_ENV` | fetched 2026-12-11T12:25:53Z | `BUILD_NUMBER:"692354"`, `VERSION_HASH:"03f444811dd73fe123eaff23410b9d5f79372519"`, `SENTRY_RELEASE:"2026-12-10-…-discord_web"`, `API_VERSION:9`, `GATEWAY_ENDPOINT:"wss://gateway.discord.gg"`, `RELEASE_CHANNEL:"stable"` |
| `https://discord.com/assets/web.1ce45d3f9a21eb47.js` | build 692354; 13,487,225 bytes; SHA-256 `f0e7f375e2fc7916f53a7084195be948a872184d0a36c8e74b276faef451c649` | static read only, not executed; byte offsets are cited as `web@<offset>` |
| `https://discord.com/assets/fast-connect.4d386a18d9d1e0f3.js` | build 692354; 33,968 bytes; SHA-256 `f0e19b6e322efc903f6a83bd6df2a3e05968b3878ae7a1a3a7b1d517102bd129` | early IDENTIFY path; cited as `fc@<offset>` |
| Inline fast-connect script in `discord.com/login` | same fetch | early Gateway URL; cited as `login@<offset>` |
| `https://discord.com/assets/40715.b38a501065648eae.js` | build 692354; 43,211 bytes; SHA-256 `eb954f7e619a71ab572a7fddf4ef908628d88d7ac985f38ebbae19b0d2700191`; fetched 2026-12-11 | webpack module 214958, the bundled platform.js that the super-properties code calls as `en()`; cited as `c40715@<offset>` |
| Microsoft Edge update feed `https://edgeupdates.microsoft.com/api/products` | fetched 2026-12-11T13:14:49Z | Stable, Linux x64 `159.0.4402.55`, published 2026-12-10T22:04 |
| Microsoft Learn, "Detect Microsoft Edge from your website" (`microsoft-edge/web-platform/user-agent-guidance`) | page `ms.date` 2024-01-04 | Edg token format, reduced versions, Sec-CH-UA example |
| Microsoft Learn, `UserAgentReduction` policy | page `ms.date` 2026-05-20 | reduced UA is the default since Edge 119; the policy is obsolete after Edge 144 |
| Google Chrome versionhistory API (`platforms/linux/channels/stable`) | fetched 2026-12-11T12:26:01Z | Linux stable is `159.0.8154.58`, serving since 2026-12-08T19:47Z (fraction 1) |
| Mozilla product-details `firefox_versions.json` | fetched 2026-12-11T12:26:01Z | `LATEST_FIREFOX_VERSION:"162.0"`, `LAST_RELEASE_DATE:"2026-12-08"` |
| discord.py-self (`dolfies/discord.py-self`) | master `f3301d9a` (2026-12-08). Files: `tracking.py` `3ff925c2` (2026-12-08), `gateway.py` `f3301d9a` (2026-12-08), `http.py` `2ba64a9a` (2026-08-02), `flags.py` `025d55df` (2026-07-09), `state.py` `6792e705` (2026-08-02), `docs/guild_subscriptions.rst` `51d43a15` (2024-02-26) | actively maintained; emulates the **web** client by default |
| discord.py-self info API `POST https://cordapi.dolfi.es/api/v2/properties/web?browser=…&platform=linux` | fetched 2026-12-11T12:26:08Z | third-party service run by the discord.py-self author. Chrome and Firefox answered. `browser=edge` returned HTTP 202 with all-null properties twice (13:17 and 13:18Z), so there is no third-party Edge data. |
| discord.js-selfbot-v13 (`aiko-chan-ai`) | main `bf383189` (2025-10-11) | **stale**, and emulates the *desktop* (Electron) client. Useful only for header *names* and a dated build number (455964). |
| userdoccers (`discord-userdoccers/discord-userdoccers`) | master `bbd05352` (2026-11-01). Pages: `reference.mdx` (2026-08-18), `gateway/using-gateway.mdx` (2026-08-13), `gateway/gateway-events.mdx` (2026-08-27), `authentication.mdx` (2026-08-12), `topics/rate-limits.mdx` | unofficial user-API docs |
| WHATWG Fetch standard, "append a request `Origin` header" | fetched 2026-12-11 | browser behaviour for `Origin` |
| discord.py-self issue #950 | opened 2026-11-28; maintainer reply 2026-12-08 | user token 401 after an IP change |
| discord.js-selfbot-v13 issue #647 | 2023-05 | logging out revokes the token; incognito login is the community workaround |
| This repo: `docs/browser-api-evidence.md` | earlier capture | recorded stable build 634304 at that time |

---

## 1. Summary

**Fingerprint (goal 1):**

- The live web client (build 692354) sends IDENTIFY with `capabilities: 1767421` [L, `web@7659461`, `fc@32258`]. That is today's daemon value 1734653 **plus bit 15** (`CHANNEL_OBFUSCATION`).
- The web client connects to `wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream`. It uses `zstd-stream` only inside the desktop app [L, `login@32450`, `web@7598333`].
- Its periodic heartbeat is **op 40 QoS Heartbeat** [L, `web@7660818`]. Op 1 appears in the bundle only as an incoming case.
- Every REST call carries the following [L, `web@3105973`–`3106493`]:
  - `X-Super-Properties`;
  - `X-Discord-Locale`;
  - `X-Discord-Timezone` (when the timezone resolves);
  - `X-Debug-Options` (default `bugReporterEnabled`).
- Same-origin GETs from a browser carry **no** `Origin` header [L, Fetch standard]. The WebSocket handshake always carries `Origin`.
- The current build number can be obtained, first-party, from `"BUILD_NUMBER":"(\d+)"` in the `discord.com/login` HTML [L]. This is the same method discord.py-self uses [S].

**Token death (goal 2):**

- The constant factors cannot alone explain a 10-minute death. Tokens #1 and #2 lived about 30 and 12 days with the same bot-like UA, the same "Discord Reader" IDENTIFY and the same capabilities.
- **Most likely [I]:** Discord's anti-abuse revoked a session that was already high-risk.
  - The only change the plan confirms for token #3 is about 29 h of 401 traffic with the dead token #2 just before it.
  - It is unknown whether the CAPTCHA was also new for token #3 (§3.3).
  - The non-browser fingerprint would have contributed by making the session look stolen.
- **A new candidate to rule out:** the daemon advertised `AUTH_TOKEN_REFRESH` (bit 8) but ignored READY `auth_token`. The official client adopts it [L, `web@7562644`]. *Update (Workstream A): the daemon now adopts it in memory and logs its presence.*
- **New operator facts (§3.5):**
  - The operator logs in with Edge on Linux, from the same public IP as the server.
  - The login hit only a CAPTCHA, with no account lock.
  - The token was copied from an arbitrary Network-tab request.
  - These facts remove the IP-change and account-lock explanations. They add no new change for token #3.
  - The ranking keeps its order, but cause 1's lead over cause 2 has narrowed. The "copied a pre-rotation token" variant ranks at or below cause 2.
- Details, the ranking and the discriminating tests are in §3.

**Defaults (goal 3):**

- Generic: Chrome 159 on Linux, build 692354, `capabilities` 1767421. Details are in §4.
- **For this operator: Edge 159 on Linux (§4.4).** Its super-properties `browser` is `"Edge"`.
- Must be overridable because they go stale: the build number and the browser UA/version.
- Must be overridable because they are deployment-specific: locale, timezone, and the choice of browser family. These should match the browser used to log in.

---

## 2. Current Discord web client fingerprint (Linux)

### 2.1 Client build number and how to obtain it

| Item | Value | Label / source |
|---|---|---|
| Current stable web build | **692354** (`SENTRY_RELEASE` dated 2026-12-10) | [L] `discord.com/login` GLOBAL_ENV, 2026-12-11T12:25:53Z |
| Same value from the third-party info API | 692354 | [S] cordapi, 2026-12-11T12:26:08Z |
| How the web client sets it | `parseInt("692354",10)` is compiled into the bundle and sets `client_build_number` | [L] `web@~331700` (super-properties init) |
| Scrape method | `GET https://discord.com/login`, then regex `"BUILD_NUMBER":\s*"(\d+)"` | [L] verified today; [S] discord.py-self `tracking.py` `_BUILD_NUMBER_REGEX` / `scrape_client_build_number` |
| Library fallback when scraping fails | discord.py-self uses `9999` | [S] `HeadersContext.FALLBACK_BUILD_NUMBER` |
| Historical points | 396858 (userdoccers web example); 455964 (djs-selfbot, 2025-10-11); 634304 (this repo's earlier capture); 692354 (2026-12-11) | [S]/[L] |
| Rate of change | about 555 builds/day: (692354 − 455964) over 426 days | [I], arithmetic |

Discord does not reject stale numbers outright: discord.py-self falls back to `9999` [S]. userdoccers says the build number gates experimental features and matters to anti-abuse [S]. A stale number is therefore a fingerprint signal, not a hard failure [I].

### 2.2 REST `User-Agent`

Browsers send their own `navigator.userAgent` [I, browser-standard]. Since UA reduction, Chrome reports only its major version. Firefox on desktop keeps the frozen `Gecko/20100101` trail.

| Browser | Value (2026-12-11) | Label |
|---|---|---|
| Chrome 159, Linux | `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36` | The major version is [L] (Google feed). The format is [S] (`format_chromium_user_agent`) and was confirmed by the cordapi output [S]. |
| Firefox 162, Linux | `Mozilla/5.0 (X11; Linux x86_64; rv:162.0) Gecko/20100101 Firefox/162.0` | The version is [L] (Mozilla feed). The format is [S] (`format_firefox_user_agent`). |

**Disagreement:** for Firefox, cordapi reports `Firefox/159.0`, which is the same major as Chrome and suspicious. Mozilla reports 162.0. Prefer Mozilla.

### 2.3 `X-Super-Properties` (base64 of a JSON object)

The web client builds the object once, then extends it [L, `web@329900`–`332900`, `web@4717414`, `web@12631695`]. Just before computing the header on **every** REST request, it refreshes `client_heartbeat_session_id` and `client_app_state` (`(0,x.D)()` precedes `getSuperPropertiesBase64()`) [L, `web@3105973`, `web@4717414`].

Key order as the code inserts it. JSON key order is unlikely to be checked, but it costs nothing to match:

| # | Field | Web-client value for Chrome on Linux | Label / note |
|---|---|---|---|
| 1 | `os` | `"Linux"` | [S] cordapi; [L] code path `os=eA()` |
| 2 | `browser` | `"Chrome"` (or `"Firefox"`) | [S] cordapi; [L] `browser=eh()` |
| 3 | `device` | `""` | [L] `eI()` returns `""` for desktop UAs |
| 4 | `device_model_name` | `""` | [L] set literally to `""`. **Absent from cordapi and discord.py-self output**; that they lag the client is [I]. |
| 5 | `system_locale` | browser language, e.g. `"en-US"` | [L] field; the value is [I] deployment-specific |
| 6 | `has_client_mods` | `false` | [L] (re-set later; the key keeps its first position) |
| 7 | `browser_user_agent` | same string as the `User-Agent` header | [L] `window.navigator.userAgent`; userdoccers says it should match the header [S] |
| 8 | `browser_version` | `"159.0.0.0"` (Firefox: `"162.0"`) | [S] cordapi; [L] `en().version` |
| 9 | `os_version` | `""` on Linux | [S] cordapi; [L] `en()?.os?.version ?? ""` (Windows gives `"10"`) |
| 10–13 | `referrer`, `referring_domain`, `referrer_current`, `referring_domain_current` | `""` for direct navigation | [L] from `document.referrer`; cached in localStorage at first visit. `search_engine`, `mp_keyword` and `utm_*` appear only when present. |
| 14 | `release_channel` | `"stable"` | [L] |
| 15 | `client_build_number` | `692354` (integer) | [L] |
| 16 | `client_event_source` | `null` | [L] (`"OVERLAY"` only in the overlay) |
| 17 | `client_launch_id` | random UUID v4, one per app launch | [L] field; the generation is [S] |
| 18 | `launch_signature` | UUID whose client-mod bits are all zero | [L] field (`extendSuperProperties({launch_signature})`); the bit layout and generator are [S] userdoccers / discord.py-self `generate_launch_signature` |
| 19 | `client_heartbeat_session_id` | random UUID v4, regenerated every 30 min | [L] field; the 30-min rotation is [S] userdoccers |
| 20 | `client_app_state` | `"focused"` or `"unfocused"` | [L] field; discord.py-self/cordapi default `"unfocused"` [S] |

Not sent by the web client: `native_build_number` (desktop only), `client_version`, `os_arch`, `app_arch` [L/S]. Gateway-only extras are covered in §2.6.

### 2.4 Other REST request headers

The web client's request hook [L, `web@3105973`–`3106600`] sets the following:

- `Authorization`.
- `X-Super-Properties`.
- `X-Fingerprint`, whenever a fingerprint is stored.
- `X-Installation-ID`, when known.
- `Accept-Language`, from `navigator.languages` with q-weights, under a condition not resolved here.
- `X-Discord-Locale`, always, from the UI locale.
- `X-Discord-Timezone`, when the timezone resolves.
- `X-Debug-Options`, when non-empty.
- `X-Routing-Key`, when set.

The browser itself adds `User-Agent`, `Sec-Fetch-*`, `Sec-CH-UA*`, `Referer` and `Accept-Encoding`.

| Header | Recommended value | Label / note |
|---|---|---|
| `User-Agent` | §2.2 | [I] browser-supplied |
| `X-Super-Properties` | base64(JSON of §2.3) | [L] |
| `X-Discord-Locale` | UI locale, e.g. `en-US` (Discord uses tags like `ja`, `en-US`) | [L] header; the value is [I] |
| `X-Discord-Timezone` | IANA zone, e.g. `Asia/Tokyo` | [L] header; djs uses `Intl…timeZone` [S]; the value is [I] |
| `X-Debug-Options` | `bugReporterEnabled` | [L] The developer-options store default is `{…, bugReporterEnabled: !0, …}` and the header is the comma-join of truthy keys (`web@12051498`, `web@12053121`). This assumes the default store state applies to normal users [I]. djs sends the same [S]. |
| `Accept` | `*/*` | [S] dpys/djs; [I] fetch default |
| `Accept-Language` | `en-US,en;q=0.9`; match the locale | [L] header logic; [S] value |
| `Referer` | `https://discord.com/channels/@me` | [S] dpys/djs; [I] the real value is the current page URL |
| `Sec-Fetch-Dest` / `-Mode` / `-Site` | `empty` / `cors` / `same-origin` | [S] dpys/djs; [I] browser-standard |
| `Sec-CH-UA` (Chrome only) | `"Google Chrome";v="159", "Not/A)Brand";v="8", "Chromium";v="159"` | **[I], derived** by running discord.py-self's port of Chromium's GREASE algorithm (`generate_chromium_brand_version_list`) for major 159. Not captured. |
| `Sec-CH-UA-Mobile` / `-Platform` | `?0` / `"Linux"` | [S] dpys; [I] |
| `Priority` | `u=1, i` | **Disagreement:** djs `u=1, i` [S], dpys `u=0, i` [S]; neither was captured. [I] |
| `Origin` | **omit on GET** | [L] The Fetch standard appends `Origin` only when response tainting is `cors` (cross-origin), the mode is `websocket`, or the method is not GET/HEAD. The web app calls `//discord.com/api` from `https://discord.com`, so its GETs are same-origin. dpys and djs send `Origin` on every request [S], which differs from a browser. |
| `Accept-Encoding` | only what the HTTP client can decode | [I] Chrome sends `gzip, deflate, br, zstd`. Advertising an encoding reqwest cannot decode breaks responses. |
| Firefox instead of Chrome | no `Sec-CH-UA*`; adds `TE: trailers`, `Alt-Used: discord.com` | [S] dpys `client_hints` |

### 2.5 Gateway URL and WebSocket handshake

| Item | Value | Label |
|---|---|---|
| Endpoint | `wss://gateway.discord.gg` (from `GLOBAL_ENV.GATEWAY_ENDPOINT`; REST `GET /gateway` also returns it) | [L] |
| Query, browser | `?encoding=json&v=9&compress=zlib-stream` (in this order) | [L] The inline fast-connect script (`login@32450`) uses `etf` and `zstd-stream` only when `DiscordNative` exists, and `zlib-stream` when `Uint8Array` exists. The main socket (`web@7648903`) appends `encoding`, `v`, then `compress`. `U()` (`web@7598333`) returns false without `DiscordNative`, so web uses `zlib-stream`. |
| Query, today's daemon | `?v=9&encoding=json` (no compression) | repo `account_observation.rs` |
| Resume URL | READY `resume_gateway_url`, used for RESUME only | [L] `web@7653345`; [S] userdoccers |
| Handshake `Origin` | `https://discord.com` | [L] Fetch standard (`websocket` mode always appends `Origin`); [S] dpys `ws_connect` |
| Handshake `User-Agent` | same as REST | [S] dpys; [I] browser |
| `Sec-WebSocket-Extensions` | Chrome offers `permessage-deflate; client_max_window_bits` | [S] dpys; [I] Offer it only if the WebSocket library really negotiates it. Otherwise omit it and accept the mismatch. |
| Other handshake headers | `Accept-Language`, `Cache-Control: no-cache`, `Pragma: no-cache`, `Accept-Encoding` | [I] Chrome behaviour; dpys sends `Accept`, `Accept-Language`, `Accept-Encoding` [S] |

### 2.6 IDENTIFY (op 2)

The live web client (build 692354, `web@7659461`; the early path is `fc@32258`) sends:

```json
{
  "op": 2,
  "d": {
    "token": "<token>",
    "capabilities": 1767421,
    "properties": { "...X-Super-Properties fields...": "",
                    "client_app_state": "focused",
                    "is_fast_connect": false,
                    "gateway_connect_reasons": "AppSkeleton",
                    "installation_id": "<only if known>" },
    "presence": { "status": "<from SelfPresenceStore>", "since": 0, "activities": [], "afk": false },
    "compress": false,
    "client_state": { "guild_versions": {} },
    "qos_token": "<client-generated protobuf, see below>"
  }
}
```

| Field | Evidence | Label |
|---|---|---|
| `capabilities` | literal `1767421` in both IDENTIFY paths. That is bits 0, 2–10, 12–15, 17, 19 and 20. Compared with 1734653 (today's daemon and the userdoccers example), only bit 15 `CHANNEL_OBFUSCATION` is added. Bits 17, 19 and 20 are **not documented** in userdoccers. | [L] |
| `properties` | `{...getSuperProperties(), client_app_state, is_fast_connect: false, gateway_connect_reasons: j.L7(), installation_id?}` (`web@7547972`); the fast-connect path sets `is_fast_connect: true` | [L] structure; the `gateway_connect_reasons` value `"AppSkeleton"` is [S] dpys/cordapi |
| `presence` | `SelfPresenceStore.getLocalPresence()` gives `{status, since, activities, afk}`. Status is the user's status setting; it falls back to `online` when the setting is unknown, and an online status with `since > 0` becomes `idle` (`web@12346830`). The first IDENTIFY value on a fresh page could not be determined statically. | [L] structure; [I] first-connect value |
| `compress` | `compressionHandler.usesLegacyCompression()`, which is `false` for the stream compressors | [L] |
| `client_state` | `{guild_versions:{}}` with no cache. With a cache: `guild_versions`, `highest_last_message_id`, `read_state_version`, `user_guild_settings_version`, `user_settings_version`, `private_channels_version`, `api_code_version`, `initial_guild_id` | [L] `web@7658300` |
| `qos_token` | a client-generated serialisation of `discord_protos.qos_token.v1.QosToken` `{client_provided:{is_active}, derived}` | [L] field present; the exact wire encoding was not resolved [I] |
| Today's daemon | `{"token", "capabilities":1734653, "properties":{"os":"linux","browser":"Discord Reader","device":"Discord Reader"}, "compress":false, "client_state":{"guild_versions":{}}}`, with no `presence` | repo |

**READY `auth_token`.** Capability bit 8 (`AUTH_TOKEN_REFRESH`) lets READY carry `auth_token`. userdoccers says: "if present, the client should discard the current auth token and use this in subsequent requests" [S]. The live web client does exactly that: `null!=e.auth_token && dispatch({type:"UPDATE_TOKEN", token:e.auth_token, …})` [L, `web@7562644`]. discord.py-self swaps its token too (`state.py` `if 'auth_token' in data: self.http._token(...)`) [S]. Its flag doc says this "is sent when Discord wants to change the client's token, and was used for the mfa. token migration" [S].

**Both** 1734653 and 1767421 set bit 8. At capture time the daemon never read READY `auth_token` (repo grep: no `auth_token` anywhere); Workstream A has since made it adopt the token in memory, generation-checked, and log its presence. Whether Discord revokes the old token after a refresh is **not documented** [I].

### 2.7 Heartbeat and resume (official web client)

| Behaviour | Evidence | Label |
|---|---|---|
| Heartbeat opcode | `_sendHeartbeat()` sends **op 40 `QOS_HEARTBEAT`** `{seq, qos}`. In the bundle, op 1 appears only as an incoming case (`_handleHeartbeatReceive`, `web@7651170`). | [L] `web@7660818` |
| Interval | from op 10 HELLO `heartbeat_interval`, with first-beat jitter | [S] userdoccers |
| Resume vs re-IDENTIFY | `_doResumeOrIdentify()`: RESUME if `sessionId` is set and the last heartbeat ACK was ≤ **3 minutes** ago (`tc=3*MINUTE`); otherwise a fresh IDENTIFY | [L] `web@7659858` |
| Op 41 Update Time Spent Session ID | defined in the opcode enum; userdoccers says to send it on connect and every 30 min (recommended, not required) | [L] enum; [S] cadence |
| Close semantics | closing with 1000/1001 invalidates the Gateway session and shows the user offline. Other closes leave the session to time out after a few minutes, so it can be resumed. | [S] userdoccers |

### 2.8 Residual mismatches a Rust client cannot close with headers

- **TLS (JA3/JA4) and HTTP/2 fingerprints.** reqwest/rustls and tungstenite present a non-Chrome ClientHello and HTTP/2 SETTINGS. discord.py-self uses `curl_cffi` browser impersonation for exactly this reason [S, `impersonate`]. The Browser profile will be header-consistent but not transport-consistent [I].
- **Header order and casing** differ from Chrome [I].
- **`qos_token`**, and installation-id and experiment state, which a fresh browser accumulates and the daemon does not [L/I].
- **Transport compression.** A browser always asks for `zlib-stream`. If the daemon does not implement it, its URL differs [L/I].

### 2.9 Where sources disagree

| Topic | Views | Resolution in this doc |
|---|---|---|
| Capabilities | live web 1767421 [L]; userdoccers example and today's daemon 1734653 [S]; discord.py-self default 22525 (bits 0, 2–10, 12, 14) [S]; djs `0` [S, stale] | Prefer the live value 1767421 for the Browser profile. |
| Firefox version | Mozilla 162.0 [L]; cordapi 159 [S] | Mozilla. |
| Initial presence | userdoccers: send `status:"unknown"`, `afk:false` [S]; dpys: `status:"unknown"` (`Status.unknown`), `afk:false` [S]; djs: `status:"online"`, `afk:true` [S]; live web: settings status, falling back to online [L] | §4 / §5 recommend `unknown` + `afk:true` for a daemon. |
| `Priority` header | `u=0, i` (dpys) vs `u=1, i` (djs) | Unresolved; either. |
| `X-Debug-Options` | web default `bugReporterEnabled` [L]; djs sends it [S]; dpys sends it only when configured [S] | Send `bugReporterEnabled`. |
| `device_model_name` | live web sends `""` [L]; cordapi/dpys omit it [S] | Include it. |
| Guild auto-subscription threshold | userdoccers `large_threshold`: for users, non-stateful events stop for guilds without a subscription (25–250, **default 250**) [S]. dpys doc: "automatically subscribed to all guilds with less than **75,000** members on connect" [S]; the dpys code comment says it does not rely on that. | Unresolved. Treat guilds above 250 members as needing an op 37 subscription (§5). |

---

## 3. Why the token died within minutes

### 3.1 Timeline facts and arithmetic

- Token #1: about one month. Token #2: about 12 days, dying 2026-12-10 02:17 UTC, so loaded about 2026-11-28. Token #3: loaded 2026-12-11 07:37. READY arrived at 07:37:49. By 07:47:54 every REST call returned `401 code 0` and the Gateway returned `session_rejected`. The first 401 is not recorded, so the lifetime is **≤ 10 min 5 s**.
- Token #2's death to token #3's load is **about 29 h 20 min**. The plan's "more than 36 hours" of 401 traffic therefore covers more than that gap. It probably includes the dead-token traffic after 07:47 on 12-11 as well. Confirm which window was meant before treating the duration as a cause.
- At about 50 REST calls per 30 min, the 29 h gap means roughly **2,900 requests that got 401**, plus rejected IDENTIFYs. That is far below the documented Cloudflare limit of **10,000 invalid (401/403/429) requests per 10 minutes**, which causes a 24 h IP ban [S, userdoccers rate-limits]. Token #3's first calls (`get_me`, `list_dms`) succeeded, which also shows the IP was not banned.
- `git log -S` shows the following:
  - Capabilities 1734653 and `"Discord Reader"` both arrived with the Gateway IDENTIFY path and the account sync (`a9d8e00`, 2026-10-10).
  - The REST UA dates from the first commit (`6abd157`, 2026-10-05).
  - A batch of account-sync scheduling, priority and discovery changes landed on **2026-11-28** (`5126035`, `59e83c6`, `14eda76` and others). That is about when token #2 started.
  - Deploy dates are not in the repo. This assumes production ran these code paths during the earlier tokens' lives.
  - Whether request volume per cycle changed with the 11-28 deploy is unknown. It may matter for the trend "token #1 lasted about a month, later tokens died faster" [I].
- `401` with Discord error `code: 0` is the generic "Authorization header missing or invalid" [S, userdoccers errors]. The Gateway close code was **not logged**; the daemon reported only `session_rejected`. A revoked token would be expected to produce close 4004, "the account token sent with your identify payload is incorrect" [S]. That is expected, not observed.

**Control already available.** The bot-like REST UA, the missing `X-Super-Properties`, the "Discord Reader" IDENTIFY and capabilities 1734653 were the same for tokens #1 and #2, which lived 30 and 12 days. These constants **cannot alone explain** a 10-minute death. Rank instead by what changed for token #3, and treat the constants as contributors.

### 3.2 Candidate causes, ranked

#### 1. Anti-abuse revocation of a high-risk session (most likely)

**The mechanism [I].** The whole mechanism is inferred, and conditional on the unknowns in §3.3. The session was born risky:

- the login hit a CAPTCHA;
- it came from a low-reputation IP (the same IP the daemon uses, §3.5);
- it was a fresh private-window profile, with no prior cookies or fingerprint, so it looked like a "new device";
- it followed about 29 h of the same daemon presenting a dead token #2. This is the only change the plan confirms.

Whether the CAPTCHA and the IP were also new for token #3 is unknown (§3.3). If they were not, the remaining delta is the dead-token traffic, and perhaps an account risk score that accumulated over the earlier tokens.

Within minutes, the session was used by a client whose fingerprint disagreed with the login browser:

- a `discord-reader/…` UA;
- no `X-Super-Properties`;
- a non-Chrome TLS fingerprint;
- IDENTIFY `browser:"Discord Reader"`;
- ~~possibly a different IP~~: ruled out, since the login and the daemon share one public IP (§3.5).

Together these could look like a stolen token. That Discord revokes such sessions silently, without an email, is **[I]**: the only direct support is a maintainer's "may occur" (below).

**The evidence:**

- discord.py-self #950 (2026-11-28). A token valid on network A got 401 from network B. The maintainer replied on 2026-12-08: "There isn't an explicit IP binding for tokens, but behavior like this may occur when Discord's anti abuse systems suspect token stealing or spam" [S].
- userdoccers: sessions "keep track of the last location they were used from. Suspicious sessions may be flagged by Discord and lead to the account being locked" [S]. The account-lock outcome usually involves a reset and an email, which did *not* happen here. A silent session revocation fits better [I].
- userdoccers on `X-Super-Properties`: "highly recommended due to its significance in anti-abuse systems" [S].
- discord.py-self `HeadersContext`: "Configuring your own header context from scratch is not recommended, as it may lead to account termination by anti-abuse systems". Its `Capabilities.default()` reads: "we match the official client's values for anti-spam purposes" [S].

**The evidence against:** the same fingerprint survived weeks for tokens #1 and #2. So the trigger is the *combination* with this login's risk, not the fingerprint alone [I].

#### 2. A READY `auth_token` refresh that the daemon ignored (plausible; unverified)

**The mechanism.** Capability bit 8 lets Discord hand a refreshed token in READY at 07:37:49. The official client switches to it [L, `web@7562644`]; the daemon keeps the old one. If Discord then revokes the superseded token, 401 follows within minutes [I].

**A variant:** the browser's own READY rotated the token right after login. The operator copied the pre-rotation token from an early request, and closing the window left only the dead copy [I].

**The evidence against:** bit 8 was constant across all tokens. Historically the refresh was used for a one-off token-format migration (dpys flag doc [S]). No source says refresh happens on fresh logins or that the old token is revoked [I].

**Why it still ranks second:** it is the only *code-level* path that can kill a valid token silently, and it costs one boolean log line to rule out.

#### 3. The login or session itself, independent of the daemon (less likely)

**The mechanism.** A session created under a CAPTCHA on a low-reputation IP is revoked on its own, or the private-window close somehow logs out.

**The evidence:**

- Closing a window does not call `POST /auth/logout`. Only an explicit logout "invalidates the token" [S, userdoccers Logout; djs #647: "when you log out of your account discord revokes that token … log in inside of an incognito tab and you should be all good"].
- The incognito-login-then-close practice is the community's *recommended* way to keep a token alive [S]. So the close itself is an unlikely cause.

#### 4. The Gateway usage pattern (not a cause for token #3)

- Token #3 made only one IDENTIFY.
- The roughly 96 connect/IDENTIFY/close-1000 cycles a day may add to the account's long-run risk for tokens #1 and #2. Each one creates and destroys a Gateway session and flips presence. That contribution is [I].
- userdoccers says users are **not** subject to the bot limit of 1000 IDENTIFYs per 24 h [S].

#### The three named causes, one row each

The ranking above merges the named causes into mechanisms. This table separates them. All ranks are [I].

| Rank | Named cause | Evidence | Against | Test that isolates it |
|---|---|---|---|---|
| 1 | **Risky login**: private window, CAPTCHA, low-reputation IP | userdoccers: suspicious sessions may be flagged [S]; dpys #950's maintainer statement that anti-abuse may invalidate when it suspects stealing or spam [S] (its IP-change scenario does not apply, §3.5); the CAPTCHA itself shows Discord rated the login risky [I] | The private-window-and-close practice is what the community recommends [S]; CAPTCHA-only, with no lock or verification (§3.5); whether the CAPTCHA was new for token #3 is unknown | **Login-only control** (§3.4 test 1): log in, leave the daemon off. If the session dies, this cause is sufficient on its own. |
| 2 | **Bot-like REST client**: `discord-reader/…` UA, no `X-Super-Properties`, non-browser TLS | userdoccers and dpys: super-properties and client values matter to anti-abuse [S] | Constant for tokens #1 and #2, which lived 30 and 12 days | **Profile A/B** (§3.4 test 5): the Browser profile on the same IP. This is weak evidence (small n), and it does not change TLS. |
| 3 | **IDENTIFY declaring `browser:"Discord Reader"`** | Same anti-abuse statements [S]; the IDENTIFY also sets bit 8, so cause 2 of the ranking (`auth_token`) rides on the same request [L] | Constant for tokens #1 and #2; token #3 sent only one | **REST-only run** (§3.4 test 3) separates the Gateway path from REST. Then **log READY `auth_token` presence** (test 2) to separate a refresh from the "Discord Reader" string. |

The named causes are not exclusive. The likeliest reading is the risky login (1) plus the non-browser fingerprint (2 and 3) together, with the dead-token traffic as the trigger [I].

**Not informative: "Discord Reader" was missing from the Devices list.** The Devices list shows **auth sessions** (`GET /auth/sessions`: `client_info.os/platform/location` of the client last associated with the session) [S]. Gateway sessions are a separate thing; a close with code 1000 ends the Gateway session, not the auth session. Its absence does not show whether the IDENTIFY was seen. It also does not show whether the auth session still existed when checked.

### 3.3 Operator facts that would change the ranking

1. **Answered (2026-12-11):** the browser login was on the **same public IP** as the daemon. An IP change (dpys #950) is ruled out. See §3.5.
2. **Answered:** the operator logs in with **Microsoft Edge on Linux**. See §4.4.
3. **Still unknown:** was the CAPTCHA **new** for token #3? That is, did tokens #1 and #2 log in without one?
4. **Partly answered:** the only challenge was a CAPTCHA. There was no password reset and no phone or email verification. Still unknown: whether the old session vanished from Devices, and whether any "unusual activity" notice appeared.
5. **Still unknown:** when was the Devices list checked, before or after 07:47?
6. **Still unknown:** which window does "more than 36 hours" refer to (§3.1)?
7. **New, unknown:** was DevTools already open before the login, or opened afterwards? Did tokens #1 and #2 also come from Edge on the same IP?

### 3.4 Discriminating tests, cheapest first

1. **Login-only control.** Log in (private window or not), keep the window open, and leave the daemon off for 1–2 h. If the browser session is logged out, the login alone is the cause (cause 3).
2. **Log READY keys, not values.** On every READY, log whether `auth_token` is present (boolean, never the value). Also log whether `required_action` is present, and the READY timestamp. A `true` confirms cause 2. Workstream A's logging is the natural place for this.
3. **REST-only run.** Start the daemon with the Gateway observation disabled. If the token survives where an IDENTIFY-ing run dies, the Gateway path (cause 2, or "Discord Reader") is implicated.
4. **Copy the token late.** Copy the token from a request issued *after* the app has fully loaded (after READY), or from a reload. Then compare it with the first copy without printing it, for example by comparing SHA-256 hashes. A difference shows a browser-side rotation (the variant of cause 2).
5. **Profile A/B.** Run with the Browser profile (§4) on the same IP. Survival over days is weak evidence for cause 1, because n is small and the result depends on timing.
6. **Stop the 401 storm.** Workstream A's fail-closed handling removes the dead-token traffic that may raise the IP's or account's risk score.

### 3.5 Update after the operator facts (2026-12-11)

The facts:

- The operator logs in with **Microsoft Edge on Linux**, from the **same public IP** as the server.
- The only challenge was a **CAPTCHA**. There was no password reset and no phone or email verification.
- Whether token #3 was the first login with a CAPTCHA is unknown.
- The token was copied from the `Authorization` header of a request in the DevTools Network tab. When in the page's life that request ran is unknown.

**What the facts remove.** They remove explanations; they add no new change for token #3.

| Fact | Effect on the ranking | Label |
|---|---|---|
| Same public IP for the login and the daemon | **Rules out** the IP-change mechanism (dpys #950's scenario). #950 now supports only its maintainer's general statement about anti-abuse. The low-reputation IP is shared, so it is risk context for the login and the daemon alike, not a mismatch between them. | [I] |
| Edge on Linux, same IP | If this was also the operator's habit for tokens #1 and #2 (an **assumption**, §3.3 item 7), both facts join the constants that cannot alone explain the 10-minute death. | [I] |
| CAPTCHA only; no lock, reset or verification | **Rules out** an account-level lock. That outcome usually forces a reset and sends an email [S, userdoccers "Sessions"]. This fits a session-level revocation (cause 1) **or** a superseded token (cause 2) equally. It does not separate them. | [I] |
| Copied from an arbitrary Network-tab request | Bears only on the pre-rotation variant of cause 2 (below). | [I] |

**Updated ranking [I].** The order is unchanged, but the margin has narrowed.

1. **Anti-abuse revocation of a high-risk session** stays first.
   - The remaining mismatch signal is purely the *client* fingerprint inside one session: Edge in the browser, then `discord-reader/…` plus "Discord Reader" at the same IP.
   - The only confirmed change for token #3 is still the about 29 h of dead-token traffic. Nothing new strengthens this cause; it has only lost the IP-change sub-mechanism.
2. **The daemon ignored a READY `auth_token` in its own IDENTIFY at 07:37:49.** This stays second. Its gap to cause 1 is smaller, because the facts that removed alternatives (no lock, same IP) are fully compatible with it.
3. **The login alone** stays third. A CAPTCHA that was passed and followed by no further challenge suggests Discord accepted the login [I].

**The pre-rotation copy variant ranks at or below cause 2's main form.** No number is given; the argument is structural:

- **It needs everything cause 2 needs.** That is two undocumented behaviours: Discord issuing `auth_token` on a *fresh* login, and revoking the superseded token after a delay. Historically the refresh served a one-off migration [S, dpys flag doc].
- **It needs more on top.** The copied request must have run **before the browser's own READY**. The web client reads the token from its auth store when it builds each request (`Authorization` = `getToken()`, [L] `web@3105973`). After READY, `UPDATE_TOKEN` replaces the stored token ([L] `web@7562644`, `web@11994004`). So any request issued after READY carries the new token.
- **The timing argues against it [I].** Gateway IDENTIFY starts early: the web app opens the socket and identifies as soon as it has a token. Most REST traffic, including the requests a user typically picks from the Network tab, comes after READY. If DevTools was opened after the page loaded, the Network tab holds only post-READY requests.
- **It needs a longer grace period.** If the browser had rotated the token at login, before 07:37, the old token would have had to keep working through `get_me`, `list_dms` and the IDENTIFY at 07:37:49, and then fail by 07:47. That is a longer grace period than the main form needs. These observations fit *a* grace period, but they say nothing about whether any rotation happened.
- **The same test covers both forms.** Logging whether READY carries `auth_token` (presence only, §3.4 test 2) tests the precondition both forms share. Copying the token from a request made after a page reload (§3.4 test 4) removes the variant.

---

## 4. Recommended defaults for the `Browser` client profile (Workstream B)

The generic defaults target **Chrome 159 stable on Linux, web build 692354, captured 2026-12-11**. If the operator logs in with Firefox, use the Firefox column.

**This operator logs in with Microsoft Edge on Linux.** For this deployment, use the Edge values in §4.4.

One profile must drive REST, the WebSocket handshake and IDENTIFY consistently.

### 4.1 Values

| Surface | Default (Chrome) | Firefox alternative | Label |
|---|---|---|---|
| `User-Agent` (REST + WS) | `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36` | `Mozilla/5.0 (X11; Linux x86_64; rv:162.0) Gecko/20100101 Firefox/162.0` | [L] version; [S] format |
| `os` / `browser` / `device` / `device_model_name` | `Linux` / `Chrome` / `""` / `""` | `Linux` / `Firefox` / `""` / `""` | [L]/[S] |
| `browser_version` | `159.0.0.0` | `162.0` | [L]/[S] |
| `os_version` | `""` | `""` | [S] cordapi; [L] code path |
| `system_locale` | `en-US` (override) | same | [I] |
| `referrer` … `referring_domain_current` | `""` ×4 | same | [L] (direct navigation) |
| `release_channel` | `stable` | same | [L] |
| `client_build_number` | `692354` (integer) | same | [L] |
| `client_event_source` | `null` | same | [L] |
| `has_client_mods` | `false` | same | [L] |
| `client_launch_id` | UUID v4 per process start | same | [L] field; [I] per-process |
| `launch_signature` | per process: UUID v4 with the client-mod bit mask cleared (dpys/userdoccers generator) | same | [S] |
| `client_heartbeat_session_id` | UUID v4, rotated every 30 min (constant per process is acceptable) | same | [L] field; [S] rotation |
| `client_app_state` | `unfocused` | same | [S] dpys/cordapi default |
| IDENTIFY-only properties | `is_fast_connect:false`, `gateway_connect_reasons:"AppSkeleton"`; omit `installation_id` | same | [L] keys; [S] value |
| `capabilities` | `1767421` | same | [L] |
| `presence` | `{"status":"unknown","since":0,"activities":[],"afk":true}` | same | [S] for `unknown`; [I] for `afk:true` (§5.2) |
| `compress` / `client_state` | `false` / `{"guild_versions":{}}` | same | [L] |
| `qos_token` | omit (encoding unresolved) | same | [I] known mismatch |
| Gateway URL | `wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream` if zlib-stream is implemented; otherwise `?encoding=json&v=9` (known mismatch) | same | [L] |
| WS handshake | `Origin: https://discord.com`, same `User-Agent`; offer `permessage-deflate` only if the library negotiates it | same | [L] Origin; [I] rest |
| REST headers | `X-Super-Properties`, `X-Discord-Locale: en-US`, `X-Discord-Timezone: <tz>`, `X-Debug-Options: bugReporterEnabled`, `Accept: */*`, `Accept-Language: en-US,en;q=0.9`, `Referer: https://discord.com/channels/@me`, `Sec-Fetch-Dest: empty`, `Sec-Fetch-Mode: cors`, `Sec-Fetch-Site: same-origin`, `Sec-CH-UA: "Google Chrome";v="159", "Not/A)Brand";v="8", "Chromium";v="159"`, `Sec-CH-UA-Mobile: ?0`, `Sec-CH-UA-Platform: "Linux"`. **No `Origin` on GET.** `Priority` is unresolved (`u=0, i` vs `u=1, i`, §2.9): omit it unless the operator capture (§6) confirms a value. `Accept-Encoding` lists only the codings reqwest decodes. | Firefox: drop the `Sec-CH-UA*` headers, add `TE: trailers`, `Alt-Used: discord.com`, `Accept-Language` per Firefox | mixed: see §2.4 |

Two values are **derived, not captured** [I]:

- The `Sec-CH-UA` string: recompute it whenever the major version changes, or drop the header if the derivation is not implemented.
- `Priority`: omitted by default (see the table).

### 4.2 Values that must be overridable

**Stale-prone.** These change every few weeks or every day.

| Value | Proposed env | Why |
|---|---|---|
| Build number | `DISCORD_CLIENT_BUILD_NUMBER` | It moves by about 555 builds a day [I]. A first-party scrape is available (`GET https://discord.com/login`, regex `"BUILD_NUMBER":\s*"(\d+)"`). An optional `auto` value could scrape it once at startup. A browser fetches that page anyway; do not depend on the third-party cordapi at runtime. |
| Browser UA | `DISCORD_BROWSER_USER_AGENT` | Chrome ships a new major about every 4 weeks. Derive `browser`, `browser_version` and `Sec-CH-UA` from the UA. Test `Edg/<major>` before `Chrome/<major>` (§4.4); the third case is `Firefox/<major>`. An unparseable UA should fail startup. |

**Deployment-specific.** These should match the browser used to log in.

| Value | Proposed env | Default |
|---|---|---|
| Locale | `DISCORD_CLIENT_LOCALE` | `en-US`. It drives `system_locale`, `X-Discord-Locale` and `Accept-Language`. |
| Timezone | `DISCORD_CLIENT_TIMEZONE` | `UTC` as the fallback. Recommend that the operator set the login browser's zone. A browser always sends this header, so prefer setting a zone over omitting it. |

An optional escape hatch: `DISCORD_GATEWAY_CAPABILITIES` (see §4.3).

### 4.3 Implications for Workstream B (and A)

- **Handle READY `auth_token` in both profiles.** It is receive-side, so the Reader profile's sent bytes stay unchanged. Reader's 1734653 also sets bit 8.
  - Minimum: log its *presence* (warn, never the value).
  - Better: adopt it in memory for the rest of the process, as the official client does. Tell the operator that a restart will reuse the old env token.
  - Alternative: clear bit 8 (`1767421 & ~256 = 1767165`). Discord then cannot rotate via READY, at the cost of a non-browser capabilities value.
- **The Browser profile's capabilities add bit 15 (`CHANNEL_OBFUSCATION`).** It obfuscates channels the user cannot view. Check that the READY parsing in `account_observation.rs` tolerates obfuscated channel entries before switching.
- **The B test "X-Super-Properties decodes to the same properties as IDENTIFY" needs a caveat.** IDENTIFY `properties` is a **superset**: it adds `is_fast_connect`, `gateway_connect_reasons` and possibly `installation_id`, and `client_app_state` may differ. Assert "every super-property key is present in IDENTIFY with the same value, except the per-request `client_app_state`/`client_heartbeat_session_id`".
- **`Origin` belongs on the WebSocket handshake, not on REST GETs** (§2.4).
- **`Accept-Encoding` must list only decodable codings.** The same applies to `permessage-deflate`.
- **The security invariants hold.** All added headers are static or derived. None contains the token. `X-Super-Properties` contains identifiers (launch/heartbeat UUIDs) but no secrets. Do not log the encoded header.
- **ToS note for the docs entry.** Automating a user account is against Discord's Terms of Service whatever the fingerprint. The Browser profile lowers the chance that the account's own session looks stolen. It does not make automation permitted, and the account can still be actioned.

### 4.4 Microsoft Edge on Linux (this operator's browser)

The operator logs in with Edge on Linux. The profile should match that browser, not Chrome. Everything not listed here is the same as §4.1: build number, capabilities, presence, Gateway URL, and the other REST headers. The IDENTIFY `properties` are again the super-properties plus the Gateway-only keys (§2.6).

#### Version and UA

| Item | Value | Label |
|---|---|---|
| Edge stable, Linux x64 | **159.0.4402.55**, published 2026-12-10T22:04 | [L] Microsoft Edge update feed, fetched 2026-12-11T13:14:49Z |
| Chromium base | 159. Edge's UA is "the same as the Chromium user agent with the addition of a new Edg token at the end" | [L] Microsoft Learn; [I] that Edge's major equals its Chromium major |
| UA reduction | The minor version is reported as `0.0.0` in both `Chrome/` and `Edg/`. The reduced UA has been the default since Edge 119, and the opt-out policy is obsolete after Edge 144. | [L] Microsoft Learn (guidance page dated 2024-01-04, Windows example `… Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0`; policy page dated 2026-05-20) |
| **User-Agent** | `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0` | **Composed, not captured.** The version is [L] (feed), the token format and reduction are [L] (Microsoft docs, Windows example), and the Linux platform segment `X11; Linux x86_64` is [S] (dpys, MDN). |
| Installed-version caveat | Edge 159 for Linux was published about 9.5 h before the 07:37 login. The operator's installed build may still be 158. | [I] Confirm with the §6 capture. |

#### What Discord's web client puts in X-Super-Properties / IDENTIFY for Edge

| Field | Value for Edge on Linux | Label / evidence |
|---|---|---|
| `os` | `"Linux"` | [L] `eA()` (`web@327950`). It tests Windows, iOS, Android, BlackBerry and `/Mac/i` before `/Linux/i`. The Edge Linux UA contains none of the earlier tokens. |
| `browser` | **`"Edge"`** | [L] `eh()` (`web@328605`). It first scans `navigator.userAgentData.brands`; a brand of exactly `"Microsoft Edge"` returns `"Edge"`. Edge sends that brand ([L] Microsoft: Edge's `Sec-CH-UA` lists `"Microsoft Edge"`; [I] `userAgentData.brands` mirrors that header). Without `userAgentData`, the UA fallback `/Edge/` does **not** match `Edg/`, so the result would be `"Chrome"` [L]. Discord is HTTPS, a secure context, so Chromium exposes `userAgentData` there [I]. |
| `browser_version` | `"159.0.0.0"` | [L] `en().version` is the bundled platform.js (`c40715@25687`, webpack module 214958). Its version patterns try `(?:…\|Edge\|Edg\|…)` first (`c40715@33274`). The value is **robust** either way: under UA reduction, the `Chrome/` and `Edg/` tokens are both `159.0.0.0`. |
| `os_version` | `""` | [I] The web code is `en()?.os?.version ?? ""`. For Linux, platform.js reports no OS version, and cordapi gives `""` for Chrome on Linux [S]. |
| `device` | `""` | [L] `eI()` (`web@329759`) returns `""` unless the UA names BlackBerry, Windows Phone, Android, iPhone or iPad. |
| `device_model_name` | `""` | [L] (§2.3) |
| `browser_user_agent` | the UA above | [L] |
| `system_locale` and all other keys | as §2.3 / §4.1 | [L]/[S]/[I] as there |

**Disagreements:**

- userdoccers' browser table lists `Edge` struck through, as "Legacy Microsoft Edge desktop" [S]. The live `eh()` code returns `"Edge"` for Chromium Edge through the brand check [L]. The live code wins.
- cordapi returned no Edge data (HTTP 202, twice). There is **no third-party cross-check** for `"Edge"`.
- platform.js's own name for this browser is `"Microsoft Edge"`. It is used only in feature checks (`web@2311738`), not in the super-properties [L].

#### Client hints: should the profile send them?

Edge, like Chrome, sends `Sec-CH-UA`, `Sec-CH-UA-Mobile` and `Sec-CH-UA-Platform` by default on HTTPS [L, Microsoft Learn]. Omitting them is a mismatch. A wrong brand order is also a mismatch.

| Header | Value | Label |
|---|---|---|
| `Sec-CH-UA` | `"Microsoft Edge";v="159", "Not/A)Brand";v="8", "Chromium";v="159"` | **Derived, not captured [I].** Computed with discord.py-self's port of Chromium's GREASE/permutation algorithm (`generate_chromium_brand_version_list(brand="Microsoft Edge")`). For v120 the same algorithm gives `"Not_A Brand";v="8", "Chromium";v="120", "Microsoft Edge";v="120"`, which matches Microsoft's published v120 example exactly. That is **one** validation point, not proof for 159. |
| `Sec-CH-UA-Mobile` | `?0` | [L] Microsoft example |
| `Sec-CH-UA-Platform` | `"Linux"` | [I] (the Microsoft example shows `"Windows"`) |
| Other headers | same as Chrome in §4.1, including no `Origin` on GET and `Priority` omitted unless captured | [I] |

**Recommendation:** send the three client hints with the derived `Sec-CH-UA`, and replace it with the captured value from §6 when available. If B does not implement the derivation, omit all three rather than send a Chrome brand list with an Edge UA.

#### Name trap for Workstream B

Edge has three different names on the wire:

- the super-properties `browser` is `"Edge"`;
- the client-hint brand is `"Microsoft Edge"`;
- the UA token is `Edg/`.

When parsing `DISCORD_BROWSER_USER_AGENT`, test for `Edg/<major>` **before** `Chrome/<major>`, because an Edge UA contains both. Derive `browser`, `browser_version` and the brand list from the UA, so that one override drives every surface:

- `Edg/` gives `Edge` and `Microsoft Edge`;
- `Chrome/` gives `Chrome` and `Google Chrome`;
- `Firefox/` gives `Firefox`, with no client hints.

Otherwise an Edge UA override yields a profile that says Edge in one place and Chrome in another.

#### Edge defaults for this deployment (captured 2026-12-11)

```text
User-Agent:          Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0
os / browser:        "Linux" / "Edge"
browser_version:     "159.0.0.0"
os_version / device: "" / ""
client_build_number: 692354
capabilities:        1767421
Sec-CH-UA:           "Microsoft Edge";v="159", "Not/A)Brand";v="8", "Chromium";v="159"   (derived)
Sec-CH-UA-Mobile:    ?0
Sec-CH-UA-Platform:  "Linux"
```

Edge ships a new major about every 4 weeks, in step with Chromium [I]. The UA, and the version and brand list derived from it, go stale on that schedule (§4.2).

---

## 5. Persistent Gateway session (added scope)

The question: replace roughly 96 connect/IDENTIFY/READY/close cycles a day with one long-lived session per process (IDENTIFY once, heartbeat, RESUME on reconnect).

### 5.1 How the official web client keeps its session

| Topic | Finding | Label |
|---|---|---|
| Heartbeat | op 40 QoS Heartbeat `{seq, qos}` every `heartbeat_interval` from HELLO; an incoming op 1 is handled by `_handleHeartbeatReceive` (userdoccers: answer immediately) | [L] op 40 and the op 1 handler; [S] cadence |
| RESUME vs IDENTIFY | RESUME (op 6 `{token, session_id, seq}`) on the READY `resume_gateway_url` if the last ACK was ≤ 3 min ago; otherwise a new IDENTIFY | [L] `web@7657904`, `web@7659858` |
| How often it re-IDENTIFYs | **No evidence found** beyond the rule above. The client does not re-identify on a timer. Reconnects come from server op 7 Reconnect, op 9, network changes (`networkStateChange`) and power resume (`expeditedHeartbeat`). | [L] triggers in `web@7547972`; [I] "no timer" from absence |
| Compression | browser: `zlib-stream` (one inflate context per connection; the buffer ends with `00 00 ff ff`); desktop app: `zstd-stream` | [L]; [S] framing |
| Op 41 | Update Time Spent Session ID on connect and every 30 min (optional) | [S] |
| Close behaviour | closing with 1000/1001 ends the session and shows offline; other codes keep it resumable for a few minutes | [S] |
| Session cap | close 4015 "more than the allowed amount of user account Gateway sessions open" | [S] |

### 5.2 Presence side effects of an always-connected session

| Question | Finding | Label |
|---|---|---|
| Does an online session suppress mobile push? | userdoccers: presence `afk` is "used to determine whether to dispatch mobile push notifications". The web client sets AFK when the user has been idle longer than the "push notification inactive timeout" setting (capped at 10 min) (`web@12133967`). Many user reports say mobile pushes stop while a desktop client is open and not AFK. | [S] the `afk` semantics; [L] client AFK logic; [S] forum reports; [I] that a daemon session with `afk:false` would suppress pushes the same way |
| `status:"invisible"` | Appears offline to others; the client sends empty activities when invisible (`web@12346830`) | [L] |
| `status:"idle"` with `since` | Shows idle; `since` is the idle start in ms | [S] |
| `afk:true` | Tells Discord the client is away, so mobile pushes are dispatched. A real browser reports this after the AFK timeout, so it is a legitimate browser state. | [S]/[L]; [I] for the daemon |
| Library defaults | dpys: `status` unknown, `afk=False`; its `change_presence` doc says `afk` "allows the Discord client to know how to handle push notifications better". djs: `status:'online'`, `afk:true`. | [S] |
| Recommendation | IDENTIFY `presence {"status":"unknown","since":0,"activities":[],"afk":true}`, and never send op 3 afterwards. `unknown` lets Discord use the user's saved status. `afk:true` keeps mobile pushes flowing. Use `invisible` only if the user wants the daemon never to show them online. | [I] |

The per-call pattern also has a presence cost. Each cycle creates a Gateway session and closes it with 1000. So the account appears online and then offline up to 96 times a day unless the saved status is invisible, and the user's other clients receive `SESSIONS_REPLACE` updates [S for the close semantics and the event; I for the visible effect].

### 5.3 Events a user session receives without extra subscriptions

| Event | Received? | Label |
|---|---|---|
| `MESSAGE_ACK` (own read-state changes from any client: `channel_id`, `message_id`, `mention_count`, `flags`, `last_viewed`, `version`) | Yes | [S] userdoccers; [L] consumed by the web client (see `docs/browser-api-evidence.md`) |
| `CHANNEL_PINS_ACK`, `USER_GUILD_SETTINGS_UPDATE`, `USER_SETTINGS_PROTO_UPDATE` | Probably yes (the user's own state) | [I] The events are documented [S], but whether they arrive without a subscription was not read |
| `MESSAGE_CREATE`/`UPDATE`/`DELETE` in DMs and group DMs | Yes | [I] (private channels are always stateful for the user) |
| Same in guilds below the threshold | Yes | [S] `large_threshold` default 250 for users. dpys claims auto-subscription below 75,000 members; the sources disagree (§2.9). |
| Same in larger guilds without op 37 | **No**: "stop sending non-stateful events for guilds without a subscription" | [S] |
| Unread state for unsubscribed guilds | `PASSIVE_UPDATE_V2` periodically sends `updated_channels[{id, last_message_id, last_pin_timestamp}]` (capability bit 14; it replaces `CHANNEL_UNREAD_UPDATE`) | [S] |
| Guild subscriptions | op 37 `GUILD_SUBSCRIPTIONS_BULK` `{subscriptions:{<guild_id>:{typing, threads, activities, member_updates, members, channels, thread_member_lists}}}`; op 14 is deprecated | [L] op enum (`web@7637798`); [S] payload fields (dpys `BaseGuildSubscribePayload`) |
| What the official client subscribes to at startup | **Not verified.** | — |

**Conclusion [I].** One persistent session can keep `read_state` fresh through `MESSAGE_ACK`, which carries a version. It can keep the message cache fresh for DMs and small guilds through MESSAGE_* events. For large guilds it can detect *which* channels moved through `PASSIVE_UPDATE_V2.last_message_id`. REST polling could then shrink to fetching message bodies only for channels whose `last_message_id` advanced. Sending op 37 for large guilds is what a client that views them does. It adds traffic and is optional.

**Two caveats [I]:**

- Events are lost while the daemon is disconnected beyond the resume window. A REST reconciliation after every fresh IDENTIFY is still needed.
- Under `PRIORITIZED_READY_PAYLOAD` (bit 5), READY is split into READY and READY_SUPPLEMENTAL. That is already the case today.

### 5.4 Long-lived sessions vs frequent IDENTIFYs and detection

- **No direct evidence found**, in any source consulted, that IDENTIFY frequency or session lifetime affects automation detection or token invalidation.
- Users are exempt from the documented bot limit of 1000 IDENTIFYs a day [S].
- Inference [I]:
  - One long session that RESUMEs looks like the official client (§5.1).
  - 96 full IDENTIFYs a day, each followed by close 1000, look like nothing a browser does. Each one is also a full READY, which is expensive for Discord.
  - A 24/7 session from one IP is itself unusual for a browser, but it resembles a desktop client left running.
- On balance, the persistent session is closer to normal client behaviour. It also removes about 95 READY payloads a day.

---

## 6. Operator capture step (turns key [I]/[S] values into facts)

When copying the token from the browser's Network tab, also copy the following from the same request:

- `User-Agent`;
- `X-Super-Properties` (decode the base64 locally);
- `X-Discord-Locale`;
- `X-Discord-Timezone`;
- `X-Debug-Options`;
- `Sec-CH-UA`;
- `Priority`.

Use them for the overrides in §4.2, so the daemon matches the login browser exactly. Then record the capture date in the docs entry.

Paste the `Authorization` value only into the env file. Copy the token from a request made *after* the app has fully loaded (see §3.4 test 4).

---

## 7. Source links

- Discord web client (first-party, 2026-12-11): https://discord.com/login, https://discord.com/assets/web.1ce45d3f9a21eb47.js, https://discord.com/assets/fast-connect.4d386a18d9d1e0f3.js
- Chrome versions: https://versionhistory.googleapis.com/v1/chrome/platforms/linux/channels/stable/versions
- Firefox versions: https://product-details.mozilla.org/1.0/firefox_versions.json
- Edge versions: https://edgeupdates.microsoft.com/api/products
- Microsoft Edge UA and client hints: https://learn.microsoft.com/en-us/microsoft-edge/web-platform/user-agent-guidance , https://learn.microsoft.com/en-us/deployedge/microsoft-edge-browser-policies/useragentreduction
- Discord platform.js chunk: https://discord.com/assets/40715.b38a501065648eae.js
- discord.py-self: https://github.com/dolfies/discord.py-self (`discord/tracking.py`, `discord/http.py`, `discord/gateway.py`, `discord/flags.py`, `discord/state.py`, `docs/guild_subscriptions.rst`)
- discord.py-self info API: https://cordapi.dolfi.es/api/v2/properties/web
- discord.js-selfbot-v13: https://github.com/aiko-chan-ai/discord.js-selfbot-v13 (`src/util/Options.js`, `src/util/Constants.js`, `src/rest/APIRequest.js`)
- userdoccers: https://github.com/discord-userdoccers/discord-userdoccers (`pages/reference.mdx`, `pages/gateway/*.mdx`, `pages/authentication.mdx`, `pages/topics/rate-limits.mdx`, `pages/topics/errors.mdx`, `pages/topics/push-notifications.mdx`)
- Issues: https://github.com/dolfies/discord.py-self/issues/950, https://github.com/aiko-chan-ai/discord.js-selfbot-v13/issues/647
- Fetch standard: https://fetch.spec.whatwg.org/#append-a-request-origin-header
- Mobile push vs desktop activity (user reports): https://support.discord.com/hc/en-us/community/posts/360052612473 , https://github.com/xaviergmail/DiscordNotificationDebug
- Addendum §8 (fetched 2026-12-12): https://discord.com/assets/web.7313b47fcaa51471.js , https://discord.com/assets/fast-connect.f8c8d09df0319f09.js ; userdoccers at https://github.com/discord-userdoccers/discord-userdoccers/tree/bbd05352523ca466e8a1b36cea7897aa5e6c941e ; https://github.com/discord-userdoccers/discord-userdoccers/issues/406 , https://github.com/discord-userdoccers/discord-userdoccers/issues/627 ; discord.py-self https://github.com/dolfies/discord.py-self/commit/4c260b9cc4 , https://github.com/dolfies/discord.py-self/commit/d0de36789f ; https://github.com/diamondburned/arikawa/issues/242

---

## 8. Addendum 2026-12-12: op 40, `qos_token` and close 4003

Why: the `browser` profile's first persistent session was closed with 4003
162 ms after READY ([persistent-gateway.md](persistent-gateway.md) §15). The
question was whether op 40 needs something this client does not send. Public
sources only: no login, no token, no Gateway contact.

**Web client, build 693686** (version hash
`95e50e247a472e46ab00882c5f432dd75e665302`), fetched 2026-12-12 17:43 UTC
and read statically. Byte offsets into each file are given as `web@…`.

| Asset | SHA-256 |
|---|---|
| `web.7313b47fcaa51471.js` | `738c2dd294de17724f70c0757060abd49d6d1954cdfd2fa508f61af848b69198` |
| `fast-connect.f8c8d09df0319f09.js` | `d4c4719b47b2415fa09a6573876c343985d2463266fbe983f38443dbe7e49b2f` |

| Finding | Where | Label |
|---|---|---|
| Every heartbeat is op 40 `{seq, qos}`, also the answer to an op 1 from Discord (`_handleHeartbeatReceive` calls `_sendHeartbeat`). op 1 is never sent | `web@7685424`, `web@7678718` | [L] |
| QoS payload `{active: reasons.length > 0, ver: 32, reasons}`. `reasons` holds only `foregrounded` (window focused) and `rtc_connected`, so an unfocused tab without a call sends `active:false, reasons:[]` | `web@4737503` | [L] |
| First beat after `Math.floor(Math.random() * interval)`, then every interval | `web@7681330` | [L] |
| `seq` starts at 0, and IDENTIFY resets it to 0 | `web@7671305`, `web@7682852` | [L] |
| IDENTIFY carries `capabilities` 1767421 and `qos_token`. The token is a protobuf `discord_protos.qos_token.v1.QosToken` with `client_provided {is_active}` and `derived {claims, signature, key_id}`. The derived part is kept from READY's `qos_token` (`DerivedQosDataStore`) | `web@7684113`, `web@7684230`, `web@7665513`, `web@7587206`, `web@7691052` | [L] |
| op 41 (`handleUpdateTimeSpentSessionId`) is sent only while the session is established, and an op 40 follows it at once. When it is triggered was not traced | `web@7672470` | [L]; trigger [S] (userdoccers: on connect and every 30 min) |
| `_handleClose`: only 4004 is terminal. Every other close, 4003 included, reconnects with backoff and then resumes or identifies. op 9 `d:false` identifies; `d:true` resumes or identifies | `web@7679457`, `web@7677551` | [L] |

**Third-party sources.**

| Finding | Source | Label |
|---|---|---|
| op 1 and op 40 "are functionally the same in regards to the Gateway lifecycle"; op 40 "is recommended for all clients, but is not required". QoS `ver` "currently 31". op 41 "recommended, but not required". 4003: "You sent us a payload prior to identifying, or this session has been invalidated". No prerequisite of op 40 is named | userdoccers `bbd05352` (2026-11-01), `pages/gateway/using-gateway.mdx`, `gateway-events.mdx`, `opcodes-and-close-codes.mdx` | [S] |
| A Python client heartbeating with op 40 only gets op 11. Discord also sends op 1 from time to time, which must be answered | userdoccers#406 (2025-07-22, the discord.py-self maintainer confirms) | [S] |
| A fresh web client sends `qos_token:"CgA="`, which is an empty `client_provided` | userdoccers#627 (2026-09-10) | [S] |
| discord.py-self sends op 40 (`ver` 27, `active:true`, `foregrounded`) from HELLO on, and op 41 with op 40 at READY. It sends no `qos_token`. Its tracker has no 4003 report about op 40 | commits `4c260b9cc4` (2026-03-20), `d0de36789f` (2026-03-23); master `f3301d9a` | [S] |
| 4003 from a frame sent before IDENTIFY (a data race) | arikawa#242 (2021) | [S] |

**Reading [I].** No source makes op 40 depend on `qos_token`, op 41 or a
capability bit. No public client is shown keeping a session alive with our
combination either (`ver` 32, `active:false`, no `qos_token`, no op 41). The
4003 text also covers a session that Discord invalidated, which fits the
RESUME being answered op 9 `d:false`. The evidence cannot tell the two
apart. The daemon's persistent session now heartbeats with op 1, the
documented baseline, and the cause remains unproven.
