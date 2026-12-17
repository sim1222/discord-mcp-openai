# Client profile

The client profile decides how the daemon presents itself to Discord. One
profile drives four surfaces together, so they cannot disagree:

- the REST `User-Agent` and extra headers;
- the Gateway URL;
- the WebSocket handshake headers;
- the Gateway IDENTIFY payload.

The evidence behind the browser values is in
[client-profile-evidence.md](client-profile-evidence.md). Labels such as
[L], [S] and [I] below refer to that document: live first-party, third-party,
and inferred.

## Choosing a profile

| Variable | Profile | Meaning | Default |
|---|---|---|---|
| `DISCORD_CLIENT_PROFILE` | both | `reader` or `browser`, case-insensitive. An empty value counts as unset. Any other value stops startup. | `reader` |
| `DISCORD_CLIENT_BUILD_NUMBER` | browser | The web client's build number. It must be a positive integer. | `692354` |
| `DISCORD_BROWSER_USER_AGENT` | browser | The browser User-Agent: the reduced Edge or Chrome on Linux form (see below). Other browsers and platforms are refused. | Edge 159 on Linux |
| `DISCORD_CLIENT_LOCALE` | browser | A Discord UI locale code such as `ja`, `en-US` or `zh-TW`. It is sent unchanged as `X-Discord-Locale` and `system_locale`, and it drives `Accept-Language`. Only the language-tag shape is checked, not whether Discord offers that locale. | `en-US` |
| `DISCORD_CLIENT_TIMEZONE` | browser | An IANA time zone name such as `Asia/Tokyo`. | `UTC` |
| `DISCORD_HTTP_TRANSPORT` | both | REST HTTP/TLS stack: `rustls` (default) or `chromium` (opt-in BoringSSL + HTTP/2 emulation; requires `--features chromium-transport`, `DISCORD_CLIENT_PROFILE=browser`, and `DISCORD_GATEWAY_OBSERVATION=disabled`; see [chromium-transport.md](chromium-transport.md)). | `rustls` |
| `DISCORD_ACCEPT_LANGUAGE` | browser (`chromium`) | Optional explicit `Accept-Language` header override (for example `ja,en;q=0.9,en-GB;q=0.8,en-US;q=0.7`). Requires `DISCORD_HTTP_TRANSPORT=chromium` and `browser` profile. | derived from locale |
| `DISCORD_INSTALLATION_ID` | browser (`chromium`) | Optional redacted `X-Installation-Id` value copied from the minting browser (`<snowflake>.<token>`, marked sensitive, never logged). Requires `DISCORD_HTTP_TRANSPORT=chromium` and `browser` profile; refused on `rustls`. | unset (omitted) |
| `DISCORD_COOKIES_FILE` | browser (`chromium`) | Optional path to a `0400` secret file seeding the in-memory `discord.com` cookie jar at startup. Requires `DISCORD_HTTP_TRANSPORT=chromium` and `browser` profile; refused on `rustls`. | unset (empty jar) |

The daemon parses these variables. The `discord-api` crate never reads the
environment to select profiles, transports, or proxy settings (ambient
`HTTP_PROXY` / `HTTPS_PROXY` variables are explicitly ignored via `no_proxy()`
on both REST transports).

- `browser` requires `DISCORD_TOKEN_KIND=user`. With a bot token, startup stops.
- An invalid value stops startup, and the error names the variable.
- The `reader` profile ignores the four browser settings. It logs a warning
  when any of them is set.
- Startup logs `client_profile="reader"` or `client_profile="browser"`. For
  `browser`, a second line logs the browser name, the User-Agent, the build
  number, the locale and the time zone. Neither line contains the credential or the encoded
  `X-Super-Properties`.
- `get_capabilities` reports `client_profile`, and under `client_afk` the
  presence that IDENTIFY declares as `identify_presence` (`null` for
  `reader`; with `DISCORD_GATEWAY_OBSERVATION=persistent`, the away presence
  below for both profiles). `client_afk.presence_updates_sent` stays `false`
  for both profiles: it reports presence updates (op 3), and no profile sends
  one.

Set the locale and the time zone to match the browser you log in with. The
operator capture step in §6 of the evidence document shows how to read the
real values from that browser.

`DISCORD_BROWSER_USER_AGENT` accepts exactly two forms. In both, the two
`<major>` values must be equal, and Edge's `Edg/` token is checked before
`Chrome/`, because an Edge UA contains both:

```text
Edge:   Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/<major>.0.0.0 Safari/537.36 Edg/<major>.0.0.0
Chrome: Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/<major>.0.0.0 Safari/537.36
```

## What each profile sends

| Surface | `reader` | `browser` |
|---|---|---|
| REST `User-Agent` | `discord-reader/<version> (read-only; +https://github.com/openai/discord-reader)` | the browser User-Agent |
| Extra REST headers | none | `X-Super-Properties`, `X-Discord-Locale`, `X-Discord-Timezone`, `X-Debug-Options: bugReporterEnabled`, `Accept-Language` (see below), `Referer: https://discord.com/channels/@me`, `Sec-CH-UA`, `Sec-CH-UA-Mobile: ?0`, `Sec-CH-UA-Platform: "Linux"`, `Sec-Fetch-Dest: empty`, `Sec-Fetch-Mode: cors`, `Sec-Fetch-Site: same-origin` |
| REST `Accept` | `*/*`, reqwest's default | the same |
| REST `Accept-Encoding` / `Priority` | none (`rustls`) | none on `rustls`; `Accept-Encoding: gzip, deflate, br, zstd` (decoded) and `Priority: u=1, i` on opt-in `chromium` transport ([chromium-transport.md](chromium-transport.md)) |
| REST `Origin` | none | none: a browser sends no `Origin` on a same-origin GET [L] |
| Gateway URL | `wss://gateway.discord.gg/?v=9&encoding=json` | `wss://gateway.discord.gg/?encoding=json&v=9` |
| Extra handshake headers | none | `User-Agent` (the same string), `Origin: https://discord.com`, `Pragma: no-cache`, `Cache-Control: no-cache`, `Accept-Language` (as on REST), `Accept-Encoding: gzip, deflate, br, zstd` |
| IDENTIFY `properties` | `{"os":"linux","browser":"Discord Reader","device":"Discord Reader"}` | the super properties plus `is_fast_connect: false` and `gateway_connect_reasons: "AppSkeleton"` |
| IDENTIFY `capabilities` | `1734653` | `1734653` (see below) |
| IDENTIFY `presence` (short observation) | absent | `{"status":"unknown","since":0,"activities":[],"afk":true}` |
| IDENTIFY `presence` (persistent session) | `{"status":"idle","since":<IDENTIFY time, ms>,"activities":[],"afk":true}` | the same |
| Heartbeat (short observation) | op 1, `d` = last sequence | op 40, `{"seq":<last sequence>,"qos":{"active":false,"ver":32,"reasons":[]}}` |
| Heartbeat (persistent session) | op 1, `d` = last sequence | op 1, the same (since 2026-12-13; see below) |
| IDENTIFY `compress`, `client_state` | `false`, `{"guild_versions":{}}` | the same |

The `reader` profile is byte-for-byte what the daemon sent before profiles
existed. Tests pin its User-Agent, its full REST header set, its IDENTIFY JSON
and its handshake headers. Tests also pin the exact REST and handshake header
sets of the `browser` profile.

`Accept-Language` follows one fixed rule. A locale with a region or script
subtag is followed by its bare language at `q=0.9`; a bare language is sent
alone:

| Locale | `Accept-Language` |
|---|---|
| `en-US` | `en-US,en;q=0.9` |
| `zh-TW` | `zh-TW,zh;q=0.9` |
| `ja` | `ja` |

The header itself is [L]; `en-US,en;q=0.9` for `en-US` is [S]. The web client
builds it from the browser's language list, which may hold more languages, so
the rule is an approximation [I].

`Referer` is the constant `https://discord.com/channels/@me` [S]. A real
browser sends the URL of the page that made the request, which changes as the
user navigates [I]. The `Sec-Fetch-*` values are those of a same-origin
`fetch()` [S].

The handshake's `Accept-Encoding` lists codings the daemon cannot decode. That
is harmless there: a successful upgrade (101) carries no body, and any other
answer fails the connection anyway. On REST, the default `rustls` transport
sends no `Accept-Encoding`; the opt-in `chromium` transport advertises and
decodes `gzip, deflate, br, zstd` ([chromium-transport.md](chromium-transport.md)).

### One source of truth

The browser profile builds one set of super properties. Their fields and key
order follow the web client (evidence §2.3):

1. `os`, `browser`, `device`, `device_model_name`;
2. `system_locale`, `has_client_mods`;
3. `browser_user_agent`, `browser_version`, `os_version`;
4. `referrer`, `referring_domain`, `referrer_current`, `referring_domain_current`;
5. `release_channel`, `client_build_number`, `client_event_source`;
6. `client_launch_id`, `launch_signature`, `client_app_state`, `client_heartbeat_session_id`.

`X-Super-Properties` is the base64 of that JSON, with the keys in this order.
IDENTIFY `properties` is the same set plus the two Gateway-only keys. A test
checks that every super property appears in IDENTIFY with the same value.

One parsed browser release (brand and major version) produces every
browser-specific value:

- the REST and handshake `User-Agent`, and `browser_user_agent`;
- `browser_version`, `<major>.0.0.0`;
- `browser`, and the brand in `Sec-CH-UA`.

Edge names itself three ways: `Edg/` in the UA, `"Edge"` in `browser`
(evidence §4.4) and `"Microsoft Edge"` in `Sec-CH-UA`. Chrome uses `Chrome/`,
`"Chrome"` and `"Google Chrome"`. All three come from the one brand value, so
an Edge UA override cannot produce a profile that says Chrome anywhere. The
template also fixes `os: "Linux"` and `os_version: ""`.

`Sec-CH-UA` is derived, not captured [I]. It ports Chromium's GREASE brand
list and its permutation by major version, as discord.py-self does. A test
pins the derivation to these values:

- Microsoft's published Edge 120 example [L] (evidence §4.4);
- the derived Edge 159 value from evidence §4.4,
  `"Microsoft Edge";v="159", "Not/A)Brand";v="8", "Chromium";v="159"`;
- Chrome 124 and 131 values commonly seen from real browsers. These were not
  re-fetched for this change, so treat them as unsourced.

The daemon creates the three launch identifiers once per process:

- `client_launch_id`;
- `launch_signature`, with the client-mod bits cleared as discord.py-self
  does;
- `client_heartbeat_session_id`.

`client_app_state` is always `unfocused`.

### Presence

The browser profile declares an away state inside IDENTIFY:
`{"status":"unknown","since":0,"activities":[],"afk":true}`. This is the
daemon's choice, not a copy of the web client (see the residual mismatches).

- Status `unknown` is what third-party clients send at IDENTIFY [S]. That it
  leaves the user's saved status in charge, so nothing is overwritten, is
  inferred [I] (evidence §5.2).
- `afk: true` tells Discord the client is away. Discord uses `afk` to decide
  whether to dispatch mobile push notifications [S]; that this keeps them
  flowing while the daemon is connected is inferred [I] (evidence §5.2).

The `reader` profile sends no presence in a short observation. The persistent
session ([persistent-gateway.md](persistent-gateway.md) §3.3) identifies with
the away presence under both profiles: `idle` since the IDENTIFY, with
`afk: true`, as a web client that went idle reports itself. That `idle`
overrides a saved `dnd` or `invisible` status is inferred [I].

No profile ever sends a presence update (op 3) or any operation other than
Identify, Heartbeat and, in the persistent session, Resume (op 6). Tests
enforce this with an exhaustive match over the outbound operations: `reader`
may send ops 1, 2 and 6; `browser` ops 1, 2, 6 and 40. The persistent
session sends only ops 1, 2 and 6 under either profile. Every frame sent is
logged at `info` by opcode and kind, never with its payload
([persistent-gateway.md](persistent-gateway.md) §8.2).

### Capabilities

The live web client sends `1767421` [L], which is `1734653` plus bit 15,
`CHANNEL_OBFUSCATION`. With that bit set:

- channels the user cannot view arrive marked with channel flag `1 << 17`;
- their name and topic read `___hidden___` [S];
- Gateway op 38 may need their identifiers to resync them.

The READY channel inventory feeds sync targets, and how it would treat such
entries has not been captured. The browser profile therefore keeps `1734653`.
The constant `BROWSER_CAPABILITIES` in `crates/discord-api/src/client_profile.rs`
is the single place to change it.

Both values set bit 8, `AUTH_TOKEN_REFRESH`. That bit is what makes Discord
put a replacement `auth_token` in READY, which the daemon adopts (see the
residual mismatches). A compile-time check keeps bit 8 set in both profiles.

## Defaults and where they come from

All defaults were captured on 2026-12-11 (UTC). They are named constants in
`crates/discord-reader-daemon/src/main.rs`.

| Value | Default | Source |
|---|---|---|
| Browser | Microsoft Edge 159 on Linux, the operator's login browser | Microsoft's Edge update feed: 159.0.4402.55 for Linux, published 2026-12-10 [L] (evidence §4.4) |
| User-Agent | `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0` | composed: the reduced `Edg/` form is from Microsoft's documentation [L]; the Linux segment is [S] (evidence §4.4) |
| `browser` / `browser_version` | `Edge` / `159.0.0.0` | the web client's brand check, read statically [L] (evidence §4.4) |
| `client_build_number` | 692354 | `BUILD_NUMBER` in `https://discord.com/login` [L] (evidence §2.1) |
| Locale | `en-US` | inferred [I]; set it to match the login browser |
| Time zone | `UTC` | inferred [I]; set it to match the login browser |
| Super property fields and order | see above | the first-party web bundle, read statically [L] (evidence §2.3) |
| Launch-signature mask | — | discord.py-self `tracking.py` `generate_launch_signature`, commit `f3301d9a` [S] |

The build number and the browser version go stale. The build number moves by
roughly 555 builds a day, and Edge and Chrome ship a new major about every
four weeks. Edge 159 for Linux was published only hours before the capture, so
an installed Edge may still report 158. To refresh them:

- read the build number from the `"BUILD_NUMBER":"<digits>"` field of
  `https://discord.com/login`;
- copy the User-Agent from the browser you log in with (evidence §6);
- set the variables above, or update the constants together with this table.

## Risk

Automating a user account is against Discord's Terms of Service, whatever the
fingerprint. The browser profile mimics the official web client. It may lower
the chance that the account's own session looks stolen, but it does not make
automation permitted. Discord can still take action against the account,
including termination, and mimicking the official client can itself count
against it.

The default stays `reader`, which identifies the daemon honestly. Choose
`browser` only if you accept that risk for your own account.

## Residual mismatches

With the default **`rustls`** REST transport (`DISCORD_HTTP_TRANSPORT=rustls`),
the browser profile still differs from a real Edge or Chrome in the following
ways. Opting into **`DISCORD_HTTP_TRANSPORT=chromium`** (built with
`--features chromium-transport`) addresses the REST TLS, HTTP/2, compression,
header-order, and in-memory cookie items below (see
[chromium-transport.md](chromium-transport.md) for the exact measured deltas
and limits), while Gateway items remain deferred to Phase 2b.

Note on default `rustls` safety hardening: both `rustls` and `chromium`
transports explicitly disable ambient proxy inheritance (`no_proxy()`), refuse
HTTP redirects (`redirect::Policy::none()`), cap error body collection (4 KiB
on 401/429, 64 KiB on other non-2xx), enforce a 32 MiB decoded success cap with
strict UTF-8 validation, and emit a redacted `info` log on 2xx responses
(`route`, `status`).

- **TLS (`rustls` default; Gateway on both).** rustls sends a different
  ClientHello from Chromium's BoringSSL, including its JA3/JA4 fingerprint.
  Opt-in `chromium` uses BoringSSL for REST (still differing on ML-DSA
  `signature_algorithms`); Gateway still uses rustls until Phase 2b.
- **HTTP version (`rustls` default).** reqwest is built without HTTP/2, so
  `rustls` REST uses HTTP/1.1. Opt-in `chromium` negotiates HTTP/2 with
  Chromium SETTINGS and header order.
- **Compression (`rustls` default).** reqwest is built without decoders, so
  `rustls` REST sends no `Accept-Encoding`. Opt-in `chromium` sends and decodes
  `gzip, deflate, br, zstd`.
- **Browser-added headers (`rustls` default).** `rustls` does not send
  `Priority`; opt-in `chromium` sends `Priority: u=1, i` [I].
- **Approximated headers.** Without `DISCORD_ACCEPT_LANGUAGE`, `Accept-Language`
  uses the fixed rule above rather than the browser's full language list.
  `Referer` is a constant, not the current page.
- **Client hints.** `Sec-CH-UA` is derived, not captured. The handshake
  carries no client hints; whether the browser sends them on a WebSocket
  upgrade was not checked.
- **Gateway transport.**
  - The browser asks for `compress=zlib-stream`. The daemon does not implement
    it, so its URL lacks that parameter.
  - The handshake offers no `permessage-deflate`.
  - The handshake headers are [I] Chrome behaviour (evidence §2.5).
    tungstenite writes every header name in lower case and in its own order;
    Chrome's casing and order differ.
- **Gateway behaviour.**
  - The `reader` profile heartbeats with op 1. The `browser` profile's
    short observation uses op 40 (QoS heartbeat) like the web client. Its
    `ver: 32` is the captured value. `active: false` and the empty `reasons`
    are what the web client's code sends from an unfocused tab without a
    call (evidence §8). `seq` is `null` before the first dispatch; the web
    client starts at 0.
  - **The `browser` profile's persistent session heartbeats with op 1**
    (since 2026-12-13), which the web client never sends. Its first
    persistent session was closed with 4003 162 ms after READY, and op 40
    without `qos_token` and op 41 was the only suspect on our side. Public
    sources name no prerequisite for op 40, so op 1 rules out a suspect and
    is not a proven fix. About 2,100 op 1 a day under a browser identity are
    a constant non-web signal
    ([persistent-gateway.md](persistent-gateway.md) §3.4, §15).
  - IDENTIFY carries no `qos_token` and no `installation_id`, and the
    daemon sends no op 41. The web client sends all three (evidence §8).
  - IDENTIFY keys are serialized in alphabetical order. They always were in
    the reader profile. Heartbeats (op 1, op 40) and RESUME (op 6) keep the
    web client's key order: `op` first, then `d` with its keys in the web
    client's insertion order (`seq`, then `qos` with `active`, `ver`,
    `reasons`; `token`, `session_id`, `seq`). So does the REST header.
    Follow-up: build the browser IDENTIFY from a typed struct, as
    `X-Super-Properties` already is, to keep the web client's key order
    (`token`, `capabilities`, `properties`, `presence`, `compress`,
    `client_state`).
  - In `on_demand` mode each `get_read_state` refresh makes one short
    IDENTIFY, READY and close-1000 cycle; with `disabled` it makes none. The
    web client keeps one long session and resumes it, as the `persistent`
    mode does. The persistent session still differs: it sends no op 37 guild
    subscriptions, no op 4 voice state and no op 3 presence updates, so it
    never looks at a channel (see [persistent-gateway.md](persistent-gateway.md)
    §4 and §12).
- **Presence.** The IDENTIFY presence is the daemon's choice, not the web
  client's. The persistent session's `idle`/`afk: true` presence is the one
  an idle web client sends in op 3; the daemon declares it once, in IDENTIFY,
  and never updates it. The web client's IDENTIFY carries the user's status and
  `afk: false` (evidence §2.6); which status it sends on a fresh page's first
  connect could not be determined. A browser reaches `afk: true` only after
  its idle timeout (evidence §5.2), so a session that is away from its first
  IDENTIFY differs from a browser.
- **Super properties.**
  - `client_heartbeat_session_id` stays the same for the life of the process.
    The web client rotates it every 30 minutes. Follow-up: compute
    `X-Super-Properties` per request so the identifier can rotate.
  - `client_app_state` stays `unfocused`.
- **Capabilities.** Bit 15 is not set (see above), while the live client at
  the same build sends `1767421`, so the server can correlate the two.
  Follow-up: have `AccountObservation::from_ready` drop channels whose flags
  carry `1 << 17` and record an `inventory_errors` entry such as
  `channel_obfuscated`; then `BROWSER_CAPABILITIES` can become `1767421`.
- **READY `auth_token`.** Like the web client, the daemon adopts a
  replacement token from READY under either profile (evidence §2.6). It keeps
  the replacement in memory only: a READY from a session that identified with
  an older token never overwrites a newer one, and a restart goes back to the
  token in the secret file
  ([account-reading-contract.md](account-reading-contract.md)). Credential
  management owns this, not the client profile. The browser headers stay the
  same across a rotation, because only `Authorization` changes; a test checks
  this.
