# Chromium-Consistent Transport Plan and Phase 1 Spike

Plan and Phase 1 spike measurements for Step 2a of [token-revocation-research.md](token-revocation-research.md). Written 2026-12-16 (UTC) on branch `sim1222/chromium-transport-spike` (from `0848338`), revised after Phase 1 review.

No Discord token was used. No request was sent to `discord.com`, `discord.gg`, or any other Discord host. All transport measurements were taken against two public TLS/HTTP2 fingerprint echo endpoints (`https://tls.peet.ws/api/all` and `https://tls.browserleaks.com/json`) and local loopback test servers. All **public** IP addresses are omitted from this repository (literal loopback addresses appear in local tests; note that owner-linked browser fingerprint fields, language preferences, and account history below remain potentially identifying).

## Labels

| Label | Meaning |
|---|---|
| **[L]** | First-party source read directly: Discord web bundle evidence already recorded in `docs/`, RFCs/WHATWG Fetch standard, or this repository's code and Cargo/Docker files. |
| **[M]** | Measured on this machine on 2026-12-16 (spike against public echo endpoints, Docker `--no-cache` builds, local loopback tests) or captured directly from the owner's browser (`tls.peet.ws` / `tls.browserleaks.com`, public IP stripped). |
| **[S]** | Third-party source: `wreq`/`wreq-util`/`btls`, `curl-impersonate`/`curl_cffi`, `impit`, `discord.py-self`, Cloudflare documentation, Chromium source conventions. |
| **[I]** | Inferred reasoning or browser behaviour not yet captured from a live logged-in Discord HAR. |

> **ToS and risk note.** Automating a user account violates Discord's Terms of Service regardless of transport or headers. Aligning the transport with Chromium closes known mismatches on a shared low-reputation IP, but cannot guarantee equivalence to a real browser or prevent account action. For live integrations, use a supported, authorized API. Any live token test (§10) remains strictly gated behind Phase 2a implementation, review, and explicit operator approval.

---

## 0. Executive Summary

Tokens #4, #5 and #6 each died 3–7 s after the daemon's first contact with Discord — including token #6, which sent REST only (`GET /users/@me` → 200, then 6 s later `GET /users/@me/guilds` → 401) and never opened the Gateway ([token-revocation-research.md](token-revocation-research.md), "Step 1 result"). Every failing run used `rustls` (JA4 `t13d1011h1_61a7ad8aa9b6_0d308c48d2a3`), HTTP/1.1, no cookies, and no `Accept-Encoding`, while claiming Edge 159 on Linux in every header.

**Phase 1 recommendations:**

1. **Library:** **`wreq` 0.16.5 + `wreq-util` 0.2.1** (Apache-2.0, in-process Rust over BoringSSL via `btls` 0.5.6, MSRV 1.98 matching `rust:1.98.1-bookworm`). Measured against `tls.peet.ws` and `tls.browserleaks.com`, our spike matches the owner's browser capture on `ja3n_hash` (`8e19337e7524d2573be54efb2b0784c9`), Akamai HTTP/2 fingerprint (`1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p`), H2 HEADERS priority (`weight=256, exclusive=1`), cipher list (15 + GREASE), extension set (16 + 2 GREASE, permuted), `X25519MLKEM768` key share, `brotli` cert compression, ALPS (`0x44cd`), and ECH GREASE (`0xfe0d`, 208 B). It still differs on `signature_algorithms (13)` (omitting GREASE and ML-DSA `0x0904–0x0906`), JA4 part `c` (`d8a2da3f94cd` vs `806a8c22fdea`), and `peetprint_hash`. Retain the locked crates.io versions for Phase 2a; do not pre-build an unreleased Rust 1.100 / git-patch stack up front (§1.2).
2. **Cookies:** **Phase 2a ships an in-memory per-generation `GenerationCookieStore` / `ChromiumCookieHub` (`wreq` `cookies` + `cookies-psl`) as the baseline (Option (a)), with optional one-time `DISCORD_COOKIES_FILE` startup seeding (Option (b)) mounted via `compose.cookies.yaml`.** On-disk cookie persistence is intentionally deferred to a dedicated follow-up with full fault-injection recovery tests (§4.3). Avoid importing raw browser session material by default.
3. **Gateway WebSocket:** **Phase 2b (deferred until REST stability is established).** Require `DISCORD_GATEWAY_OBSERVATION=disabled` whenever `DISCORD_HTTP_TRANSPORT=chromium` is active until Phase 2b lands.
4. **Rollout flag:** Gate behind `DISCORD_HTTP_TRANSPORT=rustls|chromium` (default stays `rustls`) and opt-in Cargo feature `chromium-transport` (default off in Phase 1; zero production change).

---

## 1. Library Choice

### 1.1 Candidate Comparison (checked 2026-12-16)

| Criterion | `wreq` 0.16.5 + `wreq-util` 0.2.1 (crates.io) | `wreq` / `wreq-util` / `btls` `main` (GitHub) | `lexiforest/curl-impersonate` v2.4.2 + `curl_cffi` v0.17.1 | `apify/impit` (0.1.0 / `master`) |
|---|---|---|---|---|
| **Runtime & language** | In-process Rust (Tokio) | In-process Rust (Tokio) | Python (`curl_cffi`) or C FFI/subprocess sidecar | In-process Rust (Tokio) |
| **TLS engine** | BoringSSL (`btls-sys` 0.5.6) | Newer BoringSSL (`btls-sys` `main`, synced 2026-12-01) | BoringSSL (patched libcurl) | Forked `rustls` 0.23.36 via `[patch.crates-io]` |
| **License** | Apache-2.0 (`btls-sys`: MIT) | Apache-2.0 (`btls-sys`: MIT) | MIT | Apache-2.0 / MIT |
| **Maintenance** | Active: `v0.16.5` (2026-11-25), `wreq-util v0.2.1` (2026-11-10), repo pushed 2026-12-15 (`1,154` stars) [S] | Active daily commits (2026-12-15) [S] | Very active: `v2.4.2` (2026-12-07), `curl_cffi v0.17.1` (2026-12-09, `7,015` stars) [S] | Active (`673` stars, pushed 2026-12-16), primarily JS/Py bindings [S] |
| **Rust MSRV** | **1.98** (matches `docker/discord-reader.Dockerfile`'s `rust:1.98.1-bookworm`; higher than workspace `1.88`) [L/S] | **1.100** (bumped in commit `6ebb3cec`, 2026-11-27) [S] | N/A (external runtime) | 1.85+ (requires patching workspace `rustls`, `reqwest`, `h2`) [S] |
| **Newest Chrome / Edge emulation** | `Chrome149` / `Edge148` (all 132–149 share `v132` TLS/H2: ML-KEM, ALPS `0x44cd`, ECH GREASE, brotli cert compression) [S/M] | `Chrome157` / `Edge148` (adds `mldsa44/65/87` + `grease_sigalgs_enabled` + `chromium-roots` `trust_anchors`) [S] | `chrome154` (macOS, ML-DSA + `trust_anchors`, H3); newest Edge is `edge101` (Win10) [S] | Chrome 131–136-era profiles; no ALPS `0x44cd`, no ECH GREASE, no brotli cert compression, no ML-DSA [S] |
| **HTTP/2 fingerprint control** | Configurable `Http2Options` (`SettingsOrder`, `PseudoOrder`, `headers_stream_dependency`, `OrigHeaderMap`) [M] | Same + `http2` 0.5.x | Preset browser profiles [S] | Approximate (patched `h2`) |
| **Decompression (`gzip/deflate/br/zstd`)** | Built-in features (`gzip`, `deflate`, `brotli`, `zstd`); all four codecs verified on loopback [M] | Built-in | Built-in | Built-in |
| **Cookie jar** | Built-in (`cookies`, `cookies-psl`) [M] | Built-in | Built-in (`AsyncSession`) | Built-in |
| **WebSocket over same TLS** | Built-in (`ws` feature, HTTP/1.1 & H2 Extended CONNECT) [S] | Moved to `wreq-util` `ws` feature (`tokio-tungstenite` 0.30) [S] | Built-in (`AsyncWebSocket`, used by `discord.py-self`) [S] | None |
| **Security & ops fit** | Preserves single-binary daemon, GET-only enforcement, redacted `Token`, `read_only: true` container [L] | Requires git patches + Rust 1.100 bump until crates.io release | Adds Python/C runtime, IPC boundary, second credential-touching process or FFI surface | `[patch.crates-io]` mutates the default `rustls` path too |

### 1.2 Decision, Fidelity Limits, and Version-Alignment Options

**Selected library:** **`wreq 0.16.5` + `wreq-util 0.2.1`** (crates.io, locked).

Why `wreq` is preferred over the alternatives:
- **vs. `curl-impersonate` / `curl_cffi` sidecar:** A sidecar adds a Python runtime (or custom C FFI), a second process handling `Authorization`/`Cookie`, and an IPC boundary inside `discord-reader` — the one container explicitly isolated to hold the credential (`docker/discord-reader.Dockerfile`).
- **vs. `apify/impit`:** `impit` globally patches `rustls` and `reqwest` via `[patch.crates-io]`, mutating the default `rustls` path, and lacks BoringSSL extensions (`0x44cd` ALPS, `0xfe0d` ECH GREASE, brotli cert compression).
- **vs. `wreq` `main` today:** `wreq` `main` requires Rust 1.100 and git patches on `btls`, `http2`, and `netty`. Its behaviour on this codebase is **unmeasured**, and there is no evidence justifying a toolchain/unreleased-git jump up front.

#### Limits of Current Fidelity Claims

Equal hashes for selected TLS/HTTP2 fields (`ja3n_hash`, Akamai H2) **do not prove full browser equivalence or account safety**. Specifically:
- Our comparison below compares an **unidentified Windows/Chrome 113 navigation capture** from the owner's browser against a **Linux Edge 148 fetch-like spike**; the intended InPrivate Edge 159 Linux capture is still pending (§2.3).
- `crates/discord-api/src/client_profile.rs:381–401` currently parses **only reduced Linux Edge/Chrome User-Agents** (`X11; Linux x86_64`). A Windows Chrome 113 UA cannot be configured in the daemon without modifying `BrowserFingerprint`.
- Even on matching TLS fields, `wreq 0.16.5` (`btls 0.5.6`) omits `signature_algorithms` GREASE and ML-DSA (`0x0904, 0x0905, 0x0906`), so its `ja4` (`t13d1516h2_8daaf6152771_d8a2da3f94cd`) and `peetprint_hash` differ from the owner capture (`t13d1516h2_8daaf6152771_806a8c22fdea`).

#### Transport vs. Claimed-Version Options

| Option | Transport | Claimed Version | Trade-offs & Evidence Limits |
|---|---|---|---|
| **A. Edge 159 claims over `wreq 0.16.5` (`Edge148` TLS/H2)** | `wreq 0.16.5` (`Edge148` TLS + H2) | Edge 159 (if confirmed by §2.3 capture) | Keeps HTTP headers matching Edge 159, **but** differs on `signature_algorithms`, JA4 suffix (`d8a2da3f94cd` vs `806a8c22fdea`), and `peetprint_hash`, conflicting with [token-revocation-research.md](token-revocation-research.md) §5 step 2a's rule that transport and claimed version agree. |
| **B. Edge 148 claims over `wreq 0.16.5` (`Edge148` TLS/H2)** *(actual spike configuration)* | `wreq 0.16.5` (`Edge148` TLS + H2) | Edge 148 (`Chrome/148.0.0.0 ... Edg/148.0.0.0`, Edge 148 `Sec-CH-UA`) | TLS JA4 (`d8a2da3f94cd`) and HTTP claims agree internally (Edge 148 lacked ML-DSA). Whether Discord penalizes a browser major-version difference between login (159) and REST (148) is **unproven `[I]`**; no empirical evidence establishes that outcome. |
| **C. Upgrade to future `wreq` / `btls` release (+ Rust 1.100)** *(unmeasured projection; NOT prepared up front)* | Future `wreq` + `btls` release with `NEW_SIGALGS_LIST` + `grease_sigalgs_enabled(true)`, omitting `trust_anchors` | Edge 159 | Projected `[S/I]` to emit `0x0904–0x0906` + sigalg GREASE; **unmeasured**, requires Rust 1.100 and `golang-go` in the builder stage. Do **not** build or depend on git branches up front; revisit only if an official crates.io release ships and Rust 1.100 is adopted. Note that a single 401 cannot attribute causation to ML-DSA sigalgs alone. |

**Recommendation for Phase 2a:** Retain locked `wreq 0.16.5` + `wreq-util 0.2.1` on `rust:1.98.1-bookworm`. Keep `DISCORD_BROWSER_USER_AGENT` operator-configurable (supporting Edge 148 under Option B or Edge 159 under Option A) once §2.3 confirms what the actual Discord login browser sends, without preparing Option C up front.

---

## 2. Measured Fingerprints: Owner's Browser vs. Spike vs. `rustls`

### 2.1 Anomaly in the Initial Browser Capture (Resolved in §2.3)

The initial 2026-12-16 capture from the owner's browser against `https://tls.peet.ws/api/all` and `https://tls.browserleaks.com/json` (public IP stripped) showed modern 2026 Chromium/BoringSSL TLS/H2 paired with **Chrome 113 on Windows** headers (`Mozilla/5.0 (Windows NT 10.0; WOW64; x64) ... Chrome/113.0.5666.197 ...`) because a User-Agent-spoofing extension was accidentally left enabled. On 2026-12-18 the owner disabled the extension and recaptured clean **Edge 158 on Linux** headers from the real browser (§2.3 below), confirming exact parser and `Sec-CH-UA` compatibility with `crates/discord-api/src/client_profile.rs`.

### 2.2 Side-by-Side Measured Comparison `[M]`

Measured on 2026-12-16 against `https://tls.peet.ws/api/all` and `https://tls.browserleaks.com/json` using the Phase 1 spike (`crates/discord-api/examples/chromium_transport_spike.rs`):

| Dimension | Owner's Browser Capture (Windows Chrome 113 nav headers) `[M]` | Spike: `wreq 0.16.5` (`Edge148` Linux + custom H2/headers) `[M]` | Current Daemon: `rustls` (`reqwest 0.13.5`) `[M]` | Unmeasured Projection: `wreq`/`btls` `main` (Option C) `[S/I]` |
|---|---|---|---|---|
| **HTTP version** | `h2` | **`h2`** | `HTTP/1.1` | `h2` |
| **JA4** | `t13d1516h2_8daaf6152771_806a8c22fdea` | `t13d1516h2_8daaf6152771_d8a2da3f94cd` *(differs in part `c`: sigalgs)* | `t13d1011h1_61a7ad8aa9b6_0d308c48d2a3` | Projected `..._806a8c22fdea` (unmeasured) |
| **JA4 ciphers (15)** | `002f,0035,009c,009d,1301,1302,1303,c013,c014,c02b,c02c,c02f,c030,cca8,cca9` (`8daaf6152771`) | Same 15 ciphers (`8daaf6152771`) + GREASE | 10 ciphers (`61a7ad8aa9b6`), no GREASE | Same |
| **JA4 extensions (16 non-GREASE)** | `0,5,10,11,13,16,18,23,27,35,43,45,51,17613,65037,65281` (+ 2 GREASE, permuted) | Same 16 extensions (+ 2 GREASE, permuted) | 11 extensions (`0,5,10,11,13,16,23,35,43,45,51`), no GREASE | Same if `trust_anchors` omitted |
| **`signature_algorithms (13)`** | GREASE, `0904,0905,0906` (ML-DSA), `0403,0804,0401,0503,0805,0501,0806,0601` (11 + GREASE) | `0403,0804,0401,0503,0805,0501,0806,0601` (**delta:** omits ML-DSA and sigalg GREASE) | 13 sigalgs (`0503,0403,...,0904,0905,0906`), no GREASE | `NEW_SIGALGS_LIST` + `grease_sigalgs_enabled` |
| **`ja3n_hash`** | `8e19337e7524d2573be54efb2b0784c9` | **`8e19337e7524d2573be54efb2b0784c9`** | `bb37f13a85d080ea42c708e55800985d` | Projected same |
| **`ja3n_text`** | `771,4865-4866-4867-49195-49199-49196-49200-52393-52392-49171-49172-156-157-47-53,0-5-10-11-13-16-18-23-27-35-43-45-51-17613-65037-65281,4588-29-23-24,0` | Same `ja3n_text` | `771,4866-...-255,0-5-10-11-13-16-23-35-43-45-51,29-23-24-4588,0` | Projected same |
| **`supported_groups`** | GREASE, `X25519MLKEM768 (4588)`, `X25519 (29)`, `P-256 (23)`, `P-384 (24)` | Same | `29, 23, 24, 4588` (no GREASE) | Same |
| **`key_share`** | GREASE, `X25519MLKEM768 (4588)`, `X25519 (29)` | Same | `4588`, `29` (no GREASE) | Same |
| **`compress_certificate (27)`** | `brotli (2)` | `brotli (2)` | absent | `brotli (2)` |
| **`application_settings` (`17613` / `0x44cd`)** | `["h2"]` (new ALPS codepoint) | `["h2"]` | absent | `["h2"]` |
| **ECH GREASE (`65037` / `0xfe0d`)** | outer (0), HKDF-SHA256, AES-128-GCM, payload 208 B | Same (outer (0), HKDF-SHA256, AES-128-GCM, payload 208 B) | absent | Same |
| **Akamai H2 fingerprint** | `1:65536;2:0;4:6291456;6:262144\|15663105\|0\|m,a,s,p` | Same | none (HTTP/1.1) | Same |
| **Akamai H2 hash** | `52d84b11737d980aef856699f885ca86` | `52d84b11737d980aef856699f885ca86` | none | Same |
| **H2 HEADERS priority** | `weight=256, depends_on=0, exclusive=1` | `weight=256, depends_on=0, exclusive=1` *(overridden from `wreq-util`'s default `219→220` to `255→256`)* | none | Same |
| **`peetprint_hash`** | `8f568b2a409b82d0ec24cb84bf3bc3fc` | `1d4ffe9b0e34acac0bd883fa7f79d7b5` *(differs due to sigalgs)* | `b9f01584996d204214bf43ce84538b6a` | Unmeasured |

### 2.3 Confirmed Clean Edge 158 Linux Capture `[M]`

Captured on 2026-12-18 (with the UA-spoofing extension disabled) from the owner's real Edge browser against `https://tls.peet.ws/api/all` (public IP stripped):

- **Capture date:** 2026-12-18
- **`user_agent`:** `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36 Edg/158.0.0.0`
- **`sec-ch-ua`:** `"Chromium";v="158", "Not.A/Brand";v="24", "Microsoft Edge";v="158"` *(bit-for-bit identical to `ChromiumOnLinux::sec_ch_ua()` in `client_profile.rs` for major 158)*
- **`sec-ch-ua-mobile` / `sec-ch-ua-platform`:** `?0` / `"Linux"`
- **`accept-language`:** `ja,en;q=0.9,en-GB;q=0.8,en-US;q=0.7` *(supported verbatim via `DISCORD_ACCEPT_LANGUAGE`)*
- **`accept-encoding`:** `gzip, deflate, br, zstd`
- **`ja4`:** `t13d1516h2_8daaf6152771_806a8c22fdea`
- **`ja4_r`:** `t13d1516h2_002f,0035,009c,009d,1301,1302,1303,c013,c014,c02b,c02c,c02f,c030,cca8,cca9_0005,000a,000b,000d,0012,0017,001b,0023,002b,002d,0033,44cd,fe0d,ff01_0904,0905,0906,0403,0804,0401,0503,0805,0501,0806,0601`
- **`peetprint_hash`:** `8f568b2a409b82d0ec24cb84bf3bc3fc`
- **`akamai_fingerprint`:** `1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p` (`52d84b11737d980aef856699f885ca86`), H2 HEADERS priority `weight=256, depends_on=0, exclusive=1`
- **Delta vs. §2.2:** TLS and HTTP/2 fingerprints are identical to the earlier capture (only ECH GREASE random payload length varied, 176 B vs 208 B, as expected). Every HTTP header and `Sec-CH-UA` brand/order matches `client_profile.rs` + `DISCORD_ACCEPT_LANGUAGE` verbatim; the sole remaining TLS delta vs. locked `wreq 0.16.5` remains ML-DSA (`0x0904–0x0906`) + sigalg GREASE in `signature_algorithms (13)`.

---

## 3. REST Request Headers (Set, Values, and Wire Order)

Discord's web client issues REST calls via `superagent` (`XMLHttpRequest`) to `https://discord.com/api/v9/...` from page origin `https://discord.com` ([client-profile-evidence.md](client-profile-evidence.md) §2.4, [web-client-request-behavior.md](web-client-request-behavior.md) §6).

### 3.1 Wire Order Over HTTP/2

In HTTP/2, pseudo-headers precede all regular headers and all header names are lowercase `[L, RFC 9113]`. Pseudo-header order is `:method`, `:authority`, `:scheme`, `:path` (`m,a,s,p`), observed in the owner's browser capture `[M]`.

For regular headers, Chromium's `HttpRequestHeaders` preserves insertion order across Blink (`sec-ch-ua*`, JS-supplied headers, `user-agent`, `accept`), Network Service (`sec-fetch-*`, `referer`, `accept-encoding`, `accept-language`, `cookie`), and HTTP/2 framing (`priority`) `[S/I]`. The non-app subset (`sec-ch-ua* → user-agent → accept → sec-fetch-* → accept-encoding → accept-language → priority`) matches the owner's measured navigation capture `[M]`; the 2026-12-18 Edge 158 Discord DevTools capture confirmed the presence and values of the app/XHR headers (listed alphabetically by DevTools), while the exact wire placement of JS-supplied `authorization` / `x-*` headers relative to `user-agent` and `referer` on a Discord XHR remains `[I]` until confirmed by a raw wire capture.

| # | Header (wire name) | Example Value (Edge Linux / `ja` / `Asia/Tokyo`) | Source / Label |
|---|---|---|---|
| 1 | `sec-ch-ua` | Derived from UA major via Chromium GREASE algorithm (`"Microsoft Edge";v="159", "Not/A)Brand";v="8", "Chromium";v="159"` for 159; `"Chromium";v="148", "Microsoft Edge";v="148", "Not/A)Brand";v="99"` for 148) | `[L]` header, `[I]` derived ([client-profile.md](client-profile.md)) |
| 2 | `sec-ch-ua-mobile` | `?0` | `[L]` Microsoft docs / `[M]` owner capture |
| 3 | `sec-ch-ua-platform` | `"Linux"` (must match login browser platform) | `[I]` ([client-profile-evidence.md](client-profile-evidence.md) §4.4) |
| 4 | `authorization` | `<raw user token>` (marked `set_sensitive(true)`, never logged) | `[L]` web bundle `web@3105973` |
| 5 | `x-super-properties` | base64(JSON of 20 keys in web-client insertion order, `browser:"Edge"`, `client_build_number:<current>`) | `[L]` `web@329900–332900` |
| 6 | `x-discord-locale` | `ja` (configured `DISCORD_CLIENT_LOCALE`) | `[L]` `web@3105973` |
| 7 | `x-discord-timezone` | `Asia/Tokyo` (configured `DISCORD_CLIENT_TIMEZONE`) | `[L]` `web@3105973` |
| 8 | `x-debug-options` | `bugReporterEnabled` | `[L]` `web@12051498`, `[S]` djs |
| 9 | `x-installation-id` | Optional redacted `DISCORD_INSTALLATION_ID` (`<snowflake>.<token>`, marked `set_sensitive(true)`, never logged) | `[M]` confirmed in 2026-12-18 Edge 158 Discord REST capture |
| 10 | `user-agent` | Reduced Edge Linux UA matching `sec-ch-ua` and `x-super-properties` | `[L]` Edge feed / `[M]` Edge 158 capture |
| 11 | `accept` | `*/*` | `[M]` Edge 158 Discord REST capture |
| 12 | `sec-fetch-site` | `same-origin` | `[L]` Fetch metadata / `[M]` Edge 158 capture |
| 13 | `sec-fetch-mode` | `cors` | `[L]` Fetch metadata / `[M]` Edge 158 capture |
| 14 | `sec-fetch-dest` | `empty` | `[L]` Fetch metadata / `[M]` Edge 158 capture |
| 15 | `referer` | `https://discord.com/channels/@me` *(constant approximation; real browser tracks navigated route)* | `[M]` Edge 158 capture, `[I]` constant vs current URL |
| 16 | `accept-encoding` | `gzip, deflate, br, zstd` *(decoded by `wreq` features; actual `gzip`, `deflate`, `br`, `zstd` decoding verified on loopback)* | `[M]` owner capture & loopback tests |
| 17 | `accept-language` | `ja,en;q=0.9,en-GB;q=0.8,en-US;q=0.7` *(via optional `DISCORD_ACCEPT_LANGUAGE` override; `client_profile.rs` alone produces bare `ja`)* | `[M]` Edge 158 capture |
| 18 | `cookie` | Injected by `wreq` cookie jar when cookies exist for host (multiple separate H2 `cookie` fields per RFC 9113 §8.2.3; marked sensitive, never logged); live browser held `__dcfduid`, `__sdcfduid`, `_cfuvid`, `cf_clearance`, `dbind` | `[L]` RFC 6265 / RFC 9113, `[M]` Edge 158 capture & loopback H1/H2 tests |
| 19 | `priority` | `u=1, i` *(confirmed on live Discord `GET /api/v9/...` XHR)* | `[M]` 2026-12-18 Edge 158 Discord REST capture |

### 3.2 Deliberately Omitted or Conditional Headers

- **`origin`:** **Omitted on same-origin GET** `[L, WHATWG Fetch standard]`. The daemon is GET-only by construction and targets `https://discord.com/api/v9/...` from `https://discord.com`.
- **`upgrade-insecure-requests` / `sec-fetch-user`:** Navigation-only; **omitted** on XHR/fetch `[L]`. (`wreq-util`'s built-in `headers(true)` emits navigation headers, so the spike sets `.headers(false)` and supplies fetch headers + `OrigHeaderMap` explicitly `[M]`.)
- **`x-discord-tc: sl-v1`:** Experiment-gated (`2026-12-super-lettuce` / `2026-12-mega-lettuce`, [web-client-request-behavior.md](web-client-request-behavior.md) §6 `[L]`). **Confirmed absent** on the owner's 2026-12-18 Edge 158 Discord REST request `[M]`; omitted.
- **`x-installation-id`:** Sent by the web client (`[M]` confirmed on 2026-12-18 Edge 158 Discord REST capture). Supported via optional redacted `DISCORD_INSTALLATION_ID` (slot #9 in `CHROMIUM_FETCH_HEADER_ORDER` and `OrigHeaderMap`).
- **`x-super-properties` trailing key order:** Verified in 2026-12-18 Edge 158 build `696846` (`client_app_state` precedes `client_heartbeat_session_id`); `client_profile.rs` matches this exact 20-key order. Rotating `client_heartbeat_session_id` every 30 minutes remains an optional future refinement `[S]`.

### 3.3 Verification Scope and Limits `[M]`

- **What is verified in-process on loopback (HTTP/1.1 and HTTP/2):**
  - Pre-populating `OrigHeaderMap` with every slot in `CHROMIUM_FETCH_HEADER_ORDER` places synthetic `authorization` at slot #4, optional `x-installation-id` at slot #9 (`x-debug-options` → `x-installation-id` → `user-agent`, verified in `chromium_installation_id_lands_in_slot_and_survives_profile_rebuild`), and `cookie` (single merged header in H1; multiple separate `cookie` fields in H2) strictly before `priority` (slots #17/#18 when optional `x-installation-id` is absent, or #18/#19 when set), with a single `accept-encoding` and zero `origin` headers (`crates/discord-api/src/transport.rs`, tests `chromium_spike_http1_preserves_pinned_wire_order_across_two_requests` and `chromium_spike_http2_preserves_pinned_wire_order_and_distinct_cookie_values`).
  - Actual response decompression is verified on loopback for all four advertised codecs (`gzip`, `deflate`, `br`, `zstd`, in `chromium_spike_decodes_gzip_deflate_brotli_and_zstd_responses`), plus exact-boundary decoded-byte rejection for both plain and `< 1 KiB` gzip-compressed payloads (`262,144` bytes accepted, `262,145` bytes rejected with `ResponseTooLarge`).
  - Default spike mode (`--with-discord-headers` omitted) is verified to emit **zero** Discord headers, **zero** launch identifiers, and **zero** Discord `Referer` on both `rustls` and `chromium`.
- **What is NOT verified by §2.2 / §3.3:**
  - The earlier `tls.peet.ws` capture used Edge 148, build `693686`, explicit `Accept-Language: ja,en-US;q=0.9,en;q=0.8`, constant `Referer`, inferred `Priority: u=1, i`, and carried neither `Authorization` nor `Cookie`.
  - Conditional headers outside `CHROMIUM_FETCH_HEADER_ORDER` are silently dropped by `SpikeHeaders`; Phase 2a must explicitly include any conditional header in the order table.

---

## 4. Cookies

### 4.1 Cookie Inventory for `discord.com`

| Cookie | Set by | Attributes / Lifetime | Role & What Is Actually Known | Label |
|---|---|---|---|---|
| `__dcfduid` | Discord / Cloudflare on first page or API response (e.g. `GET /login`, `GET /app`) | `HttpOnly; Secure; SameSite=Lax`, ~5 years | Long-lived Discord device/client identifier | `[L]` (`token-revocation-research.md` §2.1) / `[S]` |
| `__sdcfduid` | Set alongside `__dcfduid` | `HttpOnly; Secure; SameSite=Lax`, ~5 years | Signed companion to `__dcfduid` | `[L]` / `[S]` |
| `__cfruid` | Cloudflare edge on responses | `HttpOnly; Secure; SameSite=None`, session / short-lived | Cloudflare legacy rate-limiting user ID | `[S]` Cloudflare docs |
| `_cfuvid` | Cloudflare WAF / Rate Limiting Rules | `HttpOnly; Secure; SameSite=None`, session | Cloudflare unique visitor ID (`cf.unique_visitor_id`) distinguishing clients behind a shared IP / NAT | `[S]` Cloudflare docs |
| `cf_clearance` | Cloudflare Managed Challenge / Turnstile / JS challenge after passing | `HttpOnly; Secure; SameSite=None; Partitioned`; lifetime is **site-configurable** via Challenge Passage (Cloudflare default 30 min; separate recommendation 15–45 min; XHR has additional validation allowances) | Proof of passed Cloudflare challenge. Discord's site-specific lifetime, issue time, renewal behavior, and exact binding checks are **not observed here** `[I]` | `[S]` [Cloudflare Challenge Passage docs](https://developers.cloudflare.com/cloudflare-challenges/challenge-types/challenge-pages/challenge-passage/) |
| `locale` | Discord web app JS | Non-HttpOnly, persistent | UI locale preference (optional) | `[I]` |

Cookie scoping `[L, RFC 6265]`: `discord.com` cookies are sent only to `discord.com` REST endpoints and never to `gateway.discord.gg`. `wreq`'s `cookies-psl` feature (enabled in `crates/discord-api/Cargo.toml`) enforces Public Suffix List domain scoping in `wreq::cookie::Jar`.

### 4.2 Options Compared

#### Option (a): Daemon-Managed In-Memory Cookie Jar (Phase 2a Baseline)
- Enable `wreq`'s `CookieStore` (`cookies` + `cookies-psl`) wrapped in per-generation `GenerationCookieStore` instances coordinated by `ChromiumCookieHub`, starting empty for a new token and automatically storing and returning `Set-Cookie` headers received from `discord.com` during the process lifetime.
- Phase 2a does **not** perform any unauthenticated startup warm-up request (such as `GET /app`); requests remain strictly driven by normal allowlisted GET endpoints.
- **Pros:** Self-contained; no extra unauthenticated traffic; no manual copying of `HttpOnly` browser session material; respects server-issued expiry, `HostOnly`, `Path`, `Secure`, and deletion (`Max-Age=0`) attributes naturally.
- **Cons:** Creates a distinct `__dcfduid`/`__sdcfduid` from the login browser `[I]` and cannot solve interactive Cloudflare challenges if one is issued.

#### Option (b): Optional Import from a Secret File Next to the Token
- Operator optionally places `discord.com` cookies in `./secrets/discord_cookies` (`0400`) and layers the opt-in `compose.cookies.yaml` overlay (`docker compose -f docker-compose.yaml -f compose.cookies.yaml up -d --build`), which mounts `/run/secrets/discord_cookies` only into `discord-reader` and sets `DISCORD_COOKIES_FILE=/run/secrets/discord_cookies`. Default `docker-compose.yaml` keeps zero dependency on `./secrets/discord_cookies`.
- In `docker/entrypoint-reader.sh`, root stages `DISCORD_COOKIES_FILE` **only** when `DISCORD_HTTP_TRANSPORT=chromium`, rejecting symlinks, non-regular files, empty files, and files exceeding 16,384 bytes before installing mode `0400` uid/gid `10001` onto `/tmp/discord_cookies` (removing the destination on failure).
- **Pros:** Reuses the login browser's `__dcfduid`/`__sdcfduid`/`_cfuvid` if the operator explicitly opts in.
- **Cons & Hard Limitations:**
  - Extra credential/session material on disk and manual copy of `HttpOnly` cookies from DevTools.
  - **Metadata loss:** A raw `Cookie:` header string carries **no** `Expires`/`Max-Age`, `Domain`/host-only, `Path`, `Secure`, `HttpOnly`, or `Partitioned` attributes.
  - **Resurrection / cross-token bleed hazard:** Re-reading a static seed file on restart can **resurrect cookies deleted by Discord** or **bleed cookies from an old session into a newly rotated token** unless strict seed-hash and credential-generation fencing (§4.3) are enforced.
  - **`cf_clearance` uncertainty:** Because Discord's Challenge Passage lifetime, renewal, and validation rules are unknown, importing `cf_clearance` provides no guaranteed window and cannot prove why a later request succeeded or failed.

### 4.3 Cookie Store Lifecycle Invariants (Phase 2a In-Memory vs. Deferred Disk Persistence)

Phase 2a ships an **in-memory per-generation `GenerationCookieStore` / `ChromiumCookieHub` + optional one-time `DISCORD_COOKIES_FILE` startup seed** and enforces the following exact guarantees:

1. **Zero disk I/O on the synchronous status path:** In locked `wreq 0.16.5`, `wreq/src/client/layer/client.rs:333–343` invokes `CookieStore::set_cookies` **synchronously and infallibly before returning the response status** (even on HTTP 401/429!). Because `GenerationCookieStore` is purely in-memory, `set_cookies` performs no disk I/O (in-memory mutex contention and cookie parsing still run synchronously inside `wreq`'s callback).
2. **Per-generation credential + cookie isolation & terminal purge:** `ChromiumCookieHub` hooks into `Credential::reject` (while holding the slot read guard) and `Credential::rotate` (while holding the slot write guard, **before** publishing the replacement token):
   - Each credential generation owns its own `GenerationCookieStore` and its own `wreq::Client`.
   - On `401` / `4004` rejection, `on_rejected()` marks the hub terminally purged, invalidates and clears the active `GenerationCookieStore`, and drops the cached client; subsequent `set_cookies` are no-ops and `cookies()` returns `Cookies::Empty`.
   - On credential rotation (`gen N → N+1`), `on_rotated(N+1)` invalidates and clears `gen N`'s store and allocates a fresh empty `gen N+1` store **before** `Credential::rotate` publishes token `N+1`:
     - A request holding token `N+1` can never read `gen N`'s cookies.
     - A paused request holding token `N` that reaches `ChromiumCookieHub::checkout_client` after rotation is rejected as `CredentialSuperseded` before network I/O (and retried with `N+1` by `DiscordClient`), never reading or writing `gen N+1`'s jar.
     - A request that already checked out `gen N`'s `wreq::Client` before rotation (whether already on the wire or not yet written to the socket) holds only `gen N`'s invalidated `GenerationCookieStore`, so its `cookies()` calls return empty and any delayed `Set-Cookie` headers are dropped without blocking legitimate `Set-Cookie` writes or `Max-Age=0` deletions on `gen N+1`.
3. **One-time `DISCORD_COOKIES_FILE` startup seed (Option (b)):**
   - Read with file-type checks (rejecting symlinks and non-regular files) and a strict 16 KiB + 1 byte bound, parsed into a non-`Clone`, redacted `CookieSeed` (`Debug`/`Display` → `[REDACTED]`, pure ASCII validated before slicing, max 16 KiB / 64 pairs, rejecting control chars and malformed pairs without echoing input bytes), and rejected cleanly if `DISCORD_HTTP_TRANSPORT=rustls`.
   - Consumed **once** during initial `ChromiumCookieHub` construction and scoped strictly to `https://discord.com/` with `; Secure` in production (loopback origins are restricted to `#[doc(hidden)] DiscordClientConfig::for_loopback_test`). Calling `DiscordClient::with_client_profile` preserves the existing `Arc<ChromiumCookieHub>` (keeping live cookies, `Max-Age=0` deletions, generation, and terminal purge state) and **never** replays the startup seed.
   - Because Phase 2a does not persist cookies across process restarts, restarting with an unchanged `DISCORD_COOKIES_FILE` will re-seed that file; operators choosing Option (b) must update or remove the file whenever the token changes.
4. **Sensitive header & logging hygiene:**
   - `wreq::cookie::Jar` returns ordinary `HeaderValue`s (including multiple separate `cookie` headers in H2, `wreq/src/cookie/jar.rs:419–453`). `GenerationCookieStore::cookies` marks every emitted `Cookie` `HeaderValue` with `set_sensitive(true)` before returning it, and `RateLimitHeaders` never copies `Set-Cookie` into ordinary strings.
   - Operational error logs (`log_failed_response`) record only route template, numeric HTTP status, and numeric Discord error `code` — never free-form upstream JSON `message` text or body excerpts; `DiscordError::Api`'s `Display` renders only the numeric status; `DiscordClientConfig` and `DiscordClient` `Debug` render only `scheme://host[:port]` for `base`.
   - The actual locked tracing targets — `("wreq", Level::WARN)`, `("wreq_proto", Level::WARN)`, `("http2", Level::WARN)` — are added to `TRANSPORT_LOG_CAPS` in `crates/discord-reader-daemon/src/main.rs` (§8.2) with nested `RUST_LOG` unit tests.

**Deferred to a dedicated follow-up (on-disk cookie persistence):** Persisting non-session cookies to disk is deliberately deferred out of Phase 2a so it can ship with full fault-injection recovery tests. That follow-up must keep disk writes completely off `set_cookies` (serialized background writer), persist only non-session unexpired cookies tagged with `(token_fingerprint, seed_sha256)` to a fixed `0600` atomic file in `/data` (rejecting symlinks and never re-importing an unchanged seed file over newer persisted state), and test restart precedence (deleted cookie stays deleted), disk-full failures, and corrupt-file recovery.

---

## 5. Connection Behaviour, Pooling, and Retries

- **Idle pooling (`pool_max_idle_per_host(1)`, `pool_idle_timeout(90s)`):** Limits cached idle connections to one per host so steady-state traffic reuses a single HTTP/2 connection instead of opening new TCP+TLS handshakes.
  - **Caveat:** `pool_max_idle_per_host(1)` is an **idle-pool cap, not a connection semaphore**. If multiple requests arrive simultaneously on a cold pool before the first TLS+H2 handshake completes, `wreq` can open more than one concurrent connection. Phase 2a should either serialize the initial cold handshake (or test cold concurrent starts against a local H2 server to measure and bound connection count).
- **Retry policy disabled (`retry::Policy::never()`):** Locked `wreq 0.16.5` defaults to up to **2 automatic protocol NACK retries** (`wreq/src/retry.rs:189–197`). Both the spike and `ChromiumTransport` explicitly set `.retry(wreq::retry::Policy::never())` to disable that retry layer. Note the exact scope: `wreq`'s client layer (`wreq/src/client/layer/client.rs:218,826`) separately retains unstarted-request reused-connection recovery when a pooled connection closes before transmission; logical admissions (`RequestBudget` / `ClientMetrics`) remain distinct from low-level socket recovery.
- **Direct-connection proxy policy (`no_proxy()`):** Both production `RustlsTransport` and `ChromiumTransport` (as well as both spike clients) explicitly call `.no_proxy()`, disabling ambient `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` environment inheritance so credentials and cookies are never silently routed through an ambient proxy. Deployments requiring a managed outbound proxy would need explicit, vetted proxy configuration rather than implicit environment pickup.
- **Default `rustls` safety tightening:** While `rustls` remains the default transport, Phase 2a intentionally tightens both `rustls` and `chromium` identically on: `no_proxy()`, `redirect::Policy::none()`, bounded error-body collection (4 KiB on 401/429, 64 KiB on other non-2xx), a 32 MiB decoded success-body cap with strict UTF-8 validation, and redacted `info` 2xx status logging.
- **Request timeout:** Keep the existing 30 s per-attempt timeout (`client.rs`).
- **Existing upper-layer controls remain unchanged:** `DiscordClient::in_flight` coalescing, `RequestBudget` (burst 10, 15/min, 180/h, background reserves 3 / 30), `RateLimiter` (`DISCORD_MAX_CONCURRENT_REQUESTS`, default 4), and fail-closed `401` credential rejection all sit above `RestTransport`.

---

## 6. Gateway WebSocket Plan (Phase 2b — Deferred)

Phase 2a keeps `DISCORD_GATEWAY_OBSERVATION=disabled` mandatory when `DISCORD_HTTP_TRANSPORT=chromium` is active. Gateway WebSocket migration is deferred to Phase 2b:

### 6.1 Transport & Upgrade Handshake
- Enable `wreq`'s `ws` feature to open `wss://gateway.discord.gg/...` through the same BoringSSL `TlsOptions`, forced to **HTTP/1.1** (`Version::HTTP_11`, ALPN `http/1.1`).
- Use `OrigHeaderMap` to emit Chromium's Title-Case upgrade header names and order: `Host`, `Connection`, `Pragma`, `Cache-Control`, `User-Agent`, `Upgrade`, `Origin`, `Sec-WebSocket-Version`, `Accept-Encoding`, `Accept-Language`, `Sec-WebSocket-Key`.
- **`permessage-deflate` caveat:** `wreq`'s `ws` layer wraps `tokio-tungstenite`, which does **not** negotiate RFC 7692 `permessage-deflate` `[S]`. Do **not** advertise `Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits` unless an RFC 7692 RSV1 deflate codec (e.g. `yawc` / `fastwebsockets` over `wreq::Upgraded`) is integrated.

### 6.2 Transport Compression (`compress=zlib-stream`) & IDENTIFY Parity
- Update browser Gateway URL to `wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream` ([token-revocation-research.md](token-revocation-research.md) §2.2 `[L]`) with one stateful `flate2::Decompress::new(true)` context per connection, flushing on the `00 00 ff ff` trailer while enforcing `MAX_MESSAGE_BYTES` (128 MiB).
- Serialize browser IDENTIFY from a typed insertion-ordered struct (`token`, `capabilities`, `properties`, `presence`, `compress`, `client_state`, `qos_token`).
- Raise `BROWSER_CAPABILITIES` to `1_767_421` (bit 15 `CHANNEL_OBFUSCATION`) only after `AccountObservation::from_ready` skips channels carrying flag `1 << 17` and records an `inventory_errors` entry.
- Populate `qos_token` (`"CgA="`, adopting READY's derived token) and evaluate re-enabling op 40 QoS heartbeat + op 41.

### 6.3 Changes Required in `discord-api` for Phase 2b
- Generalize `gateway_session::Connector` (`crates/discord-api/src/gateway_session.rs:461`) to return a `GatewaySocket` abstraction (`Tungstenite(WebSocketStream<Io>) | Wreq(wreq::ws::WebSocket)`) and route `account_observation.rs` through the same `Connector` trait so existing `DuplexStream` tests stay unchanged.

---

## 7. Docker Build Cost, Toolchain, and Symbol Conflicts

### 7.1 Measured Docker Build Benchmark `[M]`

Measured on 2026-12-16 using `docker build --no-cache -f docker/discord-reader.Dockerfile` (base images `rust:1.98.1-bookworm` and `debian:bookworm-slim` pre-pulled) and local `cargo build --release`:

| Metric | Baseline (`rustls` only) | With `CARGO_FEATURES=chromium-transport` | Delta / Notes |
|---|---|---|---|
| **Clean Docker build wall time (`--no-cache`)** | **128 s** (2 m 08 s) | **153 s** (2 m 33 s) | **+25 s (+19.5%)** |
| — Builder `apt-get` (`cmake clang libclang-dev ninja-build`) | 0 s | 8.7 s | +8.7 s (builder stage only) |
| — Rust + BoringSSL/zstd/brotli compile (`cargo build --release`) | ~122 s | ~139 s | +17 s |
| **Runtime image size (`debian:bookworm-slim`)** | **97,763,311 B (93.2 MiB)** | **97,730,127 B (93.2 MiB)** *(Phase 1 unwired: `lto="thin"` strips unreferenced `wreq`)* | **Unproven wired delta:** unwired daemon + separate spike example cannot establish the exact wired delta; rough estimate **~+5–6 MiB** until measured after Phase 2a wires `ChromiumTransport` into `discord-reader-daemon` |
| **Stripped release binary: `discord-reader-daemon`** | **14,406,968 B (13.7 MiB)** | 14,373,784 B (unwired) | — |
| **Stripped release binary: `chromium_transport_spike`** *(separate example linking both `reqwest`/`aws-lc-sys` and `wreq`/`btls-sys`/`brotli`/`zstd`)* | — | **11,532,960 B (11.0 MiB)** | Indicative only; measure wired daemon binary in Phase 2a |

### 7.2 Toolchain, MSRV, and Container Boundaries
- **Rust MSRV:** Default build keeps workspace `rust-version = "1.88"`; enabling `--features chromium-transport` requires **Rust 1.98** (`wreq 0.16.5` / `wreq-util 0.2.1`), which matches `docker/discord-reader.Dockerfile`'s `rust:1.98.1-bookworm`.
- **Builder stage (`rust:1.98.1-bookworm`):** Already includes `gcc`, `g++`, `make`, `perl`, `nm`, `objcopy`. Compiling `btls-sys 0.5.6` adds `cmake`, `clang`, `libclang-dev` (for `bindgen`), and `ninja-build`. Phase 2a should also consider `--locked` on the final `cargo build` and tightening the `Dockerfile` condition to match `chromium-transport` explicitly rather than any non-empty `CARGO_FEATURES`.
- **Go requirement:** **Not required for `btls-sys 0.5.6`**, whose `prefix-symbols` uses `nm` + `objcopy --redefine-syms` (`btls-sys-0.5.6/build/prefix.rs:48–89`) `[L/M]`. Upgrading to `btls-sys` `main` later would require `golang-go` in the builder stage.
- **Runtime stage (`debian:bookworm-slim`):** Zero extra packages required. `ldd` on the release spike binary shows `libstdc++.so.6`, `libgcc_s.so.1`, `libm.so.6`, `libc.so.6`, and the dynamic loader; `debian:bookworm-slim` already ships `/lib/x86_64-linux-gnu/libstdc++.so.6` `[M]`.
- **Container & build-context hygiene:** `docker/discord-reader.Dockerfile` keeps `/data` and `/run/discord-reader` `0750` `reader:reader`, and `docker-compose.yaml` mounts the root filesystem `read_only: true` with `/tmp` tmpfs. When Phase 2a adds any new secret or `.dockerignore` entries, exclude `secrets/` from the Docker build context as well as Git and verify existing volume permissions on upgrade.

### 7.3 `aws-lc-sys` / `openssl-sys` Symbol Coexistence
- **Current dependency tree:** No `openssl-sys`; **`aws-lc-sys 0.45.0`** is present via `rustls`/`aws-lc-rs` `[L, Cargo.lock]`.
- **Observed prefixes `[M]`:** Local debug spike symbols contain both `aws_lc_0_45_0_EVP_PKEY_new` (from `aws-lc-sys`) and **`build_script_main_EVP_PKEY_new`** (from `btls-sys 0.5.6` with `prefix-symbols`, where `env!("CARGO_CRATE_NAME")` in `build/prefix.rs:6` expands to `build_script_main`).
- **Scope of verification:** Clean linking is verified on Linux x86_64 for these locked versions (`aws-lc-sys 0.45.0` + `btls-sys 0.5.6` with `prefix-symbols`; see `btls-sys-0.5.6/build/main.rs:663–675` for platform caveats). Never set `AWS_LC_SYS_NO_PREFIX=1`, and re-verify linking whenever updating TLS crates or adding native crypto dependencies.

---

## 8. Module Design (Phase 2a Architecture)

Preserving existing crate boundaries: `discord-api` never reads environment variables and enforces GET-only + credential redaction by construction; `discord-reader-daemon` parses env vars and selects configuration.

### 8.1 Unified Transport Boundary in `crates/discord-api`

1. **Single unified constructor & transport-preserving profile updates:**
   - `DiscordClientConfig` / `DiscordClient::from_config(...)` (`crates/discord-api/src/client.rs`) validates `TokenKind`, `ClientProfile`, `HttpTransportConfig` (`Rustls` vs `Chromium(ChromiumTransportConfig)`), and mutually exclusive origin policy (`ProductionOnly` for `DiscordClientConfig::new`, `LoopbackOnly` for `#[doc(hidden)] for_loopback_test`) **together once**, consuming any one-time `CookieSeed` at initial construction.
   - `DiscordClient::with_client_profile` (`crates/discord-api/src/client.rs:422–432`) delegates to `RestTransport::rebuild_for_profile`, re-validating profile/transport compatibility and preserving the existing `Arc<ChromiumCookieHub>` (live cookies, deletions, active generation, and terminal purge state) without silently downgrading to `Rustls` or replaying a startup seed. `DiscordClient::with_options` remains a `Rustls`-only convenience wrapper accepting `https://discord.com` or numeric loopback.
2. **Trusted, origin-scoped internal transport (no public credential-bearing backend injection):**
   - Keep `RestTransport` **`pub(crate)`** (never accept arbitrary external `Arc<dyn RestTransport>` implementations that would receive raw credentials and arbitrary URLs). `DiscordClient` remains restricted to `DiscordRequest` allowlisted GET routes under `self.base`.
3. **Prompt status + lazy streaming body (zero masking of 401/429):**
   ```rust
   pub(crate) struct TransportRequest {
       pub(crate) url: reqwest::Url, // canonical parsed URL; GET-only (no method field)
       pub(crate) authorization: SensitiveHeaderValue, // always marked sensitive
   }

   pub(crate) struct ResponseRateHeaders {
       pub(crate) remaining: Option<u32>,
       pub(crate) reset_after: Option<Duration>,
       pub(crate) retry_after: Option<Duration>,
       pub(crate) global: bool,
   }

   pub(crate) struct TransportResponse {
       pub(crate) status: u16,
       pub(crate) rate_headers: ResponseRateHeaders,
       pub(crate) body: ResponseBody, // lazy stream (reqwest::Response | wreq::Response)
   }

   pub(crate) trait RestTransport: Send + Sync {
       fn send_get<'a>(
           &'a self,
           req: TransportRequest,
       ) -> Pin<Box<dyn Future<Output = Result<TransportResponse, TransportError>> + Send + 'a>>;
   }
   ```
   - `send_get` **must** return `TransportResponse` as soon as response headers arrive:
     - **No eager body reading or decompression** before status return;
     - **No fallible conversion of unrelated response headers** into UTF-8 strings (extract only the rate-limit headers case-insensitively, preserving existing handling of malformed values, duplicates, fractional delays, `x-ratelimit-global`, `x-ratelimit-scope`, and `retry-after`; never copy `Set-Cookie` into ordinary strings);
     - **No status-to-error mapping** inside the transport (`401`/`429`/5xx return normally as `TransportResponse`);
     - **No blocking persistence I/O** before status return (§4.3);
     - **Preserve `set_sensitive(true)`** end-to-end on `Authorization` and `Cookie`; strip URIs on every `TransportError` (`without_url()` / `without_uri()`).
4. **Invariants kept inside `DiscordClient`:**
   - Request budget admission, `RateLimiter` permit acquisition & permit lifetime, fetching active authorization generation *after* waiting, `401` latch + spawned `HoldLedger` recording *before* body I/O, superseded-generation retry, early `429` cooldown application before body read, max(header, body) `retry_after`, `priority`/`path`/`query` coalescing key, cancellation cleanup (`InFlightEntry`), and overall deadline stay unchanged in `client.rs`.
5. **Bounded decoded-byte collection on ALL error paths:**
   - Replace whole-chunk copy-then-truncate in `read_error_body` and unbounded `response.text()` on non-401/429 error statuses with a streaming decoded-byte reader that caps bytes **during collection** (both for 401/429 at 4 KiB / 2 s and for other non-2xx error bodies, including compressed over-limit bodies!).
6. **Dual-backend and Chromium-specific loopback testing:**
   - **Dual-backend (`Rustls` + `Chromium`)** tests in `crates/discord-api/src/client.rs` (`mod dual_backend_parity`) and `crates/discord-api/src/transport.rs` cover: origin/profile/feature guards (including mutually exclusive `ProductionOnly` vs `LoopbackOnly`), ambient proxy isolation (`no_proxy()` subprocess tests), redirect refusal across two listeners, 401 status-line latch + persistent hold + immediate second-request refusal while the first body is still blocked behind a barrier, 429 early global cooldown probed against a concurrent listener while the 429 body is stalled + actual duplicate `Retry-After` headers + non-UTF-8 unrelated headers + independently timestamped post-cooldown arrivals, plain 64 KiB error-body collection stopping before a stalled tail, exact success-body limit & malformed UTF-8 rejection, upstream error-message/body log redaction sentinels (401/404/500), and in-flight coalescing & cancellation cleanup.
   - **Chromium-specific** tests in `dual_backend_parity` and `transport.rs` additionally cover: chunked gzip 64 KiB error-body cap before a stalled tail, 18-slot HTTP/1.1 & HTTP/2 wire header ordering + `Accept-Language` override + distinct repeated H2 cookies, all four advertised decoders (`gzip`, `deflate`, `br`, `zstd`), one-time `CookieSeed` consumption across `Max-Age=0` deletion + `with_client_profile` + 401 purge, and deterministic barrier rotation isolation (gen 0→1→2→3, pre-checkout stale rejection, delayed `Set-Cookie` drop, stale 401 superseded retry, and post-rotation cancellation). *(Existing legacy `MockDiscord` Rustls tests remain active alongside `dual_backend_parity` rather than duplicating every legacy test.)*

### 8.2 Concrete Wiring in `crates/discord-reader-daemon/src/main.rs`

- Parse `DISCORD_HTTP_TRANSPORT` (`rustls` default, `chromium` opt-in; fail startup on invalid value naming the variable).
- Startup validation when `DISCORD_HTTP_TRANSPORT=chromium`:
  1. Require `DISCORD_CLIENT_PROFILE=browser`.
  2. Require `DISCORD_GATEWAY_OBSERVATION=disabled` (until Phase 2b implements Chromium Gateway WS; prevents opening a `rustls` Gateway socket alongside a `chromium` REST transport).
  3. Fail startup with a clear error if compiled without `--features chromium-transport`.
- Parse optional `DISCORD_ACCEPT_LANGUAGE` and (if Option (b) is enabled) optional `DISCORD_COOKIES_FILE` (copied at `0400` uid `10001` in `docker/entrypoint-reader.sh`, mirroring `DISCORD_TOKEN_FILE`).
- Update `TRANSPORT_LOG_CAPS` in `main.rs:237–264` to include the actual locked framing/client targets:
  - Existing: `tungstenite`, `tokio_tungstenite`, `hyper`, `hyper_util`, `h2`, `reqwest`
  - Added: **`wreq`**, **`wreq_proto`**, **`http2`** (note: in the locked feature graph their tracing features are off and `btls`/`tokio-btls`/`wreq-rt`/`wreq-util` emit no tracing macros, but capping these three targets guarantees future feature changes cannot leak headers).
  - Add unit tests verifying nested `RUST_LOG` directives (e.g. `wreq::client=trace,http2::frame=trace`) stay capped at `WARN` and never emit synthetic credential/cookie sentinels.
- Startup logs record `http_transport = "rustls" | "chromium"` and `cookies_seeded = true | false` (never cookie names or values).

---

## 9. Zero-Token Verification Procedure

All verification below uses zero credentials and zero Discord contact:

1. **All five local/offline gates (loopback only):**
   ```sh
   env -u RUSTC_WRAPPER cargo test
   env -u RUSTC_WRAPPER cargo test --features chromium-transport
   cargo fmt --check
   env -u RUSTC_WRAPPER cargo clippy --all-targets
   env -u RUSTC_WRAPPER cargo clippy --all-targets --features chromium-transport
   ```
2. **Closed-allowlist echo comparison (optional manual check against public echo endpoints; spike disables ambient proxies via `no_proxy()`, disables redirects, refuses every non-allowlisted host, and accepts only numeric loopback `127.0.0.1`/`[::1]` in loopback tests):**
   ```sh
   # TrackMe / peet.ws schema (outputs http_version, ja4, ja4_r, peetprint_hash, akamai_fingerprint, akamai_hash, h2_priority, h2_header_names):
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport rustls peet
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport chromium peet
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport chromium --with-discord-headers peet

   # BrowserLeaks schema (outputs ja4, ja4_r, ja3n_hash, ja3n_text, akamai_text, akamai_hash):
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport rustls browserleaks
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport chromium browserleaks
   ```
   Expected contrasts:
   - `rustls` baseline: `http_version: "HTTP/1.1"`, `ja4: "t13d1011h1_61a7ad8aa9b6_0d308c48d2a3"`, `ja3n_hash: "bb37f13a85d080ea42c708e55800985d"`, empty Akamai H2 fields (`peet` omits `http2`; `browserleaks` returns `akamai_text: ""`).
   - `chromium` (`Edge148`): `http_version: "h2"`, `ja4: "t13d1516h2_8daaf6152771_d8a2da3f94cd"`, `ja3n_hash: "8e19337e7524d2573be54efb2b0784c9"`, `akamai_fingerprint: "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p"` (`52d84b11737d980aef856699f885ca86`), `h2_priority: {"depends_on":0,"exclusive":1,"weight":256}`, `h2_header_names` matching `CHROMIUM_FETCH_HEADER_ORDER` (without Discord headers or `referer` unless `--with-discord-headers` is passed).
3. **Container smoke build:**
   ```sh
   docker build -f docker/discord-reader.Dockerfile \
     --build-arg CARGO_FEATURES=chromium-transport \
     -t discord-reader:chromium-test .
   ```

---

## 10. T3 Test Protocol (Gated — Zero-Token Until Phase 2a Approved)

> **Gate:** Do **not** execute any live Discord test until Phase 2a is implemented, reviewed, verified against synthetic credentials + fake clock + loopback servers, and explicitly approved by the operator. Spend at most **one** token.

### Pre-flight (Before Minting a Token)
1. **Resolve §2.1 / §2.3 (unauthenticated echo check):** Capture `https://tls.peet.ws/api/all` (public IP stripped) from an InPrivate Edge Linux window to confirm its `User-Agent`, `Sec-CH-UA`, `Sec-CH-UA-Platform`, and `Accept-Language`. (Note: `client_profile.rs` accepts only reduced Linux Edge/Chrome UAs; resolve any Windows/extension discrepancy before proceeding. Checking whether `X-Discord-TC` appears on Discord REST calls requires inspecting an authenticated browser session during step 5, not zero-token preflight.)
2. **Refresh build number:** Confirm current `"BUILD_NUMBER"` and set `DISCORD_CLIENT_BUILD_NUMBER`.
3. **Inspect holds (do not clear blindly):** `gateway-holds` (`crates/discord-reader-daemon/src/main.rs`, `session_ledger.rs`) records a `credential_rejected` hold that gates **Gateway IDENTIFY admission**; startup only logs a warning about it and does **not** block daemon startup or REST calls after restart. Do not routinely clear safety holds — leave Gateway disabled during T3, and only clear a hold explicitly if re-enabling Gateway later with a verified fresh token.
4. **Pause all scheduled RPC callers** so no automated request fires during the quiet period.

### Token Acquisition (Aligned with `docs/token-revocation-research.md`)
5. **Fresh InPrivate Edge window on the same home IP, closed before the daemon starts.**
   - *Why closed, not kept open:* [token-revocation-research.md](token-revocation-research.md) §5 T3 specifies a closed InPrivate window; leaving a second active Edge window open independently emits traffic and alters session state, confounding observations and introducing the concurrent-use risk reported in `dpys #930`. (Note that `#930` is anecdotal and token #3 died with its window closed, so concurrent use alone does not explain every incident.)
   - Wait until the app finishes loading (past READY) before copying the token from a post-READY request's `Authorization` header into `secrets/discord_token` (`chmod 0400`), noting whether `X-Discord-TC` was present on that request, then close the InPrivate window cleanly (do **not** click Log Out).
   - **Cookies:** Under the Phase 2a Option (a) baseline, start with an empty in-memory daemon cookie jar (no unauthenticated warm-up request). If the operator explicitly chooses Option (b), copy the `discord.com` cookies from the same window into `secrets/discord_cookies` (`chmod 0400`) and pass `DISCORD_COOKIES_FILE` — noting that Phase 2a does not persist cookies to disk, the seed file must be updated or removed if the token changes, and Cloudflare's Challenge Passage lifetime and validation behavior on Discord are unknown, so imported cookies cannot prove `cf_clearance` validity or expiry.

### Controlled REST-Only Probe
6. Start `discord-reader` built with `CARGO_FEATURES=chromium-transport` and:
   - `DISCORD_CLIENT_PROFILE=browser`
   - `DISCORD_HTTP_TRANSPORT=chromium`
   - `DISCORD_GATEWAY_OBSERVATION=disabled`
   - `DISCORD_THREAD_DISCOVERY=off`
   - Matching `DISCORD_BROWSER_USER_AGENT`, `DISCORD_CLIENT_BUILD_NUMBER`, `DISCORD_CLIENT_LOCALE`, `DISCORD_CLIENT_TIMEZONE`, `DISCORD_ACCEPT_LANGUAGE`.
7. Confirm startup logs show `client_profile="browser"`, `http_transport="chromium"`, `gateway_observation="disabled"`, `cookies_seeded=false|true` — and zero credential or cookie values.
8. **Quiet period:** Wait **60 minutes** after login (matching [token-revocation-research.md](token-revocation-research.md) §5 T3) before sending the first daemon request.
9. **Two-request probe past the 3–7 s window:**
   - **Request 1:** Call `get_capabilities` (triggers `GET /users/@me` on cold identity). Because `get_capabilities` (`api.rs:635–669,2335–2355,2431–2440`) memoizes identity and can return **RPC success carrying `identity_error`** on rejection or budget refusal, verify an actual live upstream 200 by checking **both** daemon logs (`discord answered` with `route="GET /users/@me"` and `status=200`, zero 401/error) **and** a non-null `authenticated_user_id` with `identity_error: null`.
   - Wait **30 seconds** (past the 3–7 s failure window observed on tokens #4–#6).
   - **Request 2:** Call `list_guilds` (`api.rs:1443–1453`, which performs a live `GET /users/@me/guilds` read) and verify `discord answered` (`route="GET /users/@me/guilds"`, `status=200`) in daemon logs and non-error RPC output.
10. **Stop condition:** **Stop immediately on the first HTTP `401`.** (The in-process latch blocks subsequent dispatches; note it cannot recall an already-dispatched request and does not block REST after a daemon restart, so stop the container if a 401 occurs.) Do **not** retry or mint another token.
    - Keep interpretation disciplined: a single 401 (or a Devices entry) cannot by itself distinguish per-context refusal from full revocation or attribute causation to one TLS field (such as ML-DSA sigalgs).
11. **Success criterion:** Both probe requests succeed with verified live 200s, and the token survives **≥ 7 days** of low-volume REST-only traffic with zero 401s before considering Phase 2b (Gateway WebSocket) or changing the default transport.

---

## 11. Phase 2 Implementation Estimate

| Phase | Scope | Files Touched | Estimated Size |
|---|---|---|---|
| **Phase 2a (REST Transport + In-Memory Cookie Store + Daemon Wiring)** *(implemented on `sim1222/chromium-transport-spike`)* | Unified `DiscordClientConfig` (`https://discord.com` production origin lock, `no_proxy()`, `redirect::Policy::none()`); `pub(crate) trait RestTransport` (`RustlsTransport` + `ChromiumTransport`, lazy body, bounded decoded-byte error reading on all error paths, 32 MiB strict-UTF-8 success cap, `retry::Policy::never()`); per-generation `GenerationCookieStore` / `ChromiumCookieHub` with atomic rotation ordering, terminal purge, and one-time redacted `DISCORD_COOKIES_FILE` startup seed + `compose.cookies.yaml` & hardened `entrypoint-reader.sh`; `DISCORD_HTTP_TRANSPORT`, `DISCORD_ACCEPT_LANGUAGE`, `DISCORD_GATEWAY_OBSERVATION=disabled` guard, `TRANSPORT_LOG_CAPS` (`wreq`, `wreq_proto`, `http2`) + nested `RUST_LOG` tests; dual-backend loopback barrier & parity suite | `crates/discord-api/src/{transport.rs,client.rs,credential.rs,error.rs,lib.rs}`, `crates/discord-api/examples/chromium_transport_spike.rs`, `crates/discord-reader-daemon/src/main.rs`, `docker/entrypoint-reader.sh`, `docker-compose.yaml`, `compose.cookies.yaml`, `.env.example`, `docs/{chromium-transport.md,client-profile.md}` | **Implemented** (disk persistence deferred to follow-up) |
| **Phase 2b (Gateway WebSocket + `zlib-stream` + IDENTIFY Parity)** *(only after T3 REST soak ≥ 7 d)* | `GatewaySocket` abstraction over `Connector`; `WreqWsConnector` using `wreq` BoringSSL + `OrigHeaderMap`; stateful `flate2` `zlib-stream` decoder; typed insertion-ordered IDENTIFY (`capabilities: 1767421` + obfuscated channel filter, `qos_token`, op 40/41); RFC 7692 `permessage-deflate` evaluation | `crates/discord-api/src/{gateway_session.rs,account_observation.rs,gateway_protocol.rs,client_profile.rs,client.rs}` | **Medium–Large** (~700–1,000 LOC impl + tests; 1–2 sessions) |
