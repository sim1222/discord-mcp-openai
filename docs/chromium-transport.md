# Chromium-Consistent Transport Plan and Phase 1 Spike

Plan and Phase 1 spike measurements for Step 2a of [token-revocation-research.md](token-revocation-research.md). Written 2026-12-16 (UTC) on branch `sim1222/chromium-transport-spike` (from `0848338`).

No Discord token was used. No request was sent to `discord.com`, `discord.gg`, or any other Discord host. All transport measurements were taken against public TLS/HTTP2 fingerprint echo services (`https://tls.peet.ws/api/all` and `https://tls.browserleaks.com/json`) and local loopback test servers. All IP addresses are omitted.

## Labels

| Label | Meaning |
|---|---|
| **[L]** | First-party source read directly: Discord web bundle evidence already recorded in `docs/`, RFCs/WHATWG Fetch standard, or this repository's code and Cargo/Docker files. |
| **[M]** | Measured on this machine on 2026-12-16 (spike against public echo services, Docker `--no-cache` builds, local loopback tests) or captured directly from the owner's browser (`tls.peet.ws` / `tls.browserleaks.com`, IP stripped). |
| **[S]** | Third-party source: `wreq`/`wreq-util`/`btls`, `curl-impersonate`/`curl_cffi`, `impit`, `discord.py-self`, Cloudflare documentation, Chromium source conventions. |
| **[I]** | Inferred reasoning or browser behaviour not yet captured from a live logged-in Discord HAR. |

> **ToS note.** Automating a user account violates Discord's Terms of Service regardless of transport or headers. Matching the browser's transport removes the most obvious client/transport contradiction on a shared low-reputation IP, but does not make user-account automation permitted or risk-free.

---

## 0. Executive Summary

Tokens #4, #5 and #6 each died 3–7 s after the daemon's first contact with Discord — including token #6, which sent REST only (`GET /users/@me` → 200, then 6 s later `GET /users/@me/guilds` → 401) and never opened the Gateway ([token-revocation-research.md](token-revocation-research.md), "Step 1 result"). Every failing run used `rustls` (JA4 `t13d1011h1_61a7ad8aa9b6_0d308c48d2a3`), HTTP/1.1, no cookies, and no `Accept-Encoding`, while claiming Edge 159 on Linux in every header.

**Phase 1 recommendations:**

1. **Library:** **`wreq` 0.16.5 + `wreq-util` 0.2.1** (Apache-2.0, in-process Rust over BoringSSL via `btls` 0.5.6, MSRV 1.98 matching `rust:1.98.1-bookworm`). Measured against `tls.peet.ws` and `tls.browserleaks.com`, our spike matches the owner's real browser **identically** on `ja3n_hash` (`8e19337e7524d2573be54efb2b0784c9`), Akamai HTTP/2 fingerprint (`1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p`), H2 HEADERS priority (`weight=256, exclusive=1`), cipher list (15 + GREASE), extension set (16 + 2 GREASE, permuted), `X25519MLKEM768` key share, `brotli` cert compression, ALPS (`0x44cd`), and ECH GREASE (`0xfe0d`, 208 B). The **sole TLS delta** is `signature_algorithms (13)`: the owner's browser prepends GREASE + ML-DSA (`0x0904, 0x0905, 0x0906`), which is already implemented on `wreq`/`btls` `main` (targeting Rust 1.100).
2. **Cookies:** **Hybrid — Option (b) seed + Option (a) live jar.** Enable `wreq`'s cookie store for all Chromium-transport runs, and accept an optional secret file (`DISCORD_COOKIES_FILE`, same `0400` privilege-drop flow as `DISCORD_TOKEN_FILE`) seeded from the minting browser's `discord.com` cookies (`__dcfduid`, `__sdcfduid`, `__cfruid`, `_cfuvid`, `cf_clearance`) for T3, with an Option (a) live-jar fallback when no cookie file is given.
3. **Gateway WebSocket:** **Phase 2b (deferred until T3 proves REST survival ≥ 7 days).** Keep `DISCORD_GATEWAY_OBSERVATION=disabled` during T3. When Phase 2b starts, reuse `wreq`'s BoringSSL stack (`ws` feature) behind `gateway_session::Connector`, add stateful `compress=zlib-stream` inflation via `flate2`, and align IDENTIFY fields (`capabilities: 1767421`, insertion-ordered JSON, `qos_token`, op 40/41).
4. **Rollout flag:** Gate behind `DISCORD_HTTP_TRANSPORT=rustls|chromium` (default stays `rustls` until T3 passes) and an opt-in Cargo feature `chromium-transport` (default off in Phase 1; zero production change).

---

## 1. Library Choice

### 1.1 Candidate Comparison (checked 2026-12-16)

| Criterion | `wreq` 0.16.5 + `wreq-util` 0.2.1 (crates.io) | `wreq` / `wreq-util` / `btls` `main` (GitHub) | `lexiforest/curl-impersonate` v2.4.2 + `curl_cffi` v0.17.1 | `apify/impit` (0.1.0 / `master`) |
|---|---|---|---|---|
| **Runtime & language** | In-process Rust (Tokio) | In-process Rust (Tokio) | Python (`curl_cffi`) or C FFI/subprocess sidecar | In-process Rust (Tokio) |
| **TLS engine** | BoringSSL (`btls-sys` 0.5.6) | Newer BoringSSL (`btls-sys` `main`, synced 2026-12-01) | BoringSSL (patched libcurl) | Forked `rustls` 0.23.36 via `[patch.crates-io]` |
| **License** | Apache-2.0 (`btls-sys`: MIT) | Apache-2.0 (`btls-sys`: MIT) | MIT | Apache-2.0 / MIT |
| **Maintenance** | Active: `v0.16.5` (2026-11-25), `wreq-util v0.2.1` (2026-11-10), repo pushed 2026-12-15 (`1,154` stars) [S] | Active daily commits (2026-12-15) [S] | Very active: `v2.4.2` (2026-12-07), `curl_cffi v0.17.1` (2026-12-09, `7,015` stars) [S] | Active (`673` stars, pushed 2026-12-16), primarily JS/Py bindings [S] |
| **Rust MSRV** | **1.98** (matches repo's `rust:1.98.1-bookworm`) [L/S] | **1.100** (bumped in commit `6ebb3cec`, 2026-11-27) [S] | N/A (external runtime) | 1.85+ (requires patching workspace `rustls`, `reqwest`, `h2`) [S] |
| **Newest Chrome / Edge emulation** | `Chrome149` / `Edge148` (all 132–149 share `v132` TLS/H2: ML-KEM, ALPS `0x44cd`, ECH GREASE, brotli cert compression) [S/M] | `Chrome157` / `Edge148` (adds `mldsa44/65/87` + `grease_sigalgs_enabled` + `chromium-roots` `trust_anchors`) [S] | `chrome154` (macOS, ML-DSA + `trust_anchors`, H3); newest Edge is `edge101` (Win10) [S] | Chrome 131–136-era profiles; no ALPS `0x44cd`, no ECH GREASE, no brotli cert compression, no ML-DSA [S] |
| **HTTP/2 fingerprint fidelity** | Exact Akamai match + configurable `headers_stream_dependency`, `PseudoOrder`, `SettingsOrder`, `OrigHeaderMap` [M] | Same + `http2` 0.5.x | Exact Akamai match [S] | Approximate (patched `h2`) |
| **Decompression (`gzip/deflate/br/zstd`)** | Built-in features (`gzip`, `deflate`, `brotli`, `zstd`) [M] | Built-in | Built-in | Built-in |
| **Cookie jar** | Built-in (`cookies`, `cookies-psl`) [M] | Built-in | Built-in (`AsyncSession`) | Built-in |
| **WebSocket over same TLS** | Built-in (`ws` feature, HTTP/1.1 & H2 Extended CONNECT) [S] | Moved to `wreq-util` `ws` feature (`tokio-tungstenite` 0.30) [S] | Built-in (`AsyncWebSocket`, used by `discord.py-self`) [S] | None |
| **Security & ops fit** | Preserves single-binary daemon, GET-only enforcement, redacted `Token`, `read_only: true` container [L] | Requires git patches + Rust 1.100 bump until crates.io release | Adds Python/C runtime, IPC boundary, second credential-touching process or FFI surface | `[patch.crates-io]` mutates the default `rustls` path too |

### 1.2 Decision and Version-Alignment Strategy

**Selected library:** **`wreq 0.16.5` + `wreq-util 0.2.1`** for Phase 2a, with a planned one-bump upgrade to the next crates.io release of `wreq`/`wreq-util` (+ `rust:1.100-bookworm`) once published.

Why `wreq` wins over the alternatives:
- **vs. `curl-impersonate` / `curl_cffi` sidecar:** A sidecar adds a Python runtime (or custom C FFI), a second process holding or forwarding `Authorization` and `Cookie` headers, an IPC serialization layer, and a larger attack surface inside `discord-reader` — the one container explicitly isolated to hold the Discord credential (`docker/discord-reader.Dockerfile`). `wreq` delivers BoringSSL + exact Akamai H2 + header ordering + cookies + zstd/brotli decoding + WebSocket in-process in Rust under Apache-2.0.
- **vs. `apify/impit`:** `impit` patches `rustls` and `reqwest` globally via `[patch.crates-io]`, which violates keeping the `rustls` default transport untouched, and cannot emit BoringSSL-specific extensions (`0x44cd` ALPS, `0xfe0d` ECH GREASE, brotli cert compression, ML-DSA sigalgs).
- **vs. `wreq` `main` today:** `wreq` `main` requires Rust 1.100 and `[patch.crates-io]` git branches for `btls`, `http2`, and `netty`. Pinning published crates.io `0.16.5` / `0.2.1` keeps reproducible Cargo builds on our current `rust:1.98.1-bookworm` image, while matching every measured TLS and HTTP/2 field of the owner's browser **except** the 3 ML-DSA signature algorithms (`0x0904, 0x0905, 0x0906`) + sigalg GREASE.

#### Aligning Transport vs. Claims When Emulation Lags Edge 159

Chromium's TLS/H2 fingerprint did **not** change between Edge 134 and Edge 148/149, and between 149 and 159 the only wire difference observed in the owner's browser capture is the addition of ML-DSA (`0x0904, 0x0905, 0x0906`) + GREASE in `signature_algorithms (13)` (note: the owner's browser did **not** send `trust_anchors` `0xca34`, keeping the extension count at 16).

That leaves three ways to align claims (`User-Agent`, `Sec-CH-UA`, `X-Super-Properties.browser_version`) with transport:

| Option | Transport | Claimed Version | Pros | Cons / Risks |
|---|---|---|---|---|
| **A. Match minting browser (Edge 159) on `wreq 0.16.5`** *(Recommended for Phase 2a / T3)* | `wreq 0.16.5` (`Edge148` TLS + H2) | Edge 159 (or whatever the login Edge window actually sends) | Session does **not** jump browser version (`159 → 148`) across login and first REST call (avoids the dpys #930 client-info-change signal); `cf_clearance` (if imported) stays bound to the exact login `User-Agent`; `ja3n_hash` and Akamai H2 match 100% | JA4 part `c` is `d8a2da3f94cd` instead of `806a8c22fdea` (missing 3 ML-DSA sigalgs + sigalg GREASE) until `wreq` 0.16.6/0.17 ships |
| **B. Claim Edge 148 to match `wreq 0.16.5` JA4** | `wreq 0.16.5` (`Edge148` TLS + H2) | Edge 148 (`Chrome/148.0.0.0 ... Edg/148.0.0.0`, Edge 148 `Sec-CH-UA`) | TLS JA4 and HTTP claims are 100% self-consistent (`Edge 148` legitimately lacked ML-DSA) | Token minted by Edge 159 immediately jumps backward to Edge 148 on Discord's ledger, **and** invalidates any imported `cf_clearance` (UA-bound) |
| **C. Upgrade to `wreq` `main` / next crates.io release (+ Rust 1.100)** *(Phase 2 follow-up / fallback if T3 fails on Option A)* | `wreq` + `btls` `main` custom `TlsOptions` with `NEW_SIGALGS_LIST` + `grease_sigalgs_enabled(true)` and **no** `trust_anchors` | Edge 159 | **Bit-for-bit match** on JA4 `t13d1516h2_8daaf6152771_806a8c22fdea`, JA3N, Akamai H2, **and** Edge 159 claims | Requires Rust 1.100 image + `golang-go` in builder stage (for `btls-sys` `main` `prefix-symbols`); wait for crates.io release or pin vetted git revs |

**Recommendation:** Use **Option A** for Phase 2a (keeps `User-Agent`, `Sec-CH-UA`, `X-Super-Properties`, and imported cookies aligned with the minting browser, while closing every major mismatch: `rustls → BoringSSL`, `HTTP/1.1 → H2`, missing `Accept-Encoding → gzip/deflate/br/zstd`, missing cookies → browser jar). If `wreq` 0.16.6/0.17 + Rust 1.100 publishes before T3 — or if T3 still hits a 401 pointing specifically at the ML-DSA JA4 suffix — switch directly to **Option C** by updating the `TlsOptions` builder in `ChromiumTransport` without changing any trait or daemon wiring.

---

## 2. Measured Fingerprints: Owner's Browser vs. Spike vs. `rustls`

### 2.1 Critical Finding on the Owner's Browser Capture (Pre-T3 Check Required)

The coordinator supplied a real browser capture from the owner against `https://tls.peet.ws/api/all` and `https://tls.browserleaks.com/json` (IP stripped). One anomaly must be resolved before T3:

- **Transport stack:** Modern 2026 Chromium/BoringSSL (`X25519MLKEM768`, ALPS `0x44cd`, ECH GREASE `0xfe0d`, ML-DSA `0x0904–0x0906` + GREASE in `signature_algorithms`, Akamai H2 `1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p`).
- **Headers in that capture:** `User-Agent` / `Sec-CH-UA` / `Sec-CH-UA-Platform` claimed **Chrome 113 on Windows** (`Mozilla/5.0 (Windows NT 10.0; WOW64; x64) ... Chrome/113.0.5666.197 ...`), with `Accept-Language: ja,en-US;q=0.9,en;q=0.8`.
- **Likely cause [I]:** Either a User-Agent-spoofing extension / privacy setting is active in that browser profile, or the capture came from a different browser/profile than the InPrivate Edge 159 Linux window used to mint tokens #3–#6.
- **Action required before T3:** Confirm in DevTools Network tab (or by opening `https://tls.peet.ws/api/all` in the **exact** Edge window/profile used for Discord login) whether the Discord login window sends:
  1. real **Edge 159 on Linux** headers (`Edg/159.0.0.0`, `"Microsoft Edge";v="159"`, `"Linux"`), or
  2. the spoofed **Chrome 113 on Windows** headers.
  The daemon's `DISCORD_BROWSER_USER_AGENT` and `Sec-CH-UA*` **must** match whichever headers the login window actually sends to `discord.com`. Also note `Accept-Language: ja,en-US;q=0.9,en;q=0.8`: the daemon's current `client_profile.rs` sends bare `ja` when `DISCORD_CLIENT_LOCALE=ja`, so Phase 2a should add an optional `DISCORD_ACCEPT_LANGUAGE` override.

### 2.2 Side-by-Side Measured Comparison `[M]`

All spike measurements below were produced on 2026-12-16 by running:

```sh
env -u RUSTC_WRAPPER cargo run -q -p discord-api --features chromium-transport \
  --example chromium_transport_spike -- --transport <rustls|chromium> \
  [--with-discord-headers] https://tls.peet.ws/api/all
```

(and identically against `https://tls.browserleaks.com/json`).

| Dimension | Owner's Real Browser `[M]` | Spike: `wreq 0.16.5` (`Edge148` + custom H2/headers) `[M]` | Current Daemon: `rustls` (`reqwest 0.13.5`) `[M]` | Target: `wreq`/`btls` `main` (Option C) `[S/I]` |
|---|---|---|---|---|
| **HTTP version** | `h2` | **`h2`** (match) | `HTTP/1.1` | `h2` |
| **JA4** | `t13d1516h2_8daaf6152771_806a8c22fdea` | `t13d1516h2_8daaf6152771_d8a2da3f94cd` *(only part `c` differs: sigalgs)* | `t13d1011h1_61a7ad8aa9b6_0d308c48d2a3` | `t13d1516h2_8daaf6152771_806a8c22fdea` (exact) |
| **JA4 ciphers (15)** | `002f,0035,009c,009d,1301,1302,1303,c013,c014,c02b,c02c,c02f,c030,cca8,cca9` (`8daaf6152771`) | **Identical** (`8daaf6152771`) + GREASE | 10 ciphers (`61a7ad8aa9b6`), no GREASE | Identical |
| **JA4 extensions (16 non-GREASE)** | `0,5,10,11,13,16,18,23,27,35,43,45,51,17613,65037,65281` (+ 2 GREASE, permuted) | **Identical** (+ 2 GREASE, permuted) | 11 extensions (`0,5,10,11,13,16,23,35,43,45,51`), no GREASE | Identical (omit `trust_anchors`) |
| **`signature_algorithms (13)`** | GREASE, `0904,0905,0906` (ML-DSA), `0403,0804,0401,0503,0805,0501,0806,0601` (11 + GREASE) | `0403,0804,0401,0503,0805,0501,0806,0601` (**delta:** no ML-DSA, no sigalg GREASE) | 13 sigalgs (`0503,0403,...,0904,0905,0906`), no GREASE | Identical (`NEW_SIGALGS_LIST` + `grease_sigalgs_enabled`) |
| **`ja3n_hash`** | `8e19337e7524d2573be54efb2b0784c9` | **`8e19337e7524d2573be54efb2b0784c9`** (exact) | `bb37f13a85d080ea42c708e55800985d` | `8e19337e7524d2573be54efb2b0784c9` (exact) |
| **`ja3n_text`** | `771,4865-4866-4867-49195-49199-49196-49200-52393-52392-49171-49172-156-157-47-53,0-5-10-11-13-16-18-23-27-35-43-45-51-17613-65037-65281,4588-29-23-24,0` | **Identical** | `771,4866-...-255,0-5-10-11-13-16-23-35-43-45-51,29-23-24-4588,0` | Identical |
| **`supported_groups`** | GREASE, `X25519MLKEM768 (4588)`, `X25519 (29)`, `P-256 (23)`, `P-384 (24)` | **Identical** | `29, 23, 24, 4588` (no GREASE) | Identical |
| **`key_share`** | GREASE, `X25519MLKEM768 (4588)`, `X25519 (29)` | **Identical** | `4588`, `29` (no GREASE) | Identical |
| **`compress_certificate (27)`** | `brotli (2)` | **`brotli (2)`** (exact) | absent | `brotli (2)` |
| **`application_settings` (`17613` / `0x44cd`)** | `["h2"]` (new ALPS codepoint) | **`["h2"]`** (exact) | absent | `["h2"]` |
| **ECH GREASE (`65037` / `0xfe0d`)** | outer (0), HKDF-SHA256, AES-128-GCM, payload 208 B | **Identical** (outer (0), HKDF-SHA256, AES-128-GCM, payload 208 B) | absent | Identical |
| **Akamai H2 fingerprint** | `1:65536;2:0;4:6291456;6:262144\|15663105\|0\|m,a,s,p` | **Identical** | none (HTTP/1.1) | Identical |
| **Akamai H2 hash** | `52d84b11737d980aef856699f885ca86` | **`52d84b11737d980aef856699f885ca86`** (exact) | none | Identical |
| **H2 HEADERS priority** | `weight=256, depends_on=0, exclusive=1` | **`weight=256, depends_on=0, exclusive=1`** (exact; overridden from `wreq-util`'s default `219→220` to `255→256`) | none | Identical |
| **`peetprint_hash`** | `8f568b2a409b82d0ec24cb84bf3bc3fc` | `1d4ffe9b0e34acac0bd883fa7f79d7b5` *(differs due to sigalgs)* | `b9f01584996d204214bf43ce84538b6a` | Expected match |

### 2.3 Slot for Confirmed InPrivate Edge 159 Linux Capture

Once the operator captures `https://tls.peet.ws/api/all` (IP stripped) from the **exact** Edge 159 Linux window used to log into Discord, record it here to resolve §2.1:

- **Capture date:** _pending operator capture_
- **`user_agent` / `sec-ch-ua` / `sec-ch-ua-platform`:** _pending_
- **`accept-language`:** _pending_
- **`ja4` / `ja4_r`:** _pending_
- **`akamai_fingerprint`:** _pending_
- **Delta vs. §2.2:** _pending_

---

## 3. REST Request Headers (Set, Values, and Wire Order)

Discord's web client issues REST calls via `superagent` (`XMLHttpRequest`) to `https://discord.com/api/v9/...` from page origin `https://discord.com` ([client-profile-evidence.md](client-profile-evidence.md) §2.4, [web-client-request-behavior.md](web-client-request-behavior.md) §6).

### 3.1 Wire Order Over HTTP/2

In HTTP/2, pseudo-headers precede all regular headers and all header names are lowercase `[L, RFC 9113]`. Pseudo-header order is `:method`, `:authority`, `:scheme`, `:path` (`m,a,s,p`), verified in the owner's browser capture `[M]`.

For regular headers, Chromium's `HttpRequestHeaders` preserves insertion order across Blink (`sec-ch-ua*`, JS-supplied headers, `user-agent`, `accept`), Network Service (`sec-fetch-*`, `referer`, `accept-encoding`, `accept-language`, `cookie`), and HTTP/2 framing (`priority`) `[S/I]`. The non-app subset (`sec-ch-ua* → user-agent → accept → sec-fetch-* → accept-encoding → accept-language → priority`) matches the owner's measured navigation capture `[M]`; the exact placement of JS-supplied `authorization` / `x-*` headers relative to `user-agent` and `referer` on an XHR is `[I]` until confirmed by a logged-in HAR.

| # | Header (wire name) | Value (Edge 159 Linux / `ja` / `Asia/Tokyo`) | Source / Label |
|---|---|---|---|
| 1 | `sec-ch-ua` | `"Microsoft Edge";v="159", "Not/A)Brand";v="8", "Chromium";v="159"` (derived from UA major via Chromium GREASE algorithm) | `[L]` header, `[I]` derived value ([client-profile.md](client-profile.md)) |
| 2 | `sec-ch-ua-mobile` | `?0` | `[L]` Microsoft docs / `[M]` owner capture |
| 3 | `sec-ch-ua-platform` | `"Linux"` (must match login browser platform) | `[I]` ([client-profile-evidence.md](client-profile-evidence.md) §4.4) |
| 4 | `authorization` | `<raw user token>` (marked sensitive, never logged) | `[L]` web bundle `web@3105973` |
| 5 | `x-super-properties` | base64(JSON of 20 keys in web-client insertion order, `browser:"Edge"`, `client_build_number:<current>`) | `[L]` `web@329900–332900` |
| 6 | `x-discord-locale` | `ja` (configured `DISCORD_CLIENT_LOCALE`) | `[L]` `web@3105973` |
| 7 | `x-discord-timezone` | `Asia/Tokyo` (configured `DISCORD_CLIENT_TIMEZONE`) | `[L]` `web@3105973` |
| 8 | `x-debug-options` | `bugReporterEnabled` | `[L]` `web@12051498`, `[S]` djs |
| 9 | `user-agent` | `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0` | `[L]` Edge feed / `[S]` Linux segment |
| 10 | `accept` | `*/*` | `[S]` dpys/djs, `[I]` XHR default |
| 11 | `sec-fetch-site` | `same-origin` | `[L]` Fetch metadata / `[S]` dpys |
| 12 | `sec-fetch-mode` | `cors` | `[L]` Fetch metadata / `[S]` dpys |
| 13 | `sec-fetch-dest` | `empty` | `[L]` Fetch metadata / `[S]` dpys |
| 14 | `referer` | `https://discord.com/channels/@me` *(constant approximation; real browser tracks navigated route)* | `[S]` dpys/djs, `[I]` constant vs current URL |
| 15 | `accept-encoding` | `gzip, deflate, br, zstd` *(transparently decoded by `wreq`'s `gzip`, `deflate`, `brotli`, `zstd` features)* | `[M]` owner capture & spike verified |
| 16 | `accept-language` | `ja,en-US;q=0.9,en;q=0.8` *(add optional `DISCORD_ACCEPT_LANGUAGE` override; default falls back to existing locale rule)* | `[M]` owner capture; `[I]` browser language list |
| 17 | `cookie` | Injected by `wreq` cookie jar when cookies exist for `discord.com` (never logged) | `[L]` RFC 6265 / `[M]` spike verified |
| 18 | `priority` | `u=1, i` *(Chromium default for `fetch()`/XHR; navigation uses `u=0, i` as seen in owner's capture)* | `[S]` djs / Chromium `net/http`, `[I]` uncaptured on Discord XHR |

### 3.2 Deliberately Omitted or Conditional Headers

- **`origin`:** **Omitted on same-origin GET** `[L, WHATWG Fetch standard]`. The daemon is GET-only by construction and targets `https://discord.com/api/v9/...` from `https://discord.com`.
- **`upgrade-insecure-requests` / `sec-fetch-user`:** Navigation-only; **omitted** on XHR/fetch `[L]`. (`wreq-util`'s built-in `headers(true)` emits navigation headers, so the spike sets `.headers(false)` and supplies the XHR header set + `OrigHeaderMap` explicitly `[M]`.)
- **`x-discord-tc: sl-v1`:** Sent only for accounts bucketed into `2026-12-super-lettuce` / `2026-12-mega-lettuce` ([web-client-request-behavior.md](web-client-request-behavior.md) §6 `[L]`). Do **not** send unless the operator confirms it in DevTools; if confirmed, add an optional `DISCORD_CLIENT_TC` override in Phase 2a.
- **`x-installation-id`:** Sent by the web client once known from `GET /api/v9/experiments` or localStorage `[L]`. Omitted unless captured or populated by a warm-up call.
- **`x-super-properties` `client_heartbeat_session_id` rotation:** Currently generated once per process (`client_profile.rs`). Rotating it every 30 minutes per request is a small, clean Phase 2a improvement `[S]`.

### 3.3 Wire Order Verified in Spike `[M]`

Captured from `tls.peet.ws/api/all` (`http2.sent_frames[HEADERS].headers`) on our `wreq` spike:

```text
:method: GET
:authority: tls.peet.ws
:scheme: https
:path: /api/all
sec-ch-ua: "Chromium";v="148", "Microsoft Edge";v="148", "Not/A)Brand";v="99"
sec-ch-ua-mobile: ?0
sec-ch-ua-platform: "Linux"
x-super-properties: <base64>
x-discord-locale: ja
x-discord-timezone: Asia/Tokyo
x-debug-options: bugReporterEnabled
user-agent: Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0
accept: */*
sec-fetch-site: same-origin
sec-fetch-mode: cors
sec-fetch-dest: empty
referer: https://discord.com/channels/@me
accept-encoding: gzip, deflate, br, zstd
accept-language: ja,en-US;q=0.9,en;q=0.8
priority: u=1, i
```

---

## 4. Cookies

### 4.1 Cookie Inventory for `discord.com`

| Cookie | Set by | Attributes / Lifetime | Role & Relevance Here | Label |
|---|---|---|---|---|
| `__dcfduid` | Discord / Cloudflare on first page or API response (e.g. `GET /login`, `GET /app`) | `HttpOnly; Secure; SameSite=Lax`, ~5 years | Long-lived Discord device/client identifier tied to the browser profile | `[L]` (`token-revocation-research.md` §2.1) / `[S]` |
| `__sdcfduid` | Set alongside `__dcfduid` | `HttpOnly; Secure; SameSite=Lax`, ~5 years | Signed companion to `__dcfduid` | `[L]` / `[S]` |
| `__cfruid` | Cloudflare edge on responses | `HttpOnly; Secure; SameSite=None`, session / short-lived | Cloudflare legacy rate-limiting user ID | `[S]` Cloudflare docs |
| `_cfuvid` | Cloudflare WAF / Rate Limiting Rules | `HttpOnly; Secure; SameSite=None`, session | Cloudflare unique visitor ID (`cf.unique_visitor_id`) used to separate individual clients sharing a NAT / shared IP — directly relevant on a low-reputation residential-proxy IP | `[S]` Cloudflare docs |
| `cf_clearance` | Cloudflare Managed Challenge / Turnstile / JS detection after passing a challenge | `HttpOnly; Secure; SameSite=None; Partitioned`, typically 15–45 min (default 30 min) | Proof of passed Cloudflare challenge; **bound to IP + User-Agent + TLS fingerprint** | `[S]` Cloudflare docs |
| `locale` | Discord web app JS | Non-HttpOnly, persistent | UI locale preference (minor; optional) | `[I]` |

Cookie scoping `[L, RFC 6265]`: cookies scoped to `discord.com` are sent only to `discord.com` REST requests and are **never** sent to `gateway.discord.gg` (separate registrable domain).

### 4.2 Options Compared

#### Option (a): Daemon-Managed Cookie Jar (+ Optional Warm-Up)
- Enable `wreq`'s `CookieStore`, starting empty (or reloaded from daemon-local storage across restarts).
- Optionally issue a browser-like unauthenticated warm-up (`GET https://discord.com/app` or `/login`, and optionally `GET /api/v9/experiments?with_guild_experiments=true` to also obtain `installation_id`) before the first authorized `/api/v9/*` call.
- **Pros:** Zero extra secret files for the operator; self-healing if cookies rotate via `Set-Cookie`; mirrors `discord.py-self`'s `AsyncSession` flow.
- **Cons:** Mints a **new** `__dcfduid` / `__sdcfduid` distinct from the browser that performed `POST /auth/login` — so Discord still sees a fresh token immediately move to a different device cookie jar on the first API call `[I]`. Cannot solve an interactive Turnstile challenge to obtain `cf_clearance` if Cloudflare challenges this low-reputation IP.

#### Option (b): Import Minting Browser's Cookies from a Secret File
- Operator exports the `discord.com` cookies from the login browser into a secret file next to `discord_token` (e.g. `DISCORD_COOKIES_FILE=/run/secrets/discord_cookies`, copied in `entrypoint-reader.sh` with `0400` uid `10001` just like `DISCORD_TOKEN_FILE`).
- Format: simple `Cookie:` header string (`__dcfduid=...; __sdcfduid=...; __cfruid=...; _cfuvid=...; cf_clearance=...`) or Netscape/JSON subset, parsed into a redacted `CookieSeed` type and loaded into `wreq`'s `CookieStore` for `https://discord.com`.
- **Pros:** The daemon **continues the exact browser device identity** (`__dcfduid`, `__sdcfduid`, `_cfuvid`, plus initial `cf_clearance` if issued) that logged in — eliminating the "new cookie jar 6 s after login" signal `[I]`.
- **Cons:**
  - Extra operator step when minting a token; because `__dcfduid`, `__sdcfduid`, and `cf_clearance` are `HttpOnly`, they must be copied from DevTools **Network → Request Headers → `cookie:`** (or **Application → Cookies**), not `document.cookie`.
  - **`cf_clearance` binding and expiry:** Cloudflare binds `cf_clearance` to exact IP + `User-Agent` + TLS fingerprint and expires it in ~15–45 min `[S]`. If the daemon's `User-Agent` or TLS disagrees with the minting browser, `cf_clearance` is rejected immediately; after 30–45 min it expires regardless, at which point continued survival relies on `__dcfduid`/`__sdcfduid`/`_cfuvid` + BoringSSL TLS + `Set-Cookie` refreshes.

### 4.3 Recommendation: Hybrid — Option (b) Seed + Option (a) Live Jar

1. **Always run a live cookie jar** (`wreq::cookie::Jar` / custom `CookieStore` wrapper) under `DISCORD_HTTP_TRANSPORT=chromium` so every `Set-Cookie` response from `discord.com` updates the jar automatically.
2. **Pre-seed from `DISCORD_COOKIES_FILE` when configured (required for T3).** This gives T3 the strongest possible continuity with the minting browser (`__dcfduid`, `__sdcfduid`, `__cfruid`, `_cfuvid`, initial `cf_clearance`) with no unauthenticated `/login` warm-up needed.
3. **Fallback when `DISCORD_COOKIES_FILE` is unset:** Allow an opt-in startup warm-up (`GET https://discord.com/app`, no `Authorization` header) only when the jar is empty, so `__dcfduid`/`__sdcfduid`/`_cfuvid` are populated before the first authenticated call.
4. **Persistence & secret hygiene:**
   - Persist updated non-expired `discord.com` cookies across daemon restarts in a `0600`-mode file under `/data` (e.g. `/data/cookies.json`, owned `10001:10001`) keyed by `token_fingerprint`, **or** a dedicated SQLite table that is excluded from debug/RPC outputs and cleared automatically when `token_fingerprint` changes (a new token never inherits an old session's cookies!).
   - Wrap cookie values in a redacted type (`Debug`/`Display` prints `[REDACTED]`).
   - Never log `Cookie` or `Set-Cookie` headers; add `("wreq", Level::WARN)`, `("wreq_proto", Level::WARN)`, and `("btls", Level::WARN)` to `TRANSPORT_LOG_CAPS` in `crates/discord-reader-daemon/src/main.rs` so no `RUST_LOG=trace` directive can dump wire headers.

---

## 5. Connection Behaviour

A real browser tab maintains **one** HTTP/2 connection to `discord.com` and multiplexes concurrent XHRs as H2 streams over it `[I]`. Under `reqwest` HTTP/1.1, up to `DISCORD_MAX_CONCURRENT_REQUESTS` (default 4) parallel TCP+TLS connections could open simultaneously.

`ChromiumTransport` configures `wreq::Client` to match a single browser tab:

- **Single pooled H2 connection:** `pool_max_idle_per_host(1)` (already set in the spike). Because HTTP/2 multiplexes concurrent streams on a single connection, all requests admitted by `RateLimiter` share one TCP+TLS+H2 session — zero parallel TLS handshake storms.
- **Idle timeout:** `pool_idle_timeout(Duration::from_secs(90))`. Chromium keeps idle H2 sockets up to ~300 s, while Cloudflare edge typically closes idle connections around 60–100 s `[S/I]`; 90 s avoids stale half-open resets while keeping one persistent connection during active bursts.
- **Request timeout:** Keep the existing 30 s per-attempt timeout (`timeout(Duration::from_secs(30))`), matching `client.rs:789`.
- **Existing traffic controls remain unchanged above the transport trait:**
  - `DiscordClient::in_flight` coalesces identical concurrent requests (same priority, path, query) into a single wire request.
  - `RequestBudget` caps every caller at burst 10, 15/min, 180/h (with background reserves 3 burst / 30 hourly).
  - `RateLimiter` enforces concurrency cap (`DISCORD_MAX_CONCURRENT_REQUESTS`, default 4) and respects per-bucket and global `429` cooldowns.
  - Fail-closed `Credential` halts all requests immediately on HTTP `401` before reading the response body.

---

## 6. Gateway WebSocket Plan (Phase 2b — Deferred Until After T3)

Do **not** implement Gateway WebSocket changes in Phase 2a: Token #6 proved REST alone revokes tokens, and T3 runs with `DISCORD_GATEWAY_OBSERVATION=disabled`. Once T3 survives ≥ 7 days on REST-only, Phase 2b brings the Gateway onto the same Chromium stack:

### 6.1 Transport & Upgrade Handshake
- Enable `wreq`'s `ws` feature (in `0.16.5`, or `wreq-util`'s `ws` feature after upgrading) to open `wss://gateway.discord.gg/...` through the **same `TlsOptions`** (BoringSSL) forced to **HTTP/1.1** (`Version::HTTP_11`, ALPN `http/1.1` → JA4 `t13d1516h1_8daaf6152771_...` instead of `rustls` `t13d101000_61a7ad8aa9b6_0d308c48d2a3`).
- Use `OrigHeaderMap` to emit Chromium's exact Title-Case upgrade header names and order:
  `Host`, `Connection`, `Pragma`, `Cache-Control`, `User-Agent`, `Upgrade`, `Origin`, `Sec-WebSocket-Version`, `Accept-Encoding`, `Accept-Language`, `Sec-WebSocket-Key` (and `Sec-WebSocket-Extensions` only if RFC 7692 is negotiated — see below).
- **Important `permessage-deflate` caveat:** `wreq`'s `ws` layer wraps `tokio-tungstenite`, which does **not** negotiate RFC 7692 `permessage-deflate` frame compression `[S]`. We must **not** advertise `Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits` unless the WS framer actually inflates RSV1-compressed frames (otherwise Discord may negotiate it and send frames tungstenite rejects). Phase 2b can either omit `permessage-deflate` initially (documenting it as a residual WS mismatch) or plug a thin RFC 7692 deflate adapter (e.g. `yawc` / `fastwebsockets` over `wreq::Upgraded`) if needed.

### 6.2 Transport Compression (`compress=zlib-stream`)
- Update browser Gateway URL to `wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream` ([token-revocation-research.md](token-revocation-research.md) §2.2 `[L]`).
- Maintain one stateful `flate2::Decompress::new(true)` context per Gateway connection (`flate2` is already in the dependency tree via `wreq-util`), buffering binary chunks until the 4-byte Z_SYNC_FLUSH trailer `00 00 ff ff`, then inflating with a strict `MAX_MESSAGE_BYTES` (128 MiB) ceiling to preserve the existing memory-exhaustion bound (`gateway_session.rs:489`).

### 6.3 IDENTIFY & Heartbeat Alignment (§2.3 / §2.5 of Research Doc)
- Serialize browser IDENTIFY from a typed struct (`serde::Serialize`) in the web client's exact key order: `token`, `capabilities`, `properties`, `presence`, `compress`, `client_state`, `qos_token` (replacing alphabetical `serde_json::json!` ordering).
- Set `BROWSER_CAPABILITIES = 1_767_421` (adds bit 15 `CHANNEL_OBFUSCATION`) **after** updating `AccountObservation::from_ready` to skip channels carrying flag `1 << 17` and record an `inventory_errors` entry ([client-profile.md](client-profile.md)).
- Populate `qos_token` (`"CgA="` on fresh IDENTIFY, adopting READY's derived `qos_token` if present) and `installation_id` (if known).
- Re-enable op 40 QoS heartbeat + op 41 (`Update Time Spent Session ID`) once `qos_token` is sent.

### 6.4 Changes Required in `discord-api` for Phase 2b
- `gateway_session::Connector` (`crates/discord-api/src/gateway_session.rs:461`) already abstracts opening a Gateway socket, but hardcodes `WebSocketStream<Self::Io>` from `tokio_tungstenite`. Generalize it to return a small `GatewaySocket` trait (or enum `Tungstenite(WebSocketStream<Io>) | Wreq(wreq::ws::WebSocket)`) with `send_text`, `next_frame`, and `close`.
- Route `account_observation.rs` (one-shot `on_demand`) through the same `Connector` trait instead of calling `tokio_tungstenite::connect_async_with_config` directly.
- Existing `tokio::io::DuplexStream` unit tests in `gateway_session.rs`, `account_observation.rs`, and `gateway_protocol.rs` stay unchanged behind the `Tungstenite` variant.

---

## 7. Docker Build Cost and Symbol Conflicts

### 7.1 Measured Docker Build Benchmark `[M]`

Measured on 2026-12-16 using `docker build --no-cache -f docker/discord-reader.Dockerfile` (after pulling `rust:1.98.1-bookworm` and `debian:bookworm-slim`) and local `cargo build --release`:

| Metric | Baseline (`rustls` only) | With `CARGO_FEATURES=chromium-transport` | Delta |
|---|---|---|---|
| **Clean Docker build wall time (`--no-cache`)** | **128 s** (2 m 08 s) | **153 s** (2 m 33 s) | **+25 s (+19.5%)** |
| — Builder `apt-get` (`cmake clang libclang-dev ninja-build`) | 0 s | 8.7 s | +8.7 s |
| — Rust + BoringSSL/zstd/brotli compile (`cargo build --release`) | ~122 s | ~139 s | +17 s |
| **Runtime image size (`debian:bookworm-slim`)** | **97,763,311 B (93.2 MiB)** | **97,730,127 B (93.2 MiB)** *(Phase 1 unwired: `lto="thin"` strips unreferenced `wreq`)* | **~0 MiB unwired**; **~+5–6 MiB (~99 MiB, +6%) projected once wired in Phase 2a** |
| **Stripped release binary: `discord-reader-daemon`** | **14,406,968 B (13.7 MiB)** | 14,373,784 B (unwired) | — |
| **Stripped release binary: `chromium_transport_spike`** *(un-dead-stripped: links both `reqwest`/`aws-lc-sys` AND `wreq`/`btls-sys`/`brotli`/`zstd`)* | — | **11,532,960 B (11.0 MiB)** | Confirms BoringSSL + `wreq` + codecs add only ~5–6 MiB after LTO+strip |

### 7.2 Toolchain and Runtime Dependencies
- **Builder stage (`rust:1.98.1-bookworm`):** Already includes `gcc`, `g++`, `make`, `perl`, `nm`, `objcopy`. Compiling `btls-sys 0.5.6` adds only `cmake`, `clang`, `libclang-dev` (for `bindgen`), and `ninja-build` (`~8.7 s` apt install, builder stage only).
- **Go requirement:** **Not required for `btls-sys 0.5.6`**, whose `prefix-symbols` feature renames C symbols via `nm` + `objcopy --redefine-syms` `[L/M]`. Note: **`btls-sys` `main`** (future `0.6` / Option C) switched `prefix-symbols` to `go run ./util/pregenerate`, so upgrading to Option C will require adding `golang-go` to the builder stage only.
- **Runtime stage (`debian:bookworm-slim`):** **Zero extra packages required.** `ldd` on the un-dead-stripped `chromium_transport_spike` release binary shows `libstdc++.so.6`, `libgcc_s.so.1`, `libm.so.6`, `libc.so.6` (`btls-sys` links BoringSSL C++ code dynamically to `libstdc++.so.6`, which `debian:bookworm-slim` already ships at `/lib/x86_64-linux-gnu/libstdc++.so.6` `[M]`). Keep this in mind if anyone ever considers `scratch` or `distroless/static`.

### 7.3 `aws-lc-sys` / `openssl-sys` Symbol Conflicts
- **Current dependency tree:** The workspace has **no `openssl-sys`**, but **does** link **`aws-lc-sys`** (via `rustls` / `aws-lc-rs`, a BoringSSL fork!) `[L, Cargo.lock]`.
- **Conflict mitigation:**
  1. `aws-lc-sys` namespaces its own C symbols by default (`aws_lc_0_xx_y_*`). Never set `AWS_LC_SYS_NO_PREFIX=1`.
  2. `wreq` is built with `features = ["prefix-symbols"]`, which causes `btls-sys` to prefix every exported BoringSSL symbol (`btls_sys_*`). This guarantees no symbol collision with either `aws-lc-sys` or any future `openssl-sys` dependency.
- **Verified `[M]`:** Both `cargo test --features chromium-transport` (debug) and `cargo build --release --features chromium-transport --example chromium_transport_spike` (thin LTO + strip) and the full `docker/discord-reader.Dockerfile` release build compiled and linked both `aws-lc-sys` and `btls-sys` in the same binary with zero linker errors.

---

## 8. Module Design (Phase 2a Architecture)

Following the workspace boundaries (`discord-api` never reads environment variables, enforces GET-only and credential redaction by construction; `discord-reader-daemon` parses env vars and wires concrete implementations):

### 8.1 Trait Boundary in `crates/discord-api/src/transport.rs`

```rust
/// A read-only GET request handed to the HTTP transport.
/// No HTTP method field exists: GET-only is preserved by construction.
pub struct TransportRequest {
    pub url: String,
    pub query: Vec<(String, String)>,
    pub authorization: SensitiveHeaderValue, // redacted Debug/Display
}

pub struct TransportResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>, // lower-case names for rate-limit parsing
    pub body: ResponseBody,             // supports bounded read_error_body + full text()
}

pub trait RestTransport: Send + Sync {
    fn send_get<'a>(
        &'a self,
        request: TransportRequest,
    ) -> Pin<Box<dyn Future<Output = Result<TransportResponse, TransportError>> + Send + 'a>>;
}
```

- **`RustlsTransport`** (always compiled, default): wraps the existing `reqwest::Client` built from `&ClientProfile`. Byte-for-byte identical to today's `http_client(&profile)`.
- **`ChromiumTransport`** (`#[cfg(feature = "chromium-transport")]`): wraps `wreq::Client` + `CookieStore`, built from `&ClientProfile` + `ChromiumTransportConfig` (`accept_language_override`, optional `CookieSeed`, optional `x_discord_tc`).
  - Sets `TlsOptions` + `Http2Options` (including `headers_stream_dependency` weight `255→256`) from `wreq_util::Emulation` (`Profile::Edge148`, `Platform::Linux`, `headers(false)`).
  - Sets `HeaderMap` + `OrigHeaderMap` in exact `CHROMIUM_FETCH_HEADER_ORDER` (§3.1).
  - Applies `authorization` per request (marked sensitive), preserving `authorization` in its wire slot via `OrigHeaderMap`.
  - Updates/persists cookies via the `CookieStore` callback without exposing cookie values in errors or logs.
- **`DiscordClient`** holds `transport: Arc<dyn RestTransport>` instead of `http: reqwest::Client`.
  - `DiscordClient::with_options(...)` defaults to `Arc::new(RustlsTransport::new(&profile)?)`.
  - `DiscordClient::with_transport(self, transport: Arc<dyn RestTransport>) -> Self` allows the daemon (and unit tests) to inject `ChromiumTransport` or a mock transport.
  - All rate limiting, request budgeting, in-flight coalescing, `401` credential rejection, `429` parsing, and hold recording in `client.rs` stay in one place and work identically over either transport.

### 8.2 Concrete Wiring in `crates/discord-reader-daemon/src/main.rs`

- Parse `DISCORD_HTTP_TRANSPORT` via `HttpTransportKind::from_env_value(...)` (default `rustls`; fail startup on invalid value naming the variable).
- Validation rules:
  - `DISCORD_HTTP_TRANSPORT=chromium` requires `DISCORD_CLIENT_PROFILE=browser` (combining BoringSSL Chrome emulation with `reader` UA would be contradictory).
  - `DISCORD_HTTP_TRANSPORT=chromium` fails startup with a clear message if the binary was compiled without the `chromium-transport` Cargo feature.
- Parse optional `DISCORD_COOKIES_FILE` (copied in `docker/entrypoint-reader.sh` to `/tmp/discord_cookies` with `0400` uid `10001`, mirroring `DISCORD_TOKEN_FILE`), optional `DISCORD_ACCEPT_LANGUAGE`, and optional `DISCORD_COOKIE_JAR_PATH` (default `/data/cookies.json` when `chromium` is active, cleared on token-fingerprint change).
- Add `("wreq", Level::WARN)`, `("wreq_proto", Level::WARN)`, and `("btls", Level::WARN)` to `TRANSPORT_LOG_CAPS`.
- Log `http_transport = "rustls" | "chromium"` and `cookies_seeded = true | false` at startup (never logging cookie names/values).

### 8.3 Keeping Existing Tests Working

- Every existing test in `crates/discord-api/src/client.rs` (`MockDiscord` local `TcpListener`), `crates/discord-api/tests/client_profile_wire.rs`, and `crates/discord-reader-daemon` constructs `DiscordClient` through `with_options` / `with_client_profile` — which default to `RustlsTransport` — so **zero existing tests break or slow down**.
- `ChromiumTransport` gets its own parallel TDD suite (under `#[cfg(feature = "chromium-transport")]`) testing against local loopback HTTP/1.1 and HTTP/2 servers: header wire order, no `Origin`, gzip/br/zstd decoding, cookie seed + `Set-Cookie` update + persistence + reset on token rotation, `401` fail-closed rejection, `429` retry-after, and `in_flight` coalescing.

---

## 9. Zero-Token Verification Procedure

Verify the transport **before** touching any Discord token:

1. **Unit & loopback tests (offline):**
   ```sh
   env -u RUSTC_WRAPPER cargo test
   env -u RUSTC_WRAPPER cargo test --features chromium-transport
   cargo fmt --check
   env -u RUSTC_WRAPPER cargo clippy --all-targets
   env -u RUSTC_WRAPPER cargo clippy --all-targets --features chromium-transport
   ```
2. **Echo-service comparison (public echo services only; spike refuses all Discord hosts):**
   ```sh
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport rustls https://tls.peet.ws/api/all
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport chromium --with-discord-headers https://tls.peet.ws/api/all
   env -u RUSTC_WRAPPER cargo run -p discord-api --features chromium-transport \
     --example chromium_transport_spike -- --transport chromium --with-discord-headers https://tls.browserleaks.com/json
   ```
   Confirm:
   - `http_version == "h2"`
   - `ja3n_hash == "8e19337e7524d2573be54efb2b0784c9"`
   - `akamai_fingerprint == "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p"` (`52d84b11737d980aef856699f885ca86`)
   - `h2_priority == {"depends_on":0,"exclusive":1,"weight":256}`
   - `h2_headers` are in exact `CHROMIUM_FETCH_HEADER_ORDER` with `accept-encoding: gzip, deflate, br, zstd` and no `origin` / `upgrade-insecure-requests`.
3. **Container smoke build:**
   ```sh
   docker build -f docker/discord-reader.Dockerfile --build-arg CARGO_FEATURES=chromium-transport -t discord-reader:chromium-test .
   ```

---

## 10. T3 Test Protocol (First Token on Chromium Transport)

Run T3 only **after** Phase 2a is implemented, reviewed, and passes §9 verification. Spend at most **one** token.

### Pre-flight (Zero Token)
1. **Resolve §2.1:** Confirm the exact `User-Agent`, `Sec-CH-UA`, `Sec-CH-UA-Platform`, `Accept-Language`, and presence/absence of `X-Discord-TC` sent by the Edge window used for Discord login. Update `.env` values to match 100%.
2. **Refresh build number:** Check current `"BUILD_NUMBER"` from `discord.com/login` (in the browser) and set `DISCORD_CLIENT_BUILD_NUMBER`.
3. **Clear holds while daemon is stopped:** Run `discord-reader-daemon gateway-holds clear --hold credential_rejected` so no stale hold blocks startup.
4. **Pause all scheduled RPC callers** so no request fires before the quiet period ends.

### Token & Cookie Capture
5. **Fresh login in a normal Edge window on the same home IP; keep the window open.** Wait until Discord finishes loading (past READY) so any immediate token refresh has settled.
6. From a post-READY `discord.com/api/v9/...` request in DevTools Network tab:
   - Copy the `authorization` header value into `secrets/discord_token` (`chmod 0400`).
   - Copy the `cookie` header value (`__dcfduid`, `__sdcfduid`, `__cfruid`, `_cfuvid`, `cf_clearance` if present) into `secrets/discord_cookies` (`chmod 0400`).

### Daemon Run
7. Start `discord-reader` built with `CARGO_FEATURES=chromium-transport` and:
   - `DISCORD_CLIENT_PROFILE=browser`
   - `DISCORD_HTTP_TRANSPORT=chromium`
   - `DISCORD_GATEWAY_OBSERVATION=disabled`
   - `DISCORD_THREAD_DISCOVERY=off`
   - `DISCORD_COOKIES_FILE=/run/secrets/discord_cookies`
   - Exact matching `DISCORD_BROWSER_USER_AGENT`, `DISCORD_CLIENT_BUILD_NUMBER`, `DISCORD_CLIENT_LOCALE`, `DISCORD_CLIENT_TIMEZONE`, `DISCORD_ACCEPT_LANGUAGE`.
8. Confirm startup logs show `client_profile="browser"`, `http_transport="chromium"`, `gateway_observation="disabled"`, `cookies_seeded=true` — and **no** token or cookie strings.
9. **Quiet period:** Wait **10 minutes** after login before sending the first daemon request. *(Why 10 min rather than 60 min: gives clear separation from the login burst while keeping any `cf_clearance` cookie within its typical 15–45 min TTL. If T3 passes the first probe, wait > 60 min and send a follow-up request to confirm survival after `cf_clearance` expires too.)*
10. **Two-request probe past the 3–7 s revocation window:**
    - Send 1st request: `get_capabilities` (`GET /users/@me`). Record timestamp and HTTP 200.
    - Wait **30 seconds** (well past the 3–7 s death window of tokens #4, #5, #6).
    - Send 2nd request: `list_guilds` (`GET /users/@me/guilds`) or one single-channel read.
11. **Stop condition:** **Stop immediately on the first HTTP `401`.** (The daemon's fail-closed `credential_rejected` latch halts all further Discord requests automatically.) Do **not** retry or mint another token.
    - If `401` occurs: immediately check the kept-open Edge window and **Settings → Devices**.
      - Edge still logged in → **H-C** (per-context refusal; check whether the 3 ML-DSA sigalgs / Option C closes it).
      - Edge logged out & session gone → full revocation (evaluate Option C ML-DSA parity vs. H-A account/IP risk state; browser automation T4 remains last resort).
12. **Success criterion:** Both probe requests succeed, a follow-up request > 60 min later (post-`cf_clearance` expiry) succeeds, and the token survives **≥ 7 days** of stage-1 REST-only traffic with zero 401s. Only then proceed to Phase 2b (Gateway WebSocket) and consider changing the default transport.

---

## 11. Phase 2 Implementation Estimate

| Phase | Scope | Files Touched | Estimated Size |
|---|---|---|---|
| **Phase 2a (REST + Cookies + Wiring)** | `RestTransport` trait + `RustlsTransport` + `ChromiumTransport` in `discord-api`; `CookieSeed` + persistent cookie store (reset on token change); `DISCORD_HTTP_TRANSPORT`, `DISCORD_COOKIES_FILE`, `DISCORD_ACCEPT_LANGUAGE` parsing + validation + `TRANSPORT_LOG_CAPS` in daemon; `entrypoint-reader.sh` cookie secret copy; optional `client_heartbeat_session_id` 30-min rotation; TDD tests (HTTP/1.1 + HTTP/2 loopback) | `crates/discord-api/src/{transport.rs,client.rs,client_profile.rs,lib.rs}`, `crates/discord-reader-daemon/src/main.rs`, `docker/{discord-reader.Dockerfile,entrypoint-reader.sh}`, `docker-compose.yaml`, `docs/client-profile.md` | **Medium** (~500–750 LOC impl + tests; ~1 focused worker session) |
| **Phase 2a.1 (Optional ML-DSA JA4 parity, Option C)** | Bump `Dockerfile` to `rust:1.100-bookworm` + `golang-go` (builder only), upgrade to `wreq` 0.16.6/0.17 + `btls` once published, add `NEW_SIGALGS_LIST` + `grease_sigalgs_enabled(true)` without `trust_anchors` | `Cargo.toml`, `crates/discord-api/src/transport.rs`, `docker/discord-reader.Dockerfile` | **Small** (~50–100 LOC once upstream publishes) |
| **Phase 2b (Gateway WebSocket + `zlib-stream` + IDENTIFY parity)** *(after T3 passes ≥ 7 d)* | `GatewaySocket` abstraction over `Connector`; `WreqWsConnector` using `wreq` BoringSSL + `OrigHeaderMap`; stateful `flate2` `zlib-stream` decoder; typed insertion-ordered IDENTIFY (`capabilities: 1767421` + obfuscated channel handling, `qos_token`, op 40/41); optional RFC 7692 `permessage-deflate` evaluation | `crates/discord-api/src/{gateway_session.rs,account_observation.rs,gateway_protocol.rs,client_profile.rs,client.rs}` | **Medium–Large** (~700–1,000 LOC impl + tests; 1–2 sessions) |
