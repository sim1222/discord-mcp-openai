# discord-reader — Discord read-only MCP server (Rust)

> [!WARNING]
> This project is 100% AI Generated. Use at your own risk.

自分の Discord ユーザーアカウントで **閲覧できるメッセージだけ** を、MCP クライアント
(ChatGPT / Dots / ローカルエージェント) から探索できる read-only MCP サーバーです。

**Discord への書き込み機能は一切ありません。** `send_message` / `edit_message` /
`delete_message` / reaction / join / leave / profile / friend request / typing /
webhook はコードレベルで存在しません。HTTP クライアントの最下層で `GET` 以外を
拒否し、任意 URL へリクエストする API も公開していません。

```text
Discord
   ↑ │ read-only (GET only)
   │
discord-reader-daemon   ← Discord credential を持つ唯一のプロセス
   │ Unix domain socket (JSON Lines RPC, 0660)
   ▼
discord-reader-mcp      ← credential なし。MCP tools を公開
   │ Streamable HTTP  http://discord-mcp:3000/mcp
   ▼
OpenAI tunnel-client (ghcr.io/openai/tunnel-client:v0.0.15)
   │ outbound HTTPS :443 のみ
   ▼
Secure MCP Tunnel → ChatGPT
```

---

## セキュリティモデル

| 要件 | 実装 |
| --- | --- |
| 完全 read-only | `discord-api::endpoints::DiscordRequest` が GET エンドポイントの allowlist。`POST`/`PUT`/`PATCH`/`DELETE` は型として表現できず、`client::ensure_read_only()` が最下層で全リクエスト前に再検証 |
| 任意 URL なし | URL は `API_BASE + DiscordRequest::path()` からのみ生成。識別子は snowflake (数字) 検証でパストラバーソルを遮断 |
| credential 分離 | Discord token は `discord-reader-daemon` のみが読む。`discord-mcp` / `tunnel-client` には mount しない |
| credential 漏洩防止 | `Token` 型は `Debug`/`Display`/`Serialize` を `[REDACTED]` に。ログ・RPC・エラー文言に credential を一切出さない (テストで担保) |
| 書き込み tool なし | MCP tool は Discord read-only 35 個 (ローカル状態記録を含む)。tool 名に write 動詞が含まれないことをテストで検証 |
| 任意 SQL / 任意 FS なし | MCP tool は RPC メソッドのみ経由。SQL も固定ステートメント |
| ネットワーク分離 | `discord-mcp` は internal network のみ → Internet / Discord / OpenAI に到達不能。`discord-reader` は Discord API、`tunnel-client` は api.openai.com への outbound のみ |
| rate limit 尊重 | 同時 HTTP リクエスト 4 (設定可)。bucket は route template + major parameter (channel / guild ID) 単位で、`X-RateLimit-*`・`Retry-After`・429 本文の `retry_after` / `global` を尊重し、global 429 は全リクエストを止める。待機中は permit を保持しない。background 要求は最後の 1 permit を使えず、interactive 要求は 10 秒超の待機を即座に `rate_limited` (`retry_after_ms` 付き) で返す。さらに daemon 全体の要求予算 (バースト 10、毎分 15、毎時 180) を超える要求は送らず、キャッシュ (stale 印付き) か `bridge_rate_limited` を返す。同じ要求が同時に重なれば 1 回だけ送る。固定 sleep でのごまかしなし、全チャンネル同時クロールなし |

### リスクについて (重要)

本構成は **ユーザーアカウントの credential** を利用するため、Discord の self-bot 規約上
リスクがあります。このリポジトリではリスクを増やさないため以下を徹底しています。

- 書き込み API を実装しない (存在させない)
- 常時巡回は行わない。通常は遅延取得し、明示的な `start_account_sync` の要求時だけ、上限付きのバックフィル・差分取得を進める。スレッド検索の巡回は既定で行わず、サーバー・チャンネル・DM 一覧の再取得は既定で 1 日 1 回まで ([通信量の制限](#通信量の制限-traffic-policy))
- Gateway は既定 (`on_demand`) では明示的な `get_read_state` の READY 取得のみ。送信操作は Identify / Heartbeat (常駐セッションでは Resume も) に限定し、ACK も presence 更新 (op 3) もサーバー購読 (op 37) も送らない。`DISCORD_GATEWAY_OBSERVATION=disabled` で Gateway 接続そのものを止められる。`persistent` では Web クライアントを開いたまま離席した状態のように 1 本のセッションを常駐させ、聞くだけでキャッシュを更新する ([Gateway 観測の停止](#gateway-観測の停止)、[常駐 Gateway セッション](#常駐-gateway-セッション-persistent))
- 429 を必ず尊重し、同時リクエスト数を小さく保つ
- MCP からどれだけ呼ばれても、Discord へ送る要求は daemon 全体の要求予算 (人が Web クライアントを操作する程度の量) に収める ([要求予算](#要求予算-request-budget))
- 既定のクライアントプロファイル `reader` は User-Agent と IDENTIFY で自動化ツールであることを名乗る。`browser` プロファイルは公式 Web クライアントを模倣するが、規約上のリスクは消えない ([クライアントプロファイル](#クライアントプロファイル))

利用は自己責任で、Discord の利用規約・アカウント運用ポリシーを確認してください。

### 閲覧しても既読になりません

Discord の既読状態 (未読バッジ) は `POST /channels/{channel.id}/messages/{message.id}/ack`
等の ack エンドポイントで更新されます。本実装は REST `GET` と Gateway の認証・Heartbeat のみで、ack 系の送信 API を持たないため、

- このツールでメッセージを読んでも **既読は付きません**
- PC / スマホの Discord クライアントの **未読バッジ・通知は消えません**
- ローカルキャッシュ済みのメッセージは再読時にも Discord にアクセスしません

「見たこと」と「既読」が完全に分離されるため、過去ログの探索や実況確認をしても
普段の Discord 利用に影響しません。逆に、既読化したい場合は `POST .../ack` の実装が
必要になり read-only 保証と衝突するため、意図的に実装していません。

---

## クイックスタート (Docker Compose)

```bash
mkdir -p secrets

$EDITOR secrets/discord_token           # Discord のユーザートークンを 1 行で
$EDITOR secrets/openai_tunnel_api_key   # OpenAI の runtime API key を 1 行で

cp .env.example .env
$EDITOR .env                            # OPENAI_TUNNEL_ID を設定

docker compose up -d --build
```

状態確認:

```bash
docker compose ps
```

```text
discord-reader    healthy
discord-mcp       healthy
tunnel-client     healthy
```

運用コマンド:

```bash
docker compose restart              # 再起動
docker compose pull && docker compose up -d --build   # 更新 (tunnel-client の新 tag 等)
docker compose logs -f discord-reader discord-mcp tunnel-client
docker compose down                 # 停止
```

デバッグ用に localhost だけへポート公開する場合 (production では使わない):

```bash
docker compose -f docker-compose.yaml -f compose.dev.yaml up -d --build
# 127.0.0.1:3000 → /mcp, /healthz, /readyz
# 127.0.0.1:8080 → tunnel-client の /healthz /readyz /metrics /ui
```

> `compose.dev.yaml` はわざと `compose.override.yaml` という名前にしていません。
> Docker Compose は `compose.override.yaml` を自動マージするため、その名前だと
> production でもポートが公開されてしまいます。

### 起動順序と再接続

`depends_on: condition: service_healthy` で `discord-reader → discord-mcp → tunnel-client`
の順に ready になりますが、順序に依存しない実装でもあります。

- `discord-reader-mcp` は RPC コールごとに Unix socket へ接続し、失敗時に 1 回再試行 →
  daemon の再起動に自動追従
- `tunnel-client` は `--mcp.startup-wait-timeout=60s` で初回ポーリング前に MCP の
  リスナー到達性を待ち、それでも未起動ならポーリングを継続

### health check

| service | probe | 意味 |
| --- | --- | --- |
| `discord-reader` | `discord-reader-daemon --healthcheck` (socket へ `ping`) | daemon が RPC 応答できる |
| `discord-mcp` | `discord-reader-mcp --healthcheck` (`GET /healthz`) | HTTP リスナーが生きている (`/readyz` は daemon の `ping` 結果を返す) |
| `tunnel-client` | `wget http://127.0.0.1:8080/healthz` (公式 health endpoint) | tunnel-client が生きている (`/readyz`, `/metrics`, `/ui` も同じ listener) |

---

## ChatGPT (Secure MCP Tunnel) セットアップ

Tunnel の作成と workspace への紐付けは **OpenAI Platform 側の one-time provisioning** です。
常駐する Compose stack に Admin API key を置かないでください。通常運用で使う credential は
**Tunnels Read + Use 権限の runtime API key** のみです。

1. OpenAI Platform → **Tunnels** で Secure MCP Tunnel を作成
   (CLI で作る場合: `tunnel-client admin tunnels create --name ... --organization-id ... --workspace-id ...`、
   `OPENAI_ADMIN_KEY` が必要。作成後 25〜30 秒待ってから利用)
2. 利用する ChatGPT の workspace をその Tunnel に associate
3. **Runtime API keys** から **Tunnels Read + Use** 権限の key を発行
4. `.env` に tunnel ID を設定: `OPENAI_TUNNEL_ID=tunnel_...`
5. runtime API key を `secrets/openai_tunnel_api_key` に保存 (1 行、改行のみ残す)
6. Discord credential を `secrets/discord_token` に保存
7. `docker compose up -d --build`
8. `docker compose logs -f tunnel-client` で接続を確認 (`/readyz` が 200 になれば ready)
9. ChatGPT: `Settings → Plugins → Developer mode app → Tunnel` から作成済み Tunnel を選択し、
   MCP tools が一覧できることを確認

イメージは `ghcr.io/openai/tunnel-client:v0.0.15` に **pin** しています。`latest` は使いません。
更新は renovate / dependabot の pull request 経由で行う想定です。

### (任意) provisioning プロファイル

Tunnel の作成を CLI で自動化したい場合のみ、one-shot サービスを使えます。
デフォルト profile では起動せず、admin key は常駐コンテナに渡りません。

```bash
$EDITOR secrets/openai_admin_key        # OpenAI Admin API key
# .env に OPENAI_ORG_ID / OPENAI_WORKSPACE_ID を設定
docker compose --profile provision run --rm tunnel-provision
```

終了後に表示される tunnel ID を `.env` の `OPENAI_TUNNEL_ID` に設定すれば、
admin key は不要になります (`secrets/openai_admin_key` を削除してください)。
手動作成がデフォルトの手順です。

---

## credential の設定

### Docker (推奨)

```text
secrets/
├── discord_token            # Discord のユーザートークン (1 行)
└── openai_tunnel_api_key    # OpenAI runtime API key (Tunnels Read + Use)
```

- `discord_token` は `discord-reader` にのみ mount (`DISCORD_TOKEN_FILE`)
- `openai_tunnel_api_key` は `tunnel-client` にのみ mount
- `discord-mcp` にはどちらも渡らない

### systemd

Linux では systemd credentials を第一候補とします。

```ini
LoadCredential=discord-token:/etc/discord-reader/token
```

daemon は `$CREDENTIALS_DIRECTORY/discord-token` から読みます。

```bash
sudo install -d -m 0750 /etc/discord-reader
sudo install -m 0400 -o root -g root token.txt /etc/discord-reader/token
sudo install -m 0644 systemd/discord-reader-daemon.service /etc/systemd/system/
sudo install -m 0644 systemd/discord-reader-mcp.service /etc/systemd/system/
sudo systemctl enable --now discord-reader-daemon discord-reader-mcp
```

unit は `NoNewPrivileges` / `PrivateTmp` / `ProtectSystem=strict` / `ProtectHome` /
`RestrictAddressFamilies` などで hardening 済みです。

### credential が拒否されたとき

Discord が credential を拒否すると (REST の HTTP 401、または Gateway close 4004)、
daemon はそのプロセスが終わるまで Discord への新しいリクエストを始めません。
rate limit 待ちのリクエストや 429 のリトライ、新しい Gateway 接続も含みます。
接続途中の Gateway セッションも、IDENTIFY の直前に token を確認するため、拒否後に
IDENTIFY を送りません。すでに送信中のリクエストは完了します。401 はステータス行を
受け取った時点で拒否として扱い、本文の到着を待ちません。HTTP 403 では拒否扱いに
なりません。拒否状態は自動では解除されないので、token を差し替えて
`discord-reader` を再起動してください。

- 拒否はすぐにデータベースにも記録されます (`credential_rejected`)。REST の 401 でも、
  Gateway のどのモード (`disabled` を含む) でも同じです。401 を受けた呼び出しは記録を
  書き終えてから (長くても 1 秒で) 答えます。そのため、再起動した daemon は
  (`persistent` に切り替えた後も)、運用者が `gateway-holds clear --hold credential_rejected`
  で記録を消すまで、どの token でも Gateway に IDENTIFY しません (「常駐 Gateway
  セッション (persistent)」の節)。新しい token での REST は止まりません。
- エラーは `error_source:"discord"`、`code:"credential_rejected"`、`retryable:false`
  で返ります。拒否の根拠は `credential_rejection` に入り、`action` は
  `"replace the Discord token and restart discord-reader"` です。
  拒否後に送られなかった呼び出しの `http_status` は `null` です。
- account sync / scoped sync は最初の拒否で止まり、ジョブは `failed`
  (`code=credential_rejected`) で終わります。どのターゲットも失敗扱いや block
  にならず、gap も記録しません。拒否状態では `start_account_sync` /
  `start_sync` がジョブを作る前にエラーを返します。
- キャッシュに切り替えられる読み取りは `fallback_reason:"credential_rejected"`
  でキャッシュを返します。
- `ping` は Discord に問い合わせずに `credential`
  (`status` / `at` / `via` / `rotated` / `rotated_at`) を返します。healthcheck の
  結果は変わりません。`get_capabilities` もこの値を返します。credential が拒否
  されてアカウントを確認できない場合は、エラーにせず `identity_error` と
  `authenticated_user_id:null` を返します。それ以外の理由 (rate limit、通信、
  Discord の 5xx など) で確認できない場合は従来どおりエラーを返し、エラーの
  データに `credential` を添えます。
- READY で token が置き換わった後に、古い token への 401 が最後の試行で返った
  場合は `credential_superseded` (`retryable:true`) になります。credential は
  拒否扱いにならず、account sync はそのターゲットを失敗扱いにしません。
- Gateway READY が新しい `auth_token` を返した場合、daemon はそのプロセスの間
  新しい token を使い、`ping` の `credential.rotated` が `true` になります。
  呼び出し元が待つのをやめても (RPC の打ち切りや切断)、置き換えは反映されます。
  古い token で始まったセッションの READY は、新しい token を上書きしません。
  secret ファイルは書き換えないため、再起動すると古い token に戻ります。
  再起動後に `credential_rejected` が出たら secret を更新してください。

詳細は `docs/account-reading-contract.md` の "Rejected credential" を参照してください。

### 開発用 (非推奨)

環境変数 `DISCORD_TOKEN` でも起動できますが、本番では非推奨です (プロセス環境は
`/proc` から読める可能性があるため)。読み込み順序は次の通り:

1. `DISCORD_TOKEN_FILE` (ファイルパス)
2. `$CREDENTIALS_DIRECTORY/discord-token` (systemd)
3. `DISCORD_TOKEN` (開発用)

`DISCORD_TOKEN_KIND=user` (デフォルト) で Authorization ヘッダはトークンそのまま、
`bot` の場合は `Bot ` 付きになります。

### クライアントプロファイル

daemon が Discord に対してどう名乗るかを `DISCORD_CLIENT_PROFILE` で切り替えます。
1 つのプロファイルが REST の User-Agent・追加ヘッダ、Gateway の URL・handshake ヘッダ・
IDENTIFY をまとめて決めるため、これらが食い違うことはありません。

| 変数 | 意味 | 既定値 |
| --- | --- | --- |
| `DISCORD_CLIENT_PROFILE` | `reader` (自動化ツールとして名乗る、従来どおり) か `browser` (Linux の Edge / Chrome で動く Discord Web クライアントを模倣)。それ以外の値は起動失敗 | `reader` |
| `DISCORD_CLIENT_BUILD_NUMBER` | browser のみ。Web クライアントの build number (正の整数) | `692354` |
| `DISCORD_BROWSER_USER_AGENT` | browser のみ。Linux 版 Edge か Chrome の短縮 User-Agent に限る。`browser`・`browser_version`・`Sec-CH-UA` はここから導出 | Linux 版 Edge 159 |
| `DISCORD_CLIENT_LOCALE` | browser のみ。`ja`・`en-US`・`zh-TW` などの Discord の UI ロケールコード。`X-Discord-Locale` にそのまま送り、`Accept-Language` もここから作る | `en-US` |
| `DISCORD_CLIENT_TIMEZONE` | browser のみ。`Asia/Tokyo` などの IANA タイムゾーン名 | `UTC` |

- `browser` は `DISCORD_TOKEN_KIND=user` のときだけ使えます。
- 既定値は 2026-12-11 に採取したもので、build number とブラウザのバージョンは古くなります。
- locale とタイムゾーンは、ログインに使ったブラウザに合わせてください。
- `browser` では IDENTIFY に `{"status":"unknown","since":0,"activities":[],"afk":true}` の presence を付けます。これは Web クライアントの再現ではなく daemon 側の選択です。`unknown` なら自分のステータス設定が上書きされず、`afk` ならスマホへの通知が止まらない、という狙いですが、どちらも推測で未検証です。presence 更新 (op 3) はどちらのプロファイルでも送りません。
- **ユーザーアカウントの自動化は、どのプロファイルでも Discord の利用規約違反です。** 模倣によってセッションが盗用と判定される可能性は下がるかもしれませんが、アカウント停止のリスクはなくなりません。
- TLS (rustls)、HTTP/1.1、Gateway 圧縮なし、などヘッダでは埋まらない差分が残ります。`Sec-CH-UA` は実測値ではなく UA からの導出値です。

詳細・根拠・残る差分は [docs/client-profile.md](docs/client-profile.md) を参照してください。

REST は Web クライアントと同じ API v9 を使い、パラメータの形も合わせています
(メッセージ取得は最大 50 件で最新ページから `before=` で遡る、スレッド検索は
アーカイブ一覧の形、サーバーのチャンネルの検索は guild 検索)。呼び出し種別ごとの
件数と失われる機能は [docs/rest-request-shapes.md](docs/rest-request-shapes.md) を参照してください。

### Gateway 観測の停止

`DISCORD_GATEWAY_OBSERVATION` で、daemon が Discord Gateway に接続してよいか、どう接続するかを決めます。
`on_demand` では Gateway を使うのは `get_read_state` の `refresh=true` だけです。

| 変数 | 意味 | 既定値 |
| --- | --- | --- |
| `DISCORD_GATEWAY_OBSERVATION` | `on_demand` (`refresh=true` のたびに短い Gateway セッションを 1 回開く。旧名 `enabled` も同じ意味)、`disabled` (MCP クライアントが何を要求しても Gateway に接続しない)、`persistent` (起動時に常駐セッションを 1 本開き、短いセッションは開かない。user token のみ)。大文字小文字は区別しない。空は未設定と同じ。それ以外の値と、bot token での `persistent` は起動失敗 | `on_demand` |

- tool contract revision 12 から、`get_capabilities` の `gateway_observation` は正規名 (`on_demand` / `disabled` / `persistent`) を返します。`"enabled"` と比較しているスケジューラは `"on_demand"` に直してください。

- `disabled` のとき、`get_read_state(refresh=true)` はエラーにせず、保存済みの観測から `refresh=false` と同じ結果を返し、`refresh_skipped: {"reason":"gateway_observation_disabled"}` を付けます。定期実行はそのまま動きます。
- revision 13 から、`disabled` のときと、hold が IDENTIFY を止めているときは、`get_capabilities` の `read_state` と `methods.get_read_state` が `supported:"partial"`、`source:"retained_gateway_observation"`、`reason` (`gateway_observation_disabled` か `gateway_hold_on_record`) を返し、`read_state.discord_mention_count_supported` は `false` になります。保存済みの観測は新しくならないので、未読数やメンション数は最新になりません。
- 保存済みの観測がない場合も `refresh=false` と同じ結果 (`unobserved` の行、`complete:false`) に同じ印を付けます。
- `on_demand` の 1 回限りのセッションが 4004 を受けたとき (またはその間に credential が拒否扱いになったとき、すでに拒否扱いだったとき) と、READY が操作要求を含んでいたときは、答える前にそれをデータベースに記録します (最大 1 秒待ちます)。記録に失敗するとエラーをログに出しますが、そのプロセスの中では記録があるものとして扱います。
- `on_demand` の 1 回限りのセッションは同時に 1 本だけです。呼び出し側が待つのをやめても、そのセッションが終わるまで次の `refresh=true` は待ち、前のセッションが残した記録を確かめてから接続します。
- `on_demand` でも、データベースに credential 拒否か操作要求の記録があるとき、または記録を読めなかったときは、`get_read_state(refresh=true)` は Gateway に接続しません (IDENTIFY を送りません)。保存済みの観測から同じ形で答え、`refresh_skipped.reason` に記録の名前 (`credential_rejected_on_record`、`required_action_on_record`、`gateway_holds_unreadable`) を付けます。daemon は起動時に読んだ記録を使い続けるので、daemon を止めて記録を消し (下記の `gateway-holds clear`)、起動し直すまで続きます。`gateway_holds_unreadable` は、記録を読める状態で起動し直すまで続きます。
- 停止中は値が現在値になりません。保存済みの観測が 5 分より古くなると全行が `stale` になり、現在の `discord_mention_count` は null (不明であって 0 ではない)、`last_observed` に最後の値が残ります。停止中は再試行しても現在値にはなりません。
- 同じ保存済みの観測を使う他の読み取りも止まります (印は付きません)。inbox の `read_status` は 5 分後に `unknown` になり、`list_dms` の Gateway 由来のフォールバックと、Gateway で見つかった同期対象は最後の観測のまま増えません。
- 起動ログに `gateway_observation` が出ます。`get_capabilities` もトップレベルと `methods.get_read_state` に `gateway_observation` を返します。
- 止まるのは daemon だけです。`discord-api` の example `observe_account` など、token を持つ別のツールを動かせば Gateway に接続します。この example はデータベースの記録を読まず、IDENTIFY の上限にも数えられないので、本番の token では動かさないでください。

docker compose では `.env` に `DISCORD_GATEWAY_OBSERVATION=disabled` を書いて、イメージを作り直して起動します。

```sh
docker compose up -d --build
```

起動後、次の 2 点を確認してください。

- `get_capabilities` の `gateway_observation` が `"disabled"` であること。
- 起動ログに `gateway_observation="disabled"` が出ていること。

フィールドが無ければ古いバイナリが動いていて、スイッチは効いていません。変数名を間違えた場合も無視されて既定の `on_demand` のままになります。
詳細は [account reading contract](docs/account-reading-contract.md) の "Gateway observation switch" を参照してください。

### 常駐 Gateway セッション (persistent)

`DISCORD_GATEWAY_OBSERVATION=persistent` では、プロセスごとに 1 本の Gateway セッションを常駐させます。
Web クライアントを開いたまま離席した状態 (IDENTIFY の presence は `idle`、`afk: true`) を模し、
受け取ったイベントをローカルの SQLite に書くだけです。Discord に送るのは Identify / Heartbeat / Resume だけで、
イベントをきっかけに REST を送ることはありません。設計は [docs/persistent-gateway.md](docs/persistent-gateway.md) を参照してください。

- セッションが live (ready で、heartbeat 間隔の 2 倍 + 5 秒以内に Discord から受信がある) の間:
  - `get_read_state` は Gateway を開かずセッションの値を返します (`source:"discord_gateway_session"`)。DM や自分宛てのメンションが来た行は、Discord が改めて数を示すまで `discord_mention_count` が null になり、観測した件数の下限を `mentions_observed_since_observation` で示します (`on_demand` の `refresh=true` は Discord の正確な値を返すので、ここは後退です)。
  - `list_dms`、自分の `get_member`、`get_me` は REST を送らずセッションから答えます。
  - `start_account_sync` はサーバー・チャンネル・DM 一覧の再取得を省き (`inventory_refresh_skipped.reason:"gateway_session_inventory"`)、退出したサーバーや削除されたチャンネル・スレッドを対象から外します (`skipped_known_gone`)。
- live でない間の動きは次のとおりです。
  - `list_dms`、自分の `get_member`、`get_me` はすぐに通常の経路に戻ります (期間内なら保存済みのキャッシュ、なければ REST)。
  - `start_account_sync` の在庫の再取得は、最後に live だった時刻から在庫の再取得間隔が過ぎるまで省かれたままです。過ぎると REST で再取得します。
  - `get_read_state` は REST を使わず、最後に live だった時点の値 (このプロセスで READY を受け取る前なら保存済みの観測) を返し、`refresh_skipped.reason:"gateway_session_not_live"` を付けます。
- キャッシュへの書き込みが 3 回続けて失敗すると、書き込みが成功するまで live でない扱いになります (`gateway_session.store.stalled`)。
- `ping` と `get_capabilities` の `gateway_session` で状態を確認できます (`state`、`state_reason`、`live`、`identifies_last_24h`、`required_action_present`、`store.write_errors` など)。
- 1 日の REST 要求は定期実行の既定で約 620 から約 480 に減ります ([docs/traffic-policy.md](docs/traffic-policy.md))。
- heartbeat はどちらのプロファイルでも op 1 です (2026-12-13 から)。`browser` プロファイルの常駐セッションは以前、Web クライアントと同じ op 40 を送っていました。2026-12-12 に、そのセッションが READY の 162 ms 後に close 4003 で切られています。原因は op 40 とは確定しておらず、op 1 は疑いを 1 つ消すための変更です ([docs/persistent-gateway.md](docs/persistent-gateway.md) §15)。`on_demand` の短いセッションは引き続き op 40 を送ります。
- READY から 1 分以内に Discord が close 4003 か op 9 (`d:false`) でセッションを終わらせた場合、常駐セッションは止まります (`stopped_fatal`、`state_reason:"closed_after_ready"`)。このプロセスでは RESUME も IDENTIFY もしません。2026-12-12 の事象では、これで IDENTIFY 1 回だけで止まります (同 §15.4)。再起動が再試行になり、その IDENTIFY は次の「READY なし 2 回」の規則で抑えられます。
- IDENTIFY は 24 時間で最大 6 回です。再起動のたびに 1 回 IDENTIFY するので、計画的な再起動も 24 時間で 6 回までにしてください。上限に達するとセッションは `capped` で待ち、REST の経路で動き続けます。
- IDENTIFY が「READY あり」と数えられるのは、READY の後、そのセッションで最初の heartbeat ACK を受け取ったときです。READY だけでは数えません。最初の ACK の前に接続が切れても、RESUME できたら RESUMED の後の最初の ACK で数えます。IDENTIFY したのに READY と最初の ACK まで届かないこと (切断、タイムアウト、読めない READY、READY 直後に切られたセッション) が 2 回続くと、古い方が 24 時間の窓から出るまで IDENTIFY しません (`capped`、`state_reason:"identify_without_ready"`)。再起動してもこの記録は残ります。原因が分かっていて早く抜けたいときは、daemon を止めて `gateway-holds clear --hold identify_without_ready` を実行します (下記)。
- Discord が close 4004 (credential 拒否) を返すとセッションは止まり、プロセスの credential も拒否扱いになります。拒否はデータベースに記録され、常駐セッションは再起動しても、token ファイルを替えても接続しません (`state:"held"`、`state_reason:"credential_rejected_on_record"`)。運用者が `gateway-holds clear --hold credential_rejected` で記録を消すまで、どのモードでも、どの token でも IDENTIFY は送られません (下記)。`on_demand` の `get_read_state(refresh=true)` も接続せず、`refresh_skipped.reason:"credential_rejected_on_record"` を付けて保存済みの観測から答えます。
  - `on_demand` の 1 回限りのセッションも同じように記録します (上記)。REST の 401 も、どのモードでもすぐに同じ記録を残します (「credential が拒否されたとき」)。
  - 記録には token そのものではなく、前後の空白を除いた token の SHA-256 の先頭 8 バイトの指紋が付きます。指紋は情報用です。`ping` と `get_capabilities` の `gateway_session.holds.credential_rejected_on_record` が記録の有無を、`holds.hold_matches_current_token` が今の token ファイルの token が拒否されたものか (`true` / `false`、記録がないか指紋がなければ `null`) を示します。
  - hold が止めるのは Gateway の IDENTIFY だけです (required action の hold はバックグラウンドのラウンドも止めます)。今の token が REST で使えるかどうかは、hold ではなく `credential` を見てください。revision 13 からこれらの値は `gateway_session.holds` にまとまり、止めるものの一覧 `blocks` と説明 `about` が付きます。
  - 拒否はシークレットファイルの token の指紋で記録されます。READY が token を差し替えた後に差し替え後の token が拒否された場合も同じです。そのため、Discord が一度も拒否していないファイルの token が `hold_matches_current_token:true` になることがあります。
- READY を解釈できなかった場合もセッションは止まります (`stopped_fatal`、`state_reason:"ready_unparsable"`)。前のセッションの値を live として返すことはありません。
- Discord がアカウントに操作を求めると (READY か `USER_REQUIRED_ACTION_UPDATE`)、常駐セッションは close 1000 で切断して止まり (`stopped_fatal`、`state_reason:"required_action"`)、このプロセスでは再接続しません。操作要求はデータベースに記録され、運用者がブラウザで操作を済ませて `gateway-holds clear --hold required_action` で消すまで、どのモードでも、どの token でも IDENTIFY は送られません。再起動しても常駐セッションは `state:"held"`、`state_reason:"required_action_on_record"` のまま接続しません。READY が操作なしと言っても記録は消えません。
  - 記録がある間、`start_account_sync` (dry run 以外) は `gateway_required_action` で失敗します (`gateway_session.holds.required_action_on_record`、`background_paused_by_required_action`)。`on_demand` の `get_read_state(refresh=true)` は接続せず、`refresh_skipped.reason:"required_action_on_record"` を付けて答えます。
- 起動時にデータベースの記録を読めなかったときは、常駐セッションも `state:"held"`、`state_reason:"gateway_holds_unreadable"` のまま、起動し直すまで接続しません (`ping` の表示と同じです)。
- 1 つのデータベースで Gateway セッションを動かせるのは 1 プロセスだけです。データベースの横の `<データベース>.gateway-session.lock` がそのロックで、常駐セッションは起動した時点でロックを取ります。2 つ目の daemon は `state:"held"` (`session_lock_held`) のまま接続しません。このファイルは空で、消す必要はありません。

記録の確認と解除は daemon のバイナリの `gateway-holds` サブコマンドで行います (イメージに `sqlite3` は要りません)。
- `list` は 3 つの記録を表示します。`clear --hold <名前>` は指定した記録だけを消します。名前は `required_action`、`credential_rejected`、`identify_without_ready` のどれかです。
- `identify_without_ready` を消すと、直近 24 時間 (セッションが数える窓) のうち、最後に READY が届いた IDENTIFY より後の、READY が届かなかった IDENTIFY に「免除」の印を付けます (記録は消しません)。印の付いた IDENTIFY は「READY が届かないことが 2 回続く」規則には数えませんが、実際に送ったものなので、24 時間 6 回の上限と間隔には数え続けます。そのため、解除して起動し直しても、上限 (`identify_cap_reached`) や間隔 (`identify_spacing`) で待つことがあります。READY が届かなかった原因が分かっているときだけ使ってください。
- credential を読まず、Discord にも接続しません。token も指紋も表示しません。Docker の entrypoint はいつもどおりシークレットをコンテナ内の tmpfs に写しますが、コマンドはそれを読みません。
- データベースがないとき、スキーマが現在の版 (v8) でないときは何もせずに失敗します。移行もバックアップもしません。
- **サービスを止めてから実行してください。** `persistent` の daemon が動いている間は (セッションが止まった後もプロセスが終わるまで)、セッションのロックが取れないので拒否します。`disabled` と `on_demand` の daemon はロックを取らないので検出できません。また、動いている daemon は起動時に読んだ記録を使い続けます。消した後はサービスを起動し直してください。

Docker Compose (サービス名 `discord-reader`):

```sh
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml stop discord-reader
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml run --rm --no-deps discord-reader /usr/local/bin/discord-reader-daemon gateway-holds list
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml run --rm --no-deps discord-reader /usr/local/bin/discord-reader-daemon gateway-holds clear --hold credential_rejected
docker compose -f docker-compose.yaml -f compose.cloudflare.yaml up -d discord-reader
```

`run` はサービスの環境 (`DATABASE_URL=/data/discord.sqlite3`) とボリュームを使い、entrypoint が uid 10001 に落としてから実行します。

systemd (データベースの持ち主 `discord-reader` として実行します。root で実行すると root 所有の WAL やロックファイルが残り、daemon が開けなくなります):

```sh
sudo systemctl stop discord-reader-daemon
sudo -u discord-reader /usr/local/bin/discord-reader-daemon --database /var/lib/discord-reader/discord.sqlite3 gateway-holds list
sudo -u discord-reader /usr/local/bin/discord-reader-daemon --database /var/lib/discord-reader/discord.sqlite3 gateway-holds clear --hold required_action
sudo systemctl start discord-reader-daemon
```

移行のバックアップが途中で失敗した場合、`<データベース>.backup-v3-*.sqlite3.partial` はその場で消え、プロセスが落ちて残ったものも 15 分以上経っていれば次の起動で消えます。
バックアップの後で移行が失敗すると (例えばバックアップでディスクが埋まった直後)、`restart: unless-stopped` や `Restart=on-failure` の再起動のたびに完全なバックアップが 1 つずつ増えます。起動の失敗が続くときはサービスを止め、原因を直してから、余分な `<データベース>.backup-v3-*.sqlite3` を消してください (中身は同じなので、切り戻し用に 1 つ残せば足ります)。

#### 段階導入と停止基準

1. **段階 1:** `DISCORD_GATEWAY_OBSERVATION=disabled` のまま新しいバイナリを入れ、`tool_contract_revision` が 12 以上 (要求予算を入れたバイナリは 13)、`gateway_observation` が `disabled`、`gateway_session.state` が `null` であることを確認します。token が生きたまま **7 日以上** 動かしてから段階 2 に進みます。
2. **段階 2 (利用者の明示的な許可を得てから):** `persistent` にしてサービスを作り直し、順に確認します。
   - 起動ログに `gateway_observation="persistent"` が出ている。
   - 1 分以内に `ping.gateway_session.state` が `ready`、`live` が true、`identifies_last_24h` が 1、`events.READY` が 1、`required_action_present` が false。
   - 1 時間後も `identifies_last_24h` が 1 のままで、`credential.status` が `ok`。
   - `events.MESSAGE_CREATE` と `events.PASSIVE_UPDATE_V2` が増えている。
   - 定期実行の `start_account_sync` に `inventory_refresh_skipped.reason = "gateway_session_inventory"` が出る。
   - `list_dms` が `source:"gateway_session"` で答える。
3. **停止基準:** 次のどれかが出たら `disabled` にして作り直し、新しい判断なしに (この token でも次の token でも) 再試行しないでください。4004 と操作要求の記録は token を替えても残り、どのモードでも、どの token でも IDENTIFY を止めます (`on_demand` の 1 回限りのセッションも止めます)。再試行を決めたら、サービスを止めて `gateway-holds clear --hold credential_rejected` (操作要求ならブラウザで操作を済ませてから `--hold required_action`) で消してから起動します。
   - `gateway_session.last_close.code` が 4004。
   - 最初の 1 時間に close 4003 か、`gateway op received op=9 resumable=false` が出た (§15)。
   - `gateway_session.state` が `"stopped_fatal"` で、`state_reason` が `"credential_rejected"`、`"ready_unparsable"`、`"required_action"`、`"closed_after_ready"` (READY から 1 分以内の close 4003 か op 9 `d:false`) のどれか。
   - `gateway_session.state` が `"held"`。
   - `credential.status` が `"rejected"`。
   - `gateway_session.holds.credential_rejected_on_record` が true。
   - `gateway_session.required_action_present` か `gateway_session.holds.required_action_on_record` が true。

   `identifies_last_24h` が 3 以上になったら、止めて原因を調べてください。
4. **計画的な再起動の前に** `ping` の `credential.rotated` を確認してください。true なら READY が token を差し替えており、再起動するとシークレットファイルの古い token で IDENTIFY します (Web クライアントなら捨てている token です)。`gateway_session.holds.credential_rejected_on_record` か `holds.required_action_on_record` が true なら、再起動しても接続しません (`held`)。また、起動後は `gateway_session.heartbeat.last_ack_at` が READY より後になるまで (最大で heartbeat 間隔 1 回分、約 41 秒) 再起動しないでください。IDENTIFY はその ACK で初めて「READY あり」と数えられ、そこまで届かなかった IDENTIFY が 2 回続くと 24 時間 `capped` になります。
5. **切り戻し:** `disabled` にして作り直すだけです。ストアの修復は要りません。ただし記録が残っている場合は別です。操作要求の記録はどのモードでも定期実行を止めたままにし、どちらの記録もどのモードでも、どの token でも IDENTIFY を止めたままにします。解除は上の `gateway-holds clear` で行います。

### 通信量の制限 (traffic policy)

daemon が自分から Discord に送る要求を、次の 3 つの変数で抑えます。
どちらも大文字小文字は区別せず、空は未設定と同じです。不正な値は変数名を示して起動失敗になります。

| 変数 | 意味 | 既定値 |
| --- | --- | --- |
| `DISCORD_THREAD_DISCOVERY` | `off` (アカウント同期の探索でスレッド検索を巡回しない) か `on` (テキスト・アナウンス・フォーラム・メディアの全チャンネルのスレッド検索を巡回する。見つかるスレッドはフォーラム・メディアの投稿を含めてほとんどが「追っていないスレッド」になり、ラウンドの公平レーンには入りません) | `off` |
| `DISCORD_INVENTORY_REFRESH_INTERVAL` | サーバー一覧・チャンネル一覧・DM 一覧をキャッシュから答える期間。`<n>[s\|m\|h\|d]` (単位なしは秒)、1 秒〜365 日 | `24h` |
| `DISCORD_MENTIONS_INBOX` | `on` (`start_account_sync` がラウンドの前にメンション受信箱を読む。25 分に最大 1 回) か `off` (読まない) | `on` |

- `off` でも `list_threads` / `read_thread` で 1 チャンネル分のスレッドは要求時に読めます。
- `start_account_sync(refresh_inventory=true)` は、同じ範囲 (scope key。除外を変えると別の範囲) の前回の探索サイクルの開始がこの期間内なら探索を省き、`inventory_refresh_skipped: {reason, last_refreshed_at, refresh_interval_seconds}` を返します。
  - サーバー一覧か DM 一覧の取得が恒久的に失敗した場合、取得できた部分は期間いっぱい新しいものとして扱い、失敗した一覧だけを最後の失敗から 1 時間後に単独で取り直します。失敗が続いても要求は 1 時間に 1 回です。待っている間は `reason:"listing_retry_pending"` になり、`listing_retry_at` (取り直す時刻) と `listing_retry_operations` (`guild_inventory` / `dm_inventory`) が付きます。
  - 探索が複数ラウンドに分かれる間は、レポートが `inventory_refresh_in_progress: true` になります。これは通常の進行です。予算を増やす理由にはなりません。
  - 開始から 1 期間たっても終わらないサイクルは、サーバー一覧からやり直します。
- 呼び出し側の予算には上限があります。`max_targets` は 25、`max_discovery_http_requests` は 100 までです。
  - 超えた値はエラーにせず上限まで下げます。下げた内容は `budgets.clamped` に記録します。
  - `get_capabilities` は上限を `methods.start_account_sync.ceilings` として返します。
- `list_dms` は前回 Discord から読んだ DM 一覧がこの期間内なら `source:"cache"` で答え、Discord に要求しません。
  - 期間内でも、その後の Gateway READY に一覧にない DM があれば Discord に要求します。
  - Gateway を無効にしている場合、新しい DM チャンネルが一覧に出るのは、期間が過ぎるか在庫の再取得で DM 一覧を読み直したときです。
- ラウンドは、未読のメンションがある対象を DM を含むほかのどの対象よりも先に読みます。どちらのレーンの番よりも前です。
  - 未読のメンションとは、メンション受信箱の poll がその対象に保存した、アカウント自身に宛てた最新のメッセージ (直接のメンションか返信で、キャッシュになかったもの) で、保持している最新メッセージよりも、最新まで届いたページが確認した新着よりも新しいものです。DM やグループ DM でも同じです。
  - 読んだメンションは優先レーンの番として数えます。公平レーンはその分の番を取り返してから、ラウンドの先頭レーンから交互に戻ります。そのため、既定の 10 件のラウンドでメンションが 3 件なら、最初の 3 件がメンションで、公平レーンはどちらのパリティでも 5 件読みます。
  - メンションが優先レーンの取り分 (既定のラウンドで 5 件) を超えると、`max_targets` まで公平レーンの番も使い、公平レーンは残りの番だけになります (メンション 7 件なら 3 件、10 件以上なら 0 件)。各メンションはページを 1 つ読めば先頭から外れるので、これはそのラウンドだけです。ただし、新しくメンションされるチャンネルがラウンドごとに `max_targets` を超え続ける間は、公平レーンは番を得られません。
  - 先に読むのは、アカウント自身へのメンション (`mentions` にアカウントの ID がある) と、アカウントのメッセージへの返信 (転送は除く) だけです。ロールや `@everyone` / `@here` のメンションも poll は保存し、チャンネルの新着も引き上げますが、先頭にはせず、普通の未確認の新着として、新着が新しいチャンネルから順に読みます。直接のメンションのあとに新しい `@everyone` があるチャンネルは、直接のメンションで先頭になり、新着は `@everyone` まで引き上げます。
  - ラウンドがその対象のページを 1 つ読めば、メンションまで届かなくても先頭から外れます。取得の失敗、withheld によるスキップ、常駐セッションが消えたと示した場合も同じです。メンション自体は poll がキャッシュ済みなので、「同じラウンドで読む」とはチャンネルのページ 1 つとそのメンションのことです。
  - 直近 15 分以内に試行した対象は、メンションがあっても従来どおり最後に回します。1 ラウンドに読む件数は変わらないので、リクエスト数も変わりません。
  - 記録はアカウントごとに `account_discovery_checkpoints` のキー `mentioned-v1` に置き、スキーマは変えません。
- 優先レーンでは、DM とサーバー側の未確認の新着 (unseen activity) が交互に並びます。DM が使えるのは優先枠の半分 (端数は切り上げ) までで、サーバー側の新着がなければ空いた枠も DM が使います。
  - 優先枠を使う DM は、未確認の新着がある DM (先頭) と、保持している最新メッセージ (まだ読んでいない DM は既知の `last_message_id`) が直近 7 日以内の DM です。後者は試行の古い順に交代で読みます。Gateway を無効にしていても、こうした DM はおよそ「その数 ÷ 1 ラウンドの DM 枠」ラウンドごとに読みます。
  - 7 日以上動きのない DM は優先枠を使わず、公平レーンの順番で読みます。
  - それ以外の対象は既知の新着が新しい順です。追っていないスレッド (下記) は、その中でも最後に回します。
- 公平レーンは、まだ試行していない対象を先に、その後は最後の試行が古い順に読みます。ただし「追っていないスレッド」は公平レーンに入れません。
  - 追っていないスレッドとは、公開スレッド (種別 11) とアナウンススレッド (種別 10) のうち、次のすべてに当てはまるものです。フォーラムとメディアの投稿も種別 11 のスレッドなので、同じ扱いです。
    - ラウンドで一度も試行していない。
    - 保存済みの Gateway 観測に、追っている形跡がない。形跡とは、既読位置 (ack) のある既読状態と、READY が自分のスレッドメンバー (`member`) 付きで返したスレッドのことです。既読状態は READY の観測 (`account_observations`) と、その後に常駐セッションが保存した行 (`gateway_read_states`) の両方を見ます。既読位置のない既読状態 (メンションだけで作られるもの) は数えません。
  - テキスト・ボイス・アナウンス・ステージチャンネル、DM、グループ DM、非公開スレッド (種別 12)、ラウンドで一度でも試行したスレッドは今までどおり公平レーンで読みます。
  - `read_thread` や `start_sync`、live のメッセージ取得、一括巡回でページを保存しただけのスレッドは、追っている形跡に数えません。2026-12-13 の本番では、ラウンド未試行でページだけ保存済みのスレッドが公開 29,503 件・アナウンス 21 件あり、ほぼすべてが 2026-11-26/27 の一括スレッド巡回によるものでした。
  - 台帳からは消しません。優先レーンには残るので、メンション受信箱の poll で未読のメンションがついたスレッドは同じラウンドで読みます。`channel_ids` で指定したラウンドのように公平レーンの対象が尽きた場合は、残りの番を優先レーンの順で使うので、指定したスレッドはどちらのレーンの番でも読みます。ほかには、優先枠がほかのすべての対象を読んでも余ったときだけ読みます。一度ラウンドで試行したスレッドは、それ以降公平レーンに入ります。`read_thread` / `list_threads` / `start_sync` は影響を受けません。
  - 参加状況を Discord に問い合わせることはしません (`thread-members/@me` も、スレッドごとの GET も送りません)。Gateway を無効にしている間は、最後に保存した READY の観測だけが形跡になります。
  - ねらいは公平レーンの 1 周を短くすることです。2026-12-12 の本番では 139,439 対象のうち 125,667 が未試行の公開・アナウンススレッドで、READY で追っている形跡があるのはそのうち 16〜30 件でした。除くと公平レーンは約 13,800 対象になり、30 分ごとのスケジュールなら約 57 日で 1 周します (以前は約 1.6 年)。実際に観測したスケジュールの約 6 時間ごとでは約 690 日かかります。詳しくは [docs/mcp-to-discord-traffic.md](docs/mcp-to-discord-traffic.md) §7.6 を参照してください。
  - ラウンドの進捗に `candidate_targets_outside_fair_lane` (候補のうち公平レーンから外した数) が、ラウンドの途中にも最後にも付きます。これらの対象は、ラウンドを繰り返しても初回ページを取得しません。
- 在庫更新間隔は、1 サイクル (既定で約 5 ラウンド) より十分長くしてください。短すぎると、サイクルが終わる前にやり直しになり、在庫がいつまでも新しくなりません。
- `get_member` の自分の member もこの期間内ならキャッシュから答えます (保持しているのはロールだけなので `nick` / `joined_at` は null)。
- `get_me` の `GET /users/@me` はプロセスごとに 1 回だけです。
- チャンネル情報 (`GET /channels/{id}`) は、キャッシュにない ID だけ取得してキャッシュに保存します。
  - 記憶するのは、Discord がそのチャンネルを拒否した場合 (コード 50001 / 50013 / 20002、または 404 とコード 10003) だけです。記憶は 1 期間で消えます。
  - コードのない 403 や一時的な失敗は記憶しないので、次の呼び出しで取り直します。
- 起動ログに `thread_discovery` / `mentions_inbox` / `inventory_refresh_interval_secs` が出ます。`get_capabilities` は `traffic_policy` として返します。

#### メンション受信箱 (mentions inbox)

Gateway を無効にしていると、どこでメンションされたかを daemon に知らせるものがありません。スレッドや何か月も読んでいないチャンネルでのメンションは、キャッシュに入りませんでした。そこで `start_account_sync` は、ラウンドの前にアカウントのメンション受信箱を読みます。

- 送る要求は Web クライアントの通知受信箱と同じ形です: `GET /users/@me/mentions?limit=25&roles=true&everyone=true&feature=notifications-inbox`。古いページには `before=` を付けます。
- 頻度は 1 アカウントにつき 25 分に最大 1 回です (30 分ごとのスケジュールなら 1 ラウンドに 1 回)。Web クライアントは接続ごとに 1 回だけ先頭ページを読み、その後は Gateway で受け取ります。daemon の頻度は「アプリを 1 時間に 2 回ほど開き直す人」に相当します。開きっぱなしのクライアントと同等ではありません。
- 初回は最新 25 件の 1 ページだけを読みます。以降は新しい順に読み、前回読んだ最新のメンションに届いたところで止めます。上限は 4 ページで、ページの間隔は 1.5 秒です。途中で失敗した場合は前回の位置を動かさず、次回にもう一度そこまで読みます。
- 間隔は送る前に記録します。期限切れ・クラッシュ・再起動で途中で止まっても、その回の間隔は使ったことになります。時計が戻っても、1 間隔以内の「未来」の記録は直近の poll として扱います。
- 新しいメンションはメッセージとして保存し、そのチャンネルの新着を引き上げます。アカウント自身へのメンションか返信があれば、未読のメンションとして記録します。同じラウンドが、そのチャンネルのページを 1 つ、DM を含むほかのどの対象よりも先に読みます。公平レーンに入らない「追っていないスレッド」でも同じです。ロールや `@everyone` / `@here` のメンションだけのチャンネルは、普通の未確認の新着として読みます。
- キャッシュにあっても同期対象でないチャンネル (`list_threads` や `get_channel` で保存したスレッドなど) は、種別と (スレッドなら) 親チャンネルが分かれば、照会せずに同期対象に加えます。親チャンネルの分からないキャッシュ済みスレッドは照会も追加もせず、新着の印だけを付けます。
- キャッシュにないチャンネル (主にスレッド) は、1 回の poll で最大 5 件まで `GET /channels/{id}` で調べ、同期対象に加えます。アカウント自身へのメンションか返信があるチャンネルを先に、その他を後に、それぞれ新しいメンション順に調べます。残りは次回に回します。除外が 1 件でもあると範囲の分からないチャンネルは保存しないため、照会が一時的に失敗したメンション (5xx やタイムアウト) は次回に回します。
- 除外したサーバー・チャンネルと、実行ポリシーで止めているチャンネルのメンションは保存しません。
- 要求はバックグラウンド優先度で要求予算を通ります。予算が足りなければ何も送らず `paused` を報告し、25 分の間隔も消費しません。
- dry run、bot token、`guild_ids` か `channel_ids` で範囲を絞ったジョブ、`DISCORD_MENTIONS_INBOX=off` のときは読みません。
- 読み取りはジョブの `max_duration_seconds` の内側で行います。途中で期限が来たら止め、ジョブは一時停止します。
- サーバー除外の判定には、メッセージではなくチャンネル自身のサーバーと親チャンネルを使います (メッセージにはサーバー ID が入らないことがあるため)。
- ジョブの進捗に `mentions_inbox` (`status` / `pages` / `stored` / `channels_marked` / `channels_enrolled` など) が付きます。`channels_marked` は、メンションの種類にかかわらず新着を引き上げたチャンネルの数で、先頭にしたチャンネルの数ではありません。
- このエンドポイントが `mentions` フィールドを送るかは確認できていません。フィールドがないと直接のメンションは先頭になりません。そのため、ページのメッセージがすべて `mentions` フィールドを持たない (空の配列ではなく、キー自体がない) とき、poll ごとに 1 回だけ警告 `mentions inbox pages without a mentions field` を出します。件数 (`pages` / `pages_without_mentions_field` / `messages_without_mentions_field`) だけで、ID や本文は出しません。`list_recent_mentions` と `list_mentions` は `mentions_inbox` (`newest_mention_id` / `last_success_at` / `covers_oldest` など) を返します。`newest_mention_id` より新しいメンションは、まだキャッシュにないかもしれません。

#### 要求予算 (request budget)

daemon が送る REST 要求は、tool 呼び出しもバックグラウンドジョブも、すべて 1 つの予算を通ります (定数で、設定項目ではありません)。

- バースト 10、その後は毎分 15 (4 秒に 1 回)、持続で毎時 180。どちらの枠も満杯から始まるので、どの 1 分でも約 25、どの 1 時間でも最大約 360 (静かな時間の後の最初の 1 時間だけ) が上限です。バックグラウンドジョブは、バーストのうち 3、毎時のうち 30 を tool 呼び出しのために残します。
- tool 呼び出しは、10 秒以内に枠が空くなら待ちます。それより先なら何も送らずに断ります。キャッシュで答えられる読み取りは `source:"cache"`、`stale:true`、`fallback_reason:"bridge_rate_limited"`、`retry_after_ms` 付きでキャッシュを返し、それ以外は `code:"bridge_rate_limited"` (`error_source:"rate_limit"`、`retryable:true`) で失敗します。
- バックグラウンドジョブは予算が空くのを待ち、待ちきれなければ一時停止します (`status:"paused"`、`pause_reason.code:"bridge_rate_limited"`)。ターゲット・チャンネル・discovery の資源は失敗扱いにしません。
  - 残しておく枠 (バースト 3、毎時 30) は tool 呼び出しのための下限で、補充分の取り分ではありません。そのためバックグラウンドだけでも daemon 全体の上限に届きます (静かな時間の後の最初の 1 時間で約 330、その後は毎時 180)。
- 再試行も予算を通ります。Discord が 429 を返した後の再試行を予算が断った場合は、その 429 (`code:"rate_limited"`) で終わります。`bridge_rate_limited` は「何も送っていない」ことだけを意味します。
- 同じ優先度・パス・クエリの要求が同時に重なった場合は 1 回だけ送り、答えを共有します。
- `recent_messages` / `messages_before` / `messages_after` は、同じ読み取り (同じチャンネル・カーソル・件数) を 10 秒以内に繰り返すと、Discord に送らず直前の答えを返します (`source:"cache"`、`stale:false`、`cache_reason:"answered_within_window"`、`answered_ms_ago`)。Web クライアントも、1 チャンネルの再取得を 10 秒に 1 回までにしています。読めなくなったチャンネルにはこの答えを返しません。
- `get_capabilities` の `traffic_policy.request_budget` に設定と今使える枠数が出ます。`get_sync_status.metrics` に `budget_refusals` / `budget_waits` / `budget_wait_ms` / `coalesced` が出ます。

docker compose では `.env` に書きます (例: `DISCORD_THREAD_DISCOVERY=on`)。
詳細と要求数の見積もりは [docs/traffic-policy.md](docs/traffic-policy.md) を参照してください。

---

## アカウント全体の読み取り基盤

`get_read_state` は Discord Gateway READY 由来のチャンネル通知件数・既読位置・
更新バージョンを返します。未取得は null、確認済みゼロだけが 0 です。サーバー画面の
バッジはブラウザで集計されるため、直接取得値としては返しません。
`start_account_sync` は台帳上の未取得対象から公平に初回取得・バックフィル・増分取得を
進め (追っていないスレッドは、メンションなどの新着がある場合か指定された場合に読み、ほかには優先枠が余ったときだけ読みます)、`get_account_coverage` が列挙不足・履歴不明・失敗・鮮度を示します。
状態取得の既定は集計のみです。詳細は `include_details=true` または `channel_id` を指定し、
返された `next_cursor` を同じ対象範囲へ渡します。最大100対象/ページで、未取得をゼロ扱いしません。
`get_read_state` は既定で固定snapshotを使い、続きは `refresh=false` で取得します。
`DISCORD_GATEWAY_OBSERVATION=disabled` のとき、および credential 拒否か操作要求の記録があるときは、`refresh=true` でも Gateway に接続せず、保存済みの観測に `refresh_skipped` を付けて返します。`persistent` のときは常駐セッションの値を返します。
`pagination_mode="live"` を指定すると従来のLIVEページングを使えます。
同期は対象・除外・通信／本文／時間予算を指定でき、`dry_run=true` は無通信のpreviewです。
`patch_inbox_state` はrevision付き部分更新、`notification_outbox` は永続dedup・claim・配送結果の記録を提供します。
どちらもDiscordへの送信を行いません。
取得対象を証明できない間はアカウント全体の complete は false です。
`list_mentions` のページは永続スナップショットで固定されます。スナップショットは走査開始時の除外設定の件数を記録し、
その後に除外が追加されると古い `next_cursor` は `invalid_params` になります。
`record_inbox_state` は通知・保留・対応・完了の明示的なローカル確認を、Discord既読と
独立して記録します。Discordへの通知送信やACKは行いません。

仕様・実現範囲・残る制約は [account reading contract](docs/account-reading-contract.md)、[受入結果](docs/integration-acceptance.md)、
取得元は [browser API evidence](docs/browser-api-evidence.md) を参照してください。

## MCP tools

すべて read-only です。出力は巨大な生 JSON ではなく正規化された最小限のフィールドです。

| tool | 引数 | 概要 |
| --- | --- | --- |
| `get_me` | — | 自分の ID / ユーザー名 (`{"me":{...}}`)。Discord への要求はプロセスごとに 1 回 |
| `get_capabilities` | — | 認証方式ごとの対応可否・制約の一覧 (`gateway_observation` を含む) |
| `get_read_state` | `guild_id?`, `channel_id?`, `refresh=true`, `limit=50`, `cursor?` | Discord由来の件数・既読位置・バージョン (最大100対象/ページ)。Gateway 観測停止中と、credential 拒否・操作要求の記録がある間の `refresh=true` は保存済みの観測に `refresh_skipped` を付けて返す |
| `get_account_coverage` | `guild_id?`, `channel_id?`, `include_details=false`, `limit=50`, `cursor?` | 台帳の集計。詳細は対象指定・ページング |
| `start_account_sync` | `max_targets=10` (上限 25), `page_size=50` (1..=100、送信は最大50), `refresh_inventory=true`, `max_discovery_http_requests=100` (上限 100) | 未確認優先の公平な永続同期ラウンド。在庫の再取得は `DISCORD_INVENTORY_REFRESH_INTERVAL` ごとに最大 1 サイクル、スレッド巡回は `DISCORD_THREAD_DISCOVERY=on` のときだけ |
| `cancel_sync` | `job_id` | ローカル同期取消 |
| `record_inbox_state` | `channel_id`, `message_id`, 通知・対応・完了の確認情報 | 既読と独立したローカル記録 |
| `list_guilds` | — | 参加中サーバーの列挙 `{"guilds":[{"id","name"}],"cache_write":{...}}`。保存は1トランザクションで、`cache_write` は `ok` / `partial` (`saved`・`failed` 件数付き) / `failed` (保存を確認できない。commit 済みの場合もあり再実行は安全) |
| `list_channels` | `guild_id` | チャンネル列挙 (活動ID・ID由来の時刻・取得時刻・情報源を含む) |
| `list_dms` | — | DM / Group DM の列挙 (channel_id / participants / last_message_id)。前回の取得が在庫更新間隔内なら無通信で `source:"cache"` を返す。一時障害時も最後に観測した一覧を `source:"cache"` で返す |
| `list_changed_channels` | `guild_id?`, `limit=50`, `cursor?` | 保存済み活動IDと同期カーソルの比較 (未同期・活動更新、HTTPなし) |
| `recent_messages` | `channel_id`, `limit=50` (1..=100) | 最近のメッセージ取得。1 回の取得は live・キャッシュとも最大 50 件で、実際の件数上限を `effective_limit` で返す。保存に失敗しても live のページを返し `cache_write` で報告。一時障害時はキャッシュ (`stale:true`) |
| `messages_before` | `channel_id`, `before_message_id`, `limit=50` | 過去方向ページング。保存失敗は `cache_write` で報告。一時障害時はキャッシュ (`stale:true`) |
| `messages_after` | `channel_id`, `after_message_id`, `limit=50` | 差分取得 (前回以降の新着)。保存失敗は `cache_write`、保存済み範囲を読めない場合は `coverage.error` で報告し live のページは返す。一時障害時はキャッシュ (`stale:true`、`next_after_message_id` は入力IDのまま、キャッシュ閲覧は `cache_next_after_message_id`) |
| `get_message` | `channel_id`, `message_id` | メッセージ 1 件 (返信先をキャッシュ優先で解決して内包)。一時障害時は同一チャンネルのキャッシュ |
| `message_context` | `channel_id`, `message_id`, `before=20`, `after=20` (各 0..=50) | 指定メッセージと前後の会話。中心と前後ページの保存結果を `cache_write` で集計。一時障害時はキャッシュ |
| `get_message_raw` | `channel_id`, `message_id` | 元 API レスポンスの原文 + 正規化結果 (空本文調査用) |
| `get_attachment` | `channel_id`, `message_id` | 添付ファイルのメタデータと取得 URL |
| `get_message_events` | `channel_id`, `message_id` | メッセージに紐づく予定イベント。呼ぶたびに 1 要求 (他のツールや同期からは呼ばない) |
| `list_mentions` | `guild_id?`, `channel_id?`, `after?`, `before?`, `limit=50`, `refresh?`, `next_cursor?` | 自分宛てメンション受信箱 (direct / reply / role / everyone を区別)。除外対象はSQLで走査前 (LIMIT前) に除かれる。1リクエスト全体に60秒の絶対期限 (RPC期限80秒より手前) があり、ID解決・`refresh`・走査・カバレッジ・エンリッチ・スナップショット保存が共有する。`refresh=true` は合計20秒まで (期限が近ければ短縮)、未試行チャンネルは `refresh_budget_exhausted` として記録。走査15秒・エンリッチは走査開始から20秒まで、キャッシュが混雑していても期限前に部分結果を返す (`time_budget` / `coverage_time_budget` / `enriched=false`)。スナップショットを期限内に保存できない場合は1ページ目のみ `snapshot_unavailable:true`、`has_more:false`、`next_cursor:null` で返す。切断されたリクエストはスナップショットを書かない。スナップショット最大2 MiB (超過分は古いヒットから落とし `response_truncated` で報告) |
| `list_recent_mentions` | `since_message_id`, `before_message_id?`, `guild_id?`, `channel_id?`, `limit=20` | 高速なキャッシュ限定確認。直接メンション・返信のみ、除外対象を除いた最大200候補走査 (除外行込みで1ページ最大250,000索引エントリ)、本文プレビュー、JSON最大12 KiB。2秒で SQL を中断して読み取り接続を返し `RECENT_MENTIONS_TIMEOUT`、空き接続がなければ即 `CACHE_BUSY`。MCP待機最大3秒 |
| `list_replies` | 同上 | 自分への返信の一覧。キャッシュ済み返信先の作者で証明した場合は `classification_evidence.reply_target_author_source="cached_target_row"` (`reply_to.referenced` は観測どおり null のまま) |
| `search_messages` | `query`, `guild_id?`, `channel_id?`, `author_id?`, `after?`, `before?`, `limit=50`, `refresh?`, `next_cursor?` | SQLite FTS5 による全文検索 (キャッシュ対象)。`coverage` を読めない場合は `coverage.error`。`refresh` で取得したページの保存結果は `cache_write` (refresh なしは `null`)、保存失敗でも既存キャッシュを検索 |
| `search_server_side` | `query`, `channel_id`, `offset`, `limit`, `sort?`, `sort_order?`, `next_cursor?` | Discord 検索 (1 チャンネル限定)。`query` は自由文のみで、`from:`・`mentions:`・`has:`・`before:`・`after:`・`during:`・`in:`・`pinned:` を含むと送信前に `invalid_params`。サーバーのチャンネルは guild 検索を `channel_id` で絞り、DM / グループ DM はチャンネル検索。`limit` は送らず 1 ページ 25 件、`next_cursor` は 25 刻み、`offset` (RPC のみ) は 25 の倍数。Discord が索引作成中 (HTTP 202 / code 110000、または件数なし) なら 0 件ではなく retryable な `index_not_ready` (`retry_after_ms` 付き、daemon 内では再試行しない)。ヒットの保存結果は `cache_write` |
| `read_thread` | `thread_id`, `limit=50` | スレッド読み取り (最大 50 件、`effective_limit` を返す)。スレッド情報とメッセージページの保存結果を `cache_write` で集計 (`partial` は `saved`/`failed` 件数付き)。保存に失敗しても live の結果を返す |
| `list_threads` | `channel_id`, `guild_id?`, `filter?` (archived/all), `limit=50`, `cursor?` | 親チャンネルのアーカイブ済みスレッド検索 (1ページ25件、active・joined・guild単独は未対応) |
| `get_member` | `guild_id`, `user_id?` | サーバー内の自分の member / roles。観測が在庫更新間隔内なら無通信でキャッシュ (ロールのみ) を返す |
| `get_sync_status` | `guild_id?`, `channel_id?`, `include_details=false`, `limit=50`, `cursor?` | キャッシュの集計。詳細は対象指定・ページング |
| `start_sync` | `scope?`, `guild_id?`, `channel_ids?`, `max_messages?`, `refetch_before?` | 最新ページ取得、または `scope="refetch"` で旧行のメタデータを限定再取得 |
| `get_sync_progress` | `job_id` | 同期ジョブの進捗 (成功 / 失敗 / 次カーソル) |

メッセージの正規化スキーマ (v2):

```json
{
  "id": "123",
  "channel_id": "456",
  "guild_id": "789",
  "author": {"id": "111", "name": "example"},
  "timestamp": "2026-10-05T00:00:00.000000+00:00",
  "edited_timestamp": null,
  "message_type": 19,
  "content": "message",
  "content_kind": "text",
  "metadata_state": "available",
  "mentions": [{"id": "222", "name": "bob"}],
  "mention_roles": ["333"],
  "mention_everyone": false,
  "reply_to": {"message_id": "42", "status": "resolved", "referenced": {"id": "42", "content": "...", "author": {"id": "111", "name": "example"}}},
  "thread": {"id": "789", "name": "...", "parent_id": "456", "archived": false},
  "attachments": [
    {"filename": "notes.txt", "url": "https://cdn.discordapp.com/...", "content_type": "text/plain", "size": 12345}
  ],
  "embeds": [
    {"title": "title", "description": "desc", "url": "https://..."}
  ],
  "reactions": [{"name": "👍", "count": 2}],
  "pinned": false
}
```

フィールドの意味と欠損理由:

- `content` は Discord の本文そのまま。空文字は「本当にテキストが無い」場合のみ。
- `content_kind` は空本文の理由: `text` / `empty` / `attachment_only` /
  `embed_only` / `system` / `forwarded` / `unknown` (正規化前の原文が非文字列)。
- `reply_to` は非返信なら `null`。返信なら `status` で参照先の状態を返す:
  `resolved` (本文を内包) / `deleted` (削除の明示的な観測) /
  `forbidden` / `bot_only` / `not_observed` (取得ページに対象なし) /
  `unavailable` (その他の取得失敗) / `resolution_budget_exhausted` (呼び出し単位の
  返信先解決予算 (ポリシー確認・キャッシュ参照・Discord 取得を合わせて合計5秒、
  取得は最大5件) を超えたため未取得) / `unknown` (未取得)。
  返信先はまずローカルキャッシュ (同一チャンネルの完全な行) から解決し、無い場合だけ
  Discord に問い合わせます。キャッシュ fallback の応答ではキャッシュのみで解決します。
  返信先の解決が予算切れでもメッセージ本体は常に返ります。
- `mentions` / `mention_roles` / `mention_everyone` は API のまま。ロール名の
  解決は `get_member` や `list_mentions` の `matched_role_ids` を使う。
- `metadata_state="requires_refetch"` は旧行等の情報不足です。空のmentionsや
  返信なしを確認済みと解釈せず、再取得状態と合わせて扱ってください。
- 添付はメタデータ + URL のみ。`get_attachment` もファイル本体を取得せず、
  添付と転送スナップショット内の添付メタデータを返します。

ページングと範囲情報はツールごとの契約です。`messages_after` は専用の
`next_after_message_id` を返します。次の呼び出しの `after_message_id` に
その値を渡してください。境界は排他的で、返却は新しい順です。カーソルは
返却された最大ID、空ページなら入力IDです。`has_more=true` は満杯の
ページに対する保守的な判定で、次のページが空になる場合があります。
このツールに `next_cursor` 引数・返却値はありません。

`messages_after.covered_from` / `covered_to` は今回のページの最小・最大
メッセージIDで、空ページでは両方 `null` です。`coverage.ranges` は保存済みの
観測範囲、`coverage.gaps` はその間の未証明区間、`coverage.has_gaps` は
その有無を示します。`coverage.complete` は現在 `false` です。gapがない
ことや空ページだけでは、境界の外側も含めた全履歴の網羅を保証しません。
受信箱の `next_cursor` と、差分取得の `next_after_message_id` は別契約です。

`list_channels` は `last_message_id` / `last_activity_at` を明示的に返し、
不明・適用外なら `null` にします。nullは「投稿がない」の証明ではありません。
`last_activity_at` はメッセージID由来の作成時刻で、編集・削除時刻では
ありません。`last_fetched_at` と一覧の `fetched_at` は今回の取得時刻です。
`last_message_id_source` は `discord` / `cache` / `unknown` で、`cache` は
今回のAPIに活動IDがなく保持済みの値を利用したことを示します。

`list_changed_channels` は HTTP を呼ばず、保存済みの活動IDと同期カーソルを
比較します。先に `list_channels` を呼ぶと活動情報を更新できます。
`reason="never_synced"` は古いチャンネルでも同期カーソルが未記録の状態、
`reason="newer_activity"` は観測した活動IDが同期カーソルより新しい状態です。
取得時刻が今だから新着、という判定ではありません。編集・削除もこの判定だけ
では検出できません。

### 受信箱の対象と確認範囲

`guild_id` と `channel_id` を同時指定すると両方に一致する投稿だけを扱います。
所属が判明している別サーバーのチャンネルやDMは `scope_mismatch` になります。
所属不明の行を指定サーバーの投稿として補完せず、`messages_scope_unverified`
とcoverageの理由で未確認を示します。チャンネルを省略した場合の対象は
キャッシュで知られているチャンネルで、サーバー全体の発見・完全性を保証しません。

`after` / `before` はRFC3339の時刻として比較し、両境界を含みます。
同一時刻の指定は可能で、`after > before` は引数エラーです。
自分の投稿を一律に除外する仕様はなく、自分宛てと判定できる投稿も対象です。

結果の `coverage.requested_window` が今回の条件、`checked_ranges` /
`uncovered_ranges` がその条件に対するメッセージIDの確認済み・未証明区間です。
時刻境界のミリ秒内にある全IDを保守的に含めるため、サブミリ秒の指定でも
境界ミリ秒全体の取得証拠を要求します。全キャッシュの範囲は別の
`coverage.cached_history` にあり、今回の時刻範囲の確認証拠とは区別します。

`coverage.complete=true` は、明示した1チャンネルの閉じた時刻範囲をID取得
証拠がすべて覆い、メタデータ・判定・サーバー所属に未確認がない場合だけです。
`observation_scope="cached_observations"` であり、最新の編集・削除や全履歴の
完全性は保証せず、`history_complete` は常にfalseです。
空結果は `checked.messages_classified` と要再取得・判定不明の件数、
`coverage.reasons` を合わせて確認してください。詳しい契約は
[Inbox query contract](docs/inbox-query-contract.md) を参照してください。

### スレッド列挙の範囲

`list_threads` は親チャンネルを指定し、種別0/5/15/16の確認後に
`GET /channels/{id}/threads/search` を Web クライアントのアーカイブ一覧と同じ形
(`archived=true&sort_by=last_message_time&sort_order=desc&limit=25&offset=N`) で使います。
親チャンネルの種別はキャッシュから確認し、キャッシュにない場合だけ `GET /channels/{id}` を 1 回送ります。
このため列挙できるのはアーカイブ済みスレッドだけです。`archived` / `all` を扱い、
`all` は `active_threads_not_listed` を理由に含めます。`active`・guild単独・`joined`・
未対応の親種別は専用エラーになります。
1ページは常に25件で `effective_limit` を返し、`next_cursor` は同じ親・フィルタ
のオフセット継続用です。以前の並び順で数えた旧形式のカーソルは `invalid_cursor` になります。

アクティブなスレッドは、追加のリクエストなしで次の 2 経路から見つかります。
取得済みの親チャンネルのページにスレッドの開始メッセージがあれば、そのスレッドを
キャッシュし、親が台帳にあるアカウントの同期対象に加えます。もう 1 つは Gateway
の観測です (`persistent` では常駐セッションが `THREAD_CREATE` なども取り込みます)。
`persistent` でセッションが live の間は、サーバー購読を送らないため、理由は
`active_threads_without_guild_subscription` になります。
`DISCORD_GATEWAY_OBSERVATION=disabled` のとき (と `persistent` で live でないとき) は `list_threads` と
`get_account_coverage` の理由に `active_threads_unobserved` が付き、フォーラムの投稿や、
開始メッセージが取得済みページの外にあるスレッドはアーカイブされるまで見えません。検索中の変更に対する固定スナップショットではありません。
オフセット上限に達しても最後のページは返し、`has_more=true` /
`next_cursor=null` / `search_window_exhausted=true` で未取得の続きを示します。
ルートと上限は [Discord OpenAPI仕様](https://github.com/discord/discord-api-spec/blob/main/specs/openapi.json)
にある契約に基づきますが、その仕様だけでユーザー認証の可否は証明できません。
今回のユーザー認証による実機検証は未完了です。

RPC失敗には `data.error` と互換用のJSON文字列 `message` があり、
`error_source` / `code` / `operation` / `retryable` を確認できます。
`operation` は呼び出したツール名、外部GETの詳細は `request_operation` です。
SQLiteスキーマ不整合は `CACHE_SCHEMA_MISMATCH` / RPC `-32004` /
`retryable=false` として返し、一般的な接続不能と区別します。

ユーザー認証での `get_message`、返信先解決、`message_context` の対象取得、
`get_message_raw`、`get_attachment` は GET履歴の `around` ページから
チャンネルとIDが一致するメッセージを選びます。対象が返らない場合は
`message_not_observed` として報告し、削除済みとは推測しません。通常の
権限不足とDiscordのBot専用エラー20002は、それぞれ `forbidden` / `bot_only`
として識別できます。これらの取得は既読変更・送信を行いません。

### 旧キャッシュのメタデータ再取得

`get_sync_status.messages_requiring_refetch` が残っている場合、次のように
対象を絞って同期ジョブを開始します。1ジョブの取得試行上限は既定100件、
`max_messages` で1〜1000件を指定できます。

```json
{"scope":"refetch","channel_ids":["200"],"max_messages":100}
```

`start_sync` の `job_id` を `get_sync_progress` に渡し、`attempted` /
`refetched` / `remaining` / `remaining_channels` / `failures` /
`next_refetch_before` を確認します。
`paused` は上限に達して未処理が残る状態、またはキャッシュの一時的な失敗
（`CACHE_BUSY` / `CACHE_DEADLINE_EXCEEDED`、`retryable: true`）で中断した状態、
`done_with_gaps` は取得不能等が残る状態です。一時的な失敗で中断した場合、
保存に失敗した行のカーソルは進まないため、返された `next_refetch_before` で
続行するとその行から再試行します。`failed`（再試行不可のキャッシュエラー）は
先に原因を解消してください。
続きを取得する際は、同じ対象で `next_refetch_before` のマップを
`start_sync.refetch_before` にそのまま渡します。各チャンネルの値は最後に
試行したメッセージIDで、それより古い未取得行を取得します。失敗した新しい
行を飛び越えて進めますが、その行の要再取得状態は保持します。
`refetch_before` を省略すると、失敗行も含め全残件を新しい順に再試行します。
保存済みの再取得成功行はどちらの場合も対象から外れます。再起動後も行の更新は
保持されますが、ジョブIDはプロセス内だけ有効なため新しいジョブを開始します。
明示的な継続には、呼出し側で保存した `next_refetch_before` を使ってください。
このマップは `scope="refetch"` 専用で、チャンネルID・メッセージIDは数値文字列です。

`max_messages` と `refetch_before` は現在のソースに実装されています。
クライアントの古いツール定義だけでは稼働環境の実装有無を判断できません。
更新後に新しい `tools/list` で両プロパティを照合してください。
`refetch` 以外の同期スコープは対象ごとに最新50件を取得する処理で、
全履歴バックフィルや指定期間の同期は行いません。

この処理は既存行のメタデータだけを再取得します。取得不能行は要再取得の
まま保持し、本文から空のmentions等を捏造しません。再取得待ちが0件でも、
未取得の履歴範囲がないとは限らず、coverageをcompleteにはしません。
本番での全件再取得や陽性メンション・返信の実機検証は別途必要です。

### 受け入れテストの流れ

```text
「Example Guildというサーバーを探して」      → list_guilds
「generalチャンネルを探して」        → list_channels
「最近の発言を50件読んで」           → recent_messages
「会議予定について話していたメッセージを探して」 → search_messages
「その発言の前後20件を読んで」       → message_context
```

### 受け入れ基準 (自分宛て受信箱・差分同期)

以下は実機で照合する受入項目です。ローカルのモックテスト成功を、実機での
陽性検出・429・編集削除検出・再起動継続の検証済みとは扱いません。

1. **既知の自分宛てメンションを発見** — 対象チャンネルを指定した
   `list_mentions` が `matched_by: "direct"` を返す。未取得範囲も確認する。
2. **返信先を取得** — `list_replies` / `get_message` が
   `message.reply_to.referenced` に参照先本文と投稿者を内包し、削除済み・
   権限不足・未取得は `reply_to.status` で区別する。
3. **ロールメンションの本人適用を判定** — `get_member` のロール一覧と
   `matched_by: "role"` の `matched_role_ids` を突き合わせて判定できる。
4. **再起動後に続きから取得** — 呼出し側が差分の `next_after_message_id`
   または再取得の `next_refetch_before` を保持して再開し、既存行を保つ。
5. **編集・削除・取得不能を区別** — 再取得した編集の `edited_timestamp` と
   取得失敗を確認する。差分ページや最新50件だけで全編集・削除の自動検出を
   保証しない。削除tombstoneは明示的な観測に対して保持される。
6. **確認済み範囲を数値で提示** — 差分ページの `covered_from` / `covered_to`、
   `coverage.ranges` / `gaps` / `has_gaps` と `get_sync_status` の
   `cached_messages` / `channels_tracked`。観測範囲と全履歴の網羅は区別する。

読むだけの操作では Discord の既読状態が変わらないことは read-only 保証
(GET のみ・ack API なし) で担保しています。

### 空本文の診断手順

取得は成功したのに `content` が空、という場合の切り分け:

1. 同じメッセージ ID で `get_message_raw` を呼ぶ。`raw` が Discord の
   元レスポンス、`normalized` が MCP 返却、Discord 画面と三者照合できる。
2. `raw.content` が本当に空で `fields_present` に `attachments` / `embeds` /
   `message_snapshots` / `type` があれば、正当なシステム投稿・転送・
   添付のみの可能性が高い (`content_kind` が `system` / `forwarded` /
   `attachment_only` / `embed_only` になる)。
3. `raw.content` に本文があるのに `normalized.content` が空なら正規化の欠落。
   この場合は不具合として報告してください。
4. `raw` 自体が取れない (403 / 20002 / transport) なら取得失敗であり、
   空本文として扱ってはいけない。`error_source` / `discord_code` /
   `retryable` が原因を返す。

---

## ローカル開発

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all
```

daemon + MCP を手元で動かす:

```bash
# 1. daemon (別ターミナル)
DISCORD_TOKEN_FILE=./secrets/discord_token \
DISCORD_READER_SOCKET=/tmp/discord-reader.sock \
DATABASE_URL=/tmp/discord.sqlite3 \
cargo run -p discord-reader-daemon

# 2. MCP (別ターミナル)
DISCORD_READER_SOCKET=/tmp/discord-reader.sock \
MCP_LISTEN_ADDR=127.0.0.1:3000 \
cargo run -p discord-reader-mcp
```

動作確認:

```bash
curl -s http://127.0.0.1:3000/healthz
curl -s http://127.0.0.1:3000/readyz

curl -s -X POST http://127.0.0.1:3000/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"0"}}}'
```

### MCP client への登録例

**OpenCode** (`~/.config/opencode/opencode.json`):

```json
{
  "mcp": {
    "discord": {
      "type": "remote",
      "url": "http://127.0.0.1:3000/mcp",
      "enabled": true
    }
  }
}
```

**Claude Desktop / Cursor** など Streamable HTTP 対応クライアントでも
`http://127.0.0.1:3000/mcp` を指定してください。stdio 経由で使いたい場合は
`mcp-proxy` 等で Streamable HTTP に変換してください (本リポジトリは stdio を
実装していません)。

ChatGPT の場合は上記「ChatGPT (Secure MCP Tunnel) セットアップ」の通りです。

---

## データベースとキャッシュ

SQLite (`DATABASE_URL`, Docker では `/data/discord.sqlite3`) にキャッシュします。

既存DBは起動時にバックアップを取得してトランザクション内で現在のスキーマ (v8) へ移行します。
v8 は常駐 Gateway セッション用の 5 テーブルを追加するだけですが、v7 から上げるときも DB 全体のバックアップ
(`VACUUM INTO`) を DB と同じ場所に書きます。本番 DB は約 30 GB なので、同じファイルシステムに約 30 GB の空きと、
その書き込み時間 (その間 daemon は応答しません) が必要です。デプロイ前に `df` で確認してください。
古いバイナリは v8 の DB を開けないので、切り戻すにはこのバックアップを戻します。
旧行のメンション・返信情報は要再取得として区別し、同期範囲は推測しません。
接続先・バージョン・移行履歴の確認方法と制約は
[SQLite cache upgrades](docs/database-upgrades.md) を参照してください。
**credential は保存しません。**

```sql
CREATE TABLE guilds (id TEXT PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE channels (id TEXT PRIMARY KEY, guild_id TEXT, name TEXT,
                       kind INTEGER NOT NULL, parent_id TEXT, topic TEXT);
CREATE TABLE users (id TEXT PRIMARY KEY, username TEXT, global_name TEXT);
CREATE TABLE messages (id TEXT PRIMARY KEY, channel_id TEXT NOT NULL, guild_id TEXT,
                       author_id TEXT, timestamp TEXT NOT NULL,
                       edited_timestamp TEXT, content TEXT NOT NULL);
CREATE VIRTUAL TABLE messages_fts USING fts5(message_id UNINDEXED, content,
                                             tokenize = 'trigram');
```

- メッセージと FTS 行はアプリケーションコードで同一トランザクションに書き込み、
  再取得時に FTS 行を置換 (編集の反映)
- 取得は遅延的: `recent_messages` 等で要求された分だけ Discord へ取りに行って保存
- 常時クロールは行わない。明示的なアカウント同期ラウンドは保存済み台帳・カーソルから再開する

### Lazy fetching

```text
recent_messages 要求 → Discord GET → SQLite 保存 → 返却
messages_before 要求 → before=<message_id> GET → 保存 → 返却
search_messages 要求 → SQLite FTS 検索 → 結果を返却
                        (refresh=true かつ channel_id 指定時のみそのチャンネルを追加取得)
```

### 検索について

- FTS5 の **trigram** トークナイザを使用。日本語など空白で区切られない言語でも
  部分一致でヒットします (3 文字以上)。
- 3 文字未満のクエリや、FTS がヒットしない場合は `LIKE` の部分一致にフォールバック。
- クエリ内の FTS 構文 (`"`, `*`, `NEAR`, `OR` など) はエスケープして文字列として扱います。
- `relevance` は FTS5 `bm25()` の符号反転値 (大きいほど良い)。
- **検索できるのはキャッシュ済みメッセージだけです。** 未取得の履歴は
  `messages_before` 等で取得してから検索してください。

---

## Unix socket RPC

`discord-reader-daemon` と `discord-reader-mcp` の間は JSON Lines over Unix domain socket
(`0660`, 所有者は同一 UID) です。

```json
{"id":1,"method":"recent_messages","params":{"channel_id":"123","limit":50}}
{"id":1,"result":{"channel_id":"123","messages":[...]}}
```

公開RPCメソッドは上記のツール一覧に対応します。書き込みメソッドは存在しません。
失敗時はJSON-RPCの `error.code` と `error.data.error` に原因を返し、
`error.message` にも同じ構造化情報をJSON文字列として含めます。
MCPでは `isError=true` の結果内に、`error_source` / `code` / `operation` /
`retryable` / `message` を返します。

---

## ログ

`tracing` を使用し、以下は出力しません。

- Discord credential / Authorization ヘッダ (debug レベルでも redact)
- HTTP リクエストヘッダ一式
- DM 本文の不必要に多いダンプ (取得したメッセージをログに流さない)

`RUST_LOG` でレベル調整できます (例: `RUST_LOG=debug`)。既定は `info` です。
ただし次のクレートは `RUST_LOG` に関係なく `warn` 以上に固定します。
`RUST_LOG` とは別のフィルタで上限をかけているため、`RUST_LOG=trace` や
`tungstenite::protocol=trace` のようなモジュール単位の指定、span フィルタでも
解除できません。

| プロセス | 固定するクレート | 理由 |
|---|---|---|
| daemon | `tungstenite` / `tokio_tungstenite` | trace で Gateway フレームを出力し、Identify には token が含まれる |
| daemon | `hyper` / `hyper_util` / `h2` / `reqwest` | debug/trace でヘッダや本文を出しうる |
| MCP | `rmcp` | debug/info イベントにツール引数・結果が含まれる |
| MCP | `hyper` / `hyper_util` / `h2` | debug/trace で受信ヘッダを出しうる |

加えて、Discord への `Authorization` ヘッダ値は sensitive 指定にしてあり、HTTP 層の
Debug 出力でも伏せられます。
ANSI カラーは標準出力が端末のときだけ有効になり、`docker compose logs` や
journald には制御文字が混ざりません。

### 起動・停止

- 起動時に設定の要約を 1 行出します。daemon は version / token 種別 (`User`/`Bot`) /
  credential の取得元 (`token-file` / `systemd-credential` / `environment`) /
  Discord 同時リクエスト数 / DB パス / socket パス / RPC deadline、
  MCP は version / listen / socket / allowed hosts 数 / daemon 呼び出しタイムアウトです。
  token の値は出しません (テストで担保)。
- 停止時は理由 (`SIGTERM` / `SIGINT` / `rpc server stopped`) を出します。MCP は
  シグナル受信後 5 秒の猶予を置いてから残りの MCP セッションを閉じます。

### RPC ごとのログ

daemon は RPC が終わるたびに 1 行 (`rpc completed`) を出します。

| フィールド | 内容 |
|---|---|
| `method` | 既知のメソッド名。未知のメソッドは `unknown`、`id` なし通知は `notification`、解釈できない行は `invalid_request` |
| `elapsed_ms` | dispatch にかかった時間 |
| `outcome` | `ok` / `error` (通知は `completed`) |
| `rpc_code` / `error_code` | JSON-RPC の `error.code` と `error.data.error.code` |
| `http_status` / `discord_code` | Discord のエラー (`error_source=discord`) のときだけ。送信されなかった呼び出しは空 |

レベルは通常 `INFO`、10 秒超またはタイムアウト系エラー (`DAEMON_DEADLINE_EXCEEDED`、
`*TIMEOUT*`) は `WARN`、`ping` (healthcheck) は `DEBUG` です。
パラメータ・エラーメッセージ・応答本文は出しません。

MCP 側は daemon 呼び出しごとに 1 行 (`daemon rpc finished`) を出します。`outcome` は
`ok` / `remote_error` / `timeout` / `unavailable` / `protocol_error` で、呼び出し側が
待つのをやめた場合 (例: `list_recent_mentions` の 3 秒上限) は `abandoned` (`WARN`) です。

### account sync のログ

`start_account_sync` のジョブは scoped sync と同様に経過をログに出します。
出すのは job ID・件数・状態・経過時間だけで、channel / guild / user ID や名前、
本文は出しません。

| メッセージ | レベル | 主なフィールド |
|---|---|---|
| `account sync started` | `INFO` | `job_id` / `max_targets` / `max_discovery_http_requests` / `max_body_http_requests` / `max_messages` / `max_duration_seconds` / `refresh_inventory` / `thread_discovery` |
| `mentions inbox polled` | `INFO` | `job_id` / `status` / `pages` / `mentions_new` / `stored` / `channels_marked` / `channels_enrolled`。ラウンドの前にメンション受信箱を読んだ |
| `mentions inbox pages without a mentions field` | `WARN` | `pages` / `pages_without_mentions_field` / `messages_without_mentions_field`。受信箱のページのメッセージがすべて `mentions` フィールドを持たなかった (poll ごとに 1 回) |
| `account inventory refresh skipped` | `INFO` | `job_id` / `last_refreshed_at` / `reason` (`refreshed_within_interval`、`listing_retry_pending`、`persistent` で常駐セッションが在庫を保っているときは `gateway_session_inventory`) / `listing_retry_at` (一覧の取り直しを待つときだけ)。在庫が新しいため探索を省いた (レポートの `inventory_refresh_skipped`) |
| `account discovery finished` | `INFO` | `tasks` (実行した discovery 操作数) / `http_attempt_upper_bound` / `failures` / `withheld` / `pending` / `budget_blocked` (1 操作も実行できなかったとき、または要求予算に断られて止まったときに 1) / `cycle_complete` |
| `account sync progress` | `INFO` | 10 ターゲット試行ごと: `attempted` / `succeeded` / `failed` / `remaining_due` (このラウンド開始時の候補のうち未試行・未 withheld の数) |
| `account sync round finished` | `INFO` | `status` / `candidates` / `attempted` / `succeeded` / `failed` / `withheld` / `remaining_due` / `messages_saved` |
| `account sync finished` / `paused` / `cancelled` | `INFO` | `status` / `elapsed_ms` / `attempted` / `synced` / `failed`。時間予算切れ (`code=budget_timeout`) は `paused` |
| `account sync failed` | `WARN` | `status=failed` / `elapsed_ms` / `code` / `http_status` / `discord_code` |

scoped sync の失敗 (`scoped sync failed`, `WARN`) も `code` / `http_status` /
`discord_code` を出します。

### Discord のエラーと credential のログ

ログには route のテンプレート (rate limit の bucket key、ID なし)、ステータス、
Discord の `code`、200 文字までの `message` だけを出します。本文全体、ID 入りのパス、
ヘッダ、token、Gateway フレームの中身は出しません。Gateway フレームについては op 番号と種類だけを出します。

| メッセージ | レベル | 主なフィールド |
|---|---|---|
| `discord answered with an error` | 404 は `DEBUG`、それ以外 (401/403/5xx など) は `WARN` | `route` / `status` / `discord_code` / `discord_message` |
| `discord answered 429` | `WARN` (試行ごと) | `route` / `wait_ms` / `attempt` / `priority` / `global` |
| `Discord rejected the credential; ...` | `ERROR` (プロセスで 1 回だけ) | REST: `route` / `http_status` (本文を読む前に記録するため `discord_code` は出ません。直後の `discord answered with an error` に出ます)、Gateway: `close_code` |
| `discord request not sent: the credential was rejected earlier` | `DEBUG` | `route` |
| `request budget spent; request not sent` | `INFO` | `route` / `priority` / `retry_after_ms` |
| `gateway closed the session` | `WARN` | `close_code` / `reason` (100 文字まで) |
| `gateway invalidated the session` / `gateway requested a reconnect` / `gateway stopped acknowledging heartbeats` | `WARN` | — |
| `gateway refused the websocket upgrade` | `WARN` | `http_status` |
| `gateway op sent` | `INFO` | `op` / `kind` (`heartbeat`、`identify`、`resume`、`qos_heartbeat`)。daemon が送ったフレームごとに 1 行出します。常駐セッションと `on_demand` の短いセッションの両方が対象で、中身は出しません |
| `gateway op could not be sent` | `WARN` | `op` / `kind` |
| `gateway close sent` / `gateway close could not be sent` | `INFO` / `WARN` | `close_code` (daemon が送った close) |
| `gateway close echoed` | `INFO` | — (Discord が先に close したときの応答です。WebSocket ライブラリは daemon のコードを使わず、Discord のコードをそのまま返します。直前の `gateway closed the session` に Discord のコードが出ます) |
| `gateway op received` | `INFO` | `op`。常駐セッションが受け取った dispatch (op 0) 以外の op ごとに 1 行です (最初のフレームが正しい HELLO でないときも出します)。正しい HELLO では `heartbeat_interval_ms`、op 9 では `resumable` も出します。heartbeat の間隔が 41.25 秒なら、送受信を合わせて 1 日約 4,200 行です |
| `gateway READY received` | `WARN` | `auth_token_present` / `auth_token_rejected` (`auth_token` が使える token でない) / `required_action_present` (真偽値のみ) |
| `Discord issued a replacement token at Gateway READY ...` | `WARN` | — (新しい token に切り替えたとき 1 回) |
| `Discord requires an action of the account; stopping the gateway session` | `WARN` | — (常駐セッションが操作要求で止まるとき) |
| `gateway hold recorded` / `gateway hold is still being recorded; ...` / `gateway hold could not be recorded; ...` | `INFO` / `WARN` / `ERROR` | `hold` (`credential_rejected` か `required_action`)。Gateway セッション、`on_demand` の 1 回限りのセッション、REST の 401 のどれでも出ます |

### タイムアウトとキャンセル

時間上限は内側ほど短くしてあり、上流が諦める前に構造化エラーが返ります。

| 層 | 上限 |
|---|---|
| daemon の RPC deadline | 80 秒 (`DISCORD_READER_RPC_DEADLINE_SECS` で変更可) |
| MCP → daemon 呼び出し (接続リトライ込み) | 85 秒 (`list_recent_mentions` は 3 秒) |
| 上流 MCP コネクタ | 90 秒 |

- deadline を超えた RPC は打ち切られ、`error.code = -32008`、
  `error.data.error.code = "DAEMON_DEADLINE_EXCEEDED"`、`stage: "rpc"`、
  `elapsed_ms` / `deadline_ms` を返します。`retryable` は副作用のない
  メソッドで `true`、`start_sync` などジョブ起動・ローカル状態更新では `false` です。
  起動済みのバックグラウンドジョブは別タスクなので打ち切られません。
- deadline を 85 秒以上にすると MCP 側が先に `DAEMON_TIMEOUT` を返します。
- 各 RPC のキャッシュ (SQLite) 処理は blocking スレッドで予算付きに実行します
  (参照 5 秒、書き込み 10 秒、`search_messages` などの大きな照会 20 秒)。
  他のジョブが書き込みロックや読み取り接続を占有していても RPC deadline と切断検知は
  止まらず、予算切れは retryable な `CACHE_BUSY` / `CACHE_DEADLINE_EXCEEDED`
  (`error.code = -32004`) で返ります。打ち切られた RPC のキャッシュ処理も中断されます。
- Discord から取得したデータの保存は best-effort です。`list_guilds` / `read_thread` /
  `search_server_side` / `recent_messages` / `messages_before` / `messages_after` /
  `message_context` (および `refresh` 付き `search_messages`) は保存に失敗しても live の結果を返し、
  `cache_write: {status: "ok"|"partial"|"failed", code, retryable}` で保存結果を示します
  (`partial` には `saved` / `failed` の件数が付きます)。
  返信プレビューは live 取得した時点で添付し、保存は残り予算内で行います
  (保存失敗は `cache_writes_failed` としてログに数えるだけで、プレビューは失われません)。
  ログの `live_lookups_attempted` は試行数、`live_lookups_resolved` は成功数です。
- クライアントが接続を閉じた RPC は、結果を待たずにその場で打ち切ります
  (`client disconnected; rpc cancelled` を `WARN`)。書き込み側だけを閉じた
  (`shutdown(SHUT_WR)`) クライアントには、送信済みの全リクエストへの応答を返します。
- 1 接続上のリクエストは順に処理します。処理中に届いた次の行は失われず、
  現在の応答の後に処理されます。

---

## テスト

| 領域 | 内容 |
| --- | --- |
| HTTP write 防止 | `POST`/`PUT`/`PATCH`/`DELETE` は必ずエラー。`DiscordRequest` は全 variant が GET、パスは相対・スキーマ/`..` なし、悪意ある ID は拒否 |
| credential 漏洩 | `Token` / `DiscordClient` / `DaemonApi` の Debug・Display・Serialize・RPC 出力・エラー文言に credential が含まれない |
| FTS | 保存したメッセージのキーワード検索 (日本語/英語)、複数語 AND、FTS 構文の無害化、フィルタ |
| pagination | `before` message ID による過去ページング (SQLite + HTTP 両方) |
| RPC | ping、未知メソッド拒否、limit 検証、ソケット権限 (0660)、socket round trip |
| MCP | 全 tool の存在と read-only 性 (write 動詞なし)、input schema の必須項目、limit 検証、RPC クライアントの挙動 |

---

## 設計判断 (合理的デフォルト)

- **依存**: tokio / reqwest(rustls) / serde / thiserror / tracing / rusqlite(bundled,
  FTS5 有効) / rmcp(MCP 公式 Rust SDK) / axum。Discord 専用 crate は使わず、
  必要な read-only エンドポイントだけを reqwest で実装。
- **MCP transport**: Streamable HTTP (`POST /mcp`)。stdio は非対応 (tunnel-client の
  要件が HTTP のため)。
- **RPC**: JSON Lines。単純でデバッグしやすく、Unix socket の権限制御と組み合わせる。
- **`limit` の上限**: `recent_messages` / `messages_before` / `read_thread` は 100、
  `search_messages` は 200、`message_context` の前後は各 50。範囲外はツールエラー。
- **同時 HTTP リクエスト数**: 4 (`DISCORD_MAX_CONCURRENT_REQUESTS` で変更可)。
- **`list_guilds`**: Discord API の 1 ページ (最大 200 サーバー) のみ取得。ページング
  パラメータは RPC に持たせていない (参加サーバー数が 200 を超えるケースが稀なため)。
- **受信箱のタイムスタンプ比較**: RFC3339の時刻としてオフセット・秒未満を含め
  比較する。`after` / `before` は包含境界。
- **`message_context` の順序**: `before` / `after` とも古い順に整列し、
  `before ++ message ++ after` で会話として読めるようにしている。
- **`refresh`**: `search_messages` の追加取得は明示オプトイン。想定外の通信を発生させない。

---

## 未実装 / 今後の作業

- Gateway の継続イベント購読・Resume は未実装 (`get_read_state` の明示的 READY 取得は対応)
- `list_guilds` のページネーション (`before` / `after`) の MCP 暴露
- 参加済み・非公開スレッド専用の列挙 (archived検索は対応、実機確認は未完了)
- スレッド全量バックフィル、スレッドメンバー情報
- 添付ファイル本体の取得 (メタデータのみ対応)
- Embed のフィールド / 画像 / 動画などの詳細抽出 (テキストのみ対応)
- 複数ボット/アカウントの同時運用

---

## Discord API 上の既知の制約

- ユーザートークンでの利用は Discord 規約上のリスクあり (冒頭参照)。
- `GET /users/@me/guilds` は 1 リクエスト最大 200 件。全件取得はページングが必要。
- `GET /channels/{id}/messages` は 1 リクエスト最大 100 件。
- user account の rate limit は bot より厳しく、違反するとロックアウトされやすい。
  本実装 (`discord-api::rate_limit`) の挙動:
  - 同時リクエストは 4 (設定可)。cooldown 待ちや 429 後の待機中は permit を保持しない。
  - bucket key は route template + major parameter (`/channels/{id}/…` は channel ID、
    `/guilds/{id}/…` は guild ID)。`/users/@me/guilds/{guild.id}/member` は全 guild で共有扱い。
    ログ・エラーの `operation` は従来どおり ID を含まない route template。
    `X-RateLimit-Bucket` の hash 学習は行っていない。
  - 429 は `Retry-After` ヘッダーと本文 `retry_after` の長い方を採用し (上限 1 時間)、
    `X-RateLimit-Global: true` / `X-RateLimit-Scope: global` / 本文 `"global": true`
    なら全リクエストを止める。最終試行 (3 回目) の 429 は待たずに返す。
  - 優先度: `execute` / `execute_for` は interactive (待機予算 10 秒、全体期限 25 秒)、
    `execute_background` / `execute_for_background` は background (待機予算 60 秒、全体期限 90 秒)。
    background は `max(1, n-1)` 個までしか permit を使えず、interactive が permit 待ちの間は
    短く譲る。同時数 1 の場合は予約なし。
  - 予算を超える待機は即座に `rate_limited` (`retry_after_ms` 付き、retryable) で失敗し、
    全体期限超過は `deadline_exceeded` (retryable)。
  - metrics: `rate_limit_hits` (429 回数)、`rate_limit_waits` / `rate_limit_wait_ms` (429 後の待機)、
    `rate_limit_pre_waits` / `rate_limit_pre_wait_ms` (送信前の既知 cooldown 待ち)、
    `rate_limit_fast_fails` (予算超過で即失敗)。
  - daemon 全体の要求予算 (`discord-api::request_budget`) は、各試行を送る前に通します。
    詳細は [要求予算](#要求予算-request-budget) と docs/traffic-policy.md。
- `search_messages` はローカルキャッシュ検索であり、Discord のサーバーサイド検索は
  使っていない (Discord 側の検索は `search_server_side`)。
- メッセージ ID (snowflake) は時系列順と一致するが、桁数が異なる ID の辞書順比較は
  行わず、数値比較で整列している。
