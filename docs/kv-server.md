# KV サーバ（`server` モジュール）

単一ノードの Fortis KV サーバ。Raft（単一 voter）と公開 KV API（[kv-api-protocol.md](kv-api-protocol.md)）を
1 プロセスで待ち受け、k8s の probe 用に HTTP の health エンドポイントも出します。

recl からは [`RECL_STORAGE=fortis-remote`](../../../recl/docs/fortis-remote.md) で接続します。

## コンテナイメージ

リポジトリ直下の `Dockerfile` が `:server:installDist` と `:backup:installDist` をビルドして実行します（uid 10001、データは
`/var/lib/fortis` に `VOLUME` 宣言）。バックアップ CLI は `/opt/fortis-backup/bin/backup` に同梱する
（使い方とダンプ形式は [backup.md](backup.md)）。`.github/workflows/build-image.yml` が main の変更を
`harbor.kigawa.net/library/fortis-server:<sha>` に push します（`HARBOR_PASS` が必要）。

```sh
docker build -t fortis-server:local .
docker run --rm -p 7443:7443/udp -p 8081:8081 \
  -v $PWD/tls:/certs:ro -v fortis-data:/var/lib/fortis \
  -e FORTIS_DATA_DIR=/var/lib/fortis \
  -e FORTIS_NODE_ID=kv-server \
  -e FORTIS_TLS_CERT=/certs/server.pem \
  -e FORTIS_TLS_KEY=/certs/server-key.pem \
  -e FORTIS_TLS_CA=/certs/ca.pem \
  -e FORTIS_ALLOWED_PRINCIPALS=recl \
  fortis-server:local
```

## 起動

設定はすべて環境変数です。必須項目が欠けていると fail-closed で起動しません（エラーはどの変数かを示します）。

| 変数 | 必須 | 内容 |
| --- | --- | --- |
| `FORTIS_DATA_DIR` | ✅ | レプリカの書き込みディレクトリ。既定の単一レンジでは直下に log / state / snapshot を置き、複数レンジ（`FORTIS_RANGES`）では `nodes/<nodeId>/ranges/<rangeId>/` の下にレンジごとの `raft.log` / `raft.state` / `raft.snapshot` を置く。mvcc の複数レンジでは跨レンジ `SubmitTxn` 用のジャーナル Group `kv-transaction-journal` も同じ下に置く。`FORTIS_VALUE_ENGINE=mvcc-disk` では各レンジのディレクトリの `mvcc/` に永続 MVCC の `base` / `tail` を置く |
| `FORTIS_NODE_ID` | ✅ | このノードの nodeId。サーバ証明書の `fortis://raft/<nodeId>` SAN と一致すること |
| `FORTIS_TLS_CERT` | ✅ | サーバ証明書チェーンの PEM |
| `FORTIS_TLS_KEY` | ✅ | 上記の **PKCS#8** 秘密鍵 PEM（暗号化鍵は未対応） |
| `FORTIS_TLS_CA` | ✅ | クライアント証明書を署名するルート CA の PEM |
| `FORTIS_ALLOWED_PRINCIPALS` | ✅ | 許可する principal のカンマ区切り一覧（空は拒否） |
| `FORTIS_VALUE_ENGINE` | | Value エンジン: `mvcc`（既定、メモリ上の履歴を Raft ログ・スナップショットで復元）、`mvcc-disk`（履歴を `mvcc/base` + `mvcc/tail` に永続化。[永続 MVCC エンジン](persistent-mvcc-engine.md)）、または `merkle`（重複排除型 Merkle Storage。[KV API プロトコル](kv-api-protocol.md) 10 節のサブセットを提供） |
| `FORTIS_KV_HOST` | | KV の待ち受けアドレス（既定 `0.0.0.0`） |
| `FORTIS_KV_PORT` | | KV のポート（既定 `7443`、QUIC = UDP） |
| `FORTIS_HEALTH_HOST` / `FORTIS_HEALTH_PORT` | | health の待ち受け（既定 `0.0.0.0:8081`、TCP） |
| `FORTIS_SNAPSHOT_INTERVAL_SECONDS` | | スナップショット間隔（既定 `300`） |
| `FORTIS_MVCC_GC_RETAIN_REVISIONS` | | リーダーが定期 MVCC GC で残す版の窓（Raft log index の差、既定 `10000`）。`-1` で GC を無効にする。スナップショット間隔ごとに `latest - 窓` 未満を圧縮する（[MVCC 契約](mvcc-contract.md)） |
| `FORTIS_PEERS` | | 自分以外の全 voter を `nodeId=host:port` のカンマ区切りで列挙。空（既定）は単一ノード |
| `FORTIS_METRICS` | | probe ポートの `GET /metrics` を出すか（既定: 出す）。`false` / `0` / `off` で無効 |
| `FORTIS_REQUEST_LOG` | | KV API の要求単位の構造化ログを出すか（既定: 出さない）。要求 1 件ごとに `kv request request_id=... kind=... response=... code=... duration_ms=... principal=...` を INFO で出す。`true` / `1` で有効。流量に注意。key / value は出さない |
| `FORTIS_RANGES` | | 複数レンジ構成。`rangeId=startHex..endHex` のカンマ区切り（例: `left=..80,right=80..`）。先頭の start と末尾の end は省略可。隣接・重複・ギャップ・全域カバーを検証する。未指定なら全キー範囲を担う単一レンジ `default` |
| `FORTIS_PEER_HOST` / `FORTIS_PEER_PORT` | | Raft ピア RPC の待ち受け（既定 `0.0.0.0:7444`、QUIC = UDP。KV とは別ポート） |
| `FORTIS_RAFT_CONNECT_TIMEOUT_MS` | | ピア接続タイムアウト（既定 `5000`） |
| `FORTIS_RAFT_REQUEST_TIMEOUT_MS` | | ピア RPC タイムアウト（既定 `2000`） |
| `FORTIS_ELECTION_TIMEOUT_MIN_MS` / `FORTIS_ELECTION_TIMEOUT_MAX_MS` | | 選挙タイムアウトの範囲（既定 `150` / `300`。ランダムに選ぶ） |
| `FORTIS_HEARTBEAT_INTERVAL_MS` | | リーダーのハートビート間隔（既定 `50`。選挙タイムアウトの最小より短く） |

```sh
./gradlew :server:installDist
FORTIS_DATA_DIR=/var/lib/fortis \
FORTIS_NODE_ID=node-1 \
FORTIS_TLS_CERT=/etc/fortis/tls/server.pem \
FORTIS_TLS_KEY=/etc/fortis/tls/server-key.pem \
FORTIS_TLS_CA=/etc/fortis/tls/ca.pem \
FORTIS_ALLOWED_PRINCIPALS=recl \
./server/build/install/server/bin/server
```

## 証明書

- **サーバ**: SAN に `fortis://raft/<nodeId>` を **1 つ**。クライアントは接続時にこの nodeId を
  `FORTIS_NODE_ID`（＝接続先 nodeId）と照合するので、一致しないと繋がりません。
- **クライアント**: SAN に `fortis://client/<principal>` を **1 つ**。principal はここから導出し、
  リクエストに載せられた principal は無視します。
- 両者とも同じ `FORTIS_TLS_CA` で検証します（mTLS 必須）。
- Raft peer 用の証明書と KV 用は役割が違うので、`fortis://raft/...` の証明書で KV クライアントにはなれません
  （`UNAUTHENTICATED`）。ALPN も `fortis-kv/1`（KV）と peer 用で別です。

## health probe

QUIC は UDP なので kubelet から直接は確かめられません。TCP で別ポートを出します。

| パス | 応答 |
| --- | --- |
| `GET /health` | 常に `200 ok`（プロセスが応答できること） |
| `GET /ready` | 全レンジでリーダーになり KV サーバが受け付け中なら `200`、そうでなければ `503` |
| `GET /metrics` | Prometheus text 形式のメトリクス（`FORTIS_METRICS=false` で無効。既定は有効） |

`/metrics` はレンジごとの値に `range` ラベルを付けて出します。トランザクション計（`fortis_raft_txn_*`）はノード単位なので `range` ラベルを付けません。

| 名前 | 種別 | 内容 |
| --- | --- | --- |
| `fortis_raft_*` | counter / gauge | `RaftMetrics` の各値（`raft.` → `fortis_raft_`、カウンタは `_total` 付き）。`applied_entries` / `proposals_submitted` / `read_index_requests` / `snapshots_taken` / `snapshots_sent` / `snapshots_installed` / `compactions` / `leader_changes` / `current_term` / `commit_index` / `last_applied` / `current_role`（0=フォロワー、1=候補者、2=リーダー）/ `replication_lag` |
| `fortis_raft_txn_*` | counter | トランザクション計（ノード単位、`range` ラベルなし）。`fortis_raft_txn_prepared_total` / `fortis_raft_txn_committed_total` / `fortis_raft_txn_aborted_total` / `fortis_raft_txn_lock_waits_total` |
| `fortis_kv_requests_total{kind,response}` | counter | KV API の要求数。`kind` は要求の型（`Submit` / `GetWithRevision` / `Scan` など）、`response` は応答の型（`Stored` / `Value` / `Error` など） |
| `fortis_kv_request_duration_seconds{kind,response}` | histogram | KV API 要求の処理時間（秒）。`kind` / `response` 別に `_bucket{le}`（上限は 0.5ms〜5s と `+Inf`）・`_sum`・`_count` を出す。ReadIndex・合意・fsync を含む壁時計時間 |
| `fortis_kv_errors_total{kind,code}` | counter | 型付きエラー（[KvResponse.Error](kv-api-protocol.md)）の応答数。`code` は `KvErrorCode`（`NOT_LEADER` / `UNAVAILABLE` / `DEADLINE_EXCEEDED` / `INVALID_ARGUMENT` / `UNAUTHENTICATED` / `PERMISSION_DENIED` / `PROTOCOL_VERSION_UNSUPPORTED` / `INTERNAL`）。エラーが無いときは family ごと出ない |
| `fortis_kv_is_leader{range}` | gauge | このノードがそのレンジのリーダーなら `1` |
| `fortis_kv_ready` | gauge | `/ready` が `200` のとき `1` |
| `fortis_kv_info{node,ranges,value_engine,peers}` | gauge | 起動構成（常に `1`） |

probe ポートは認証しません。メトリクスに載るのは term・index・件数などの統計だけですが、プローブとスクレイプが届く範囲にだけ公開してください。

## 挙動

- **単一ノード（`FORTIS_PEERS` が空）:** peerIds は空で、peer RPC は使わない（`request` は即エラー）。
  起動時に選挙を1回起こして必ずリーダーになる。リーダーになれなければ起動に失敗します。
- **複数ノード（`FORTIS_PEERS` に全ピアを列挙）:** 各ノードはピア RPC（QUIC、[peerPort]）を待ち受け、
  選挙タイマ（ランダムな選挙タイムアウト＋定期ハートビート）でリーダーを選ぶ。
  起動直後はフォロワーで、`/ready` はリーダーになるまで `503` を返す。
  過半数（3 ノードなら 2 ノード）が応答しないと書き込みは進まない（Raft の quorum）。
  リーダーを落としても残りの過半数で新しいリーダーが選ばれ、データは残る。
- **KV API は全ノードで待ち受ける。** 書き込みの `Submit` はフォロワーでも受け付け、キーの担当レンジの
  リーダーへ 1 ホップ転送して確定する（転送先がリーダーでなくなっていれば `NOT_LEADER` がそのまま返る）。
  読み取り（`GetWithRevision` / `Lookup` / `Scan`）と、転送経路が無い構成（単一ノード）では、
  リーダー以外への要求は `NOT_LEADER`（リーダーヒント付き）で拒否する。
  recl の `fortis-remote` はヒントを追って再送するので、クライアント側の変更は要らない（`FORTIS_NODES` に全ノードを列挙するだけ）。
- **writer ロック。** 起動時に `FORTIS_DATA_DIR` で `JvmExclusiveFileOwner` を取り、取れるまで
  WAL / ログを開きません。別プロセスが保持している場合は
  `Another durable writer owns replica directory: ...` で失敗します。
  ロック取得直後、WAL / ログを開く前に `verifyDirectorySyncSupport()` でディレクトリ flush の対応を
  確認し、非対応環境では `Directory sync is not supported for ...` で失敗します（[io-durability.md](io-durability.md) 3 節）。
  クローズ（SIGTERM / SIGINT）でロックを解放します。
- **複数レンジ（`FORTIS_RANGES`）。** レンジごとに独立した Raft Group（ログ・永続状態・スナップショット・
  状態機械・選挙）を起動し、ピア RPC は 1 つの QUIC サーバ上でグループ ID 付きのフレームに多重化する。
  スナップショット保存・ログ圧縮・定期 MVCC GC はデータレンジに加えてトランザクション・ジャーナル Group も対象にする。
  単一キーの操作と、単一レンジに収まる batch / prefix scan はキーから担当 Group を解決して振り分ける。
  `Submit` でレンジを跨ぐ batch や、複数レンジに跨る prefix（空 prefix を含む）の `Scan` は
  `INVALID_ARGUMENT` で拒否する（[KV API プロトコル](kv-api-protocol.md) 4 節）。`RangeScan` は全レンジを
  横断して処理する。レンジを跨ぐ一括更新は `SubmitTxn` で受け付け、mvcc エンジンではトランザクション・
  ジャーナル Group（レンジ ID `kv-transaction-journal`。データレンジと同じ名前空間に永続ファイルを置き、
  `rangeIds`・`/metrics` の range・probe の readiness には含めない）の 2PC で確定する
  （[kv-transaction-protocol.md](kv-transaction-protocol.md)）。ジャーナルのフォロワーに届いた
  `SubmitTxn` は既知のジャーナルリーダーへ 1 ホップで転送され、転送先ノードの KV サービスが処理する。
  2PC の参加者提案（PREPARE / COMMIT_PREPARED / APPLY）は、ジャーナルリーダーのコーディネーターが
  自分でリーダーでない参加レンジのリーダーへ 1 ホップ転送する（案 2）。
  転送が無い構成や参加レンジのリーダーが不明な間は `NOT_LEADER`（ジャーナルのリーダーへのヒント）や
  `Unavailable` を返す。
  リーダー判定はレンジごとに行われ、`NOT_LEADER` のヒントもそのレンジのリーダーを指す。
  構成は静的で、実行中の split / merge や再配置には対応しない（全ノードで同じ値を指定する）。
- **単一レンジ `default` の互換性。** `FORTIS_RANGES` を省略したときは、永続ファイルの配置
  （直下の log / state / snapshot）とピア RPC の形式（従来の単一 Group フレーム）を変えない。
  既存の配置から複数レンジへ移行するには、単一レンジのデータを移行する必要がある（未提供）。
- **認可は allow-list のみ。** namespace RBAC と証明書ローテーションは [#34](https://github.com/kigawa-net/fortis/issues/34)。

## クローズ時の順序

`close()` は次の順に閉じ、途中で失敗しても後続を止めません（例外は抑止して最後に投げます）。

1. スナップショットループを止め、リーダーなら遅れている最終スナップショットを書き出す
2. KV サーバを停止（新しい接続を受け付けない）
3. ピア RPC サーバを停止し、ピアへのチャネルを閉じる
4. health（`/health` / `/ready` / `/metrics`）を閉じる
5. 各レンジの Raft ランタイムを逆順に停止し、続いてトランザクション・ジャーナル Group を停止
6. writer ロックを解放

## k8s へのデプロイ

マニフェストは [kigawa-net/kigawa-net-k8s](https://github.com/kigawa-net/kigawa-net-k8s) の `fortis/` にあります。
専用 namespace `kigawa-net-fortis` で StatefulSet × 3（`FORTIS_PEERS` で複数 voter 化済み、
fortis#86）が動き、内部 CA＋URI SAN 付き証明書は `ClusterIssuer` 方式で発行します。
CA 証明書（cert-manager namespace）と ArgoCD Application 定義は AppProject の許可外のため
GitOps 管理外で、各1回だけ手動適用しています。recl は別 namespace から headless Service の
DNS で接続します。

## 未整備（このモジュールの範囲外）

- 複数レンジ構成は静的なもののみ。実行中の split / merge・再配置や、単一レンジからのデータ移行は未提供
- `Submit` によるレンジ境界をまたぐ一括更新は不可（`INVALID_ARGUMENT`）。跨ぐ場合は `SubmitTxn`（ジャーナル 2PC。
  ジャーナルと参加レンジのリーダーが別ノードでも、クライアント提案はジャーナルリーダーへ、
  参加者提案は各レンジのリーダーへ 1 ホップ転送して確定する。転送先のリーダーが不明な間
  （選挙の過渡期など）は `Unavailable` を返し、同じ要求の再送で収束する）か、レンジごとに分けた提交が必要
- 証明書ローテーションと namespace RBAC は #34
