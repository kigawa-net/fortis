# 運用手順（`server` モジュール）

Fortis KV サーバ（単一ノード / 3 voter の HA / 複数レンジ）の日常運用と障害時の初動をまとめる。
設定値そのものは [kv-server.md](kv-server.md)、ダンプの形式は [backup.md](backup.md)、
プロトコルは [kv-api-protocol.md](kv-api-protocol.md) を参照。設計上の理由は [architecture.md](architecture.md)。

この文書はコードの挙動に対応することを優先する。対応していない操作は「未対応」として書き、
手順をでっち上げない。未対応を減らすことは [roadmap.md](roadmap.md) の残件。

## 1. 日常の確認

| 対象 | 見方 |
| --- | --- |
| `GET /health`（TCP） | 常に `200`。プロセスが応答できること（liveness） |
| `GET /ready`（TCP） | そのノードが**全レンジで**リーダーなら `200`、それ以外は `503`。フォロワーが `503` なのは正常 |
| `GET /metrics`（TCP） | Prometheus text 形式。内容は [kv-server.md](kv-server.md) の「health probe」 |
| ログ | 既定は WARN / ERROR のみ。`FORTIS_RAFT_LOG=true` で DEBUG まで出す（選挙・複製の切り分け用。流量に注意） |
| 要求ログ | 既定は出さない。`FORTIS_REQUEST_LOG=true` で要求 1 件ごとに `kv request request_id=... response=... code=... duration_ms=...` を INFO で出す（流量に注意）。クライアントの `requestId` と突き合わせて、失敗した要求がサーバでどう扱われたかを追える。key / value は出さない |

主要なシリーズと読み方:

| シリーズ | 読み方 |
| --- | --- |
| `fortis_kv_ready` | 1 ノードに付き 1 系列。全ノードが `0` のまま続くとリーダー不在（2 節） |
| `fortis_kv_is_leader{range}` | レンジごとのリーダー。クラスタ全体で各レンジの合計が常に 1 が正常 |
| `fortis_raft_current_role{range}` | `0`=フォロワー、`1`=候補者、`2`=リーダー。`1` が続くと選挙が決まっていない |
| `fortis_raft_commit_index` / `fortis_raft_last_applied` | リーダーの `commit_index` と各フォロワーの `last_applied` の差が複製の遅れ |
| `fortis_raft_leader_changes_total` | 増え続けるとリーダーが不安定（4.4） |
| `fortis_raft_snapshots_sent_total` / `fortis_raft_snapshots_installed_total` | 遅れたフォロワーや再参加したノードがスナップショットで追従すると増える |
| `fortis_kv_requests_total{kind,response}` | `response="OutcomeUnknown"` / `Unavailable` が増えると確定できていない（4.2） |
| `fortis_kv_request_duration_seconds{kind,response}` | 要求の処理時間（秒）のヒストグラム。`histogram_quantile(0.99, sum by (le) (rate(fortis_kv_request_duration_seconds_bucket[5m])))` などで p99 を見る。書き込みは合意と fsync を含むためディスクや過半数の遅延に敏感。閾値は実測 baseline（[benchmark.md](benchmark.md)）の後に決める |

probe ポートは認証しない。kubelet と Prometheus が届く範囲にだけ出すこと。

## 2. 警報の推奨

| 条件 | 意味 | 初動 |
| --- | --- | --- |
| クラスタ全ノードの `fortis_kv_ready` が `0` のまま 1〜2 分継続 | リーダー不在。過半数停止か、選挙が決まらない | 各ノードの `/health` と Pod 状態、ピア RPC（UDP `FORTIS_PEER_PORT`）の到達性、`FORTIS_RAFT_LOG=true` のログ |
| 同じ `range` の `fortis_kv_is_leader` の合計が 2 以上の状態が 1 分以上続く | 選挙安全性の違反（本来起きない。リーダー交代の瞬間だけ重なることはある） | 該当ノードのログとメトリクスを保全して報告する。書き込みを止める |
| `fortis_raft_leader_changes_total` が継続的に増える | リーダーの頻繁な交代 | 4.4 |
| `fortis_raft_commit_index` − フォロワーの `fortis_raft_last_applied` が大きいまま | 複製の遅れ。ネットワークかディスク | 遅れているノードの CPU / ディスク、`snapshots_sent_total` |
| `fortis_kv_requests_total{response="OutcomeUnknown"}` や `response="Unavailable"` が増える | 提案が確定できない、読み取りを確定できない | タイムアウト設定（`FORTIS_RAFT_REQUEST_TIMEOUT_MS` など）と過半数の生存 |
| データディレクトリの使用率 | 書き込み不能になると提案が確定しない（8 節） | ノードのディスク警報と連動させる |

`response="Error"` には `NOT_LEADER`（リーダーへリダイレクトされた通常動作）も含まれるので、
単独では異常を意味しない。コード別の内訳は `fortis_kv_errors_total{kind,code}` で見る。
`NOT_LEADER` の増加は通常動作、`UNAUTHENTICATED` / `PERMISSION_DENIED` は証明書と
`FORTIS_ALLOWED_PRINCIPALS` の設定違い、それ以外のコードの増加は 9 節を確認する。

## 3. 起動・停止

### 3.1 起動

設定に不備があると `refused to start: ...` を出して終了します（設定の欠落は exit 2、起動中の失敗は exit 1）。

| メッセージの例 | 原因 |
| --- | --- |
| `... (set FORTIS_...)` | 必須の環境変数が無いか空 |
| `FORTIS_RANGES must cover the key space: ...` | レンジ構成に隙間・重なりがある、または全域を覆っていない |
| `FORTIS_HEARTBEAT_INTERVAL_MS must be less than FORTIS_ELECTION_TIMEOUT_MIN_MS` | タイマー設定の矛盾 |
| `Another durable writer owns replica directory: ...` | 別プロセスが同じ `FORTIS_DATA_DIR` を掴んでいる（前の Pod が残っているなど）。ロックはプロセス終了で解放される |
| `Replica data root must be an existing non-symlink directory` | `FORTIS_DATA_DIR` がシンボリックリンク。実ディレクトリを渡す |
| `Directory sync is not supported for ...` | この JDK / OS / FS はディレクトリ flush 非対応（fail closed）。ローカル FS と対応 JDK を使う（[io-durability.md](io-durability.md) 3 節） |
| `could not read X.509 certificates` / `must contain a PKCS#8 "BEGIN PRIVATE KEY" block` | 証明書か秘密鍵の形式（7 節） |
| クライアント側で証明書エラー | サーバ証明書の SAN `fortis://raft/<nodeId>` と `FORTIS_NODE_ID` が一致していない。クライアントは接続先 nodeId と SAN を照合する |

### 3.2 停止

SIGTERM / SIGINT で `close()` が走る。順序は [kv-server.md](kv-server.md) の「クローズ時の順序」。
**リーダーの停止時は最後にスナップショットを書く**ので、状態が大きいと終了まで時間がかかる。
`terminationGracePeriodSeconds` に余裕を持たせる（目安 60 秒以上。実際の停止時間を見て調整）。

リーダーを止めると、残りの過半数で選挙が決まるまで（`FORTIS_ELECTION_TIMEOUT_MIN_MS`〜`MAX_MS`、
既定 150〜300 ms + 提案の確定）書き込みと線形化可能な読み取りが止まる。クライアント側は
`NOT_LEADER` のヒントで新しいリーダーへ再送する（`FORTIS_NODES` に全ノードを列挙しておくこと）。

### 3.3 ローリング再起動（バージョンアップ・設定変更）

1 台ずつ行い、再参加を確認してから次へ進む。

1. 対象がリーダーなら、停止後に別ノードで `/ready` が `200` になるのを待つ
2. 再起動したノードの `/health` が `200` で、`fortis_raft_last_applied{range}` がリーダーの `fortis_raft_commit_index{range}` に揃うのを待つ（フォロワーの `/ready` は `503` のままが正常）
3. 次のノードへ

単一レンジ `default` の構成はピア RPC の形式が従来どおりなので、旧バージョンとの混在でローリングにできる。
**複数レンジ（`FORTIS_RANGES`）構成はピア RPC をグループ多重化するため、単一レンジ構成のノードとは混在させない。**
レイアウトの切り替えには全ノードの停止とデータ移行が必要で、データ移行は未提供（5.2）。

## 4. 障害時の挙動と初動

### 4.1 ノード 1 台の停止（3 voter）

- 残り 2 台で書き込み・読み取りは継続する。`/ready` が `200` のノードはリーダー 1 台だけ
- 同じ `nodeId` と同じ `FORTIS_DATA_DIR`（PVC）で戻せば、Raft ログの追従かスナップショットの受信で自動復帰する
- 停止が長く、リーダー側でログが圧縮されていても、スナップショットで追従する

### 4.2 過半数の喪失

- `Submit` は確定しない。クライアントには `OutcomeUnknown`（結果不明）か `Unavailable` が返る
- 読み取りも確定できないので `Absent` を返さず `Unavailable` を返す
- 過半数を復帰させれば選挙で自動回復する。データは失われない（確定済みの log は残っている）
- クライアントの再送は**同じ `requestId` と同じ内容**で行う。受付記録で冪等になる。`DigestMismatch` は
  同じ `requestId` に別の内容を送ったという意味（[kv-api-protocol.md](kv-api-protocol.md) 5 節）

### 4.3 PVC を失ったノードの再作成

- 同じ `nodeId` で空のディスクから起動できる。過半数が生きていればスナップショットで追従する
- **単一ノード構成（`FORTIS_PEERS` が空）で PVC を失うと、空の状態で即リーダーになり、全キーが `Absent` として見える。**
  クライアントの接続を止めてからバックアップからリストアする（6 節）
- 全ノードのデータを失った場合も同様に、空のクラスタを立ててリストアする

### 4.4 リーダーが不安定

`fortis_raft_leader_changes_total` が増え続けるときは、選挙タイムアウトに対して CPU スケジューリングや
ネットワークの遅れが大きい。`FORTIS_ELECTION_TIMEOUT_MIN_MS` / `MAX_MS` を大きくし、
`FORTIS_HEARTBEAT_INTERVAL_MS` が最小選挙タイムアウトを下回るように保つ（起動時に検証される）。
CI ランナーと同様に高負荷な環境では 1〜2 秒程度でも動く（選挙の収束がその分遅れる）。

## 5. 構成変更

### 5.1 voter の追加・削除（`FORTIS_PEERS`）

Raft の membership change（Joint Consensus 等）は未実装（#37 / #38）。`FORTIS_PEERS` は静的で、
**全ノードが同じリストを持つ**必要がある。一部のノードだけ変えると過半数の数え方が食い違い、
書き込みが進まなくなる。

voter を追加する手順（例: 3 → 5）:

1. 全ノードを止める
2. 既存ノード・新ノードの `FORTIS_NODE_ID` 以外の設定を揃え、`FORTIS_PEERS` に**新しい構成の全 voter**（自分以外）を書く
3. 既存ノードを先に起動する（既存 3 台で新しい構成の過半数 3 を満たす）
4. `/ready` が `200` のノードがあることを確認してから、新ノードを起動する（空ログからスナップショットで追従する）
5. 全ノードの `fortis_raft_last_applied` が揃うことを確認する

voter を削除すると耐障害性が下がる（3 → 2 は 1 台停止で書き込み不能）。削除も同じく全ノードの停止と
全ノードの `FORTIS_PEERS` 更新が必要。

**取り除くノードは先に止める。** `FORTIS_PEERS` から外しても動かし続けると、そのノードはハートビートを
受け取れずに任期を上げて選挙を起こし、残りのノードのリーダーを繰り返し降ろす（投票する側は相手が
voter かどうかを検証しない）。取り除いた `nodeId` を別のデータで使い回さないこと。

### 5.2 レンジ構成（`FORTIS_RANGES`）

構成は静的で、実行中の split / merge・再配置は未対応。**境界を変えると既存のデータは新しい担当レンジから見えなくなる。**
既存のクラスタの境界を変えないこと。単一レンジ `default` から複数レンジへの移行にもデータ移行が必要で、これは未提供。

### 5.3 その他の設定

タイムアウト、`FORTIS_ALLOWED_PRINCIPALS`、`FORTIS_VALUE_ENGINE`、`FORTIS_RANGES` などは再起動で反映される。
ホットリロードは無い。`FORTIS_VALUE_ENGINE` を変えると状態機械が変わるので、既存データとは互換性が無い
（`mvcc` と `mvcc-disk` の間の切替も、既存データをバックアップして空のサーバへリストアする）。
`mvcc-disk` は監視用のファイルが増える（8 節）。

## 6. バックアップとリストア

手順とダンプ形式は [backup.md](backup.md)。サーバを止めずにネットワーク越しに取る。
単一レンジ・複数レンジのどちらのサーバにも対応する。

- 接続先はリーダーであること（`FORTIS_NODE_ID` にリーダーを指定する）。フォロワーへ投げると
  `Scan` は `NOT_LEADER`（ヒント付き）、`RangeScan` は `RangeUnavailable(rangeId, "NOT_LEADER")` になる
- 複数レンジのダンプにはレンジ別の固定版が記録される。リストア先は**同じレンジ構成**の空サーバにすること
  （構成が違うと復元の batch 分割が変わり、同じ requestId に別の内容が届いて `DigestMismatch` になる）
- Merkle エンジン（`FORTIS_VALUE_ENGINE=merkle`）のサーバはバックアップ CLI の対象外
- 保存済みダンプは `backup verify`（サーバ不要）で点検できる。世代保存したダンプは
  日常確認で digest を検証し、破損した世代は捨てて再取得する
- リストア先は空のサーバ。recl の本番データは同じクラスタの別 PVC に世代保存されるが、クラスタ外へのコピーは未対応

## 7. 証明書

| 証明書 | SAN | 使われ方 |
| --- | --- | --- |
| サーバ証明書 | `fortis://raft/<nodeId>` | QUIC のサーバ identity。クライアントとピアは接続先 `nodeId` と SAN を照合する |
| クライアント証明書 | `fortis://client/<principal>` を**ちょうど 1 つ** | サーバが principal を導出する。`FORTIS_ALLOWED_PRINCIPALS` に無い principal は `PERMISSION_DENIED` |
| CA | — | 相手の証明書の検証に使う。PEM に複数枚連結できる |

- すべての材料は起動時に読む。**ローテーションは再起動が必要**（ホットリロードは未対応、#34）
- サーバ証明書・クライアント証明書の差し替え: 同じ CA が署名していれば、該当ノード（またはクライアント）を再起動するだけ
- CA の切替: 新旧の CA を 1 つの PEM に連結したものを全ノードと全クライアントに配って再起動 → 新 CA 署名の証明書へ差し替えて再起動 → 古い CA を外してもう一度再起動
- 失効（CRL / OCSP）は未対応。クライアント証明書を無効化するには、その principal を `FORTIS_ALLOWED_PRINCIPALS` から外してサーバを再起動する
- 秘密鍵は PKCS#8（`BEGIN PRIVATE KEY`）。暗号化鍵は読めない

## 8. ディスクと容量

`FORTIS_DATA_DIR` の中身:

| パス | 内容 | 消した場合 |
| --- | --- | --- |
| `.fortis-writer.lock` | writer ロック。起動時に作り、終了で解放 | 動作中は触らない |
| `state`（複数レンジでは `nodes/<nodeId>/ranges/<rangeId>/raft.state`） | currentTerm / votedFor | **消さない**。term と投票を失うと Raft の安全性保証が崩れる |
| `log`（同上の `raft.log`） | Raft ログ | **消さない**。データそのもの |
| `snapshot`（同上の `raft.snapshot`） | スナップショット | **消さない**。ログの圧縮で切り捨てられた範囲のデータはスナップショットにしか無い |
| `mvcc/base` / `mvcc/tail`（複数レンジでは `nodes/<nodeId>/ranges/<rangeId>/mvcc/`。`FORTIS_VALUE_ENGINE=mvcc-disk` のときだけ） | 永続 MVCC エンジンの履歴（base = チェックポイント、tail = 追記 WAL） | 消しても Raft ログ・スナップショットからの再適用で復元できるが、起動が遅くなる。**単一プロセスからのみ開く**ので、動作中にコピー・編集しない |

- リーダーは `FORTIS_SNAPSHOT_INTERVAL_SECONDS`（既定 300）ごとに、新しい適用があれば MVCC GC の境界をログに提案し（保持窓は `FORTIS_MVCC_GC_RETAIN_REVISIONS`、既定 10000、`-1` で無効）、スナップショットを取ってログを圧縮する。対象はデータレンジと、複数レンジ構成のトランザクション・ジャーナル Group（`kv-transaction-journal`）を含む。
  `fortis_raft_snapshots_taken_total` / `fortis_raft_compactions_total` で進行を見る。フォロワーは書かない
- ディスクが一杯になると提案を確定できなくなり、クライアントには `OutcomeUnknown` / `Unavailable` が返る。
  データディレクトリの使用率警報は必須

## 9. トラブルシューティング

| 症状 | 原因と対処 |
| --- | --- |
| 書き込みがずっと `NOT_LEADER` | クライアントがヒントを追っていないか、`FORTIS_NODES` にリーダーが無い。全ノードを列挙する |
| `PERMISSION_DENIED` | クライアント証明書の principal が `FORTIS_ALLOWED_PRINCIPALS` に無い |
| `UNAUTHENTICATED` | クライアント証明書に `fortis://client/<principal>` SAN が無い、または複数ある |
| `INVALID_ARGUMENT` | key / value / batch のサイズ上限（[kv-api-protocol.md](kv-api-protocol.md) 4.1）、レンジを跨ぐ batch、複数レンジに跨る `Scan`、形式の不正なカーソル |
| `DigestMismatch` | 同じ `requestId` に別の内容を再利用した。`requestId` は内容ごとに新しくする。`FORTIS_REQUEST_LOG=true` なら同じ `requestId` の扱い（応答の型・コード・所要時間）がサーバログで追える |
| `OutcomeUnknown` が続く | 過半数の喪失かディスク満杯、タイムアウトが短すぎる。同じ内容で再送し、`Lookup` で照合する |
| `RevisionCompacted` / `RangeRevisionCompacted` | 指定 revision がスナップショット・圧縮で失われた。最新版で読み直す |
| `Refused to start` で起動しない | 3.1 の表 |
| 全ノード `/ready` が `503` | 2 節 |

## 10. 既知の制限（運用に効くもの）

- membership change なし。voter 構成の変更は全ノード停止が要る（5.1）
- レンジの split / merge・再配置、単一レンジから複数レンジへのデータ移行なし（5.2）
- 証明書のホットリロード、失効（CRL / OCSP）なし（7 節）
- トランザクション API（#24）はライブラリとしては実装済みだが、KV サーバからは使えない。レンジを跨ぐ一括更新は不可
- Merkle エンジンのサーバはバックアップ CLI の対象外（走査を提供しない）
- 分散 tracing（span の伝播）は未実装。要求単位の構造化ログ（`FORTIS_REQUEST_LOG`）で `requestId` による突き合わせのみ
