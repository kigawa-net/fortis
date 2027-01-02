# KV トランザクション公開 API の設計

状態: **slice 2 を実装済み（提案転送 案 2）＋可観測性**。
`KvRequest.SubmitTxn` / codec と `MultiGroupKvService` の経路、`KvTransactionCoordinator.submit` の
冪等提出、サーバへの journal グループ配線、ジャーナルと参加レンジのリーダーへの提案転送
（`ForwardProposal` / `ForwardParticipantProposal`、1 ホップ）、トランザクション計の `/metrics` 配線
（`fortis_raft_txn_*`、ノード単位）までを実装した。
`SubmitTxn` とレンジ内 `Submit` のフォロワー受付は実装済み。`TxnStatus` は実装済み（要求 kind 7、11 節）。

対象: #24 の残件「レンジを跨ぐ一括更新」。現在の KV サーバは、レンジを跨ぐ
`Submit`（条件付き batch）を `INVALID_ARGUMENT` で拒否する
（[kv-api-protocol.md](kv-api-protocol.md) 4 節、[kv-server.md](kv-server.md)）。
ライブラリとしては 2PC まで実装済み（`raft/.../txn` の `KvTransactionCoordinator`、
契約は [architecture.md 7 節](architecture.md)）なので、本書はそれを公開プロトコルに
載せる設計を決めるための提案である。slice 1 は実装済み（11 節）、実装は段階的に進める。

## 1. 目標としないこと

- SQL 的な対話セッション（BEGIN … SELECT … UPDATE … COMMIT）は提供しない。
  公開 API は unary のまま保ち、[Watch / Session / Lease](kv-api-protocol.md) とは別軸で進める
- 分離レベルは「読み取り版の比較による楽観的排他」（snapshot isolation 相当）のみ。
  書き込みロックの獲得は prepare 以降に限る

## 2. 方式の選択

| 方式 | 概要 | 採否 |
| --- | --- | --- |
| A. サーバ側対話セッション | `TxnBegin` → サーバが `Transaction` オブジェクトを保持 → `TxnRead/Write` → `TxnCommit` | 却下。セッションが coordinator ノードのメモリに縛られ、ジャーナルのリーダー交代で失われる。ステートレス性と冪等性が崩れる |
| B. ワンショット条件付き batch（採用） | クライアントが読み取りで得た版を条件として 1 要求で提出。サーバは 2PC で確定 | 採用。要求 1 つで完結し、ジャーナルの受付記録で冪等。`drainForReconfiguration` / `collectGarbage` と同じ前提で動く |
| C. etcd 型 Txn（compare + then/else） | then / else の分岐を許す | 後回し。分岐は `Submit` の条件付き batch（単一レンジ）で既に表現でき、跨レンジ分岐の需要はまだ無い |

B は既存の部品と一致する。`KvTransactionCoordinator` の 2PC は
`RevisionEquals(key, version)` の条件列で競合を検出しており、クライアントが
`GetWithRevision` の応答（`Value(value, revision)`）や `Absent` から同じ条件を組み立てられる。
`KvCondition.Absent(key)` があるため「まだ無いこと」も条件にできる。

## 3. プロトコル追加（最小）

- リクエスト kind を 1 つ追加: `SubmitTxn`（request tag 6）。
  `KvRequest.Submit` と同じ `KvConditionalBatch`（conditions + mutations）を持ち、
  **レンジを跨ぐことを許す**。既存 `Submit` の意味は変更しない
- レスポンス kind は追加しない。
  - 確定 → `Stored(KvReceipt(logIndex, Applied))`
  - 版競合で abort → `Stored(KvReceipt(logIndex, Rejected))`
    （`logIndex` はジャーナルの確定判断の位置。単一レンジの場合はそのレンジのログ）
  - 結果不明 → `OutcomeUnknown`（同じ `requestId` と同じ内容で再送する）
  - 同じ requestId で別内容 → `DigestMismatch`
  - その他は既存の `Error` 体系（`INVALID_ARGUMENT` / `NOT_LEADER` / `PERMISSION_DENIED` など）
- `Lookup` は拡張しない（現行はレンジの受付記録照合）。トランザクションの状態照会は
  `KvRequest.TxnStatus(requestId)`（要求 kind 7）で行う。サーバは `(principal, requestId)`
  から TxnId を導出し、ジャーナル記録の状態を `KvResponse.TxnStatus(state, complete)`
  （応答 kind 34）で返す。記録が無ければ `ReceiptExpiredOrUnknown`、ジャーナルを持たない
  構成では `Unsupported`、ジャーナルのリーダーでなければ `NOT_LEADER`（ヒント付き）を返す。
  書き込みは行わない

## 4. ルーティング（単一レンジ / 複数レンジ）

- 条件と変更の全キーが同一レンジ → そのレンジの `Submit` と同じ経路
  （ジャーナルを介さない。現行の跨レンジ拒否からこの経路に変わるのは、
  `SubmitTxn` を使ったときだけ）
- 跨レンジ → `MultiRaftRouter` でレンジごとの batch に切り分け、
  `KvTransactionCoordinator` のジャーナル 2PC（prepare → commit / abort）で確定
  - 空条件・空変更の扱い、`MAX_ITEMS` / `MAX_VALUE_BYTES` の上限は
    [kv-api-protocol.md](kv-api-protocol.md) 4.1 を準用する
  - ジャーナル記録 1 件に参加者全員の batch を載せるので、
    `JournalRecord.encode()` の上限（`MAX_VALUE_BYTES`）を超える提出は
    `INVALID_ARGUMENT` で拒否する

## 5. リーダー配置（本設計の要点）

2PC の提案は、ジャーナルと全参加レンジの**リーダーから**行う必要がある
（フォロワーは提案できない。`SingleGroupKvService.submit` と同じ制約）。
`MultiRangeHaServerTest` が示すとおり、各レンジの選挙は独立なので、
「全レンジのリーダーが同一ノード」は通常は成立しない。このため:

| 案 | 概要 | 採否 |
| --- | --- | --- |
| 1. 全レンジのリーダーのみが処理 | そうでないノードは `NOT_LEADER`（ジャーナルのリーダーへのヒント）を返す | 第一段のフォールバックとしては使えるが、単独では実用にならない（リーダーが分散したまま固定される） |
| 2. ピア RPC に提案転送を追加（採用） | `RaftRpcMessage.ForwardProposal / ForwardProposalResult` を追加し、フォロワーは参加者リーダーへ提案を転送する。`RaftRpcHandler` の dispatch に 1 分岐 | 採用。KV API 全体（`Submit` のフォロワー受付）にも使える汎用基盤になる。転送は 1 ホップのみ（転送先がリーダーでなくなったら `NOT_LEADER` を返す） |

- `SubmitTxn` を受けたノードは、まず自身がジャーナルのリーダーかを確認し、
  異なればジャーナルのリーダーへ転送する（2PC の確定判断はジャーナルで直列化されるため）
- 参加レンジへの提案は、転送を受けたジャーナルリーダーから各レンジのリーダーへ
  （自分がリーダーなら直接、フォロワーならさらに 1 ホップ転送）
- 提案のタイムアウトは `OutcomeUnknown` に写像する。確定判断はジャーナルに残るので、
  再送は `record(id)` 照合のうえ同じ結果に収束する（`recover()` が進める）

## 6. 冪等性・リカバリ

- `(principal, requestId)` から TxnId を決定的に導出する（例: `kv/<principal>/<requestId>`）。
  同じ要求の再送は同じジャーナル記録に届き、確定済みなら同じ応答を返す
- ジャーナル記録が GC 済み（`collectGarbage` / `openBeforeRevision`）の場合は
  `OutcomeUnknown` を返す（[multi-range-scan-contract.md](multi-range-scan-contract.md) 9 節と
  同様の「結果不明として扱う」契約）
- 確定処理が途切れた記録は `recover()` が進める。レンジ再構成の前には
  `drainForReconfiguration()` で全 coordinator を片付ける（#33 で実装済み）。
  移行器（`RangeSplitMigrator` / `RangeMergeMigrator` / `RangeReplicaMigrator`）は
  `drainTransactions` フックを fence の前に呼ぶので、呼び出し側は新しい `begin` を
  止めた状態で `drainForReconfiguration()` を渡す（fence 後は確定処理中の取引が
  レンジへ commit できないため、drain は fence より前に行う）
- 参加者の受付記録は冪等性のため退役しない（現行どおり）。retention は #80 の残件

## 7. 可観測性

- `RaftMetrics` の `txn_committed` / `txn_aborted` / `txn_prepared` / `txn_lock_waits` を
  `KvTransactionCoordinator` に渡す。サーバの `ServerMetrics` はこれらを `fortis_raft_txn_*`
  （`range` ラベルなしのノード単位。`fortis_raft_txn_prepared_total` /
  `fortis_raft_txn_committed_total` / `fortis_raft_txn_aborted_total` /
  `fortis_raft_txn_lock_waits_total`）として出す。`txn_recovered` は旧 `TxnCoordinator`
  （presumed-abort）用で、`KvTransactionCoordinator` は使わない
- `fortis_kv_requests_total{kind,response}` は `SubmitTxn` も通常どおり数える

## 8. セキュリティ

- principal は mTLS から導出（既存）。allow-list は KV API と共通
- ジャーナルと参加者の内部 principal（`fortis/kv-transaction-journal` /
  `fortis/kv-transaction-participant`）は外部から使えない principal 名で、
  サーバ内部の提案にのみ使う

## 9. テスト計画

1. codec: `SubmitTxn` の符号化・復号（v2 互換性は [kv-api-protocol.md](kv-api-protocol.md) 7 節に従う）
2. coordinator: 跨レンジ 2PC の確定・abort・`OutcomeUnknown` 後の再送収束
   （既存 `KvTransactionCoordinatorTest` の拡張）
3. server: 2 レンジ構成の単一ノードで跨レンジ提出 → 確定、片方の版が動いたら abort
4. HA: 3 ノード × 2 レンジで、ジャーナルと参加レンジのリーダーが別ノードの状態から
   提案転送経路で確定すること（選挙を手で揺らしてリーダーが分散した状態を作る）。
   実装済み: `MultiRangeHaServerTest.crossRangeSubmitTxnCommitsWithDistributedLeaders`
   （`transferLeadership` で 3 グループのリーダーを 3 台に分散させ、フォロワーへの提出・
   再送・両レンジからの読み取り・`TxnStatus` を実 QUIC で確認）
5. 冪等性: 同じ requestId の再送が同じ結果、別内容は `DigestMismatch`
6.上限: ジャーナル記録が `MAX_VALUE_BYTES` を超える提出の拒否

## 10. 実装の段階

1. **slice 1**: プロトコル型・codec・`MultiGroupKvService` の `SubmitTxn` 経路
   （単一レンジ → 既存経路、跨レンジ → 2PC）。リーダー配置は「案 1」で開始し、
   全レンジのリーダーでないノードは `NOT_LEADER` / `UNAVAILABLE` を返す
2. **slice 2**: `ForwardProposal` / `ForwardParticipantProposal` フレームと転送経路（案 2）。
   クライアント提案のフォロワー受付と、ジャーナルリーダーから参加レンジリーダーへの参加者提案転送
   （レンジ内 `Submit` のフォロワー受付も `ForwardingKvService` で実装済み）
3. **slice 3**: メトリクス配線（実装済み）、`TxnStatus`（実装済み）、docs

未決（この doc で決めないこと）: 跨レンジ分岐（方式 C）、対話セッション、
参加者受付記録の retention（#80）。

## 11. 実装状況（slice 2 + 可観測性）

実装済み:

- プロトコル型 `KvRequest.SubmitTxn`（request tag 6）と codec。レスポンス kind の追加は無し
- `MultiGroupKvService` の `SubmitTxn` 経路。ジャーナルを持つ（複数レンジ）構成では単一レンジの
  提出もジャーナル 2PC に統一した（冪等性の名前空間が 1 つになる。slice 1 の単一レンジ経路の
  使い分けは廃止）。ジャーナルを持たない構成では単一レンジは `Submit` に読み替えて当該レンジへ
  （単一レンジ構成のサーバでは `SingleGroupKvService` / `MerkleSingleGroupKvService` が
  `SubmitTxn` を `Submit` として処理する）
- `FortisKvServer` は mvcc の複数レンジ構成でジャーナル Group `kv-transaction-journal` を起動し、
  coordinator を `MultiGroupKvService` へ配線する（merkle の複数レンジは跨レンジ `SubmitTxn` を `Unsupported` で返す）
- 冪等性: TxnId は `(principal, requestId)` の 128 bit ハッシュ（`kv-<hex>-<hex>`。長さ上限に縛られない）。
  ジャーナル記録に正規形の digest を保持し（記録フォーマット v2。v1 の記録も読める）、
  同じ TxnId で別内容なら `DigestMismatch`、確定済みなら同じ `Stored` を返す
- 上限: 参加者全員の batch を載せたジャーナル記録が 1 MiB を超える提出は、ジャーナルに触れる前に
  `INVALID_ARGUMENT` で拒否する
- 条件のみの参加レンジ（変更を持たないレンジ）は `PREPARE` で参加し、条件を prepare の時点で評価する

slice 2 で実装済み:

- 提案転送（案 2、5 節）
  - クライアント提案: ピア RPC に `RaftRpcMessage.ForwardProposal / ForwardProposalResult`
    （type 12 / 13、KvApiCodec で要求・応答を内包）を追加。ジャーナルのフォロワーに届いた
    `SubmitTxn` は、既知のジャーナルリーダーへ 1 ホップで転送され、転送先ノードの KV サービス
    （メトリクス・要求ログ込み）が処理する。転送先がさらに転送することはない。転送の受け口は
    `RaftGroupManager.forwardSink`、送信側は `MultiGroupKvService` の `forwardSubmitTxn`。
    転送が無い構成（ピアなし・単一ノード）では従来どおり `NOT_LEADER`（ヒント付き）
  - レンジ内 `Submit` のフォロワー受付: `ForwardingKvService` がローカルの応答 `NOT_LEADER`
    （リーダーヒント付き）を、そのキーの担当レンジのリーダーへの 1 ホップ転送に置き換える。
    単一レンジ `default`（従来のグループなしピア RPC）と複数レンジ（グループ付きピア RPC）の
    両方で動く。転送された要求は `handleForwarded` で処理し再転送しない。読み取り
    （`GetWithRevision` / `Lookup` / `Scan`）は転送せず、従来どおり `NOT_LEADER`（ヒント付き）を返す。
    転送中のタイムアウト・例外は `OutcomeUnknown` に写像し、同じ requestId の再送に任せる
  - 参加者提案: ピア RPC に `RaftRpcMessage.ForwardParticipantProposal /
    ForwardParticipantProposalResult`（type 14 / 15、`ConditionalBatchCodec` で参加者 batch を内包）を
    追加。ジャーナルリーダーのコーディネーターは、自分がリーダーでない参加レンジの
    PREPARE / COMMIT_PREPARED / APPLY を、そのレンジの既知のリーダーへグループ付きピア RPC で
    1 ホップ転送する（`RpcRaftTransport.forwardParticipantProposal`）。受信側は
    `RaftGroupManager.handleRpc` が対象レンジのグループへ提案し、転送先がリーダーでなければ
    再転送せず `OutcomeUnknown` を返す。コーディネーターは `KvTransactionOutcomeUnknownException`
    に写像し、クライアントには `OutcomeUnknown` が返る（確定判断はジャーナルに残り、同じ要求の
    再送・`recover()` で進む）。転送経路（ピアなし）やリーダーヒントが無い参加レンジがある場合は
    `Unavailable` を返す（案 1 のフォールバック）
- 単一レンジの提出もジャーナル経由に統一したため、同じ `(principal, requestId)` の冪等性は
  複数レンジ構成では 1 つの名前空間で扱える（slice 1 の「使い回さないこと」の制約は廃止）
- 可観測性（slice 3 の一部）: サーバの `ServerMetrics` にノード単位の `fortis_raft_txn_*`
  （prepared / committed / aborted / lock_waits、`range` ラベルなし）を追加し、
  `KvTransactionCoordinator` へ `ServerMetrics.transactionMetrics` を配線した
- abort の失敗詳細: 参加者 batch が条件不成立で拒否されたとき、参加者の
  `BatchOutcome.Rejected(failedCondition, observedRevision)` を公開条件列の位置へ写像し、
  失敗した条件のキーと観測 revision をジャーナル記録（フォーマット v3。v1/v2 も読める）に保存する。
  応答は `Stored(KvReceipt(logIndex, Rejected(公開条件列の位置, 観測 revision, logIndex)))`。
  参加者提案の転送（`ParticipantProposalOutcome.Settled`）も失敗詳細を運び、再送・復旧でも同じ詳細を返す。
  条件失敗以外の中断（OPEN の破棄・旧記録・ライブラリ `Transaction` の版競合）は
  `failedCondition = -1`、`observedRevision = 0`

slice の残件（slice 3 または #24 の残件）:

- 参加レンジのリーダーが不明な間（選挙の過渡期）は、新規・未完了の提出に `Unavailable` を返す
  （選挙完了後は次の提出で転送される）。ジャーナルに完了済みの記録がある再送は参加レンジへ
  触れずに同じ応答を返し、別内容なら `DigestMismatch` を返す
- 公開 API 由来の完了済み記録は `collectGarbage` の対象外（冪等再試行を壊さないため。retention は #80）。
  `openBeforeRevision` で回収された未着手 OPEN 記録への再送は、ジャーナルに痕跡が無いため新規の記録として
  受け付ける。参加者の受付記録は退役しないため、同じ内容なら同じ確定結果に収束する（6 節の
  `OutcomeUnknown` 契約とは異なる）。別内容なら参加者の digest 不一致で `DigestMismatch` を返す
- `TxnStatus`（実装済み）: `KvRequest.TxnStatus(requestId)` が `KvResponse.TxnStatus(state, complete)` を返す。
  `complete` は確定判断と全参加者への適用が完了したか。記録が無ければ `ReceiptExpiredOrUnknown`
  （未提出・GC 済み・未知を区別しない）、ジャーナルを持たない構成では `Unsupported`。ジャーナルの
  リーダー以外では `NOT_LEADER`（ヒント付き）で、転送はしない。`Lookup` の拡張は未実装
