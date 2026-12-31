# KV トランザクション公開 API の設計（提案）

対象: #24 の残件「レンジを跨ぐ一括更新」。現在の KV サーバは、レンジを跨ぐ
`Submit`（条件付き batch）を `INVALID_ARGUMENT` で拒否する
（[kv-api-protocol.md](kv-api-protocol.md) 4 節、[kv-server.md](kv-server.md)）。
ライブラリとしては 2PC まで実装済み（`raft/.../txn` の `KvTransactionCoordinator`、
契約は [architecture.md 7 節](architecture.md)）なので、本書はそれを公開プロトコルに
載せる設計を決めるための提案である。実装はこの doc の確定後に段階的に行う。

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
  `record(id)` を公開する別 kind（`TxnStatus`）を後段で検討する（#33 SDK と一緒）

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
  `drainForReconfiguration()` で全 coordinator を片付ける（#33 で実装済み）
- 参加者の受付記録は冪等性のため退役しない（現行どおり）。retention は #80 の残件

## 7. 可観測性

- `RaftMetrics` の `txn_committed` / `txn_aborted` / `txn_prepared` / `txn_recovered` /
  `txn_lock_waits` を coordinator に渡す。サーバの `ServerMetrics` は現在これらを
  表に出していないため、配線時に `RAFT_METRICS` 表へ追加する（`fortis_raft_txn_*`）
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
   提案転送経路で確定すること（選挙を手で揺らしてリーダーが分散した状態を作る）
5. 冪等性: 同じ requestId の再送が同じ結果、別内容は `DigestMismatch`
6.上限: ジャーナル記録が `MAX_VALUE_BYTES` を超える提出の拒否

## 10. 実装の段階

1. **slice 1**: プロトコル型・codec・`MultiGroupKvService` の `SubmitTxn` 経路
   （単一レンジ → 既存経路、跨レンジ → 2PC）。リーダー配置は「案 1」で開始し、
   全レンジのリーダーでないノードは `NOT_LEADER` / `UNAVAILABLE` を返す
2. **slice 2**: `ForwardProposal` フレームと転送経路（案 2）。KV API のフォロワー受付にも使う
3. **slice 3**: メトリクス配線、`TxnStatus` の検討（#33 SDK）、docs

未決（この doc で決めないこと）: 跨レンジ分岐（方式 C）、対話セッション、
`TxnStatus` の要求 kind、参加者受付記録の retention（#80）。
