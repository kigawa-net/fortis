# KV API プロトコル（クライアント向け公開 API）

Status: **MVP 実装中**。本書は #33（Client SDK & API Protocol）の KV 部分、および #34（認証・認可）の
最小部分を対象とする。Coordination（Session/Lease/Election/Lock/Watch）、マルチレンジのルーティング、
ストリーミングは対象外。

## 1. 目的

Fortis の内部 Raft 状態をクライアントに直接見せず、**強整合の KV 操作だけ**を公開する。
recl の Storage Port（`getLinearizable` / `submit` / `lookup` / `scanPrefix`）が別プロセス・別 Pod から
同じセマンティクスで使えることが最小目標。Raft peer RPC とは別プロトコルであり、peer としての
参加権限を持たないクライアントは KV しか呼べない。

## 2. トランスポート

| 項目 | 決定 |
| --- | --- |
| トランスポート | QUIC（Netty QUIC、Raft peer と同一のスタック） |
| ALPN | `fortis-kv/1`（Raft peer の `fortis-raft/1` と分離） |
| 認証 | mTLS 必須（`ClientAuth.REQUIRE`）。サーバはクライアント証明書から principal を導出する |
| ストリーム | unary のリクエストごとに 1 本の双方向 QUIC ストリーム。1 リクエスト = 1 フレーム = 1 レスポンス → FIN |
| フレーム | 長さプレフィックス付き単一バイナリフレーム（Raft RPC と同じ扱い）。最大長は codec の `maxPayloadLength` で制限 |
| タイムアウト | 接続・リクエストごとの deadline をクライアントが持つ。サーバ側はリクエスト処理を打ち切らない（クライアントが打ち切る） |

同一 ALPN でもサーバは証明書の識別子を必ず照合する。クライアントはサーバ証明書を同じ CA で検証し、
**想定クラスタのノードであることを確認してから**リダイレクト先を信頼する。

## 3. principal の導出（#34 の最小部分）

- principal は **mTLS クライアント証明書の識別子（CN または SAN URI/DNS）からサーバが導出**する。
- リクエストに載せた principal は無視する（受信側では検証対象にしない）。同一 requestId でも
  principal が異なれば別レコードとして扱われる。
- MVP の認可は設定ファイルの principal許可リスト（`allow`）のみ。拒否は `PERMISSION_DENIED`。
  サーバ側 RBAC（namespace/scope 単位）と証明書ローテーションは #34 で拡張する。
- SDK ローカルのチェックはセキュリティ境界にしない。

## 4. 操作（MVP）

| 操作 | 語意 | サーバ側の実装 |
| --- | --- | --- |
| `GetWithRevision` | キーの値と最終書き込み revision を線形化可能に読む | `StorageEngineStateMachine.getWithRevision`（`linearizableRead` 内） |
| `Submit` | 条件付き batch を提出し確定結果を返す | `ConditionalBatchClient.submit` |
| `SubmitTxn` | 複数レンジを跨げる条件付き batch。単一レンジなら `Submit` と同じ経路、跨レンジならジャーナル 2PC で確定（[kv-transaction-protocol.md](kv-transaction-protocol.md)） | `MultiGroupKvService` → `KvTransactionCoordinator.submit` |
| `Lookup` | 受付記録を照会する（**実行しない**） | `ConditionalBatchClient.lookupResult` |
| `TxnStatus` | `SubmitTxn` のトランザクション状態を照会する（**実行しない**）。記録が無ければ `ReceiptExpiredOrUnknown`、ジャーナルを持たない構成は `Unsupported`（[kv-transaction-protocol.md](kv-transaction-protocol.md)） | `MultiGroupKvService` → `KvTransactionCoordinator.status` |
| `Scan` | revision 固定の prefix scan 1 ページ | `RevisionScanClient.scanAtRevision` |
| `RangeScan` | 複数 Range 横断の scan 1 ページ（グループ別固定 revision） | `MultiRangeScanClient`（`MultiRangeKvService` 経由。単一 Group サーバでは既定レンジ `default`、`FORTIS_RANGES` 指定時は構成済みの全レンジを横断） |

リクエストは `requestId`（冪等性）と、条件・変更の正規形 `requestDigest` を持ち、`Submit`/`Lookup` は
`(principal, requestId)` で受付記録に束縛される。**結果が確認できない書き込みを無条件に再送しては
ならない**。`OutcomeUnknown` を返されたクライアントは同じ `(principal, requestId, digest)` で再送し、
それでも不明なら `Lookup` で照合する。

`SubmitTxn` の冪等性はジャーナルのトランザクション記録（`(principal, requestId)` から導出した TxnId）
に束縛され、`Lookup` の対象外。確定結果は `Stored`（commit は `Applied`、版競合による abort は
`Rejected`。`failedCondition` は公開条件列の位置、`observedRevision` は参加者が観測したそのキーの
revision、写像できない中断は `-1` / `0`）、同じ `requestId` で別内容なら `DigestMismatch`。
ジャーナルを持つ構成では単一レンジに収まる `SubmitTxn` もジャーナル経由で処理する（ジャーナルを
持たない単一レンジ構成は `Submit` と同じ経路）。
`SubmitTxn` の状態照会は `TxnStatus`（同じ `requestId` を渡す）で行い、`TxnStatus(state, complete)` または
`ReceiptExpiredOrUnknown` を返す。

### 4.1 サイズ・件数上限

上限超過は形式不正と同様に `INVALID_ARGUMENT` とし、再試行しない。

| 項目 | 上限 | 備考 |
| --- | --- | --- |
| キー（Get / Submit / Lookup） | 1..1024 バイト | 空キーは不可。`ConditionalBatchRequest.MAX_KEY_BYTES` |
| Scan prefix | 0..1024 バイト | 空は全キー対象 |
| Value（Put） | 0..1,048,576 バイト（1 MiB） | `ConditionalBatchRequest.MAX_VALUE_BYTES` |
| requestId | 1..256 バイト（UTF-8） | 空は不可 |
| principal | 1..256 文字 | mTLS 証明書から導出。空は `UNAUTHENTICATED` |
| 条件・変更の件数 | 各 0..64 件 | Submit は変更が 1 件以上必要。キー重複不可。SubmitTxn は参加レンジごとに数える |
| ジャーナル記録（SubmitTxn の跨レンジ時） | 1,048,576 バイト（1 MiB） | 参加者全員の batch を載せる。超過は `INVALID_ARGUMENT`（`JournalRecord.encode`） |
| Scan pageSize | 1..1000 | `KvRequest.Scan.MAX_SCAN_PAGE_SIZE` |
| Scan 1 ページの key+value 合計 | 6,291,456 バイト（6 MiB、既定） | 超過時は `INVALID_ARGUMENT`。pageSize を下げる |
| Scan cursor | 8,192 バイト | 単一 Group `Scan` の不透明カーソル |
| RangeScan cursor | 65,536 バイト | 複数 Range `RangeScan` の不透明カーソル（グループ別 revision を含む） |
| KV API フレーム | 16,777,216 バイト（16 MiB） | 長さプレフィックス付きフレーム全体。`KvApiCodec.MAX_PAYLOAD_LENGTH` |
| Error reason | 1024 バイト | `KvApiCodec.MAX_REASON_BYTES` |

## 5. エラー体系

| コード | 意味 | クライアントの扱い |
| --- | --- | --- |
| `NOT_LEADER` | このノードは Leader ではない。`leaderHint` に既知の Leader nodeId を載せる | ヒント先へ再送（証明書を検証した後）。ヒントが無い場合は再解決を試みる |
| `UNAVAILABLE` | 線形化読み/提案を確定できない（タイムアウト、Quorum 喪失、停止） | 再試行可。書き込みは `Lookup` で照合してから |
| `UNKNOWN_OUTCOME` | 提案の確定結果が確認できない | 同じ requestId で再送、または `Lookup` |
| `DEADLINE_EXCEEDED` | クライアント指定の deadline 超過 | 再試行可（書き込みは照合付き） |
| `INVALID_ARGUMENT` | サイズ上限・形式・cursor 不正 | 再試行しない |
| `UNAUTHENTICATED` | クライアント証明書が無い/CA が違う | 設定を疑う |
| `PERMISSION_DENIED` | principal が許可リストに無い | 再試行しない |
| `PROTOCOL_VERSION_UNSUPPORTED` | バージョン不一致 | アップグレードが必要 |

`ReceiptExpiredOrUnknown`・`DigestMismatch` はエラーではなく**結果**として返す（既存クライアント契約と同じ）。

## 6. リーダーリダイレクト

1. サーバは `NOT_LEADER` に `knownLeaderId()`（あれば）をヒントとして載せる。
2. クライアントはヒントの nodeId を設定済み resolver でアドレスに解決し、接続時にサーバ証明書を
   検証する（Raft peer の `requirePeer` 相当の識別子照合）。検証できないヒントは破棄する。
3. **ヒントは権威ではない。** 最新の権限はクライアントが強整合の読み取り（`Lookup`/`GetWithRevision`）で
   再検証する。Fencing はクライアント側で行う。

## 7. バージョンと互換性

- 先頭の 1 バイトがプロトコルバージョン（現状 `1`）。不一致は `PROTOCOL_VERSION_UNSUPPORTED`。
- v1 は固定スキーマ。新しい操作は新しい `kind` を追加する。未知の `kind` は
  `PROTOCOL_VERSION_UNSUPPORTED` ではなく `INVALID_ARGUMENT`（実装が古い）として返す。
- 未知のフィールド追加は v2 以降の話題。v1 は末尾バイトを許さない（正規形）。

## 8. 未対応（この MVP の外）

- Watch / Session / Lease / Election / Lock（#28〜#32、ストリーミング RPC）
- 実行中の split / merge・再配置（`FORTIS_RANGES` の静的な複数レンジ構成には対応。
  単一キーの操作と単一レンジに収まる batch / prefix scan はキーで担当 Group に振り分け、
  `Submit` でレンジを跨ぐ batch と複数レンジに跨る prefix（空 prefix を含む）の `Scan` は `INVALID_ARGUMENT`。
  レンジを跨ぐ一括更新は `SubmitTxn` を使う）
- 複数 Range 横断 scan は `RangeScan` 操作（プロトコル型・codec・`MultiRangeKvService`）を実装済み。`FortisKvServer` は単一 Group を既定レンジ `default` の 1 レンジとして、`FORTIS_RANGES` 指定時は複数レンジ構成で `RangeScan` に応答する。詳細は [multi-range-scan-contract.md](multi-range-scan-contract.md) 9・10 節を参照
- サーバ側 RBAC、証明書ローテーション、監査ログ（#34）
- クライアント SDK のリトライポリシー・接続プール（#33 の SDK モジュール）
- gRPC / Protocol Buffers への移行（現状は独自バイナリ。理由: 依存を増やさず既存 codec を再利用するため）

## 9. recl との対応

recl の `FortisKvPort`（同期）はこの API の 1:1 対応になる。

| `FortisKvPort` | KV API |
| --- | --- |
| `getLinearizable` | `GetWithRevision` |
| `submit` | `Submit` |
| `lookup` | `Lookup` |
| `scanPrefix` | `Scan` |

リモート実装は `runBlocking` でこの API を呼び、`NOT_LEADER` を `Unavailable`（ヒントがあれば再送）、
`UNKNOWN_OUTCOME` を `OutcomeUnknown` に写像する。in-process 実装と契約テストを共有する。

## 10. Merkle KV プロファイル

`FORTIS_VALUE_ENGINE=merkle`（[MerkleSingleGroupKvService]）は、重複排除型 Merkle Storage に Value を保持するサービスプロファイル。プロトコルは同じですが、提供する操作のサブセットが異なる。

| 操作 | 状態 |
| --- | --- |
| `GetWithRevision` | 対応（最新値とその revision を返す） |
| `Submit`（条件なし・1 mutation） | 対応。`Put` / `Delete` として提案され、Value は Content Hash で重複排除される。receipt は `Applied`（冪等なため再送しても同じ結果） |
| `Submit`（条件付き / 複数 mutation） | `Unsupported`（条件付き batch 機構は MVCC の範囲） |
| `SubmitTxn` | `Submit` と同じ扱い（条件なし・1 mutation のみ対応）。跨レンジのジャーナル 2PC は提供しない |
| `Scan` | `Unsupported`（revision 固定スキャンは MVCC の範囲） |
| `Lookup` | `Unsupported`（receipt 台帳を持たない。冪等性は Content Hash で担保） |
| `TxnStatus` | `Unsupported`（トランザクションジャーナルを持たない） |

- 削除は tombstone（削除時の revision を保持）として記録され、`GetWithRevision` は `Absent` を返す。
- トランスポート・principal 認証・リーダーリダイレクト（`NOT_LEADER` + leaderHint）は MVCC プロファイルと同じ。
