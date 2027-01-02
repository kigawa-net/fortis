# 複数 Range / 複数 Group 横断 Scan 契約（MVP 実装済み）

対象: Issue #22 の残項目「複数 Range の scan に必要な順序・ページング・整合性境界を設計する」。
単一 Group 内の revision 固定 prefix scan（[revision-scan-contract.md](revision-scan-contract.md)）に加え、
`MultiRangeScanClient` による複数ページの走査を実装した（MVP）。
公開プロトコルへの接続とサーバ配線は 9・10 節。Snapshot lease は未実装（8 節）。

## 1. 前提

- 固定レンジ構成を対象とし、scan 中に split / merge / 配置変更（epoch 更新）は起きないものとする。
  起きた場合はカーソルを失効させる（6 節）。
- 順序は [KeyRange](KeyOrder) と同じく、キーの符号なし辞書式順序。レンジは半開区間
  `[startInclusive, endExclusive)` で、`RangeTable` により全域が隙間なく覆われる。
- 各グループは独立した Raft ログ・状態機械・MVCC を持つ。**グループをまたぐグローバルな
  スナップショットや単一の commit 順序は仮定しない**（#79 / #80）。
- したがって本 scan が提供するのは「グループごとに固定された revision での読み取り」であり、
  複数グループにまたがる strict serializable な snapshot ではない。この限界を API 利用者に明示する。

## 2. API 案

単一グループ版の `ScanRequest` / `ScanResult` を拡張せず、別操作として追加する。

- `RangeScanRequest(startInclusive?, endExclusive?, prefix?, readRevisions?, cursor?, pageSize)`
  - `startInclusive` / `endExclusive`: 走査範囲。null は先頭 / 末尾。prefix と併用する場合は
    prefix を含む範囲に正規化する。
  - `readRevisions`: 初回に呼び出し側がグループごとの固定 revision を指定できる（任意）。
    省略時は初回ページの各グループ読み取りで線形化可能に確定する。
  - `cursor`: 前ページの `nextCursor`。指定時は `readRevisions` との一致を要求する。
  - `pageSize`: 1..1000。
- `RangeScanResult`
  - `Page(entries, revisions: Map<rangeId, Long>, nextCursor?)`
  - `RevisionCompacted(rangeId, floor)` / `RevisionUnavailable(rangeId, requested, latest)`
  - `InvalidCursor(reason)` / `Unavailable(rangeId, reason)` / `InvalidRangeChange(rangeId)` /
    `Unsupported(reason)`
- 各エントリは `key` / `value` / `revision` / `rangeId` を持ち、`revision` はそのグループの
  Raft log index であることを明示する。

## 3. 順序とページング

- ページ内のエントリは `KeyOrder` の昇順で、`RangeTable` のレンジ順（開始キー昇順）に各グループから
  取得した結果を結合する。tombstone は返さない（単一グループ版と同じ）。
- カーソルは少なくとも次を不透明バイト列として保持する:
  - プロトコル版
  - 対象レンジの順序付き `(rangeId, placementEpoch, fixedRevision)` 一覧
  - 直前ページの最終キー（`lastKey`）と、そのキーが属するレンジの位置
  - 正規化済みの走査範囲と prefix
  - チェックサム（破損検出のみ。真正性は #34 の認可で扱う）
- `nextCursor == null` は、対象範囲の全レンジを走査し終えたことのみを意味する。
- 続きがある場合は必ず `nextCursor` を返す。同じカーソル系列では、固定 revision の下で
  可視キーを重複・欠落なく列挙する。
- ページ境界はレンジ境界と独立してよい（1 ページが複数レンジにまたがってもよい）。

## 4. 整合性境界

- 初回ページでは、走査対象の各レンジについて線形化可能読み取りを 1 回ずつ行い、
  そのグループの適用済み最大 revision を固定する。グループ間で revision の大小関係や
  同時性は仮定しない。
- 2 ページ目以降はカーソルに保存したグループ別 revision で読む。対象グループに後続の
  put / delete が適用されても、固定 revision より大きい版しか見えないため結果は変わらない。
- **グループ A の revision 5 とグループ B の revision 9 は同じ時点を表さない。**
  あるグループの書き込みが確定した直後に別グループの読み取りを開始した場合も、
  前者が後者の固定 revision に含まれる保証はない。複数グループの一貫した時間断面が必要な
  利用者はトランザクション API（#24）または上位の整合性境界を使うこと。
- 1 ページの評価中に compact が走ることはない（単一グループ版の排他区間を各グループで維持）。
- リーダー交代: 固定 revision は commit 済み状態を指すため、新リーダーの線形化バリア後も
  同じ結果を返す。読み取りを確定できなければ部分ページを返さず `Unavailable` で失敗する。

### 4.1 跨レンジ版の比較（#79）

- グループをまたいで版を比較する場合は [`GroupVersion`](../raft/src/commonMain/kotlin/net/kigawa/fortis/raft/sharding/GroupVersion.kt)
  （`(rangeId, revision)` のペア）を使う。比較は rangeId の UTF-8 符号なし辞書式順序、
  同一 rangeId 内では revision の数値順という**安定した全順序**であり、入力が同じなら
  どのノード・グループでも同じ大小関係になる。
- この順序は書き込みの因果順序を意味しない。グループ A の版がグループ B の版より
  「小さい」ことは、書き込みが先に確定したことを示さない（4 節の限界は変わらない）。
  因果順序が必要になった場合は HLC やグローバルシーケンスの導入を検討する（未決事項）。
- 単一グループ内では revision（Raft log index）単独の比較と等価である。
- `RangeScanEntry.groupVersion()` がエントリの版を返し、
  `RangeScanEntry.stableGroupVersionOrder` がエントリ列の安定ソート用比較関数を提供する。
  ページ内のエントリ順序自体は 3 節のキー順のまま（変更しない）。

## 5. MVCC compact と GC

- 固定 revision が compact で失われたレンジがある場合、部分ページを返さず
  `RevisionCompacted(rangeId, floor)` で失敗する（fail closed）。
- scan は revision を pin せず、MVCC GC を止めない。Snapshot lease（#80）が導入されるまでは
  呼び出し側が再試行（新しい revision で先頭から）する責務を持つ。
- GC 境界と複数グループの active read の調整は #80 の範囲。本書は「失効を明示エラーにする」
  以上の保証をしない。

## 6. レンジ構成変更・epoch

- カーソル取得後にいずれかのレンジの `placementEpoch` が変わった、split / merge された、
  またはレンジが retire された場合、`InvalidRangeChange(rangeId)` を返して reject する。
  古い構成の一部だけを読んで結合しない（fail closed）。
- 新しい構成での再走査は、新しいカーソルで先頭から開始する。既存カーソルを移行しない。
- 単一グループ版と同様、`rangeId` / `placementEpoch` / グループ別 revision を結果に含めることで、
  クライアントが範囲の同一性を検証できるようにする。

## 7. 現状の実装との差分

| 項目 | 実装状況 |
| --- | --- |
| 1 ページ内の複数レンジ分割・結合 | `MultiRaftRouter.scan` で実装済み |
| ページ間カーソル | `MultiRangeScanClient` + `MultiRangeScanCursorCodec`（グループ別 epoch/revision 付き）で実装済み |
| 複数グループの固定 revision | 初回ページでグループ別に線形化可能読み取りで固定。`readRevisions` で指定も可能 |
| compact / epoch 変化 | レンジ単位の `RevisionCompacted` / `InvalidRangeChange` で fail closed |
| グローバル snapshot | 提供しない（明示） |
| 跨レンジ版の比較 | `GroupVersion`（rangeId + revision の安定した全順序）で提供（4.1 節）。因果順序は表さない |
| 公開 KV API / SDK への接続 | `KvRequest.RangeScan` として実装済み（9 節）。`FortisKvServer` は単一・複数レンジ構成で応答する（10 節）。SDK は #33 |

実装上の補足:

- `RangeScanRequest(startInclusive?, endExclusive?, prefix, readRevisions?, cursor?, pageSize)` と
  `RangeScanResult` は `net.kigawa.fortis.raft.scan` にある。カーソル使用時も初回と同じ
  `startInclusive` / `endExclusive` / `prefix` を渡す。
- `RangeFixedScanResult` と `RaftGroupManager.scanAtRevision` / `currentRevision` は
  `net.kigawa.fortis.raft.sharding` の内部 API として追加した。
- プロトコルは MVCC の `StorageEngineStateMachine` のみ対応（非対応は `Unsupported`）。

## 8. 未決事項

- SDK 契約（#33）。公開プロトコルは `RangeScan` として実装済み（9 節）。
- グループ数が多い場合のカーソル長上限（`MAX_CURSOR_BYTES` との関係）と、先行レンジを
  読み終えた後にカーソルから省略する規則。
- Snapshot lease（#80）導入後の pin / renew / close と本 API の関係。
- 複数グループの一貫した時間断面を提供する上位 API（#24 トランザクションとの統合）。

## 9. 公開 KV API への接続（プロトコル型・サービス MVP 実装済み）

公開プロトコル（[kv-api-protocol.md](kv-api-protocol.md)）は単一 Group 前提で、
`KvRequest.Scan` は単一 Group の `RevisionScanClient` に接続している。
複数 Range 横断 scan は `KvRequest.RangeScan` / `KvResponse.RangeScanPage` として
型・バイナリ codec・`MultiRangeKvService` を実装し、`FortisKvServer` への配線も済んでいる（10 節）。

- リクエスト kind を追加する: `RangeScan`（request tag 5）。
  - `startInclusive?` / `endExclusive?` / `prefix` / `readRevisions?` / `cursor?` / `pageSize` を
    `RangeScanRequest` と同じ意味で符号化する。既存 `Scan` の意味は変更しない。
  - `cursor` 使用時も初回と同じ範囲・prefix を送る（現行 `RangeScanRequest` と同じ契約）。
- レスポンス kind を追加する: `RangeScanPage`（response tag 29）。
  - `entries`（`key` / `value` / `revision` / `rangeId`）、グループ別 `revisions` map、
    `nextCursor?` を返す。
  - 失敗は既存の `InvalidCursor` / `Unsupported` に加え、レンジ単位の情報を運ぶ
    `RangeRevisionCompacted` / `RangeRevisionUnavailable` / `RangeUnavailable` /
    `InvalidRangeChange` を追加した。
- `MultiRangeKvService` が `RaftGroupManager` と渡された `MultiRaftRouter` を保持し、
  `KvRequest.RangeScan` を `MultiRangeScanClient.scan(router, request)` に委譲する。
  `FortisKvServer` は単一レンジ `default` のとき、その Group を既定レンジ（全キー範囲）として
  `RaftGroupManager` に登録し、`RangeScan` のみ `MultiRangeKvService` へ振り分ける。
  複数レンジ構成（`FORTIS_RANGES`）では `MultiGroupKvService` が各操作を担当レンジへ振り分ける（10 節）。
- 認可は既存 principal allow-list を適用する。サイズ上限は
  [kv-api-protocol.md](kv-api-protocol.md) 4.1 節に従うが、複数 Range カーソルは
  現行内部実装で最大 64 KiB のため、公開 API の cursor 上限（8 KiB）との整合を実装時に決める。
- SDK（#33）では `Scan` と `RangeScan` を別操作として公開し、`RangeScanPage.revisions` が
  グループごとの revision であって全体の snapshot ではないことを型・ドキュメントで示す。

## 10. 複数レンジサーバ配線（実装済み）

`FortisKvServer` は `FORTIS_RANGES` で静的なレンジ構成を受け取り、レンジごとに独立した
Raft Group を起動する（[KV サーバ](kv-server.md) の「挙動」参照）。

- 設定: `FORTIS_RANGES` に `rangeId=startHex..endHex` のカンマ区切りで指定する
  （先頭の start と末尾の end は省略可）。隣接・重複・ギャップ・全域カバーは `RangeTable` で
  検証し、rangeId は単一のパス要素でなければならない。未指定時は従来どおり単一レンジ `default`。
- 永続配置: 複数レンジではレンジごとに `RaftStorageNamespace(dataDir, nodeId).range(rangeId)` の
  `raft.log` / `raft.state` / `raft.snapshot` を使い、状態機械はレンジ毎の
  `StorageEngineStateMachine(MemoryMvccStorageEngine())`（`FORTIS_VALUE_ENGINE=mvcc-disk` なら
  同じ名前空間の `mvcc/` に `FileMvccStorageEngine` を開く。`FORTIS_VALUE_ENGINE=merkle` なら
  `MerkleKvStateMachine`。この場合 `RangeScan` は `Unsupported`）。
  単一レンジ `default` では従来の `log` / `state` / `snapshot` の配置を保つ。
- Raft ランタイム: 各レンジに `RaftNodeBuilder` + `RaftRuntime` を生成し、
  `RaftGroupManager.create(metadata, runtime)` で登録する。election / heartbeat タイマは
  `ServerConfig` の値を各グループへ適用する。writer ロック（`JvmExclusiveFileOwner`）は
  `FORTIS_DATA_DIR` に 1 つで、全レンジを覆う。
- peer RPC: 複数レンジでは共有 QUIC サーバを `NettyQuicRaftRpcServer.forGroups(address, manager, tls)` に
  して `RpcRaftTransport.forGroup(rangeId, channel)` で送受信する。単一レンジ `default` は現行の
  単一グループ RPC を維持して既存配置と互換にする（そのため単一レンジから複数レンジへの
  ローリング移行はできず、データ移行も未提供）。
- KV API: `MultiGroupKvService` がキーから担当レンジを解決し、そのレンジの
  `SingleGroupKvService`（または `MerkleSingleGroupKvService`）へ委譲する。
  - `GetWithRevision` はキーの担当レンジへ
  - `Submit` / `Lookup` は条件と変更の全キーが同一レンジならそこへ。跨ぐ場合は `INVALID_ARGUMENT`
  - `Scan` は prefix が単一レンジに収まるならそこへ。複数レンジ構成での空 prefix や境界を跨ぐ
    prefix は `INVALID_ARGUMENT`（単一レンジ構成の空 prefix はそのまま処理）
  - `RangeScan` は `MultiRangeKvService` へ委譲（9 節）
  - リーダー判定と `NOT_LEADER` のヒントはレンジごとに決まる
- テスト: 2 レンジ構成の server 統合テスト（レンジごとの書き込み・読み取り・`RangeScan`・
  クロスレンジ拒否・名前空間配置・再起動での復元）と、3 ノード × 2 レンジの QUIC クラスタで
  レンジごとの選出・リダイレクト・リーダー喪失からの復旧を検証する。

未対応: 実行中の split / merge・再配置（構成は静的で全ノードで同じ値を指定する）、
単一レンジから複数レンジへのデータ移行、レンジを跨ぐ一括更新（トランザクション API #24 の範囲）。
