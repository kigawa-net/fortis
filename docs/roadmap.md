# Fortis ロードマップ

本書は issue #20（全体追跡用 umbrella）の現状追跡である。
設計定義は `docs/architecture.md` を参照。本書はフェーズ・状態・残件に特化し、設計の重複記述は避ける。

> 注記: #20 本文は計画時点の記述であり、チェックボックス状態も計画当時のものである。
> 本書は PR #69〜#73 と、その後の Meta Raft とルーティングの連携実装を反映する。#20 本文との差分は「#20 本文との差分注記」にまとめる。

## 目的と対応表

| Phase | Issue | 役割 | 状態 |
| --- | --- | --- | --- |
| 1 | — | Storage 基盤 | 完了 |
| 2 | #18 / #17 / #26 | Raft 基盤 / Snapshot 回復 / CI | ほぼ完了（#17 完了） |
| 3 | #21 | MVCC・版付き KV・snapshot read | 単一ノードで完了、複数レプリカは一部実装済み |
| 4 | #22 | Range Sharding・Multi-Raft・Routing | 複数レンジの操作と Meta snapshot からのルーティング更新を実装済み |
| 5 | #23 | Meta Raft・Membership・配置・Rebalance | 完了（Meta Raft、membership 再構成、配置・操作ジャーナル、実データ移行、Leader Transfer、バックアップ復元） |
| 6 | #24 | KV Transaction・Cross-Shard 2PC・Recovery | 固定レンジ構成で 2PC・クラッシュ復旧まで実装済み |
| 7 | #25 | LSM・可観測性・セキュリティ・運用 | 第一歩＋第二歩完了 |
| 8 | — | Merkle Storage Engine・KV Engine（全体設計 §3/§5） | コア・物理 I/O（segment）・GC・compaction 完了。Raft 配線は Phase 10 |
| 9 | — | Graph Engine（全体設計 §4） | コア実装済み（メモリストア）。物理化・分割は残件（クエリ言語は Phase 12 で実装済み） |
| 10 | — | Raft 統合（Merkle KV 状態機械、全体設計 §8） | ランタイム配線（複製・InstallSnapshot）まで実装済み。サービス配線・partition 分散は残件 |
| 11 | — | Graph Engine の Raft 統合（全体設計 §4） | ランタイム配線（複製・InstallSnapshot）まで実装済み。サービス配線・partition 分散は残件 |
| 12 | — | クエリ層（`query-engine`、全体設計 §9） | 探索プリミティブ（BFS・最短経路・重み付き Dijkstra）と宣言的クエリ言語（AST + テキスト構文 + 属性フィルタ + ページング / ストリーミング + 重み付き最短経路、[query-language.md](query-language.md)）を実装済み |
| 13 | — | partition 分散（複数レンジ + Merkle KV、全体設計 §6/§7） | 複数レンジ構成の検証済み（LocalKvReader）。split の実データ移行も `RangeSplitMigrator` で実装（Meta split 前に移行 → 切替 → retire）。Meta 経由の fence 配信（`MetaCommand.BeginSplit`）も実装済み。merge も `RangeMergeMigrator` + `MetaCommand.BeginMerge`/`Merge` で実装済み |

#19 は SQL 非対応の方針定義であり、実装フェーズとは分けて扱う。

## フェーズ別状態

### Phase 1 — Storage 基盤: 完了

- Memory / File I/O / WAL / Disk、Raft durable log は利用可能。

### Phase 2 — Raft 基盤: ほぼ完了

- 実装済み: 選挙 / 複製 / QUIC + mTLS / 並列 RPC / ReadIndex / NoOp / 提案完了 / crash-safe な term・vote・log（`raft/.../runtime`、`transport/netty`、`log`）。
- #26: CI（`.github/workflows/gradle-ci.yml`）3 ジョブ緑。
- #17（PR #69）完了。Snapshot 永続化、単一メッセージ／チャンクでの InstallSnapshot、base-index 前方圧縮、snapshot とログによる再起動復旧を実装。詳細は `docs/architecture.md` のスナップショット節を参照。
  - 従来の単一メッセージ形式・未圧縮ログ・版1スナップショットとの読み取り互換性を維持。

### Phase 3 — MVCC (#21): グループ内の複数レプリカ対応（A 分類）

- PR #70 で単調増加する timestamp の発行、write intent の予約・確定・破棄、版ベースの競合検出、pin と GC safe point に基づく version GC・stale intent GC を実装。
- 版の発行と順序はグループ内の Raft log index に統一した。Raft 管理下ではローカル counter の発行を拒否し、未コミットの末尾切り詰め後もキーごとの確定版は厳密に増加する。
- ローカル write intent はエンジン内で管理する。Raft は PREPARE の受付記録を複製し、COMMIT_PREPARED の適用まで値の変更を公開しない。v2 スナップショットは確定履歴・floor・発行済み timestamp 上限・受付記録を復元し、v1 の読み取りにも対応する。
- リーダーが保持窓を含めて決めた GC 境界をログで複製する。各レプリカはローカル pin に関わらず同じ floor に進む。3 レプリカでログ追従、リーダー交代、GC 後の再起動と InstallSnapshot をまたぐ履歴・floor・スナップショットの一致を検証した。[MVCC 契約](mvcc-contract.md)
- グループ間の順序付け（HLC を含む）と、レプリカをまたぐ active read・transaction を考慮した GC 境界の調整は別 issue に切り出す。GC 境界の調整の最小スライスとして、リーダーが `RaftRuntime.gcFloorGuard` で active transaction の読み取り版の最小値を safe point に織り込み、保持中の版の圧縮を防ぐことを実装（[MVCC 契約](mvcc-contract.md) の active transaction の節）。サーバはリーダーでスナップショット間隔ごとに MVCC GC の境界を提案し、複数レンジ構成では `gcFloorGuard` に coordinator の `minActiveReadRevision` を配線する（`FORTIS_MVCC_GC_RETAIN_REVISIONS`、既定 10000、`-1` で無効）。フォロワーの active read と跨レンジスキャンの中間状態は `RevisionCompacted` の fail closed 契約で明示化済み。
- グループ間の順序付けの最小スライスとして、跨レンジ比較可能な版 `GroupVersion`（rangeId + revision の安定した全順序）と、`RangeScanEntry.groupVersion()` / `stableGroupVersionOrder` を実装。どのノードでも同じ大小関係になるが因果順序は表さない（[multi-range-scan 契約](multi-range-scan-contract.md) 4.1 節）。HLC・グローバルシーケンスによる因果順序は未決。
- 永続 MVCC エンジン（#82）: 履歴を base（チェックポイント）+ tail（追記 WAL）に永続化する `FileMvccStorageEngine` を追加し、`RaftManagedMvccEngine` で Raft に統合した。条件付き batch は変更と受付記録を 1 レコードにまとめて原子的に保存し、スナップショット publish・InstallSnapshot では base を書き直す。tail 容量閾値（既定 1 MiB）で自動書き直しし、スナップショットより新しい適用済み状態からはログ再適用を省いて再起動できる。サーバは `FORTIS_VALUE_ENGINE=mvcc-disk` で各レンジの `mvcc/` に開く（既定は `mvcc` のまま。設計は [persistent-mvcc-engine.md](persistent-mvcc-engine.md)）。残件は履歴の disk-backed 化とメモリ上限の撤去（#25）、増分スナップショット・差分転送（#20）、base 書き直し中の書き込みレート制御。

### Phase 4 — Range Sharding (#22): 複数レンジで実装済み

- PR #71 で `RangeMetadata` と epoch による古い要求の拒否、Leader redirect、レンジ単位の scan 分割と結果の結合を実装。
- `RaftGroupManager` が複数レンジの Raft Runtime を管理し、レンジ単位で KV 操作と Raft RPC を振り分ける。
- Meta Raft の snapshot から Router を再構築し、レンジ境界と epoch を反映できる。
- split のデータ複製とルーティング切替は `RangeSplitMigrator`（Meta split 前の移行 + 切替 + retire）で実装済み。プロセスをまたぐ fence は `MetaRaft.beginSplit` で配信済み。
- merge（split の逆）は `RangeMergeMigrator` と `MetaRaft.beginMerge` / `merge` で実装済み（MERGING で fence → 移行 → 原子 merge → 左右を retire）。
- Node・レンジごとの永続ストレージ名前空間（`RaftStorageNamespace` / `GroupStorageNamespace`）を追加し、複数レンジの独立状態が再起動後にスナップショット＋ログ再生で復元されることを `MultiRangePersistenceRestartTest` で検証。
- 複数 Range 横断 scan（`MultiRangeScanClient`）を MVP 実装。グループ別固定 revision のカーソルでページングし、compact 失効・epoch 変更・不正カーソルは fail closed（[multi-range-scan-contract.md](multi-range-scan-contract.md)）。公開 KV API は `RangeScan` 型・codec・`MultiRangeKvService` を実装し、`FortisKvServer` は `FORTIS_RANGES` で静的な複数レンジ構成を起動できる（`MultiGroupKvService` がキーで各 Group へ振り分け、ピア RPC は共有 QUIC サーバで多重化。単一レンジ `default` は従来の配置と RPC 形式を維持）。残件は実行中の split / merge・再配置、単一レンジからのデータ移動。

### Phase 5 — Meta Raft (#23): 完了

- PR #72 で専用 Raft Group の bootstrap、node registry と range map の複製、メタデータ上の原子的な split を実装。
- Meta Raft の Learner 追加・catch-up・voter 昇格・旧 voter の除外（joint 構成の Begin/Finish）と、負荷に基づくレプリカ移動計画の算出を実装。
- Meta Raft のレプリカ配置を epoch 付きで更新し、`RaftGroupManager.reconcile` でローカルグループの epoch 更新・生成・停止を行える。
- 再配置の操作ジャーナル（Operation ID / Phase）を Meta Raft に複製し、`RebalanceController` から移動実行・配置切替・クラッシュ後の再開を行える。`RangeReplicaMigrator` が旧レプリカを freeze して新レプリカ構成へ実データをコピーし、Meta 切替前に失敗しても再開できる。（split / merge のデータ複製と安全な切り替えは Phase 13 で実装済み）
- 障害ドメインと容量を考慮した配置計画（`NodePlacement` と `RebalancePlanner` の overload）を追加し、同一ドメイン重複の解消と容量超過の回避に対応。
- Leader Transfer を Replica Migration と別操作として実装（`RaftRuntime.transferLeadership` / `RaftGroupManager.transferLeadership`、TimeoutNow RPC）。対象が投票者でログ末尾まで追いついていることを要求する。
- Meta Raft の bootstrap / quorum 配置 / disaster recovery を [Meta Raft の運用設計](meta-raft.md) に整理し、`MetaQuorumPlacement` の配置計画・検証と多数派喪失時の動作テストを追加。
- `MetaRaft.createBackup()` / `MetaBackupCodec` / `MetaBackupProcedures.restore` による Meta のスナップショット + ログ末尾バックアップと復元、および復旧後の継続動作テストを追加。

### Phase 6 — Transaction (#24): 固定レンジ構成で実装済み

- `KvTransactionCoordinator` に `MultiRaftRouter`、各レンジの Leader ランタイム、記録専用の Raft Leader ランタイムを渡す。すべてのグループで版付き `StorageEngineStateMachine` と永続 Raft ログを使用する。
- `begin()` で取得したハンドルは `read(key)`、`write(key, value)`、`commit()`、`abort()` を公開する。削除は `write(key, null)`。空でないキーは最大 1 KiB、アクセスはレンジごとに 64 キーまで（read/write 時に検証）、エンコードした確定計画は全体で最大 1 MiB。
- PR #73 で単一レンジの atomic batch と、複数レンジの 2PC・永続トランザクション記録・クラッシュ復旧を実装。読み取りだけの参加者も prepare し、全参加者の同意を記録してから commit を適用する。記録用グループが確定処理を直列化し、各レンジの版を検証する。
- `commit()` が `false` を返した取引は新しく開始できる。結果不明時は同じハンドルで再試行するか、Leader を解決して `recover()` と `record(id)` を呼ぶ。準備が完了した取引は復旧で commit し、適用済みバッチは再適用しない。確定処理の開始前に失われたハンドルは `abort(id)` で破棄できる。
- Strict Serializability の運用範囲は、同じ記録用グループを共有し、固定レンジ構成で全クライアント操作をこの API に通す場合。古い読み取り版を MVCC GC が回収した場合は、取引を破棄して再試行する。開始時に全レンジの quorum が必要で、確定中の参加者が応答不能なら復旧可能になるまで新規開始を待つ。
- 完了済みトランザクション記録は `KvTransactionCoordinator.collectGarbage(retainCompleted, openBeforeRevision)` で明示的に GC できる（条件付き batch で Raft に記録し、EXECUTING/PREPARED と gate の記録は残す。指定 revision 以前の未着手 OPEN 記録も回収可能。GC 後も再起動・ログ再生で削除状態と確定データが維持されること、確定処理中の記録が GC 対象にならないことをテスト済み）。確定処理中の状態は `activeRecord()` で観測できる。参加者側の受付記録は冪等性のため退役しない。複数参加者への 2PC prepare / commit は並列に提案する。小規模な並行履歴の Strict Serializability を総当たりで確認するテスト用チェッカーを追加（網羅的な履歴検証は残件）。結果不明（`KvTransactionOutcomeUnknownException`）後の同じハンドル再試行が一度だけ確定することをテスト済み。3 voter の journal グループで旧リーダー切り離し後に新リーダーが PREPARED 取引を commit まで復旧するテスト、3 voter のレンジグループでリーダー交代後も確定済み取引の読み取りと新規取引が継続するテストを追加。レンジ再構成前に未確定取引を片付ける `KvTransactionCoordinator.drainForReconfiguration()` を追加（新しい begin を止めた状態で全 coordinator に呼ぶ契約）。公開 `SubmitTxn` の library 経路を実装（単一レンジは既存 Submit、跨レンジは deterministic TxnId + journal 2PC、冪等再送と DigestMismatch をサポート）。サーバ配線も実装済み（mvcc の複数レンジ構成でジャーナル Group `kv-transaction-journal` を起動し `MultiGroupKvService` に接続。ジャーナルと全参加レンジのリーダーが同一ノードのときだけ処理する案 1 の配置で、そうでなければ `NOT_LEADER` / `Unavailable`）。ジャーナルのフォロワーからリーダーへの提案転送（`ForwardProposal`、1 ホップ・`handleForwarded` で
再転送しない）と、ジャーナルリーダーから自分がリーダーでない参加レンジのリーダーへの参加者提案転送
（`ForwardParticipantProposal`、PREPARE / COMMIT_PREPARED / APPLY）も実装済み。レンジ再構成の移行器
（`RangeSplitMigrator` / `RangeMergeMigrator` / `RangeReplicaMigrator`）に `drainTransactions` フックを追加し、
fence の前に `drainForReconfiguration()` を実行できるようにした（新しい `begin` を止めるのは呼び出し側の責務）。
トランザクション計（`fortis_raft_txn_prepared_total` / `_committed_total` / `_aborted_total` /
`_lock_waits_total`）をノード単位（`range` ラベルなし）で `GET /metrics` に出すよう配線した。
`TxnStatus`（`KvRequest.TxnStatus` → `KvResponse.TxnStatus(state, complete)`）を公開 API に追加した
（記録なしは `ReceiptExpiredOrUnknown`、ジャーナルなしは `Unsupported`）。
跨レンジ abort の応答は失敗した公開条件の位置と観測 revision を返すようにした（参加者の拒否を
公開条件列へ写像し、失敗キーと観測 revision をジャーナル記録 v3 に保存。v1/v2 も読める）。
3 ノード × 2 レンジ + ジャーナルのリーダーを `transferLeadership` で 3 台に分散させた状態で、
フォロワーへの跨レンジ `SubmitTxn` がクライアント提案転送と参加者提案転送を経由して確定し、
再送・読み取り・`TxnStatus` が揃うことを実 QUIC の HA テストで確認した
（`MultiRangeHaServerTest.crossRangeSubmitTxnCommitsWithDistributedLeaders`）。
レンジ内 `Submit` のフォロワー受付も実装した（`ForwardingKvService` がリーダーヒントで 1 ホップ転送し、
単一レンジの従来 RPC と複数レンジのグループ付き RPC の両方に対応。転送された要求は再転送しない）。
読み取り（`GetWithRevision` / `Lookup` / `Scan`）は引き続き `NOT_LEADER`（ヒント付き）で拒否する。
残件は split / merge / 再配置経路への実際の配線（呼び出し側での
drain コールバックの接続）、トランザクション間の並列確定、参加者受付記録の GC/retention。詳細は
[kv-transaction-protocol.md](kv-transaction-protocol.md) 11 節。

### Phase 7 — Hardening (#25): 第一歩＋第二歩完了

- 実装済み: メトリクス基盤（`raft/.../metrics` の `FortisMetrics` / InMemory / NoOp、Applier・Txn フック）、KV サーバの `GET /metrics`（Prometheus text 形式。レンジ別の Raft メトリクス・KV 要求数・リーダー / readiness、[KV サーバ](kv-server.md)）、運用手順（[運用手順](operations.md)・日常確認・警報・障害時の挙動・構成変更・証明書）、backup / restore ドリル基盤（`raft/.../backup` の `RaftBackup` 外枠 codec、破損時は例外、メモリ版 5 件・ファイル版 2 件のテスト）、バックアップ CLI の複数レンジ対応（`RangeScan` で走査しレンジ別の固定版をダンプに記録、レンジを跨ぐ復元 batch はレンジごとに分割。Merkle エンジンは対象外、[backup.md](backup.md)）、KV エラーのエラーコード別内訳（`fortis_kv_errors_total{kind,code}`）、トランザクション計（`fortis_raft_txn_*`、ノード単位）、要求単位の構造化ログ（`FORTIS_REQUEST_LOG`。`requestId` でクライアントと突き合わせ。span の伝播は含まない）、KV 要求レイテンシのヒストグラム（`fortis_kv_request_duration_seconds`）、ベースライン計測ランナー（`benchmark` モジュール。単一 voter の memory / file-log / file-log-mvcc と、同一プロセス内 3 voter の memory-3voter / file-log-3voter / file-log-mvcc-3voter を KV API 越しに計測し JSON 成果物を書き出す、[benchmark.md](benchmark.md)。CI はスモークのみで実測の baseline 記録は未実施）。
- 残件: LSM、本番セキュリティ（認証・認可・証明書ローテーション）、tracing（span の伝播）、本格 Chaos（failure injection）、benchmark の実測 baseline 記録と別プロセス（QUIC）3 voter 計測。運用手順は [operations.md](operations.md) にまとめた（未対応の操作はそこに明記）。ネットワーク分断は `RaftNetworkPartitionTest` で仮想タイマーによる決定的検証を追加（3/5 ノードの少数派隔離・旧リーダー降格・log 収束・選挙安全性）。

### Phase 8 — Merkle Storage Engine・KV Engine: コア実装済み

- 全体設計（§3 KV Engine、§5 Merkle Storage Engine）に基づく新設。契約は [Merkle Storage Engine](merkle-storage.md) を参照。
- 実装済み: 1 KiB チャンクの Merkle 二分木（イミュータブル / CoW、Content Hash による重複排除）、ドメイン分離付き SHA-256（暫定・`MerkleHasher` で差し替え可能）、読み出し時ハッシュ検証（破損検知）とチャンク粒度の範囲読み出し、KV Engine（`kv-engine` モジュール。Key → Root 参照レコード、Value 本体は Merkle Storage、同じ Value は同じ Root を共有、レコードのみの読み出しに対応）、Merkle ノードの物理 I/O（`segment` パッケージ。エントリ追記 + CRC 検証、まとめ書き + sync、同一ハッシュの書き込みスキップ、引き裂かれた tail の切り捨て復旧）、到達可能性 GC（`gc` パッケージ。有効 Root 集合からマークして未到達ノードを削除、共有ノードの保全、`KvEngine.gc()`）。
- 暫定決定: ハッシュ = SHA-256、構築規則 = 奇数の最右を昇格するボトムアップ二分木（詳細は契約ドキュメント）。
- 残件: Raft 状態機械への統合（KV / Graph の partition 分散を含む）、Graph Engine の物理化、Segment の複数ファイル分割。

### Phase 9 — Graph Engine: コア実装済み

- 全体設計（§4 Graph Engine）に基づく新設。契約は [Graph Engine](graph-engine.md) を参照。
- 実装済み: KV の Key を頂点とする有向グラフ（`graph-engine` モジュール）。多重 Edge・自己ループ・同一 Key の複数 Graph 所属を許可し、出力 / 入力 / 型の索引を持つメモリ EdgeStore で探索（`neighbors`・`edgesByType`）を提供。属性は `attributeKey` による KV 参照のみで、Graph Engine は KV / Merkle ストアなしで探索できる（Value を読まずにグラフ探索が可能）ことをテストで担保。KV 削除時も Edge を維持。
- 残件: EdgeStore の物理化（Raft 状態機械への載せ替え）、Graph ID・Key による Partition 分割と再配置、孤立頂点の所属情報管理、グラフクエリ言語、Edge と属性の原子的更新。

### Phase 10 — Raft 統合（Merkle KV 状態機械）: ランタイム配線まで実装済み

- `raft` の `MerkleKvStateMachine`（`VersionedRaftStateMachine`）が `Put` / `Delete` を revision = Raft log index として `KvEngine` に適用する。Value 本体は Content Hash 保持なので、同じコマンド列なら各レプリカのノード集合が一致することをテストで担保。
- スナップショットは「レコード + 到達ノード」を `MerkleKvSnapshotCodec` で符号化。空状態への復元を要求し、ノードは内容ハッシュ検証つきで取り込む（[Merkle Storage Engine](merkle-storage.md) の Raft 統合節）。
- 3 ノード統合テスト（`MerkleKvReplicaIntegrationTest`）で、複製の収束と重複排除、リーダー交代、`saveAppliedSnapshot` によるログ圧縮、InstallSnapshot による遅延フォロワー追従、再起動復旧を検証。さらに `MerkleKvSegmentPersistenceTest` で、ノードの Segment 永続化（再起動時の再書き込みなし・InstallSnapshot での置き換えと flush）を検証。
- tombstone: 削除を `deleted = true` + 削除時 revision のレコードとして記録し（スナップショット形式 FTKVSNS2 で永続化）、GC は tombstone の root を追跡しない。
- partition 分散: `LocalKvReader` 抽象（MVCC / Merkle 両状態機械が実装）により `RaftGroupManager` の quorum 読み取りが状態機械非依存に。`MerkleMultiRangeIntegrationTest` で、複数レンジの独立リーダー選出・レンジごとのリダイレクト・ノード共有ストア上の跨レンジ重複排除を検証。
- 宣言的クエリ言語は Phase 12 で実装済み（[query-language.md](query-language.md)）。

### Phase 11 — Graph Engine の Raft 統合: ランタイム配線まで実装済み

- Edge を KV レコード（専用名前空間、key = graphId + edgeId の 16 バイト、value = Edge の内容）として格納する `GraphEdgeRecordCodec` と `MerkleGraphStateMachine`（`raft`）を新設。`RaftCommand.Put` / `Delete` がそのまま使えるため、KV と同じ配線・スナップショット・Segment 永続化を共有する。
- 同一内容の Edge は Graph が違ってもペイロードが同一で Root を共有する（重複排除）。出力 / 入力 / 型の索引はメモリ上に保持し、復元時はレコードから再構築する。
- 3 ノード統合テスト（`MerkleGraphReplicaIntegrationTest`）で、複製の収束、リーダー交代、スナップショットによる遅延フォロワー追従、追記の再開を検証。
- Edge の削除も tombstone として記録され、索引再構築時は tombstone を除外する。
- 残件: サービスからの配線、Graph ID・Key による partition 分割と再配置。（グラフクエリ言語は Phase 12 で実装済み）

### Phase 12 — クエリ層（query-engine）: 探索プリミティブと宣言的クエリ言語を実装済み

- `GraphReader`（`graph-engine`）を導入。`GraphEngine` と `MerkleGraphStateMachine`（Raft 複製）が実装し、クエリ層はどちらも同じコードで探索できる（Value を読まず索引のみ参照）。
- `query-engine` の `GraphQuery`: 幅優先探索（訪問順 + 深さ、方向 OUTBOUND / INBOUND / BOTH、型フィルタ、深さ制限、循環抑止）と最短経路（重みなし BFS、経路は Edge の順序リスト）。
- 宣言的クエリ言語（暫定仕様: [query-language.md](query-language.md)）: テキスト構文 `GRAPH <id> WALK FROM KEY ... | PATH FROM KEY ... TO KEY ...`（節: DIRECTION / TYPE / MAXDEPTH / LIMIT / ATTR）、`GraphQueryParser`（テキスト → `QueryPlan` AST、オフセット付き `QuerySyntaxException`）、`QueryExecutor`（既存プリミティブへ委譲）。AST を直接組み立てれば任意のバイナリ KeyRef も指定できる。
- 属性フィルタ（`ATTR EXISTS` / `ATTR EQ "..."`）: `GraphQuery` に `edgeFilter` を追加（型フィルタの後、WALK / PATH 共通）し、`QueryExecutor` が `AttributeReader` 経由で Edge の `attributeKey` の KV 値を評価する。`ATTR` 節の無いクエリは Value を読まない方針のまま。
- ページング / ストリーミング: `GraphQuery.walkFlow`（BFS を 1 件ずつ流す `Flow`、打ち切りで残りをスキップ）と `breadthFirst` の共通化、`QueryExecutor.streamWalk`（LIMIT 適用）、`QueryExecutor.executePage` + `WalkCursor` / `WalkPage`（訪問順インデックスのステートレスなカーソル、LIMIT 尊重）。
- 重み付き最短経路: `Edge.weight`（非負 `Long`、既定 1）を追加（`GraphEdgeRecordCodec` は既定 1 のとき従来と同じ payload、既定以外は末尾に 8 バイトを追加し後方互換で復号）。`GraphQuery.shortestPathWeighted`（Dijkstra、`MAXDEPTH` はホップ上限として深さごとに状態を分ける）と構文節 `WEIGHTED`（PATH のみ、`QueryResult.Path.totalWeight`）。
- ページングセッション: `GraphQuery.walkSession` / `QueryExecutor.openWalk(plan)` → `WalkSession.nextPage(pageSize)`。訪問済み集合・キュー・発見済みバッファを保持してページごとに再走査しない（各頂点の展開は最大 1 回）。`WalkPage.next` は継続カーソル。
- 任意バイナリ Key / 属性値リテラル: `KEY` と `ATTR EQ` のリテラルで `\xNN`（16 進 2 桁）エスケープを解釈する（通常文字は UTF-8、`\xNN` は生バイト。`TYPE` では不可）。
- スナップショット一貫性: `SnapshotGraphReader`（読み取り時点を固定した `GraphReader` を返す）と `GraphSnapshot` を `graph-engine` に追加し、`GraphEngine`（`EdgeStore.allEdges` の写し）と `MerkleGraphStateMachine`（索引と Edge の写し）が実装。`GraphQuery.snapshot()` / `QueryExecutor.snapshot()` から固定ビューのクエリを実行でき、セッション・ページングが途中の更新に影響されない。
- 残件: 集約・複合パターン、版で固定した読み取り（[query-language.md](query-language.md) §6）。

## #20 本文との差分注記

- #20 本文の Phase チェックボックスは計画時点のものであり、本書では転記していない。
- Phase 2 の #17 は Snapshot 永続化・チャンク転送・ログ圧縮・再起動復旧まで完了。#26 は CI 3 ジョブが成功。
- Phase 3〜6 は単一ノード MVCC、複数レンジのルーティングと Multi-Raft、Meta Raft と移動計画、固定レンジ構成のトランザクションと復旧まで実装済み。
- Phase 7 はメトリクス基盤と backup / restore ドリル基盤まで完了。
- #20 本文の「PR #8 レビュー後の優先修正」「現在地」等の時系列メモは本書に転記しない。最新状態は本書のフェーズ別状態を正とする。

## 未決定事項（#20 本文に基づく残件）

- Key / Value サイズ上限と大容量 Value の扱い
- Public Protocol（QUIC / gRPC / HTTP など）: **KV は QUIC + 独自バイナリで確定**（[KV API プロトコル](kv-api-protocol.md)、MVP 実装済み）。残りは Watch/Coordination のストリーミングと gRPC 移行の要否
- KV サーバのエントリポイント: **`server` モジュールで実装済み**（単一ノード・HA・`FORTIS_RANGES` による複数レンジ・`/metrics`、[KV サーバ](kv-server.md)）。残りは実行中の split / merge・再配置と、単一レンジから複数レンジへのデータ移行
- LSM 実装方針（独自 / 既存 Engine）
- Timestamp・Commit Ordering・Isolation
- Deadlock / lock recovery
- データレンジのレプリカ移動・旧 voter 除外の手順
- Meta Raft の quorum 配置・障害時の運用
- Snapshot のストリーミング処理・差分転送
- Range Split の consistent cut / routing 切替
- API Authentication / Authorization: **KV API は mTLS から principal を導出する方式で確定**（allow-list のみ。namespace 単位の RBAC と証明書ローテーションは #34）

## 優先順位（現状に合わせた次の順序案）

1. Phase 3 の後続。グループ間の順序付けと、レプリカをまたぐ active read・transaction を考慮した GC 境界の調整。
2. #22・#23 の残件。レプリカの実データ移動と旧 voter の除外、split 時のデータ複製と安全なルーティング切替。
3. #24 の残件。split / merge / 再配置経路への transaction drain 配線（移行器の `drainTransactions` フックは実装済み、呼び出し側の接続が残り）、トランザクション間の並列確定、参加者受付記録の GC/retention（完了済み記録 GC と参加者 fan-out の並列化、drain プリミティブは実装済み）。
4. #25 の残件。本番セキュリティ、障害試験、性能測定、運用手順。安全性に関わる作業は並行して進める。
5. 未決定事項を順次確定する。Public Protocol、認証・認可、レプリカ移動手順を先行する。
