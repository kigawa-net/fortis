# Fortis アーキテクチャ

本書は issue #19 の設計定義を文書化したものである。
Fortis は **Raft + MVCC + Range Sharding + Transaction を備えた、強整合な分散 Key-Value Store** である。
親 umbrella は #20。

## 1. 概要

- データモデルは Key-Value（key / value はバイナリ）。Value の形式（JSON / Protobuf 等）は Fortis 本体で強制しない。
- 合意は shard ごとの Raft Group が担う。1 ノードは複数 Raft Group をホストできる。
- 通常の単一キー操作は linearizable。トランザクションの目標は Strict Serializability。
- フォルトモデルは crash fault / network partition。BFT は対象外。可用性は CP（多数派喪失時は強整合操作を停止）。

## 2. 非目標（SQL はスコープ外）

Fortis 本体では以下を実装しない。必要なら Fortis の KV API を利用する別プロジェクト／上位 layer とする。

- SQL parser / schema・table 抽象 / query planner・optimizer / JOIN / 関係実行エンジン / SQL 互換 layer・プロトコル

## 3. レイヤー構成

#19 の定義順序:

```text
Raft
↓
Snapshot / Recovery
↓
MVCC
↓
Range Sharding
↓
Meta Raft
↓
Replica Migration / Rebalance
↓
Transaction
↓
Operations / Performance
```

## 4. コンポーネント責務

| 層 | 実装（現状） | 責務 |
| --- | --- | --- |
| Raft | `raft/.../runtime`（`RaftRuntime`）、`leader`・`follower`・`candidate`、`transport`（`RaftTransport`、InMemory/Local）、`transport/netty`（QUIC + mTLS、JVM）、`log`（`FileRaftLog` / `MemoryRaftLog`）、`node` | 選出・複製・commit・適用。書き込みは leader の `propose`（majority commit + local apply 後に成功）。読みは `readIndex` / `linearizableRead` で quorum 確認後に local read |
| Snapshot / Recovery | `raft/.../snapshot`（`InstallSnapshotHandler`、`RaftSnapshotApplier`）、`log` / `persistence`（crash-safe な term・vote・log） | 遅延 follower の catch-up、スナップショットの原子的永続化、チャンク分割RPC、base-index前方圧縮、再起動復旧 |
| MVCC | `storage-engine/.../mvcc`（`VersionedFortisStorageEngine`、`MemoryMvccStorageEngine`、`FileMvccStorageEngine`、`RaftManagedMvccEngine`、`MvccSnapshot`） | 版付き KV、スナップショット読み、tombstone、版ベース競合検証（`versionOf`）、pin（`retain` / `retainLatest` / `release`）、GC（`compact`）、履歴の永続化（base + tail。設計は [persistent-mvcc-engine.md](persistent-mvcc-engine.md)） |
| Range Sharding | `raft/.../sharding`（`RangeMetadata`、`MultiRaftRouter`、`RaftGroupManager`） | Router は不変のレンジ構成から epoch 付きの経路と scan 区間を計算する。Manager はグループごとに Raft Runtime を管理し、KV 要求の epoch 検証、Leader redirect、Raft RPC の振り分けを行う |
| Meta | `raft/.../meta`（`MetaRaft`、`ClusterMembership`、`MetaRaftSnapshot`、`MetaQuorumPlacement`） | 専用 Raft Group が node registry、membership、境界・epoch・replica 集合を含む range map を複製する。永続ログとスナップショットを構成でき、bootstrap・quorum 配置・disaster recovery は [Meta Raft の運用設計](meta-raft.md) を参照 |
| Migration / Rebalance | `RebalancePlanner`、`NodePlacement`、`RebalanceController`、`MetaOperation`、`RangeReplicaMigrator`、`RaftRuntime.transferLeadership` | 配置差分・負荷・障害ドメイン・容量に基づく移動計画を算出し、操作ジャーナル（Operation ID / Phase）で移動・配置切替・再開を管理する。レプリカ移行は旧レプリカを freeze して新レプリカ構成へデータをコピーする。Leader Transfer は別操作として TimeoutNow で対象を即時選挙させる |
| Transaction | `raft/.../txn`（`KvTransactionCoordinator`、`TxnCoordinator`） | 下記 §7。ジャーナル Group に確定判断を記録する 2PC と、公開 API `SubmitTxn` のワンショット提出。`TxnCoordinator` は非本番シミュレーション |
| Operations | `raft/.../metrics`（`FortisMetrics`、`RaftMetrics`、`InMemoryMetrics`、`NoOpMetrics`） | §8 の要点 |

基盤として `io`（`Fs` / `Disks` / WAL 用 I/O）と `storage-engine`（Memory / WAL / Disk、`FortisStorageEngine`）を使う。Raft Log と State Machine 用ストレージは分離する。

### Meta Raft からルーティングへの反映（#22 / #23）

- 呼び出し側はコミット済みの `MetaRaftSnapshot` から `toRouter()` で Router を作り直す。半開区間と epoch を引き継ぎ、`DELETED` のレンジを除外する。Router の責務は経路計算に限り、KV とストレージ I/O は各グループが担う。
- `RaftGroupManager.reconcile` は同じ snapshot の range map からローカルグループへ Meta の絶対 epoch と状態を適用する。古い Meta epoch を拒否し、`DELETED` のグループを停止する。新しい `ACTIVE` レンジのうちローカルで起動する分は、呼び出し側が準備済みの Runtime をファクトリで渡す。
- `SetReplicas` は登録済みの node ID 集合を `ACTIVE` なレンジに記録し、epoch を進める。直前の同一更新の再送は同じ epoch に収束する。Meta snapshot の v1 を読み込む場合、replica 集合は空になる。
- 再配置は `BeginOperation` で `PLANNED` として Meta Raft に記録し、`AdvanceOperation` で `COPYING` → `READY` → `COMPLETED`（または `ABORTED`）と Phase を CAS で進める。同じ ID・同じ計画の再送は冪等。操作は Meta snapshot に含まれ、`RebalanceController.resume` が途中 Phase から再開する。実データ移動は `ReplicaMigrationExecutor` に委譲し、`RangeReplicaMigrator` が全旧レプリカを freeze して移動元の状態から新レプリカ構成の新グループへレコードをコピーする。旧レプリカは Meta の配置切替後の `reconcile` で破棄され、`replicas` に含まれないノードではグループを起動しない。
- Leader Transfer はレプリカ移行と別操作で、`RaftRuntime.transferLeadership` が対象投票者の追いつきを確認して TimeoutNow RPC を送る。対象は即時選挙を開始し、リーダーはフォロワーへ降格する。古い任期の TimeoutNow や投票権のない対象は拒否する。
- 分割準備中は親を `SPLITTING` にして KV アクセスを停止できる。Meta の `Split` は親の廃止と子の境界をメタデータ上で確定する。実データを使った切り替えには、子へのデータ複製、グループの準備、公開順序の制御が必要になる。

### スナップショットと復旧（#17）

- `FileRaftSnapshotStore` は storage-engine と共通の `io/FortisFile` を使う。本文・境界・チェックサムを一時ファイルへ書き、file sync → atomic replace → directory sync の順に公開する。従来の版1も読み込める。破損は例外にし、空状態に置き換えない。公開処理が失敗したインスタンスは再利用せず、ファイルを開き直す。
- `RaftRuntime.saveSnapshot(metadata, data)` はローカルの `lastApplied` 到達と境界termの一致を確認し、保存後に `RaftLog.compactThrough` を呼ぶ。状態の直列化は適用と整合する時点で呼び出し側が行う。Raftで安全に削除できるのはローカルで適用済みかつ保存済みのprefixであり、遅れたfollowerはInstallSnapshotで追従する。
- Memory/Fileログはbase indexとtermを保持し、境界を含む本文を削除する。境界termが一致する場合のみsuffixを保持する。ファイル圧縮は境界ヘッダー（チェックサム付き）とsuffixを原子的に置換し、再オープン後も境界の次のindexから追記する。従来の未圧縮ログも読み込む。
- Runtimeに `snapshotStore` を設定すると受信した状態も保存する。保存 → 状態適用 → commit/applied更新 → 圧縮の順で処理する。commit済み境界以下の受信は状態を巻き戻さない。
- `snapshotChunkBytes` を指定すると開始（offset=0）・中間・終了（isLast=true）を別RPCで転送する。各片の任期と受信位置を確認し、終端の成功後にだけpeerのmatch/next indexを進める。途中失敗は次の複製で先頭から再送する。未指定なら従来の単一メッセージ形式を使う（既存transport実装の互換維持）。
- 起動時は `RaftNodeBuilder.build(snapshotStore, snapshotApplier)` で復旧する。保存済み境界とログを照合し、指定した applier で状態を復元して commit/applied を境界へ戻す。状態機械の復元が必要な場合は、既定の NoOp ではなく対応する applier を渡す。保存直後・圧縮前の停止もこの処理で収束する。境界 term が一致する suffix は保持するが、再起動だけでは commit 済みと推定せず、leader の commit 確認または新任期の commit 後に再適用する。
- 新たにleaderとなったノードはログの境界を引き継ぎ、RuntimeのsnapshotStoreから状態を供給できる。スナップショットの世代更新が送信準備と競合した場合は転送を中断して再試行する。
- 圧縮済みログに対応するスナップショットがない／古い／同一 index で term が異なる場合や、永続化された任期がスナップショット境界の任期より古い場合は起動を拒否する。保存・適用が失敗した場合は成功応答を返さない。呼び出し側は処理を停止し、状態機械を破棄して永続データから再起動する。

## 5. データモデルと一貫性

- 単一キー操作: leader 経由の Raft 書き込みと `linearizableRead` により linearizable。
- MVCC の版（`version`）は **Raft log index を想定した単調増加値でありグループローカル**。グループ間のグローバル順序は仮定しない。
- 読みはスナップショット分離: `getAt(key, readVersion)` は `readVersion` 以下の最新エントリを返す。未来版の指定時は最新値を返す。
- 削除は tombstone（`value=null` の履歴）として扱う。`compact(upToVersion)` は各キーの最新1件を残し、pin 留め中の版を破壊する場合は拒否する。
- `MvccSnapshot` は読み取り時点（版）のみを表す。pin 留めは `retain` 系と `release` で明示管理する。
- 単一 node の timestamp、write intent、版競合、GC safe point、checkpoint 回復の契約と複数 replica の後課題は [MVCC 契約](mvcc-contract.md) を参照。

## 6. Public API

KV 操作を中心とする。現状と計画を区別する。

現状（実装済み）:

```text
FortisStorageEngine: get(key) / put(key, value) / delete(key)
RaftCommand: Put / Delete（executeAt で版付き適用）
RaftRuntime: propose / linearizableRead / readIndex
VersionedFortisStorageEngine: putAt / deleteAt / getAt / snapshot 系
KvRequest: GetWithRevision / Submit / SubmitTxn / Lookup / Scan / RangeScan（KV API プロトコル）
KvTransactionCoordinator: begin / read / write / commit（ジャーナル 2PC）+ submit（公開 API 用のワンショット提出）
TxnCoordinator: begin / get / put / delete / commit / abort / recover（非本番シミュレーション）
```

計画（#19 の方針）と対応:

```text
get(key) / put(key, value) / delete(key)  → GetWithRevision / Submit
batch(...)                              → Submit（単一レンジの条件付き batch）
transaction(...)                        → SubmitTxn（跨レンジ。単一レンジは Submit と同じ経路）
```

必要に応じて compare-and-set、range scan、conditional write など KV 向け primitive を追加する。
Client timeout は未確定結果になり得るため、Request ID / Idempotency Key と retry semantics は別途定義する。

## 7. トランザクション方針

Transaction は SQL 実行のためではなく、**複数 key / 複数 shard にまたがる更新の atomicity** のために提供する。

- 単一 shard: Raft atomic batch。
- 複数 shard: `MVCC + 2PC + Transaction Record`。スナップショット分離で読み、prepare（全参加者）→ 全 OK で commit、1 つでも NG で abort。競合検出は値比較ではなく版（`versionOf`）で行う（ABA 対策）。
- 公開 API は `SubmitTxn`（[kv-transaction-protocol.md](kv-transaction-protocol.md)）。単一レンジは `Submit` と同じ経路、
  跨レンジは専用のジャーナル Group に確定判断を記録する `KvTransactionCoordinator` の 2PC で確定する。

現状の暫定点（`TxnCoordinator`、インメモリのシミュレーション）:

- 記録はインメモリのみで、確定判断の Raft ログへの耐久化はない。
- 参加者への適用は逐次であり、途中失敗・クラッシュでは一部グループのみ可視の部分的適用が起こり得る。
- `recover` の presumed-abort も適用済みグループを巻き戻せない。
- 本番利用には耐久化された確定判断、冪等な参加者回復、原子可視性が必要。これらは #24 の範囲。

## 8. 運用・監視の要点

- メトリクス（`RaftMetrics`）: `applied_entries` / `proposals_submitted` / `read_index_requests` / `txn_committed`・`txn_aborted` / `snapshots_taken` / `compactions` / `current_term` / `commit_index` / `last_applied`。KV サーバはこれらを `GET /metrics`（Prometheus text 形式、`fortis_raft_*` に `range` ラベル）で出す（[KV サーバ](kv-server.md)）。
- 検証対象: ノード停止、leader 喪失、多数派喪失、QUIC 切断、partial write、snapshot 途中失敗、coordinator 停止、meta 停止。
- 破損した永続状態を empty state に暗黙変換しない。
- 性能向上は safety / recovery を優先してから測定・最適化する。

## 9. 将来課題と関連 issue

- #17: Snapshot / restart recovery（直近優先、Raft 基盤を固める。#19 はブロッカーではない）
- #18: Raft runtime / transport / consistency / recovery foundation
- #20: 全体設計・ロードマップ（親 umbrella）
- #21: MVCC versioned KV と snapshot read
- #22: Range sharding と multi-Raft group routing
- #23: Meta Raft、membership、range placement、rebalance
- #24: KV transaction と cross-shard 2PC recovery
- #25: Storage・observability・security・operations の hardening
- #26: Kotlin Multiplatform CI（Closed）
