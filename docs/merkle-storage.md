# Merkle Storage Engine

全体設計 §5（Merkle Storage Engine）のコア実装の契約。`storage-engine` の `net.kigawa.fortis.storage.engine.merkle` パッケージと、その上に載る `kv-engine` について記述する。

## 構造

- 最大 1 KiB（`MERKLE_CHUNK_BYTES = 1024`）の Chunk を Leaf とする Merkle 二分木。
- ノードはイミュータブルで、更新は Copy-on-Write。物理的な参照構造は DAG になり、異なる Root 間で同一の Leaf / Branch を共有する。
- ノード識別は Content Hash。キーがハッシュそのものであるため、ストアへの同一ハッシュの再 put は重複排除になる。

### ノード

| ノード | フィールド | 制約 |
| --- | --- | --- |
| `LeafNode` | `data` | サイズは 1 KiB 以下。空データも 1 つの空 Leaf として表現する |
| `BranchNode` | `left`, `right`, `size` | `size` は部分木に含まれる実データの合計バイト数 |

### ハッシュ（暫定決定）

- アルゴリズムは **SHA-256**（全体設計の未決定事項につき暫定。`MerkleHasher` として差し替え可能）。
- 純 Kotlin で commonMain に実装し、JVM の `MessageDigest` との照合テストを持つ。
- ドメイン分離: Leaf は `0x00 || data`、Branch は `0x01 || left || right || size(BE 8 バイト)`。Leaf と Branch の前イメージが衝突しない。

### 構築規則（暫定決定）

1. 入力を 1 KiB ごとに切り、最後のチャンクは短くてもよい。空入力は空 Leaf 1 つ。
2. 下位レベルから隣接 2 ノードを `BranchNode` にまとめる。
3. 奇数のときは最右ノードをそのまま昇格させる（複製しない）。
4. 1 チャンクに収まる入力の Root は Leaf ノード自身のハッシュになる。

## 読み出しと破損検知

- `MerkleReader.read / readRange` は訪問した各ノードの Content Hash を再計算して検証し、不一致は `MerkleCorruptionException`、ノード欠落は `MerkleNodeNotFoundException`。
- `readRange(root, offset, length)` はチャンク粒度で範囲を読む。`BranchNode.size` により、範囲外の部分木はハッシュ検証のみで降りずにスキップできる。
- `MerkleReader.size(root)` は Root ノード自身の検証のみで子を辿らない（軽量メタデータ読み出し）。部分木全体の破損検知は `read / readRange` が行う。
- 子孫サイズの整合（`left + right == branch.size`）も訪問時に検証する。

## KV Engine（`kv-engine` モジュール）

Key と Value を管理し、Value 本体は Merkle Storage に保持する。レコードは Root 参照のみを持つ。

```kotlin
KeyRef(namespaceId, key)      // グラフの頂点もこれで表す
KvRecord(key, root, revision) // revision の発行と単調性は呼び出し側（Raft / MVCC 層）が担う
```

- `readRecord(key)`: Value 本体を読まずにレコードだけ取得（グラフ探索の前提）。
- `readValue(key)`: Root から Value 本体を読む。ハッシュ検証つき。
- `put(key, value, revision)`: Merkle ノードの格納 → レコードの確定、の順（全体設計 §8 の Root 参照確定の規律）。
- `delete(key, revision)`: tombstone（`deleted = true`、削除時の revision）を記録する。生存レコードが無くても tombstone を記録し、false を返す。ノードは残す（他キーが共有している可能性があるため。tombstone の root はデータを参照しないので、削除値のノードは次の GC で回収される）。
- tombstone の後も `readRecord` で削除の事実と revision を確認できる（履歴読み取り・競合検出の前提）。`put` で revive できる。
- 同じ Value は同じ Root を共有する（Key A → Root X、Key C → Root X）。

## 現状の実装範囲と残件

- 実装: メモリ上の `MerkleNodeStore` / `KvRecordStore`、Writer / Reader、破損検知、範囲読み出し。Merkle ノードの物理 I/O（`segment` パッケージの `SegmentMerkleNodeStore`）。Root からの到達可能性 GC（`gc` パッケージの `MerkleGc` と `KvEngine.gc()`）。
- 残件（全体設計 §10 の未決定事項に対応）:
  - Segment の compaction（到達ノードの書き出しによる不要ノード回収）
  - ハッシュアルゴリズムの確定（現在は SHA-256 の暫定採用）
  - Merkle ノードの永続化と Raft 状態機械への統合、複数 Partition への分散

## 到達可能性 GC

`storage-engine` の `gc` パッケージ（`MerkleGc`）は、有効な Root 集合から到達しないノードを削除する。

- マーク: 有効な Root（KV なら全レコードの `root`）から Branch を辿って到達集合を作る。追跡中に欠落したノードは無視する（到達性は壊れない）。
- スイープ: `SweepableMerkleStore`（全ノードの列挙 + 個別削除）から到達集合を除いたものを削除する。削除したハッシュを返す。
- 1 つのノードでも有効な Root から参照されていれば残る（重複排除と両立）。共有ノードの保全をテストで担保。
- `KvEngine.gc()` は格納済みレコードの全 Root を有効な Root として GC を実行する。
- `MemoryMerkleNodeStore` は個別削除でスイープする。Segment（追記型）は `SegmentMerkleNodeStore.compact(roots)`（到達ノードの書き出し + 原子置換）で回収する。到達集合の計算はどちらも `MerkleReachability.mark` を共有する。

## Raft 統合（`MerkleKvStateMachine` / `MerkleGraphStateMachine`）

`raft` モジュールの状態機械が Merkle KV / Graph を複製する。

### MerkleKvStateMachine

`VersionedRaftStateMachine` として Merkle KV を複製する。

- `Put` / `Delete` を revision = Raft log index として `KvEngine` に適用する。Value 本体は Content Hash で保持されるため、コマンド列が同じなら各レプリカのノード集合は一致する（ノードのバイト列をログで複製しない）。
- 読み取りは最新値（`get` / `getRecord`）。`getRecord` は Value を読まない。
- スナップショットは「レコード + Root から到達するノード」を `MerkleKvSnapshotCodec` でエンコードする。復元は空の状態機械に対して行い、ノードは内容ハッシュを検証してから取り込む（`KvEngine.importRecordsAndNodes`）。
- ランタイム配線: 3 ノードの統合テスト（`MerkleKvReplicaIntegrationTest`）で、複製の収束と重複排除、リーダー交代後の追記、`saveAppliedSnapshot` によるログ圧縮、InstallSnapshot による遅延フォロワーの追従、再起動復旧を検証。`installSnapshot` は状態を置き換える（`KvEngine.clear` + 取り込み + ノードの flush）。
- Segment 永続化: ノードストアに `SegmentMerkleNodeStore` を使うと、再起動時のログ再生でノードが再書き込みされず（重複排除）、InstallSnapshot では `MerkleNodeStore.clear` で置き換わって flush される（`MerkleKvSegmentPersistenceTest`）。`FlushableMerkleStore` で適用後の書き出しを行う。

### MerkleGraphStateMachine

Graph Engine の Edge を KV レコードとして複製する（`GraphEdgeRecordCodec`）。

- レコード: key = `graphId:i64(BE) | edgeId:i64(BE)` の 16 バイト（専用名前空間）、value = Edge の内容（source / target / type / attributeKey、既定 1 以外のときは末尾に weight:i64(BE) を追加。省略時は 1 として復号し、従来 payload と同一バイト列で後方互換）。`RaftCommand.Put` / `RaftCommand.Delete` がそのままログに現れるため、KV と同じ配線・スナップショット・Segment 永続化を共有する。
- 同一内容の Edge はペイロードが同一なので、Graph が違っても Root を共有する（重複排除）。
- 出力 / 入力 / 型の索引はメモリ上に保持し、コマンド適用のたびに更新する。復元時（`restoreSnapshot` / `installSnapshot`）はレコードから索引を再構築する。
- クエリ（`getEdge` / `outEdges` / `inEdges` / `neighbors` / `edgesByType`）は Value 本体を読まず、索引だけを参照する。
- 削除は tombstone（deleted = true + 削除時の revision）として記録する。スナップショット形式（FTKVSNS2）もフラグを含む。MVCC の履歴読み取り・条件付き batch は `StorageEngineStateMachine` の範囲。
- `SnapshotGraphReader` を実装: `snapshot()` は索引と Edge を写した不変の `GraphReader`（`GraphSnapshot`）を返す。線形化可能読み取りの中で呼ぶこと。以後の複製コマンド適用はスナップショットに反映されない。
- partition 分散: `LocalKvReader`（`RaftGroupManager` 用の状態機械非依存な quorum 読み取り抽象）を導入し、`MerkleMultiRangeIntegrationTest` で複数レンジ構成（独立リーダー選出・レンジごとのリダイレクト・ノード共有ストア上の跨レンジ重複排除）を検証。ノードごとに共有されるノードストアを使うため、異なるレンジの同じ Value は 1 回だけ書かれる。
- split の実データ移行: `RangeSplitMigrator` が Meta の原子 split（メタデータ切替）の前後にデータを動かす。
  1. 親レプリカ全ノードのローカル metadata を SPLITTING にしてクライアント書き込みを止める（`beginSplit` は冪等）
  2. 子の境界を Meta と同じ世代計算（親 epoch + 2）で確定し、`prepareChildren` コールバックで呼び出し側に子グループを作らせる
  3. `RaftGroupManager.migrationSource`（SPLITTING・MERGING 中でも quorum 確認読み取り可）で親の全レコードをページングし、子へ Put（リダイレクト追従、リーダー知識のないノードはローテーション）
  4. 呼び出し側が Meta `splitRange` を確定し、`reconcile` で親を retire
  - tombstone は移行しない（子レンジでは不在と同じ扱い）。revision は子の Raft log index として振り直される
  - 同じ Value は Content Hash で重複排除されるので、移行の前後でノード数は増えない（`RangeSplitMigratorTest` で検証）
  - プロセスをまたぐ fence は `MetaRaft.beginSplit`（`MetaCommand.BeginSplit`、冪等）で配信する:
    beginSplit → 全ノードが snapshot を `reconcile` してローカル fence → migrate →
    `splitRange`（expectedEpoch = SPLITTING の世代）→ reconcile（親 retire + 子確定）。
    `RangeSplitMigratorTest.metaBeginSplitFencesEveryReplicaBeforeMigration` がこの手順を検証
  - 残件: 移行中のスループット制限
- merge の実データ移行（split の逆）: `RangeMergeMigrator` と `MetaRaft.beginMerge` / `MetaRaft.merge`（`MetaCommand.BeginMerge` / `Merge`）。
  - 隣接する 2 レンジを `RangeState.MERGING` にして fence（`MetaCommand.BeginMerge`、冪等）→ 全ノードが `reconcile` でローカル fence → `prepareMerged` で統合先グループ作成 → 左右の全レコードを統合先へ移行 → Meta `merge`（左右の世代 + 1 を expectedEpoch、統合先の世代は `max(左右) + 2`）→ `reconcile` で左右を retire
  - 統合先のメタデータは `mergedRange`（`RangeMetadata.kt`）が世代・境界・replicas（左右の和集合、暫定決定）を決める。Meta と移行器が同じ入力から同じ値を計算できるので、原子切替の前にグループを先に作れる
  - キー区間は交わらないので衝突しない。tombstone は移行しない。Value は Content Hash で重複排除される（`RangeMergeMigratorTest` が Meta 経由 fence → 移行 → 原子 merge → 切替と、リーダーが別ノードの場合の追従・重複排除を検証）
- 宣言的クエリ言語は Phase 12 で実装済み（[query-language.md](query-language.md)）。

## Segment（物理 I/O）

`SegmentMerkleNodeStore` は Merkle ノードを 1 つの Segment ファイルに追記して格納する（全体設計 §5「複数の小さなノードを Segment にまとめ、効率的に読み書きする」）。

- ファイル形式: 8 バイトのマジック + バージョン（`FTSSEG01`）に続いて、エントリを追記していく。
- エントリ: `hashLen:u8 | hash | kind:u8 | payloadLen:i32(BE) | payload | crc32:i32(BE)`。crc は先頭から payload までの全バイト。
- `put` はエントリをメモリに溜め、`flushThresholdBytes`（既定 64 KiB）超過か `flush()` でまとめて追記 + `sync`。まとめ書きが物理 I/O の基本単位。
- 同一ハッシュの再 put は書き込まない（重複排除）。ノードはイミュータブルなので追記のみ。
- `get` は未フラッシュ分をメモリから、フラッシュ済み分をファイルから CRC 検証つきで返す。
- `open` は全スキャンで索引を再構築する。末尾の引き裂かれたエントリ（クラッシュ時の部分書き込み）は切り捨てて復旧し、完全なエントリの検証失敗は `SegmentCorruptionException`。
- `compact(roots)` は到達可能性 GC の compaction 版: 到達ノードだけを一時ファイルへ書き出してから `atomicReplace` で本体を置き換える。未フラッシュ分は先行 flush。置き換え前までは旧ファイルが無傷で、中断時の leftover は次回 `open` で掃除される。全ノード到達可能なら 0 を返して書き換えない。
- 残件: 複数 Segment への分割、ストリーミングスキャン、ブロックキャッシュ。
