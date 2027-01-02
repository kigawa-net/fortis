# 永続 MVCC Storage Engine の設計（#82・実装済み）

対象: #82「永続 MVCC Storage Engine と Snapshot Store の統合」（#21 の後課題）。
MVCC はメモリ常駐の `MemoryMvccStorageEngine`（`FORTIS_VALUE_ENGINE=mvcc`、既定）に加え、
履歴を base + tail に永続化する `FileMvccStorageEngine` を持つ
（サーバでは `FORTIS_VALUE_ENGINE=mvcc-disk`）。本書は設計と実装の対応を記録する。
実装の段階は §12、残件は §13。契約の基礎は [mvcc-contract.md](mvcc-contract.md)。

## 1. 現状の耐久モデルと課題

- 版（= Raft log index）付きの適用は `StorageEngineStateMachine.applyAt` が行い、
  エンジンはメモリ上の `histories` / `compactedFloor` / `issuedTimestamp` だけを更新する。
- 耐久性は (1) durable な Raft ログ（`FileRaftLog`）と (2) スナップショット
  （`RaftRuntime.saveMvccSnapshot()` → `FileRaftSnapshotStore`、v2 codec は確定履歴 +
  受付記録 + floor + 発行済み版）のみが担う。再起動時はスナップショット復元 → ログ再生。
- ログ圧縮後はスナップショットが唯一の復元源。スナップショットは毎回**全履歴**を書くため、
  履歴が大きいほど publish が重く、publish しないと再起動の再生が長くなる。
- スタンドアロン（Raft 管理外）利用では、エンジン自体に耐久性が無い。

## 2. 目標としないこと

- 履歴の disk-backed 化（メモリ上限の撤去）はしない。読み取りはメモリから行い、
  ディスクは**復元用**とする。メモリ消費の削減は #25（LSM / capacity management）の範囲
- 増分・差分スナップショット、ストリーミング転送はしない（#20 未決定事項）
- 複数レプリカをまたぐ保持版の伝播は #80、跨レンジカーソルの契約は
  [revision-scan-contract.md](revision-scan-contract.md)（#45）に任せる
- スナップショット v1 / v2 の codec と `MemoryMvccStorageEngine` の公開シグネチャは変更しない

## 3. 方式の選択

| 方式 | 概要 | 採否 |
| --- | --- | --- |
| A. エンジン WAL を作らない | スナップショット + Raft ログ再生のまま、publish を高頻度化 | 却下。スタンドアロン耐久性が無く、再生コストが publish 頻度に依存し続ける |
| B. base（checkpoint）+ tail（追記 WAL）の 2 ファイル構成（採用） | 適用を tail に追記し、floor 進行とともに base を書き直して物理削除 | 採用。既存の `checkpoint()` / `restoreCheckpoint()` をそのまま永続化層に使え、復旧は決定論的 |
| C. LSM（MemTable / SSTable / compaction） | 履歴をディスク常駐にする | 後回し。#25 の段階。まず追記 WAL で契約と耐久性を満たす |

## 4. 構成要素とファイル配置

- `FileMvccStorageEngine`: `VersionedFortisStorageEngine` の実装。メモリ構造は
  メモリ実装と同じ（履歴・floor・発行済み版・pin・予約）を保持し、適用を tail に追記する。
  読み取りコストはメモリ実装と変わらない。共通ロジックの抽出は実装段階 2 以降で判断する
- ファイルはレンジごとの名前空間に置く（既存の `GroupStorageNamespace` に従い
  `ranges/<rangeId>/mvcc/`）。固定名の `base`（checkpoint）と `tail`（追記 WAL）を持ち、
  それぞれのヘッダに generation を記録する（io/fs にディレクトリ列挙がないため連番ファイル
  ではなく固定名 + 世代で整合を取る）
- 受付記録（`RequestReceiptLedger`）は状態機械層の責務であり、スナップショットに含まれる。
  エンジン層はそれを解釈せず、log index ごとの**付随記録**（`sideRecords`）として扱う。
  条件付き batch は変更と受付記録を `applyEntry` で 1 レコードにまとめて永続化する。
  これは、スナップショットより新しい状態で再起動してログの再適用を省いたときに
  受付記録を失わないため（PREPARE の受付記録は 2PC の完了に必要）

## 5. tail の形式と書き込みタイミング

tail は追記のみ。形式の規律は Segment（`FTSSEG01`）と同じ: マジック + バージョンで始め、
レコードごとに CRC を付け、起動時の読み戻しで引き裂かれた tail を切り捨てる。

```text
header: "FTMVWAL01" (8 bytes) | version:u8 | generation:i32(BE)
record: kind:u8 | body | crc32:i32(BE)
  kind = 1 (PUT):    version:i64 | keyLen:u16 | key | valueLen:i32 | value
  kind = 2 (DELETE): version:i64 | keyLen:u16 | key | valueLen:i32 (= 0)
  kind = 3 (FLOOR):  version:i64（新しい compaction floor）、keyLen = 0、valueLen = 0
  kind = 4 (ENTRY):  index:i64 | count:i32 | mutation* | sideLen:i32 (-1 = 無し) | side
    mutation: mkind:u8 (1 = put, 2 = delete) | keyLen:u16 | key | valueLen:i32 | value
```

ENTRY は Raft の 1 エントリ分の変更と付随記録を 1 レコードにする。CRC で守られた
1 レコードなので、変更だけ・受付記録だけが残る状態にはならない

書き込みタイミングと sync 方針:

- 適用（`putAt` / `deleteAt` / floor 更新）と tail 追記は同じ排他区間で行う。
  **安全性は Raft ログとスナップショットが担う**ため、tail の fsync はグルーピングしてよい
  （既定: 適用バッチごとにまとめて sync、閾値で強制）。根拠: クラッシュで tail が遅れても、
  未反映分は Raft ログの未圧縮 suffix から再生できる。ログ圧縮はスナップショット publish 後
  （スナップショットが完全状態を含む）なので、tail 欠けとログ圧縮は重ならない
- `FLOOR` レコードは sync する（floor を先に durable にしてから物理削除をする）
- スタンドアロン（Raft 管理外）では sync ポリシーを builder で選ぶ。既定は書き込みごと sync。
  ローカル timestamp は復元した `issuedTimestamp` から継続する
- base 書き直し（`rewriteBase`）の契機は (a) スナップショット publish、(b) tail 容量閾値。
  閾値は `open` の `tailRewriteThresholdBytes`（既定 1 MiB、ヘッダ長超えが必須）。
  超えると次の追記の前に書き直しが発火し、そのレコードは新しい世代の tail に残る。
  容量閾値の書き直しでも付随記録は残る（§6）
  手順は「base を一時ファイル → sync → 読み戻し検証 → 原子的置換 → 親 dir sync」の後に
  「tail を次世代の空 header で原子的置換」の順で行う。復旧時に tail の generation が base より
  古ければ「base 置換後の中断」とみなして tail を破棄する（§7。段階 1 で実装済み）

## 6. compaction（floor）と物理削除

- floor の進行は `FLOOR` レコードの追記で確定する（メモリの `compactedFloor` と同じ意味）。
  再生は最大値を採用し、floor が戻らないことを保証する
- メモリ上の圧縮（各キーの floor 以下最新 1 件を残す）はメモリ実装と同一の規律で行う
- **物理削除は base の書き直し**で行う: 現在の状態から `checkpoint()` を作り、
  新しい base を一時ファイルに書いて sync、読み戻し検証してから原子的に置き換える
  （`FileRaftSnapshotStore` と同じ規律）。以降の tail は base の checkpoint 以降のみを持つ。
  書き直しの契機は (a) スナップショット publish、(b) tail 容量閾値
- base 形式は checkpoint の直列化（履歴・latest・発行済み版・floor・付随記録）。
  マジック `FTMVCKPT01`。スナップショットの publish と置き換えのときは付随記録を空で書き
  （受付記録はスナップショットが持つ）、容量閾値による書き直しでは付随記録を残す

## 7. 復旧手順（決定論的）

起動時（`FileMvccStorageEngine.open`）は次の順で決定論的に復元する。破損は例外とし、
empty state に暗黙変換しない。

1. base があれば復元する（旧プロセスの pin は破棄）。なければ空から開始
2. tail を再生する。tail の generation が base より古ければ「base 置換後の中断」とみなして
   tail を破棄し、新しければ破損として例外にする。base と同世代なら連続再生し、
   引き裂かれた末尾レコードは切り捨てる（段階 1 で実装済み）。
   Raft 管理下の二重適用は状態機械が防ぐ（下記）
3. スナップショットが存在すれば、`StorageEngineStateMachine.restoreSnapshot` が
   エンジンの最大版 E とスナップショットのデータ最大版 S' を比べる（S' ≦ S なので
   `E > S'` は `E > S` と同値）:
   - `E > S'`: エンジンの方が新しい。スナップショットはエンジンに復元せず、受付記録を
     「スナップショットの受付記録 + S' より大きい付随記録」から再構築する
   - `E ≦ S'`: スナップショットをエンジンへ置き換える（`installCommittedSnapshot`。
     base を即座に書き直すので、反映前に中断しても次回起動で再び置き換える）
4. `RaftNodeBuilder.build` は復元の後、ノードを組む前に `bindToRaft()` を呼ぶ。
   状態機械は `durableAppliedIndex = E` を覚え、`applyAt(index)` は `index ≦ E` を
   省く。これは受付記録の再評価を避けるためで、同じ log index を新しい状態で
   再評価すると拒否と適用が入れ替わり得る（`Absent` 条件など）。E より大きい
   side-only エントリ（PREPARE・拒否）は再生されても台帳に受付記録があるので Replayed に終わる

## 8. スナップショット統合（v1 / v2 互換）

- `snapshotData()` はエンジン種別に依存しない（v2: `checkpoint()` → 既存 codec、
  v1 互換は維持）。codec は変更しないので、旧スナップショットの読み取り互換は壊れない
- publish 手順（`RaftRuntime.saveMvccSnapshot` の延長）: (a) 適用停止区間で `snapshotData`、
  (b) `FileRaftSnapshotStore.save`、(c) ログ圧縮（既存 `saveAppliedSnapshot`）、
  (d) `onSnapshotPublished` で base を書き直し、tail と付随記録を空にする
- `installSnapshot` はメモリ実装と同じ契約（`installCommittedSnapshot`: pin と予約の失効、
  floor と発行済み版の置き換え）に加え、base を即座に書き直して tail と付随記録を捨てる
- `restoreSnapshot` の対象が空でなければ失敗させる既存の契約は保つ。永続エンジンだけは
  `restoresOverExistingState` で、ディスクから復元した状態を包含するスナップショットでの
  置き換えを許す（メモリエンジンで空でない状態への復元は適用済み状態の破棄になる）

## 9. 契約の維持（読み取り・pin）

メモリ実装と同じ契約を維持する。ディスク復元後も `FLOOR` / base から floor が
正確に再構成されるため、契約は起動の前後で変わらない。

- floor 未満の `getAt` は `IllegalArgumentException`、`scanPrefixAt` は
  `Compacted(compactedFloor)`、floor 以下の `retain` は拒否
- `retainLatest()` も floor 越えの check を維持する
- pin はメモリのみの概念（プロセス ローカル）。復旧時に持ち越さない（既存契約どおり）
- Raft 管理下では `bindToRaft()` の意味論（ローカル counter の発行拒否、
  明示版 API のみ）をメモリ実装と同じにする

## 10. #45・#80 との関係

- #45（revision 固定 scan）: カーソル契約は不変。物理削除の進行で
  `ScanResult.RevisionCompacted` が通常経路になるだけで、fail closed →
  新しい revision で再スキャンする責務の所在は変わらない
- #80（レプリカ横断 GC 境界）: floor の決定は既存の `proposeCollectGarbage` +
  `gcFloorGuard` のままで、エンジンの永続化はそれを正しく再生するだけ。
  保持版の伝播（lease / epoch）は本書の範囲外

## 11. テスト計画

- 単体: tail の round-trip、引き裂かれた tail の切り捨て、`FLOOR` の単調性、
  base 書き直し後の復元一致、version 冪等性（同一 version の再適用が無視される）
- クラッシュ注入: tail sync 前の停止 → Raft ログ再生で復元が一致すること
  （メモリ実装との差分 0）。`FORTIS_RANGES` 複数レンジでレンジごとの独立復元
- スナップショット統合: publish → 再起動 → ログ再生、InstallSnapshot による
  遅延フォロワー追従、v1 / v2 スナップショットの読み取り互換
- 契約: floor 未満の `getAt` / `scanPrefixAt` / `retain`、pin の破壊がないこと
- 回帰: 既存のメモリ MVCC テスト（`MvccLifecycleTest` 等）はメモリ実装で維持

## 12. 実装の段階

1. `FileMvccStorageEngine` の base + tail 復旧と冪等適用（スタンドアロンで契約テスト）: 実装済み
2. `FLOOR` と base 書き直しによる物理削除、読み取り契約テスト: 実装済み
3. Raft 統合（ライブラリ側）: `RaftManagedMvccEngine` を導入し、`applyEntry` による
   変更 + 受付記録の原子的な永続化、起動時の保持 / 置き換えの判定、publish・
   InstallSnapshot での base 書き直しを実装済み（`FileMvccRaftIntegrationTest`）。
   tail 容量閾値による自動書き直し（`open` の `tailRewriteThresholdBytes`、既定 1 MiB）も
   実装済み。サーバ配線も実装済み: `FORTIS_VALUE_ENGINE=mvcc-disk` を追加し、各レンジの
   永続ディレクトリの `mvcc/` に `base` / `tail` を開く（単一レンジ `default` は
   `dataDir/mvcc/`、複数レンジは `nodes/<nodeId>/ranges/<rangeId>/mvcc/`。跨レンジ
   `SubmitTxn` のジャーナル Group も同じ配置で永続 MVCC を使う）。既定は `mvcc` のまま。
   テストは `FortisKvServerTest` の `mvcc-disk` 系（再起動復元・複数レンジ + ジャーナル）
   と `ServerConfigTest` / `RaftStorageNamespaceTest`
4. ベンチ（#58 のランナーでメモリ実装と比較）: `RaftKvBenchmark` に耐久 MVCC 構成
   `file-log-mvcc` / `file-log-mvcc-3voter` を追加し、成果物に `value_engine` を足した
   （[benchmark.md](benchmark.md)）。ローカルの実ディスクで `memory` / `file-log` /
   `file-log-mvcc` の比較実行を確認済み（書き込みは追加の fsync 1 回分劣化、読み取りは同等）
   [operations.md](operations.md) と [backup.md](backup.md) の記載確認: バックアップは
   RangeScan と条件付き Put によるエンジン非依存の手順なので変更不要。operations.md 8 節の
   データディレクトリ表（`mvcc/base` / `mvcc/tail`）と kv-server.md の設定表を更新済み

## 13. 残件

- 履歴の disk-backed 化とメモリ上限の撤去（#25 の LSM / capacity management）
- 増分スナップショット・差分転送（#20 未決定事項）
- base 書き直し中の書き込みレート制御（現在は適用停止区間で行う想定）
