# ファイルシステム耐久性の現状と支持マトリクス（#55）

Fortis `io` モジュール（[FortisFile](../io/src/commonMain/kotlin/net/kigawa/fortis/io/fs/FortisFile.kt)）が
各プラットフォームで実際に提供する耐久性の区分と、支持する環境・しない環境を明示する。
これは資格付け（qualification）の現状報告であり、既存 PR（#51 / #8）が production-safe であるという主張では
ない。クラッシュリカバリの状態機械側の契約は [mvcc-contract.md](mvcc-contract.md) と
スナップショット関連テスト（#40〜#43）に任せる。

## 1. API と耐久プリミティブの対応

| API | JVM | Native（Linux / macOS ARM64） |
| --- | --- | --- |
| `writeAt` / `writeAppend` | `FileChannel.write`。書けたバイト数を返す（部分書き込みあり） | `pwrite`。部分書き込みあり。`EINTR` は再試行 |
| `sync()` | `channel.force(true)`（データ＋メタデータ） | `fsync(fd)`。`EINTR` は再試行 |
| `atomicReplace` | `Files.move(ATOMIC_MOVE, REPLACE_EXISTING)`。非対応 FS では `AtomicMoveNotSupportedException` | `rename(2)`。跨ぎは `EXDEV` |
| `syncDirectory()` | `FileChannel.open(dir, READ).force(true)`。**JDK / OS 依存**（下記 3 節） | `open(O_RDONLY \| O_DIRECTORY)` + `fsync` |
| `deleteIfExists` | `Files.deleteIfExists` | `unlink`（`ENOENT` は成功扱い） |

- `atomicReplace` は copy+delete にフォールバックしない（KDoc の契約）。同一ファイルシステム外の
  指定は例外で失敗する（fail closed）。ステージングファイルは移動先と**同じディレクトリ**に置くこと
- 書き込みは部分書き込みを返すので、呼び出し側は戻り値でループする責任を持つ
  （規律の例: `FileRaftLog.append` は `check(written > 0)` 付きでループする）
- `openWrite` は追記ではなく位置指定書き込みである。アペンド位置は `writeAppend` が現在のサイズを
  読んで決める。同一ファイルへの並行アペンドは呼び出し側で直列化する

## 2. 耐久性の区分（混ぜない）

1. **rename の可視性の原子性**: 同一ファイルシステム内でのみ。`atomicReplace` はこれを満たす
2. **fsync 完了**: プロセス crashes・OS リブートに対する耐久性。`sync()` の正常復帰で得られる
3. **親ディレクトリの永続化**: 新規ファイル名の可視性は `syncDirectory()` を**明示的に呼んで**初めて耐久化
   される。`atomicReplace` 単独ではディレクトリエントリは耐久化されない
   （規律の例: `SnapshotFiles` / `RaftStateFileAccess` は publish 後に `syncDirectory()` を呼ぶ）
4. **電源断耐性**: メディアとドライブキャッシュに依存し、OS が保証しない（下記の macOS の注意）
5. **ディレクトリ flush**: 環境によっては提供されない（3 節）

`sync()` の成功は 2 まで、publish 手順（書き込み → `sync` → `atomicReplace` → `syncDirectory`）の完了は
1〜3 までを示す。4 は環境資格の問題であり、API の成功からは導出できない。

## 3. ディレクトリ flush のプラットフォーム差

- **Native**: `O_DIRECTORY` + `fsync` を直接呼ぶため、Linux / macOS の POSIX として機能する
- **JVM**: JDK がディレクトリの `FileChannel.open` を許す場合のみ機能する。これは仕様で保証された
  動作ではなく JDK の実装詳細である。観測例: **Temurin 25 / Linux（tmpfs と zfs）では動作**することを
  確認済み（2027-01、`FileChannel.open(dir, READ).force(true)`）。他 JDK / Windows / ネットワーク FS では
  `IOException` になる可能性があり、その場合は例外として失敗する（暗黙の省略はしない）
- JVM 経由でのディレクトリ flush が要求される環境では、起動時に 1 回この操作を実行して
  対応有無を確定させる（fail closed）。`FortisFile.verifyDirectorySyncSupport()` がこの検査を提供し、
  KV サーバの起動時は writer ロック取得直後（WAL / ログを開く前）に呼ぶ。非対応なら
  `Directory sync is not supported for ...` で起動しない

## 4. macOS の注意（電源断耐性を主張しない）

macOS の `fsync(2)` はドライブキャッシュのフラッシュを強制しない（`F_FULLFSYNC` が強い形）。
Fortis は `F_FULLFSYNC` を使っていないため、**macOS ARM64 は電源断耐性の資格対象外**とする。
macOS は開発・CI 用の支持とする（プロセス crashes と OS リブート耐性までは `sync()` で得られる）。

## 5. 支持マトリクス

| 環境 | rename 原子性 | fsync | dir flush | 電源断 | 支持区分 |
| --- | --- | --- | --- | --- | --- |
| Linux x64 / ext4・xfs（ローカルディスク） | ✓ | ✓ | ✓ | メディア依存 | **支持**（本番候補） |
| Linux x64 / tmpfs | ✓ | no-op | ✓ | 不可 | 計測・テスト専用（[benchmark.md](benchmark.md) の注意） |
| JVM（任意ホスト FS） | ホスト FS に従う | ✓ | JDK 依存 | メディア依存 | ホスト FS が支持対象の場合に準用 |
| macOS ARM64 / APFS | ✓ | ✓（弱い） | ✓ | **未資格** | 開発・CI 用 |
| NFS / CephFS / ネットワーク FS | 保証できない | 保証できない | 保証できない | 不可 | **非支持** |

- 「JVM の行」はホスト FS が支持対象（ローカル ext4/xfs 等）のときにのみ支持する。JVM は
  `Dispatchers.IO` で JDK の I/O を使うが、耐久意味論はホスト FS とカーネルが決める
- ZFS（本開発機の `/home`）でも JVM の dir flush は観測上動作するが、これは観測例であり
  マトリクスの支持行は ext4/xfs を基準にする

## 6. Kubernetes PV の前提と起動時チェック

- 前提: `ReadWriteOnce` のローカル / ブロック PV（ext4 / xfs）。NFS backed PV は非支持
- 排他的書き込み所有権は writer ロック実装（#53）で保証する:
  - JVM: `JvmExclusiveFileOwner`。`.fortis-writer.lock` への advisory lock（`tryLock`）。既に所有者がいると
    `WriterAlreadyOwned` で起動しない → 重複 Pod 起動（overlapping replacement）は 2 重書き込みにならず失敗する
  - Native: `PosixExclusiveFileOwner`。`.fortis-writer.lock` への `fcntl` 書き込みロック + `fstat` / `lstat` の
    `st_dev` / `st_ino` 照合（同一プロセス内の重複取得もレジストリで拒否）。symlink 祖先は `realpath` で正規化し、
    symlink 化されたデータルート / lock ファイルは拒否。Linux x64 でテスト済み、macOS ARM64 は未検証
  - lock ファイルの実体チェック（`NOFOLLOW_LINKS` + `fileKey` 照合 / `fstat`・`lstat` の dev/ino 照合）。
    識別子を返せないファイルシステムや不一致は例外 = fail closed
  - 制約: ネットワーク FS 上のロック意味論は範囲外（KDoc に明記済み）— これは 5 節の非支持行とも一致する
- 起動順序の契約: 所有権の取得は WAL / RaftLog / Snapshot のどのファイルを開くよりも前に行う

## 7. エラーハンドリング契約

| 発生箇所 | 挙動 | 呼び出し側の責任 |
| --- | --- | --- |
| `EINTR`（Native の read/write/fsync） | ライブラリ内で再試行 | なし |
| 部分書き込み | 戻り値で返す | 戻り値でループする |
| `ENOSPC` / `EIO`（write） | 例外（Native: `FsException`、JVM: `IOException`） | その提案は確定扱いにしない |
| `ENOSPC` / `EIO`（fsync） | 例外。**書き込み自体は成功している可能性がある** | 耐久性は不明として扱い、確定判断を進めない。復旧はログ / スナップショットの再構築に任せる |
| 書き込み中のキャンセル（JVM interruptible channel） | チャネルが close され結果は不明 | 結果不明として扱う |
| `rename` / dirsync の失敗 | 例外。置換は適用されていないか不明 | publish 手順は再試行可能に（原子的置換 + 読み戻し検証の規律。`FileRaftSnapshotStore` と同じ） |

fsync の失敗が「不明」になる点は、KV の `OutcomeUnknown`（同じ要求の再送で収束）と同じ方針である。

## 8. クラッシュリカバリとの接続（#40〜#43）

スナップショットの publish とインストールは、クラッシュ後の再開で
「旧世代または新世代のどちらかの有効な状態」に収束することをテストで資格付けしている
（`SnapshotPublicationTest` / `SnapshotDurabilityTest` / `FileRaftPersistentStateCrashTest` 等）。
Raft ログの append / truncate / compaction publish / reopen 境界の障害は `RaftLogFileAccess` の
注入シームを使う `FileRaftLogCrashTest` で、部分書き込み・fsync 失敗・rename / dir fsync 失敗後の
再起動と回復を検証している。
本 doc はそれらの下支えとなる `io` 層の挙動を明示したものであり、新たな資格の主張を追加しない。

## 9. 残件（資格付けを進めるため）

- [ ] 書き込み / fsync / rename / dirsync / close / 再開の各境界での決定論的 fault injection テストの拡充（独立プロセスでの reopen 検査を含む）
- [ ] 対応環境での実測に基づく電源断資格（UPS / ドライブキャッシュ設定込み）と、Kivra #71/#64 等の下流 cutover gate への証跡提供
