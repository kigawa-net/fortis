# MVCC 契約（#21）

この checkout の version store は `storage-engine/.../mvcc/MemoryMvccStorageEngine`（メモリ）と
`FileMvccStorageEngine`（base + tail に永続化。設計は [persistent-mvcc-engine.md](persistent-mvcc-engine.md)）。
既存の `VersionedFortisStorageEngine` のメソッドは維持し、新しい操作は具象クラスに追加する。

## Timestamp と write intent

- `nextTimestamp()` はエンジンの Mutex 内で単調 counter を進める。既存の `put` / `delete`、`beginWrite` は同じ counter を使い、`putAt` / `deleteAt` の明示版と compaction floor も追い越す。abort や競合でも発行済み版は再利用しない。`Long.MAX_VALUE` 到達後の発行は例外となる。
- `beginWrite(key, value, reads)` は即座に版を予約する。`value=null` は削除。commit するまで値・履歴・`latestVersion()` に公開しない。入力と取得したバイト配列の変更は内部状態に影響しない。
- `commit(intent)` と `abort(intent)` は生成元のエンジンで一度だけ実行できる。abort と競合した予約は stale となり、GC 対象になる。
- `readVersioned(key)` は値と版を原子的に読む。これを `reads` に渡すと、commit と同じ排他区間で各キーの版を検証する。変更時は `READ_CONFLICT` として書き込みを公開しない。値が元に戻る ABA、未存在キーの挿入・削除、tombstone も版で区別する。読み取り依存のない blind write は空の `reads` を使える。
- write の後勝ちは **予約 timestamp の順序** で決める。後の予約が確定した場合、古い予約は `SUPERSEDED` になる。取得済み snapshot への後付け変更を防ぐため、別キーでも公開済み最大版以下の予約は確定できない。必要なら新しい intent で再試行する。
- Raft 管理下では、確定済みログの index だけを版として使う。比較は同じ Raft グループ内で行い、キーごとに確定版は厳密に増加する。同一の batch 内の複数キーは版を共有する。未コミットのログが切り詰められて index が再利用されても、公開済みの版は再利用されない。
- Raft に接続したメモリ MVCC では `nextTimestamp()`、`beginWrite()`、版指定なしの `put` / `delete` は `IllegalStateException` になる。明示版 API は適用済みログやスナップショットの再生用で、スタンドアロン利用時は従来どおり順不同の履歴再生もできる。
- ローカル write intent は生成元のエンジンで管理する。Raft では `PREPARE` をログで適用して `RequestReceiptLedger` に受付記録を保存し、v2 スナップショットにも含める。変更は `COMMIT_PREPARED` の適用時にそのログ index で可視化する。

## Pin と GC

- `snapshot()` は版の取得だけ。`retainLatest()` は取得と pin を原子的に行い、`retain(version)` は指定版を pin する。同じ版の複数 pin は参照数で管理し、取得した回数だけ `release` する。
- スタンドアロンの `gcSafePoint()` は active pin の最小版を返す。pin がない場合は発行済み最大版（floor を含む）の次版、上限時は `Long.MAX_VALUE`。この境界より低い版を GC できる。
- スタンドアロンの `collectGarbage()` は同じ排他区間で safe point を計算し、適用済み最大版までの履歴を compact し、境界未満の stale 予約を削除する。返り値は削除した予約数。active intent は stale として回収しない。
- 既存の `compact` と同じく、各キーの境界以前の最新値を後続版の読み取り用に残す。GC 後の `get` は変わらず、floor 未満の `getAt` は例外、`scanPrefixAt` は `Compacted` を返す。floor 自体の読み取りは可能。
- pin の既存契約に従い、floor 以下の版は新規 retain できない。pin なしで最新版まで GC した後は、次の版を書き込むまで `retainLatest()` も失敗する。

## Snapshot と crash 回復

- `checkpoint()` は全履歴、適用済み最大版、発行済み counter、compaction floor、未確定予約の版を原子的に保存する。`restoreCheckpoint()` は空のエンジンへ復元する。これはメモリ上の状態転送 API であり、ディスク永続化は呼び出し側の責務。
- 復旧時は旧プロセスの pin を持ち越さず、未確定予約はすべて stale として GC できる。未確定値は復元も公開もせず、counter は予約版を超えて継続する。checkpoint の配列を変更しても保存内容は変わらない。
- `StorageEngineStateMachine.snapshotData()` はメモリ MVCC の確定履歴（tombstone を含む）、受付記録、compaction floor、発行済み timestamp 上限を v2 に保存する。v1 は floor を 0 とし、確定履歴の最大版から timestamp を復元する。
- 永続化には `FileRaftSnapshotStore` を使う。`RaftRuntime.saveMvccSnapshot()` は適用済み index とデータを同じ排他区間で保存し、ログを圧縮する。再起動時は `RaftNodeBuilder.build` のスナップショット適用関数で `restoreSnapshot` を呼ぶ。受信側は `RaftRuntime` の適用関数で `installSnapshot` を呼び、履歴・受付記録・floor・timestamp 上限をスナップショットの値に置き換える。置き換え時にローカルの pin と予約は失効する。スタンドアロンでスナップショットをインストールする場合、timestamp 上限はローカルとスナップショットの大きい値を保持する。

## 複数レプリカでの GC と可視性

- `RaftRuntime.proposeCollectGarbage()` はリーダーが適用済みの最大 MVCC 版 `latest` の次版を排他的な safe point としてログに記録する。上限は `Long.MAX_VALUE`。保持窓付きの `proposeCollectGarbage(retainRevisions = N)` は `max(0, latest - N)` を記録する。窓の単位は Raft log index の差で、キーごとの履歴件数とは独立している。保持窓を広げても過去の floor は戻らない。
- Raft 管理下の floor は確定済みログとスナップショットで決まる。各レプリカは記録された safe point 未満を対象とし、適用済み最大 MVCC 版まで圧縮する。pin はローカル読み取り用であり、Raft GC は pin を参照せず適用される。floor 未満になった pin の版で `getAt` は例外、`scanPrefixAt` は `Compacted` を返す。失効した pin も `release` できる。
- 3 レプリカで pin の有無、ログ追従、リーダー交代、再起動、InstallSnapshot をまたいで履歴・floor・スナップショットの一致を検証する。未コミットの末尾が切り詰められた場合の版の単調性と、`PREPARE` の受付記録の復元も検証する。

## active transaction の読み取り版の保護

- `KvTransactionCoordinator` はローカルで開始・未完了のトランザクションの読み取り版（`begin()` 時に各レンジで確定した `latestRevision`）を追跡し、`minActiveReadRevision(rangeId)` でレンジ別の最小値を返す。
- `RaftRuntime.gcFloorGuard` にこの関数を設定すると、リーダーは `proposeCollectGarbage` の safe point を保護版まで下げる（`min(guard, safePoint)`）。safe point は 1 エントリのログで複製されるため、各レプリカの floor は決定論的に同じ値に収束する。
- 保護は `commit()` / `abort()` が確定した時点、またはジャーナル記録が完了済みに進んだ・削除された時点で解除される。結果不明（`KvTransactionOutcomeUnknownException`）のトランザクションは保護を維持し、記録の GC で解除する。`begin()` が開始を記録できなかった場合は保護を登録しない。
- 保護はリーダー上の active transaction を対象とする。フォロワーの active read（quorum read の返答待ち）と、跨レンジスキャンのカーソルが保持する版は保護対象外であり、GC が版を失った場合は `ScanResult.RevisionCompacted`（部分結果は返さない）で fail closed とし、新しい revision で最初から再スキャンする責務をクライアントに持たせる。リーダー交代後の未確定トランザクションの確定自体は `PREPARE` 受付記録（GC されない）で完結するため、floor の進行で壊れない。
- `FortisKvServer` はリーダーでスナップショット間隔（`FORTIS_SNAPSHOT_INTERVAL_SECONDS`、既定 300 秒）ごとに、最後のスナップショット以降に新しい適用があれば `proposeCollectGarbage(retainRevisions)` を提案し、その後にスナップショットを保存する。保持窓は `FORTIS_MVCC_GC_RETAIN_REVISIONS`（既定 10000、`-1` で無効）。対象はデータレンジと、複数レンジ構成のトランザクション・ジャーナル Group（`kv-transaction-journal`）を含む。複数レンジの MVCC 構成では各データレンジの `gcFloorGuard` に `KvTransactionCoordinator.minActiveReadRevision` を配線する。`merkle` エンジンでは GC を提案しない。

## 後課題

複数グループをまたぐ順序付け（HLC を含む）と、フォロワーの active read を含むレプリカ横断の保持版の伝播（lease / epoch 等）は、別 issue に切り出す。
