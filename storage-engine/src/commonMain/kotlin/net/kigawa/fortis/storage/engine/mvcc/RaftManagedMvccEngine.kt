package net.kigawa.fortis.storage.engine.mvcc

/**
 * Raft が版と GC 境界を管理するときに [VersionedFortisStorageEngine] へ要求する操作。
 * `StorageEngineStateMachine` はこの型のエンジンに対して Raft 管理下の適用・復元を行う。
 *
 * 版は Raft log index であり、適用は log 順に 1 度ずつ行われる。同じ index の再適用は
 * 状態機械が省くので、実装は index が単調に増えることだけを仮定してよい。
 */
interface RaftManagedMvccEngine : VersionedFortisStorageEngine {
    /** Raft が版と GC 境界を管理する。ローカル counter / GC 使用後の切り替えは拒否する。 */
    fun bindToRaft()

    /** 確定済み Raft ログの GC 境界を適用する。pin は release 用に保持する。 */
    suspend fun applyReplicatedGcBoundary(safePoint: Long)

    /** 復旧用に履歴・floor・発行済み版を原子的に取得する。 */
    suspend fun checkpoint(): MvccCheckpoint

    /** Raft スナップショットで確定履歴と境界を置き換え、ローカルの pin と予約を破棄する。 */
    suspend fun installCommittedSnapshot(history: List<MvccHistoryRecord>, floor: Long, issuedTimestamp: Long)

    /**
     * 1 ログエントリ分の変更と付随記録（受付記録など）を同じ排他区間で適用し、永続化する。
     * 永続エンジンは変更と [side] を 1 つのレコードとして書き、片方だけが残る状態を作らない。
     * 既定は [putAt] / [deleteAt] を順に適用し、[side] は保持しない（メモリエンジン向け）。
     */
    suspend fun applyEntry(index: Long, mutations: List<MvccMutation>, side: ByteArray?) {
        for (mutation in mutations) {
            val value = mutation.value
            if (value == null) deleteAt(mutation.key, index) else putAt(mutation.key, value, index)
        }
    }

    /** [applyEntry] で記録した付随記録を log index ごとに返す。スナップショットより新しい分だけ残る。 */
    suspend fun sideRecords(): Map<Long, ByteArray> = emptyMap()

    /**
     * 復元対象が空でなくても、それを包含するスナップショットで置き換えてよいか。
     * ディスクから復元した状態を持つエンジン（既定は偽 = メモリエンジン）だけが真を返す。
     * メモリエンジンで空でない状態への復元は適用済み状態の破棄なので拒否する。
     */
    val restoresOverExistingState: Boolean get() = false

    /** スナップショットを publish した後に呼ぶ。永続状態をスナップショット（受付記録を含む）に揃える。 */
    suspend fun onSnapshotPublished() = Unit
}

/** [RaftManagedMvccEngine.applyEntry] の 1 変更。[value] が null なら削除。 */
class MvccMutation(
    val key: ByteArray,
    val value: ByteArray?,
)
