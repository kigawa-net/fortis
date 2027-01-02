package net.kigawa.fortis.raft

import net.kigawa.fortis.raft.batch.ApplyPlan
import net.kigawa.fortis.raft.batch.ConditionalBatchApplier
import net.kigawa.fortis.raft.batch.ConditionalBatchCodec
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.batch.MvccSnapshotMetadata
import net.kigawa.fortis.raft.batch.RequestReceiptLedger
import net.kigawa.fortis.raft.batch.StorageSnapshot
import net.kigawa.fortis.raft.scan.ScanEntry
import net.kigawa.fortis.raft.sharding.KeyOrder
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.LocalKvReader
import net.kigawa.fortis.storage.engine.FortisStorageEngine
import net.kigawa.fortis.storage.engine.mvcc.MvccMutation
import net.kigawa.fortis.storage.engine.mvcc.MvccScanResult
import net.kigawa.fortis.storage.engine.mvcc.RaftManagedMvccEngine
import net.kigawa.fortis.storage.engine.mvcc.VersionedFortisStorageEngine

/**
 * [FortisStorageEngine] を Raft の状態機械として使う。条件付き batch の受付記録は
 * [receipts] で持ち、適用と同一の決定で更新する。
 *
 * ストレージが [RaftManagedMvccEngine] のときは、再起動で永続エンジンに残った適用済み状態
 * （スナップショットより新しい分を含む）を活かす。条件付き batch は変更と受付記録を
 * [RaftManagedMvccEngine.applyEntry] で 1 つにして永続化し、起動時には
 * [RaftManagedMvccEngine.sideRecords] から受付記録を再構築する。そのため log index が
 * 復元済みの最大版以下のエントリは再適用しない（受付記録の再評価を避ける）。
 */
class StorageEngineStateMachine(
    private val storage: FortisStorageEngine,
) : VersionedRaftStateMachine, LocalKvReader {
    /** 条件付き batch の受付記録。適用と同一の決定で更新される。 */
    val receipts = RequestReceiptLedger()

    private val raftEngine: RaftManagedMvccEngine? = storage as? RaftManagedMvccEngine
    private var bound = false
    private var durableStateLoaded = false

    /** 復元済みで再適用を省ける最大の log index。結び付け時の永続エンジンの最大版。 */
    private var durableAppliedIndex = 0L

    /** 最後に復元（または保持を決めた）スナップショットのデータ最大版。この版以下の付随記録はスナップショットに含まれる。 */
    private var snapshotDataIndex = 0L
    private var restored = false

    override suspend fun apply(command: RaftCommand) = command.execute(storage)

    override suspend fun applyAt(command: RaftCommand, version: Long) {
        loadDurableState()
        if (version <= durableAppliedIndex) return
        if (command is RaftCommand.ConditionalBatch) {
            val engine = raftEngine
            if (engine == null) {
                ConditionalBatchApplier.apply(command.request, version, versioned(), receipts)
                return
            }
            when (val plan = ConditionalBatchApplier.plan(command.request, version, versioned(), receipts)) {
                is ApplyPlan.Handled -> Unit
                is ApplyPlan.Record -> {
                    val mutations = plan.mutations.map { mutation ->
                        when (mutation) {
                            is KvMutation.Put -> MvccMutation(mutation.key, mutation.value)
                            is KvMutation.Delete -> MvccMutation(mutation.key, null)
                        }
                    }
                    engine.applyEntry(version, mutations, ConditionalBatchCodec.encodeReceipt(plan.receipt))
                    receipts.record(plan.receipt)
                }
            }
        } else {
            command.executeAt(storage, version)
        }
    }

    /**
     * Raft へ結び付ける（`RaftNodeBuilder.build` から、スナップショット復帰の後・適用開始前に呼ぶ）。
     * 永続エンジンの復元済み状態を再適用の省略に使い、スナップショット復元が行われていなければ
     * 付随記録から受付記録を再構築する。繰り返し呼んでもよい。
     */
    internal suspend fun bindToRaft() {
        if (!bound) {
            raftEngine?.bindToRaft()
            bound = true
        }
        loadDurableState()
    }

    /**
     * [RaftApplier] の構築時に呼ぶ非 suspend 版。builder を通さずに結び付えた場合は、
     * 復元済み状態の読み込みと受付記録の再構築は最初の適用まで遅れる。
     */
    internal fun ensureBound() {
        if (bound) return
        raftEngine?.bindToRaft()
        bound = true
    }

    private suspend fun loadDurableState() {
        if (durableStateLoaded) return
        durableStateLoaded = true
        durableAppliedIndex = raftEngine?.latestVersion() ?: 0L
        if (!restored) {
            // スナップショットが無い（または store が無い）起動。台帳は空なので付随記録をすべて積む
            restored = true
            loadSideRecords()
        }
    }

    internal suspend fun gcSafePoint(retainRevisions: Long?): Long {
        val latest = versioned().latestVersion()
        return if (retainRevisions == null) {
            if (latest == Long.MAX_VALUE) latest else latest + 1
        } else {
            (latest - retainRevisions).coerceAtLeast(0)
        }
    }

    internal suspend fun compactBelowSafePoint(safePoint: Long) {
        raftEngine?.applyReplicatedGcBoundary(safePoint)
    }

    /** Local read; call through RaftRuntime.linearizableRead for a quorum-confirmed read. */
    override suspend fun get(key: ByteArray): ByteArray? = storage.get(key)

    /**
     * [bounds] 内で [after] より大きいキーを、キー順に最大 [limit] 件返す。
     * 線形化可能読み取りの中で呼ぶこと。
     */
    override suspend fun scanAfter(bounds: KeyRange, after: ByteArray?, limit: Int): List<ScanEntry> {
        val revision = latestRevision()
        val end = bounds.endExclusive
        val entries = mutableListOf<ScanEntry>()
        var cursor: ByteArray? = null
        do {
            val page = scanPrefixAt(byteArrayOf(), revision, cursor, 256)
            check(page is MvccScanResult.Page) { "Applied scan revision $revision was compacted" }
            for (entry in page.entries) {
                val key = entry.key
                if (end != null && KeyOrder.compare(key, end) >= 0) return entries
                if (after != null && KeyOrder.compare(key, after) <= 0) continue
                if (bounds.contains(key)) {
                    entries += ScanEntry(key, entry.value, entry.version)
                    if (entries.size == limit) return entries
                }
            }
            cursor = page.entries.lastOrNull()?.key
        } while (page.hasMore)
        return entries
    }

    /**
     * 値とそのキーの最終書き込み revision（Raft log index）を返す。未書き込みまたは削除済みは null。
     * 線形化可能読み取り（RaftRuntime.linearizableRead）の中で呼ぶこと。
     */
    suspend fun getWithRevision(key: ByteArray): StoredValue? {
        val value = storage.get(key) ?: return null
        return StoredValue(value, versioned().versionOf(key))
    }

    internal suspend fun getAt(key: ByteArray, revision: Long): ByteArray? = versioned().getAt(key, revision)

    internal suspend fun versionOf(key: ByteArray): Long = versioned().versionOf(key)

    /** 適用済みの最大 revision（Raft log index）。線形化可能読み取りの中で呼ぶこと。 */
    suspend fun latestRevision(): Long = versioned().latestVersion()

    /** revision 固定の prefix 走査 1 ページ。線形化可能読み取りの中で呼ぶこと。 */
    suspend fun scanPrefixAt(
        prefix: ByteArray,
        readRevision: Long,
        startAfter: ByteArray?,
        limit: Int,
    ): MvccScanResult = versioned().scanPrefixAt(prefix, readRevision, startAfter, limit)

    /**
     * 確定履歴と受付記録を保存する。メモリ MVCC の v2 には圧縮境界と発行済み版も含む。
     * 呼び出し側は適用が止まった状態
     * （[net.kigawa.fortis.raft.runtime.RaftRuntime.linearizableRead] 内など）で取得すること。
     */
    suspend fun snapshotData(): ByteArray {
        val checkpoint = raftEngine?.checkpoint()
        return if (checkpoint != null) {
            ConditionalBatchCodec.encodeSnapshot(
                checkpoint.history, receipts.entries(),
                MvccSnapshotMetadata(checkpoint.compactedFloor, checkpoint.issuedTimestamp),
            )
        } else {
            ConditionalBatchCodec.encodeSnapshot(versioned().exportHistory(), receipts.entries())
        }
    }

    /**
     * [snapshotData] の内容を状態機械へ復元する（RaftNodeBuilder のスナップショット適用関数）。
     * 通常は Raft へ結び付ける前に呼ぶ。結び付け後に対象が空なら従来どおり復元できる。
     *
     * 永続エンジンがスナップショットより新しい適用済み状態を持っていれば、スナップショットは
     * エンジンに復元せず、受付記録だけをスナップショットと付随記録から再構築する。それ以外は
     * 従来どおり空の状態機械へ復元する。途中失敗時は部分的に復元され得るため、失敗時は破棄すること。
     */
    suspend fun restoreSnapshot(data: ByteArray) {
        val snapshot = ConditionalBatchCodec.decodeSnapshot(data)
        val dataVersion = snapshot.history.maxOfOrNull { it.version } ?: 0L
        val engine = raftEngine
        if (engine?.restoresOverExistingState == true && engine.latestVersion() > dataVersion) {
            // エンジンの方が新しい。log の再適用は bindToRaft で省き、受付記録を再構築する
            check(receipts.size == 0) { "Receipt ledger restore target must be empty" }
            receipts.restore(snapshot.receipts)
            snapshotDataIndex = dataVersion
            restored = true
            loadSideRecords()
            return
        }
        if (engine?.restoresOverExistingState == true) {
            // ディスクから復元した状態はスナップショットが包含するので、置き換えできる
            check(receipts.size == 0) { "Receipt ledger restore target must be empty" }
        } else {
            check(versioned().latestVersion() == 0L && receipts.size == 0) {
                "Snapshot restore target must be empty"
            }
        }
        installSnapshotData(snapshot)
        snapshotDataIndex = dataVersion
        restored = true
    }

    /**
     * Raft の InstallSnapshot で状態を置き換える。適用と直列化して呼ぶこと。
     * ローカルの pin と未確定予約は失効する。
     */
    suspend fun installSnapshot(data: ByteArray) {
        installSnapshotData(ConditionalBatchCodec.decodeSnapshot(data))
        snapshotDataIndex = 0L
    }

    /** スナップショットを publish した後に呼ぶ。永続エンジンの base をスナップショットに揃える。 */
    internal suspend fun onSnapshotPublished() {
        raftEngine?.onSnapshotPublished()
    }

    private suspend fun installSnapshotData(snapshot: StorageSnapshot) {
        val target = versioned()
        val engine = raftEngine
        if (engine != null) {
            val issued = snapshot.mvcc?.issuedTimestamp ?: snapshot.history.maxOfOrNull { it.version } ?: 0L
            engine.installCommittedSnapshot(snapshot.history, snapshot.mvcc?.floor ?: 0L, issued)
            receipts.replace(snapshot.receipts)
            return
        }
        require(snapshot.mvcc == null || snapshot.mvcc == MvccSnapshotMetadata(0, snapshot.history.maxOfOrNull { it.version } ?: 0L)) {
            "MVCC snapshot metadata requires a Raft-managed MVCC engine"
        }
        for (record in snapshot.history) {
            val value = record.value
            if (value != null) {
                target.putAt(record.key, value, record.version)
            } else {
                target.deleteAt(record.key, record.version)
            }
        }
        receipts.restore(snapshot.receipts)
    }

    /** スナップショットに含まれない付随記録を台帳へ積む。済みの記録は読み飛ばす。 */
    private suspend fun loadSideRecords() {
        val engine = raftEngine ?: return
        for ((index, blob) in engine.sideRecords().entries.sortedBy { it.key }) {
            if (index <= snapshotDataIndex) continue
            val receipt = ConditionalBatchCodec.decodeReceipt(blob)
            if (receipts.find(receipt.principal, receipt.requestId) == null) receipts.record(receipt)
        }
    }

    private fun versioned(): VersionedFortisStorageEngine =
        checkNotNull(storage as? VersionedFortisStorageEngine) {
            "Conditional batch requires a versioned storage engine"
        }
}

/** [StorageEngineStateMachine.getWithRevision] の結果。[revision] は最終書き込みの Raft log index（>0）。 */
class StoredValue(value: ByteArray, val revision: Long) {
    val value: ByteArray = value.copyOf()
        get() = field.copyOf()

    override fun equals(other: Any?): Boolean =
        other is StoredValue && revision == other.revision && value.contentEquals(other.value)

    override fun hashCode(): Int = 31 * value.contentHashCode() + revision.hashCode()

    override fun toString(): String = "StoredValue(size=${value.size}, revision=$revision)"
}
