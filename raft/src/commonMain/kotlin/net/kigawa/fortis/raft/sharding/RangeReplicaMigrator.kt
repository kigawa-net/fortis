package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.raft.meta.MetaRaft
import net.kigawa.fortis.raft.meta.ReplicaMigration
import net.kigawa.fortis.raft.meta.ReplicaMigrationExecutor

/**
 * Replica 移動の実データ移行（全体設計 §6/§7 の #23 残件）。
 *
 * レンジを一時停止（全旧レプリカを freeze）し、旧レプリカのローカル状態から全レコードを
 * 新しいレプリカ構成の新しい Raft グループへ Put でコピーする。コピー完了後に
 * [RebalanceController] が Meta の `SetReplicas` で配置を切り替え、`reconcile` で
 * 旧レプリカのグループを破棄する。
 *
 * - 停止中のレンジへのクライアント操作は `RangeUnavailable` になる（計画移行のため一時停止）
 * - tombstone は移行しない（新グループでは不在と同じ扱い）
 * - revision は新グループの Raft log index として振り直される
 * - 途中失敗しても Meta の配置が切り替わるまでは旧レプリカ（移動元）の状態が残るため、
 *   同じ [ReplicaMigration] を再実行して冪等にやり直せる
 *
 * [prepareReplica] は新しいメタデータを受け取り、全新レプリカで新しいグループを作る
 * （リーダー選出もここで行う）。既存の split / merge 移行器と同じ責務分担。
 *
 * [drainTransactions] は freeze の前に呼ばれる。確定処理中のトランザクションがレンジへ
 * commit できるうちに片付けるためで、新しい `begin` を止めるのは呼び出し側の責務
 * （[net.kigawa.fortis.raft.txn.KvTransactionCoordinator.drainForReconfiguration] を渡す）。
 */
class RangeReplicaMigrator(
    private val managers: Map<String, RaftGroupManager>,
    private val meta: MetaRaft,
    private val prepareReplica: suspend (RangeMetadata) -> Unit,
    private val pageSize: Int = DEFAULT_MIGRATION_PAGE_SIZE,
    private val drainTransactions: suspend () -> Unit = {},
) : ReplicaMigrationExecutor {
    init {
        require(managers.isNotEmpty()) { "at least one node manager is required" }
        require(pageSize > 0) { "page size must be positive" }
    }

    override suspend fun migrate(move: ReplicaMigration) {
        val snapshot = meta.snapshot()
        val range = snapshot.ranges[move.rangeId]
            ?: throw RangeMigrationException("unknown range: ${move.rangeId.value}")
        require(range.state == RangeState.ACTIVE) {
            "Range is not active: ${move.rangeId.value}"
        }
        require(move.fromNodeId in range.replicas) {
            "Move source is not a replica: ${move.fromNodeId}"
        }
        require(move.toNodeId !in range.replicas) {
            "Move target is already a replica: ${move.toNodeId}"
        }
        val newReplicas = (range.replicas - move.fromNodeId) + move.toNodeId
        for (nodeId in range.replicas + newReplicas) {
            require(nodeId in managers) { "unknown node manager: $nodeId" }
        }
        val oldRoute = RangeRoute(GroupHandle(range.rangeId.value), range.epoch)
        val target = range.relocated(newReplicas)
        val newRoute = RangeRoute(GroupHandle(target.rangeId.value), target.epoch)

        // 0. 未確定トランザクションの片付け（新しい begin は呼び出し側が止めておく）。
        //    freeze 後は確定処理中の取引がレンジへ commit できないため、freeze 前に呼ぶ。
        drainTransactions()

        // 1. 旧レプリカを全て freeze し、それ以降の書き込みを止める（冪等）。
        for (nodeId in range.replicas) {
            try {
                managers.getValue(nodeId).freezeForMigration(oldRoute)
            } catch (expected: RangeUnavailableException) {
                // 再試行時は旧レプリカの一部がすでに破棄されている（移動元は残っている）。
                if (nodeId == move.fromNodeId) throw expected
            } catch (expected: StaleRangeEpochException) {
                // 保持レプリカは再試行時に新しい構成のグループへ置き換わっている。
                if (nodeId == move.fromNodeId) throw expected
            }
        }
        val source = managers.getValue(move.fromNodeId)

        // 2. 新レプリカ上の旧グループ（保持される旧レプリカ）と前回失敗時の新グループを片付ける。
        for (nodeId in newReplicas) {
            managers.getValue(nodeId).discardLocalGroup(range.rangeId)
        }

        // 3. 新しいレプリカ構成で新グループを準備する（呼び出し側がリーダー選出まで行う）。
        prepareReplica(target)

        // 4. freeze 済みの移動元から全レコードを読み、新グループへ書き込む（リダイレクト追従）。
        val io = MigrationIo(managers.filterKeys { it in newReplicas })
        val writeStart = newReplicas.first()
        var after: ByteArray? = null
        while (true) {
            val page = source.migrationRecords(oldRoute, after, pageSize)
            if (page.isEmpty()) break
            for (entry in page) {
                io.write(writeStart, newRoute, entry.key, entry.value)
            }
            after = page.last().key
        }
    }
}
