package net.kigawa.fortis.raft.meta

import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Replica 移動の実データ処理を担う実行器。
 *
 * 同じ [ReplicaMigration] を再実行しても結果が変わらない（冪等）こと。
 * 実データのコピーと旧レプリカの停止手順は上位層が実装する。
 */
fun interface ReplicaMigrationExecutor {
    suspend fun migrate(move: ReplicaMigration)
}

/**
 * 操作ジャーナルに Phase を記録しながら Replica 再配置を進めるコントローラ。
 *
 * 途中でクラッシュしても [resume] で同じ Operation ID から継続できる。
 * データ移動は [ReplicaMigrationExecutor]、配置確定は Meta Raft の `SetReplicas` が担う。
 */
class RebalanceController(
    private val meta: MetaRaft,
    private val executor: ReplicaMigrationExecutor,
) {
    /**
     * 新しい再配置操作を Meta Raft に記録して開始する。
     *
     * 全 Phase が終わるまで進める。途中失敗時は例外を送出し、[resume] で再開する。
     */
    suspend fun run(
        operationId: String,
        moves: List<ReplicaMigration>,
        timeout: Duration = 5.seconds,
    ) {
        meta.beginOperation(operationId, moves, timeout)
        resume(operationId, timeout)
    }

    /**
     * Meta Raft に記録済みの操作を現在 Phase から再開する。
     *
     * 終端 Phase の操作は何もしない。
     */
    suspend fun resume(operationId: String, timeout: Duration = 5.seconds) {
        val operation = meta.snapshot(timeout).operations[operationId]
            ?: throw IllegalArgumentException("Unknown operation: $operationId")
        if (operation.isFinished()) return

        if (operation.phase == MetaOperationPhase.PLANNED) {
            meta.advanceOperation(operationId, MetaOperationPhase.PLANNED, MetaOperationPhase.COPYING, timeout)
        }
        if (operation.phase == MetaOperationPhase.PLANNED || operation.phase == MetaOperationPhase.COPYING) {
            for (move in operation.moves) executor.migrate(move)
            meta.advanceOperation(operationId, MetaOperationPhase.COPYING, MetaOperationPhase.READY, timeout)
        }

        // READY: 現在の replica 集合を Meta に反映し、epoch を進める。
        for (move in operation.moves) {
            val range = meta.snapshot(timeout).ranges[move.rangeId]
                ?: throw IllegalStateException("Range disappeared during operation: ${move.rangeId.value}")
            val desired = (range.replicas - move.fromNodeId) + move.toNodeId
            // 直前の試行で SetReplicas がコミット済みなら、そのまま次の移動へ進む（再開用）。
            if (range.replicas == desired) continue
            require(move.fromNodeId in range.replicas && move.toNodeId !in range.replicas) {
                "Range ${move.rangeId.value} replicas changed unexpectedly"
            }
            meta.setReplicas(range.rangeId, range.epoch, desired, timeout)
        }
        meta.advanceOperation(operationId, MetaOperationPhase.READY, MetaOperationPhase.COMPLETED, timeout)
    }

    /** 進行中の操作を中断する。 */
    suspend fun abort(operationId: String, timeout: Duration = 5.seconds) {
        val operation = meta.snapshot(timeout).operations[operationId]
            ?: throw IllegalArgumentException("Unknown operation: $operationId")
        if (operation.isFinished()) return
        meta.advanceOperation(operationId, operation.phase, MetaOperationPhase.ABORTED, timeout)
    }
}
