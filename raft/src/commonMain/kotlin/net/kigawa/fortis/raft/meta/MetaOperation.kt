package net.kigawa.fortis.raft.meta

/** Replica 再配置操作の進行段階。 */
enum class MetaOperationPhase {
    /** 計画済みでまだデータ移動を開始していない。 */
    PLANNED,
    /** データ移動中。途中失敗しても同じ Phase から再開する。 */
    COPYING,
    /** データ移動が完了し、Meta の配置切替を待っている。 */
    READY,
    /** 配置切替まで完了した。 */
    COMPLETED,
    /** 中断された。再実行する場合は新しい Operation ID を使う。 */
    ABORTED,
}

/**
 * クラッシュ後に継続・再実行するための Replica 再配置操作。
 *
 * [operationId] は一意で、[moves] は同じレンジを重複して含まない。
 */
data class MetaOperation(
    val operationId: String,
    val phase: MetaOperationPhase,
    val moves: List<ReplicaMigration>,
) {
    init {
        require(operationId.isNotBlank()) { "operationId must not be blank" }
        require(moves.isNotEmpty()) { "operation must contain at least one move" }
        require(moves.map { it.rangeId }.toSet().size == moves.size) {
            "operation must not contain duplicate ranges"
        }
        for (move in moves) {
            require(move.fromNodeId != move.toNodeId) {
                "move must change node: ${move.rangeId.value}"
            }
        }
    }

    /** 終端 Phase に達しているかを返す。 */
    fun isFinished(): Boolean = phase == MetaOperationPhase.COMPLETED || phase == MetaOperationPhase.ABORTED

    /** 次に進める Phase かどうかを返す。 */
    fun canTransitionTo(next: MetaOperationPhase): Boolean = when (phase) {
        MetaOperationPhase.PLANNED -> next == MetaOperationPhase.COPYING || next == MetaOperationPhase.ABORTED
        MetaOperationPhase.COPYING -> next == MetaOperationPhase.READY || next == MetaOperationPhase.ABORTED
        MetaOperationPhase.READY -> next == MetaOperationPhase.COMPLETED || next == MetaOperationPhase.ABORTED
        MetaOperationPhase.COMPLETED, MetaOperationPhase.ABORTED -> false
    }
}
