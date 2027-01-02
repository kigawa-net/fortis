package net.kigawa.fortis.raft.sim

/**
 * クライアントが観測した 1 操作。`invoke` は呼び出し時刻、`complete` は応答時刻（仮想時間の論理 tick）。
 *
 * 結果が不明（[KvOperationResult.Unknown]）の操作や応答がまだ無い操作（`complete == null`）は
 * **pending** として扱う。pending は失敗ではないので、呼び出し後いつ線形化されてもよく、
 * 線形化されない（効果が現れない）ことも許す（#57）。
 *
 * `requestId` は #44 の冪等再送と同じ安定した要求識別子。同じ `requestId` の試行は同じ操作・
 * 同じ完了結果を持たなければならない。
 */
data class HistoryOperation(
    val requestId: String,
    val operation: KvOperation,
    val invoke: Long,
    val complete: Long? = null,
    val result: KvOperationResult? = null,
)

/** 逐次仕様の対象となる KV 操作。 */
sealed interface KvOperation {
    data class Put(val key: String, val value: String) : KvOperation
    data class Delete(val key: String) : KvOperation
    data class Read(val key: String) : KvOperation
}

/** 操作の応答。`Unknown` はタイムアウトなどで結果が分からないことを表す。 */
sealed interface KvOperationResult {
    data object Ok : KvOperationResult
    data class ReadValue(val value: String?) : KvOperationResult
    data object Unknown : KvOperationResult
}

/** 線形化検査の結果。成功時は 1 つの線形化順（[HistoryOperation.requestId] の列）を持つ。 */
data class LinearizabilityCheck(
    val linearization: List<String>?,
    val violation: String?,
) {
    val ok: Boolean get() = violation == null
}

/**
 * Put / Delete / Read の単一キー KV 逐次仕様（初期値は存在しない）に対する線形化検査（#57）。
 *
 * 完了した操作は呼び出しから応答までの間の時点で線形化され、実時間順（応答が次の呼び出しより
 * 前）を守らなければならない。UNKNOWN / pending の操作は呼び出し以降の任意の時点で
 * 線形化可能で、線形化しないことも選べる。書き込みの pending は効果を及ぼす場合と
 * 及ぼさない場合の両方を探索し、読み取りの pending は状態に影響しないので無視する。
 */
object LinearizabilityChecker {
    /**
     * 履歴を検査する。線形化可能なら [LinearizabilityCheck.ok] が true、そうでなければ
     * 違反理由を [LinearizabilityCheck.violation] に返す。
     */
    fun check(history: List<HistoryOperation>): LinearizabilityCheck {
        validateHistory(history).firstOrNull()?.let { return LinearizabilityCheck(null, it) }

        val completed = history.indices.filter { isCompleted(history[it]) }.toSet()
        val pendingWrites = history.indices.filter {
            !isCompleted(history[it]) && history[it].operation !is KvOperation.Read
        }
        val order = mutableListOf<Int>()
        val failed = mutableSetOf<SearchKey>()
        val found = search(
            history = history,
            completed = completed,
            pendingWrites = pendingWrites,
            remaining = completed,
            usedPending = emptySet(),
            state = emptyMap(),
            lastTime = Long.MIN_VALUE,
            order = order,
            failed = failed,
        )
        if (!found) {
            return LinearizabilityCheck(
                null,
                "history is not linearizable: ${describe(history)}",
            )
        }
        return LinearizabilityCheck(order.map { history[it].requestId }, null)
    }

    private fun search(
        history: List<HistoryOperation>,
        completed: Set<Int>,
        pendingWrites: List<Int>,
        remaining: Set<Int>,
        usedPending: Set<Int>,
        state: Map<String, String>,
        lastTime: Long,
        order: MutableList<Int>,
        failed: MutableSet<SearchKey>,
    ): Boolean {
        if (remaining.isEmpty()) return true
        val key = SearchKey(remaining, usedPending, lastTime, state)
        if (key in failed) return false

        val candidates = (remaining + pendingWrites.filterNot { it in usedPending })
            .sortedWith(compareBy({ history[it].invoke }, { it }))
        for (index in candidates) {
            val entry = history[index]
            val time = maxOf(lastTime, entry.invoke)
            val deadline = if (index in completed) entry.complete!! else Long.MAX_VALUE
            if (time > deadline) continue
            if (!matchesResult(entry, state)) continue

            val nextState = apply(entry.operation, state)
            val nextRemaining = if (index in completed) remaining - index else remaining
            val nextPending = if (index in pendingWrites) usedPending + index else usedPending
            order += index
            if (search(
                    history = history,
                    completed = completed,
                    pendingWrites = pendingWrites,
                    remaining = nextRemaining,
                    usedPending = nextPending,
                    state = nextState,
                    lastTime = time,
                    order = order,
                    failed = failed,
                )
            ) {
                return true
            }
            order.removeAt(order.lastIndex)
        }
        failed += key
        return false
    }

    private fun matchesResult(entry: HistoryOperation, state: Map<String, String>): Boolean =
        when (val operation = entry.operation) {
            is KvOperation.Put, is KvOperation.Delete -> true
            is KvOperation.Read -> when (val result = entry.result) {
                null, KvOperationResult.Unknown -> true
                is KvOperationResult.ReadValue -> result.value == state[operation.key]
                KvOperationResult.Ok -> false
            }
        }

    private fun apply(operation: KvOperation, state: Map<String, String>): Map<String, String> =
        when (operation) {
            is KvOperation.Put -> state + (operation.key to operation.value)
            is KvOperation.Delete -> state - operation.key
            is KvOperation.Read -> state
        }

    private fun isCompleted(entry: HistoryOperation): Boolean =
        entry.complete != null &&
            entry.result != null &&
            entry.result !is KvOperationResult.Unknown

    private fun validateHistory(history: List<HistoryOperation>): List<String> {
        val violations = mutableListOf<String>()
        for ((index, entry) in history.withIndex()) {
            val label = "operation[$index](${entry.requestId})"
            if (entry.complete != null && entry.complete < entry.invoke) {
                violations += "$label completed before invocation: ${entry.complete} < ${entry.invoke}"
            }
            val result = entry.result
            if (result == null && entry.complete != null) {
                violations += "$label has a completion time without a result"
            }
            if (result != null && result !is KvOperationResult.Unknown && entry.complete == null) {
                violations += "$label has a result without a completion time"
            }
            if (result != null && result is KvOperationResult.Ok && entry.operation is KvOperation.Read) {
                violations += "$label is a read with Ok result"
            }
            if (result is KvOperationResult.ReadValue && entry.operation !is KvOperation.Read) {
                violations += "$label is not a read with ReadValue result"
            }
        }
        history.groupBy { it.requestId }.forEach { (requestId, attempts) ->
            val first = attempts.first()
            attempts.drop(1).forEach { attempt ->
                if (attempt.operation != first.operation) {
                    violations += "request $requestId retried with a different operation"
                }
            }
            val completedResults = attempts
                .filter { isCompleted(it) }
                .map { it.result }
                .distinct()
            if (completedResults.size > 1) {
                violations += "request $requestId returned different completed results: $completedResults"
            }
        }
        return violations
    }

    private fun describe(history: List<HistoryOperation>): String =
        history.joinToString(prefix = "[", postfix = "]") { entry ->
            val interval = "[${entry.invoke},${entry.complete ?: "open"}]"
            "${entry.requestId}:${entry.operation}$interval->${entry.result}"
        }

    private data class SearchKey(
        val remaining: Set<Int>,
        val usedPending: Set<Int>,
        val lastTime: Long,
        val state: Map<String, String>,
    )
}
