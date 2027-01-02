package net.kigawa.fortis.raft.sim

/**
 * クライアントが観測した 1 操作。`invoke` は呼び出し時刻、`complete` は応答時刻（仮想時間の論理 tick）。
 *
 * 結果が不明（[KvOperationResult.Unknown]）の操作や応答がまだ無い操作（`complete == null`）は
 * **pending** として扱う。pending は失敗ではないので、呼び出し後いつ線形化されてもよく、
 * 線形化されない（効果が現れない）ことも許す（#57）。
 *
 * `requestId` は #44 の冪等再送と同じ安定した要求識別子。同じ `requestId` の試行は同じ操作・
 * 同じ完了結果を持たなければならない。同じ `requestId` の複数試行は 1 つの論理操作にまとめ、
 * 最初の呼び出しから最初の完了応答までの区間で線形化点を探す。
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

    /** キーが不在（削除済みを含む）のときだけ書き込む条件付き batch（`KvCondition.Absent`）。 */
    data class PutIfAbsent(val key: String, val value: String) : KvOperation
    data class Read(val key: String) : KvOperation
}

/** 操作の応答。`Unknown` はタイムアウトなどで結果が分からないことを表す。 */
sealed interface KvOperationResult {
    data object Ok : KvOperationResult

    /** 条件付き書き込みの前提条件が成立せず、変更を適用しなかった。 */
    data object ConditionFailed : KvOperationResult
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
 * Put / Delete / PutIfAbsent / Read の単一キー KV 逐次仕様（初期値は存在しない）に対する
 * 線形化検査（#57）。
 *
 * 完了した操作は呼び出しから応答までの間の時点で線形化され、実時間順（応答が次の呼び出しより
 * 前）を守らなければならない。UNKNOWN / pending の操作は呼び出し以降の任意の時点で
 * 線形化可能で、線形化しないことも選べる。書き込みの pending は効果を及ぼす場合と
 * 及ぼさない場合の両方を探索し、読み取りの pending は状態に影響しないので無視する。
 * 同じ `requestId` の再送は 1 つの冪等な操作として扱う。
 */
object LinearizabilityChecker {
    /**
     * 履歴を検査する。線形化可能なら [LinearizabilityCheck.ok] が true、そうでなければ
     * 違反理由を [LinearizabilityCheck.violation] に返す。
     */
    fun check(history: List<HistoryOperation>): LinearizabilityCheck {
        validateHistory(history).firstOrNull()?.let { return LinearizabilityCheck(null, it) }

        val operations = coalesceRetries(history)
        val completed = operations.indices.filter { isCompleted(operations[it]) }.toSet()
        val pendingWrites = operations.indices.filter {
            !isCompleted(operations[it]) && operations[it].operation !is KvOperation.Read
        }
        val order = mutableListOf<Int>()
        val failed = mutableSetOf<SearchKey>()
        val found = search(
            history = operations,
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
        return LinearizabilityCheck(order.map { operations[it].requestId }, null)
    }

    /**
     * 同じ `requestId` の試行を 1 つの論理操作へまとめる。操作と完了結果の一致は
     * [validateHistory] で検証済み。区間は最初の呼び出しから最初の完了応答までとする。
     */
    private fun coalesceRetries(history: List<HistoryOperation>): List<LogicalOperation> {
        val earliestCompleted = mutableMapOf<String, Pair<Long, KvOperationResult>>()
        for (entry in history) {
            if (!isCompleted(entry)) continue
            val complete = entry.complete!!
            val result = entry.result!!
            val previous = earliestCompleted[entry.requestId]
            if (previous == null || complete < previous.first) {
                earliestCompleted[entry.requestId] = complete to result
            }
        }
        val firstInvoke = mutableMapOf<String, Long>()
        val firstOperation = mutableMapOf<String, KvOperation>()
        val firstResult = mutableMapOf<String, KvOperationResult?>()
        val order = mutableListOf<String>()
        for (entry in history) {
            if (entry.requestId !in firstOperation) {
                order += entry.requestId
                firstOperation[entry.requestId] = entry.operation
                firstInvoke[entry.requestId] = entry.invoke
                firstResult[entry.requestId] = entry.result
            } else {
                firstInvoke[entry.requestId] = minOf(firstInvoke.getValue(entry.requestId), entry.invoke)
            }
        }
        return order.map { requestId ->
            val completed = earliestCompleted[requestId]
            LogicalOperation(
                requestId = requestId,
                operation = firstOperation.getValue(requestId),
                invoke = firstInvoke.getValue(requestId),
                complete = completed?.first,
                result = completed?.second ?: firstResult[requestId],
            )
        }
    }

    private fun search(
        history: List<LogicalOperation>,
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

            val nextRemaining = if (index in completed) remaining - index else remaining
            val nextPending = if (index in pendingWrites) usedPending + index else usedPending
            for (nextState in transitions(entry, state)) {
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
        }
        failed += key
        return false
    }

    /**
     * 現在の状態 [state] で [entry] を線形化したときに遷移し得る状態を返す。
     * 完了した操作は記録された結果と整合しなければ空を返す。pending の条件付き書き込みは
     * 条件が成立すれば書き込み、成立しなければ状態を変えない（線形化しない選択は探索側が持つ）。
     */
    private fun transitions(
        entry: LogicalOperation,
        state: Map<String, String>,
    ): List<Map<String, String>> = when (val operation = entry.operation) {
        is KvOperation.Put -> listOf(state + (operation.key to operation.value))
        is KvOperation.Delete -> listOf(state - operation.key)
        is KvOperation.Read -> if (matchesRead(operation, entry.result, state)) {
            listOf(state)
        } else {
            emptyList()
        }

        is KvOperation.PutIfAbsent -> {
            val present = state[operation.key] != null
            val canApply = !present
            when (entry.result) {
                null, KvOperationResult.Unknown -> {
                    if (canApply) listOf(state + (operation.key to operation.value)) else listOf(state)
                }

                KvOperationResult.Ok -> if (canApply) listOf(state + (operation.key to operation.value)) else emptyList()
                KvOperationResult.ConditionFailed -> if (present) listOf(state) else emptyList()
                is KvOperationResult.ReadValue -> emptyList()
            }
        }
    }

    private fun matchesRead(
        operation: KvOperation.Read,
        result: KvOperationResult?,
        state: Map<String, String>,
    ): Boolean = when (result) {
        null, KvOperationResult.Unknown -> true
        is KvOperationResult.ReadValue -> result.value == state[operation.key]
        KvOperationResult.Ok, KvOperationResult.ConditionFailed -> false
    }

    private fun isCompleted(entry: HistoryOperation): Boolean =
        entry.complete != null &&
            entry.result != null &&
            entry.result !is KvOperationResult.Unknown

    private fun isCompleted(entry: LogicalOperation): Boolean =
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
            if (result is KvOperationResult.ConditionFailed && entry.operation !is KvOperation.PutIfAbsent) {
                violations += "$label is not a conditional write with ConditionFailed result"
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

    private data class LogicalOperation(
        val requestId: String,
        val operation: KvOperation,
        val invoke: Long,
        val complete: Long?,
        val result: KvOperationResult?,
    )

    private data class SearchKey(
        val remaining: Set<Int>,
        val usedPending: Set<Int>,
        val lastTime: Long,
        val state: Map<String, String>,
    )
}
