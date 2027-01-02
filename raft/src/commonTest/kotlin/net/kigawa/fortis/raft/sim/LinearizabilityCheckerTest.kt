package net.kigawa.fortis.raft.sim

import kotlin.math.max
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Put / Delete / Read の履歴に対する線形化検査のテスト（#57）。
 * 完了操作の実時間順、UNKNOWN / pending の任意線形化、再送の同一識別子を検証する。
 */
class LinearizabilityCheckerTest {
    @Test
    fun sequentialHistoryIsLinearizableInOrder() {
        val history = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("r1", KvOperation.Read("k"), 3, 4, KvOperationResult.ReadValue("v1")),
            op("d1", KvOperation.Delete("k"), 5, 6, KvOperationResult.Ok),
            op("r2", KvOperation.Read("k"), 7, 8, KvOperationResult.ReadValue(null)),
        )
        val check = LinearizabilityChecker.check(history)
        assertTrue(check.ok, "violation=${check.violation}")
        assertEquals(listOf("p1", "r1", "d1", "r2"), check.linearization)
    }

    @Test
    fun completedWriteBeforeReadCannotBeIgnored() {
        val history = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("r1", KvOperation.Read("k"), 3, 4, KvOperationResult.ReadValue(null)),
        )
        val check = LinearizabilityChecker.check(history)
        assertFalse(check.ok)
        assertTrue(check.violation!!.contains("not linearizable"))
    }

    @Test
    fun concurrentReadMayObserveBeforeOrAfterWrite() {
        val put = op("p1", KvOperation.Put("k", "v1"), 0, 10, KvOperationResult.Ok)
        val readBefore = op("r1", KvOperation.Read("k"), 1, 2, KvOperationResult.ReadValue(null))
        val readAfter = op("r2", KvOperation.Read("k"), 3, 4, KvOperationResult.ReadValue("v1"))

        assertTrue(LinearizabilityChecker.check(listOf(put, readBefore)).ok)
        assertTrue(LinearizabilityChecker.check(listOf(put, readAfter)).ok)
    }

    @Test
    fun unknownWriteMayOrMayNotTakeEffect() {
        val history = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("p2", KvOperation.Put("k", "v2"), 3, 5, KvOperationResult.Unknown),
        )
        val readsV1 = history + op("r1", KvOperation.Read("k"), 6, 7, KvOperationResult.ReadValue("v1"))
        val readsV2 = history + op("r2", KvOperation.Read("k"), 6, 7, KvOperationResult.ReadValue("v2"))

        assertTrue(LinearizabilityChecker.check(readsV1).ok, "unknown write may be skipped")
        assertTrue(LinearizabilityChecker.check(readsV2).ok, "unknown write may take effect")
    }

    @Test
    fun pendingWriteWithoutCompletionMayTakeEffect() {
        val history = listOf(
            HistoryOperation("p1", KvOperation.Put("k", "v1"), invoke = 0),
            op("r1", KvOperation.Read("k"), 1, 2, KvOperationResult.ReadValue("v1")),
        )
        assertTrue(LinearizabilityChecker.check(history).ok)
    }

    @Test
    fun unknownDeleteMayOrMayNotTakeEffect() {
        val history = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("d1", KvOperation.Delete("k"), 3, 4, KvOperationResult.Unknown),
        )
        val readsDeleted = history + op("r1", KvOperation.Read("k"), 5, 6, KvOperationResult.ReadValue(null))
        val readsPresent = history + op("r2", KvOperation.Read("k"), 5, 6, KvOperationResult.ReadValue("v1"))

        assertTrue(LinearizabilityChecker.check(readsDeleted).ok)
        assertTrue(LinearizabilityChecker.check(readsPresent).ok)
    }

    @Test
    fun unknownReadDoesNotConstrainState() {
        val history = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("r1", KvOperation.Read("k"), 1, 3, KvOperationResult.Unknown),
            op("r2", KvOperation.Read("k"), 4, 5, KvOperationResult.ReadValue("v1")),
        )
        assertTrue(LinearizabilityChecker.check(history).ok)
    }

    @Test
    fun unknownWriteDoesNotFixContradiction() {
        val history = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("p2", KvOperation.Put("k", "v2"), 3, 4, KvOperationResult.Unknown),
            op("r1", KvOperation.Read("k"), 5, 6, KvOperationResult.ReadValue("v0")),
        )
        assertFalse(LinearizabilityChecker.check(history).ok)
    }

    @Test
    fun retryWithSameRequestIdIsValidated() {
        val retried = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("p1", KvOperation.Put("k", "v1"), 3, 5, KvOperationResult.Ok),
        )
        assertTrue(LinearizabilityChecker.check(retried).ok)

        val conflictingOperation = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("p1", KvOperation.Put("k", "v2"), 3, 5, KvOperationResult.Ok),
        )
        assertFalse(LinearizabilityChecker.check(conflictingOperation).ok)

        val conflictingRead = listOf(
            op("r1", KvOperation.Read("k"), 0, 2, KvOperationResult.ReadValue("a")),
            op("r1", KvOperation.Read("k"), 3, 5, KvOperationResult.ReadValue("b")),
        )
        assertFalse(LinearizabilityChecker.check(conflictingRead).ok)
    }

    @Test
    fun malformedCompletedEntriesAreRejected() {
        val missingResult = listOf(
            HistoryOperation("p1", KvOperation.Put("k", "v1"), invoke = 0, complete = 2),
        )
        assertFalse(LinearizabilityChecker.check(missingResult).ok)

        val missingCompletion = listOf(
            HistoryOperation("p1", KvOperation.Put("k", "v1"), invoke = 0, result = KvOperationResult.Ok),
        )
        assertFalse(LinearizabilityChecker.check(missingCompletion).ok)
    }

    @Test
    fun seededRandomLinearizableHistoriesAreAcceptedAndFinalReadMutationsRejected() {
        for (seed in 1L..5L) {
            val history = generateHistory(seed)
            val check = LinearizabilityChecker.check(history)
            assertTrue(check.ok, "seed=$seed violation=${check.violation} history=$history")

            val lastTime = history.maxOf { it.complete ?: it.invoke }
            val rejected = history + op(
                "final-read",
                KvOperation.Read("k1"),
                invoke = lastTime + 10,
                complete = lastTime + 11,
                result = KvOperationResult.ReadValue("impossible-value"),
            )
            assertFalse(LinearizabilityChecker.check(rejected).ok, "seed=$seed mutated history must be rejected")
        }
    }

    @Test
    fun putIfAbsentConditionAndRetryAreChecked() {
        val linearizable = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("c1", KvOperation.PutIfAbsent("k", "v2"), 3, 5, KvOperationResult.ConditionFailed),
            op("r1", KvOperation.Read("k"), 6, 7, KvOperationResult.ReadValue("v1")),
            op("d1", KvOperation.Delete("k"), 8, 9, KvOperationResult.Ok),
            op("c2", KvOperation.PutIfAbsent("k", "v3"), 10, 12, KvOperationResult.Ok),
            op("r2", KvOperation.Read("k"), 13, 14, KvOperationResult.ReadValue("v3")),
        )
        assertTrue(LinearizabilityChecker.check(linearizable).ok)

        val impossibleSuccess = listOf(
            op("p1", KvOperation.Put("k", "v1"), 0, 2, KvOperationResult.Ok),
            op("c1", KvOperation.PutIfAbsent("k", "v2"), 3, 5, KvOperationResult.Ok),
        )
        assertFalse(LinearizabilityChecker.check(impossibleSuccess).ok)

        val impossibleFailure = listOf(
            op("c1", KvOperation.PutIfAbsent("k", "v2"), 0, 2, KvOperationResult.ConditionFailed),
        )
        assertFalse(LinearizabilityChecker.check(impossibleFailure).ok)

        val unknownMayOrMayNotApply = listOf(
            op("c1", KvOperation.PutIfAbsent("k", "v2"), 0, 2, KvOperationResult.Unknown),
        )
        assertTrue(
            LinearizabilityChecker.check(
                unknownMayOrMayNotApply + op("r1", KvOperation.Read("k"), 3, 4, KvOperationResult.ReadValue("v2")),
            ).ok,
        )
        assertTrue(
            LinearizabilityChecker.check(
                unknownMayOrMayNotApply + op("r1", KvOperation.Read("k"), 3, 4, KvOperationResult.ReadValue(null)),
            ).ok,
        )

        // 同じ requestId の再送は 1 つの論理操作として扱う（2 回目の Ok は条件不一致にならない）。
        val retried = listOf(
            op("c1", KvOperation.PutIfAbsent("k", "v2"), 0, 2, KvOperationResult.Ok),
            op("c1", KvOperation.PutIfAbsent("k", "v2"), 3, 5, KvOperationResult.Ok),
            op("r1", KvOperation.Read("k"), 6, 7, KvOperationResult.ReadValue("v2")),
        )
        assertTrue(LinearizabilityChecker.check(retried).ok)
    }

    private fun generateHistory(seed: Long): List<HistoryOperation> {
        val random = Random(seed)
        val state = mutableMapOf<String, String>()
        val operations = mutableListOf<HistoryOperation>()
        var point = 100L
        repeat(8) { index ->
            val key = "k" + random.nextInt(1, 3)
            val operation = when (random.nextInt(4)) {
                0 -> KvOperation.Put(key, "v$index")
                1 -> KvOperation.Delete(key)
                2 -> KvOperation.PutIfAbsent(key, "v$index")
                else -> KvOperation.Read(key)
            }
            val result = when (operation) {
                is KvOperation.Put -> {
                    state[key] = operation.value
                    KvOperationResult.Ok
                }
                is KvOperation.Delete -> {
                    state.remove(key)
                    KvOperationResult.Ok
                }
                is KvOperation.PutIfAbsent -> {
                    if (state[key] == null) {
                        state[key] = operation.value
                        KvOperationResult.Ok
                    } else {
                        KvOperationResult.ConditionFailed
                    }
                }
                is KvOperation.Read -> KvOperationResult.ReadValue(state[key])
            }
            point += random.nextLong(5, 20)
            val invoke = max(0L, point - random.nextLong(1, 8))
            val complete = point + random.nextLong(1, 8)
            operations += HistoryOperation("op$index", operation, invoke, complete, result)
        }
        return operations.shuffled(random)
    }

    @Test
    fun pendingOperationsAreOptionalForCompletedHistory() {
        val history = listOf(
            HistoryOperation("p1", KvOperation.Put("k", "v1"), invoke = 0),
            op("p2", KvOperation.Put("k", "v2"), 1, 2, KvOperationResult.Ok),
            op("r1", KvOperation.Read("k"), 3, 4, KvOperationResult.ReadValue("v2")),
        )
        assertTrue(LinearizabilityChecker.check(history).ok)
    }

    private fun op(
        requestId: String,
        operation: KvOperation,
        invoke: Long,
        complete: Long,
        result: KvOperationResult,
    ): HistoryOperation = HistoryOperation(requestId, operation, invoke, complete, result)
}
