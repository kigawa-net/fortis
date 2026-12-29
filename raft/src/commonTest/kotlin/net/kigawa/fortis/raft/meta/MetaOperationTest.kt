package net.kigawa.fortis.raft.meta

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RpcRaftTransport

class MetaOperationTest {
    @Test
    fun operationJournalValidatesMovesAndAdvancesPhases() = runTest {
        val meta = openMeta()
        val rangeId = RangeId("r1")
        meta.putRange(RangeMetadata(KeyRange("r1", null, null), replicas = setOf("n1")))
        val move = ReplicaMigration(rangeId, "n1", "n2")

        meta.beginOperation("op-1", listOf(move))
        assertEquals(MetaOperationPhase.PLANNED, meta.snapshot().operations.getValue("op-1").phase)
        // 同じ ID・同じ計画の再送は冪等
        meta.beginOperation("op-1", listOf(move))
        assertEquals(listOf(move), meta.snapshot().operations.getValue("op-1").moves)

        // 検証: 未知レンジ・移動元がレプリカでない・移動先が既存レプリカ・重複 ID・同一レンジの並行操作
        assertFailsWith<IllegalArgumentException> {
            meta.beginOperation("bad", listOf(ReplicaMigration(RangeId("unknown"), "n1", "n2")))
        }
        assertFailsWith<IllegalArgumentException> {
            meta.beginOperation("bad", listOf(ReplicaMigration(rangeId, "n2", "n3")))
        }
        assertFailsWith<IllegalArgumentException> {
            meta.beginOperation("bad", listOf(
                ReplicaMigration(rangeId, "n1", "n2"),
                ReplicaMigration(rangeId, "n2", "n3"),
            ))
        }
        assertFailsWith<IllegalArgumentException> {
            meta.beginOperation("other", listOf(ReplicaMigration(rangeId, "n1", "n2")))
        }
        assertFailsWith<IllegalArgumentException> {
            meta.beginOperation("op-1", listOf(ReplicaMigration(rangeId, "n1", "n3")))
        }

        meta.advanceOperation("op-1", MetaOperationPhase.PLANNED, MetaOperationPhase.COPYING)
        assertEquals(MetaOperationPhase.COPYING, meta.snapshot().operations.getValue("op-1").phase)
        // 同じ Phase への再送は冪等
        meta.advanceOperation("op-1", MetaOperationPhase.PLANNED, MetaOperationPhase.COPYING)
        assertFailsWith<IllegalArgumentException> {
            meta.advanceOperation("op-1", MetaOperationPhase.COPYING, MetaOperationPhase.COMPLETED)
        }
        assertFailsWith<IllegalArgumentException> {
            meta.advanceOperation("op-1", MetaOperationPhase.PLANNED, MetaOperationPhase.READY)
        }

        meta.advanceOperation("op-1", MetaOperationPhase.COPYING, MetaOperationPhase.READY)
        meta.advanceOperation("op-1", MetaOperationPhase.READY, MetaOperationPhase.COMPLETED)
        assertEquals(MetaOperationPhase.COMPLETED, meta.snapshot().operations.getValue("op-1").phase)

        // 完了した操作のレンジは新しい操作を開始できる
        meta.beginOperation("op-2", listOf(move))
        assertEquals(MetaOperationPhase.PLANNED, meta.snapshot().operations.getValue("op-2").phase)
        meta.advanceOperation("op-2", MetaOperationPhase.PLANNED, MetaOperationPhase.ABORTED)
        assertFailsWith<IllegalArgumentException> {
            meta.advanceOperation("op-2", MetaOperationPhase.ABORTED, MetaOperationPhase.COPYING)
        }
    }

    @Test
    fun controllerCopiesSwitchesReplicasAndResumesAfterFailure() = runTest {
        val meta = openMeta()
        val rangeId = RangeId("r1")
        meta.putRange(RangeMetadata(KeyRange("r1", null, byteArrayOf(1)), replicas = setOf("n1")))
        val move = ReplicaMigration(rangeId, "n1", "n2")
        val copied = mutableListOf<ReplicaMigration>()

        val controller = RebalanceController(meta, ReplicaMigrationExecutor { copied += it })
        controller.run("op-1", listOf(move))
        assertEquals(listOf(move), copied)
        val completed = meta.snapshot()
        assertEquals(MetaOperationPhase.COMPLETED, completed.operations.getValue("op-1").phase)
        assertEquals(setOf("n2"), completed.ranges.getValue(rangeId).replicas)
        assertEquals(1L, completed.ranges.getValue(rangeId).epoch)

        // COPYING で失敗した操作は resume で続きから完了できる
        val secondRange = RangeId("r2")
        meta.putRange(RangeMetadata(KeyRange("r2", byteArrayOf(1), byteArrayOf(2)), replicas = setOf("n1")))
        val secondMove = ReplicaMigration(secondRange, "n1", "n3")
        meta.beginOperation("op-2", listOf(secondMove))
        meta.advanceOperation("op-2", MetaOperationPhase.PLANNED, MetaOperationPhase.COPYING)
        val failing = RebalanceController(meta, ReplicaMigrationExecutor { throw IllegalStateException("crash") })
        assertFailsWith<IllegalStateException> { failing.resume("op-2") }
        assertEquals(MetaOperationPhase.COPYING, meta.snapshot().operations.getValue("op-2").phase)

        val resumedCopied = mutableListOf<ReplicaMigration>()
        RebalanceController(meta, ReplicaMigrationExecutor { resumedCopied += it }).resume("op-2")
        assertEquals(listOf(secondMove), resumedCopied)
        val resumed = meta.snapshot()
        assertEquals(MetaOperationPhase.COMPLETED, resumed.operations.getValue("op-2").phase)
        assertEquals(setOf("n3"), resumed.ranges.getValue(secondRange).replicas)

        // 中断した操作は resume で何もせず終端のまま
        val thirdRange = RangeId("r3")
        meta.putRange(RangeMetadata(KeyRange("r3", byteArrayOf(2), null), replicas = setOf("n1")))
        meta.beginOperation("op-3", listOf(ReplicaMigration(thirdRange, "n1", "n2")))
        controller.abort("op-3")
        assertEquals(MetaOperationPhase.ABORTED, meta.snapshot().operations.getValue("op-3").phase)
        controller.resume("op-3")
        assertEquals(setOf("n1"), meta.snapshot().ranges.getValue(thirdRange).replicas)
        assertEquals(MetaOperationPhase.ABORTED, meta.snapshot().operations.getValue("op-3").phase)
    }

    private suspend fun TestScope.openMeta(): MetaRaft {
        val channel = InMemoryRaftRpcChannel()
        val meta = MetaRaft.open(
            "meta", "meta", RpcRaftTransport(channel),
            coroutineContext = backgroundScope.coroutineContext,
        )
        meta.bootstrap()
        for (nodeId in listOf("n1", "n2", "n3")) {
            meta.registerNode(RegisteredNode(nodeId, "$nodeId:9000", RegisteredNodeState.ACTIVE, 0))
        }
        return meta
    }
}
