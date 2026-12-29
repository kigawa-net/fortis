package net.kigawa.fortis.raft.meta

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.sharding.RangeState

class MetaCodecTest {
    @Test
    fun snapshotRoundTripPreservesReplicaSetsAndEpochs() {
        val replicas = mutableSetOf("b", "a")
        val left = RangeMetadata(KeyRange("left", null, byteArrayOf(5)), 3, replicas = replicas)
        replicas.clear()
        val right = RangeMetadata(KeyRange("right", byteArrayOf(5), null), 7, RangeState.SPLITTING)
        val snapshot = MetaRaftSnapshot(null, emptyMap(), listOf(left, right).associateBy { it.rangeId })

        val encoded = snapshot.encode()
        val decoded = decodeMetaSnapshot(encoded)
        assertEquals(snapshot.ranges.keys, decoded.ranges.keys)
        val restored = decoded.ranges.getValue(left.rangeId)
        assertEquals(left.keyRange, restored.keyRange)
        assertEquals(left.epoch, restored.epoch)
        assertEquals(left.state, restored.state)
        assertEquals(setOf("a", "b"), restored.replicas)
        assertTrue(decoded.ranges.getValue(right.rangeId).hasSameMetadata(right))
        assertContentEquals(encoded, decoded.encode())
    }

    @Test
    fun versionOneSnapshotAndPutRangeLogDecodeWithoutReplicas() {
        val left = MetaWriter().apply {
            string("left")
            bytes(null)
            bytes(byteArrayOf(5))
            long(3)
            string("ACTIVE")
        }.encode()
        val right = MetaWriter().apply {
            string("right")
            bytes(byteArrayOf(5))
            bytes(null)
            long(7)
            string("SPLITTING")
        }.encode()
        val header = MetaWriter().apply {
            long(1)
            long(-1)
            bytes(null)
            long(0)
            long(2)
        }.encode()
        val decoded = decodeMetaSnapshot(header + left + right)
        val restoredLeft = decoded.ranges.getValue(RangeId("left"))
        val restoredRight = decoded.ranges.getValue(RangeId("right"))
        assertEquals(3L, restoredLeft.epoch)
        assertEquals(7L, restoredRight.epoch)
        assertEquals(RangeState.SPLITTING, restoredRight.state)
        assertContentEquals(byteArrayOf(5), restoredRight.keyRange.startInclusive)
        assertTrue(decoded.ranges.values.all { it.replicas.isEmpty() })

        val key = "fortis/meta/1/put-range".encodeToByteArray()
        val command = assertIs<MetaCommand.PutRange>(RaftCommand.Put(key, left).toMetaCommand())
        assertTrue(command.range.hasSameMetadata(restoredLeft))
        val reencoded = assertIs<RaftCommand.Put>(command.toRaftCommand())
        assertContentEquals(key, reencoded.key)
        assertContentEquals(left, reencoded.value)
    }

    @Test
    fun pendingRemovalRoundTripsAndIsRejectedForLastVoter() {
        val membership = ClusterMembership.initial(
            listOf(ClusterMember("first"), ClusterMember("second")),
        )
        val snapshot = MetaRaftSnapshot(membership, emptyMap(), emptyMap(), pendingRemoval = "second")
        val encoded = snapshot.encode()
        val decoded = decodeMetaSnapshot(encoded)
        assertEquals("second", decoded.pendingRemoval)
        assertEquals(snapshot, decoded)
        assertContentEquals(encoded, decoded.encode())

        val single = MetaRaftSnapshot(
            ClusterMembership.initial(listOf(ClusterMember("first"))),
            emptyMap(), emptyMap(), pendingRemoval = "first",
        )
        kotlin.test.assertFailsWith<IllegalArgumentException> { decodeMetaSnapshot(single.encode()) }
    }

    @Test
    fun removeVoterCommandsRoundTrip() {
        for (command in listOf(
            MetaCommand.BeginRemoveVoter("second"),
            MetaCommand.FinishRemoveVoter("second"),
        )) {
            val raft = assertIs<RaftCommand.Put>(command.toRaftCommand())
            assertEquals(command, raft.toMetaCommand())
            val reencoded = assertIs<RaftCommand.Put>(raft.toMetaCommand().toRaftCommand())
            assertContentEquals(raft.key, reencoded.key)
            assertContentEquals(raft.value, reencoded.value)
        }
    }

    @Test
    fun operationJournalRoundTripsAndCommandsEncode() {
        val operation = MetaOperation(
            "op-1",
            MetaOperationPhase.COPYING,
            listOf(ReplicaMigration(RangeId("r1"), "n1", "n2")),
        )
        val snapshot = MetaRaftSnapshot(null, emptyMap(), emptyMap(), operations = mapOf("op-1" to operation))
        val decoded = decodeMetaSnapshot(snapshot.encode())
        assertEquals(snapshot, decoded)

        val begin = MetaCommand.BeginOperation("op-1", operation.moves)
        val beginRaft = assertIs<RaftCommand.Put>(begin.toRaftCommand())
        assertEquals(begin, beginRaft.toMetaCommand())
        val advance = MetaCommand.AdvanceOperation(
            "op-1", MetaOperationPhase.COPYING, MetaOperationPhase.READY,
        )
        val advanceRaft = assertIs<RaftCommand.Put>(advance.toRaftCommand())
        assertEquals(advance, advanceRaft.toMetaCommand())
    }

    @Test
    fun beginSplitLogRoundTrips() {
        val command = MetaCommand.BeginSplit(RangeId("parent"), 7)
        val raft = assertIs<RaftCommand.Put>(command.toRaftCommand())
        assertContentEquals("fortis/meta/1/begin-split".encodeToByteArray(), raft.key)

        val decoded = assertIs<MetaCommand.BeginSplit>(raft.toMetaCommand())
        assertEquals(RangeId("parent"), decoded.parent)
        assertEquals(7L, decoded.expectedEpoch)

        val reencoded = assertIs<RaftCommand.Put>(decoded.toRaftCommand())
        assertContentEquals(raft.key, reencoded.key)
        assertContentEquals(raft.value, reencoded.value)
    }

    @Test
    fun mergeCommandsLogRoundTrip() {
        val begin = MetaCommand.BeginMerge(RangeId("left"), RangeId("right"), 3, 5)
        val beginRaft = assertIs<RaftCommand.Put>(begin.toRaftCommand())
        assertContentEquals("fortis/meta/1/begin-merge".encodeToByteArray(), beginRaft.key)
        val beginDecoded = assertIs<MetaCommand.BeginMerge>(beginRaft.toMetaCommand())
        assertEquals(RangeId("left"), beginDecoded.left)
        assertEquals(RangeId("right"), beginDecoded.right)
        assertEquals(3L, beginDecoded.expectedLeftEpoch)
        assertEquals(5L, beginDecoded.expectedRightEpoch)
        val beginReencoded = assertIs<RaftCommand.Put>(beginDecoded.toRaftCommand())
        assertContentEquals(beginRaft.value, beginReencoded.value)

        val merge = MetaCommand.Merge(RangeId("left"), RangeId("right"), 4, 6, RangeId("merged"))
        val mergeRaft = assertIs<RaftCommand.Put>(merge.toRaftCommand())
        assertContentEquals("fortis/meta/1/merge".encodeToByteArray(), mergeRaft.key)
        val mergeDecoded = assertIs<MetaCommand.Merge>(mergeRaft.toMetaCommand())
        assertEquals(RangeId("left"), mergeDecoded.left)
        assertEquals(RangeId("right"), mergeDecoded.right)
        assertEquals(4L, mergeDecoded.expectedLeftEpoch)
        assertEquals(6L, mergeDecoded.expectedRightEpoch)
        assertEquals(RangeId("merged"), mergeDecoded.merged)
        val mergeReencoded = assertIs<RaftCommand.Put>(mergeDecoded.toRaftCommand())
        assertContentEquals(mergeRaft.value, mergeReencoded.value)
    }
}
