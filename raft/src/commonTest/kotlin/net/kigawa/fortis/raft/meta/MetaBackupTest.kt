package net.kigawa.fortis.raft.meta

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.FsPath
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.backup.RaftBackupCorruptionException
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.SnapshotMetadata
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RpcRaftTransport

class MetaBackupTest {
    @Test
    fun backupCodecRoundTripsAndRejectsCorruption() {
        val metadata = SnapshotMetadata(3, 2)
        val backup = MetaBackup(
            term = 4,
            votedFor = "n1",
            snapshotMetadata = metadata,
            snapshotData = byteArrayOf(1, 2, 3),
            entries = listOf(RaftLogEntry(4, 4, RaftCommand.Put(byteArrayOf(9), byteArrayOf(8)))),
        )
        val codec = MetaBackupCodec()
        val encoded = codec.encode(backup)
        val decoded = codec.decode(encoded)
        assertEquals(backup, decoded)
        assertEquals(metadata, decoded.snapshotMetadata)
        assertContentEquals(byteArrayOf(1, 2, 3), decoded.snapshotData)
        assertContentEquals(encoded, codec.encode(decoded))

        assertFailsWith<RaftBackupCorruptionException> {
            codec.decode(encoded.copyOf(encoded.size - 1))
        }
    }

    @Test
    fun restoreAppliesLogTailAfterSnapshotBoundary() = runTest {
        val files = List(2) {
            FsPath(
                listOf(
                    FsPath.Element.Name("tmp"),
                    FsPath.Element.Name("fortis-meta-tail-${Random.nextLong()}-$it"),
                ),
                isAbsolute = true,
            ).toFile()
        }
        try {
            val channel = InMemoryRaftRpcChannel()
            val original = MetaRaft.open(
                "first", "first", RpcRaftTransport(channel),
                snapshotStore = FileRaftSnapshotStore(files[0]),
                coroutineContext = backgroundScope.coroutineContext,
            )
            original.bootstrap()
            val base = original.createBackup()
            val metadata = assertNotNull(base.snapshotMetadata)
            val tail = RaftLogEntry(
                metadata.lastIncludedIndex + 1,
                metadata.lastIncludedTerm + 1,
                MetaCommand.Register(
                    RegisteredNode("tail-node", "tail:9000", RegisteredNodeState.ACTIVE, 3),
                ).toRaftCommand(),
            )
            val backup = MetaBackup(
                base.term + 1, null, metadata, base.snapshotData, listOf(tail),
            )
            val restoredLog = MemoryRaftLog()
            val restoredState = MemoryRaftPersistentStateStore()
            val restoredSnapshots = FileRaftSnapshotStore(files[1])
            MetaBackupProcedures.restore(backup, restoredLog, restoredState, restoredSnapshots)
            val recovered = MetaRaft.open(
                "first", "first", RpcRaftTransport(channel),
                log = restoredLog,
                persistentStateStore = restoredState,
                snapshotStore = restoredSnapshots,
                coroutineContext = backgroundScope.coroutineContext,
            )
            recovered.runtime.onElectionTimeout()
            assertIs<LeaderNode>(recovered.runtime.currentNode)
            assertEquals("tail:9000", recovered.localSnapshot().nodes.getValue("tail-node").address)
        } finally {
            files.forEach { it.deleteIfExists() }
        }
    }

    @Test
    fun backupRestoresMetaStateAndContinuesServing() = runTest {
        val files = List(2) {
            FsPath(
                listOf(
                    FsPath.Element.Name("tmp"),
                    FsPath.Element.Name("fortis-meta-backup-${Random.nextLong()}-$it"),
                ),
                isAbsolute = true,
            ).toFile()
        }
        try {
            val channel = InMemoryRaftRpcChannel()
            val original = MetaRaft.open(
                "first", "first", RpcRaftTransport(channel),
                log = MemoryRaftLog(),
                persistentStateStore = MemoryRaftPersistentStateStore(),
                snapshotStore = FileRaftSnapshotStore(files[0]),
                coroutineContext = backgroundScope.coroutineContext,
            )
            original.bootstrap()
            original.registerNode(RegisteredNode("n1", "n1:9000", RegisteredNodeState.ACTIVE, 1))
            original.registerNode(RegisteredNode("n2", "n2:9000", RegisteredNodeState.ACTIVE, 1))
            val range = RangeMetadata(KeyRange("all", null, null), replicas = setOf("n1"))
            original.putRange(range)
            original.beginOperation("op-1", listOf(ReplicaMigration(range.rangeId, "n1", "n2")))
            original.advanceOperation("op-1", MetaOperationPhase.PLANNED, MetaOperationPhase.COPYING)
            val expected = original.localSnapshot()

            val backup = MetaBackupCodec().decode(MetaBackupCodec().encode(original.createBackup()))
            val snapshotMetadata = assertNotNull(backup.snapshotMetadata)
            assertTrue(snapshotMetadata.lastIncludedIndex > 0)

            val restoredLog = MemoryRaftLog()
            val restoredState = MemoryRaftPersistentStateStore()
            val restoredSnapshots = FileRaftSnapshotStore(files[1])
            MetaBackupProcedures.restore(backup, restoredLog, restoredState, restoredSnapshots)
            val recovered = MetaRaft.open(
                "first", "first", RpcRaftTransport(channel),
                log = restoredLog,
                persistentStateStore = restoredState,
                snapshotStore = restoredSnapshots,
                coroutineContext = backgroundScope.coroutineContext,
            )
            val actual = recovered.localSnapshot()
            assertEquals(expected.membership, actual.membership)
            assertEquals(expected.nodes, actual.nodes)
            assertEquals(expected.operations, actual.operations)
            assertEquals(expected.ranges.keys, actual.ranges.keys)
            val expectedRange = expected.ranges.getValue(range.rangeId)
            val actualRange = actual.ranges.getValue(range.rangeId)
            assertEquals(expectedRange.epoch, actualRange.epoch)
            assertEquals(expectedRange.state, actualRange.state)
            assertEquals(expectedRange.replicas, actualRange.replicas)
            assertContentEquals(expectedRange.keyRange.startInclusive, actualRange.keyRange.startInclusive)
            assertContentEquals(expectedRange.keyRange.endExclusive, actualRange.keyRange.endExclusive)

            // 復旧後に選挙・新規 metadata 更新を継続できる
            recovered.runtime.onElectionTimeout()
            assertIs<LeaderNode>(recovered.runtime.currentNode)
            recovered.registerNode(RegisteredNode("n3", "n3:9000", RegisteredNodeState.ACTIVE, 2))
            assertNotNull(recovered.localSnapshot().nodes["n3"])
            assertEquals(MetaOperationPhase.COPYING, recovered.localSnapshot().operations.getValue("op-1").phase)
            assertEquals(range.rangeId, recovered.localSnapshot().ranges.keys.first())
        } finally {
            files.forEach { it.deleteIfExists() }
        }
    }
}
