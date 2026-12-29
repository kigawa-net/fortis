package net.kigawa.fortis.raft.snapshot

import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.raft.FileRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.logging.NoOpLogger
import net.kigawa.fortis.raft.metrics.InMemoryMetrics
import net.kigawa.fortis.raft.metrics.RaftMetrics
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertEquals

/** スナップショット保存時のメトリクス計上を検証する。 */
class RaftSnapshotMetricsTest {
    private fun Path.file() = Fs.getPath(toAbsolutePath().toString()).toFile()

    private fun entry(i: Long, term: Long = 2) = RaftLogEntry(
        i,
        term,
        RaftCommand.Put(byteArrayOf(i.toByte()), byteArrayOf((i * 10).toByte())),
    )

    @Test
    fun saveSnapshotCountsSnapshotsAndCompactions() = runTest {
        val dir = Files.createTempDirectory("raft-snapshot-metrics")
        try {
            val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
            val stateStore = FileRaftPersistentStateStore(dir.resolve("state").file())
            stateStore.save(2, null)
            val log = FileRaftLog.open(dir.resolve("log").file())
            for (i in 1L..3L) {
                log.append(entry(i))
                machine.applyAt(entry(i).command!!, i)
            }
            val state = RaftVolatileState(commitIndex = 3, lastApplied = 3)
            val node = RaftNodeBuilder("f", setOf("l"), stateStore, state, log, machine).build()
            val metrics = InMemoryMetrics()
            val runtime = RaftRuntime(
                node,
                LocalRaftTransport(),
                logger = NoOpLogger,
                snapshotStore = FileRaftSnapshotStore(dir.resolve("snapshot").file()),
                metrics = metrics,
            )

            runtime.saveSnapshot(SnapshotMetadata(3, 2), machine.snapshotData())

            val snapshot = metrics.snapshot()
            assertEquals(1L, snapshot.counters[RaftMetrics.SNAPSHOTS_TAKEN])
            assertEquals(1L, snapshot.counters[RaftMetrics.COMPACTIONS])
            assertEquals(2L, snapshot.gauges[RaftMetrics.CURRENT_TERM])
            assertEquals(3L, snapshot.gauges[RaftMetrics.COMMIT_INDEX])
            assertEquals(3L, snapshot.gauges[RaftMetrics.LAST_APPLIED])
            runtime.stop()
        } finally {
            dir.toFile().deleteRecursively()
        }
    }
}
