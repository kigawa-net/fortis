package net.kigawa.fortis.raft.sharding

import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.time.Duration.Companion.seconds
import net.kigawa.fortis.io.fs.FsPath
import net.kigawa.fortis.raft.FileRaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull

/**
 * Node・レンジごとの永続名前空間を使い、複数 Raft グループの状態が
 * 再起動後も独立して復元されることを確認する。
 */
class MultiRangePersistenceRestartTest {
    private val leftMetadata = RangeMetadata(
        KeyRange("left", null, "m".encodeToByteArray()),
        epoch = 2,
    )
    private val rightMetadata = RangeMetadata(
        KeyRange("right", "m".encodeToByteArray(), null),
        epoch = 5,
    )
    private val resolver = RaftPeerResolver { error("single-node test has no peers") }

    @Test
    fun rangesPersistAndRestoreIndependentlyAcrossRestart() = runTest {
        withContext(Dispatchers.Default) {
            withTimeout(60.seconds) {
                withDirectory { directory ->
            val root = directory.toFsPath()
            val namespace = RaftStorageNamespace(root, "node-1")
            val router = MultiRaftRouter.fromMetadata(listOf(leftMetadata, rightMetadata))
            val leftKey = "alpha".encodeToByteArray()
            val rightKey = "zeta".encodeToByteArray()
            val leftValue = byteArrayOf(1, 2, 3)
            val rightValue = byteArrayOf(4, 5, 6)

            val first = openNode(namespace, listOf(leftMetadata, rightMetadata), router)
            val leftRoute = router.routeWithEpoch(leftKey)
            val rightRoute = router.routeWithEpoch(rightKey)
            assertIs<RangeResponse.Success<*>>(first.manager.put(leftRoute, leftKey, leftValue))
            assertIs<RangeResponse.Success<*>>(first.manager.put(rightRoute, rightKey, rightValue))

            // 左レンジだけスナップショット圧縮し、右レンジはログ再生で復元させる
            first.runtimes.getValue("left").saveMvccSnapshot()
            assertIs<RangeResponse.Success<*>>(first.manager.put(leftRoute, leftKey, byteArrayOf(9, 9)))

            // グループ間で独立している
            assertNull(first.machines.getValue("left").get(rightKey))
            assertNull(first.machines.getValue("right").get(leftKey))
            first.stopAll()

            val restarted = openNode(namespace, listOf(leftMetadata, rightMetadata), router)
            val restartedLeftRoute = router.routeWithEpoch(leftKey)
            val restartedRightRoute = router.routeWithEpoch(rightKey)

            // スナップショット + 後続ログ、およびログ再生の両方から復元される
            assertContentEquals(
                byteArrayOf(9, 9),
                assertIs<RangeResponse.Success<ByteArray?>>(restarted.manager.get(restartedLeftRoute, leftKey)).value,
            )
            assertContentEquals(
                rightValue,
                assertIs<RangeResponse.Success<ByteArray?>>(restarted.manager.get(restartedRightRoute, rightKey)).value,
            )
            assertNull(restarted.machines.getValue("left").get(rightKey))
            assertNull(restarted.machines.getValue("right").get(leftKey))
            assertEquals(3L, restarted.machines.getValue("left").latestRevision())

            // 再起動後も各グループへ追記できる
            assertIs<RangeResponse.Success<*>>(
                restarted.manager.put(restartedLeftRoute, "beta".encodeToByteArray(), byteArrayOf(7)),
            )
            assertIs<RangeResponse.Success<*>>(
                restarted.manager.put(restartedRightRoute, "omega".encodeToByteArray(), byteArrayOf(8)),
            )
            assertContentEquals(
                byteArrayOf(7),
                assertIs<RangeResponse.Success<ByteArray?>>(
                    restarted.manager.get(restartedLeftRoute, "beta".encodeToByteArray()),
                ).value,
            )
            assertContentEquals(
                byteArrayOf(8),
                assertIs<RangeResponse.Success<ByteArray?>>(
                    restarted.manager.get(restartedRightRoute, "omega".encodeToByteArray()),
                ).value,
            )
            restarted.stopAll()
                }
            }
        }
    }

    private suspend fun openNode(
        namespace: RaftStorageNamespace,
        metadata: List<RangeMetadata>,
        router: MultiRaftRouter,
    ): NodeFixture {
        val manager = RaftGroupManager(namespace.nodeId, resolver)
        val machines = mutableMapOf<String, StorageEngineStateMachine>()
        val runtimes = mutableMapOf<String, RaftRuntime>()
        for (meta in metadata) {
            val rangeId = meta.keyRange.rangeId
            val files = namespace.range(rangeId)
            Files.createDirectories(Path.of(files.directory.toString()))
            val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
            val snapshotStore = FileRaftSnapshotStore(files.snapshot)
            val log = FileRaftLog.open(files.log)
            val state = FileRaftPersistentStateStore(files.state)
            val node = RaftNodeBuilder(
                nodeId = namespace.nodeId,
                peerIds = emptySet(),
                persistentStateStore = state,
                volatileState = RaftVolatileState(),
                log = log,
                stateMachine = machine,
            ).build(snapshotStore, RaftSnapshotApplier { _, data -> machine.restoreSnapshot(data) })
            val runtime = RaftRuntime(
                node,
                LocalRaftTransport(),
                snapshotStore = snapshotStore,
                snapshotApplier = RaftSnapshotApplier { _, data -> machine.installSnapshot(data) },
            )
            manager.create(meta, runtime)
            runtime.onElectionTimeout()
            assertIs<LeaderNode>(runtime.currentNode)
            machines[rangeId] = machine
            runtimes[rangeId] = runtime
        }
        // ルーターとの整合を確認（両レンジが登録されている）
        assertEquals(setOf("left", "right"), router.groups.keys)
        return NodeFixture(manager, machines, runtimes)
    }

    private class NodeFixture(
        val manager: RaftGroupManager,
        val machines: Map<String, StorageEngineStateMachine>,
        val runtimes: Map<String, RaftRuntime>,
    ) {
        suspend fun stopAll() {
            for (runtime in runtimes.values) runtime.stop()
        }
    }

    private fun Path.toFsPath(): FsPath = FsPath(
        elements = toAbsolutePath().map { FsPath.Element.Name(it.toString()) },
        isAbsolute = true,
    )

    private suspend fun withDirectory(block: suspend (Path) -> Unit) {
        val directory = withContext(Dispatchers.IO) {
            Files.createTempDirectory("fortis-multi-range-persistence-test-")
        }
        try {
            block(directory)
        } finally {
            withContext(NonCancellable + Dispatchers.IO) {
                if (Files.exists(directory)) {
                    Files.walk(directory).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
                }
            }
        }
    }
}
