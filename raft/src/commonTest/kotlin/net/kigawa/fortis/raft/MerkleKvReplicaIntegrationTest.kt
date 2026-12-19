package net.kigawa.fortis.raft

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore
import kotlin.coroutines.CoroutineContext
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftRpcHandler
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import kotlin.time.Duration.Companion.seconds

/**
 * MerkleKvStateMachine を 3 ノードの Raft クラスタで複製し、
 * 重複排除・スナップショットによる遅延フォロワー追従・リーダー交代後の追記を検証する。
 */
class MerkleKvReplicaIntegrationTest {
    private fun bytes(size: Int, seed: Int): ByteArray = ByteArray(size).also { Random(seed).nextBytes(it) }

    @Test
    fun replicationConvergesAndDeduplicatesAcrossReplicas() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val a = cluster.open("a")
        val b = cluster.open("b")
        val c = cluster.open("c")
        a.elect()

        val shared = bytes(2048, seed = 1)
        val other = bytes(1024, seed = 2)
        a.propose(RaftCommand.Put(key("a"), shared))
        a.propose(RaftCommand.Put(key("b"), shared)) // 同じ Value → 同じ Root
        a.propose(RaftCommand.Put(key("c"), other))
        for (replica in listOf(a, b, c)) {
            assertSameState(a, replica)
            assertContentEquals(shared, replica.machine.get(key("a")))
            assertContentEquals(shared, replica.machine.get(key("b")))
        }
        // 重複排除: A と B で Root を共有し、ノード数は 3 つ分
        val nodes = a.machine.kv.exportRecordsAndNodes().second
        assertEquals(3 + 1, nodes.size)

        // リーダー交代後も収束する
        cluster.setAvailable("a", false)
        b.elect()
        b.propose(RaftCommand.Put(key("d"), other))
        cluster.setAvailable("a", true)
        b.runtime.onHeartbeatTimeout()
        for (replica in listOf(a, b, c)) {
            assertSameState(b, replica)
            assertContentEquals(other, replica.machine.get(key("d")))
        }
    }

    @OptIn(ExperimentalUuidApi::class)
    @Test
    fun snapshotReplacesLaggingFollowerAndSurvivesRestart() = runTest {
        val prefix = "./fortis-merkle-kv-test-${Uuid.random()}"
        try {
            // ファイル I/O と提案の期限を同じ実時間で進める。
            withContext(Dispatchers.Default) {
                withTimeout(60.seconds) {
                    val cluster = Cluster(backgroundScope.coroutineContext + Dispatchers.Default, prefix)
                    val leader = cluster.open("a")
                    val b = cluster.open("b")
                    val lagging = cluster.open("c")
                    leader.elect()
                    val shared = bytes(2048, seed = 10)
                    val updated = bytes(2048, seed = 11)
                    leader.propose(RaftCommand.Put(key("a"), shared))
                    assertContentEquals(shared, lagging.machine.get(key("a")))
                    cluster.setAvailable("c", false)

                    leader.propose(RaftCommand.Put(key("a"), updated))
                    leader.propose(RaftCommand.Put(key("b"), shared)) // 共有 Leaf を含む更新
                    val metadata = leader.runtime.saveAppliedSnapshot { leader.machine.snapshotData() }
                    // ログは圧縮され、遅延フォロワーは通常の AppendEntries では追いつけない
                    assertNull(leader.runtime.currentNode.log.get(metadata.lastIncludedIndex))
                    leader.runtime.stop()

                    val restarted = cluster.open("a")
                    assertEquals(metadata, restarted.runtime.currentNode.log.snapshotMetadata())
                    assertContentEquals(updated, restarted.machine.get(key("a")))

                    restarted.elect()
                    cluster.setAvailable("c", true)
                    restarted.runtime.onHeartbeatTimeout()
                    assertEquals(metadata, lagging.runtime.currentNode.log.snapshotMetadata())
                    assertSameState(restarted, lagging)
                    assertContentEquals(updated, lagging.machine.get(key("a")))
                    assertContentEquals(shared, lagging.machine.get(key("b")))

                    // InstallSnapshot 後も追記できる
                    restarted.propose(RaftCommand.Put(key("c"), bytes(1024, seed = 12)))
                    assertSameState(restarted, lagging)
                    assertSameState(restarted, b)
                }
            }
        } finally {
            withContext(NonCancellable) {
                for (id in nodeIds) {
                    for (suffix in listOf("log", "state", "snapshot", "log.snapshot-tmp", "state.tmp", "snapshot.snapshot-tmp")) {
                        Fs.getPath("$prefix-$id.$suffix").toFile().deleteIfExists()
                    }
                }
            }
        }
    }

    private fun key(name: String): ByteArray = name.encodeToByteArray()

    private suspend fun assertSameState(expected: Replica, actual: Replica) {
        val source = expected.machine.kv.exportRecordsAndNodes()
        val target = actual.machine.kv.exportRecordsAndNodes()
        assertEquals(
            source.first.map { Triple(it.key, it.revision, it.root) }.toSet(),
            target.first.map { Triple(it.key, it.revision, it.root) }.toSet(),
        )
        assertEquals(source.second.map { it.first }.toSet(), target.second.map { it.first }.toSet())
        for (record in source.first) {
            val value = expected.machine.get(record.key.key)
            val actualValue = actual.machine.get(record.key.key)
            if (value == null) {
                assertNull(actualValue)
            } else {
                assertContentEquals(value, actualValue)
            }
        }
    }

    private class Cluster(private val context: CoroutineContext, private val prefix: String? = null) {
        private val network = Mutex()
        private var channel = InMemoryRaftRpcChannel()
        private val handlers = mutableMapOf<String, RaftRpcHandler>()
        private val unavailable = mutableSetOf<String>()
        private val transport = RpcRaftTransport(object : RaftRpcChannel {
            override suspend fun request(peerId: String, frame: ByteArray): ByteArray {
                val target = network.withLock {
                    if (peerId in unavailable) throw RaftPeerUnavailableException(peerId)
                    channel
                }
                return target.request(peerId, frame)
            }
        })

        suspend fun setAvailable(id: String, available: Boolean) = network.withLock {
            if (available) unavailable.remove(id) else unavailable.add(id)
        }

        fun snapshotStore(id: String) = FileRaftSnapshotStore(Fs.getPath("$prefix-$id.snapshot").toFile())

        suspend fun open(id: String): Replica {
            val merkle = MemoryMerkleNodeStore()
            val machine = MerkleKvStateMachine(KvEngine(MemoryKvRecordStore(), merkle))
            val snapshots = prefix?.let { snapshotStore(id) }
            val log = if (prefix == null) MemoryRaftLog() else FileRaftLog.open(Fs.getPath("$prefix-$id.log").toFile())
            val state = if (prefix == null) MemoryRaftPersistentStateStore()
            else FileRaftPersistentStateStore(Fs.getPath("$prefix-$id.state").toFile())
            val node = RaftNodeBuilder(id, nodeIds - id, state, RaftVolatileState(), log, machine)
                .build(snapshots, RaftSnapshotApplier { _, data -> machine.restoreSnapshot(data) })
            val runtime = RaftRuntime(
                node, transport, snapshots, proposalCoroutineContext = context,
                snapshotApplier = RaftSnapshotApplier { _, data -> machine.installSnapshot(data) },
            )
            network.withLock {
                handlers[id] = RaftRpcHandler(runtime)
                channel = InMemoryRaftRpcChannel().also { next ->
                    handlers.forEach { (peer, handler) -> next.register(peer, handler) }
                }
            }
            return Replica(runtime, machine, merkle)
        }
    }

    private class Replica(
        val runtime: RaftRuntime,
        val machine: MerkleKvStateMachine,
        val merkle: MemoryMerkleNodeStore,
    ) {
        suspend fun elect() {
            runtime.onElectionTimeout()
            assertIs<LeaderNode>(runtime.currentNode)
            runtime.onHeartbeatTimeout()
        }

        suspend fun propose(command: RaftCommand): Long {
            val entry = runtime.propose(command)
            runtime.onHeartbeatTimeout()
            return entry.index
        }
    }

    private companion object {
        val nodeIds = setOf("a", "b", "c")
    }
}
