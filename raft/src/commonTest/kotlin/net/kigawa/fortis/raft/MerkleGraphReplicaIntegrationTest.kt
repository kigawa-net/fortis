package net.kigawa.fortis.raft

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.EdgeId
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore
import kotlin.coroutines.CoroutineContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull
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
 * MerkleGraphStateMachine を 3 ノードの Raft クラスタで複製し、
 * Edge の収束・重複排除・スナップショットによる遅延フォロワー追従を検証する。
 */
class MerkleGraphReplicaIntegrationTest {
    private val graph = GraphId(1L)

    private fun vertex(name: String): KeyRef = KeyRef(GraphNamespace, name.encodeToByteArray())

    private fun edge(id: Long, source: String, target: String, type: String = "rel"): Edge =
        Edge(EdgeId(id), graph, vertex(source), vertex(target), type, null)

    @Test
    fun replicationConvergesAcrossLeaderChange() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val a = cluster.open("a")
        val b = cluster.open("b")
        val c = cluster.open("c")
        a.elect()

        a.propose(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")))
        a.propose(GraphEdgeRecordCodec.upsertCommand(edge(2L, "b", "c", type = "owns")))
        for (replica in listOf(a, b, c)) {
            assertEquals(a.machine.edges().toSet(), replica.machine.edges().toSet())
            assertEquals(listOf(vertex("c")), replica.machine.outEdges(graph, vertex("b")).map { it.target })
        }

        cluster.setAvailable("a", false)
        b.elect()
        b.propose(GraphEdgeRecordCodec.upsertCommand(edge(3L, "c", "a")))
        b.propose(GraphEdgeRecordCodec.removeCommand(graph, EdgeId(1L)))
        cluster.setAvailable("a", true)
        b.runtime.onHeartbeatTimeout()
        for (replica in listOf(a, b, c)) {
            assertSameGraphState(b, replica)
            assertNull(replica.machine.getEdge(graph, EdgeId(1L)))
            assertEquals(listOf(vertex("a")), replica.machine.outEdges(graph, vertex("c")).map { it.target })
        }
    }

    @OptIn(ExperimentalUuidApi::class)
    @Test
    fun snapshotReplacesLaggingFollower() = runTest {
        val prefix = "./fortis-merkle-graph-test-${Uuid.random()}"
        try {
            withContext(Dispatchers.Default) {
                withTimeout(60.seconds) {
                    val cluster = Cluster(backgroundScope.coroutineContext + Dispatchers.Default, prefix)
                    val leader = cluster.open("a")
                    cluster.open("b")
                    val lagging = cluster.open("c")
                    leader.elect()
                    leader.propose(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")))
                    assertSameGraphState(leader, lagging)
                    cluster.setAvailable("c", false)

                    leader.propose(GraphEdgeRecordCodec.upsertCommand(edge(2L, "b", "c")))
                    leader.propose(GraphEdgeRecordCodec.upsertCommand(edge(3L, "c", "a")))
                    val metadata = leader.runtime.saveAppliedSnapshot { leader.machine.snapshotData() }
                    leader.runtime.stop()

                    val restarted = cluster.open("a")
                    restarted.elect()
                    cluster.setAvailable("c", true)
                    restarted.runtime.onHeartbeatTimeout()

                    assertEquals(metadata, lagging.runtime.currentNode.log.snapshotMetadata())
                    assertSameGraphState(restarted, lagging)
                    assertEquals(listOf(vertex("c")), lagging.machine.outEdges(graph, vertex("b")).map { it.target })

                    restarted.propose(GraphEdgeRecordCodec.upsertCommand(edge(4L, "a", "d")))
                    assertSameGraphState(restarted, lagging)
                    assertEquals(
                        setOf(vertex("b"), vertex("d")),
                        lagging.machine.outEdges(graph, vertex("a")).map { it.target }.toSet(),
                    )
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

    private suspend fun assertSameGraphState(expected: Replica, actual: Replica) {
        assertEquals(expected.machine.edges().toSet(), actual.machine.edges().toSet())
        assertEquals(
            expected.machine.kv.exportRecordsAndNodes().second.map { it.first }.toSet(),
            actual.machine.kv.exportRecordsAndNodes().second.map { it.first }.toSet(),
        )
        for (edge in expected.machine.edges()) {
            assertEquals(
                expected.machine.outEdges(edge.graphId, edge.source).map { it.id }.toSet(),
                actual.machine.outEdges(edge.graphId, edge.source).map { it.id }.toSet(),
            )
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
            val machine = MerkleGraphStateMachine(
                KvEngine(MemoryKvRecordStore(), MemoryMerkleNodeStore()),
                GraphNamespace,
            )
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
            return Replica(runtime, machine)
        }
    }

    private class Replica(
        val runtime: RaftRuntime,
        val machine: MerkleGraphStateMachine,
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
        val GraphNamespace = NamespaceId(MerkleGraphStateMachine.DEFAULT_GRAPH_NAMESPACE)
    }
}
