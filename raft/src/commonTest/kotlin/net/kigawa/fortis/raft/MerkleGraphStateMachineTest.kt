package net.kigawa.fortis.raft

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.EdgeId
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore

class MerkleGraphStateMachineTest {
    private val graph = GraphId(1L)

    private fun vertex(name: String): KeyRef = KeyRef(NamespaceId(1L), name.encodeToByteArray())

    private fun edge(
        id: Long,
        source: String,
        target: String,
        type: String = "rel",
        graphId: GraphId = graph,
        attributeKey: KeyRef? = null,
    ): Edge = Edge(EdgeId(id), graphId, vertex(source), vertex(target), type, attributeKey)

    private fun sm(): MerkleGraphStateMachine =
        MerkleGraphStateMachine(KvEngine(MemoryKvRecordStore(), MemoryMerkleNodeStore()))

    @Test
    fun upsertRemoveAndQueries() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")), 1)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(2L, "a", "b", type = "owns")), 2)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(3L, "c", "a")), 3)

        assertEquals(edge(1L, "a", "b"), sm.getEdge(graph, EdgeId(1L)))
        assertEquals(2, sm.outEdges(graph, vertex("a")).size)
        // edge1 (a→b, rel) と edge2 (a→b, owns) の両方が入ってくる
        assertEquals(setOf("a"), sm.inEdges(graph, vertex("b")).map { it.source.key.decodeToString() }.toSet())
        assertEquals(2, sm.inEdges(graph, vertex("b")).size)
        assertEquals(setOf(vertex("b"), vertex("c")), sm.neighbors(graph, vertex("a")))
        assertEquals(1, sm.edgesByType(graph, "owns").size)

        sm.applyAt(GraphEdgeRecordCodec.removeCommand(graph, EdgeId(1L)), 4)
        assertNull(sm.getEdge(graph, EdgeId(1L)))
        assertTrue(sm.outEdges(graph, vertex("a")).all { it.id != EdgeId(1L) })
        assertEquals(2, sm.edges().size)
    }

    @Test
    fun replaceEdgeUpdatesIndexes() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b", type = "rel")), 1)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "c", type = "owns")), 2)

        assertEquals("owns", sm.getEdge(graph, EdgeId(1L))!!.type)
        assertEquals(listOf(vertex("c")), sm.outEdges(graph, vertex("a")).map { it.target })
        assertTrue(sm.inEdges(graph, vertex("b")).isEmpty())
        assertEquals(listOf(EdgeId(1L)), sm.inEdges(graph, vertex("c")).map { it.id })
        assertTrue(sm.edgesByType(graph, "rel").isEmpty())
        assertEquals(1, sm.edgesByType(graph, "owns").size)
    }

    @Test
    fun selfLoopsAndGraphIsolation() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")), 1)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(2L, "x", "x")), 2) // 自己ループ
        assertEquals(setOf(vertex("x")), sm.neighbors(GraphId(1L), vertex("x")))

        // 同一内容（a→b, rel）の Edge を別 Graph に載せると、ペイロードは同一なので Root が共有される
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b", graphId = GraphId(2L))), 3)
        assertEquals(listOf(vertex("b")), sm.outEdges(GraphId(2L), vertex("a")).map { it.target })
        assertEquals(3, sm.edges().size)
        val (_, nodes) = sm.kv.exportRecordsAndNodes()
        // graph1 の a→b と graph2 の a→b は 1 ノードを共有し、自己ループが 1 ノード
        assertEquals(2, nodes.size)
    }

    @Test
    fun foreignKvCommandsAreRejected() = runTest {
        val sm = sm()
        // Graph 用名前空間のレコードは 16 バイトキーのみ
        assertFailsWith<IllegalArgumentException> { sm.applyAt(RaftCommand.Put(byteArrayOf(1, 2, 3), byteArrayOf(4)), 1) }
        val request = net.kigawa.fortis.raft.batch.ConditionalBatchRequest(
            "principal", "req-1", emptyList(),
            listOf(net.kigawa.fortis.raft.batch.KvMutation.Put(key("a"), byteArrayOf(1))),
        )
        assertFailsWith<IllegalStateException> { sm.applyAt(RaftCommand.ConditionalBatch(request), 1) }
    }

    @Test
    fun snapshotRoundtripRebuildsIndexes() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b", type = "rel")), 1)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(2L, "b", "c", type = "owns")), 2)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(3L, "d", "a")), 3)
        sm.applyAt(GraphEdgeRecordCodec.removeCommand(graph, EdgeId(3L)), 4)
        val snapshot = sm.snapshotData()

        val restored = sm()
        restored.restoreSnapshot(snapshot)

        assertEquals(sm.edges().toSet(), restored.edges().toSet())
        // 索引が再構築されているのでクエリも同じ結果になる
        assertEquals(sm.outEdges(graph, vertex("a")).toSet(), restored.outEdges(graph, vertex("a")).toSet())
        assertEquals(sm.neighbors(graph, vertex("b")).toSet(), restored.neighbors(graph, vertex("b")).toSet())
        assertEquals(sm.edgesByType(graph, "owns").toSet(), restored.edgesByType(graph, "owns").toSet())
        assertNull(restored.getEdge(graph, EdgeId(3L)))
    }

    @Test
    fun restoreRequiresEmptyTarget() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")), 1)
        val snapshot = sm.snapshotData()

        val target = sm()
        target.restoreSnapshot(snapshot)
        assertFailsWith<IllegalStateException> { target.restoreSnapshot(snapshot) }
    }

    @Test
    fun installSnapshotReplacesState() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")), 1)
        val snapshot = sm.snapshotData()
        val graphTarget = sm()
        graphTarget.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(9L, "z", "y")), 1)
        graphTarget.installSnapshot(snapshot)

        // 既存の状態は失効し、スナップショットの状態に置き換わる
        assertEquals(sm.edges().toSet(), graphTarget.edges().toSet())
        assertNull(graphTarget.getEdge(graph, EdgeId(9L)))
        assertEquals(sm.kv.exportRecordsAndNodes().second.map { it.first }.toSet(),
            graphTarget.kv.exportRecordsAndNodes().second.map { it.first }.toSet())
    }

    private fun key(name: String): ByteArray = name.encodeToByteArray()


    @Test
    fun debugInstallRepro() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")), 2)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(2L, "b", "c")), 3)
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(3L, "c", "a")), 4)
        val snapshot = sm.snapshotData()

        // 遅延フォロワーの再現: edge1 だけ適用してから InstallSnapshot
        val lagging = sm()
        lagging.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")), 2)
        lagging.installSnapshot(snapshot)

        println("edges=${lagging.edges()}")
        println("outEdges(b)=${lagging.outEdges(graph, vertex("b")).map { it.id to it.target.key.decodeToString() }}")
        println("inEdges(b)=${lagging.inEdges(graph, vertex("b")).map { it.id to it.source.key.decodeToString() }}")
    }

    @Test
    fun snapshotIsIsolatedFromLaterApplies() = runTest {
        val sm = sm()
        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(1L, "a", "b")), 1)
        val snapshot = sm.snapshot()

        sm.applyAt(GraphEdgeRecordCodec.upsertCommand(edge(2L, "b", "c")), 2)
        sm.applyAt(GraphEdgeRecordCodec.removeCommand(graph, EdgeId(1L)), 3)

        // スナップショットは取得時点のまま
        assertEquals(edge(1L, "a", "b"), snapshot.getEdge(graph, EdgeId(1L)))
        assertEquals(listOf(1L), snapshot.outEdges(graph, vertex("a")).map { it.id.value })
        assertEquals(emptyList(), snapshot.inEdges(graph, vertex("c")).map { it.id.value })
        assertNull(snapshot.getEdge(graph, EdgeId(2L)))
        // 元の状態機械は更新後
        assertNull(sm.getEdge(graph, EdgeId(1L)))
        assertEquals(listOf(2L), sm.outEdges(graph, vertex("b")).map { it.id.value })
    }
}
