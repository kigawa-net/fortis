package net.kigawa.fortis.graph.engine

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore

class GraphEngineTest {
    private val graph = GraphId(1L)

    private fun vertex(name: String, namespace: Long = 1L): KeyRef {
        return KeyRef(NamespaceId(namespace), name.encodeToByteArray())
    }

    private fun edge(
        id: Long,
        source: KeyRef,
        target: KeyRef,
        type: String = "rel",
        attributeKey: KeyRef? = null,
        graphId: GraphId = graph,
    ): Edge {
        return Edge(EdgeId(id), graphId, source, target, type, attributeKey)
    }

    private fun engine(): Pair<GraphEngine, MemoryEdgeStore> {
        val store = MemoryEdgeStore()
        return GraphEngine(store) to store
    }

    @Test
    fun putAndGetEdge() = runTest {
        val (g, _) = engine()
        val attribute = vertex("attr/e1")
        val e = edge(1L, vertex("a"), vertex("b"), type = "owns", attributeKey = attribute)
        g.putEdge(e)

        assertEquals(e, g.getEdge(graph, EdgeId(1L)))
        assertNull(g.getEdge(graph, EdgeId(2L)))
    }

    @Test
    fun directionMatters() = runTest {
        val (g, _) = engine()
        val a = vertex("a")
        val b = vertex("b")
        g.putEdge(edge(1L, a, b))

        assertEquals(listOf(EdgeId(1L)), g.outEdges(graph, a).map { it.id })
        assertTrue(g.outEdges(graph, b).isEmpty())
        assertTrue(g.inEdges(graph, a).isEmpty())
        assertEquals(listOf(EdgeId(1L)), g.inEdges(graph, b).map { it.id })
    }

    @Test
    fun multiEdgesBetweenSamePair() = runTest {
        val (g, _) = engine()
        val a = vertex("a")
        val b = vertex("b")
        g.putEdge(edge(1L, a, b, type = "rel"))
        g.putEdge(edge(2L, a, b, type = "owns"))

        assertEquals(2, g.outEdges(graph, a).size)
        assertEquals(listOf(EdgeId(2L)), g.edgesByType(graph, "owns").map { it.id })
        assertEquals(listOf(EdgeId(1L)), g.edgesByType(graph, "rel").map { it.id })
    }

    @Test
    fun selfLoopAppearsInOutAndNeighbors() = runTest {
        val (g, _) = engine()
        val a = vertex("a")
        g.putEdge(edge(1L, a, a))

        assertEquals(listOf(EdgeId(1L)), g.outEdges(graph, a).map { it.id })
        assertEquals(listOf(EdgeId(1L)), g.inEdges(graph, a).map { it.id })
        assertEquals(setOf(a), g.neighbors(graph, a))
    }

    @Test
    fun sameVertexAcrossGraphs() = runTest {
        val (g, _) = engine()
        val a = vertex("a")
        val b = vertex("b")
        val c = vertex("c")
        g.putEdge(edge(1L, a, b, graphId = GraphId(1L)))
        g.putEdge(edge(1L, a, c, graphId = GraphId(2L)))

        assertEquals(listOf(b), g.outEdges(GraphId(1L), a).map { it.target })
        assertEquals(listOf(c), g.outEdges(GraphId(2L), a).map { it.target })
    }

    @Test
    fun removeEdgeUpdatesIndexes() = runTest {
        val (g, _) = engine()
        val a = vertex("a")
        val b = vertex("b")
        g.putEdge(edge(1L, a, b))

        assertEquals(true, g.removeEdge(graph, EdgeId(1L)))
        assertNull(g.getEdge(graph, EdgeId(1L)))
        assertTrue(g.outEdges(graph, a).isEmpty())
        assertTrue(g.inEdges(graph, b).isEmpty())
        assertEquals(false, g.removeEdge(graph, EdgeId(1L)))
    }

    @Test
    fun replaceEdgeUpdatesIndexes() = runTest {
        val (g, _) = engine()
        val a = vertex("a")
        val b = vertex("b")
        val c = vertex("c")
        g.putEdge(edge(1L, a, b))
        g.putEdge(edge(1L, a, c, type = "owns"))

        assertEquals("owns", g.getEdge(graph, EdgeId(1L))!!.type)
        assertEquals(listOf(c), g.outEdges(graph, a).map { it.target })
        assertTrue(g.inEdges(graph, b).isEmpty())
        assertEquals(listOf(EdgeId(1L)), g.inEdges(graph, c).map { it.id })
        assertTrue(g.edgesByType(graph, "rel").isEmpty())
    }

    @Test
    fun neighborsCollectsBothDirections() = runTest {
        val (g, _) = engine()
        val a = vertex("a")
        val b = vertex("b")
        val c = vertex("c")
        g.putEdge(edge(1L, a, b))
        g.putEdge(edge(2L, c, a))

        assertEquals(setOf(b, c), g.neighbors(graph, a))
    }

    @Test
    fun edgesSurviveKvDeletion() = runTest {
        // KV と Graph は独立: Value 削除は Graph に影響しない（全体設計 §4 の独立性表）
        val merkle = MemoryMerkleNodeStore()
        val kv = KvEngine(MemoryKvRecordStore(), merkle)
        val g = GraphEngine(MemoryEdgeStore())
        val a = vertex("a")
        val b = vertex("b")
        val attribute = vertex("attr/e1")

        kv.put(attribute, "weight=3".encodeToByteArray(), revision = 1)
        g.putEdge(edge(1L, a, b, type = "rel", attributeKey = attribute))

        assertEquals(true, kv.delete(attribute, revision = 2))

        // KV 削除後も Edge は維持され、探索できる。属性の参照先は tombstone になっている
        val surviving = g.getEdge(graph, EdgeId(1L))!!
        assertEquals(attribute, surviving.attributeKey)
        assertEquals(setOf(b), g.neighbors(graph, a))
        assertTrue(kv.readRecord(attribute)!!.deleted)
    }

    @Test
    fun traversalWithoutValueOrKvStores() = runTest {
        // Graph Engine は Merkle / KV ストアなしで完結する（Value を読まずにグラフ探索が可能）
        val g = GraphEngine(MemoryEdgeStore())
        val a = vertex("a")
        val b = vertex("b")
        val c = vertex("c")
        g.putEdge(edge(1L, a, b))
        g.putEdge(edge(2L, b, c))

        // A から鄰接辿りで A → B → C を探索する
        var frontier = setOf(a)
        val visited = LinkedHashSet(frontier)
        while (frontier.isNotEmpty()) {
            frontier = frontier.flatMap { g.neighbors(graph, it) }.filter { visited.add(it) }.toSet()
        }
        assertEquals(setOf(a, b, c), visited.toSet())
        assertFalse(visited.contains(vertex("d")))
    }

    @Test
    fun edgeWeightDefaultsToOneAndRejectsNegative() {
        val a = vertex("a")
        val b = vertex("b")
        assertEquals(1L, edge(1L, a, b).weight)
        assertEquals(7L, Edge(EdgeId(2L), graph, a, b, "rel", null, weight = 7L).weight)
        assertEquals(0L, Edge(EdgeId(3L), graph, a, b, "rel", null, weight = 0L).weight)
        assertFailsWith<IllegalArgumentException> {
            Edge(EdgeId(4L), graph, a, b, "rel", null, weight = -1L)
        }
    }

    @Test
    fun snapshotIsIsolatedFromLaterUpdates() = runTest {
        val engine = GraphEngine(MemoryEdgeStore())
        val a = vertex("a")
        val b = vertex("b")
        val c = vertex("c")
        engine.putEdge(edge(1L, a, b))
        val snapshot = engine.snapshot()

        engine.putEdge(edge(2L, b, c))
        engine.removeEdge(graph, EdgeId(1L))

        // スナップショットは取得時点のまま
        assertEquals(listOf(1L), snapshot.outEdges(graph, a).map { it.id.value })
        assertEquals(emptyList(), snapshot.inEdges(graph, c).map { it.id.value })
        assertEquals(EdgeId(1L), snapshot.getEdge(graph, EdgeId(1L))?.id)
        assertNull(snapshot.getEdge(graph, EdgeId(2L)))
        // 元のエンジンは更新後
        assertEquals(emptyList(), engine.outEdges(graph, a).map { it.id.value })
        assertEquals(listOf(2L), engine.outEdges(graph, b).map { it.id.value })
    }
}
