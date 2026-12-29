package net.kigawa.fortis.query

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.EdgeId
import net.kigawa.fortis.graph.engine.GraphEngine
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.graph.engine.GraphReader
import net.kigawa.fortis.graph.engine.MemoryEdgeStore
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.NamespaceId

class GraphQueryTest {
    private val graph = GraphId(1L)

    private fun vertex(name: String): KeyRef = KeyRef(NamespaceId(1L), name.encodeToByteArray())

    private fun engine(): GraphEngine = GraphEngine(MemoryEdgeStore())

    private suspend fun GraphEngine.link(id: Long, source: String, target: String, type: String = "rel") {
        putEdge(Edge(EdgeId(id), graph, vertex(source), vertex(target), type, null))
    }

    /** a → b → c → d と、a から c への近道（a → c）。 */
    private suspend fun chainGraph(): GraphEngine {
        val engine = engine()
        engine.link(1L, "a", "b")
        engine.link(2L, "b", "c")
        engine.link(3L, "a", "c")
        engine.link(4L, "c", "d")
        return engine
    }

    @Test
    fun breadthFirstVisitsInLevelOrder() = runTest {
        val query = GraphQuery(chainGraph())
        val visits = query.breadthFirst(graph, vertex("a"))

        assertEquals(listOf("a", "b", "c", "d"), visits.map { it.vertex.key.decodeToString() })
        assertEquals(listOf(0, 1, 1, 2), visits.map { it.depth })
    }

    @Test
    fun directionControlsTraversal() = runTest {
        val engine = engine()
        engine.link(1L, "a", "b")

        assertEquals(listOf("a"), GraphQuery(engine).breadthFirst(graph, vertex("a"), TraversalOptions(direction = Direction.INBOUND)).map { it.vertex.key.decodeToString() })
        assertEquals(listOf("b", "a"), GraphQuery(engine).breadthFirst(graph, vertex("b"), TraversalOptions(direction = Direction.INBOUND)).map { it.vertex.key.decodeToString() })
        assertEquals(listOf("a", "b"), GraphQuery(engine).breadthFirst(graph, vertex("a"), TraversalOptions(direction = Direction.BOTH)).map { it.vertex.key.decodeToString() })
    }

    @Test
    fun typeFilterLimitsTraversal() = runTest {
        val engine = engine()
        engine.link(1L, "a", "b", type = "rel")
        engine.link(2L, "a", "c", type = "owns")
        engine.link(3L, "c", "d", type = "rel")

        val visits = GraphQuery(engine).breadthFirst(graph, vertex("a"), TraversalOptions(type = "owns"))
        assertEquals(listOf("a", "c"), visits.map { it.vertex.key.decodeToString() })
    }

    @Test
    fun maxDepthStopsExpansion() = runTest {
        val query = GraphQuery(chainGraph())
        val visits = query.breadthFirst(graph, vertex("a"), TraversalOptions(maxDepth = 1))

        assertEquals(listOf("a", "b", "c"), visits.map { it.vertex.key.decodeToString() })
    }

    @Test
    fun shortestPathTakesTheShortcut() = runTest {
        val query = GraphQuery(chainGraph())
        val path = query.shortestPath(graph, vertex("a"), vertex("d"))

        assertEquals(listOf(3L, 4L), path!!.map { it.id.value }) // a → c の近道を通る
        assertEquals(listOf(vertex("c"), vertex("d")), path.map { it.target })
    }

    @Test
    fun shortestPathFollowsInboundEdgesWhenRequested() = runTest {
        val query = GraphQuery(chainGraph())
        val path = query.shortestPath(graph, vertex("d"), vertex("a"), TraversalOptions(direction = Direction.INBOUND))

        assertEquals(listOf(4L, 3L), path!!.map { it.id.value }) // d ← c ← a を逆に辿る
    }

    @Test
    fun unreachableGoalReturnsNull() = runTest {
        val engine = chainGraph()
        engine.putEdge(Edge(EdgeId(9L), graph, vertex("x"), vertex("x"), "rel", null)) // 孤立した自己ループ
        assertNull(GraphQuery(engine).shortestPath(graph, vertex("a"), vertex("x")))
    }

    @Test
    fun startEqualsGoalReturnsEmptyPath() = runTest {
        val query = GraphQuery(chainGraph())
        assertEquals(emptyList(), query.shortestPath(graph, vertex("a"), vertex("a")))
    }

    @Test
    fun cyclesDoNotBreakTraversal() = runTest {
        val engine = engine()
        engine.link(1L, "a", "b")
        engine.link(2L, "b", "a")

        val query = GraphQuery(engine)
        assertEquals(listOf("a", "b"), query.breadthFirst(graph, vertex("a")).map { it.vertex.key.decodeToString() })
        assertEquals(listOf(1L), query.shortestPath(graph, vertex("a"), vertex("b"))!!.map { it.id.value })
    }

    @Test
    fun edgeFilterRestrictsTraversalAndPath() = runTest {
        val query = GraphQuery(chainGraph())
        val visits = query.breadthFirst(
            graph, vertex("a"), edgeFilter = { edge -> edge.source == vertex("a") },
        )
        assertEquals(listOf("a", "b", "c"), visits.map { it.vertex.key.decodeToString() })

        val path = query.shortestPath(
            graph, vertex("a"), vertex("d"), edgeFilter = { edge -> edge.target != vertex("c") },
        )
        assertNull(path)
    }

    @Test
    fun walkFlowMatchesBreadthFirstAndIsLazy() = runTest {
        val engine = chainGraph()
        val query = GraphQuery(engine)
        assertEquals(query.breadthFirst(graph, vertex("a")), query.walkFlow(graph, vertex("a")).toList())

        // 途中で打ち切れば（take(1)）、開始点を出した後は Edge を読まない
        var reads = 0
        val counting = object : GraphReader {
            override suspend fun getEdge(graphId: GraphId, edgeId: EdgeId): Edge? =
                engine.getEdge(graphId, edgeId)

            override suspend fun outEdges(graphId: GraphId, vertex: KeyRef): List<Edge> {
                reads++
                return engine.outEdges(graphId, vertex)
            }

            override suspend fun inEdges(graphId: GraphId, vertex: KeyRef): List<Edge> {
                reads++
                return engine.inEdges(graphId, vertex)
            }
        }
        val first = GraphQuery(counting).walkFlow(graph, vertex("a")).take(1).toList()
        assertEquals(listOf("a"), first.map { it.vertex.key.decodeToString() })
        assertEquals(0, reads)
    }
}
