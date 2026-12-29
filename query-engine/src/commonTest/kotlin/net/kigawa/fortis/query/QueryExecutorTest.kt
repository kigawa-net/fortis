package net.kigawa.fortis.query

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.EdgeId
import net.kigawa.fortis.graph.engine.GraphEngine
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.graph.engine.MemoryEdgeStore
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.NamespaceId

class QueryExecutorTest {
    private val graph = GraphId(1L)

    private fun vertex(name: String): KeyRef = KeyRef(NamespaceId(1L), name.encodeToByteArray())

    private suspend fun GraphEngine.link(id: Long, source: String, target: String, type: String = "rel") {
        putEdge(Edge(EdgeId(id), graph, vertex(source), vertex(target), type, null))
    }

    /** a → b → c → d と、a から c への近道（a → c）。 */
    private suspend fun chainGraph(): GraphEngine {
        val engine = GraphEngine(MemoryEdgeStore())
        engine.link(1L, "a", "b")
        engine.link(2L, "b", "c")
        engine.link(3L, "a", "c")
        engine.link(4L, "c", "d")
        return engine
    }

    private fun executor(engine: GraphEngine) = QueryExecutor(GraphQuery(engine))

    private fun names(visits: List<VertexVisit>) = visits.map { it.vertex.key.decodeToString() }

    @Test
    fun walkReturnsLevelOrderWithDepths() = runTest {
        val result = assertIs<QueryResult.Walk>(
            executor(chainGraph()).execute("GRAPH 1 WALK FROM KEY NS 1 \"a\""),
        )
        assertEquals(listOf("a", "b", "c", "d"), names(result.visits))
        assertEquals(listOf(0, 1, 1, 2), result.visits.map { it.depth })
    }

    @Test
    fun walkClausesLimitTraversalAndResult() = runTest {
        val engine = chainGraph()
        val limited = assertIs<QueryResult.Walk>(
            executor(engine).execute("GRAPH 1 WALK FROM KEY NS 1 \"a\" MAXDEPTH 1 LIMIT 2"),
        )
        assertEquals(listOf("a", "b"), names(limited.visits))

        val inbound = assertIs<QueryResult.Walk>(
            executor(engine).execute("GRAPH 1 WALK FROM KEY NS 1 \"d\" DIRECTION INBOUND MAXDEPTH 1"),
        )
        assertEquals(listOf("d", "c"), names(inbound.visits))
    }

    @Test
    fun typeFilterRestrictsTraversedEdges() = runTest {
        val engine = GraphEngine(MemoryEdgeStore())
        engine.link(1L, "a", "b", type = "owns")
        engine.link(2L, "b", "c", type = "rel")

        val result = assertIs<QueryResult.Walk>(
            executor(engine).execute("GRAPH 1 WALK FROM KEY NS 1 \"a\" TYPE \"owns\""),
        )
        assertEquals(listOf("a", "b"), names(result.visits))
    }

    @Test
    fun pathReturnsShortestEdges() = runTest {
        val result = assertIs<QueryResult.Path>(
            executor(chainGraph()).execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"d\""),
        )
        assertEquals(listOf(3L, 4L), result.edges!!.map { it.id.value }) // a → c の近道を通る
    }

    @Test
    fun pathUnreachableIsNullAndStartEqualsGoalIsEmpty() = runTest {
        val executor = executor(chainGraph())
        assertEquals(
            QueryResult.Path(null),
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"z\""),
        )
        assertEquals(
            QueryResult.Path(emptyList()),
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"a\""),
        )
    }

    @Test
    fun pathRespectsDirectionTypeAndMaxDepth() = runTest {
        val engine = GraphEngine(MemoryEdgeStore())
        engine.link(1L, "a", "b", type = "other")
        engine.link(2L, "b", "c", type = "other")

        val inbound = assertIs<QueryResult.Path>(
            executor(engine).execute(
                "GRAPH 1 PATH FROM KEY NS 1 \"c\" TO KEY NS 1 \"a\" DIRECTION INBOUND TYPE \"other\" MAXDEPTH 2",
            ),
        )
        assertEquals(listOf(2L, 1L), inbound.edges!!.map { it.id.value })

        // 型が一致しない経路は到達不能
        assertEquals(
            QueryResult.Path(null),
            executor(engine).execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"c\" TYPE \"rel\""),
        )
        // 深さ制限を超える経路も到達不能
        assertEquals(
            QueryResult.Path(null),
            executor(engine).execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"c\" MAXDEPTH 1"),
        )
    }

    @Test
    fun graphIsolationAndSyntaxErrors() = runTest {
        val executor = executor(chainGraph())
        // 別の Graph では同じ Key でも繋がっていない
        assertEquals(
            QueryResult.Path(null),
            executor.execute("GRAPH 2 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"d\""),
        )
        assertFailsWith<QuerySyntaxException> {
            executor.execute("GRAPH 1 EXPLORE FROM KEY NS 1 \"a\"")
        }
    }

    @Test
    fun runHelperExecutesAgainstGraphReader() = runTest {
        val result = assertIs<QueryResult.Walk>(
            QueryExecutor.run(chainGraph(), "GRAPH 1 WALK FROM KEY NS 1 \"a\" LIMIT 1"),
        )
        assertEquals(listOf("a"), names(result.visits))
    }
}
