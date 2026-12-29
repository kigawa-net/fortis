package net.kigawa.fortis.query

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue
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

    private fun attr(name: String) = KeyRef(NamespaceId(9L), name.encodeToByteArray())

    private fun attributeReader(values: Map<String, String>): AttributeReader =
        AttributeReader { key -> values[key.key.decodeToString()]?.encodeToByteArray() }

    /**
     * a -gold-> b -gold-> c、a -silver-> c、a -> d（属性なし）、d -gold-> c（属性値なし）。
     */
    private suspend fun attributedGraph(): GraphEngine {
        val engine = GraphEngine(MemoryEdgeStore())
        engine.putEdge(Edge(EdgeId(1L), graph, vertex("a"), vertex("b"), "rel", attr("k1")))
        engine.putEdge(Edge(EdgeId(2L), graph, vertex("b"), vertex("c"), "rel", attr("k2")))
        engine.putEdge(Edge(EdgeId(3L), graph, vertex("a"), vertex("c"), "rel", attr("k3")))
        engine.putEdge(Edge(EdgeId(4L), graph, vertex("a"), vertex("d"), "rel", null))
        engine.putEdge(Edge(EdgeId(5L), graph, vertex("d"), vertex("c"), "rel", attr("k5")))
        return engine
    }

    @Test
    fun attributeFilterRestrictsTraversedEdges() = runTest {
        val attributes = attributeReader(mapOf("k1" to "gold", "k2" to "gold", "k3" to "silver"))
        val executor = QueryExecutor(GraphQuery(attributedGraph()), attributes)

        val exists = assertIs<QueryResult.Walk>(
            executor.execute("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EXISTS"),
        )
        assertEquals(listOf("a", "b", "c"), names(exists.visits)) // 属性なしの a→d は辿らない
        assertEquals(listOf(0, 1, 1), exists.visits.map { it.depth })

        val gold = assertIs<QueryResult.Walk>(
            executor.execute("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EQ \"gold\""),
        )
        assertEquals(listOf("a", "b", "c"), names(gold.visits))
        assertEquals(listOf(0, 1, 2), gold.visits.map { it.depth }) // silver の a→c は辿らず b 経由
    }

    @Test
    fun attributeFilterChangesShortestPath() = runTest {
        val attributes = attributeReader(mapOf("k1" to "gold", "k2" to "gold", "k3" to "silver"))
        val executor = QueryExecutor(GraphQuery(attributedGraph()), attributes)

        // フィルタなしなら直接 a→c
        val direct = assertIs<QueryResult.Path>(
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"c\""),
        )
        assertEquals(listOf(3L), direct.edges!!.map { it.id.value })

        // gold だけを辿るとバックアップ経路の a→b→c になる
        val gold = assertIs<QueryResult.Path>(
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"c\" ATTR EQ \"gold\""),
        )
        assertEquals(listOf(1L, 2L), gold.edges!!.map { it.id.value })

        // 属性なしの Edge は ATTR EXISTS でも辿れない
        assertEquals(
            QueryResult.Path(null),
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"d\" ATTR EXISTS"),
        )
    }

    @Test
    fun attributeClauseWithoutReaderFails() = runTest {
        val failure = assertFailsWith<IllegalArgumentException> {
            executor(attributedGraph()).execute("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EXISTS")
        }
        assertTrue(failure.message!!.contains("AttributeReader"))
    }

    @Test
    fun attributeBytesWorkThroughAstAndCustomReader() = runTest {
        val raw = byteArrayOf(0x00, 0x7f, 0xff.toByte()) // UTF-8 にできない任意バイト
        val ast = QueryPlan.Path(
            graph = graph,
            from = vertex("a"),
            to = vertex("b"),
            attribute = AttributePredicate.Equals(raw),
        )
        val reader = AttributeReader { key -> if (key == attr("k1")) raw else null }
        val result = assertIs<QueryResult.Path>(
            QueryExecutor(GraphQuery(attributedGraph()), reader).execute(ast),
        )
        assertEquals(listOf(1L), result.edges!!.map { it.id.value })
    }

    @Test
    fun walkPagesWithCursor() = runTest {
        val executor = executor(chainGraph())
        val plan = assertIs<QueryPlan.Walk>(GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\""))

        val firstPage = executor.executePage(plan, pageSize = 2)
        assertEquals(listOf("a", "b"), names(firstPage.visits))
        assertEquals(WalkCursor(2), firstPage.next)

        val secondPage = executor.executePage(plan, pageSize = 2, cursor = firstPage.next)
        assertEquals(listOf("c", "d"), names(secondPage.visits))
        assertEquals(null, secondPage.next)
    }

    @Test
    fun pagingRespectsLimitAndExactBoundaries() = runTest {
        val executor = executor(chainGraph())
        val plan = assertIs<QueryPlan.Walk>(GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\""))

        // 全 4 件を 3 件ずつ: 2 ページ目は 1 件で終わり
        val page1 = executor.executePage(plan, pageSize = 3)
        assertEquals(listOf("a", "b", "c"), names(page1.visits))
        assertEquals(WalkCursor(3), page1.next)
        val page2 = executor.executePage(plan, pageSize = 3, cursor = page1.next)
        assertEquals(listOf("d"), names(page2.visits))
        assertEquals(null, page2.next)

        // LIMIT 3 なら 3 件目で打ち切られ、2 ページ目で next は無い
        val limited = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\" LIMIT 3"),
        )
        val first = executor.executePage(limited, pageSize = 2)
        assertEquals(listOf("a", "b"), names(first.visits))
        assertEquals(WalkCursor(2), first.next)
        val second = executor.executePage(limited, pageSize = 2, cursor = first.next)
        assertEquals(listOf("c"), names(second.visits))
        assertEquals(null, second.next)

        // 端を越えたカーソルは空ページ、pageSize 0 は拒否
        assertEquals(WalkPage(emptyList(), null), executor.executePage(plan, pageSize = 2, cursor = WalkCursor(10)))
        assertFailsWith<IllegalArgumentException> { executor.executePage(plan, pageSize = 0) }
    }

    @Test
    fun streamWalkAppliesLimitAndAttributeFilter() = runTest {
        val attributes = attributeReader(mapOf("k1" to "gold", "k2" to "gold", "k3" to "silver"))
        val executor = QueryExecutor(GraphQuery(attributedGraph()), attributes)

        val plan = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EQ \"gold\""),
        )
        // ATTR EQ "gold": a(0) → b(1) → c(2)
        assertEquals(
            listOf("a", "b", "c"),
            executor.streamWalk(plan).toList().map { it.vertex.key.decodeToString() },
        )
        assertEquals(
            listOf("a", "b"),
            executor.streamWalk(plan).take(2).toList().map { it.vertex.key.decodeToString() },
        )

        val limited = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EQ \"gold\" LIMIT 2"),
        )
        assertEquals(
            listOf("a", "b"),
            executor.streamWalk(limited).toList().map { it.vertex.key.decodeToString() },
        )
    }

    @Test
    fun pagingAndStreamingRequireAttributeReaderForAttrQueries() = runTest {
        val plan = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EXISTS"),
        )
        assertFailsWith<IllegalArgumentException> { executor(attributedGraph()).executePage(plan, pageSize = 1) }
        assertFailsWith<IllegalArgumentException> { executor(attributedGraph()).streamWalk(plan) }
    }

    @Test
    fun weightedPathReportsEdgesTotalWeightAndRespectsUnweightedDefault() = runTest {
        val engine = GraphEngine(MemoryEdgeStore())
        engine.putEdge(Edge(EdgeId(1L), graph, vertex("a"), vertex("d"), "rel", null, weight = 100L))
        engine.putEdge(Edge(EdgeId(2L), graph, vertex("a"), vertex("b"), "rel", null, weight = 2L))
        engine.putEdge(Edge(EdgeId(3L), graph, vertex("b"), vertex("d"), "rel", null, weight = 2L))
        val executor = executor(engine)

        val weighted = assertIs<QueryResult.Path>(
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"d\" WEIGHTED"),
        )
        assertEquals(listOf(2L, 3L), weighted.edges!!.map { it.id.value })
        assertEquals(4L, weighted.totalWeight)

        // 重みなしはホップ数優先（直接 a→d）、総重みは null
        val unweighted = assertIs<QueryResult.Path>(
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"d\""),
        )
        assertEquals(listOf(1L), unweighted.edges!!.map { it.id.value })
        assertEquals(null, unweighted.totalWeight)

        // 開始 == 終了は空 + 総重み 0、到達不能は edges / totalWeight とも null
        assertEquals(
            QueryResult.Path(emptyList(), 0L),
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"a\" WEIGHTED"),
        )
        assertEquals(
            QueryResult.Path(null, null),
            executor.execute("GRAPH 1 PATH FROM KEY NS 1 \"d\" TO KEY NS 1 \"a\" WEIGHTED"),
        )
    }

    @Test
    fun weightedPathCombinesWithAttributeFilter() = runTest {
        val attributes = attributeReader(mapOf("k1" to "gold", "k2" to "gold", "k3" to "silver"))
        val executor = QueryExecutor(GraphQuery(attributedGraph()), attributes)
        val result = assertIs<QueryResult.Path>(
            executor.execute(
                "GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"c\" ATTR EQ \"gold\" WEIGHTED",
            ),
        )
        assertEquals(listOf(1L, 2L), result.edges!!.map { it.id.value })
        assertEquals(2L, result.totalWeight)
    }

    @Test
    fun openWalkPagesWithSessionStateAndLimit() = runTest {
        val executor = executor(chainGraph())
        val plan = assertIs<QueryPlan.Walk>(GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\""))
        val session = executor.openWalk(plan)
        val first = session.nextPage(3)
        assertEquals(listOf("a", "b", "c"), names(first.visits))
        assertEquals(WalkCursor(3), first.next)
        val second = session.nextPage(3)
        assertEquals(listOf("d"), names(second.visits))
        assertEquals(null, second.next)
        assertEquals(WalkPage(emptyList(), null), session.nextPage(3))

        // LIMIT はセッション全体に効く
        val limited = executor.openWalk(
            assertIs<QueryPlan.Walk>(GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\" LIMIT 3")),
        )
        val limitedFirst = limited.nextPage(2)
        assertEquals(listOf("a", "b"), names(limitedFirst.visits))
        assertEquals(WalkCursor(2), limitedFirst.next)
        val limitedSecond = limited.nextPage(2)
        assertEquals(listOf("c"), names(limitedSecond.visits))
        assertEquals(null, limitedSecond.next)
    }

    @Test
    fun openWalkAppliesAttributeFilterAndRequiresReader() = runTest {
        val attributes = attributeReader(mapOf("k1" to "gold", "k2" to "gold", "k3" to "silver"))
        val executor = QueryExecutor(GraphQuery(attributedGraph()), attributes)
        val plan = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EQ \"gold\""),
        )
        val session = executor.openWalk(plan)
        val first = session.nextPage(2)
        assertEquals(listOf("a", "b"), names(first.visits))
        assertEquals(WalkCursor(2), first.next)
        val second = session.nextPage(2)
        assertEquals(listOf("c"), names(second.visits))
        assertEquals(null, second.next)

        val attrPlan = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\" ATTR EXISTS"),
        )
        assertFailsWith<IllegalArgumentException> { executor(attributedGraph()).openWalk(attrPlan) }
    }

    @Test
    fun hexEscapedKeysTraverseBinaryVertices() = runTest {
        val engine = GraphEngine(MemoryEdgeStore())
        val from = KeyRef(NamespaceId(0L), byteArrayOf(0xff.toByte(), 0x01))
        val to = KeyRef(NamespaceId(0L), byteArrayOf(0x00, 0x7f))
        engine.putEdge(Edge(EdgeId(1L), graph, from, to, "rel", null))

        val result = assertIs<QueryResult.Walk>(
            executor(engine).execute("GRAPH 1 WALK FROM KEY \"\\xff\\x01\" TYPE \"rel\""),
        )
        assertEquals(listOf(from, to), result.visits.map { it.vertex })
        assertEquals(listOf(0, 1), result.visits.map { it.depth })
    }

    @Test
    fun snapshotExecutorPinsGraphForConsistentReads() = runTest {
        val engine = chainGraph()
        val live = executor(engine)
        val pinned = live.snapshot()

        // スナップショット取得後に削除しても、固定ビューでは元のグラフが見える
        engine.removeEdge(graph, EdgeId(4L))
        assertEquals(
            QueryResult.Path(null),
            live.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"d\""),
        )
        assertEquals(
            listOf(3L, 4L),
            assertIs<QueryResult.Path>(
                pinned.execute("GRAPH 1 PATH FROM KEY NS 1 \"a\" TO KEY NS 1 \"d\""),
            ).edges!!.map { it.id.value },
        )
    }

    @Test
    fun snapshotExecutorKeepsSessionPagesConsistentAcrossMutations() = runTest {
        val engine = chainGraph()
        val pinned = executor(engine).snapshot()
        val plan = assertIs<QueryPlan.Walk>(GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 1 \"a\""))
        val session = pinned.openWalk(plan)
        assertEquals(listOf("a", "b"), names(session.nextPage(2).visits))

        // ページ間でライブのグラフを変える（d への Edge を削除し、b→e を追加）
        engine.removeEdge(graph, EdgeId(4L))
        engine.putEdge(Edge(EdgeId(5L), graph, vertex("b"), vertex("e"), "rel", null))
        val second = session.nextPage(5)
        assertEquals(listOf("c", "d"), names(second.visits)) // 固定ビューなので元の走査のまま
        assertEquals(null, second.next)
    }

    @Test
    fun snapshotRejectsReaderWithoutSnapshotSupport() = runTest {
        val engine = chainGraph()
        val unsupported = object : GraphReader {
            override suspend fun getEdge(graphId: GraphId, edgeId: EdgeId): Edge? =
                engine.getEdge(graphId, edgeId)

            override suspend fun outEdges(graphId: GraphId, vertex: KeyRef): List<Edge> =
                engine.outEdges(graphId, vertex)

            override suspend fun inEdges(graphId: GraphId, vertex: KeyRef): List<Edge> =
                engine.inEdges(graphId, vertex)
        }
        assertEquals(null, GraphQuery(unsupported).snapshot())
        assertFailsWith<IllegalStateException> { QueryExecutor(GraphQuery(unsupported)).snapshot() }
    }

    @Test
    fun runHelperExecutesAgainstGraphReader() = runTest {
        val result = assertIs<QueryResult.Walk>(
            QueryExecutor.run(chainGraph(), "GRAPH 1 WALK FROM KEY NS 1 \"a\" LIMIT 1"),
        )
        assertEquals(listOf("a"), names(result.visits))
    }
}
