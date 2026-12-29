package net.kigawa.fortis.query

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.GraphReader

/**
 * 宣言的クエリの実行。探索は既存のプリミティブ（[GraphQuery]）に委譲する。
 *
 * [GraphReader] 実装（`GraphEngine` と Raft 複製の `MerkleGraphStateMachine`）のどちらでも
 * 同じクエリが動く。Value や属性は読まない。ただし `ATTR` 節（属性フィルタ）を使うクエリ
 * だけは [attributes] を通じて Edge の attributeKey が指す KV の値を読む。
 */
class QueryExecutor(
    private val query: GraphQuery,
    private val attributes: AttributeReader? = null,
) {
    /**
     * 読み取り時点を固定した [QueryExecutor] を返す。以後のグラフ更新は結果に反映されない。
     * リーダーが [net.kigawa.fortis.graph.engine.SnapshotGraphReader] でない場合は
     * [IllegalStateException]。
     */
    suspend fun snapshot(): QueryExecutor = QueryExecutor(
        checkNotNull(query.snapshot()) { "graph reader does not support snapshots" },
        attributes,
    )

    /** テキストを解析して実行する。 */
    suspend fun execute(text: String): QueryResult = execute(GraphQueryParser.parse(text))

    /** プランを実行する。`ATTR` 節があり [attributes] が無い場合は [IllegalArgumentException]。 */
    suspend fun execute(plan: QueryPlan): QueryResult {
        val filter = edgeFilter(plan.attribute)
        return when (plan) {
            is QueryPlan.Walk -> {
                val visits = query.breadthFirst(plan.graph, plan.start, plan.options, filter)
                QueryResult.Walk(if (plan.limit != null) visits.take(plan.limit) else visits)
            }
            is QueryPlan.Path -> if (plan.weighted) {
                val path = query.shortestPathWeighted(plan.graph, plan.from, plan.to, plan.options, filter)
                QueryResult.Path(path?.edges, path?.totalWeight)
            } else {
                QueryResult.Path(query.shortestPath(plan.graph, plan.from, plan.to, plan.options, filter))
            }
        }
    }

    /**
     * `WALK` を訪問順に 1 件ずつ流す。全件を保持しない。
     * `LIMIT` はこの Flow で適用する。`ATTR` 節があり [attributes] が無い場合は
     * 呼び出し時に [IllegalArgumentException]。
     */
    fun streamWalk(plan: QueryPlan.Walk): Flow<VertexVisit> {
        val flow = query.walkFlow(plan.graph, plan.start, plan.options, edgeFilter(plan.attribute))
        return if (plan.limit != null) flow.take(plan.limit) else flow
    }

    /**
     * 状態を保持する `WALK` セッションを開く。ページごとに先頭から再走査しない。
     * 訪問順は [streamWalk] / [execute] と同じで、`LIMIT` も尊重する。
     * `ATTR` 節があり [attributes] が無い場合は [IllegalArgumentException]。
     */
    fun openWalk(plan: QueryPlan.Walk): WalkSession =
        query.walkSession(plan.graph, plan.start, plan.options, edgeFilter(plan.attribute), plan.limit)

    /**
     * `WALK` の 1 ページを取得する。[cursor]（null なら先頭）の位置から最大 [pageSize] 件返し、
     * 続きがあれば [WalkPage.next] を返す。`LIMIT` も尊重する。
     *
     * 探索状態は保存しないため、ページごとに先頭から [cursor] の位置まで再走査する。
     * ページ間でグラフが変わると境界がずれ得る。
     */
    suspend fun executePage(
        plan: QueryPlan.Walk,
        pageSize: Int,
        cursor: WalkCursor? = null,
    ): WalkPage {
        require(pageSize > 0) { "pageSize must be positive, but was $pageSize" }
        val startIndex = cursor?.index ?: 0
        val requestCount = if (plan.limit != null) {
            val remaining = (plan.limit - startIndex).coerceAtLeast(0)
            minOf(pageSize + 1, remaining)
        } else {
            pageSize + 1
        }
        val window = if (requestCount <= 0) {
            emptyList()
        } else {
            streamWalk(plan).drop(startIndex).take(requestCount).toList()
        }
        val hasMore = window.size > pageSize
        val visits = if (hasMore) window.take(pageSize) else window
        return WalkPage(visits, if (hasMore) WalkCursor(startIndex + visits.size) else null)
    }

    private fun edgeFilter(predicate: AttributePredicate?): (suspend (Edge) -> Boolean)? {
        if (predicate == null) return null
        val reader = requireNotNull(attributes) {
            "attribute filter requires an AttributeReader"
        }
        return { edge -> matches(predicate, reader, edge) }
    }

    private suspend fun matches(
        predicate: AttributePredicate,
        reader: AttributeReader,
        edge: Edge,
    ): Boolean {
        val key = edge.attributeKey ?: return false
        val value = reader.get(key) ?: return false
        return when (predicate) {
            AttributePredicate.Exists -> true
            is AttributePredicate.Equals -> value.contentEquals(predicate.value)
        }
    }

    companion object {
        /** [reader] に対するクエリをテキストで受け取って実行する。 */
        suspend fun run(
            reader: GraphReader,
            text: String,
            attributes: AttributeReader? = null,
        ): QueryResult = QueryExecutor(GraphQuery(reader), attributes).execute(text)
    }
}
