package net.kigawa.fortis.query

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
            is QueryPlan.Path ->
                QueryResult.Path(query.shortestPath(plan.graph, plan.from, plan.to, plan.options, filter))
        }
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
