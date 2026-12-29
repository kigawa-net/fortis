package net.kigawa.fortis.query

import net.kigawa.fortis.graph.engine.GraphReader

/**
 * 宣言的クエリの実行。探索は既存のプリミティブ（[GraphQuery]）に委譲する。
 *
 * [GraphReader] 実装（`GraphEngine` と Raft 複製の `MerkleGraphStateMachine`）のどちらでも
 * 同じクエリが動く。Value や属性は読まない。
 */
class QueryExecutor(
    private val query: GraphQuery,
) {
    /** テキストを解析して実行する。 */
    suspend fun execute(text: String): QueryResult = execute(GraphQueryParser.parse(text))

    /** プランを実行する。 */
    suspend fun execute(plan: QueryPlan): QueryResult = when (plan) {
        is QueryPlan.Walk -> {
            val visits = query.breadthFirst(plan.graph, plan.start, plan.options)
            QueryResult.Walk(if (plan.limit != null) visits.take(plan.limit) else visits)
        }
        is QueryPlan.Path ->
            QueryResult.Path(query.shortestPath(plan.graph, plan.from, plan.to, plan.options))
    }

    companion object {
        /** [reader] に対するクエリをテキストで受け取って実行する。 */
        suspend fun run(reader: GraphReader, text: String): QueryResult =
            QueryExecutor(GraphQuery(reader)).execute(text)
    }
}
