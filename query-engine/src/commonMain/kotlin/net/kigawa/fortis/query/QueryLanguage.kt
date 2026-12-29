package net.kigawa.fortis.query

import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.kv.engine.KeyRef

/**
 * 宣言的クエリ言語のプラン（構文と意味は docs/query-language.md）。
 *
 * テキスト構文は [GraphQueryParser] がこの AST へ変換し、[QueryExecutor] が実行する。
 * AST を直接組み立てれば、任意のバイナリ KeyRef も指定できる（テキスト構文は UTF-8 のみ）。
 */
sealed interface QueryPlan {
    val graph: GraphId

    /** `WALK FROM <key>`: 幅優先探索で到達可能な頂点を訪問順に返す（開始点は深さ 0）。 */
    data class Walk(
        override val graph: GraphId,
        val start: KeyRef,
        val options: TraversalOptions = TraversalOptions(),
        /** 訪問結果の先頭から最大この件数だけ返す。null は制限なし。 */
        val limit: Int? = null,
    ) : QueryPlan {
        init {
            require(limit == null || limit > 0) { "limit must be positive, but was $limit" }
        }
    }

    /** `PATH FROM <key> TO <key>`: 最短経路（重みなし BFS）の Edge 列。到達不能なら null。 */
    data class Path(
        override val graph: GraphId,
        val from: KeyRef,
        val to: KeyRef,
        val options: TraversalOptions = TraversalOptions(),
    ) : QueryPlan
}

/** クエリの実行結果。 */
sealed interface QueryResult {
    /** `WALK` の結果。訪問順で、各頂点の最初の到達時の深さを持つ。 */
    data class Walk(val visits: List<VertexVisit>) : QueryResult

    /** `PATH` の結果。経路は通過した Edge の順序リスト。到達不能なら null、開始 == 終了なら空。 */
    data class Path(val edges: List<Edge>?) : QueryResult
}

/** クエリ構文の誤り。[position] は 0 始まりの文字オフセット。 */
class QuerySyntaxException(message: String, val position: Int) :
    IllegalArgumentException("$message (at offset $position)")
