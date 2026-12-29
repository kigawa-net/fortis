package net.kigawa.fortis.query

import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.GraphId
import kotlin.jvm.JvmInline
import net.kigawa.fortis.kv.engine.KeyRef

/**
 * 宣言的クエリ言語のプラン（構文と意味は docs/query-language.md）。
 *
 * テキスト構文は [GraphQueryParser] がこの AST へ変換し、[QueryExecutor] が実行する。
 * AST を直接組み立てれば、任意のバイナリ KeyRef も指定できる（テキスト構文は UTF-8 のみ）。
 */
sealed interface QueryPlan {
    val graph: GraphId

    /** `ATTR` 節による属性フィルタ。null なら属性を読まない。 */
    val attribute: AttributePredicate?

    /** `WALK FROM <key>`: 幅優先探索で到達可能な頂点を訪問順に返す（開始点は深さ 0）。 */
    data class Walk(
        override val graph: GraphId,
        val start: KeyRef,
        val options: TraversalOptions = TraversalOptions(),
        /** 訪問結果の先頭から最大この件数だけ返す。null は制限なし。 */
        val limit: Int? = null,
        override val attribute: AttributePredicate? = null,
    ) : QueryPlan {
        init {
            require(limit == null || limit > 0) { "limit must be positive, but was $limit" }
        }
    }

    /**
     * `PATH FROM <key> TO <key>`: 最短経路の Edge 列。到達不能なら null。
     * [weighted] が true なら Edge の重みの合計が最小の経路（Dijkstra）、false なら重みなし BFS。
     */
    data class Path(
        override val graph: GraphId,
        val from: KeyRef,
        val to: KeyRef,
        val options: TraversalOptions = TraversalOptions(),
        override val attribute: AttributePredicate? = null,
        val weighted: Boolean = false,
    ) : QueryPlan
}

/** クエリの実行結果。 */
sealed interface QueryResult {
    /** `WALK` の結果。訪問順で、各頂点の最初の到達時の深さを持つ。 */
    data class Walk(val visits: List<VertexVisit>) : QueryResult

    /**
     * `PATH` の結果。経路は通過した Edge の順序リスト。到達不能なら null、開始 == 終了なら空。
     * [totalWeight] は `WEIGHTED` のときだけ経路の総重み（到達不能なら null）。
     */
    data class Path(val edges: List<Edge>?, val totalWeight: Long? = null) : QueryResult
}

/**
 * `WALK` ページングのカーソル。訪問順（0 始まり）で次に返す位置を表す。
 *
 * 探索状態は保存しない（ページ取得のたびに先頭から [index] の位置まで再走査する）。
 * したがってページ間でグラフが変わると境界がずれ得る。一貫したスナップショットが
 * 必要なら先に全件を取得するか、呼び出し側で読み取り時点を固定すること。
 */
@JvmInline
value class WalkCursor(val index: Int) {
    init {
        require(index >= 0) { "cursor index must not be negative, but was $index" }
    }
}

/** [QueryExecutor.executePage] の結果。続きが無ければ [next] は null。 */
data class WalkPage(val visits: List<VertexVisit>, val next: WalkCursor?)

/**
 * Edge の属性値（KV）を読むための最小インターフェース。
 *
 * 属性フィルタを使うクエリだけが使う。属性の Value 形式は Fortis が強制しないため、
 * 解釈（JSON など）は [AttributePredicate] を使う側ではなく呼び出し側の実装に委ねる。
 */
fun interface AttributeReader {
    /** [key] の KV 値。存在しなければ null。 */
    suspend fun get(key: KeyRef): ByteArray?
}

/** `ATTR` 節の条件。Edge の [Edge.attributeKey] が指す KV 値に対して評価する。 */
sealed interface AttributePredicate {
    /** attributeKey があり、KV に値が存在する（null でない）。 */
    data object Exists : AttributePredicate

    /** attributeKey があり、KV の値が [value] とバイト列で完全一致する。 */
    class Equals(value: ByteArray) : AttributePredicate {
        val value: ByteArray = value.copyOf()

        override fun equals(other: Any?): Boolean =
            other is Equals && this.value.contentEquals(other.value)

        override fun hashCode(): Int = value.contentHashCode()

        override fun toString(): String = "Equals(${value.size} bytes)"
    }
}

/** クエリ構文の誤り。[position] は 0 始まりの文字オフセット。 */
class QuerySyntaxException(message: String, val position: Int) :
    IllegalArgumentException("$message (at offset $position)")
