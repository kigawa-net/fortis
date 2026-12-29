package net.kigawa.fortis.query

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.graph.engine.GraphReader
import net.kigawa.fortis.kv.engine.KeyRef

/** 探索で辿る方向。 */
enum class Direction {
    /** 出力 Edge（source → target）を辿る。 */
    OUTBOUND,

    /** 入力 Edge（source → target）を逆に辿る。 */
    INBOUND,

    /** 両方向を辿る。 */
    BOTH,
}

/** 探索のオプション。 */
data class TraversalOptions(
    val direction: Direction = Direction.OUTBOUND,

    /** null なら全ての型の Edge を辿る。指定すると一致する Edge だけを辿る。 */
    val type: String? = null,

    /** null なら制限なし。指定するとこの深さまで探索する（開始点が深さ 0）。 */
    val maxDepth: Int? = null,
) {
    init {
        require(maxDepth == null || maxDepth >= 0) { "maxDepth must not be negative, but was $maxDepth" }
    }
}

/** 幅優先探索の訪問結果。開始点は深さ 0。 */
data class VertexVisit(
    val vertex: KeyRef,
    val depth: Int,
)

/**
 * Graph の探索クエリ。
 *
 * [GraphReader]（[net.kigawa.fortis.graph.engine.GraphEngine] や Raft 複製の
 * `MerkleGraphStateMachine` が実装）を使い、Value 本体や属性を読まずに Edge の参照だけを辿る。
 * 最短経路は幅優先探索で求める（重みなしグラフ）。
 */
class GraphQuery(
    private val reader: GraphReader,
) {
    /**
     * [start] から幅優先探索し、訪問順の頂点を返す（開始点を含む）。
     * 同じ頂点は最初の到達時のみ訪問し、自己ループや往復による循環は抑止される。
     */
    suspend fun breadthFirst(
        graphId: GraphId,
        start: KeyRef,
        options: TraversalOptions = TraversalOptions(),
        edgeFilter: (suspend (Edge) -> Boolean)? = null,
    ): List<VertexVisit> = walkFlow(graphId, start, options, edgeFilter).toList()

    /**
     * [start] から幅優先探索し、訪問順の頂点を 1 件ずつ流す（開始点を含む）。
     * 訪問順と循環抑止の規則は [breadthFirst] と同じで、全件を保持しない。
     * コレクタが途中で打ち切れば（`take(n)` など）残りの探索をスキップする。
     */
    fun walkFlow(
        graphId: GraphId,
        start: KeyRef,
        options: TraversalOptions = TraversalOptions(),
        edgeFilter: (suspend (Edge) -> Boolean)? = null,
    ): Flow<VertexVisit> = flow {
        val visited = HashSet<KeyRef>()
        visited.add(start)
        val queue = ArrayDeque<Pair<KeyRef, Int>>()
        queue.addLast(start to 0)
        emit(VertexVisit(start, 0))
        while (queue.isNotEmpty()) {
            val (vertex, depth) = queue.removeFirst()
            val nextDepth = depth + 1
            if (options.maxDepth != null && nextDepth > options.maxDepth) {
                continue
            }
            for (edge in nextEdges(graphId, vertex, options, edgeFilter)) {
                val next = neighborOf(vertex, edge)
                if (visited.add(next)) {
                    queue.addLast(next to nextDepth)
                    emit(VertexVisit(next, nextDepth))
                }
            }
        }
    }

    /**
     * [start] から [goal] への最短経路を幅優先探索で返す。
     * 経路は通過した Edge の順序リスト（start から goal への向き）。到達できなければ null。
     * start == goal の場合は空リスト。
     */
    suspend fun shortestPath(
        graphId: GraphId,
        start: KeyRef,
        goal: KeyRef,
        options: TraversalOptions = TraversalOptions(),
        edgeFilter: (suspend (Edge) -> Boolean)? = null,
    ): List<Edge>? {
        if (start == goal) {
            return emptyList()
        }
        val visited = HashSet<KeyRef>()
        visited.add(start)
        val queue = ArrayDeque<KeyRef>()
        queue.addLast(start)
        val parent = HashMap<KeyRef, Pair<KeyRef, Edge>>() // vertex → (直前の頂点, 辿った Edge)
        while (queue.isNotEmpty()) {
            val vertex = queue.removeFirst()
            if (options.maxDepth != null && depthOf(parent, vertex) >= options.maxDepth) {
                continue
            }
            for (edge in nextEdges(graphId, vertex, options, edgeFilter)) {
                val next = neighborOf(vertex, edge)
                if (visited.contains(next)) {
                    continue
                }
                visited.add(next)
                parent[next] = vertex to edge
                if (next == goal) {
                    return reconstruct(goal, parent)
                }
                queue.addLast(next)
            }
        }
        return null
    }

    private suspend fun nextEdges(
        graphId: GraphId,
        vertex: KeyRef,
        options: TraversalOptions,
        edgeFilter: (suspend (Edge) -> Boolean)?,
    ): List<Edge> {
        val result = ArrayList<Edge>()
        if (options.direction != Direction.INBOUND) {
            result.addAll(reader.outEdges(graphId, vertex))
        }
        if (options.direction != Direction.OUTBOUND) {
            result.addAll(reader.inEdges(graphId, vertex))
        }
        val type = options.type
        val typed = if (type == null) result else result.filter { it.type == type }
        if (edgeFilter == null) return typed
        val accepted = ArrayList<Edge>(typed.size)
        for (edge in typed) {
            if (edgeFilter(edge)) accepted.add(edge)
        }
        return accepted
    }

    /** [vertex] から見て [edge] の反対側の頂点（source / target のどちらか）。 */
    private fun neighborOf(vertex: KeyRef, edge: Edge): KeyRef {
        return if (edge.source == vertex) edge.target else edge.source
    }

    private fun depthOf(
        parent: Map<KeyRef, Pair<KeyRef, Edge>>,
        vertex: KeyRef,
    ): Int {
        var depth = 0
        var current = vertex
        while (true) {
            val step = parent[current] ?: return depth
            current = step.first
            depth += 1
        }
    }

    private fun reconstruct(goal: KeyRef, parent: Map<KeyRef, Pair<KeyRef, Edge>>): List<Edge> {
        val path = ArrayList<Edge>()
        var current = goal
        while (true) {
            val step = parent[current] ?: return path.reversed()
            path.add(step.second)
            current = step.first
        }
    }
}
