package net.kigawa.fortis.query

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.graph.engine.GraphReader
import net.kigawa.fortis.graph.engine.SnapshotGraphReader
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

/** 重み付き最短経路の結果。[totalWeight] は通過した Edge の [Edge.weight] の合計。 */
data class WeightedPath(
    val edges: List<Edge>,
    val totalWeight: Long,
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
     * 読み取り時点を固定した [GraphQuery] を返す。リーダーが [SnapshotGraphReader] なら
     * そのスナップショットを使い、対応していなければ null。
     */
    suspend fun snapshot(): GraphQuery? =
        (reader as? SnapshotGraphReader)?.snapshot()?.let { GraphQuery(it) }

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

    /**
     * [start] から [goal] への重み付き最短経路（Dijkstra、非負の [Edge.weight]）を返す。
     * [Edge.weight] の合計が最小の経路で、同じ重みなら先に発見した経路を選ぶ。
     * 到達できなければ null。start == goal は空リスト + 総重み 0。
     * [TraversalOptions.maxDepth] は経路の最大ホップ数として働く（深さごとに状態を分けて探索する）。
     */
    suspend fun shortestPathWeighted(
        graphId: GraphId,
        start: KeyRef,
        goal: KeyRef,
        options: TraversalOptions = TraversalOptions(),
        edgeFilter: (suspend (Edge) -> Boolean)? = null,
    ): WeightedPath? {
        if (start == goal) {
            return WeightedPath(emptyList(), 0)
        }
        val maxDepth = options.maxDepth
        val dist = HashMap<PathState, Long>()
        val parent = HashMap<PathState, Pair<PathState, Edge>>()
        val queue = WeightedQueue<PathState>()
        var sequence = 0L
        val initial = PathState(start, 0)
        dist[initial] = 0L
        queue.push(0L, sequence++, initial)
        while (!queue.isEmpty()) {
            val (weight, state) = queue.pop()
            if (dist[state] != weight) {
                continue // より短い経路で更新済みの古いエントリ
            }
            if (state.vertex == goal) {
                return reconstructWeighted(state, weight, parent)
            }
            val nextDepth = state.depth + 1
            if (maxDepth != null && nextDepth > maxDepth) {
                continue
            }
            for (edge in nextEdges(graphId, state.vertex, options, edgeFilter)) {
                val next = PathState(
                    vertex = neighborOf(state.vertex, edge),
                    depth = if (maxDepth == null) 0 else nextDepth,
                )
                val nextWeight = weight + edge.weight
                val known = dist[next]
                if (known == null || nextWeight < known) {
                    dist[next] = nextWeight
                    parent[next] = state to edge
                    queue.push(nextWeight, sequence++, next)
                }
            }
        }
        return null
    }

    private fun reconstructWeighted(
        goal: PathState,
        weight: Long,
        parent: Map<PathState, Pair<PathState, Edge>>,
    ): WeightedPath {
        val edges = ArrayList<Edge>()
        var current = goal
        while (true) {
            val step = parent[current] ?: return WeightedPath(edges.reversed(), weight)
            edges.add(step.second)
            current = step.first
        }
    }

    /** Dijkstra の探索状態。maxDepth 指定時だけ深さで状態を分ける（省略時は常に 0）。 */
    private data class PathState(val vertex: KeyRef, val depth: Int)

    /**
     * [walkFlow] と同じ規則の走査を、ページごとに再開できるセッションとして開く。
     * 探索状態を保持するのでページごとに先頭から再走査しない。
     * [limit] を指定すると合計件数で打ち切る（`LIMIT` 相当）。
     */
    fun walkSession(
        graphId: GraphId,
        start: KeyRef,
        options: TraversalOptions = TraversalOptions(),
        edgeFilter: (suspend (Edge) -> Boolean)? = null,
        limit: Int? = null,
    ): WalkSession {
        require(limit == null || limit > 0) { "limit must be positive, but was $limit" }
        return WalkSession(this, graphId, start, options, edgeFilter, limit)
    }

    internal suspend fun nextEdges(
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
    internal fun neighborOf(vertex: KeyRef, edge: Edge): KeyRef {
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

/** 重み付き探索のための最小ヒープ（重み、同点は挿入順）。KMP 共通で使えるよう自前で実装する。 */
private class WeightedQueue<T> {
    private class Entry<T>(val weight: Long, val sequence: Long, val value: T)

    private val heap = ArrayList<Entry<T>>()

    fun isEmpty(): Boolean = heap.isEmpty()

    fun push(weight: Long, sequence: Long, value: T) {
        heap.add(Entry(weight, sequence, value))
        var index = heap.size - 1
        while (index > 0) {
            val parentIndex = (index - 1) / 2
            if (!less(heap[index], heap[parentIndex])) break
            swap(index, parentIndex)
            index = parentIndex
        }
    }

    fun pop(): Pair<Long, T> {
        val top = heap[0]
        val last = heap.removeAt(heap.size - 1)
        if (heap.isNotEmpty()) {
            heap[0] = last
            var index = 0
            while (true) {
                val left = index * 2 + 1
                val right = left + 1
                var smallest = index
                if (left < heap.size && less(heap[left], heap[smallest])) smallest = left
                if (right < heap.size && less(heap[right], heap[smallest])) smallest = right
                if (smallest == index) break
                swap(index, smallest)
                index = smallest
            }
        }
        return top.weight to top.value
    }

    private fun less(a: Entry<T>, b: Entry<T>): Boolean =
        a.weight < b.weight || (a.weight == b.weight && a.sequence < b.sequence)

    private fun swap(i: Int, j: Int) {
        val tmp = heap[i]
        heap[i] = heap[j]
        heap[j] = tmp
    }
}
