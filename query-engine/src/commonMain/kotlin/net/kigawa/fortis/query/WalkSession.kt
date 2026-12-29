package net.kigawa.fortis.query

import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.kv.engine.KeyRef

/**
 * 幅優先探索をページごとに再開できる走査セッション（docs/query-language.md）。
 *
 * 訪問済み集合・展開待ちのキュー・発見済みバッファを保持するため、ページごとに先頭から
 * 再走査しない（`QueryExecutor.executePage` のステートレスなカーソルとは対照的）。
 * ページは 1 回の走査を順に区切ったもので、訪問順・循環抑止・フィルタ・`LIMIT` の規則は
 * `GraphQuery.breadthFirst` と同じ。
 *
 * ページ間にグラフが変わると、まだ展開していない部分の探索にはその変更が反映される。
 * 読み取り時点の固定（スナップショット一貫性）は `GraphReader` 側の責務で、未提供。
 *
 * 状態を持つため同時に呼ばないこと。[nextPage] を続けて呼ぶと訪問順に残りを返す。
 */
class WalkSession internal constructor(
    private val query: GraphQuery,
    private val graphId: GraphId,
    private val start: KeyRef,
    private val options: TraversalOptions,
    private val edgeFilter: (suspend (Edge) -> Boolean)?,
    private val limit: Int?,
) {
    private val visited = HashSet<KeyRef>()
    private val queue = ArrayDeque<Pair<KeyRef, Int>>()
    private val discovered = ArrayDeque<VertexVisit>()
    private var started = false
    private var exhausted = false
    private var emitted = 0
    private var pending: VertexVisit? = null

    /**
     * 次の最大 [pageSize] 件を返す。
     * [WalkPage.next] は続きがあればこれまでに返した件数の位置する [WalkCursor]、無ければ null。
     */
    suspend fun nextPage(pageSize: Int): WalkPage {
        require(pageSize > 0) { "pageSize must be positive, but was $pageSize" }
        val visits = ArrayList<VertexVisit>(minOf(pageSize, 64))
        while (visits.size < pageSize && peekAvailable()) {
            val visit = checkNotNull(pending)
            pending = null
            emitted++
            visits.add(visit)
        }
        val hasMore = peekAvailable()
        return WalkPage(visits, if (hasMore) WalkCursor(emitted) else null)
    }

    /** 未返却の訪問が残っていれば [pending] に 1 件用意して true。 */
    private suspend fun peekAvailable(): Boolean {
        if (pending != null) return true
        if (exhausted) return false
        if (limit != null && emitted >= limit) {
            exhausted = true
            return false
        }
        pending = discover() ?: return false
        return true
    }

    /** BFS を進めて次の 1 件を発見する（[emitted] は増やさない）。 */
    private suspend fun discover(): VertexVisit? {
        if (!started) {
            started = true
            visited.add(start)
            queue.addLast(start to 0)
            discovered.addLast(VertexVisit(start, 0))
        }
        while (discovered.isEmpty()) {
            if (queue.isEmpty()) {
                exhausted = true
                return null
            }
            val (vertex, depth) = queue.removeFirst()
            val nextDepth = depth + 1
            if (options.maxDepth != null && nextDepth > options.maxDepth) {
                continue
            }
            for (edge in query.nextEdges(graphId, vertex, options, edgeFilter)) {
                val next = query.neighborOf(vertex, edge)
                if (visited.add(next)) {
                    queue.addLast(next to nextDepth)
                    discovered.addLast(VertexVisit(next, nextDepth))
                }
            }
        }
        return discovered.removeFirst()
    }
}
