package net.kigawa.fortis.graph.engine

import net.kigawa.fortis.kv.engine.KeyRef

/**
 * Graph Engine。KV の Key を頂点として、Key 間の有向関係を管理する。
 *
 * KV とは独立してデータを保持するため、KV の Value 作成・更新・削除は Graph に影響せず、
 * Edge の作成・削除も KV に影響しない。KV 削除時も Edge は維持される。
 * Vertex・Edge の属性データは KV 側に保存し、Edge はその参照（attributeKey）だけを持つため、
 * Value を読まずにグラフ探索ができる。
 */
class GraphEngine(
    private val edges: EdgeStore,
) : GraphReader, SnapshotGraphReader {
    /**
     * 現在の Edge 集合を写した不変の [GraphReader] を返す。
     * 以後の put / remove はスナップショットに反映されない。
     */
    override suspend fun snapshot(): GraphReader = GraphSnapshot(edges.allEdges())

    /** Edge を登録する（同じ ID への再 put は置き換え）。多重 Edge・自己ループを許可する。 */
    suspend fun putEdge(edge: Edge) {
        edges.put(edge)
    }

    /** Graph 内の Edge を取得する。存在しなければ null。 */
    override suspend fun getEdge(graphId: GraphId, id: EdgeId): Edge? = edges.get(graphId, id)

    /** Graph 内の Edge を削除する。存在しなければ false。KV の Key は削除しない。 */
    suspend fun removeEdge(graphId: GraphId, id: EdgeId): Boolean = edges.delete(graphId, id)

    /** [vertex] から出ていく Edge。 */
    override suspend fun outEdges(graphId: GraphId, vertex: KeyRef): List<Edge> = edges.outEdges(graphId, vertex)

    /** [vertex] に入ってくる Edge。 */
    override suspend fun inEdges(graphId: GraphId, vertex: KeyRef): List<Edge> = edges.inEdges(graphId, vertex)

    /**
     * [vertex] に隣接する頂点（出力先と入力元の集合）。
     * 自己ループの頂点は自分自身を含む。
     */
    suspend fun neighbors(graphId: GraphId, vertex: KeyRef): Set<KeyRef> {
        val result = LinkedHashSet<KeyRef>()
        for (edge in edges.outEdges(graphId, vertex)) {
            result.add(edge.target)
        }
        for (edge in edges.inEdges(graphId, vertex)) {
            result.add(edge.source)
        }
        return result
    }

    /** 指定した型の Edge。型ごとの探索（例: BFS の制約）に使う。 */
    suspend fun edgesByType(graphId: GraphId, type: String): List<Edge> = edges.edgesByType(graphId, type)
}
