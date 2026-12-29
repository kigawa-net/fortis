package net.kigawa.fortis.graph.engine

import net.kigawa.fortis.kv.engine.KeyRef

/**
 * 固定した Edge 集合から作る不変の [GraphReader]。
 *
 * [GraphEngine.snapshot] や `MerkleGraphStateMachine.snapshot` が返す。作成後に元の
 * ストアが更新されても影響を受けない。隣接（[outEdges] / [inEdges]）は渡された Edge 列の
 * 順で返す。同じ (graphId, edgeId) が重複した場合は最後の 1 件だけが [getEdge] で引ける。
 */
class GraphSnapshot(edges: Collection<Edge>) : GraphReader {
    private data class VertexKey(val graphId: Long, val vertex: KeyRef)

    private val byId = HashMap<Pair<Long, Long>, Edge>()
    private val bySource = HashMap<VertexKey, MutableList<Edge>>()
    private val byTarget = HashMap<VertexKey, MutableList<Edge>>()

    init {
        for (edge in edges) {
            byId[edge.graphId.value to edge.id.value] = edge
            bySource.getOrPut(VertexKey(edge.graphId.value, edge.source)) { ArrayList() }.add(edge)
            byTarget.getOrPut(VertexKey(edge.graphId.value, edge.target)) { ArrayList() }.add(edge)
        }
    }

    override suspend fun getEdge(graphId: GraphId, edgeId: EdgeId): Edge? =
        byId[graphId.value to edgeId.value]

    override suspend fun outEdges(graphId: GraphId, vertex: KeyRef): List<Edge> =
        bySource[VertexKey(graphId.value, vertex)]?.toList().orEmpty()

    override suspend fun inEdges(graphId: GraphId, vertex: KeyRef): List<Edge> =
        byTarget[VertexKey(graphId.value, vertex)]?.toList().orEmpty()
}
