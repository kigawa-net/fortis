package net.kigawa.fortis.graph.engine

import net.kigawa.fortis.kv.engine.KeyRef

/**
 * Edge の格納先。
 *
 * KV とは独立したストアで、KV の Key 削除の影響を受けない（KV 削除時も Edge を維持する）。
 * 物理化（Disk / Raft state machine への載せ替え）は今後の課題で、現状はメモリ実装を提供する。
 */
interface EdgeStore {
    suspend fun put(edge: Edge)

    suspend fun get(graphId: GraphId, id: EdgeId): Edge?

    suspend fun delete(graphId: GraphId, id: EdgeId): Boolean

    /** [source] から出ていく Edge。 */
    suspend fun outEdges(graphId: GraphId, source: KeyRef): List<Edge>

    /** [target] に入ってくる Edge。 */
    suspend fun inEdges(graphId: GraphId, target: KeyRef): List<Edge>

    /** 指定した型の Edge。型ごとの探索に使う。 */
    suspend fun edgesByType(graphId: GraphId, type: String): List<Edge>

    /** 格納済みの全 Edge。[GraphEngine.snapshot] が固定ビューを作るのに使う。 */
    suspend fun allEdges(): List<Edge>
}

/**
 * メモリ上の [EdgeStore] 実装。
 *
 * 出力 / 入力 / 型ごとの索引を持ち、更新時は索引を整合させる。
 * 単純な HashMap なので外部からの同時アクセスは想定していない。
 */
class MemoryEdgeStore : EdgeStore {
    private data class EdgeKey(
        val graphId: Long,
        val id: Long,
    )

    private data class VertexKey(
        val graphId: Long,
        val vertex: KeyRef,
    )

    private data class TypeKey(
        val graphId: Long,
        val type: String,
    )

    private val edges = HashMap<EdgeKey, Edge>()
    private val bySource = HashMap<VertexKey, MutableSet<EdgeKey>>()
    private val byTarget = HashMap<VertexKey, MutableSet<EdgeKey>>()
    private val byType = HashMap<TypeKey, MutableSet<EdgeKey>>()

    override suspend fun put(edge: Edge) {
        val key = EdgeKey(edge.graphId.value, edge.id.value)
        // 同じ ID の置き換えでは、古い索引を先に外してから新しい索引を張る
        edges[key]?.let { old -> removeFromIndexes(key, old) }
        edges[key] = edge
        bySource.getOrPut(VertexKey(edge.graphId.value, edge.source)) { HashSet() }.add(key)
        byTarget.getOrPut(VertexKey(edge.graphId.value, edge.target)) { HashSet() }.add(key)
        byType.getOrPut(TypeKey(edge.graphId.value, edge.type)) { HashSet() }.add(key)
    }

    override suspend fun get(graphId: GraphId, id: EdgeId): Edge? {
        return edges[EdgeKey(graphId.value, id.value)]
    }

    override suspend fun delete(graphId: GraphId, id: EdgeId): Boolean {
        val key = EdgeKey(graphId.value, id.value)
        val edge = edges.remove(key) ?: return false
        removeFromIndexes(key, edge)
        return true
    }

    override suspend fun outEdges(graphId: GraphId, source: KeyRef): List<Edge> {
        return bySource[VertexKey(graphId.value, source)].orEmpty().mapNotNull { edges[it] }
    }

    override suspend fun inEdges(graphId: GraphId, target: KeyRef): List<Edge> {
        return byTarget[VertexKey(graphId.value, target)].orEmpty().mapNotNull { edges[it] }
    }

    override suspend fun allEdges(): List<Edge> = edges.values.toList()

    override suspend fun edgesByType(graphId: GraphId, type: String): List<Edge> {
        return byType[TypeKey(graphId.value, type)].orEmpty().mapNotNull { edges[it] }
    }

    private fun removeFromIndexes(key: EdgeKey, edge: Edge) {
        bySource[VertexKey(edge.graphId.value, edge.source)]?.remove(key)
        byTarget[VertexKey(edge.graphId.value, edge.target)]?.remove(key)
        byType[TypeKey(edge.graphId.value, edge.type)]?.remove(key)
    }
}
