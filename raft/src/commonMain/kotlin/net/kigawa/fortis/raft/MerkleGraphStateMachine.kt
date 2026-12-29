package net.kigawa.fortis.raft

import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.EdgeId
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.graph.engine.GraphReader
import net.kigawa.fortis.graph.engine.GraphSnapshot
import net.kigawa.fortis.graph.engine.SnapshotGraphReader
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.NamespaceId

/**
 * 重複排除型 Merkle KV の上に Edge を載せて Raft で複製する状態機械（全体設計 §4）。
 *
 * Edge は [GraphEdgeRecordCodec] により、専用名前空間の KV レコード
 * （key = graphId + edgeId の 16 バイト、value = Edge の内容）として格納される。
 * したがって [RaftCommand.Put] / [RaftCommand.Delete] がそのままログに現れ、
 * Value 本体は Content Hash で重複排除され、スナップショット・InstallSnapshot は
 * Merkle KV と同一の仕組みを使う。
 *
 * 出力 / 入力 / 型の索引はメモリ上に保持し、コマンド適用のたびに更新する。
 * 復元（[restoreSnapshot] / [installSnapshot]）ではレコードから索引を再構築する。
 * Graph のクエリ（[outEdges] など）は Value 本体を読まない。
 */
class MerkleGraphStateMachine(
    internal val kv: KvEngine,
    private val namespace: NamespaceId = NamespaceId(DEFAULT_GRAPH_NAMESPACE),
) : VersionedRaftStateMachine, GraphReader, SnapshotGraphReader {

    private data class RecordKey(
        val graphId: Long,
        val edgeId: Long,
    )

    private data class VertexKey(
        val graphId: Long,
        val vertex: KeyRef,
    )

    private data class TypeKey(
        val graphId: Long,
        val type: String,
    )

    private val byId = HashMap<RecordKey, Edge>()
    private val bySource = HashMap<VertexKey, MutableSet<RecordKey>>()
    private val byTarget = HashMap<VertexKey, MutableSet<RecordKey>>()
    private val byType = HashMap<TypeKey, MutableSet<RecordKey>>()

    override suspend fun apply(command: RaftCommand) = applyAt(command, 0)

    override suspend fun applyAt(command: RaftCommand, version: Long) {
        when (command) {
            is RaftCommand.Put -> applyRecord(command.key, command.value, version)
            is RaftCommand.Delete -> removeRecord(command.key, version)
            is RaftCommand.ConditionalBatch -> throw IllegalStateException(
                "ConditionalBatch is not supported by MerkleGraphStateMachine",
            )
        }
    }

    /** Edge を取得する（Value 本体を読まない）。線形化可能読み取りの中で呼ぶこと。 */
    override suspend fun getEdge(graphId: GraphId, edgeId: EdgeId): Edge? = byId[RecordKey(graphId.value, edgeId.value)]

    /** [vertex] から出ていく Edge。線形化可能読み取りの中で呼ぶこと。 */
    override suspend fun outEdges(graphId: GraphId, vertex: KeyRef): List<Edge> {
        return bySource[VertexKey(graphId.value, vertex)].orEmpty().mapNotNull { byId[it] }
    }

    /** [vertex] に入ってくる Edge。線形化可能読み取りの中で呼ぶこと。 */
    override suspend fun inEdges(graphId: GraphId, vertex: KeyRef): List<Edge> {
        return byTarget[VertexKey(graphId.value, vertex)].orEmpty().mapNotNull { byId[it] }
    }

    /** [vertex] に隣接する頂点の集合（出力先 + 入力元）。線形化可能読み取りの中で呼ぶこと。 */
    suspend fun neighbors(graphId: GraphId, vertex: KeyRef): Set<KeyRef> {
        val result = LinkedHashSet<KeyRef>()
        for (edge in outEdges(graphId, vertex)) {
            result.add(edge.target)
        }
        for (edge in inEdges(graphId, vertex)) {
            result.add(edge.source)
        }
        return result
    }

    /** 指定した型の Edge。線形化可能読み取りの中で呼ぶこと。 */
    suspend fun edgesByType(graphId: GraphId, type: String): List<Edge> {
        return byType[TypeKey(graphId.value, type)].orEmpty().mapNotNull { byId[it] }
    }

    /** 格納済みの全 Edge。テストや検査に使う。 */
    suspend fun edges(): List<Edge> = byId.values.toList()

    /**
     * 現在の Edge 集合を写した不変の [GraphReader] を返す。線形化可能読み取りの中で呼ぶこと。
     * 以後の複製コマンド適用はスナップショットに反映されない。
     */
    override suspend fun snapshot(): GraphReader = GraphSnapshot(byId.values.toList())

    /** レコードと到達ノードをエンコードしたスナップショット。線形化可能読み取りの中で取得すること。 */
    suspend fun snapshotData(): ByteArray {
        val (records, nodes) = kv.exportRecordsAndNodes()
        return MerkleKvSnapshotCodec.encode(records, nodes)
    }

    /** [snapshotData] の内容を空の状態機械へ復元する。途中失敗時は状態機械を破棄すること。 */
    suspend fun restoreSnapshot(data: ByteArray) {
        check(kv.isEmpty()) { "Snapshot restore target must be empty" }
        val (records, nodes) = MerkleKvSnapshotCodec.decode(data)
        kv.importRecordsAndNodes(records, nodes)
        rebuildIndexes()
    }

    /** Raft の InstallSnapshot で状態を置き換える。適用と直列化して呼ぶこと。 */
    suspend fun installSnapshot(data: ByteArray) {
        val (records, nodes) = MerkleKvSnapshotCodec.decode(data)
        kv.clear()
        kv.importRecordsAndNodes(records, nodes)
        kv.flushMerkleNodes()
        rebuildIndexes()
    }

    private suspend fun applyRecord(key: ByteArray, value: ByteArray, version: Long) {
        val (graphIdValue, edgeIdValue) = decodeKey(key)
        val edge = GraphEdgeRecordCodec.decodePayload(value, GraphId(graphIdValue), EdgeId(edgeIdValue))
        indexUpsert(RecordKey(graphIdValue, edgeIdValue), edge)
        kv.put(KeyRef(namespace, key), value, version)
    }

    private suspend fun removeRecord(key: ByteArray, version: Long) {
        val (graphIdValue, edgeIdValue) = decodeKey(key)
        val recordKey = RecordKey(graphIdValue, edgeIdValue)
        byId.remove(recordKey)?.let { old -> removeFromIndexes(recordKey, old) }
        kv.delete(KeyRef(namespace, key), version)
    }

    private suspend fun rebuildIndexes() {
        byId.clear()
        bySource.clear()
        byTarget.clear()
        byType.clear()
        for (record in kv.allRecords()) {
            // tombstone になった Edge は索引から消えたままにする
            if (record.deleted) {
                continue
            }
            val value = kv.readValue(record.key)
                ?: throw IllegalStateException("edge record ${record.key} has no value while rebuilding indexes")
            val (graphIdValue, edgeIdValue) = decodeKey(record.key.key)
            val edge = GraphEdgeRecordCodec.decodePayload(value, GraphId(graphIdValue), EdgeId(edgeIdValue))
            indexUpsert(RecordKey(graphIdValue, edgeIdValue), edge)
        }
    }

    private fun indexUpsert(recordKey: RecordKey, edge: Edge) {
        byId.remove(recordKey)?.let { old -> removeFromIndexes(recordKey, old) }
        byId[recordKey] = edge
        bySource.getOrPut(VertexKey(edge.graphId.value, edge.source)) { HashSet() }.add(recordKey)
        byTarget.getOrPut(VertexKey(edge.graphId.value, edge.target)) { HashSet() }.add(recordKey)
        byType.getOrPut(TypeKey(edge.graphId.value, edge.type)) { HashSet() }.add(recordKey)
    }

    private fun removeFromIndexes(recordKey: RecordKey, edge: Edge) {
        bySource[VertexKey(edge.graphId.value, edge.source)]?.remove(recordKey)
        byTarget[VertexKey(edge.graphId.value, edge.target)]?.remove(recordKey)
        byType[TypeKey(edge.graphId.value, edge.type)]?.remove(recordKey)
    }

    private fun decodeKey(key: ByteArray): Pair<Long, Long> =
        GraphEdgeRecordCodec.decodeRecordKey(key)

    companion object {
        /** 既定の Graph 用名前空間（暫定。namespace の割り当ては全体設計の未決定事項）。 */
        const val DEFAULT_GRAPH_NAMESPACE: Long = -1L
    }
}
