package net.kigawa.fortis.raft

import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.raft.batch.BinaryReader
import net.kigawa.fortis.raft.batch.BinaryWriter
import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.EdgeId
import net.kigawa.fortis.graph.engine.GraphId

/**
 * Edge を KV レコードとして格納するための符号化。
 *
 * レコードの key は `graphId:i64(BE) | edgeId:i64(BE)` の 16 バイト固定、
 * value は Edge の内容（source / target / type / attributeKey / 任意で weight）。value は Merkle Storage の
 * Chunk に載るため、同一内容の Edge は Content Hash 単位で重複排除される。
 * weight は既定値 1 のとき省略する（従来の payload と同一バイト列になり、既存データと
 * 重複排除を共有できる）。復号時は末尾に 8 バイト残っていれば weight、無ければ 1 とする。
 * この符号化により、Graph の複製は `RaftCommand.Put` / `RaftCommand.Delete` として
 * ログに現れ、[MerkleGraphStateMachine] で適用される。
 */
object GraphEdgeRecordCodec {
    const val RECORD_KEY_LENGTH: Int = 16

    /** Edge レコードのキー（16 バイト固定）。 */
    fun recordKey(graphId: GraphId, edgeId: EdgeId): ByteArray {
        return BinaryWriter().apply {
            long(graphId.value)
            long(edgeId.value)
        }.toByteArray()
    }

    fun isEdgeRecord(key: ByteArray): Boolean = key.size == RECORD_KEY_LENGTH

    /** Edge の本体を符号化する。 */
    fun encodePayload(edge: Edge): ByteArray {
        val writer = BinaryWriter()
        writer.long(edge.source.namespaceId.value)
        writer.bytes(edge.source.key)
        writer.long(edge.target.namespaceId.value)
        writer.bytes(edge.target.key)
        writer.string(edge.type)
        val attributeKey = edge.attributeKey
        if (attributeKey == null) {
            writer.byte(0)
        } else {
            writer.byte(1)
            writer.long(attributeKey.namespaceId.value)
            writer.bytes(attributeKey.key)
        }
        if (edge.weight != Edge.DEFAULT_WEIGHT) {
            writer.long(edge.weight)
        }
        return writer.toByteArray()
    }

    /** Edge の本体を復号する。末尾まで消費しない場合は不正とする。 */
    fun decodePayload(value: ByteArray, graphId: GraphId, edgeId: EdgeId): Edge {
        val reader = BinaryReader(value)
        val source = KeyRef(NamespaceId(reader.long()), reader.bytes())
        val target = KeyRef(NamespaceId(reader.long()), reader.bytes())
        val type = reader.string()
        val attributeKey = when (reader.byte()) {
            0.toByte() -> null
            1.toByte() -> KeyRef(NamespaceId(reader.long()), reader.bytes())
            else -> throw IllegalArgumentException("Invalid attribute flag in edge payload")
        }
        val weight = if (reader.remaining > 0) {
            reader.long()
        } else {
            Edge.DEFAULT_WEIGHT
        }
        reader.requireEnd()
        return Edge(EdgeId(edgeId.value), graphId, source, target, type, attributeKey, weight)
    }

    /** Edge の upsert を [RaftCommand.Put] として表す。 */
    fun upsertCommand(edge: Edge): RaftCommand.Put =
        RaftCommand.Put(recordKey(edge.graphId, edge.id), encodePayload(edge))

    /** Edge の削除を [RaftCommand.Delete] として表す。 */
    fun removeCommand(graphId: GraphId, edgeId: EdgeId): RaftCommand.Delete =
        RaftCommand.Delete(recordKey(graphId, edgeId))

    internal fun decodeRecordKey(key: ByteArray): Pair<Long, Long> {
        require(key.size == RECORD_KEY_LENGTH) {
            "edge record key must be $RECORD_KEY_LENGTH bytes, but was ${key.size}"
        }
        val reader = BinaryReader(key)
        return reader.long() to reader.long()
    }
}
