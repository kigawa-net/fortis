package net.kigawa.fortis.raft

import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.KvRecord
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.raft.scan.ScanEntry
import net.kigawa.fortis.raft.sharding.KeyOrder
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.LocalKvReader

/**
 * 重複排除型 Merkle KV を Raft の状態機械として複製する（全体設計 §8）。
 *
 * [RaftCommand.Put] / [RaftCommand.Delete] を revision = Raft log index として [KvEngine] に適用する。
 * Value 本体は Merkle Storage に Content Hash で保持されるため、コマンド列が同じなら
 * 各レプリカのノード集合はハッシュ単位で一致する（ノードのバイト列をログで複製しない）。
 *
 * 提供する読み取りは最新値（[get] / [getRecord]）とスナップショット
 * （レコード + 到達ノード、[snapshotData] / [restoreSnapshot] / [installSnapshot]）。
 * MVCC の履歴読み取り・条件付き batch は含まない（[StorageEngineStateMachine] の範囲）。
 * 削除は tombstone（deleted = true + 削除時の revision）として記録する。
 *
 * versionless の [apply] は revision 0 として適用する。Raft からは [applyAt] 経由で呼ばれる。
 */
class MerkleKvStateMachine(
    internal val kv: KvEngine,
    private val namespace: NamespaceId = NamespaceId(0),
) : VersionedRaftStateMachine, LocalKvReader {

    override suspend fun apply(command: RaftCommand) = applyAt(command, 0)

    override suspend fun applyAt(command: RaftCommand, version: Long) {
        when (command) {
            is RaftCommand.Put -> kv.put(keyRef(command.key), command.value, version)
            is RaftCommand.Delete -> kv.delete(keyRef(command.key), version)
            is RaftCommand.ConditionalBatch -> throw IllegalStateException(
                "ConditionalBatch is not supported by MerkleKvStateMachine",
            )
        }
    }

    /** 最新値。線形化可能読み取り（`RaftRuntime.linearizableRead`）の中で呼ぶこと。 */
    override suspend fun get(key: ByteArray): ByteArray? = kv.readValue(keyRef(key))

    /**
     * [bounds] 内で [after] より大きいキーを、キー順に最大 [limit] 件返す。
     * tombstone は返さない。線形化可能読み取りの中で呼ぶこと。
     *
     * 全レコードをキー順に整列してから絞り込む（レコード台帳はキー順の索引を持たない）。
     */
    override suspend fun scanAfter(bounds: KeyRange, after: ByteArray?, limit: Int): List<ScanEntry> =
        kv.allRecords()
            .filter { !it.deleted && bounds.contains(it.key.key) }
            .filter { after == null || KeyOrder.compare(it.key.key, after) > 0 }
            .sortedWith(KeyRecordOrder)
            .take(limit)
            .mapNotNull { record ->
                val value = kv.readValue(record.key) ?: return@mapNotNull null
                ScanEntry(record.key.key, value, record.revision)
            }

    private object KeyRecordOrder : Comparator<KvRecord> {
        override fun compare(a: KvRecord, b: KvRecord): Int = KeyOrder.compare(a.key.key, b.key.key)
    }

    /**
     * 最新値とその revision（公開 API の GetWithRevision 用）。
     * tombstone / 不在は null。線形化可能読み取りの中で呼ぶこと。
     */
    suspend fun getWithRevision(key: ByteArray): StoredValue? {
        val record = kv.readRecord(keyRef(key)) ?: return null
        if (record.deleted) {
            return null
        }
        val value = kv.readValue(keyRef(key)) ?: return null
        return StoredValue(value, record.revision)
    }

    /**
     * Root 参照のレコード（Value 本体を読まない）。線形化可能読み取りの中で呼ぶこと。
     * グラフ探索など Value を必要としない処理に使う。削除済みキーは tombstone
     * （deleted = true、削除時の revision）を返す。
     */
    suspend fun getRecord(key: ByteArray): KvRecord? = kv.readRecord(keyRef(key))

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
    }

    /**
     * Raft の InstallSnapshot で状態を置き換える。適用と直列化して呼ぶこと。
     * 既存のレコードとノードはすべて失効し、取り込み後にノードを永続化する。
     */
    suspend fun installSnapshot(data: ByteArray) {
        val (records, nodes) = MerkleKvSnapshotCodec.decode(data)
        kv.clear()
        kv.importRecordsAndNodes(records, nodes)
        kv.flushMerkleNodes()
    }

    private fun keyRef(key: ByteArray): KeyRef = KeyRef(namespace, key)
}
