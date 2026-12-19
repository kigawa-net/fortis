package net.kigawa.fortis.kv.engine

import net.kigawa.fortis.storage.engine.merkle.NodeHash

/**
 * KV レコード（Root 参照）の格納先。
 *
 * Value 本体は Merkle Storage にあり、ここでは Key → [KvRecord] の対応だけを管理する。
 * 物理化（Disk / Raft state machine への載せ替え）は今後の課題で、現状はメモリ実装を提供する。
 */
interface KvRecordStore {
    suspend fun get(key: KeyRef): KvRecord?

    suspend fun put(record: KvRecord)

    /** レコードを削除する。Merkle ノードは削除しない（GC は Root からの到達可能性で別途行う）。 */
    suspend fun delete(key: KeyRef): Boolean

    /** 格納済みレコードが参照する全 Root。到達可能性 GC の有効な Root 集合として使う。 */
    suspend fun allRoots(): Set<NodeHash>

    /** 格納済みレコードの全件。スナップショット・複製に使う。 */
    suspend fun allRecords(): List<KvRecord>

    /** 全レコードを消す。InstallSnapshot による状態置き換えに使う。 */
    suspend fun clear()
}

/**
 * メモリ上の [KvRecordStore] 実装。
 *
 * 単純な HashMap なので外部からの同時アクセスは想定していない。
 */
class MemoryKvRecordStore : KvRecordStore {
    private val records = HashMap<NamespaceKey, KvRecord>()

    override suspend fun get(key: KeyRef): KvRecord? = records[NamespaceKey(key)]

    override suspend fun put(record: KvRecord) {
        records[NamespaceKey(record.key)] = record
    }

    override suspend fun delete(key: KeyRef): Boolean {
        return records.remove(NamespaceKey(key)) != null
    }

    override suspend fun allRoots(): Set<NodeHash> {
        return records.values.mapTo(HashSet()) { it.root }
    }

    override suspend fun allRecords(): List<KvRecord> = records.values.toList()

    override suspend fun clear() {
        records.clear()
    }
}
