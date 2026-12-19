package net.kigawa.fortis.kv.engine

import net.kigawa.fortis.storage.engine.gc.MerkleGc
import net.kigawa.fortis.storage.engine.gc.SweepableMerkleStore
import net.kigawa.fortis.storage.engine.merkle.BranchNode
import net.kigawa.fortis.storage.engine.merkle.FlushableMerkleStore
import net.kigawa.fortis.storage.engine.merkle.LeafNode
import net.kigawa.fortis.storage.engine.merkle.MerkleHasher
import net.kigawa.fortis.storage.engine.merkle.MerkleNodeStore
import net.kigawa.fortis.storage.engine.merkle.MerkleReader
import net.kigawa.fortis.storage.engine.merkle.MerkleWriter
import net.kigawa.fortis.storage.engine.merkle.NodeHash
import net.kigawa.fortis.storage.engine.merkle.Sha256MerkleHasher
import net.kigawa.fortis.storage.engine.merkle.StorageNode

/**
 * KV Engine。Key と Value を管理し、Value 本体は Merkle Storage に保持する。
 *
 * 同じ Value は同じ Root を共有する（重複排除）。レコード（Root 参照）と Value 本体は
 * 独立して読めるため、Value を読まずにキー単位の処理ができる。
 *
 * 書き込みは「Merkle ノードの格納 → レコード（Root 参照）の確定」の順で行う
 * （全体設計 §8 の Root 参照確定の規律）。
 * revision の発行と単調性は呼び出し側（Raft / MVCC 層）が担う。
 */
class KvEngine(
    private val records: KvRecordStore,
    private val merkle: MerkleNodeStore,
    private val hasher: MerkleHasher = Sha256MerkleHasher(),
) {
    private val writer = MerkleWriter(merkle, hasher)
    private val reader = MerkleReader(merkle, hasher)

    /**
     * Value 本体を読まずにレコード（Root 参照・revision）だけを返す。
     * キーが存在しなければ null。グラフ探索などレコード単位の処理で使う。
     */
    suspend fun readRecord(key: KeyRef): KvRecord? = records.get(key)

    /**
     * Value 本体を返す。キーが存在しなければ null。
     * 読み出しのたびに Merkle ノードのハッシュ検証が行われる（破損検知）。
     */
    suspend fun readValue(key: KeyRef): ByteArray? {
        val record = records.get(key) ?: return null
        if (record.deleted) {
            return null
        }
        return reader.read(record.root)
    }

    /**
     * Value を Merkle Storage に書き込み、その Root への参照をレコードとして確定する。
     *
     * 同じ内容の Value は同じ Root になり、ノードが共有される。既存レコードの Root は
     * 上書きされず（ノードはイミュータブル）、古い revision の Root も読み続けられる。
     */
    suspend fun put(key: KeyRef, value: ByteArray, revision: Long): KvRecord {
        require(revision >= 0) { "revision must not be negative, but was $revision" }
        val root = writer.write(value)
        val record = KvRecord(key, root, revision, deleted = false)
        records.put(record)
        return record
    }

    /**
     * キーを削除し、tombstone（deleted = true のレコード）を記録する。
     *
     * 削除後もレコードは残るため、[readRecord] で削除の事実と revision を確認できる
     * （履歴読み取り・競合検出の前提）。生存レコードがなかった場合も tombstone を記録し、
     * false を返す。Merkle ノードは削除しない（他のキーが共有している可能性があり、
     * 回収は Root からの到達可能性に基づく GC で行う。tombstone の root は追跡しない）。
     */
    suspend fun delete(key: KeyRef, revision: Long): Boolean {
        require(revision >= 0) { "revision must not be negative, but was $revision" }
        val existing = records.get(key)
        val wasLive = existing != null && !existing.deleted
        val marker = hasher.hashLeaf(ByteArray(0))
        records.put(KvRecord(key, marker, revision, deleted = true))
        return wasLive
    }

    /**
     * Root から到達しないノードをすべて削除する。削除したハッシュを返す。
     *
     * 有効な Root は格納済みレコードのすべて（[KvRecordStore.allRoots]）で、共有ノードは残る。
     * Merkle ストアが [SweepableMerkleStore]（現状はメモリ実装）の場合のみ使える。
     */
    suspend fun gc(): Set<NodeHash> {
        val sweepable = merkle as? SweepableMerkleStore
            ?: throw IllegalStateException("merkle store does not support sweeping")
        // tombstone はデータを参照しないため、その root は追跡しない（削除値のノードを回収する）
        val liveRoots = records.allRecords().filterNot { it.deleted }.mapTo(HashSet()) { it.root }
        return MerkleGc(sweepable).collect(liveRoots)
    }

    /** レコードが 1 件もなければ true（スナップショット復元前の状態確認に使う）。 */
    suspend fun isEmpty(): Boolean = records.allRecords().isEmpty()

    /** 格納済みレコードの全件（スナップショットからの索引再構築などに使う）。 */
    suspend fun allRecords(): List<KvRecord> = records.allRecords()

    /**
     * 全レコードと Merkle ノードを消す。InstallSnapshot による状態置き換えに使う。
     * 呼び出し側は適用と直列化すること。
     */
    suspend fun clear() {
        records.clear()
        merkle.clear()
    }

    /** Merkle ノードの未永続分を書き出す（対応ストアのみ。メモリ実装では何もしない）。 */
    suspend fun flushMerkleNodes() {
        (merkle as? FlushableMerkleStore)?.flush()
    }

    /**
     * 全レコードと、各 Root から到達する Merkle ノード（重複排除済み）を返す。
     * スナップショット・複製に使う。到達経路上のノードが欠落している場合は例外。
     */
    suspend fun exportRecordsAndNodes(): Pair<List<KvRecord>, List<Pair<NodeHash, StorageNode>>> {
        val allRecords = records.allRecords()
        val nodes = LinkedHashMap<NodeHash, StorageNode>()
        val queue = ArrayDeque<NodeHash>()
        for (record in allRecords) {
            // tombstone はデータを参照しない（root はマーカー）ため、ノードを辿らない
            if (!record.deleted) {
                queue.addLast(record.root)
            }
        }
        while (queue.isNotEmpty()) {
            val hash = queue.removeFirst()
            if (nodes.containsKey(hash)) {
                continue
            }
            val node = merkle.get(hash)
                ?: throw IllegalStateException("merkle node $hash is missing while exporting snapshot")
            nodes[hash] = node
            if (node is BranchNode) {
                queue.addLast(node.left)
                queue.addLast(node.right)
            }
        }
        return allRecords to nodes.entries.map { it.key to it.value }
    }

    /**
     * [importRecordsAndNodes] で取り込んだノードは内容ハッシュを検証してから格納する。
     * レコードはノードの後に確定する（Root 参照確定の規律）。
     */
    suspend fun importRecordsAndNodes(
        records: List<KvRecord>,
        nodes: List<Pair<NodeHash, StorageNode>>,
    ) {
        for ((hash, node) in nodes) {
            val expected = when (node) {
                is LeafNode -> hasher.hashLeaf(node.data)
                is BranchNode -> hasher.hashBranch(node.left, node.right, node.size)
            }
            if (expected != hash) {
                throw IllegalArgumentException("merkle node content hash mismatch at $hash")
            }
            merkle.put(hash, node)
        }
        for (record in records) {
            this.records.put(record)
        }
    }
}
