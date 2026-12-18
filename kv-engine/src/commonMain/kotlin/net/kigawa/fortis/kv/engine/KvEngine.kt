package net.kigawa.fortis.kv.engine

import net.kigawa.fortis.storage.engine.gc.MerkleGc
import net.kigawa.fortis.storage.engine.gc.SweepableMerkleStore
import net.kigawa.fortis.storage.engine.merkle.MerkleHasher
import net.kigawa.fortis.storage.engine.merkle.MerkleNodeStore
import net.kigawa.fortis.storage.engine.merkle.MerkleReader
import net.kigawa.fortis.storage.engine.merkle.MerkleWriter
import net.kigawa.fortis.storage.engine.merkle.NodeHash
import net.kigawa.fortis.storage.engine.merkle.Sha256MerkleHasher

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
        val record = KvRecord(key, root, revision)
        records.put(record)
        return record
    }

    /**
     * レコードを削除する。Merkle ノードは削除しない（他のキーが共有している可能性があり、
     * 回収は Root からの到達可能性に基づく GC で行う）。レコードが無ければ false。
     */
    suspend fun delete(key: KeyRef): Boolean = records.delete(key)

    /**
     * Root から到達しないノードをすべて削除する。削除したハッシュを返す。
     *
     * 有効な Root は格納済みレコードのすべて（[KvRecordStore.allRoots]）で、共有ノードは残る。
     * Merkle ストアが [SweepableMerkleStore]（現状はメモリ実装）の場合のみ使える。
     */
    suspend fun gc(): Set<NodeHash> {
        val sweepable = merkle as? SweepableMerkleStore
            ?: throw IllegalStateException("merkle store does not support sweeping")
        return MerkleGc(sweepable).collect(records.allRoots())
    }
}
