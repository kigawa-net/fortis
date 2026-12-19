package net.kigawa.fortis.kv.engine

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.storage.engine.merkle.LeafNode
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore
import net.kigawa.fortis.storage.engine.merkle.MerkleNodeNotFoundException
import net.kigawa.fortis.storage.engine.merkle.MerkleReader
import net.kigawa.fortis.storage.engine.segment.SegmentMerkleNodeStore

class KvEngineTest {
    private fun randomBytes(size: Int, seed: Int = 1): ByteArray {
        return ByteArray(size).also { Random(seed).nextBytes(it) }
    }

    private fun key(name: String, namespace: Long = 1L): KeyRef {
        return KeyRef(NamespaceId(namespace), name.encodeToByteArray())
    }

    private fun engine(): Pair<KvEngine, MemoryMerkleNodeStore> {
        val merkle = MemoryMerkleNodeStore()
        return KvEngine(MemoryKvRecordStore(), merkle) to merkle
    }

    @Test
    fun putThenReadRecordAndValue() = runTest {
        val (kv, _) = engine()
        val data = randomBytes(2048)
        val record = kv.put(key("a"), data, revision = 5)

        assertEquals(5L, record.revision)
        assertEquals(record, kv.readRecord(key("a")))
        assertTrue(data.contentEquals(kv.readValue(key("a"))))
    }

    @Test
    fun sameValueSharesRootAcrossKeys() = runTest {
        val (kv, merkle) = engine()
        val data = randomBytes(2048, seed = 10)
        val recordA = kv.put(key("a"), data, revision = 1)
        val recordC = kv.put(key("c"), data, revision = 2)

        // 同じ Value は同じ Root を共有する（Key A → Root X、Key C → Root X）
        assertEquals(recordA.root, recordC.root)
        // Leaf 2 + Branch 1 のみで、キーが増えてもノードは増えない
        assertEquals(3, merkle.nodes.size)
    }

    @Test
    fun differentValueGivesDifferentRoot() = runTest {
        val (kv, merkle) = engine()
        val recordA = kv.put(key("a"), randomBytes(2048, seed = 20), revision = 1)
        val recordB = kv.put(key("b"), randomBytes(2048, seed = 21), revision = 1)

        assertTrue(recordA.root != recordB.root)
        assertEquals(6, merkle.nodes.size)
    }

    @Test
    fun recordReadableWithoutValueNodes() = runTest {
        val (kv, merkle) = engine()
        kv.put(key("a"), randomBytes(2048, seed = 30), revision = 1)

        // Value 本体のノードを失っても、レコード（Root 参照）は読める（グラフ探索の前提）
        merkle.nodes.clear()
        val record = assertIs<KvRecord>(kv.readRecord(key("a")))
        assertEquals(1L, record.revision)
        assertFailsWith<MerkleNodeNotFoundException> { kv.readValue(key("a")) }
    }

    @Test
    fun deleteRecordsTombstoneAndKeepsMerkleNodes() = runTest {
        val (kv, merkle) = engine()
        val data = randomBytes(1024, seed = 40)
        val record = kv.put(key("a"), data, revision = 1)

        assertEquals(true, kv.delete(key("a"), revision = 2))
        // tombstone が残り、削除の事実と revision を確認できる
        val tombstone = kv.readRecord(key("a"))!!
        assertTrue(tombstone.deleted)
        assertEquals(2L, tombstone.revision)
        assertNull(kv.readValue(key("a")))

        // ノードは残り、Root 経由でまだ読める（GC は到達可能性で別途行う）
        assertTrue(data.contentEquals(MerkleReader(merkle).read(record.root)))
        // 生存レコードが無いので 2 回目は false。tombstone の revision は更新される
        assertEquals(false, kv.delete(key("a"), revision = 3))
        assertEquals(3L, kv.readRecord(key("a"))!!.revision)
    }

    @Test
    fun emptyValueRoundtrip() = runTest {
        val (kv, _) = engine()
        val record = kv.put(key("empty"), ByteArray(0), revision = 1)

        assertTrue(kv.readValue(key("empty"))!!.isEmpty())
        assertEquals(record.root, kv.put(key("empty2"), ByteArray(0), revision = 1).root)
    }

    @Test
    fun namespaceIsolatesSameKeyBytes() = runTest {
        val (kv, _) = engine()
        val data1 = randomBytes(16, seed = 50)
        val data2 = randomBytes(16, seed = 51)
        kv.put(key("a", namespace = 1L), data1, revision = 1)
        kv.put(key("a", namespace = 2L), data2, revision = 1)

        assertTrue(data1.contentEquals(kv.readValue(key("a", namespace = 1L))))
        assertTrue(data2.contentEquals(kv.readValue(key("a", namespace = 2L))))
    }

    @Test
    fun revisionIsRecordedByCaller() = runTest {
        val (kv, _) = engine()
        kv.put(key("a"), randomBytes(8, seed = 60), revision = 5)
        val updated = kv.put(key("a"), randomBytes(8, seed = 61), revision = 7)

        assertEquals(7L, kv.readRecord(key("a"))!!.revision)
        assertEquals(updated.root, kv.readRecord(key("a"))!!.root)
        assertFailsWith<IllegalArgumentException> { kv.put(key("b"), ByteArray(0), revision = -1) }
    }

    @Test
    fun gcRemovesNodesOfDeletedKeysButKeepsSharedOnes() = runTest {
        val (kv, merkle) = engine()
        val dataA = randomBytes(2048, seed = 70) // L0 + L1 + Branch
        val dataB = dataA.copyOfRange(0, 1024) + randomBytes(1024, seed = 71) // L0 を共有
        kv.put(key("a"), dataA, revision = 1)
        kv.put(key("b"), dataB, revision = 2)
        assertEquals(5, merkle.nodes.size)

        // b を削除して gc → b 専用ノードが消え、共有 L0 と a のノードは残る
        // （tombstone はデータを参照しないため、削除値のノードは回収される）
        kv.delete(key("b"), revision = 3)
        kv.gc()
        assertEquals(3, merkle.nodes.size)
        assertTrue(dataA.contentEquals(kv.readValue(key("a"))))

        // a も削除して gc → 残ったノードも消える
        kv.delete(key("a"), revision = 4)
        kv.gc()
        assertTrue(merkle.nodes.isEmpty())
    }

    @Test
    fun gcKeepsNodesReferencedByOtherKeys() = runTest {
        val (kv, merkle) = engine()
        val data = randomBytes(2048, seed = 80)
        kv.put(key("a"), data, revision = 1)
        kv.put(key("b"), data, revision = 1)
        assertEquals(3, merkle.nodes.size)

        // 同じ Value を参照するキーが 1 つでも残ればノードは全部残る
        kv.delete(key("a"), revision = 2)
        kv.gc()
        assertEquals(3, merkle.nodes.size)
        assertTrue(data.contentEquals(kv.readValue(key("b"))))
    }

    @Test
    fun deleteOnAbsentKeyStillRecordsTombstone() = runTest {
        val (kv, merkle) = engine()

        assertEquals(false, kv.delete(key("ghost"), revision = 5))
        val tombstone = kv.readRecord(key("ghost"))!!
        assertTrue(tombstone.deleted)
        assertEquals(5L, tombstone.revision)
        assertNull(kv.readValue(key("ghost")))
        // マーカー root（空 Leaf）以外のノードは増えない
        assertTrue(merkle.nodes.isEmpty() || merkle.nodes.size <= 1)
    }

    @Test
    fun putAfterDeleteRevivesKey() = runTest {
        val (kv, _) = engine()
        kv.put(key("a"), randomBytes(16, seed = 130), revision = 1)
        kv.delete(key("a"), revision = 2)

        val revived = kv.put(key("a"), randomBytes(16, seed = 131), revision = 3)
        assertTrue(!revived.deleted)
        assertEquals(3L, kv.readRecord(key("a"))!!.revision)
        assertTrue(kv.readValue(key("a")) != null)
    }

    @Test
    fun exportImportPreservesTombstones() = runTest {
        val (kv, _) = engine()
        kv.put(key("a"), randomBytes(16, seed = 140), revision = 1)
        kv.put(key("gone"), randomBytes(16, seed = 141), revision = 2)
        kv.delete(key("gone"), revision = 3)
        val (records, nodes) = kv.exportRecordsAndNodes()
        assertEquals(2, records.size)
        assertTrue(records.single { it.key.key.decodeToString() == "gone" }.deleted)

        val (restored, _) = engine()
        restored.importRecordsAndNodes(records, nodes)
        val restoredTombstone = restored.readRecord(key("gone"))!!
        assertTrue(restoredTombstone.deleted)
        assertEquals(3L, restoredTombstone.revision)
        assertNull(restored.readValue(key("gone")))
        // tombstone の root はマーカーなので、到達ノードは生存分だけ
        assertEquals(1, nodes.size)
    }

    @Test
    fun exportImportRoundtrip() = runTest {
        val (kv, _) = engine()
        val shared = randomBytes(2048, seed = 90)
        kv.put(key("a"), shared, revision = 1)
        kv.put(key("b"), shared, revision = 2)
        kv.put(key("c"), randomBytes(1024, seed = 91), revision = 3)
        val (records, nodes) = kv.exportRecordsAndNodes()
        assertEquals(3, records.size)
        // A/B 共有 3 ノード + C の Leaf 1 ノード
        assertEquals(4, nodes.size)

        val (restored, restoredMerkle) = engine()
        restored.importRecordsAndNodes(records, nodes)
        assertEquals(4, restoredMerkle.nodes.size)
        assertTrue(shared.contentEquals(restored.readValue(key("a"))))
        assertTrue(shared.contentEquals(restored.readValue(key("b"))))
        assertEquals(2L, restored.readRecord(key("b"))!!.revision)
    }

    @Test
    fun exportFailsWhenNodeMissing() = runTest {
        val (kv, merkle) = engine()
        kv.put(key("a"), randomBytes(1024, seed = 100), revision = 1)
        merkle.nodes.clear()

        assertFailsWith<IllegalStateException> { kv.exportRecordsAndNodes() }
    }

    @Test
    fun importRejectsCorruptNode() = runTest {
        val (kv, _) = engine()
        kv.put(key("a"), randomBytes(1024, seed = 110), revision = 1)
        val (records, nodes) = kv.exportRecordsAndNodes()
        val corrupted = nodes.map { (hash, node) ->
            if (node is LeafNode) hash to LeafNode(byteArrayOf(9)) else hash to node
        }

        val (restored, _) = engine()
        assertFailsWith<IllegalArgumentException> {
            restored.importRecordsAndNodes(records, corrupted)
        }
    }

    @Test
    fun segmentBackedEngineSurvivesClearAndFlush() = runTest {
        val file = Fs.getPath("kv-engine-segment-test-${Random.nextLong()}.seg").toFile()
        try {
            val merkle = SegmentMerkleNodeStore(file)
            merkle.open()
            val kv = KvEngine(MemoryKvRecordStore(), merkle)
            val data = randomBytes(2048, seed = 120)
            val record = kv.put(key("a"), data, revision = 1)
            kv.flushMerkleNodes()
            assertEquals(3, merkle.entryCount())

            // InstallSnapshot 相当の状態置き換え
            kv.clear()
            assertTrue(kv.isEmpty())
            assertEquals(0, merkle.entryCount())

            // 置き換え後の書き込みは flush で永続化される
            kv.put(key("b"), data, revision = 2)
            kv.flushMerkleNodes()

            val reopened = SegmentMerkleNodeStore(file)
            reopened.open()
            assertEquals(3, reopened.entryCount())
            assertTrue(reopened.get(record.root) != null)
        } finally {
            file.deleteIfExists()
        }
    }
}
