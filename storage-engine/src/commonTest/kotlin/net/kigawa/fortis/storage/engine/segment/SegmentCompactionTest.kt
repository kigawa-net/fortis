package net.kigawa.fortis.storage.engine.segment

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FsFileNotFoundException
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite
import net.kigawa.fortis.storage.engine.merkle.MerkleReader
import net.kigawa.fortis.storage.engine.merkle.MerkleWriter
import net.kigawa.fortis.storage.engine.merkle.NodeHash

class SegmentCompactionTest {
    private fun randomBytes(size: Int, seed: Int = 1): ByteArray {
        return ByteArray(size).also { Random(seed).nextBytes(it) }
    }

    private fun newSegmentFile(): FortisFile {
        return Fs.getPath("segment-compaction-test-${Random.nextLong()}.seg").toFile()
    }

    @Test
    fun compactRemovesUnreachableNodes() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            val writer = MerkleWriter(store)
            val dataA = randomBytes(4096, seed = 1) // 7 ノード
            val dataB = randomBytes(4096, seed = 2) // 7 ノード
            val rootA = writer.write(dataA)
            val rootB = writer.write(dataB)
            store.flush()
            assertEquals(14, store.entryCount())

            val removed = store.compact(setOf(rootA))

            assertEquals(7, removed)
            assertEquals(7, store.entryCount())
            assertTrue(dataA.contentEquals(MerkleReader(store).read(rootA)))
            // 参照が消えたノードは読めない
            assertNull(store.get(rootB))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun compactKeepsSharedNodes() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            val writer = MerkleWriter(store)
            val dataA = randomBytes(2048, seed = 10)
            val dataB = dataA.copyOfRange(0, 1024) + randomBytes(1024, seed = 11) // L0 共有
            val rootA = writer.write(dataA)
            val rootB = writer.write(dataB)
            store.flush()
            assertEquals(5, store.entryCount())

            // 両方有効なら 0（書き換えなし）
            assertEquals(0, store.compact(setOf(rootA, rootB)))
            assertEquals(5, store.entryCount())

            // B を失効 → B 専用 2 ノードだけが消え、共有 L0 は残る
            val removed = store.compact(setOf(rootA))
            assertEquals(2, removed)
            assertEquals(3, store.entryCount())
            assertTrue(dataA.contentEquals(MerkleReader(store).read(rootA)))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun compactFlushesPendingNodesFirst() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            val writer = MerkleWriter(store)
            val kept = randomBytes(2048, seed = 20)
            val swept = randomBytes(2048, seed = 21)
            val keptRoot = writer.write(kept)
            writer.write(swept) // 未フラッシュのまま

            // flush が先行し、到達可能ノードは新ファイルに引き継がれる
            val removed = store.compact(setOf(keptRoot))
            assertEquals(3, removed)
            assertEquals(3, store.entryCount())
            assertTrue(kept.contentEquals(MerkleReader(store).read(keptRoot)))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun leftoverTmpIsCleanedOnOpen() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            val data = randomBytes(1024, seed = 30)
            val root = MerkleWriter(store).write(data)
            store.flush()

            // compaction 中断を再現: 一時ファイルにゴミを残す
            val tmp = store.compactTmpFile()
            tmp.openWrite(isCreate = true) { output ->
                output.writeAppend(ByteArray(16) { 7 }, 0, 16)
                output.sync()
            }

            // 再オープンで leftover が掃除され、本体は無傷
            val reopened = SegmentMerkleNodeStore(file)
            reopened.open()
            assertEquals(1, reopened.entryCount())
            assertTrue(data.contentEquals(MerkleReader(reopened).read(root)))

            var tmpSize = -1L
            try {
                tmp.openRead { input -> tmpSize = input.size() }
            } catch (_: FsFileNotFoundException) {
                tmpSize = -1
            }
            assertEquals(-1L, tmpSize)
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun compactPreservesNodeOrderingForReopen() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            val writer = MerkleWriter(store)
            val dataA = randomBytes(4097, seed = 40)
            val dataB = randomBytes(4097, seed = 41)
            val rootA = writer.write(dataA)
            writer.write(dataB)
            store.flush()

            store.compact(setOf(rootA))

            // 置き換え後、再オープンしても索引が正しい
            val reopened = SegmentMerkleNodeStore(file)
            reopened.open()
            assertEquals(store.entryCount(), reopened.entryCount())
            assertTrue(dataA.contentEquals(MerkleReader(reopened).read(rootA)))

            // 追記もできる
            val extra = randomBytes(1024, seed = 42)
            val extraRoot = writer.write(extra)
            store.flush()
            val third = SegmentMerkleNodeStore(file)
            third.open()
            assertTrue(extra.contentEquals(MerkleReader(third).read(extraRoot)))
            assertNull(third.get(NodeHash(randomBytes(32, seed = 99))))
        } finally {
            file.deleteIfExists()
        }
    }
}
