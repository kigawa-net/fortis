package net.kigawa.fortis.storage.engine.segment

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite
import net.kigawa.fortis.storage.engine.merkle.BranchNode
import net.kigawa.fortis.storage.engine.merkle.LeafNode
import net.kigawa.fortis.storage.engine.merkle.NodeHash
import net.kigawa.fortis.storage.engine.merkle.Sha256MerkleHasher
import net.kigawa.fortis.storage.engine.merkle.MerkleReader
import net.kigawa.fortis.storage.engine.merkle.MerkleWriter

class SegmentMerkleNodeStoreTest {
    private val hasher = Sha256MerkleHasher()

    private fun randomBytes(size: Int, seed: Int = 1): ByteArray {
        return ByteArray(size).also { Random(seed).nextBytes(it) }
    }

    private fun newSegmentFile(): FortisFile {
        return Fs.getPath("segment-test-${Random.nextLong()}.seg").toFile()
    }

    private suspend fun readAllBytes(file: FortisFile): ByteArray {
        var bytes = ByteArray(0)
        file.openRead { input ->
            bytes = ByteArray(input.size().toInt())
            val read = input.readAt(0L, bytes, 0, bytes.size)
            check(read == bytes.size) { "short read: $read of ${bytes.size}" }
        }
        return bytes
    }

    private suspend fun overwriteBytes(file: FortisFile, bytes: ByteArray) {
        file.openWrite(isCreate = true) { output ->
            output.truncate(0)
            output.writeAt(0L, bytes, 0, bytes.size)
            output.sync()
        }
    }

    @Test
    fun crc32KnownVector() {
        assertEquals(0xCBF43926u.toInt(), Crc32.value("123456789".encodeToByteArray(), 0, 9))
    }

    @Test
    fun putThenGetRoundtrip() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file, flushThresholdBytes = Int.MAX_VALUE)
            store.open()
            val leaf = LeafNode(randomBytes(100, seed = 1))
            val fullLeaf = LeafNode(randomBytes(1024, seed = 2))
            val branch = BranchNode(hasher.hashLeaf(leaf.data), hasher.hashLeaf(fullLeaf.data), 1124L)
            val leafHash = hasher.hashLeaf(leaf.data)
            val fullLeafHash = hasher.hashLeaf(fullLeaf.data)
            val branchHash = hasher.hashBranch(branch.left, branch.right, branch.size)
            store.put(leafHash, leaf)
            store.put(fullLeafHash, fullLeaf)
            store.put(branchHash, branch)

            assertEquals(leaf, store.get(leafHash))
            assertEquals(fullLeaf, store.get(fullLeafHash))
            assertEquals(branch, store.get(branchHash))
            assertEquals(3, store.entryCount())
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun dedupDoesNotDuplicateEntries() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file, flushThresholdBytes = Int.MAX_VALUE)
            store.open()
            val leaf = LeafNode(randomBytes(64, seed = 3))
            val hash = hasher.hashLeaf(leaf.data)
            store.put(hash, leaf)
            store.put(hash, LeafNode(randomBytes(64, seed = 4))) // 同一ハッシュへの再 put は無視

            assertEquals(1, store.entryCount())
            assertEquals(leaf, store.get(hash))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun pendingReadableBeforeFlush() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file, flushThresholdBytes = Int.MAX_VALUE)
            store.open()
            val leaf = LeafNode(randomBytes(64, seed = 5))
            val hash = hasher.hashLeaf(leaf.data)
            store.put(hash, leaf)

            assertEquals(leaf, store.get(hash))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun flushPersistsAndReopenRestoresIndex() = runTest {
        val file = newSegmentFile()
        try {
            val first = SegmentMerkleNodeStore(file)
            first.open()
            val leaf = LeafNode(randomBytes(256, seed = 6))
            val fullLeaf = LeafNode(randomBytes(1024, seed = 7))
            val branch = BranchNode(hasher.hashLeaf(leaf.data), hasher.hashLeaf(fullLeaf.data), 1280L)
            val hashes = listOf(
                hasher.hashLeaf(leaf.data),
                hasher.hashLeaf(fullLeaf.data),
                hasher.hashBranch(branch.left, branch.right, branch.size),
            )
            first.put(hashes[0], leaf)
            first.put(hashes[1], fullLeaf)
            first.put(hashes[2], branch)
            first.flush()

            val second = SegmentMerkleNodeStore(file)
            second.open()
            assertEquals(3, second.entryCount())
            assertEquals(leaf, second.get(hashes[0]))
            assertEquals(fullLeaf, second.get(hashes[1]))
            assertEquals(branch, second.get(hashes[2]))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun putFlushesWhenThresholdExceeded() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file, flushThresholdBytes = 1)
            store.open()
            val leaf = LeafNode(randomBytes(64, seed = 8))
            val hash = hasher.hashLeaf(leaf.data)
            store.put(hash, leaf)

            // 閾値超過で自動 flush 済み。再オープンしてファイルから読める
            val reopened = SegmentMerkleNodeStore(file)
            reopened.open()
            assertEquals(1, reopened.entryCount())
            assertEquals(leaf, reopened.get(hash))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun tornTailIsTruncatedOnReopen() = runTest {
        val file = newSegmentFile()
        try {
            val first = SegmentMerkleNodeStore(file)
            first.open()
            val leaf1 = LeafNode(randomBytes(64, seed = 9))
            val leaf2 = LeafNode(randomBytes(64, seed = 10))
            val hash1 = hasher.hashLeaf(leaf1.data)
            val hash2 = hasher.hashLeaf(leaf2.data)
            first.put(hash1, leaf1)
            first.put(hash2, leaf2)
            first.flush()

            // クラッシュ時の部分書き込みを再現: 完全なエントリの先頭 7 バイトだけ追記する
            val torn = SegmentFormat.serialize(hasher.hashLeaf(randomBytes(64, seed = 11)), LeafNode(randomBytes(64, seed = 11)))
            file.openWrite(isCreate = true) { output ->
                output.writeAppend(torn, 0, 7)
                output.sync()
            }

            val second = SegmentMerkleNodeStore(file)
            second.open()
            assertEquals(2, second.entryCount())
            assertEquals(leaf1, second.get(hash1))
            assertEquals(leaf2, second.get(hash2))

            // 切り捨て後も追記できる
            val leaf3 = LeafNode(randomBytes(64, seed = 12))
            val hash3 = hasher.hashLeaf(leaf3.data)
            second.put(hash3, leaf3)
            second.flush()
            val third = SegmentMerkleNodeStore(file)
            third.open()
            assertEquals(3, third.entryCount())
            assertEquals(leaf3, third.get(hash3))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun midFileCorruptionIsDetected() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            val leaves = List(3) { LeafNode(randomBytes(64, seed = 20 + it)) }
            for (leaf in leaves) {
                store.put(hasher.hashLeaf(leaf.data), leaf)
            }
            store.flush()

            // 先頭エントリ（tail ではない）のペイロードを 1 ビット壊す
            val bytes = readAllBytes(file)
            val corruptionOffset = SegmentFormat.HEADER_LENGTH + 10
            bytes[corruptionOffset] = (bytes[corruptionOffset].toInt() xor 0x01).toByte()
            overwriteBytes(file, bytes)

            val reopened = SegmentMerkleNodeStore(file)
            assertFailsWith<SegmentCorruptionException> { reopened.open() }
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun badMagicIsDetected() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            store.put(hasher.hashLeaf(randomBytes(8, seed = 30)), LeafNode(randomBytes(8, seed = 30)))
            store.flush()

            val bytes = readAllBytes(file)
            bytes[2] = (bytes[2].toInt() xor 0x01).toByte()
            overwriteBytes(file, bytes)

            assertFailsWith<SegmentCorruptionException> { SegmentMerkleNodeStore(file).open() }
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun getUnknownHashReturnsNull() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            assertNull(store.get(NodeHash(randomBytes(32, seed = 40))))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun clearTruncatesFileToHeader() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file)
            store.open()
            val leaf = LeafNode(randomBytes(64, seed = 60))
            store.put(hasher.hashLeaf(leaf.data), leaf)
            store.flush()
            assertEquals(1, store.entryCount())

            store.clear()
            assertEquals(0, store.entryCount())
            assertNull(store.get(hasher.hashLeaf(leaf.data)))

            // clear 後も追記できる
            val leaf2 = LeafNode(randomBytes(64, seed = 61))
            store.put(hasher.hashLeaf(leaf2.data), leaf2)
            store.flush()

            val reopened = SegmentMerkleNodeStore(file)
            reopened.open()
            assertEquals(1, reopened.entryCount())
            assertEquals(leaf2, reopened.get(hasher.hashLeaf(leaf2.data)))
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun worksWithMerkleWriterAndReader() = runTest {
        val file = newSegmentFile()
        try {
            val store = SegmentMerkleNodeStore(file, flushThresholdBytes = Int.MAX_VALUE)
            store.open()
            val data = randomBytes(4097, seed = 50)
            val root = MerkleWriter(store).write(data)
            assertTrue(data.contentEquals(MerkleReader(store).read(root)))

            // flush して再オープン。Root から辿れるノードはファイルから復元できる
            store.flush()
            val reopened = SegmentMerkleNodeStore(file)
            reopened.open()
            assertTrue(data.contentEquals(MerkleReader(reopened).read(root)))
        } finally {
            file.deleteIfExists()
        }
    }
}
