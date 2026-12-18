package net.kigawa.fortis.storage.engine.merkle

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest

class MerkleTest {
    private val hasher = Sha256MerkleHasher()

    private fun randomBytes(size: Int, seed: Int = 1): ByteArray {
        return ByteArray(size).also { Random(seed).nextBytes(it) }
    }

    private fun hex(bytes: ByteArray): String {
        return bytes.joinToString("") { (it.toInt() and 0xff).toString(16).padStart(2, '0') }
    }

    @Test
    fun sha256KnownVectors() {
        assertEquals(
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            hex(Sha256.digest()),
        )
        assertEquals(
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            hex(Sha256.digest("abc".encodeToByteArray())),
        )
        val millionA = ByteArray(1_000_000) { 'a'.code.toByte() }
        assertEquals(
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
            hex(Sha256.digest(millionA)),
        )
    }

    @Test
    fun hashDomainSeparatesLeafAndBranch() {
        // Leaf と Branch で前イメージの先頭バイトが違うため、同じバイト列でもハッシュは別になる
        val leaf = hasher.hashLeaf(ByteArray(0))
        val branch = hasher.hashBranch(leaf, leaf, 0L)
        assertTrue(leaf != branch)
    }

    @Test
    fun roundtripVariousSizes() = runTest {
        for (size in listOf(0, 1, 2, 1023, 1024, 1025, 2048, 2049, 4096, 4097, 65536, 1_048_576)) {
            val data = randomBytes(size, seed = size)
            val store = MemoryMerkleNodeStore()
            val root = MerkleWriter(store).write(data)
            assertEquals(size.toLong(), MerkleReader(store).size(root), "size mismatch at $size bytes")
            assertTrue(
                data.contentEquals(MerkleReader(store).read(root)),
                "roundtrip mismatch at $size bytes",
            )
        }
    }

    @Test
    fun smallRootIsLeafAndEmptyDataIsSingleEmptyLeaf() = runTest {
        val store = MemoryMerkleNodeStore()
        val writer = MerkleWriter(store)
        val smallRoot = writer.write(randomBytes(100))
        assertIs<LeafNode>(store.nodes[smallRoot])

        val emptyRoot = writer.write(ByteArray(0))
        val emptyLeaf = assertIs<LeafNode>(store.nodes[emptyRoot])
        assertEquals(0, emptyLeaf.data.size)
        assertEquals(0L, MerkleReader(store).size(emptyRoot))
        assertEquals(0, MerkleReader(store).read(emptyRoot).size)
    }

    @Test
    fun sameContentGivesSameRootAcrossStores() = runTest {
        val data = randomBytes(4096)
        val root1 = MerkleWriter(MemoryMerkleNodeStore()).write(data)
        val root2 = MerkleWriter(MemoryMerkleNodeStore()).write(data)
        assertEquals(root1, root2)
    }

    @Test
    fun dedupSharesIdenticalNodesAcrossRoots() = runTest {
        val store = MemoryMerkleNodeStore()
        val writer = MerkleWriter(store)
        val dataA = randomBytes(2048, seed = 10) // L0 + L1 + branch
        val dataB = dataA.copyOfRange(0, 1024) + randomBytes(1024, seed = 11) // L0 共有 + L1' + branch'

        val rootA = writer.write(dataA)
        assertEquals(3, store.nodes.size)

        val rootB = writer.write(dataB)
        assertEquals(5, store.nodes.size, "B should add only its changed leaf and branch")

        val rootAagain = writer.write(dataA)
        assertEquals(5, store.nodes.size, "rewriting A must not add nodes")
        assertEquals(rootA, rootAagain)
        assertTrue(rootA != rootB)
    }

    @Test
    fun oldRootStaysReadableAfterRewrite() = runTest {
        val store = MemoryMerkleNodeStore()
        val writer = MerkleWriter(store)
        val dataA = randomBytes(4096, seed = 20)
        val dataB = randomBytes(4096, seed = 21)
        val rootA = writer.write(dataA)
        writer.write(dataB)
        assertTrue(dataA.contentEquals(MerkleReader(store).read(rootA)))
    }

    @Test
    fun corruptedLeafIsDetected() = runTest {
        val store = MemoryMerkleNodeStore()
        val root = MerkleWriter(store).write(randomBytes(2048, seed = 30))
        val rootNode = assertIs<BranchNode>(store.nodes[root])
        store.nodes[rootNode.left] = LeafNode(ByteArray(MERKLE_CHUNK_BYTES) { 'x'.code.toByte() })

        val reader = MerkleReader(store)
        // read は子ノードまで検証して破損を検知する
        assertFailsWith<MerkleCorruptionException> { reader.read(root) }
        // size は Root ノード自身の検証のみで、子は辿らない（軽量メタデータ読み出し）
        assertEquals(2048L, reader.size(root))
    }

    @Test
    fun missingNodeIsDetected() = runTest {
        val store = MemoryMerkleNodeStore()
        val root = MerkleWriter(store).write(randomBytes(2048, seed = 40))
        val rootNode = assertIs<BranchNode>(store.nodes[root])
        store.nodes.remove(rootNode.left)

        assertFailsWith<MerkleNodeNotFoundException> { MerkleReader(store).read(root) }
    }

    @Test
    fun branchSizeEqualsSubtreeBytes() = runTest {
        val store = MemoryMerkleNodeStore()
        val data = randomBytes(3072, seed = 50) // 3 チャンク: (L0+L1) が昇格した L2 と対になる
        val root = MerkleWriter(store).write(data)

        val rootNode = assertIs<BranchNode>(store.nodes[root])
        assertEquals(3072L, rootNode.size)
        val leftNode = assertIs<BranchNode>(store.nodes[rootNode.left])
        assertEquals(2048L, leftNode.size)
        val rightLeaf = assertIs<LeafNode>(store.nodes[rootNode.right])
        assertEquals(MERKLE_CHUNK_BYTES, rightLeaf.data.size)
    }

    @Test
    fun readRangeMatchesSlices() = runTest {
        val store = MemoryMerkleNodeStore()
        val data = randomBytes(4097, seed = 60)
        val root = MerkleWriter(store).write(data)
        val reader = MerkleReader(store)

        assertTrue(data.contentEquals(reader.readRange(root, 0, 4097)))
        assertTrue(data.copyOfRange(1024, 1536).contentEquals(reader.readRange(root, 1024, 512)))
        assertTrue(data.copyOfRange(1000, 1100).contentEquals(reader.readRange(root, 1000, 100)))
        assertTrue(data.copyOfRange(4090, 4097).contentEquals(reader.readRange(root, 4090, 100)))
        assertTrue(data.copyOfRange(4096, 4097).contentEquals(reader.readRange(root, 4096, 1)))
        assertEquals(0, reader.readRange(root, 4097, 10).size)
        assertEquals(0, reader.readRange(root, 0, 0).size)
    }

    @Test
    fun readRangeRejectsInvalidArguments() = runTest {
        val store = MemoryMerkleNodeStore()
        val root = MerkleWriter(store).write(randomBytes(1024, seed = 70))
        val reader = MerkleReader(store)

        assertFailsWith<IllegalArgumentException> { reader.readRange(root, -1, 10) }
        assertFailsWith<IllegalArgumentException> { reader.readRange(root, 0, -1) }
        assertFailsWith<IllegalArgumentException> { reader.readRange(root, 2048, 1) }
    }
}
