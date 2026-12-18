package net.kigawa.fortis.storage.engine.gc

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.storage.engine.merkle.BranchNode
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore
import net.kigawa.fortis.storage.engine.merkle.MerkleReader
import net.kigawa.fortis.storage.engine.merkle.MerkleWriter

class MerkleGcTest {
    private fun randomBytes(size: Int, seed: Int = 1): ByteArray {
        return ByteArray(size).also { Random(seed).nextBytes(it) }
    }

    @Test
    fun collectsUnreachableNodes() = runTest {
        val store = MemoryMerkleNodeStore()
        val writer = MerkleWriter(store)
        val dataA = randomBytes(4096, seed = 1) // 4 Leaf + 2 Branch + Root = 7 ノード
        val dataB = randomBytes(4096, seed = 2)
        val rootA = writer.write(dataA)
        writer.write(dataB)
        assertEquals(14, store.nodes.size)

        val removed = MerkleGc(store).collect(setOf(rootA))

        // B の 7 ノードだけが消え、A のノードは残る
        assertEquals(7, removed.size)
        assertEquals(7, store.nodes.size)
        assertTrue(dataA.contentEquals(MerkleReader(store).read(rootA)))
    }

    @Test
    fun sharedNodesAreKept() = runTest {
        val store = MemoryMerkleNodeStore()
        val writer = MerkleWriter(store)
        val dataA = randomBytes(2048, seed = 10) // L0 + L1 + Branch
        val dataB = dataA.copyOfRange(0, 1024) + randomBytes(1024, seed = 11) // L0 を共有
        val rootA = writer.write(dataA)
        val rootB = writer.write(dataB)
        assertEquals(5, store.nodes.size)

        // 両方有効なら何も消えない
        assertEquals(emptySet(), MerkleGc(store).collect(setOf(rootA, rootB)))
        assertEquals(5, store.nodes.size)

        // B を失効させると、共有 L0 は残り、B 専用ノードだけが消える
        val removed = MerkleGc(store).collect(setOf(rootA))
        assertEquals(2, removed.size)
        assertEquals(3, store.nodes.size)
        assertTrue(dataA.contentEquals(MerkleReader(store).read(rootA)))
    }

    @Test
    fun ignoresMissingNodeOnReachablePath() = runTest {
        val store = MemoryMerkleNodeStore()
        val writer = MerkleWriter(store)
        val data = randomBytes(3072, seed = 20) // L0 + L1 + L2 + B01 + Root
        val root = writer.write(data)

        // 到達可能 Leaf（Root の右 = L2）が先に欠落していても GC は壊れない
        val rootNode = assertIs<BranchNode>(store.nodes[root])
        store.nodes.remove(rootNode.right)
        assertEquals(4, store.nodes.size)

        val removed = MerkleGc(store).collect(setOf(root))
        assertEquals(emptySet(), removed)
        assertEquals(4, store.nodes.size)
    }
}
