package net.kigawa.fortis.storage.engine.merkle

import net.kigawa.fortis.storage.engine.gc.SweepableMerkleStore

/**
 * Merkle ノードを Content Hash をキーにして格納するストア。
 *
 * キーはノード内容から計算されたハッシュでなければならない（Content Addressing）。
 * 呼び出し側は [MerkleWriter] / [MerkleReader] を通じて使い、ハッシュとノードの対応を壊さないこと。
 * 同一ハッシュへの再 put は同じ内容の上書きになるため、ノードは実質的に重複排除される。
 */
interface MerkleNodeStore {
    suspend fun get(hash: NodeHash): StorageNode?

    suspend fun put(hash: NodeHash, node: StorageNode)

    /**
     * 全ノードを消す（InstallSnapshot などによる状態置き換え用）。
     * 呼び出し側は適用と直列化すること。
     */
    suspend fun clear()
}

/**
 * メモリ上の [MerkleNodeStore] 実装。
 *
 * 全ノードの列挙と個別削除を持つため、[SweepableMerkleStore] として到達可能性 GC の対象になる。
 * [nodes] を公開しているため、テストから破損（内容とハッシュの不整合）を作れる。
 * 単純な HashMap なので外部からの同時アクセスは想定していない。
 */
class MemoryMerkleNodeStore : MerkleNodeStore, SweepableMerkleStore {
    val nodes: MutableMap<NodeHash, StorageNode> = HashMap()

    override val store: MerkleNodeStore
        get() = this

    override suspend fun get(hash: NodeHash): StorageNode? = nodes[hash]

    override suspend fun put(hash: NodeHash, node: StorageNode) {
        nodes[hash] = node
    }

    override suspend fun clear() {
        nodes.clear()
    }

    override suspend fun allHashes(): Set<NodeHash> = nodes.keys.toSet()

    override suspend fun remove(hash: NodeHash) {
        nodes.remove(hash)
    }
}
