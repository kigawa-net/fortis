package net.kigawa.fortis.storage.engine.merkle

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
}

/**
 * メモリ上の [MerkleNodeStore] 実装。
 *
 * [nodes] を公開しているため、テストから破損（内容とハッシュの不整合）を作れる。
 * 単純な HashMap なので外部からの同時アクセスは想定していない。
 */
class MemoryMerkleNodeStore : MerkleNodeStore {
    val nodes: MutableMap<NodeHash, StorageNode> = HashMap()

    override suspend fun get(hash: NodeHash): StorageNode? = nodes[hash]

    override suspend fun put(hash: NodeHash, node: StorageNode) {
        nodes[hash] = node
    }
}
