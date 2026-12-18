package net.kigawa.fortis.storage.engine.merkle

/**
 * バイト列を Merkle 二分木として書き込むライター。
 *
 * 構築規則（暫定。全体設計の未決定事項に基づく）:
 * - 入力を [MERKLE_CHUNK_BYTES] ごとに切り、最後のチャンクは短くてもよい。空入力は空 Leaf 1 つ。
 * - 下位レベルから隣接 2 ノードを [BranchNode] にまとめる。奇数のときは最右ノードをそのまま昇格させる。
 * - 1 チャンクに収まる入力の Root は Leaf ノード自身のハッシュになる。
 *
 * ノードはイミュータブルで、既存 Root に影響しない。同一内容のノードはストア上で共有される。
 */
class MerkleWriter(
    private val store: MerkleNodeStore,
    private val hasher: MerkleHasher = Sha256MerkleHasher(),
) {
    /**
     * [data] をチャンク分割して Merkle 二分木を構築し、Root ハッシュを返す。
     * ノードはすべて [store] に格納済みで、読み出しは [MerkleReader] で行う。
     */
    suspend fun write(data: ByteArray): NodeHash {
        var level = ArrayList<NodeEntry>()
        var offset = 0
        do {
            val end = minOf(offset + MERKLE_CHUNK_BYTES, data.size)
            val chunk = data.copyOfRange(offset, end)
            val hash = hasher.hashLeaf(chunk)
            store.put(hash, LeafNode(chunk))
            level.add(NodeEntry(hash, chunk.size.toLong()))
            offset = end
        } while (offset < data.size)

        while (level.size > 1) {
            val next = ArrayList<NodeEntry>()
            var i = 0
            while (i + 1 < level.size) {
                val left = level[i]
                val right = level[i + 1]
                val size = left.size + right.size
                val node = BranchNode(left.hash, right.hash, size)
                val hash = hasher.hashBranch(node.left, node.right, node.size)
                store.put(hash, node)
                next.add(NodeEntry(hash, size))
                i += 2
            }
            if (i < level.size) {
                next.add(level[i])
            }
            level = next
        }
        return level[0].hash
    }

    private data class NodeEntry(
        val hash: NodeHash,
        val size: Long,
    )
}
