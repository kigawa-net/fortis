package net.kigawa.fortis.storage.engine.merkle

/** 指定したハッシュのノードがストアに存在しない。 */
class MerkleNodeNotFoundException(
    val hash: NodeHash,
) : Exception("merkle node not found: $hash")

/** ノード内容と Content Hash が一致しない（破損）。 */
class MerkleCorruptionException(
    val hash: NodeHash,
    detail: String,
) : Exception("merkle node corrupted at $hash: $detail")

/**
 * Root ハッシュから Merkle 二分木を読み出すリーダー。
 *
 * 読み出しのたびに各ノードの Content Hash を再計算して検証し、
 * 不一致は [MerkleCorruptionException] として報告する（破損検知）。
 * Branch は部分木のバイトサイズを持つため、範囲読み出しでは不要な部分木を降りずにスキップできる。
 */
class MerkleReader(
    private val store: MerkleNodeStore,
    private val hasher: MerkleHasher = Sha256MerkleHasher(),
) {
    /**
     * Root に対応するデータの全バイト数を返す。
     * Root ノード自身のハッシュ検証のみを行い、子ノードは辿らない。
     * 部分木全体の破損検知は [read] / [readRange] が行う。
     */
    suspend fun size(root: NodeHash): Long {
        return sizeOf(loadVerified(root))
    }

    /** Root に対応するデータ全体を読み出す。 */
    suspend fun read(root: NodeHash): ByteArray {
        return readRange(root, 0, Long.MAX_VALUE)
    }

    /**
     * Root に対応するデータの [offset] バイト目から最大 [length] バイトを読み出す。
     * 範囲がデータ末尾を超える場合は末尾までを返す。
     */
    suspend fun readRange(root: NodeHash, offset: Long, length: Long): ByteArray {
        require(offset >= 0) { "offset must not be negative, but was $offset" }
        require(length >= 0) { "length must not be negative, but was $length" }
        val total = size(root)
        if (offset > total) {
            throw IllegalArgumentException("offset $offset is beyond the end of data ($total bytes)")
        }
        val parts = ArrayList<ByteArray>()
        collect(root, 0L, offset, minOf(offset + length, total), parts)
        var resultLength = 0
        for (part in parts) {
            resultLength += part.size
        }
        val result = ByteArray(resultLength)
        var position = 0
        for (part in parts) {
            part.copyInto(result, position)
            position += part.size
        }
        return result
    }

    /**
     * [hash] の部分木のうち [wantStart, wantEnd) に重なる部分を読み込み、部分木のバイト数を返す。
     * BranchNode は左部分木のサイズを持たないため、左の子を検証付きで読んで境界を求める。
     */
    private suspend fun collect(
        hash: NodeHash,
        nodeStart: Long,
        wantStart: Long,
        wantEnd: Long,
        parts: MutableList<ByteArray>,
    ): Long {
        val node = loadVerified(hash)
        return when (node) {
            is LeafNode -> {
                val nodeEnd = nodeStart + node.data.size
                if (nodeEnd > wantStart && nodeStart < wantEnd) {
                    val from = maxOf(nodeStart, wantStart) - nodeStart
                    val to = minOf(nodeEnd, wantEnd) - nodeStart
                    parts.add(node.data.copyOfRange(from.toInt(), to.toInt()))
                }
                node.data.size.toLong()
            }

            is BranchNode -> {
                val nodeEnd = nodeStart + node.size
                if (nodeEnd <= wantStart || nodeStart >= wantEnd) {
                    return node.size
                }
                val leftSize = collect(node.left, nodeStart, wantStart, wantEnd, parts)
                val rightSize = collect(node.right, nodeStart + leftSize, wantStart, wantEnd, parts)
                if (leftSize + rightSize != node.size) {
                    throw MerkleCorruptionException(hash, "children size ${leftSize + rightSize} != branch size ${node.size}")
                }
                node.size
            }
        }
    }

    /** ノードをストアから読み、内容から計算した Content Hash がキーと一致することを検証して返す。 */
    private suspend fun loadVerified(hash: NodeHash): StorageNode {
        val node = store.get(hash) ?: throw MerkleNodeNotFoundException(hash)
        val expected = when (node) {
            is LeafNode -> hasher.hashLeaf(node.data)
            is BranchNode -> hasher.hashBranch(node.left, node.right, node.size)
        }
        if (expected != hash) {
            throw MerkleCorruptionException(hash, "content hash mismatch (expected $expected)")
        }
        return node
    }

    private fun sizeOf(node: StorageNode): Long {
        return when (node) {
            is LeafNode -> node.data.size.toLong()
            is BranchNode -> node.size
        }
    }
}
