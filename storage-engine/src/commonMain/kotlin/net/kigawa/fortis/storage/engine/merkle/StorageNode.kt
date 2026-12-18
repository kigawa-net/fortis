package net.kigawa.fortis.storage.engine.merkle

/** Merkle Storage Engine の Leaf 最大サイズ（1 KiB = 1,024 バイト）。 */
const val MERKLE_CHUNK_BYTES: Int = 1024

/**
 * Merkle 二分木のノード。
 *
 * ノードはイミュータブルで、更新は Copy-on-Write で行う。
 * 物理的な参照構造は DAG になり、異なる Root 間で同一の Leaf / Branch を共有する。
 */
sealed interface StorageNode

/**
 * 実データを保持する Leaf ノード。
 *
 * サイズは [MERKLE_CHUNK_BYTES] 以下。空データも 1 つの空 Leaf として表現する。
 */
class LeafNode(
    val data: ByteArray,
) : StorageNode {
    init {
        require(data.size <= MERKLE_CHUNK_BYTES) {
            "leaf data must be at most $MERKLE_CHUNK_BYTES bytes, but was ${data.size}"
        }
    }

    override fun equals(other: Any?): Boolean {
        return other is LeafNode && data.contentEquals(other.data)
    }

    override fun hashCode(): Int {
        return data.contentHashCode()
    }

    override fun toString(): String = "LeafNode(${data.size} bytes)"
}

/**
 * 子ノードを参照する Branch ノード。
 *
 * [size] は部分木に含まれる実データの合計バイト数。整合検証と部分読み出しに使う。
 */
class BranchNode(
    val left: NodeHash,
    val right: NodeHash,
    val size: Long,
) : StorageNode {
    init {
        require(size > 0) { "branch size must be positive, but was $size" }
    }

    override fun equals(other: Any?): Boolean {
        return other is BranchNode && left == other.left && right == other.right && size == other.size
    }

    override fun hashCode(): Int {
        var result = left.hashCode()
        result = 31 * result + right.hashCode()
        result = 31 * result + size.hashCode()
        return result
    }

    override fun toString(): String = "BranchNode(size=$size)"
}
