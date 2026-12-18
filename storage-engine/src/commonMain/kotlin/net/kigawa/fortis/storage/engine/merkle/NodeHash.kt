package net.kigawa.fortis.storage.engine.merkle

/**
 * Merkle ノードの識別子（Content Hash）。
 *
 * ノードの内容から計算されたハッシュであり、同一ハッシュは同一内容を意味する。
 * 重複排除はこのハッシュをキーにしたノードストアで実現する。
 */
class NodeHash(
    val bytes: ByteArray,
) {
    init {
        require(bytes.isNotEmpty()) { "hash must not be empty" }
    }

    override fun equals(other: Any?): Boolean {
        return other is NodeHash && bytes.contentEquals(other.bytes)
    }

    override fun hashCode(): Int {
        return bytes.contentHashCode()
    }

    override fun toString(): String {
        return bytes.joinToString("") { (it.toInt() and 0xff).toString(16).padStart(2, '0') }
    }
}

/**
 * Merkle ノードのハッシュ計算。
 *
 * ハッシュアルゴリズムは全体設計の未決定事項のため、実装を差し替え可能にしている。
 * 既定は [Sha256MerkleHasher]。Leaf と Branch で前イメージの先頭バイト（ドメイン分離）を変え、
 * 異なる種類のノードが同じハッシュに衝突しないようにする。
 */
interface MerkleHasher {
    fun hashLeaf(data: ByteArray): NodeHash

    fun hashBranch(left: NodeHash, right: NodeHash, size: Long): NodeHash
}

/** SHA-256 による既定の [MerkleHasher] 実装。 */
class Sha256MerkleHasher : MerkleHasher {
    override fun hashLeaf(data: ByteArray): NodeHash {
        return NodeHash(Sha256.digest(byteArrayOf(0x00), data))
    }

    override fun hashBranch(left: NodeHash, right: NodeHash, size: Long): NodeHash {
        val sizeBytes = ByteArray(8)
        for (i in 0 until 8) {
            sizeBytes[i] = (size ushr (8 * (7 - i))).toByte()
        }
        return NodeHash(Sha256.digest(byteArrayOf(0x01), left.bytes, right.bytes, sizeBytes))
    }
}
