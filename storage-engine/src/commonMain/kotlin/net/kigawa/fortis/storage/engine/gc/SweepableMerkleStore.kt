package net.kigawa.fortis.storage.engine.gc

import net.kigawa.fortis.storage.engine.merkle.MerkleNodeStore
import net.kigawa.fortis.storage.engine.merkle.NodeHash

/**
 * 到達可能性に基づく GC の対象となる Merkle ノードストア。
 *
 * 全ノードの列挙と個別削除ができる実装が対象（現状は `MemoryMerkleNodeStore`）。
 * 追記型の物理ストア（`SegmentMerkleNodeStore`）は個別削除を持たず、
 * 不要ノードの回収は compaction（新しいファイルへの到達ノードの書き出し）で行う。
 */
interface SweepableMerkleStore {
    /** ノード本体の格納先。 */
    val store: MerkleNodeStore

    /** 格納されている全ノードのハッシュ。 */
    suspend fun allHashes(): Set<NodeHash>

    /** ノードを削除する。到達可能ノードの削除は GC の責務違反として扱う。 */
    suspend fun remove(hash: NodeHash)
}
