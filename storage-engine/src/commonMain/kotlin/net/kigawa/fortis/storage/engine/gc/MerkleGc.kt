package net.kigawa.fortis.storage.engine.gc

import net.kigawa.fortis.storage.engine.merkle.BranchNode
import net.kigawa.fortis.storage.engine.merkle.NodeHash

/**
 * Root からの到達可能性に基づく Merkle ノードの GC（全体設計 §5）。
 *
 * [collect] は [roots]（現在有効な Root 参照の集合。KV なら全レコードの root）から
 * ノードを辿って到達集合を作り、未到達のノードをすべて削除する。
 * ノードはイミュータブル・重複排除なので、1 つのノードでも有効な Root から参照されていれば
 * 安全に残る。削除したハッシュを返す。
 */
class MerkleGc(
    private val store: SweepableMerkleStore,
) {
    /**
     * [roots] から到達しないノードをすべて削除する。
     *
     * 到達を追跡中のノードが既に欠落している場合（削除済みの痕跡など）は無視する。
     * 到達集合に含まなくても、欠落したノードが壊れても、有効な Root への到達性は維持される。
     */
    suspend fun collect(roots: Set<NodeHash>): Set<NodeHash> {
        val reachable = HashSet<NodeHash>()
        val queue = ArrayDeque(roots)
        while (queue.isNotEmpty()) {
            val hash = queue.removeFirst()
            if (!reachable.add(hash)) {
                continue
            }
            val node = store.store.get(hash) ?: continue
            if (node is BranchNode) {
                queue.addLast(node.left)
                queue.addLast(node.right)
            }
        }
        val unreachable = store.allHashes() - reachable
        for (hash in unreachable) {
            store.remove(hash)
        }
        return unreachable
    }
}
