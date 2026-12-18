package net.kigawa.fortis.storage.engine.gc

import net.kigawa.fortis.storage.engine.merkle.BranchNode
import net.kigawa.fortis.storage.engine.merkle.MerkleNodeStore
import net.kigawa.fortis.storage.engine.merkle.NodeHash

/**
 * Root からの到達集合を作る。
 *
 * 到達可能性 GC（[MerkleGc]）と Segment compaction の両方が使う。
 * 追跡中に欠落したノードは無視する（欠落しても有効 Root への到達性は維持される）。
 */
object MerkleReachability {
    suspend fun mark(store: MerkleNodeStore, roots: Set<NodeHash>): Set<NodeHash> {
        val reachable = HashSet<NodeHash>()
        val queue = ArrayDeque(roots)
        while (queue.isNotEmpty()) {
            val hash = queue.removeFirst()
            if (!reachable.add(hash)) {
                continue
            }
            val node = store.get(hash) ?: continue
            if (node is BranchNode) {
                queue.addLast(node.left)
                queue.addLast(node.right)
            }
        }
        return reachable
    }
}
