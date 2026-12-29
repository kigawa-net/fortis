package net.kigawa.fortis.raft.meta

import net.kigawa.fortis.raft.sharding.RangeId

/** レンジの既存レプリカと、レプリカ 1 個の負荷。 */
data class RangeReplicaLoad(
    val rangeId: RangeId,
    val replicas: Set<String>,
    val loadPerReplica: Long,
) {
    init {
        require(replicas.isNotEmpty() && loadPerReplica > 0)
    }
}

/** 移動元のレプリカを移動先へ移す計画。 */
data class ReplicaMigration(
    val rangeId: RangeId,
    val fromNodeId: String,
    val toNodeId: String,
) {
    init {
        require(fromNodeId.isNotBlank() && toNodeId.isNotBlank())
        require(fromNodeId != toNodeId) { "Replica migration must move to another node" }
    }
}

/**
 * 配置計画に使うノードの制約。
 *
 * [faultDomain] が同じノードは同じ障害ドメインにあるとみなし、同一レンジのレプリカを
 * できるだけ分散させる。[capacity] は nodeLoads と同じ単位の上限で、null なら無制限。
 */
data class NodePlacement(
    val nodeId: String,
    val faultDomain: String,
    val capacity: Long? = null,
) {
    init {
        require(nodeId.isNotBlank()) { "nodeId must not be blank" }
        require(faultDomain.isNotBlank()) { "faultDomain must not be blank" }
        require(capacity == null || capacity >= 0) { "capacity must not be negative" }
    }
}
