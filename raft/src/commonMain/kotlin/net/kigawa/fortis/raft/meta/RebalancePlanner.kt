package net.kigawa.fortis.raft.meta

import net.kigawa.fortis.raft.sharding.RangeTable

/**
 * 単一レンジの移動指示。実データ移動は行わず計画の算出に留める。
 *
 * [fromMemberId] は現在の担当、[toMemberId] は目標の担当である。
 */
data class RangeMove(
    val rangeId: String,
    val fromMemberId: String,
    val toMemberId: String,
)

/**
 * 配置計画の算出器。実データ移動は行わない。
 */
object RebalancePlanner {
    /**
     * 現在配置と目標配置の差分から移動リストを算出する。
     *
     * 担当が変わったレンジのみを、rangeId 昇順で返す。
     */
    fun diff(current: RangePlacement, desired: RangePlacement): List<RangeMove> {
        val moves = ArrayList<RangeMove>()
        for (rangeId in current.assignment.keys.sorted()) {
            val from = current.assignment.getValue(rangeId)
            val to = checkNotNull(desired.assignment[rangeId]) {
                "no desired placement for range $rangeId"
            }
            if (from != to) moves.add(RangeMove(rangeId, from, to))
        }
        return moves
    }

    /**
     * 全レンジを配置対象構成員へ均等割り付けした目標配置との差分を算出する。
     *
     * 対象は離脱予告中 ([ClusterMemberStatus.LEAVING]) を除く構成員とし、
     * rangeId 昇順・memberId 昇順で決定的に割り付ける。
     * 余りは先頭の構成員から 1 つずつ多く受け持つ。
     * 現在配置は [rangeTable] の全レンジを覆っていること。
     */
    fun planEvenDistribution(
        rangeTable: RangeTable,
        membership: ClusterMembership,
        current: RangePlacement,
    ): List<RangeMove> {
        val rangeIds = rangeTable.ranges.map { it.rangeId }.sorted()
        require(current.assignment.keys == rangeIds.toSet()) {
            "current placement must cover exactly the table ranges"
        }
        val targets = membership.placeableMembers().sorted()
        require(targets.isNotEmpty()) { "no placeable members" }
        val desired = rangeIds.mapIndexed { index, rangeId ->
            rangeId to targets[slotOwner(index, rangeIds.size, targets.size)]
        }.toMap()
        return diff(current, RangePlacement(desired))
    }

    /**
     * 均等割り付けの目標配置そのものを算出する。
     *
     * 実データ移動は行わず、[MetaStore.updatePlacement] への入力用途を想定する。
     */
    fun evenDistribution(
        rangeTable: RangeTable,
        membership: ClusterMembership,
    ): RangePlacement {
        val rangeIds = rangeTable.ranges.map { it.rangeId }.sorted()
        val targets = membership.placeableMembers().sorted()
        require(targets.isNotEmpty()) { "no placeable members" }
        val desired = rangeIds.mapIndexed { index, rangeId ->
            rangeId to targets[slotOwner(index, rangeIds.size, targets.size)]
        }.toMap()
        return RangePlacement(desired)
    }

    /**
     * 均等割り付け後の [rangeId] の担当 memberId を返す。配置の検証用途。
     *
     * 割り付け規則は [planEvenDistribution] と同一である。
     */
    fun ownerAfterEvenDistribution(
        rangeTable: RangeTable,
        membership: ClusterMembership,
        rangeId: String,
    ): String = evenDistribution(rangeTable, membership).ownerOf(rangeId)

    /**
     * 現在のノード負荷から、偏りを減らす移動をレンジごとに最大 1 件算出する。
     * 負荷は同一単位で、各ノードの値は配置済みレプリカの負荷を含む。
     */
    fun planReplicaMigrations(
        nodeLoads: Map<String, Long>,
        ranges: Collection<RangeReplicaLoad>,
        eligibleTargets: Set<String> = nodeLoads.keys,
    ): List<ReplicaMigration> {
        require(nodeLoads.values.all { it >= 0 } && nodeLoads.keys.containsAll(eligibleTargets))
        require(ranges.map { it.rangeId }.toSet().size == ranges.size) { "Duplicate range load" }
        val unaccounted = nodeLoads.toMutableMap()
        for (range in ranges) {
            for (nodeId in range.replicas) {
                val available = unaccounted[nodeId] ?: -1L
                require(available >= range.loadPerReplica) { "Missing or insufficient load on node $nodeId" }
                unaccounted[nodeId] = available - range.loadPerReplica
            }
        }
        val projected = nodeLoads.toMutableMap()
        val sortedRanges = ranges.sortedWith(compareByDescending<RangeReplicaLoad> { it.loadPerReplica }
            .thenBy { it.rangeId.value })
        return buildList {
            for (range in sortedRanges) {
                val from = range.replicas.minWith(
                    compareByDescending<String> { projected.getValue(it) }.thenBy { it },
                )
                val to = (eligibleTargets - range.replicas).minWithOrNull(
                    compareBy<String> { projected.getValue(it) }.thenBy { it },
                ) ?: continue
                val sourceLoad = projected.getValue(from)
                val targetLoad = projected.getValue(to)
                if (sourceLoad - targetLoad <= range.loadPerReplica) continue
                projected[from] = sourceLoad - range.loadPerReplica
                projected[to] = targetLoad + range.loadPerReplica
                add(ReplicaMigration(range.rangeId, from, to))
            }
        }
    }

    /**
     * 障害ドメインと容量を考慮して、偏り・同一ドメイン重複を減らす移動を算出する。
     *
     * 既存の [planReplicaMigrations] と同じく、各レンジにつき最大 1 件、負荷の大きい
     * レンジから処理する。追加の制約:
     * - 移動先は容量 ([NodePlacement.capacity]) を超えない（未指定なら無制限）
     * - 移動先の障害ドメインは、移動後に同じレンジのレプリカが残るドメインと重ならない
     * - 同一ドメインに重複したレプリカがあるレンジは、負荷改善が小さくても重複を解消する移動を選ぶ
     */
    fun planReplicaMigrations(
        nodeLoads: Map<String, Long>,
        ranges: Collection<RangeReplicaLoad>,
        nodePlacements: Map<String, NodePlacement>,
        eligibleTargets: Set<String> = nodeLoads.keys,
    ): List<ReplicaMigration> {
        require(nodeLoads.values.all { it >= 0 } && nodeLoads.keys.containsAll(eligibleTargets))
        require(nodePlacements.keys.containsAll(nodeLoads.keys)) { "Missing node placement" }
        require(ranges.map { it.rangeId }.toSet().size == ranges.size) { "Duplicate range load" }
        val unaccounted = nodeLoads.toMutableMap()
        for (range in ranges) {
            for (nodeId in range.replicas) {
                val available = unaccounted[nodeId] ?: -1L
                require(available >= range.loadPerReplica) { "Missing or insufficient load on node $nodeId" }
                unaccounted[nodeId] = available - range.loadPerReplica
            }
        }
        val projected = nodeLoads.toMutableMap()
        val sortedRanges = ranges.sortedWith(compareByDescending<RangeReplicaLoad> { it.loadPerReplica }
            .thenBy { it.rangeId.value })
        return buildList {
            for (range in sortedRanges) {
                val domains = range.replicas.associateWith { nodePlacements.getValue(it).faultDomain }
                val duplicated = domains.values.groupingBy { it }.eachCount().filter { it.value > 1 }.keys
                val from = if (duplicated.isNotEmpty()) {
                    val candidates = range.replicas.filter { domains.getValue(it) in duplicated }
                    candidates.minWith(compareByDescending<String> { projected.getValue(it) }.thenBy { it })
                } else {
                    range.replicas.minWith(
                        compareByDescending<String> { projected.getValue(it) }.thenBy { it },
                    )
                }
                val remainingDomains = domains.filterKeys { it != from }.values.toSet()
                val to = (eligibleTargets - range.replicas)
                    .filter { candidate ->
                        val placement = nodePlacements.getValue(candidate)
                        val capacity = placement.capacity
                        val withinCapacity = capacity == null ||
                            projected.getValue(candidate) + range.loadPerReplica <= capacity
                        withinCapacity && placement.faultDomain !in remainingDomains
                    }
                    .minWithOrNull(compareBy<String> { projected.getValue(it) }.thenBy { it })
                    ?: continue
                val sourceLoad = projected.getValue(from)
                val targetLoad = projected.getValue(to)
                val repairsDomain = domains.getValue(from) in duplicated
                if (!repairsDomain && sourceLoad - targetLoad <= range.loadPerReplica) continue
                projected[from] = sourceLoad - range.loadPerReplica
                projected[to] = targetLoad + range.loadPerReplica
                add(ReplicaMigration(range.rangeId, from, to))
            }
        }
    }

    private fun slotOwner(index: Int, rangeCount: Int, memberCount: Int): Int {
        val base = rangeCount / memberCount
        val remainder = rangeCount % memberCount
        // 余り分を先頭メンバーに配る: 先頭 remainder 人が base+1 個受け持つ。
        val wideSlots = remainder * (base + 1)
        if (index < wideSlots) return index / (base + 1)
        return remainder + (index - wideSlots) / base
    }
}
