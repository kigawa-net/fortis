package net.kigawa.fortis.raft.meta

/** Meta Raft の voter 候補。faultDomain が同じノードは同時に障害になり得る。 */
data class MetaVoterCandidate(
    val nodeId: String,
    val faultDomain: String,
) {
    init {
        require(nodeId.isNotBlank()) { "nodeId must not be blank" }
        require(faultDomain.isNotBlank()) { "faultDomain must not be blank" }
    }
}

/**
 * Meta Raft の quorum 配置設計。
 *
 * f 個の障害に耐えるには 2f+1 の voter が必要。候補が複数障害ドメインにまたがる場合は
 * まず別ドメインから 1 票ずつ選び、ドメインが足りない場合のみ同一ドメインから補う。
 */
object MetaQuorumPlacement {
    /** f 個の障害に耐える最小 voter 数（2f+1）を返す。 */
    fun quorumSize(toleratedFailures: Int): Int {
        require(toleratedFailures >= 0) { "toleratedFailures must not be negative" }
        require(toleratedFailures <= (Int.MAX_VALUE - 1) / 2) { "toleratedFailures is too large" }
        return toleratedFailures * 2 + 1
    }

    /**
     * 候補から [toleratedFailures] 個の障害に耐える初期 voter 集合を決定的に選ぶ。
     *
     * 障害ドメインを優先して 1 票ずつ選び、不足分は nodeId 昇順で補う。
     * 候補数が [quorumSize] 未満なら拒否する。
     */
    fun plan(candidates: Collection<MetaVoterCandidate>, toleratedFailures: Int = 1): Set<String> {
        val target = quorumSize(toleratedFailures)
        require(candidates.map { it.nodeId }.toSet().size == candidates.size) {
            "Duplicate voter candidate nodeId"
        }
        require(candidates.size >= target) {
            "Not enough voter candidates: need $target, got ${candidates.size}"
        }
        val chosen = LinkedHashSet<String>()
        val domains = HashSet<String>()
        for (candidate in candidates.sortedWith(compareBy({ it.faultDomain }, { it.nodeId }))) {
            if (chosen.size == target) break
            if (domains.add(candidate.faultDomain)) chosen.add(candidate.nodeId)
        }
        if (chosen.size < target) {
            for (candidate in candidates.sortedBy { it.nodeId }) {
                if (chosen.size == target) break
                chosen.add(candidate.nodeId)
            }
        }
        return chosen
    }

    /**
     * voter 集合が quorum として最低限の条件（一意・必要数以上）を満たすかを検証する。
     *
     * 単一障害ドメインに過半数を置かないことも確認する。
     */
    fun validate(voters: Collection<MetaVoterCandidate>, toleratedFailures: Int = 1) {
        require(voters.map { it.nodeId }.toSet().size == voters.size) {
            "Duplicate Meta voter nodeId"
        }
        val required = quorumSize(toleratedFailures)
        require(voters.size >= required) {
            "Meta quorum requires at least $required voters, got ${voters.size}"
        }
        val largestDomain = voters.groupingBy { it.faultDomain }.eachCount().values.maxOrNull() ?: 0
        require(largestDomain <= voters.size - (voters.size / 2 + 1)) {
            "Meta voters concentrate in one fault domain: $largestDomain of ${voters.size}"
        }
    }
}
