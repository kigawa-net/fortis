package net.kigawa.fortis.raft.meta

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import net.kigawa.fortis.raft.sharding.RangeId

class ReplicaMigrationTest {
    @Test
    fun balancesProjectedLoadsAndAvoidsExistingReplicasAndIneligibleTargets() {
        val loads = mapOf("a" to 90L, "b" to 40L, "c" to 10L, "d" to 0L)
        val hot = RangeReplicaLoad(RangeId("hot"), setOf("a", "b"), 30)
        val warm = RangeReplicaLoad(RangeId("warm"), setOf("a", "c"), 10)
        val result = listOf(
            ReplicaMigration(hot.rangeId, "a", "c"),
            ReplicaMigration(warm.rangeId, "a", "b"),
        )
        assertEquals(result, RebalancePlanner.planReplicaMigrations(loads, listOf(warm, hot), setOf("a", "b", "c")))
        assertEquals(result, RebalancePlanner.planReplicaMigrations(loads, listOf(hot, warm), setOf("a", "b", "c")))
        assertEquals(90L, loads.getValue("a"))
    }

    @Test
    fun skipsMovesThatDoNotImproveBalanceAndRejectsInconsistentLoad() {
        val loads = mapOf("a" to 25L, "b" to 15L)
        val range = RangeReplicaLoad(RangeId("warm"), setOf("a"), 10)
        assertTrue(RebalancePlanner.planReplicaMigrations(loads, listOf(range)).isEmpty())
        assertFailsWith<IllegalArgumentException> {
            RebalancePlanner.planReplicaMigrations(loads, listOf(
                range,
                RangeReplicaLoad(RangeId("hot"), setOf("a"), 16),
            ))
        }
    }

    @Test
    fun placementAwarePlanRespectsCapacityAndAvoidsFullTarget() {
        val loads = mapOf("a" to 100L, "b" to 10L, "c" to 50L)
        val placements = mapOf(
            "a" to NodePlacement("a", "zone-1", capacity = 100),
            "b" to NodePlacement("b", "zone-2", capacity = 25),
            "c" to NodePlacement("c", "zone-3", capacity = 100),
        )
        val range = RangeReplicaLoad(RangeId("r"), setOf("a"), 20)
        // b は最も空いているが容量 25 を超えるため、次に空いている c へ移す
        assertEquals(
            listOf(ReplicaMigration(range.rangeId, "a", "c")),
            RebalancePlanner.planReplicaMigrations(loads, listOf(range), placements),
        )
    }

    @Test
    fun placementAwarePlanSpreadsReplicasAcrossFaultDomains() {
        // 同一ドメインに重複しているレプリカを、別ドメインの空きノードへ移して解消する
        val loads = mapOf("a" to 50L, "b" to 50L, "d" to 20L, "e" to 30L)
        val placements = mapOf(
            "a" to NodePlacement("a", "zone-1"),
            "b" to NodePlacement("b", "zone-1"),
            "d" to NodePlacement("d", "zone-2"),
            "e" to NodePlacement("e", "zone-3"),
        )
        val range = RangeReplicaLoad(RangeId("r"), setOf("a", "b"), 10)
        assertEquals(
            listOf(ReplicaMigration(range.rangeId, "a", "d")),
            RebalancePlanner.planReplicaMigrations(loads, listOf(range), placements),
        )
    }

    @Test
    fun placementAwarePlanSkipsTargetInRemainingReplicaDomain() {
        val loads = mapOf("a" to 100L, "c" to 50L, "b" to 10L)
        val placements = mapOf(
            "a" to NodePlacement("a", "zone-1"),
            "c" to NodePlacement("c", "zone-2"),
            "b" to NodePlacement("b", "zone-2"),
        )
        val range = RangeReplicaLoad(RangeId("r"), setOf("a", "c"), 20)
        // b は空いているが c と同じドメインなので、レンジ r のレプリカを重複させてしまう
        assertTrue(RebalancePlanner.planReplicaMigrations(loads, listOf(range), placements).isEmpty())
    }

    @Test
    fun breaksEqualLoadTiesByNodeIdAndSkipsRangesWithoutAnEligibleDestination() {
        val loads = mapOf("b" to 40L, "a" to 40L, "d" to 0L, "c" to 0L)
        val range = RangeReplicaLoad(RangeId("range"), setOf("b", "a"), 10)

        assertEquals(
            listOf(ReplicaMigration(range.rangeId, "a", "c")),
            RebalancePlanner.planReplicaMigrations(loads, listOf(range)),
        )
        assertTrue(RebalancePlanner.planReplicaMigrations(loads, listOf(range), range.replicas).isEmpty())
    }
}
