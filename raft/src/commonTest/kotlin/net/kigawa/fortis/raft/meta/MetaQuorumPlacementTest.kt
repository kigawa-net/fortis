package net.kigawa.fortis.raft.meta

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class MetaQuorumPlacementTest {
    @Test
    fun quorumSizeRequiresOddMajority() {
        assertEquals(1, MetaQuorumPlacement.quorumSize(0))
        assertEquals(3, MetaQuorumPlacement.quorumSize(1))
        assertEquals(5, MetaQuorumPlacement.quorumSize(2))
        assertFailsWith<IllegalArgumentException> { MetaQuorumPlacement.quorumSize(-1) }
    }

    @Test
    fun planSpreadsVotersAcrossFaultDomainsDeterministically() {
        val candidates = listOf(
            MetaVoterCandidate("n4", "zone-1"),
            MetaVoterCandidate("n1", "zone-1"),
            MetaVoterCandidate("n3", "zone-3"),
            MetaVoterCandidate("n2", "zone-2"),
            MetaVoterCandidate("n5", "zone-4"),
        )
        assertEquals(
            setOf("n1", "n2", "n3"),
            MetaQuorumPlacement.plan(candidates, toleratedFailures = 1),
        )
        MetaQuorumPlacement.validate(
            listOf(
                MetaVoterCandidate("n1", "zone-1"),
                MetaVoterCandidate("n2", "zone-2"),
                MetaVoterCandidate("n3", "zone-3"),
            ),
            toleratedFailures = 1,
        )
    }

    @Test
    fun planPadsWhenFewerDomainsThanVotersAndRejectsInsufficientOrConcentrated() {
        val candidates = listOf(
            MetaVoterCandidate("n4", "zone-2"),
            MetaVoterCandidate("n1", "zone-1"),
            MetaVoterCandidate("n3", "zone-2"),
            MetaVoterCandidate("n2", "zone-1"),
        )
        assertEquals(setOf("n1", "n3", "n2"), MetaQuorumPlacement.plan(candidates, 1))
        assertFailsWith<IllegalArgumentException> {
            MetaQuorumPlacement.plan(candidates.take(2), 1)
        }
        assertFailsWith<IllegalArgumentException> {
            MetaQuorumPlacement.validate(
                listOf(
                    MetaVoterCandidate("n1", "zone-1"),
                    MetaVoterCandidate("n2", "zone-1"),
                    MetaVoterCandidate("n3", "zone-2"),
                ),
                1,
            )
        }
    }
}
