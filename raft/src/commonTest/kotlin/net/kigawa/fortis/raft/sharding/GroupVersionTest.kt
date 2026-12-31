package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.raft.scan.RangeScanEntry
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

// issue #79: グループをまたいで比較可能な版の安定した全順序を確認する
class GroupVersionTest {
    @Test
    fun sameRangeComparesByRevision() {
        val older = GroupVersion(RangeId("left"), 3)
        val newer = GroupVersion(RangeId("left"), 7)
        assertTrue(older < newer)
        assertEquals(0, older.compareTo(GroupVersion(RangeId("left"), 3)))
    }

    @Test
    fun differentRangesCompareByRangeId() {
        val alpha = GroupVersion(RangeId("alpha"), Long.MAX_VALUE)
        val beta = GroupVersion(RangeId("beta"), 1)
        // revision の大小に関係なく、rangeId の辞書順が優先される
        assertTrue(alpha < beta)
        assertTrue(beta > alpha)
    }

    @Test
    fun orderingIsDeterministicAcrossCalls() {
        val a = GroupVersion(RangeId("r1"), 5)
        val b = GroupVersion(RangeId("r2"), 4)
        // どのノード・何回比較しても同じ大小関係になる（純関数）
        val results = List(10) { a.compareTo(b) }.distinct()
        assertEquals(listOf(-1), results)
    }

    @Test
    fun singleGroupOrderMatchesRevisionOnly() {
        // 単一グループ内では revision 単独の比較と等価
        for (a in 0L..5L) {
            for (b in 0L..5L) {
                val expected = a.compareTo(b)
                assertEquals(expected, GroupVersion(RangeId("g"), a).compareTo(GroupVersion(RangeId("g"), b)))
            }
        }
    }

    @Test
    fun rangeIdOrderIsByteOrder() {
        // rangeId はキーと同じ符号なし辞書式順序で比較する
        val lower = GroupVersion(RangeId("A"), 1)
        val upper = GroupVersion(RangeId("a"), 1)
        assertTrue(lower < upper)
        val shorter = GroupVersion(RangeId("r"), 1)
        val longer = GroupVersion(RangeId("r1"), 1)
        assertTrue(shorter < longer)
    }

    @Test
    fun rejectsInvalidValues() {
        assertFailsWith<IllegalArgumentException> { GroupVersion(RangeId(""), 1) }
        assertFailsWith<IllegalArgumentException> { GroupVersion(RangeId("left"), -1) }
    }

    @Test
    fun equalsAndHashCodeFollowRangeAndRevision() {
        val a = GroupVersion(RangeId("left"), 3)
        val same = GroupVersion(RangeId("left"), 3)
        val otherRange = GroupVersion(RangeId("right"), 3)
        val otherRevision = GroupVersion(RangeId("left"), 4)
        assertEquals(a, same)
        assertEquals(a.hashCode(), same.hashCode())
        assertTrue(a != otherRange)
        assertTrue(a != otherRevision)
    }

    @Test
    fun scanEntriesSortStablyByGroupVersion() {
        // 跨レンジのエントリを版の安定順序で並べ替えられる
        val entries = listOf(
            entry(rangeId = "beta", revision = 9, key = 1),
            entry(rangeId = "alpha", revision = 2, key = 2),
            entry(rangeId = "alpha", revision = 5, key = 3),
        )
        val sorted = entries.sortedWith(RangeScanEntry.stableGroupVersionOrder)
        assertEquals(
            listOf(
                Triple("alpha", 2L, 2),
                Triple("alpha", 5L, 3),
                Triple("beta", 9L, 1),
            ),
            sorted.map { Triple(it.rangeId, it.revision, it.key[0].toInt()) },
        )
        // 同じ入力からは常に同じ順序が返る
        assertEquals(sorted.map { it.groupVersion() }, entries.sortedWith(RangeScanEntry.stableGroupVersionOrder).map { it.groupVersion() })
    }

    private fun entry(rangeId: String, revision: Long, key: Int) = RangeScanEntry(
        key = byteArrayOf(key.toByte()),
        value = byteArrayOf(1),
        revision = revision,
        rangeId = rangeId,
    )
}
