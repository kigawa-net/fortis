package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.raft.scan.ScanEntry

/**
 * 単一レンジを固定 revision でスキャンした結果。
 * [Page.entries] はキー順で、レンジの境界内かつ `after` より大きい可視キーのみを含む。
 */
sealed interface RangeFixedScanResult {
    /** [hasMore] は同じ条件でさらにレンジ内の可視キーが存在することを示す。 */
    data class Page(
        val entries: List<ScanEntry>,
        val hasMore: Boolean,
    ) : RangeFixedScanResult

    /** 固定 revision が compact で失われた。 */
    data class Compacted(val floor: Long) : RangeFixedScanResult

    /** 固定 revision がまだ適用されていない。 */
    data class RevisionUnavailable(
        val revision: Long,
        val latest: Long,
    ) : RangeFixedScanResult

    /** この状態機械では固定 revision スキャンを提供できない。 */
    data object Unsupported : RangeFixedScanResult
}
