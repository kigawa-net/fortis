package net.kigawa.fortis.raft.sharding

/**
 * グループをまたいで比較可能な版。[RangeId] とそのグループの Raft log index のペア。
 *
 * 比較は [rangeId] の UTF-8 符号なし辞書式順序、同一 [rangeId] 内では [revision] の数値順という
 * 安定した全順序を与える。入力が同じならどのノード・グループでも同じ大小関係になる（#79）。
 * この順序はグループ間の書き込み因果順序を意味しない（因果はグループをまたいで観測できない）。
 * 因果順序が必要になった場合は HLC やグローバルシーケンスの導入を検討する。
 *
 * 単一グループ内では [revision]（Raft log index）単独の比較と等価である。
 * 既存のグループローカル版・スナップショット形式は変更しない（本型は導出値）。
 */
class GroupVersion(rangeId: RangeId, revision: Long) : Comparable<GroupVersion> {
    val rangeId = rangeId
    val revision = revision

    init {
        require(rangeId.value.isNotEmpty()) { "RangeId must not be empty" }
        require(revision >= 0) { "Version must not be negative" }
    }

    override fun compareTo(other: GroupVersion): Int {
        val byRange = KeyOrder.compare(rangeId.value.encodeToByteArray(), other.rangeId.value.encodeToByteArray())
        return if (byRange != 0) byRange else revision.compareTo(other.revision)
    }

    override fun equals(other: Any?): Boolean =
        other is GroupVersion && rangeId == other.rangeId && revision == other.revision

    override fun hashCode(): Int = 31 * rangeId.hashCode() + revision.hashCode()

    override fun toString(): String = "GroupVersion(rangeId=${rangeId.value}, revision=$revision)"
}
