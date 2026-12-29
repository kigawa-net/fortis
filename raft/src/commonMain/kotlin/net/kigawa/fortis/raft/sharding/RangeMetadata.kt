package net.kigawa.fortis.raft.sharding

import kotlin.jvm.JvmInline
@JvmInline
value class RangeId(val value: String) {
    init {
        require(value.isNotEmpty()) { "range ID must not be empty" }
    }
}

enum class RangeState { ACTIVE, SPLITTING, MERGING, DELETED }

/** レンジの半開区間と、要求を検証するための世代を保持する。 */
class RangeMetadata(
    val keyRange: KeyRange,
    val epoch: Long = 0,
    val state: RangeState = RangeState.ACTIVE,
    replicas: Set<String> = emptySet(),
) {
    constructor(keyRange: KeyRange, epoch: Long = 0, state: RangeState = RangeState.ACTIVE) :
        this(keyRange, epoch, state, emptySet())

    val rangeId = RangeId(keyRange.rangeId)
    val replicas: Set<String> = buildSet { addAll(replicas) }

    init {
        require(epoch >= 0) { "epoch must not be negative" }
    }

    /** 分割の開始時に世代を進め、親レンジへのクライアント要求を停止する。 */
    fun beginSplit(): RangeMetadata {
        check(state == RangeState.ACTIVE)
        return RangeMetadata(keyRange, nextEpoch(), RangeState.SPLITTING, replicas)
    }

    /** 統合の開始時に世代を進め、対象レンジへのクライアント要求を停止する。 */
    fun beginMerge(): RangeMetadata {
        check(state == RangeState.ACTIVE)
        return RangeMetadata(keyRange, nextEpoch(), RangeState.MERGING, replicas)
    }

    /** 分割中の親から、境界を共有する二つの新しいレンジを作る。 */
    fun splitAt(key: ByteArray, left: RangeId, right: RangeId): Pair<RangeMetadata, RangeMetadata> {
        check(state == RangeState.SPLITTING)
        require(left != right && left != rangeId && right != rangeId) { "split requires fresh range IDs" }
        val start = keyRange.startInclusive
        require(keyRange.contains(key) && KeyOrder.compare(start ?: byteArrayOf(), key) < 0) {
            "split key must be inside the range"
        }
        val epoch = nextEpoch()
        return RangeMetadata(KeyRange(left.value, start, key), epoch, replicas = replicas) to
            RangeMetadata(KeyRange(right.value, key, keyRange.endExclusive), epoch, replicas = replicas)
    }

    /** 再配置の切り替え時に世代を進める。 */
    fun relocated(): RangeMetadata = relocated(replicas)

    internal fun relocated(replicas: Set<String>): RangeMetadata {
        check(state == RangeState.ACTIVE)
        return RangeMetadata(keyRange, nextEpoch(), replicas = replicas)
    }

    /** レンジを廃止して、同じ ID の再利用を防ぐ墓標を作る。 */
    fun deleted(): RangeMetadata {
        check(state != RangeState.DELETED)
        return RangeMetadata(keyRange, nextEpoch(), RangeState.DELETED, replicas)
    }

    internal fun hasSameMetadata(other: RangeMetadata): Boolean =
        keyRange == other.keyRange && epoch == other.epoch && state == other.state && replicas == other.replicas

    private fun nextEpoch(): Long {
        check(epoch < Long.MAX_VALUE) { "range epoch is exhausted" }
        return epoch + 1
    }
}

/** クライアントが解決したグループとレンジの世代。 */
data class RangeRoute(val group: GroupHandle, val epoch: Long) {
    val rangeId = RangeId(group.rangeId)

    init {
        require(epoch >= 0) { "epoch must not be negative" }
    }
}

class StaleRangeEpochException(val rangeId: RangeId, val supplied: Long, val current: Long) :
    IllegalStateException("Range ${rangeId.value} epoch mismatch: supplied=$supplied current=$current")

class RangeUnavailableException(val rangeId: RangeId) :
    IllegalStateException("Range ${rangeId.value} is unavailable")

/**
 * MERGING 状態の隣接する二つのレンジ [left]・[right] から、一つにまとめたレンジ [merged] を作る。
 *
 * 世代は `max(left.epoch, right.epoch) + 1`。Meta の merge と移行器が同じ入力（beginMerge 後の
 * メタデータ）から同じ値を計算できるため、Meta の原子切替前にグループを先に作れる。
 * replicas は両方の和集合（暫定決定）。
 */
fun mergedRange(left: RangeMetadata, right: RangeMetadata, merged: RangeId): RangeMetadata {
    check(left.state == RangeState.MERGING && right.state == RangeState.MERGING) {
        "merge requires MERGING ranges"
    }
    require(merged != left.rangeId && merged != right.rangeId) { "merge requires a fresh range ID" }
    val boundary = left.keyRange.endExclusive
    require(boundary != null && boundary.contentEquals(right.keyRange.startInclusive)) {
        "merge requires adjacent ranges"
    }
    return RangeMetadata(
        KeyRange(merged.value, left.keyRange.startInclusive, right.keyRange.endExclusive),
        maxOf(left.epoch, right.epoch) + 1,
        RangeState.ACTIVE,
        left.replicas + right.replicas,
    )
}
