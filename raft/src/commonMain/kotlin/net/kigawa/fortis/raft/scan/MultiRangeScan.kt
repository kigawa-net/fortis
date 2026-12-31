package net.kigawa.fortis.raft.scan

import net.kigawa.fortis.raft.sharding.GroupVersion
import net.kigawa.fortis.raft.sharding.KeyOrder
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RaftGroupManager
import net.kigawa.fortis.raft.sharding.RangeFixedScanResult
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.RangeScanSlice
import net.kigawa.fortis.raft.sharding.RangeResponse
import net.kigawa.fortis.raft.sharding.RedirectResponse
import net.kigawa.fortis.raft.sharding.RangeUnavailableException
import net.kigawa.fortis.raft.sharding.StaleRangeEpochException

/**
 * 複数 Range / 複数 Group にまたがる scan の要求。
 *
 * [startInclusive]/[endExclusive]/[prefix] は [cursor] と併用する場合も初回と同じ値を渡す。
 * [readRevisions] を指定する場合は対象レンジすべての revision を指定する。
 */
class RangeScanRequest(
    startInclusive: ByteArray? = null,
    endExclusive: ByteArray? = null,
    prefix: ByteArray = byteArrayOf(),
    readRevisions: Map<String, Long>? = null,
    val cursor: OpaqueCursor? = null,
    val pageSize: Int,
) {
    val startInclusive: ByteArray? = startInclusive?.copyOf()
    val endExclusive: ByteArray? = endExclusive?.copyOf()
    val prefix: ByteArray = prefix.copyOf()
    val readRevisions: Map<String, Long>? = readRevisions?.toMap()

    init {
        require(this.prefix.size <= ScanRequest.MAX_PREFIX_BYTES) {
            "Scan prefix exceeds ${ScanRequest.MAX_PREFIX_BYTES} bytes"
        }
        require(pageSize in 1..ScanRequest.MAX_PAGE_SIZE) {
            "pageSize must be in 1..${ScanRequest.MAX_PAGE_SIZE}"
        }
        if (this.startInclusive != null && this.endExclusive != null) {
            require(KeyOrder.compare(this.startInclusive, this.endExclusive) <= 0) {
                "scan start must not exceed end"
            }
        }
        readRevisions?.forEach { (rangeId, revision) ->
            require(rangeId.isNotEmpty()) { "rangeId must not be empty" }
            require(revision >= 0) { "readRevision must not be negative" }
        }
    }
}

/** 複数 Range 横断 scan の 1 件。[revision] は [rangeId] グループの Raft log index。 */
class RangeScanEntry(
    key: ByteArray,
    value: ByteArray,
    val revision: Long,
    val rangeId: String,
) {
    val key: ByteArray = key.copyOf()
    val value: ByteArray = value.copyOf()

    /** このエントリの跨レンジ比較可能な版。キー順とは独立した安定した全順序を与える。 */
    fun groupVersion(): GroupVersion = GroupVersion(RangeId(rangeId), revision)

    override fun equals(other: Any?): Boolean =
        other is RangeScanEntry && key.contentEquals(other.key) && value.contentEquals(other.value) &&
            revision == other.revision && rangeId == other.rangeId

    override fun hashCode(): Int {
        var result = key.contentHashCode()
        result = 31 * result + value.contentHashCode()
        result = 31 * result + revision.hashCode()
        result = 31 * result + rangeId.hashCode()
        return result
    }

    override fun toString(): String =
        "RangeScanEntry(rangeId='$rangeId', revision=$revision, keySize=${key.size}, valueSize=${value.size})"

    companion object {
        /** エントリを跨レンジ比較可能な版（[groupVersion]）の安定した全順序で並べる比較関数。 */
        val stableGroupVersionOrder: Comparator<RangeScanEntry> = compareBy { it.groupVersion() }
    }
}

sealed interface RangeScanResult {
    /**
     * 1 ページ。グループ別 revision は [revisions] に返す。
     * [nextCursor] が null のときのみ対象範囲の列挙が完了している。
     */
    data class Page(
        val entries: List<RangeScanEntry>,
        val revisions: Map<String, Long>,
        val nextCursor: OpaqueCursor?,
    ) : RangeScanResult

    data class RevisionCompacted(val rangeId: String, val floor: Long) : RangeScanResult
    data class RevisionUnavailable(val rangeId: String, val revision: Long, val latest: Long) : RangeScanResult
    data class InvalidCursor(val reason: String) : RangeScanResult
    data class Unavailable(val rangeId: String, val reason: String) : RangeScanResult
    data class InvalidRangeChange(val rangeId: String) : RangeScanResult
    data class Unsupported(val reason: String) : RangeScanResult
}

/**
 * 固定レンジ構成での複数 Range 横断 scan。
 *
 * 初回ページで対象レンジごとに線形化可能読み取りで revision を固定し、以降は同じ revision で読む。
 * グループ間でグローバルなスナップショットや順序は仮定しない（[docs/multi-range-scan-contract.md]）。
 * レンジ構成・epoch の変化や compact 失効は部分ページを返さず fail closed で報告する。
 */
class MultiRangeScanClient(
    private val manager: RaftGroupManager,
) {
    suspend fun scan(router: MultiRaftRouter, request: RangeScanRequest): RangeScanResult {
        val decoded = try {
            request.cursor?.let { MultiRangeScanCursorCodec.decode(it) }
        } catch (cause: InvalidRangeScanCursorException) {
            return RangeScanResult.InvalidCursor(cause.message ?: "invalid cursor")
        }
        if (decoded != null) {
            if (!decoded.startInclusive.sameAs(request.startInclusive) ||
                !decoded.endExclusive.sameAs(request.endExclusive) ||
                !decoded.prefix.contentEquals(request.prefix)
            ) {
                return RangeScanResult.InvalidCursor("cursor bounds or prefix mismatch")
            }
            val requested = request.readRevisions
            if (requested != null) {
                val cursorRevisions = decoded.revisions.associate { it.rangeId to it.revision }
                if (requested != cursorRevisions) {
                    return RangeScanResult.InvalidCursor("cursor revisions differ from readRevisions")
                }
            }
        }

        val effectiveStart = maxKey(
            request.startInclusive,
            request.prefix.takeIf { it.isNotEmpty() },
        )
        val effectiveEnd = minKey(
            request.endExclusive,
            request.prefix.takeIf { it.isNotEmpty() }?.let(::prefixEnd),
        )
        if (effectiveStart != null && effectiveEnd != null &&
            KeyOrder.compare(effectiveStart, effectiveEnd) >= 0
        ) {
            return RangeScanResult.Page(emptyList(), emptyMap(), null)
        }
        if (effectiveEnd?.isEmpty() == true) {
            return RangeScanResult.Page(emptyList(), emptyMap(), null)
        }
        val slices = router.planScan(effectiveStart, effectiveEnd)
        if (slices.isEmpty()) {
            if (decoded != null && decoded.revisions.isNotEmpty()) {
                return RangeScanResult.InvalidRangeChange(decoded.revisions.first().rangeId)
            }
            return RangeScanResult.Page(emptyList(), emptyMap(), null)
        }

        val epochByRange = slices.associate { it.route.rangeId.value to it.route.epoch }
        val fixedRevisions: Map<String, Long> = if (decoded != null) {
            val cursorEpochs = decoded.revisions.associate { it.rangeId to it.epoch }
            findRangeMismatch(cursorEpochs, epochByRange)?.let {
                return RangeScanResult.InvalidRangeChange(it)
            }
            decoded.revisions.associate { it.rangeId to it.revision }
        } else if (request.readRevisions != null) {
            val requested = request.readRevisions
            val mismatch = findRangeMismatch(epochByRange, requested.keys.associateWith { epochByRange.getValue(it) })
            if (mismatch != null) {
                return RangeScanResult.InvalidCursor("readRevisions ranges mismatch at $mismatch")
            }
            requested
        } else {
            val captured = mutableMapOf<String, Long>()
            for (slice in slices) {
                val rangeId = slice.route.rangeId.value
                val response = try {
                    manager.currentRevision(slice.route)
                } catch (cause: StaleRangeEpochException) {
                    return RangeScanResult.InvalidRangeChange(cause.rangeId.value)
                } catch (cause: RangeUnavailableException) {
                    return RangeScanResult.InvalidRangeChange(cause.rangeId.value)
                }
                when (response) {
                    is RangeResponse.Success -> {
                        val revision = response.value
                            ?: return RangeScanResult.Unsupported("revision scan requires a StorageEngineStateMachine")
                        captured[rangeId] = revision
                    }
                    is RedirectResponse, is RangeResponse.LeaderUnavailable ->
                        return RangeScanResult.Unavailable(rangeId, "NOT_LEADER")
                }
            }
            captured
        }

        val startIndex = if (decoded?.lastKey != null) {
            val lastRange = router.table.route(decoded.lastKey).rangeId
            val index = slices.indexOfFirst { it.route.rangeId.value == lastRange }
            if (index < 0) return RangeScanResult.InvalidRangeChange(lastRange)
            index
        } else {
            0
        }

        val entries = mutableListOf<RangeScanEntry>()
        var lastReturned: ByteArray? = null
        var hasMore = false
        for (index in startIndex until slices.size) {
            val slice = slices[index]
            val rangeId = slice.route.rangeId.value
            val revision = fixedRevisions.getValue(rangeId)
            val after = if (index == startIndex) decoded?.lastKey else null
            val remaining = request.pageSize - entries.size
            val outcome = scanSlice(slice, request.prefix, revision, after, if (remaining > 0) remaining else 1)
            when (outcome) {
                is ScanOutcome.Failure -> return outcome.result
                is ScanOutcome.Page -> {
                    if (remaining <= 0) {
                        if (outcome.entries.isNotEmpty()) {
                            hasMore = true
                            break
                        }
                        continue
                    }
                    for (entry in outcome.entries) {
                        entries += RangeScanEntry(entry.key, entry.value, entry.revision, rangeId)
                        lastReturned = entry.key
                    }
                    if (entries.size == request.pageSize) {
                        if (outcome.hasMore) {
                            hasMore = true
                            break
                        }
                    }
                }
            }
        }

        val nextCursor = if (hasMore) {
            val lastKey = checkNotNull(lastReturned) { "page has more but no entry was returned" }
            MultiRangeScanCursorCodec.encode(
                request.startInclusive,
                request.endExclusive,
                request.prefix,
                slices.map {
                    RangeScanCursorRevision(
                        it.route.rangeId.value,
                        it.route.epoch,
                        fixedRevisions.getValue(it.route.rangeId.value),
                    )
                },
                lastKey,
            )
        } else {
            null
        }
        return RangeScanResult.Page(entries, fixedRevisions, nextCursor)
    }

    private suspend fun scanSlice(
        slice: RangeScanSlice,
        prefix: ByteArray,
        revision: Long,
        after: ByteArray?,
        limit: Int,
    ): ScanOutcome {
        val rangeId = slice.route.rangeId.value
        val response = try {
            manager.scanAtRevision(slice.route, slice.bounds, prefix, revision, after, limit)
        } catch (cause: StaleRangeEpochException) {
            return ScanOutcome.Failure(RangeScanResult.InvalidRangeChange(cause.rangeId.value))
        } catch (cause: RangeUnavailableException) {
            return ScanOutcome.Failure(RangeScanResult.InvalidRangeChange(cause.rangeId.value))
        }
        return when (response) {
            is RangeResponse.Success -> when (val value = response.value) {
                is RangeFixedScanResult.Page -> ScanOutcome.Page(value.entries, value.hasMore)
                is RangeFixedScanResult.Compacted ->
                    ScanOutcome.Failure(RangeScanResult.RevisionCompacted(rangeId, value.floor))
                is RangeFixedScanResult.RevisionUnavailable ->
                    ScanOutcome.Failure(RangeScanResult.RevisionUnavailable(rangeId, value.revision, value.latest))
                RangeFixedScanResult.Unsupported ->
                    ScanOutcome.Failure(RangeScanResult.Unsupported("fixed revision scan is unsupported"))
            }
            is RedirectResponse, is RangeResponse.LeaderUnavailable ->
                ScanOutcome.Failure(RangeScanResult.Unavailable(rangeId, "NOT_LEADER"))
        }
    }

    private fun findRangeMismatch(
        expected: Map<String, Long>,
        actual: Map<String, Long>,
    ): String? {
        for ((rangeId, epoch) in expected) {
            val actualEpoch = actual[rangeId] ?: return rangeId
            if (actualEpoch != epoch) return rangeId
        }
        for (rangeId in actual.keys) {
            if (rangeId !in expected) return rangeId
        }
        return null
    }

    private fun prefixEnd(prefix: ByteArray): ByteArray? {
        for (index in prefix.indices.reversed()) {
            val value = prefix[index].toInt() and 0xFF
            if (value < 0xFF) {
                val result = prefix.copyOfRange(0, index + 1)
                result[index] = (value + 1).toByte()
                return result
            }
        }
        return null
    }

    private fun maxKey(a: ByteArray?, b: ByteArray?): ByteArray? = when {
        a == null -> b
        b == null -> a
        KeyOrder.compare(a, b) >= 0 -> a
        else -> b
    }

    private fun minKey(a: ByteArray?, b: ByteArray?): ByteArray? = when {
        a == null -> b
        b == null -> a
        KeyOrder.compare(a, b) <= 0 -> a
        else -> b
    }

    private fun ByteArray?.sameAs(other: ByteArray?): Boolean =
        if (this == null || other == null) this == null && other == null else contentEquals(other)

    private sealed interface ScanOutcome {
        class Page(val entries: List<ScanEntry>, val hasMore: Boolean) : ScanOutcome
        class Failure(val result: RangeScanResult) : ScanOutcome
    }
}
