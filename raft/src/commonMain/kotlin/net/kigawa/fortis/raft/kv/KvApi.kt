package net.kigawa.fortis.raft.kv

import net.kigawa.fortis.raft.batch.BatchOutcome
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.sharding.KeyOrder
import net.kigawa.fortis.raft.txn.KvTransactionState

/**
 * クライアント向け KV API（unary）の要求。
 *
 * principal は要求に含めない。サーバは mTLS クライアント証明書から導出する（docs/kv-api-protocol.md 3 節）。
 * [requestId] は冪等性の識別子で、`Submit`/`Lookup` は `(principal, requestId)` の受付記録、
 * `SubmitTxn` はジャーナルのトランザクション記録に束縛される。
 */
sealed interface KvRequest {
    val requestId: String

    /** キーの値と最終書き込み revision を線形化可能に読む。 */
    data class GetWithRevision(override val requestId: String, val key: ByteArray) : KvRequest {
        override fun equals(other: Any?): Boolean =
            other is GetWithRevision && requestId == other.requestId && key.contentEquals(other.key)

        override fun hashCode(): Int = 31 * requestId.hashCode() + key.contentHashCode()

        override fun toString(): String = "GetWithRevision(requestId=$requestId, key=${key.size} bytes)"
    }

    /** 条件付き batch を提出する。結果が確認できない場合は [KvResponse.OutcomeUnknown]。 */
    data class Submit(override val requestId: String, val batch: KvConditionalBatch) : KvRequest

    /**
     * 跨レンジの一括更新を 1 要求で提出する（docs/kv-transaction-protocol.md）。
     *
     * [batch] は条件と変更のキーが複数レンジに跨ることを許す。全キーが単一レンジに
     * 収まる場合は [Submit] と同じ経路（ジャーナルを介さない）で確定し、跨レンジの場合は
     * ジャーナル 2PC で確定する。確定結果は [KvResponse.Stored]、結果不明は
     * [KvResponse.OutcomeUnknown]（同じ requestId と内容で再送する）。
     */
    data class SubmitTxn(override val requestId: String, val batch: KvConditionalBatch) : KvRequest

    /** 受付記録を照会する。実行しない。 */
    data class Lookup(override val requestId: String, val batch: KvConditionalBatch) : KvRequest

    /**
     * トランザクションの状態を照会する（実行しない）。
     *
     * [requestId] は `SubmitTxn` と同じものを渡す。サーバは `(principal, requestId)` から
     * TxnId を導出し、ジャーナル記録の状態を返す（[KvResponse.TxnStatus]）。
     * 記録が無い場合は [KvResponse.ReceiptExpiredOrUnknown]、トランザクションの
     * ジャーナルを持たない構成では [KvResponse.Unsupported]。
     */
    data class TxnStatus(override val requestId: String) : KvRequest

    /** revision 固定の prefix scan を 1 ページ返す。[readRevision] は 0 なら「未指定（最新）」。 */
    data class Scan(
        override val requestId: String,
        val prefix: ByteArray,
        val readRevision: Long,
        val cursor: ByteArray?,
        val pageSize: Int,
    ) : KvRequest {
        init {
            require(readRevision >= 0) { "readRevision must not be negative" }
            require(pageSize in 1..MAX_SCAN_PAGE_SIZE) { "pageSize must be in 1..$MAX_SCAN_PAGE_SIZE" }
        }

        override fun equals(other: Any?): Boolean = other is Scan &&
            requestId == other.requestId &&
            prefix.contentEquals(other.prefix) &&
            readRevision == other.readRevision &&
            (cursor == null && other.cursor == null || cursor != null && other.cursor != null && cursor.contentEquals(other.cursor)) &&
            pageSize == other.pageSize

        override fun hashCode(): Int {
            var result = requestId.hashCode()
            result = 31 * result + prefix.contentHashCode()
            result = 31 * result + readRevision.hashCode()
            result = 31 * result + (cursor?.contentHashCode() ?: 0)
            return 31 * result + pageSize
        }

        override fun toString(): String =
            "Scan(requestId=$requestId, prefix=${prefix.size} bytes, readRevision=$readRevision, pageSize=$pageSize)"

        companion object {
            const val MAX_SCAN_PAGE_SIZE = 1000
        }
    }

    /**
     * 複数 Range 横断の scan を 1 ページ返す（docs/multi-range-scan-contract.md）。
     *
     * 初回は [readRevisions] を省略でき、対象レンジごとに線形化可能読み取りで revision を固定する。
     * [cursor] と併用する場合は初回と同じ範囲・prefix を渡す。
     */
    class RangeScan(
        override val requestId: String,
        startInclusive: ByteArray?,
        endExclusive: ByteArray?,
        prefix: ByteArray,
        readRevisions: Map<String, Long>?,
        cursor: ByteArray?,
        val pageSize: Int,
    ) : KvRequest {
        val startInclusive: ByteArray? = startInclusive?.copyOf()
        val endExclusive: ByteArray? = endExclusive?.copyOf()
        val prefix: ByteArray = prefix.copyOf()
        val readRevisions: Map<String, Long>? = readRevisions?.toMap()
        val cursor: ByteArray? = cursor?.copyOf()

        init {
            require(this.prefix.size <= ConditionalBatchRequest.MAX_KEY_BYTES) {
                "prefix exceeds ${ConditionalBatchRequest.MAX_KEY_BYTES} bytes"
            }
            require(pageSize in 1..MAX_SCAN_PAGE_SIZE) {
                "pageSize must be in 1..$MAX_SCAN_PAGE_SIZE"
            }
            if (this.startInclusive != null && this.endExclusive != null) {
                require(KeyOrder.compare(this.startInclusive, this.endExclusive) <= 0) {
                    "scan start must not exceed end"
                }
            }
            this.readRevisions?.forEach { (rangeId, revision) ->
                require(rangeId.isNotEmpty()) { "rangeId must not be empty" }
                require(revision >= 0) { "readRevision must not be negative" }
            }
            require(this.cursor == null || this.cursor.size <= MAX_RANGE_SCAN_CURSOR_BYTES) {
                "cursor exceeds $MAX_RANGE_SCAN_CURSOR_BYTES bytes"
            }
        }

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is RangeScan) return false
            return requestId == other.requestId &&
                startInclusive.sameAs(other.startInclusive) &&
                endExclusive.sameAs(other.endExclusive) &&
                prefix.contentEquals(other.prefix) &&
                readRevisions == other.readRevisions &&
                cursor.sameAs(other.cursor) &&
                pageSize == other.pageSize
        }

        override fun hashCode(): Int {
            var result = requestId.hashCode()
            result = 31 * result + (startInclusive?.contentHashCode() ?: 0)
            result = 31 * result + (endExclusive?.contentHashCode() ?: 0)
            result = 31 * result + prefix.contentHashCode()
            result = 31 * result + (readRevisions?.hashCode() ?: 0)
            result = 31 * result + (cursor?.contentHashCode() ?: 0)
            return 31 * result + pageSize
        }

        override fun toString(): String =
            "RangeScan(requestId=$requestId, prefix=${prefix.size} bytes, pageSize=$pageSize)"

        companion object {
            const val MAX_SCAN_PAGE_SIZE = 1000
            const val MAX_RANGE_SCAN_CURSOR_BYTES = 64 * 1024

            private fun ByteArray?.sameAs(other: ByteArray?): Boolean =
                if (this == null || other == null) this == null && other == null else contentEquals(other)
        }
    }
}

/**
 * 条件付き batch のワイヤ表現。[KvRequest.Submit]、[KvRequest.Lookup]、[KvRequest.SubmitTxn] が使う。
 *
 * digest は送らない。サーバとクライアントは同じ正規形（[net.kigawa.fortis.raft.batch.ConditionalBatchCodec]）から
 * 算出し、`Lookup` の不一致は `DigestMismatch` として検出される。
 */
data class KvConditionalBatch(
    val conditions: List<KvCondition>,
    val mutations: List<KvMutation>,
) {
    init {
        require(mutations.isNotEmpty()) { "a conditional batch needs at least one mutation" }
    }
}

/** クライアント向け KV API の応答。unary なので 1 要求に 1 応答。 */
sealed interface KvResponse {
    /** [KvRequest.GetWithRevision] の結果。 */
    data class Value(val value: ByteArray, val revision: Long) : KvResponse {
        override fun equals(other: Any?): Boolean =
            other is Value && revision == other.revision && value.contentEquals(other.value)

        override fun hashCode(): Int = 31 * value.contentHashCode() + revision.hashCode()

        override fun toString(): String = "Value(size=${value.size}, revision=$revision)"
    }

    /** キーは未書き込み（または削除済み）。revision は返さない。 */
    data object Absent : KvResponse

    /** [KvRequest.Submit] / [KvRequest.SubmitTxn] の確定結果。再送しても同じ結果が返る。 */
    data class Stored(val receipt: KvReceipt) : KvResponse

    /** [KvRequest.Lookup] の結果。受付記録が存在する。 */
    data class Found(val receipt: KvReceipt) : KvResponse

    /**
     * [KvRequest.TxnStatus] の結果。ジャーナル記録の状態と、確定・適用が完了したかを表す。
     * 記録が無い場合は [ReceiptExpiredOrUnknown]、ジャーナルを持たない構成では [Unsupported]。
     */
    data class TxnStatus(val state: KvTransactionState, val complete: Boolean) : KvResponse

    /** 同じ requestId で別の内容が記録されている。保存結果は返さない。 */
    data object DigestMismatch : KvResponse

    /** 受付記録が無い。未実行の証明ではない。 */
    data object ReceiptExpiredOrUnknown : KvResponse

    /** 提案の確定結果を確認できない。同じ `(principal, requestId, 内容)` で再送すること。 */
    data object OutcomeUnknown : KvResponse

    data class ScanPage(
        val entries: List<KvScanEntry>,
        val revision: Long,
        val nextCursor: ByteArray?,
    ) : KvResponse {
        override fun equals(other: Any?): Boolean = other is ScanPage &&
            entries == other.entries &&
            revision == other.revision &&
            (nextCursor == null && other.nextCursor == null ||
                nextCursor != null && other.nextCursor != null && nextCursor.contentEquals(other.nextCursor))

        override fun hashCode(): Int {
            var result = entries.hashCode()
            result = 31 * result + revision.hashCode()
            return 31 * result + (nextCursor?.contentHashCode() ?: 0)
        }
    }

    /** 指定 revision の版が GC で失われている。部分結果は返さない。 */
    data class RevisionCompacted(val floor: Long) : KvResponse

    /** 複数 Range 横断 scan の 1 ページ。revisions はグループ別の固定 revision。 */
    class RangeScanPage(
        entries: List<KvRangeScanEntry>,
        revisions: Map<String, Long>,
        nextCursor: ByteArray?,
    ) : KvResponse {
        val entries: List<KvRangeScanEntry> = entries.toList()
        val revisions: Map<String, Long> = revisions.toMap()
        val nextCursor: ByteArray? = nextCursor?.copyOf()

        override fun equals(other: Any?): Boolean = other is RangeScanPage &&
            entries == other.entries &&
            revisions == other.revisions &&
            (nextCursor == null && other.nextCursor == null ||
                nextCursor != null && other.nextCursor != null && nextCursor.contentEquals(other.nextCursor))

        override fun hashCode(): Int {
            var result = entries.hashCode()
            result = 31 * result + revisions.hashCode()
            return 31 * result + (nextCursor?.contentHashCode() ?: 0)
        }

        override fun toString(): String =
            "RangeScanPage(entries=${entries.size}, revisions=$revisions, hasNext=${nextCursor != null})"
    }

    /** 指定レンジの固定 revision が GC で失われている。部分結果は返さない。 */
    data class RangeRevisionCompacted(val rangeId: String, val floor: Long) : KvResponse

    /** 指定レンジの固定 revision がまだ適用されていない。 */
    data class RangeRevisionUnavailable(
        val rangeId: String,
        val revision: Long,
        val latest: Long,
    ) : KvResponse

    /** 指定レンジの読み取りを確定できない。再試行可能。 */
    data class RangeUnavailable(val rangeId: String, val reason: String) : KvResponse

    /** カーソル取得後にレンジ構成または配置 epoch が変化した。 */
    data class InvalidRangeChange(val rangeId: String) : KvResponse

    data class InvalidCursor(val reason: String) : KvResponse

    data class Unsupported(val reason: String) : KvResponse

    /** 読み取り・スキャンを確定できない（タイムアウト、Quorum 喪失、停止）。データの欠落を意味しない。 */
    data class Unavailable(val reason: String) : KvResponse

    /** 型付きエラー。詳細は docs/kv-api-protocol.md 5 節。 */
    data class Error(
        val code: KvErrorCode,
        val message: String,
        val leaderHint: String? = null,
    ) : KvResponse
}

enum class KvErrorCode {
    /** このノードは Leader ではない。[KvResponse.Error.leaderHint] に既知の Leader nodeId。 */
    NOT_LEADER,

    /** 確定できない（再試行可）。書き込みは `Lookup` で照合してから再試行すること。 */
    UNAVAILABLE,

    DEADLINE_EXCEEDED,
    INVALID_ARGUMENT,
    UNAUTHENTICATED,
    PERMISSION_DENIED,
    PROTOCOL_VERSION_UNSUPPORTED,
    INTERNAL,
}

/** 受付記録の結果。[logIndex] は適用または拒否が確定した Raft log index。 */
data class KvReceipt(val logIndex: Long, val outcome: KvOutcome)

sealed interface KvOutcome {
    data object Applied : KvOutcome

    data class Rejected(
        val failedCondition: Int,
        val observedRevision: Long,
        val raftIndex: Long,
    ) : KvOutcome
}

data class KvScanEntry(val key: ByteArray, val value: ByteArray, val revision: Long) {
    override fun equals(other: Any?): Boolean = other is KvScanEntry &&
        key.contentEquals(other.key) &&
        value.contentEquals(other.value) &&
        revision == other.revision

    override fun hashCode(): Int {
        var result = key.contentHashCode()
        result = 31 * result + value.contentHashCode()
        return 31 * result + revision.hashCode()
    }

    override fun toString(): String = "KvScanEntry(key=${key.size} bytes, value=${value.size} bytes, revision=$revision)"
}

/** 複数 Range 横断 scan の 1 件。[revision] は [rangeId] グループの Raft log index。 */
data class KvRangeScanEntry(
    val key: ByteArray,
    val value: ByteArray,
    val revision: Long,
    val rangeId: String,
) {
    override fun equals(other: Any?): Boolean = other is KvRangeScanEntry &&
        key.contentEquals(other.key) &&
        value.contentEquals(other.value) &&
        revision == other.revision &&
        rangeId == other.rangeId

    override fun hashCode(): Int {
        var result = key.contentHashCode()
        result = 31 * result + value.contentHashCode()
        result = 31 * result + revision.hashCode()
        return 31 * result + rangeId.hashCode()
    }

    override fun toString(): String =
        "KvRangeScanEntry(rangeId='$rangeId', revision=$revision, key=${key.size} bytes, value=${value.size} bytes)"
}

/** [BatchOutcome] から [KvOutcome] へ（ワイヤは BatchOutcome の再利用）。 */
fun BatchOutcome.toKvOutcome(): KvOutcome = when (this) {
    is BatchOutcome.Applied -> KvOutcome.Applied
    is BatchOutcome.Rejected -> KvOutcome.Rejected(failedCondition, observedRevision, raftIndex)
}
