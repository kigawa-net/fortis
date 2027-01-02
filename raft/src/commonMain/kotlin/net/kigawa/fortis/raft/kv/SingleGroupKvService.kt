package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.TimeoutCancellationException
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.BatchOutcome
import net.kigawa.fortis.raft.batch.ConditionalBatchClient
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.ConditionalBatchResponse
import net.kigawa.fortis.raft.batch.RequestResultLookup
import net.kigawa.fortis.raft.batch.RequestReceipt
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.runtime.RaftProposalLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftProposalNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftProposalStoppedException
import net.kigawa.fortis.raft.runtime.RaftReadLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftReadNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftReadStoppedException
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.scan.OpaqueCursor
import net.kigawa.fortis.raft.scan.RevisionScanClient
import net.kigawa.fortis.raft.scan.ScanRequest
import net.kigawa.fortis.raft.scan.ScanResult
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 単一 Raft Group を [KvRequest] に答えるサービス（docs/kv-api-protocol.md 4 節）。
 *
 * principal は transport が mTLS 証明書から導出したものだけを渡す。本クラスは認証しないが、
 * [allowedPrincipals] があれば認可（MVP の allow-list）を行う。
 *
 * Leader でないノードへの `Submit` / `SubmitTxn` は提案前に [KvErrorCode.NOT_LEADER] を返す（ヒント付き）。
 * それでも `OutcomeUnknown` が返った場合は、同じ requestId で再送するか `Lookup` で照合すること。
 */
class SingleGroupKvService(
    private val runtime: RaftRuntime,
    private val batches: ConditionalBatchClient = ConditionalBatchClient(runtime),
    private val scans: RevisionScanClient = RevisionScanClient(runtime),
    private val allowedPrincipals: Set<String>? = null,
    private val readTimeout: Duration = 5.seconds,
    private val maxScanPageBytes: Int = DEFAULT_MAX_SCAN_PAGE_BYTES,
) : KvService {
    override suspend fun handle(principal: String, request: KvRequest): KvResponse {
        if (principal.isEmpty()) {
            return KvResponse.Error(KvErrorCode.UNAUTHENTICATED, "client certificate carries no principal")
        }
        if (allowedPrincipals != null && principal !in allowedPrincipals) {
            return KvResponse.Error(KvErrorCode.PERMISSION_DENIED, "principal is not allowed")
        }
        return try {
            when (request) {
                is KvRequest.GetWithRevision -> getWithRevision(request)
                is KvRequest.Submit, is KvRequest.SubmitTxn -> submit(principal, request)
                is KvRequest.Lookup -> lookup(principal, request)
                is KvRequest.TxnStatus ->
                    KvResponse.Unsupported("transaction status requires a transaction journal")
                is KvRequest.Scan -> scan(request)
                is KvRequest.RangeScan -> KvResponse.Unsupported("range scan requires a multi-range service")
            }
        } catch (cause: TimeoutCancellationException) {
            if (request is KvRequest.Submit || request is KvRequest.SubmitTxn) {
                KvResponse.OutcomeUnknown
            } else {
                unavailable("TIMEOUT")
            }
        } catch (cause: Exception) {
            if (
                (request is KvRequest.Submit || request is KvRequest.SubmitTxn) &&
                cause.isUnconfirmedOutcome()
            ) {
                KvResponse.OutcomeUnknown
            } else {
                failure(cause)
            }
        }
    }

    private suspend fun getWithRevision(request: KvRequest.GetWithRevision): KvResponse {
        val value = runtime.linearizableRead(readTimeout) { machine ->
            val state = machine as? StorageEngineStateMachine
                ?: error("KV get requires a StorageEngineStateMachine")
            state.getWithRevision(request.key)
        }
        return value?.let { KvResponse.Value(it.value, it.revision) } ?: KvResponse.Absent
    }

    private suspend fun submit(principal: String, request: KvRequest): KvResponse {
        if (runtime.currentNode !is LeaderNode) {
            return KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", runtime.knownLeaderId())
        }
        val batch = conditionalBatch(principal, request)
        return when (val response = batches.submit(batch)) {
            is ConditionalBatchResponse.Stored -> KvResponse.Stored(response.receipt.toKvReceipt())
            ConditionalBatchResponse.DigestMismatch -> KvResponse.DigestMismatch
            ConditionalBatchResponse.OutcomeUnknown -> KvResponse.OutcomeUnknown
        }
    }

    private suspend fun lookup(principal: String, request: KvRequest.Lookup): KvResponse {
        val batch = conditionalBatch(principal, request)
        return when (val result = batches.lookupResult(principal, request.requestId, batch.requestDigest)) {
            is RequestResultLookup.Found -> KvResponse.Found(result.receipt.toKvReceipt())
            RequestResultLookup.DigestMismatch -> KvResponse.DigestMismatch
            RequestResultLookup.ReceiptExpiredOrUnknown -> KvResponse.ReceiptExpiredOrUnknown
        }
    }

    private suspend fun scan(request: KvRequest.Scan): KvResponse {
        // Scan も Submit と同じく NOT_LEADER を Error+leaderHint で返す。
        // Unavailable("NOT_LEADER") にはヒントを運ぶ場所がなく、クライアントの
        // リダイレクト（callWithRedirect）が効かず、初期接続がフォロワーの
        // クライアントが回復できなかった（2026-12-16〜の recl 障害の原因）。
        if (runtime.currentNode !is LeaderNode) {
            return KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", runtime.knownLeaderId())
        }
        val result = scans.scanAtRevision(
            ScanRequest(
                prefix = request.prefix,
                readRevision = request.readRevision.takeIf { it > 0L },
                cursor = request.cursor?.let(::OpaqueCursor),
                pageSize = request.pageSize,
            ),
        )
        val response = when (result) {
            is ScanResult.Page -> {
                val entries = result.entries.map { KvScanEntry(it.key, it.value, it.revision) }
                val bytes = entries.sumOf { it.key.size.toLong() + it.value.size.toLong() }
                if (bytes > maxScanPageBytes) {
                    return KvResponse.Error(
                        KvErrorCode.INVALID_ARGUMENT,
                        "scan page holds $bytes bytes; reduce pageSize",
                    )
                }
                KvResponse.ScanPage(entries, result.revision, result.nextCursor?.toBytes())
            }

            is ScanResult.RevisionCompacted -> KvResponse.RevisionCompacted(result.floor)
            is ScanResult.InvalidCursor -> KvResponse.InvalidCursor(result.reason)
            is ScanResult.Unavailable -> KvResponse.Unavailable(result.reason)
            is ScanResult.Unsupported -> KvResponse.Unsupported(result.reason)
            is ScanResult.RevisionUnavailable -> KvResponse.Unavailable(
                "revision ${result.revision} is ahead of applied revision ${result.latest}",
            )
        }
        return response
    }

    private fun conditionalBatch(principal: String, request: KvRequest): ConditionalBatchRequest {
        val batch = when (request) {
            is KvRequest.Submit -> request.batch
            is KvRequest.SubmitTxn -> request.batch
            is KvRequest.Lookup -> request.batch
            else -> error("KV batch request must be Submit, SubmitTxn or Lookup")
        }
        return ConditionalBatchRequest(principal, request.requestId, batch.conditions, batch.mutations)
    }

    private suspend fun failure(cause: Exception): KvResponse = when (cause) {
        is RaftReadNotLeaderException, is RaftProposalNotLeaderException ->
            KvResponse.Error(KvErrorCode.NOT_LEADER, cause.message ?: "not leader", runtime.knownLeaderId())

        is TimeoutCancellationException -> unavailable("TIMEOUT")
        is RaftReadStoppedException, is RaftProposalStoppedException -> unavailable("STOPPED")
        is RaftReadLeadershipLostException, is RaftProposalLeadershipLostException ->
            unavailable("LEADERSHIP_LOST")

        is IllegalArgumentException ->
            KvResponse.Error(KvErrorCode.INVALID_ARGUMENT, cause.message ?: "invalid argument")

        else -> KvResponse.Error(KvErrorCode.INTERNAL, cause.message ?: cause::class.simpleName ?: "internal error")
    }

    private fun unavailable(reason: String): KvResponse = KvResponse.Unavailable(reason)

    private fun Exception.isUnconfirmedOutcome(): Boolean = this is RaftProposalNotLeaderException ||
        this is RaftProposalLeadershipLostException ||
        this is RaftProposalStoppedException ||
        this is RaftReadNotLeaderException ||
        this is RaftReadLeadershipLostException ||
        this is RaftReadStoppedException

    companion object {
        const val DEFAULT_MAX_SCAN_PAGE_BYTES: Int = 6 * 1024 * 1024
    }
}

private fun RequestReceipt.toKvReceipt(): KvReceipt = KvReceipt(
    logIndex = outcome.raftIndex(),
    outcome = outcome.toKvOutcome(),
)

private fun BatchOutcome.raftIndex(): Long = when (this) {
    is BatchOutcome.Applied -> raftIndex
    is BatchOutcome.Rejected -> raftIndex
}
