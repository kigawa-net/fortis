package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.TimeoutCancellationException
import net.kigawa.fortis.raft.runtime.RaftProposalLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftProposalNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftProposalStoppedException
import net.kigawa.fortis.raft.runtime.RaftReadLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftReadNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftReadStoppedException
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.txn.KvTransactionCoordinator
import net.kigawa.fortis.raft.txn.KvTransactionDigestMismatchException
import net.kigawa.fortis.raft.txn.KvTransactionOutcomeUnknownException
import net.kigawa.fortis.raft.txn.KvTransactionState
import net.kigawa.fortis.raft.txn.KvTransactionSubmission

/**
 * 静的なレンジ構成で、単一 Group の [KvService] に要求を振り分けるサービス。
 *
 * - `GetWithRevision`: キーの担当レンジへ
 * - `Submit` / `Lookup`: 条件と変更の全キーが同一レンジならそこへ。跨ぐ場合は
 *   `INVALID_ARGUMENT`（レンジをまたぐ atomic batch はトランザクション API の範囲）
 * - `SubmitTxn`: ジャーナルを持つ（複数レンジ）構成では単一レンジの提出も含めて
 *   [KvTransactionCoordinator] の journal 2PC で確定し、ジャーナルのリーダーでないノードは
 *   リーダーへ 1 ホップ転送する。転送された要求（[handleForwarded]）をさらに転送することはなく、
 *   リーダーでなければ `NOT_LEADER` を返す。2PC の参加者提案はコーディネーターが各参加レンジの
 *   リーダーへ直接または転送で送る（転送経路とリーダーヒントが無い参加レンジがあれば `Unavailable`）。
 *   ジャーナルを持たない構成では単一レンジは [Submit] と同じ経路、跨レンジは不可
 * - `Scan`: prefix が単一レンジに収まるならそこへ。複数レンジ構成での空 prefix や、
 *   境界を跨ぐ prefix は `INVALID_ARGUMENT`（複数レンジの走査は `RangeScan` を使う）
 * - `RangeScan`: [rangeScan] に委譲
 *
 * リーダーでないノードへの要求は、委譲先のサービスが `NOT_LEADER`（ヒント付き）で返す。
 * 認証と allow-list の認可はここで行い、委譲先でもう一度検証される。
 */
class MultiGroupKvService(
    private val router: MultiRaftRouter,
    private val groups: Map<String, KvService>,
    private val rangeScan: KvService,
    private val allowedPrincipals: Set<String>? = null,
    private val transactions: KvTransactionCoordinator? = null,
    private val forwardSubmitTxn: (suspend (nodeId: String, principal: String, request: KvRequest.SubmitTxn) -> KvResponse)? = null,
) : KvService {
    init {
        require(groups.keys == router.groups.keys) {
            "services must cover exactly the router ranges: router=${router.groups.keys} services=${groups.keys}"
        }
    }

    override suspend fun handle(principal: String, request: KvRequest): KvResponse {
        if (principal.isEmpty()) {
            return KvResponse.Error(KvErrorCode.UNAUTHENTICATED, "client certificate carries no principal")
        }
        if (allowedPrincipals != null && principal !in allowedPrincipals) {
            return KvResponse.Error(KvErrorCode.PERMISSION_DENIED, "principal is not allowed")
        }
        if (request is KvRequest.RangeScan) return rangeScan.handle(principal, request)
        if (request is KvRequest.Scan) return handleScan(principal, request)
        if (request is KvRequest.SubmitTxn) return submitTxn(principal, request)
        if (request is KvRequest.TxnStatus) return txnStatus(principal, request)

        val keys = when (request) {
            is KvRequest.GetWithRevision -> listOf(request.key)
            is KvRequest.Submit -> request.batch.keys()
            is KvRequest.Lookup -> request.batch.keys()
            is KvRequest.SubmitTxn -> error("handled above")
            is KvRequest.TxnStatus -> error("handled above")
            is KvRequest.Scan -> error("handled above")
            is KvRequest.RangeScan -> error("handled above")
        }
        val rangeIds = keys.map(router::rangeIdOf).toSet()
        if (rangeIds.size != 1) {
            return invalid("batch spans ${rangeIds.size} ranges; a conditional batch must target a single range")
        }
        return groups.getValue(rangeIds.single()).handle(principal, request)
    }

    /**
     * 転送された要求の処理。1 ホップ制限のため、ジャーナルのリーダーでないノードに
     * 届いた転送済み要求は再転送せず `NOT_LEADER` を返す（docs/kv-transaction-protocol.md 5 節）。
     */
    override suspend fun handleForwarded(principal: String, request: KvRequest): KvResponse {
        if (request is KvRequest.SubmitTxn) return submitTxn(principal, request, forwarded = true)
        return handle(principal, request)
    }

    private suspend fun submitTxn(
        principal: String,
        request: KvRequest.SubmitTxn,
        forwarded: Boolean = false,
    ): KvResponse {
        val transactions = transactions
        if (transactions == null) {
            // ジャーナルを持たない構成。単一レンジは従来どおり Submit 経路、跨レンジは不可。
            val rangeIds = request.batch.keys().map(router::rangeIdOf).toSet()
            if (rangeIds.size == 1) {
                return groups.getValue(rangeIds.single()).handle(
                    principal,
                    KvRequest.Submit(request.requestId, request.batch),
                )
            }
            return unsupported("cross-range SubmitTxn requires a transaction journal")
        }
        // 複数レンジ構成では単一レンジの提出もジャーナル経由に統一する。同じ
        // (principal, requestId) の冪等性を 1 つの名前空間（ジャーナルの受付記録）で扱うため。
        return submitViaJournal(principal, request, transactions, forwarded)
    }

    private suspend fun submitViaJournal(
        principal: String,
        request: KvRequest.SubmitTxn,
        transactions: KvTransactionCoordinator,
        forwarded: Boolean,
    ): KvResponse {
        if (!transactions.isJournalLeader()) {
            // ジャーナルのリーダーへ 1 ホップで転送する。転送済みの要求はこれ以上転送しない
            val hint = transactions.journalLeaderHint()
            val forwarder = forwardSubmitTxn
            if (!forwarded && forwarder != null && hint != null) {
                return forwarder(hint, principal, request)
            }
            return KvResponse.Error(
                KvErrorCode.NOT_LEADER,
                "not the transaction journal leader",
                hint,
            )
        }
        return try {
            // 完了済みの再送は参加レンジのリーダーに触れずジャーナル記録だけで返す。
            // 選挙の過渡期でも冪等再試行の結果を返し、別内容は DigestMismatch になる。
            val existing = transactions.existingSubmission(
                principal,
                request.requestId,
                request.batch.conditions,
                request.batch.mutations,
            )
            if (existing != null) return submissionResponse(existing)
            // 2PC の提案は参加レンジのリーダーからも行う。転送経路とリーダーヒントが無い
            // 参加レンジがあれば、確定処理に入る前に UNAVAILABLE で返す
            val rangeIds = request.batch.keys().map(router::rangeIdOf).toSet()
            val unreachable = transactions.rangesNotReachable(rangeIds)
            if (unreachable.isNotEmpty()) {
                return KvResponse.Unavailable(
                    "participant range leader is on another node: ${unreachable.sorted().joinToString(",")}",
                )
            }
            val submission = transactions.submit(
                principal,
                request.requestId,
                request.batch.conditions,
                request.batch.mutations,
            )
            submissionResponse(submission)
        } catch (cause: KvTransactionDigestMismatchException) {
            KvResponse.DigestMismatch
        } catch (cause: KvTransactionOutcomeUnknownException) {
            KvResponse.OutcomeUnknown
        } catch (cause: Exception) {
            if (cause.isUnconfirmedOutcome()) KvResponse.OutcomeUnknown else failure(cause)
        }
    }

    private fun submissionResponse(submission: KvTransactionSubmission): KvResponse =
        when (submission.state) {
            KvTransactionState.COMMITTED -> KvResponse.Stored(
                KvReceipt(submission.journalRevision, KvOutcome.Applied),
            )

            KvTransactionState.ABORTED -> KvResponse.Stored(
                KvReceipt(
                    submission.journalRevision,
                    KvOutcome.Rejected(
                        submission.failedCondition,
                        submission.observedRevision,
                        submission.journalRevision,
                    ),
                ),
            )

            else -> KvResponse.OutcomeUnknown
        }

    /**
     * 公開 API のトランザクション状態照会。ジャーナル記録を線形化読み取りで確認する。
     * 記録が無ければ `ReceiptExpiredOrUnknown`（未提出・GC 済みは区別しない）。
     */
    private suspend fun txnStatus(principal: String, request: KvRequest.TxnStatus): KvResponse {
        val transactions = transactions
            ?: return unsupported("transaction status requires a transaction journal")
        return try {
            val record = transactions.status(principal, request.requestId)
                ?: return KvResponse.ReceiptExpiredOrUnknown
            KvResponse.TxnStatus(record.state, record.complete)
        } catch (cause: RaftReadNotLeaderException) {
            KvResponse.Error(
                KvErrorCode.NOT_LEADER,
                "not the transaction journal leader",
                transactions.journalLeaderHint(),
            )
        } catch (cause: TimeoutCancellationException) {
            KvResponse.Unavailable("TIMEOUT")
        } catch (cause: RaftReadLeadershipLostException) {
            KvResponse.Unavailable("LEADERSHIP_LOST")
        } catch (cause: RaftReadStoppedException) {
            KvResponse.Unavailable("STOPPED")
        } catch (cause: IllegalArgumentException) {
            invalid(cause.message ?: "invalid transaction status request")
        } catch (cause: Exception) {
            failure(cause)
        }
    }

    private suspend fun handleScan(principal: String, request: KvRequest.Scan): KvResponse {
        // 単一レンジ構成なら空 prefix でもレンジを跨がない
        if (request.prefix.isEmpty() && router.groups.size > 1) {
            return invalid("Scan with an empty prefix spans multiple ranges; use RangeScan")
        }
        val slices = router.planScan(request.prefix, prefixEnd(request.prefix))
        if (slices.size != 1) {
            return invalid("Scan prefix spans ${slices.size} ranges; use RangeScan")
        }
        return groups.getValue(slices.single().route.rangeId.value).handle(principal, request)
    }

    private fun invalid(reason: String) = KvResponse.Error(KvErrorCode.INVALID_ARGUMENT, reason)

    private fun unsupported(reason: String) = KvResponse.Unsupported(reason)

    /** 未確定以外の失敗。引数不正は `INVALID_ARGUMENT`、それ以外は `INTERNAL`。 */
    private fun failure(cause: Exception): KvResponse = when (cause) {
        is IllegalArgumentException -> invalid(cause.message ?: "invalid transaction request")
        else -> KvResponse.Error(
            KvErrorCode.INTERNAL,
            cause.message ?: cause::class.simpleName ?: "transaction failed",
        )
    }

    private fun Exception.isUnconfirmedOutcome(): Boolean = this is RaftProposalNotLeaderException ||
        this is RaftProposalLeadershipLostException ||
        this is RaftProposalStoppedException ||
        this is RaftReadNotLeaderException ||
        this is RaftReadLeadershipLostException ||
        this is RaftReadStoppedException ||
        this is TimeoutCancellationException

    private fun KvConditionalBatch.keys(): List<ByteArray> =
        conditions.map { it.key } + mutations.map { it.key }

    /** [prefix] に続く最小のキー。全バイトが 0xFF の場合は上限なし。 */
    private fun prefixEnd(prefix: ByteArray): ByteArray? {
        val end = prefix.copyOf()
        for (index in end.indices.reversed()) {
            if (end[index] != 0xFF.toByte()) {
                end[index] = (end[index] + 1).toByte()
                return end.copyOf(index + 1)
            }
        }
        return null
    }
}
