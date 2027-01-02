package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.TimeoutCancellationException
import net.kigawa.fortis.raft.MerkleKvStateMachine
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.runtime.RaftProposalLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftProposalNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftProposalStoppedException
import net.kigawa.fortis.raft.runtime.RaftReadLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftReadNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftReadStoppedException
import net.kigawa.fortis.raft.runtime.RaftRuntime
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * [MerkleKvStateMachine] に答える公開 KV サービス。
 *
 * 既存プロトコル（docs/kv-api-protocol.md）のサブセットを提供する:
 *
 * - `GetWithRevision`: 最新値とその revision（[MerkleKvStateMachine.getWithRevision]）
 * - `Submit`: 条件なし・1 mutation のみ。[RaftCommand.Put] / [RaftCommand.Delete] として
 *   提案され、Content Hash による重複排除が効く。結果の receipt は [KvOutcome.Applied]
 *   （冪等なため再送しても同じ結果になる）
 *
 * 未対応は `KvResponse.Unsupported` で正直に拒否する:
 *
 * - `Scan`: Merkle KV は revision 固定スキャンを持たない（Scan は MVCC の範囲）
 * - 条件付き batch / 複数 mutation の原子バッチ: 条件付き batch 機構（MVCC）の範囲
 * - `Lookup`: receipt 台帳を持たない（冪等性は Content Hash で担保）
 *
 * principal は transport が mTLS 證明書から導出したものだけを渡す。[allowedPrincipals]
 * があれば認可（MVP の allow-list）を行う。
 */
class MerkleSingleGroupKvService(
    private val runtime: RaftRuntime,
    private val allowedPrincipals: Set<String>? = null,
    private val readTimeout: Duration = 5.seconds,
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
                is KvRequest.Submit, is KvRequest.SubmitTxn -> submit(request)
                is KvRequest.Lookup -> KvResponse.Unsupported("lookup is not supported by the merkle engine")
                is KvRequest.TxnStatus ->
                    KvResponse.Unsupported("transaction status requires a transaction journal")
                is KvRequest.Scan -> KvResponse.Unsupported("scan is not supported by the merkle engine")
                is KvRequest.RangeScan -> KvResponse.Unsupported("range scan is not supported by the merkle engine")
            }
        } catch (cause: TimeoutCancellationException) {
            unavailable("TIMEOUT")
        } catch (cause: Exception) {
            failure(cause)
        }
    }

    private suspend fun getWithRevision(request: KvRequest.GetWithRevision): KvResponse {
        val value = runtime.linearizableRead(readTimeout) { machine ->
            val state = machine as? MerkleKvStateMachine
                ?: error("KV get requires a MerkleKvStateMachine")
            state.getWithRevision(request.key)
        }
        return value?.let { KvResponse.Value(it.value, it.revision) } ?: KvResponse.Absent
    }

    private suspend fun submit(request: KvRequest): KvResponse {
        if (runtime.currentNode !is LeaderNode) {
            return KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", runtime.knownLeaderId())
        }
        val batch = when (request) {
            is KvRequest.Submit -> request.batch
            is KvRequest.SubmitTxn -> request.batch
            else -> error("KV submit request must be Submit or SubmitTxn")
        }
        if (batch.conditions.isNotEmpty()) {
            return KvResponse.Unsupported("conditional batch is not supported by the merkle engine")
        }
        if (batch.mutations.size != 1) {
            return KvResponse.Unsupported(
                "the merkle engine applies one mutation per submit; " +
                    "multi-mutation atomic batches require the conditional batch machinery",
            )
        }
        val command = when (val mutation = batch.mutations.single()) {
            is KvMutation.Put -> RaftCommand.Put(mutation.key, mutation.value)
            is KvMutation.Delete -> RaftCommand.Delete(mutation.key)
        }
        val entry = runtime.propose(command)
        return KvResponse.Stored(KvReceipt(entry.index, KvOutcome.Applied))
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
}
