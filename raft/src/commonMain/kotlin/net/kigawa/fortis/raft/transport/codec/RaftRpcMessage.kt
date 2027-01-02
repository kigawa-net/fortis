package net.kigawa.fortis.raft.transport.codec

import net.kigawa.fortis.raft.append.AppendEntriesRequest
import net.kigawa.fortis.raft.append.AppendEntriesResponse
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.txn.ParticipantProposalOutcome
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunk
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunkResponse
import net.kigawa.fortis.raft.snapshot.InstallSnapshotRequest
import net.kigawa.fortis.raft.snapshot.InstallSnapshotResponse
import net.kigawa.fortis.raft.transfer.TimeoutNowRequest
import net.kigawa.fortis.raft.transfer.TimeoutNowResponse
import net.kigawa.fortis.raft.vote.RequestVoteRequest
import net.kigawa.fortis.raft.vote.RequestVoteResponse

sealed interface RaftRpcMessage {
    /** 追加の分割転送要求。 */
    data class SnapshotChunk(val chunk: InstallSnapshotChunk) : RaftRpcMessage

    /** 分割転送の受信確認。 */
    data class SnapshotChunkResult(val response: InstallSnapshotChunkResponse) : RaftRpcMessage

    data class RequestVote(
        val request: RequestVoteRequest,
    ) : RaftRpcMessage

    data class RequestVoteResult(
        val response: RequestVoteResponse,
    ) : RaftRpcMessage

    data class AppendEntries(
        val request: AppendEntriesRequest,
    ) : RaftRpcMessage

    data class AppendEntriesResult(
        val response: AppendEntriesResponse,
    ) : RaftRpcMessage

    /** 単一メッセージの InstallSnapshot 要求。 */
    data class InstallSnapshot(
        val request: InstallSnapshotRequest,
    ) : RaftRpcMessage

    /** 単一メッセージの InstallSnapshot 応答。 */
    data class InstallSnapshotResult(
        val response: InstallSnapshotResponse,
    ) : RaftRpcMessage

    /** リーダー移行の即時選挙要求（TimeoutNow）。 */
    data class TimeoutNow(val request: TimeoutNowRequest) : RaftRpcMessage

    /** TimeoutNow の応答。 */
    data class TimeoutNowResult(val response: TimeoutNowResponse) : RaftRpcMessage

    /**
     * フォロワーがリーダーへ 1 ホップで転送するクライアント提案（docs/kv-transaction-protocol.md 5 節）。
     * 転送先ではそのノードの [net.kigawa.fortis.raft.kv.KvService] として処理される。
     * 転送先がさらに転送することはなく（1 ホップ限界）、リーダーでなければ既存の
     * `NOT_LEADER` / `UNAVAILABLE` 応答がそのまま返る。
     */
    data class ForwardProposal(
        val senderId: String,
        val principal: String,
        val request: KvRequest,
    ) : RaftRpcMessage

    /** [ForwardProposal] の応答。転送先で処理した結果をそのまま返す。 */
    data class ForwardProposalResult(val response: KvResponse) : RaftRpcMessage

    /**
     * 2PC の参加者提案（PREPARE / COMMIT_PREPARED / APPLY）を、対象レンジのリーダーへ
     * 1 ホップで転送する（docs/kv-transaction-protocol.md 5 節 案 2）。
     * 対象レンジは [GroupRaftRpcMessage.groupId] で示す。転送先がさらに転送することはない。
     */
    data class ForwardParticipantProposal(
        val senderId: String,
        val request: ConditionalBatchRequest,
    ) : RaftRpcMessage

    /** [ForwardParticipantProposal] の結果。 */
    data class ForwardParticipantProposalResult(
        val outcome: ParticipantProposalOutcome,
    ) : RaftRpcMessage
}
