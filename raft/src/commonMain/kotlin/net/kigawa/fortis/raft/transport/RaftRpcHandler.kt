package net.kigawa.fortis.raft.transport

import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage

/**
 * Raft ピア RPC の処理。
 *
 * [forwarded] は提案転送（docs/kv-transaction-protocol.md 5 節 案 2）の受け口で、
 * フォロワーがリーダーへ 1 ホップで転送したクライアント要求を、このノードの公開 KV サービスとして
 * 処理する。転送が使えない構成（ピアなし・単一レンジ）では省略してよい。
 */
class RaftRpcHandler(
    private val runtime: RaftRuntime,
    private val forwarded: (suspend (principal: String, request: KvRequest) -> KvResponse)? = null,
) {
    private val peerIds = runtime.currentNode.peerIds.toSet()

    fun isKnownPeer(peerId: String): Boolean = peerId in peerIds

    suspend fun handle(message: RaftRpcMessage): RaftRpcMessage = when (message) {
        is RaftRpcMessage.SnapshotChunk -> RaftRpcMessage.SnapshotChunkResult(
            runtime.handleInstallSnapshotChunk(message.chunk),
        )

        is RaftRpcMessage.RequestVote -> RaftRpcMessage.RequestVoteResult(
            runtime.handleRequestVote(message.request),
        )

        is RaftRpcMessage.AppendEntries -> RaftRpcMessage.AppendEntriesResult(
            runtime.handleAppendEntries(message.request),
        )

        is RaftRpcMessage.InstallSnapshot -> RaftRpcMessage.InstallSnapshotResult(
            runtime.handleInstallSnapshot(message.request),
        )

        is RaftRpcMessage.TimeoutNow -> RaftRpcMessage.TimeoutNowResult(
            runtime.handleTimeoutNow(message.request),
        )

        is RaftRpcMessage.ForwardProposal -> RaftRpcMessage.ForwardProposalResult(
            forwardedProposal(message),
        )

        is RaftRpcMessage.ForwardProposalResult,
        is RaftRpcMessage.ForwardParticipantProposal,
        is RaftRpcMessage.ForwardParticipantProposalResult,
        is RaftRpcMessage.TimeoutNowResult,
        is RaftRpcMessage.SnapshotChunkResult,
        is RaftRpcMessage.RequestVoteResult,
        is RaftRpcMessage.AppendEntriesResult,
        is RaftRpcMessage.InstallSnapshotResult,
        -> throw RaftTransportException(
            "Unexpected RPC request: ${message::class.simpleName}",
        )
    }

    private suspend fun forwardedProposal(message: RaftRpcMessage.ForwardProposal): KvResponse {
        // 自己宛ての転送はリーダー解決が自分自身に収束している兆候であり、このノードでは
        // 処理できない。1 ホップ制限の保険として拒否する（クライアントが再試行して過渡期を
        // やり過ごす）。転送の受け口が無い構成でも型付きの応答を返し、転送元を運搬例外にしない
        if (message.senderId == runtime.currentNode.nodeId) {
            return KvResponse.Unavailable("self-forwarded proposal is rejected")
        }
        val sink = forwarded ?: return KvResponse.Unavailable("proposal forwarding is not enabled")
        return sink(message.principal, message.request)
    }
}
