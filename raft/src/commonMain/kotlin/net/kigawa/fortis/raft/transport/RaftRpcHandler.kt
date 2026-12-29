package net.kigawa.fortis.raft.transport

import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage

class RaftRpcHandler(
    private val runtime: RaftRuntime,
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

        is RaftRpcMessage.TimeoutNowResult,
        is RaftRpcMessage.SnapshotChunkResult,
        is RaftRpcMessage.RequestVoteResult,
        is RaftRpcMessage.AppendEntriesResult,
        is RaftRpcMessage.InstallSnapshotResult,
        -> throw RaftTransportException(
            "Unexpected RPC request: ${message::class.simpleName}",
        )
    }
}
