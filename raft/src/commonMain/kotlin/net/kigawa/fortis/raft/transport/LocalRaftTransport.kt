package net.kigawa.fortis.raft.transport

import net.kigawa.fortis.raft.append.AppendEntriesRequest
import net.kigawa.fortis.raft.append.AppendEntriesResponse
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunk
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunkResponse
import net.kigawa.fortis.raft.snapshot.InstallSnapshotRequest
import net.kigawa.fortis.raft.snapshot.InstallSnapshotResponse
import net.kigawa.fortis.raft.transfer.TimeoutNowRequest
import net.kigawa.fortis.raft.transfer.TimeoutNowResponse
import net.kigawa.fortis.raft.vote.RequestVoteRequest
import net.kigawa.fortis.raft.vote.RequestVoteResponse

class LocalRaftTransport : RaftTransport {
    private val runtimes = mutableMapOf<String, RaftRuntime>()

    fun register(nodeId: String, runtime: RaftRuntime) {
        require(nodeId !in runtimes) { "Node already registered: $nodeId" }
        runtimes[nodeId] = runtime
    }

    /**
     * クラッシュして再起動するノードをシミュレーションするテストのために登録を解除する。
     * 解除後の同一 nodeId への [register] は新しい [RaftRuntime] を受け付ける。
     */
    fun unregister(nodeId: String): Boolean = runtimes.remove(nodeId) != null

    override suspend fun requestVote(
        peerId: String,
        request: RequestVoteRequest,
    ): RequestVoteResponse = runtime(peerId).handleRequestVote(request)

    override suspend fun appendEntries(
        peerId: String,
        request: AppendEntriesRequest,
    ): AppendEntriesResponse = runtime(peerId).handleAppendEntries(request)

    override suspend fun installSnapshot(
        peerId: String,
        request: InstallSnapshotRequest,
    ): InstallSnapshotResponse = runtime(peerId).handleInstallSnapshot(request)

    override suspend fun installSnapshotChunk(peerId: String, chunk: InstallSnapshotChunk): InstallSnapshotChunkResponse =
        runtime(peerId).handleInstallSnapshotChunk(chunk)

    override suspend fun timeoutNow(peerId: String, request: TimeoutNowRequest): TimeoutNowResponse =
        runtime(peerId).handleTimeoutNow(request)

    private fun runtime(peerId: String): RaftRuntime =
        runtimes[peerId] ?: throw RaftPeerUnavailableException(peerId)
}
