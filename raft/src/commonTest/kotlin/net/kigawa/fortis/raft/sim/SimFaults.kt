package net.kigawa.fortis.raft.sim

import kotlinx.coroutines.delay
import net.kigawa.fortis.raft.append.AppendEntriesRequest
import net.kigawa.fortis.raft.append.AppendEntriesResponse
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunk
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunkResponse
import net.kigawa.fortis.raft.snapshot.InstallSnapshotRequest
import net.kigawa.fortis.raft.snapshot.InstallSnapshotResponse
import net.kigawa.fortis.raft.transfer.TimeoutNowRequest
import net.kigawa.fortis.raft.transfer.TimeoutNowResponse
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.vote.RequestVoteRequest
import net.kigawa.fortis.raft.vote.RequestVoteResponse
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/** シードで決まる RPC ごとの故障の確率。0 なら故障なし（決定的な正規経路）。 */
data class FaultPolicy(
    val dropProbability: Double = 0.0,
    val duplicateProbability: Double = 0.0,
    val delayedResponseProbability: Double = 0.0,
    val delayRangeMs: LongRange = 20L..80L,
) {
    val hasFaults: Boolean
        get() = dropProbability > 0.0 || duplicateProbability > 0.0 || delayedResponseProbability > 0.0
}

/**
 * ノード対ごとの分断を保持する。分断は双方向または一方向（[cutOneWay]）で RPC を落とす。
 * [heal] まで分断は持続する。
 */
class SimNetwork(private val nodeIds: Set<String>) {
    private val cuts = mutableSetOf<Pair<String, String>>()

    /** ノード対を分断する（双方向）。 */
    fun cut(a: String, b: String) {
        cutOneWay(a, b)
        cutOneWay(b, a)
    }

    /** [from] から [to] への RPC だけを落とす（非対称分断）。逆方向は通る。 */
    fun cutOneWay(from: String, to: String) {
        require(from in nodeIds && to in nodeIds) { "unknown node: $from / $to" }
        require(from != to) { "cannot cut a node from itself: $from" }
        cuts += from to to
    }

    /** [alone] を他の全ノードから孤立させる（双方向）。 */
    fun isolate(alone: String) {
        for (other in nodeIds - alone) cut(alone, other)
    }

    /** [alone] からの送信だけを落とす。他のノードからの受信と応答は通る。 */
    fun isolateOutgoing(alone: String) {
        require(alone in nodeIds) { "unknown node: $alone" }
        for (other in nodeIds - alone) cutOneWay(alone, other)
    }

    fun heal() {
        cuts.clear()
    }

    fun connected(from: String, to: String): Boolean = (from to to) !in cuts
}

/**
 * RPC ごとにシードで決まった故障（喪失・重複・遅延）を注入し、
 * 選挙と複製の観測を記録する [RaftTransport]。
 *
 * - 喪失: 要求が届かない（[RaftPeerUnavailableException]。実ネットワークのパケットロスに相当）
 * - 重複: 同じ要求を 2 回送る（RPC は冪等なので安全。古い応答の再到着を模す）
 * - 遅延: 応答を仮想時間で遅らせる（古い応答が新しい任期の後から届く経路を作る）
 *
 * 乱数はノードごとのシードで決まるため、仮想時間の進み方も含めて実行全体が再現可能である。
 */
class FaultyTransport(
    private val self: String,
    private val network: SimNetwork,
    private val delegate: RaftTransport,
    seed: Long,
    private val policy: FaultPolicy,
) : RaftTransport {
    private val random = Random(seed)

    /** (投票者, term, 候補) の票の付与記録。選挙安全性の検証に使う。 */
    val grantedVotes = mutableListOf<Triple<String, Long, String>>()

    /** 自ノードがリーダーとして送った AppendEntries の (term, leaderId)。 */
    val leaderTerms = mutableListOf<Pair<Long, String>>()

    private fun delayBefore(): Duration =
        if (policy.delayedResponseProbability > 0.0 && random.nextDouble() < policy.delayedResponseProbability) {
            random.nextLong(policy.delayRangeMs.first, policy.delayRangeMs.last + 1).milliseconds
        } else {
            Duration.ZERO
        }

    private suspend fun send(peerId: String, block: suspend () -> Unit) {
        if (!network.connected(self, peerId)) throw RaftPeerUnavailableException(peerId)
        delayBefore()
        if (policy.dropProbability > 0.0 && random.nextDouble() < policy.dropProbability) {
            throw RaftPeerUnavailableException(peerId)
        }
        block()
        if (policy.duplicateProbability > 0.0 && random.nextDouble() < policy.duplicateProbability) {
            block()
        }
    }

    override suspend fun requestVote(peerId: String, request: RequestVoteRequest): RequestVoteResponse {
        var response: RequestVoteResponse? = null
        send(peerId) { response = delegate.requestVote(peerId, request) }
        val granted = checkNotNull(response)
        if (granted.voteGranted) grantedVotes += Triple(peerId, granted.term, request.candidateId)
        return granted
    }

    override suspend fun appendEntries(peerId: String, request: AppendEntriesRequest): AppendEntriesResponse {
        var response: AppendEntriesResponse? = null
        send(peerId) {
            response = delegate.appendEntries(peerId, request)
            leaderTerms += request.term to request.leaderId
        }
        return checkNotNull(response)
    }

    override suspend fun installSnapshot(peerId: String, request: InstallSnapshotRequest): InstallSnapshotResponse {
        var response: InstallSnapshotResponse? = null
        send(peerId) { response = delegate.installSnapshot(peerId, request) }
        return checkNotNull(response)
    }

    override suspend fun installSnapshotChunk(
        peerId: String,
        chunk: InstallSnapshotChunk,
    ): InstallSnapshotChunkResponse {
        var response: InstallSnapshotChunkResponse? = null
        send(peerId) { response = delegate.installSnapshotChunk(peerId, chunk) }
        return checkNotNull(response)
    }

    override suspend fun timeoutNow(peerId: String, request: TimeoutNowRequest): TimeoutNowResponse {
        var response: TimeoutNowResponse? = null
        send(peerId) { response = delegate.timeoutNow(peerId, request) }
        return checkNotNull(response)
    }
}
