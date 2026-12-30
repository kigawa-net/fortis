package net.kigawa.fortis.raft.runtime

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.RaftPersistentState
import net.kigawa.fortis.raft.RaftStateMachine
import net.kigawa.fortis.raft.append.AppendEntriesRequest
import net.kigawa.fortis.raft.append.AppendEntriesResponse
import net.kigawa.fortis.raft.follower.FollowerNode
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.CoroutineRaftTimer
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.node.RaftTimeoutEvent
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunk
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunkResponse
import net.kigawa.fortis.raft.snapshot.InstallSnapshotRequest
import net.kigawa.fortis.raft.snapshot.InstallSnapshotResponse
import net.kigawa.fortis.raft.transfer.TimeoutNowRequest
import net.kigawa.fortis.raft.transfer.TimeoutNowResponse
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.raft.vote.RequestVoteRequest
import net.kigawa.fortis.raft.vote.RequestVoteResponse
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private val RaftRuntime.term: Long
    get() = currentNode.persistentState.currentTerm

/**
 * ネットワーク分断（partition）下での Raft の安全性を、仮想タイマーで決定的に検証する。
 *
 * 分断はノード対ごとに双方向に RPC を落とす [PartitionNetwork] で表現する。
 * 分断中は少数派でリーダーが選出されず commit も進まず、回復後に多数派の log で収束する
 * こと、および同一任期で二人のリーダーが選出されないことを確認する。
 */
@OptIn(ExperimentalCoroutinesApi::class)
class RaftNetworkPartitionTest {
    @Test
    fun isolatedLeaderYieldsToMajorityAndCatchesUpAfterHealing() = runTest {
        val cluster = cluster("node-1", "node-2", "node-3")
        cluster.start()
        cluster.advance(this, 100.milliseconds)
        val oldLeader = cluster.node("node-1")
        assertIs<LeaderNode>(oldLeader.runtime.currentNode)

        val committed = put(1)
        oldLeader.runtime.appendCommand(committed)
        cluster.settle(this)
        cluster.assertApplied(committed)

        // リーダーを孤立させる。多数派は新しいリーダーを選出する。
        cluster.network.isolate("node-1")
        cluster.advance(this, 400.milliseconds)
        val newLeader = cluster.node("node-2")
        assertIs<LeaderNode>(newLeader.runtime.currentNode)
        assertEquals(2L, newLeader.runtime.term)
        // 旧リーダーは分断に気づかずリーダーのままでいる。
        assertIs<LeaderNode>(oldLeader.runtime.currentNode)
        assertEquals(1L, oldLeader.runtime.term)

        // 孤立した旧リーダーの書き込みは commit しない。
        val lost = put(2)
        oldLeader.runtime.appendCommand(lost)
        assertEquals(2L, oldLeader.volatileState.commitIndex)
        assertFalse(lost in oldLeader.stateMachine.applied)

        // 多数派側は commit を継続できる。
        val majority = put(3)
        newLeader.runtime.appendCommand(majority)
        cluster.settle(this)
        assertEquals(listOf<RaftCommand>(committed, majority), newLeader.stateMachine.applied)
        assertEquals(listOf<RaftCommand>(committed, majority), cluster.node("node-3").stateMachine.applied)

        // 回復すると旧リーダーは降格して追従し、孤立中の未 commit エントリは破棄される。
        cluster.network.heal()
        cluster.advance(this, 1.seconds)
        assertIs<FollowerNode>(oldLeader.runtime.currentNode)
        cluster.assertConverged(listOf(committed, majority))
        assertFalse(lost in oldLeader.stateMachine.applied)
        cluster.assertElectionSafety()
        cluster.stop()
    }

    @Test
    fun isolatedMinorityCannotElectOrCommitAndRejoinsAfterHealing() = runTest {
        val cluster = cluster("node-1", "node-2", "node-3")
        cluster.start()
        cluster.advance(this, 100.milliseconds)
        val leader = cluster.node("node-1")
        assertIs<LeaderNode>(leader.runtime.currentNode)

        val isolated = cluster.node("node-3")
        cluster.network.isolate("node-3")
        // 分断中は選挙タイムアウトを何度も迎えてもリーダーにはなれない。
        cluster.advance(this, 1.seconds)
        assertFalse(isolated.runtime.currentNode is LeaderNode)
        assertTrue(isolated.runtime.term > 1L)
        // 多数派側のリーダーは影響を受けない。
        assertIs<LeaderNode>(leader.runtime.currentNode)
        assertEquals(1L, leader.runtime.term)

        val committed = put(1)
        leader.runtime.appendCommand(committed)
        cluster.settle(this)
        assertEquals(listOf<RaftCommand>(committed), leader.stateMachine.applied)
        assertEquals(listOf<RaftCommand>(committed), cluster.node("node-2").stateMachine.applied)
        assertEquals(emptyList(), isolated.stateMachine.applied)

        // 回復すると多数派の log で収束する。
        cluster.network.heal()
        cluster.advance(this, 2.seconds)
        cluster.assertConverged(listOf(committed))
        cluster.assertElectionSafety()
        cluster.stop()
    }

    @Test
    fun fiveNodeMajorityKeepsCommittingWhileTwoNodesAreIsolated() = runTest {
        val cluster = cluster("node-1", "node-2", "node-3", "node-4", "node-5")
        cluster.start()
        cluster.advance(this, 100.milliseconds)
        val leader = cluster.node("node-1")
        assertIs<LeaderNode>(leader.runtime.currentNode)

        cluster.network.isolate("node-4", "node-5")
        cluster.advance(this, 1.seconds)
        assertFalse(cluster.node("node-4").runtime.currentNode is LeaderNode)
        assertFalse(cluster.node("node-5").runtime.currentNode is LeaderNode)
        assertIs<LeaderNode>(leader.runtime.currentNode)

        // 5 ノード中 3 ノードで過半数を維持し commit できる。
        val committed = put(1)
        leader.runtime.appendCommand(committed)
        cluster.settle(this)
        for (nodeId in listOf("node-1", "node-2", "node-3")) {
            assertEquals(listOf<RaftCommand>(committed), cluster.node(nodeId).stateMachine.applied)
        }
        assertEquals(emptyList(), cluster.node("node-4").stateMachine.applied)
        assertEquals(emptyList(), cluster.node("node-5").stateMachine.applied)

        cluster.network.heal()
        cluster.advance(this, 2.seconds)
        cluster.assertConverged(listOf(committed))
        cluster.assertElectionSafety()
        cluster.stop()
    }

    private suspend fun TestScope.cluster(vararg nodeIds: String): PartitionCluster {
        val network = PartitionNetwork(nodeIds.toSet())
        val local = LocalRaftTransport()
        val nodes = nodeIds.associateWith { nodeId ->
            val transport = PartitionedTransport(nodeId, network, local)
            val volatileState = RaftVolatileState()
            val log = MemoryRaftLog()
            val stateMachine = RecordingStateMachine()
            lateinit var runtime: RaftRuntime
            val timer = CoroutineRaftTimer(
                scope = this,
                // 最も小さい値を持つ node-1 が最初の選挙を起こす。
                electionTimeoutProvider = { 100.milliseconds * nodeIds.indexOf(nodeId).plus(1) },
                heartbeatInterval = HEARTBEAT,
                onTimeout = { event ->
                    when (event) {
                        RaftTimeoutEvent.Election -> runtime.onElectionTimeout()
                        RaftTimeoutEvent.Heartbeat -> runtime.onHeartbeatTimeout()
                    }
                },
            )
            val follower = RaftNodeBuilder(
                nodeId = nodeId,
                peerIds = nodeIds.toSet() - nodeId,
                persistentStateStore = MemoryRaftPersistentStateStore(RaftPersistentState()),
                volatileState = volatileState,
                log = log,
                stateMachine = stateMachine,
                timer = timer,
            ).build()
            runtime = RaftRuntime(follower, transport)
            local.register(nodeId, runtime)
            PartitionNode(runtime, volatileState, log, stateMachine, transport)
        }
        return PartitionCluster(nodes, network)
    }

    private fun put(value: Int): RaftCommand = RaftCommand.Put(byteArrayOf(value.toByte()), byteArrayOf(value.toByte()))

    /** ノード対ごとの分断を保持する。分断は双方向に RPC を落とす。 */
    private class PartitionNetwork(private val nodeIds: Set<String>) {
        private val cuts = mutableSetOf<Set<String>>()

        fun isolate(vararg nodes: String) {
            val isolated = nodes.toSet()
            for (a in isolated) {
                for (b in nodeIds - isolated) {
                    cuts += setOf(a, b)
                }
            }
        }

        fun heal() {
            cuts.clear()
        }

        fun connected(from: String, to: String): Boolean = setOf(from, to) !in cuts
    }

    /** 自ノードから peer への RPC が分断で届かない場合は peer 不在として扱う。 */
    private class PartitionedTransport(
        private val self: String,
        private val network: PartitionNetwork,
        private val delegate: RaftTransport,
    ) : RaftTransport {
        /** (投票者, term, 候補) の票の付与記録。選挙安全性の検証に使う。 */
        val grantedVotes = mutableListOf<Triple<String, Long, String>>()

        /** 自ノードがリーダーとして送った AppendEntries の (term, leaderId)。 */
        val leaderTerms = mutableListOf<Pair<Long, String>>()

        private fun guard(peerId: String) {
            if (!network.connected(self, peerId)) throw RaftPeerUnavailableException(peerId)
        }

        override suspend fun requestVote(peerId: String, request: RequestVoteRequest): RequestVoteResponse {
            guard(peerId)
            val response = delegate.requestVote(peerId, request)
            if (response.voteGranted) grantedVotes += Triple(peerId, response.term, request.candidateId)
            return response
        }

        override suspend fun appendEntries(peerId: String, request: AppendEntriesRequest): AppendEntriesResponse {
            guard(peerId)
            leaderTerms += request.term to request.leaderId
            return delegate.appendEntries(peerId, request)
        }

        override suspend fun installSnapshot(peerId: String, request: InstallSnapshotRequest): InstallSnapshotResponse {
            guard(peerId)
            return delegate.installSnapshot(peerId, request)
        }

        override suspend fun installSnapshotChunk(peerId: String, chunk: InstallSnapshotChunk): InstallSnapshotChunkResponse {
            guard(peerId)
            return delegate.installSnapshotChunk(peerId, chunk)
        }

        override suspend fun timeoutNow(peerId: String, request: TimeoutNowRequest): TimeoutNowResponse {
            guard(peerId)
            return delegate.timeoutNow(peerId, request)
        }
    }

    private class PartitionNode(
        val runtime: RaftRuntime,
        val volatileState: RaftVolatileState,
        val log: MemoryRaftLog,
        val stateMachine: RecordingStateMachine,
        val transport: PartitionedTransport,
    ) {
        /** 先頭から末尾までの任期の列。log の同一性の比較に使う。 */
        suspend fun logTerms(): List<Long> = (1L..log.lastIndex()).map { checkNotNull(log.get(it)).term }
    }

    private class PartitionCluster(
        val nodes: Map<String, PartitionNode>,
        val network: PartitionNetwork,
    ) {
        fun node(nodeId: String): PartitionNode = nodes.getValue(nodeId)

        suspend fun start() {
            nodes.values.forEach { it.runtime.start() }
        }

        suspend fun stop() {
            nodes.values.forEach { it.runtime.stop() }
        }

        /** リーダーの commit 確定後、フォロワーへの伝播と適用が終わるまで仮想時間を進める。 */
        suspend fun settle(scope: TestScope) {
            advance(scope, HEARTBEAT * 4)
        }

        /** 仮想時間を [duration] だけ進めて、期限の来たタイマーと RPC をすべて処理する。 */
        suspend fun advance(scope: TestScope, duration: Duration) {
            scope.advanceTimeBy(duration)
            scope.runCurrent()
        }

        fun assertApplied(vararg commands: RaftCommand) {
            for (node in nodes.values) {
                assertEquals(commands.toList(), node.stateMachine.applied)
            }
        }

        /**
         * 全ノードが同じ log に収束し、リーダーが 1 台で、適用履歴が一致すること。
         * リーダー就任ごとに no-op が 1 件入るため、commit 位置は履歴長ではなく全ノードの一致で確認する。
         */
        suspend fun assertConverged(expected: List<RaftCommand>) {
            val leaders = nodes.values.filter { it.runtime.currentNode is LeaderNode }
            assertEquals(1, leaders.size, "exactly one leader expected")
            val reference = leaders.single()
            val referenceTerms = reference.logTerms()
            val referenceApplied = reference.volatileState.lastApplied
            for (node in nodes.values) {
                val nodeId = node.runtime.currentNode.nodeId
                assertEquals(expected, node.stateMachine.applied, "applied on $nodeId")
                assertEquals(referenceApplied, node.volatileState.lastApplied, "lastApplied on $nodeId")
                assertEquals(node.volatileState.lastApplied, node.volatileState.commitIndex, "commitIndex on $nodeId")
                assertEquals(referenceTerms, node.logTerms(), "log terms on $nodeId")
            }
        }

        /**
         * 選挙安全性: 各投票者は同じ任期で高々 1 人の候補に票を与え、各任期のリーダーは 1 台。
         * 分断で投票者ごとに任期がずれても、同じ任期を複数の候補が過半数で獲得することはない。
         */
        fun assertElectionSafety() {
            val granted = nodes.values.flatMap { it.transport.grantedVotes }
            granted.groupBy { it.first to it.second }.forEach { (voterAndTerm, votes) ->
                val candidates = votes.map { it.third }.toSet()
                assertEquals(1, candidates.size, "voter ${voterAndTerm.first} granted multiple candidates in term ${voterAndTerm.second}: $candidates")
            }
            val leaders = nodes.values.flatMap { it.transport.leaderTerms }.toSet()
            leaders.groupBy({ it.first }, { it.second }).forEach { (term, ids) ->
                assertEquals(1, ids.toSet().size, "term $term had multiple leaders: ${ids.toSet()}")
            }
        }
    }

    private class RecordingStateMachine : RaftStateMachine {
        val applied = mutableListOf<RaftCommand>()

        override suspend fun apply(command: RaftCommand) {
            applied.add(command)
        }
    }

    private companion object {
        val HEARTBEAT = 40.milliseconds
    }
}
