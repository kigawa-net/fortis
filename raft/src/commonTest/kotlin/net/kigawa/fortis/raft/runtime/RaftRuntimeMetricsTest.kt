package net.kigawa.fortis.raft.runtime

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.RaftStateMachine
import net.kigawa.fortis.raft.append.AppendEntriesRequest
import net.kigawa.fortis.raft.append.AppendEntriesResponse
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.logging.NoOpLogger
import net.kigawa.fortis.raft.metrics.InMemoryMetrics
import net.kigawa.fortis.raft.metrics.RaftMetrics
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.raft.vote.RequestVoteRequest
import net.kigawa.fortis.raft.vote.RequestVoteResponse
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs

/** [RaftRuntime] のメトリクス配線（提案・ReadIndex・ゲージ）を検証する。 */
class RaftRuntimeMetricsTest {
    @Test
    fun recordsProposalReadIndexAndRaftGauges() = runTest {
        val metrics = InMemoryMetrics()
        val fixture = fixture(metrics)
        fixture.runtime.onElectionTimeout()
        assertIs<LeaderNode>(fixture.runtime.currentNode)

        val receipt = fixture.runtime.propose(command(1))
        assertEquals(2L, receipt.index)
        fixture.runtime.readIndex()

        val snapshot = metrics.snapshot()
        assertEquals(1L, snapshot.counters[RaftMetrics.PROPOSALS_SUBMITTED])
        assertEquals(1L, snapshot.counters[RaftMetrics.READ_INDEX_REQUESTS])
        // リーダー就任時の NoOp と提案コマンドの2エントリが適用される。
        assertEquals(2L, snapshot.counters[RaftMetrics.APPLIED_ENTRIES])
        assertEquals(1L, snapshot.gauges[RaftMetrics.CURRENT_TERM])
        assertEquals(2L, snapshot.gauges[RaftMetrics.COMMIT_INDEX])
        assertEquals(2L, snapshot.gauges[RaftMetrics.LAST_APPLIED])
        assertEquals(1L, snapshot.counters[RaftMetrics.LEADER_CHANGES])
        assertEquals(0L, snapshot.gauges[RaftMetrics.REPLICATION_LAG])
        assertEquals(RaftMetrics.ROLE_LEADER, snapshot.gauges[RaftMetrics.CURRENT_ROLE])
        fixture.runtime.stop()
    }

    @Test
    fun roleGaugeTracksLeaderAndFollowerTransitions() = runTest {
        val metrics = InMemoryMetrics()
        val fixture = fixture(metrics)
        fixture.runtime.onElectionTimeout()
        assertEquals(
            RaftMetrics.ROLE_LEADER,
            metrics.snapshot().gauges[RaftMetrics.CURRENT_ROLE],
        )

        fixture.runtime.handleAppendEntries(
            AppendEntriesRequest(2, "node-2", 0, 0, emptyList(), 0),
        )

        val follower = metrics.snapshot()
        assertEquals(RaftMetrics.ROLE_FOLLOWER, follower.gauges[RaftMetrics.CURRENT_ROLE])
        assertEquals(2L, follower.gauges[RaftMetrics.CURRENT_TERM])
        fixture.runtime.stop()
    }

    @Test
    fun recordsReplicationLagWhenAPeerIsUnavailable() = runTest {
        val metrics = InMemoryMetrics()
        val fixture = fixture(metrics, failedPeers = setOf("node-3"))
        fixture.runtime.onElectionTimeout()
        fixture.runtime.propose(command(1))

        val snapshot = metrics.snapshot()
        assertEquals(1L, snapshot.counters[RaftMetrics.LEADER_CHANGES])
        assertEquals(2L, snapshot.gauges[RaftMetrics.REPLICATION_LAG])
        fixture.runtime.stop()
    }

    private suspend fun TestScope.fixture(
        metrics: InMemoryMetrics,
        failedPeers: Set<String> = emptySet(),
    ): Fixture {
        val state = RaftVolatileState()
        val log = MemoryRaftLog()
        val node = RaftNodeBuilder(
            "node-1",
            setOf("node-2", "node-3"),
            MemoryRaftPersistentStateStore(),
            state,
            log,
            object : RaftStateMachine {
                override suspend fun apply(command: RaftCommand) = Unit
            },
        ).withMetrics(metrics).build()
        val runtime = RaftRuntime(
            node,
            Transport(failedPeers),
            backgroundScope.coroutineContext,
            logger = NoOpLogger,
            metrics = metrics,
        )
        return Fixture(runtime)
    }

    private data class Fixture(val runtime: RaftRuntime)

    private class Transport(
        private val failedPeers: Set<String> = emptySet(),
    ) : RaftTransport {
        override suspend fun requestVote(peerId: String, request: RequestVoteRequest) =
            RequestVoteResponse(request.term, true)

        override suspend fun appendEntries(peerId: String, request: AppendEntriesRequest): AppendEntriesResponse {
            if (peerId in failedPeers) throw RaftPeerUnavailableException(peerId)
            return AppendEntriesResponse(request.term, true)
        }
    }

    private fun command(value: Int): RaftCommand =
        RaftCommand.Put(byteArrayOf(value.toByte()), byteArrayOf(10))
}
