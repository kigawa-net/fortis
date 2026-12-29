package net.kigawa.fortis.raft.runtime

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.RaftStateMachine
import net.kigawa.fortis.raft.follower.FollowerNode
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.transfer.TimeoutNowRequest
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState

class LeaderTransferTest {
    @Test
    fun transfersLeadershipToCaughtUpFollowerAsSeparateOperation() = runTest {
        val transport = LocalRaftTransport()
        val nodes = listOf("n1", "n2", "n3").associateWith { nodeId ->
            val node = RaftNodeBuilder(
                nodeId, setOf("n1", "n2", "n3") - nodeId,
                MemoryRaftPersistentStateStore(), RaftVolatileState(),
                MemoryRaftLog(), NoOpStateMachine(),
            ).build()
            RaftRuntime(
                node, transport, proposalCoroutineContext = backgroundScope.coroutineContext,
            ).also { transport.register(nodeId, it) }
        }
        val first = nodes.getValue("n1")
        first.onElectionTimeout()
        assertIs<LeaderNode>(first.currentNode)
        first.onHeartbeatTimeout()
        val follower = nodes.getValue("n2")

        // 古い任期の TimeoutNow は拒否される
        val stale = follower.handleTimeoutNow(TimeoutNowRequest(0, "n1"))
        assertEquals(false, stale.accepted)
        assertIs<FollowerNode>(follower.currentNode)

        first.transferLeadership("n2")
        assertIs<LeaderNode>(follower.currentNode)
        assertIs<FollowerNode>(first.currentNode)

        // 新しいリーダーで書き込みを継続できる
        val command = RaftCommand.Put(byteArrayOf(1), byteArrayOf(2))
        follower.appendCommand(command)
        val third = nodes.getValue("n3").currentNode.log
        assertEquals(command, third.get(third.lastIndex())?.command)

        // リーダーでないノードからの移行や未知ピアへの移行は拒否される
        assertFailsWith<IllegalStateException> { first.transferLeadership("n3") }
        assertFailsWith<IllegalArgumentException> { follower.transferLeadership("unknown") }
    }

    private class NoOpStateMachine : RaftStateMachine {
        override suspend fun apply(command: RaftCommand) = Unit
    }
}
