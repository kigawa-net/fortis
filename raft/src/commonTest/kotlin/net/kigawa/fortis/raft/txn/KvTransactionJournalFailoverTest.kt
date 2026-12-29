package net.kigawa.fortis.raft.txn

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.RaftPersistentState
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.append.AppendEntriesRequest
import net.kigawa.fortis.raft.append.AppendEntriesResponse
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.log.RaftLog
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.raft.vote.RequestVoteRequest
import net.kigawa.fortis.raft.vote.RequestVoteResponse
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.coroutines.CoroutineContext
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

class KvTransactionJournalFailoverTest {
    private val first = byteArrayOf(1)
    private val remote = byteArrayOf(20)
    private val old = byteArrayOf(40)
    private val updated = byteArrayOf(41)
    private val table = MultiRaftRouter.fromMetadata(
        listOf(
            RangeMetadata(KeyRange("left", null, byteArrayOf(10))),
            RangeMetadata(KeyRange("right", byteArrayOf(10), null)),
        ),
    )

    @Test
    fun preparedTransactionRecoversAfterJournalLeaderFailover() = runTest {
        val left = singleNode("left")
        val right = singleNode("right")
        left.runtime.onElectionTimeout()
        right.runtime.onElectionTimeout()

        val local = LocalRaftTransport()
        val transport = BlockingTransport(local)
        val journalIds = listOf("journal-1", "journal-2", "journal-3")
        val journal = journalIds.associateWith { id ->
            groupNode(id, (journalIds - id).toSet(), transport, backgroundScope.coroutineContext)
        }
        for ((id, node) in journal) local.register(id, node.runtime)

        val oldLeader = journal.getValue("journal-1")
        oldLeader.runtime.onElectionTimeout()
        assertIs<LeaderNode>(oldLeader.runtime.currentNode)
        oldLeader.runtime.onHeartbeatTimeout()

        val coordinator = KvTransactionCoordinator(
            table,
            mapOf("left" to left.runtime, "right" to right.runtime),
            oldLeader.runtime,
        )
        val txn = coordinator.begin()
        txn.write(first, old)
        txn.write(remote, old)
        oldLeader.log.beforeAppend = { entry ->
            if (entry.journalPhase() == JournalPhase.COMMIT_DECIDED) throw SimulatedCrash()
        }
        assertFailsWith<SimulatedCrash> { txn.commit() }
        // PREPARED 記録をフォロワーへ複製・適用させてから旧リーダーを切り離す。
        oldLeader.runtime.onHeartbeatTimeout()
        transport.unavailablePeers.add("journal-1")

        val newLeader = journal.getValue("journal-2")
        newLeader.runtime.onElectionTimeout()
        assertIs<LeaderNode>(newLeader.runtime.currentNode)
        newLeader.runtime.onHeartbeatTimeout()

        val recovery = KvTransactionCoordinator(
            table,
            mapOf("left" to left.runtime, "right" to right.runtime),
            newLeader.runtime,
        )
        assertEquals(
            KvTransactionRecord(txn.id, KvTransactionState.PREPARED, false),
            recovery.record(txn.id),
        )
        assertEquals(
            KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, true),
            recovery.recover(),
        )
        assertContentEquals(old, left.machine.get(first))
        assertContentEquals(old, right.machine.get(remote))

        for (node in journal.values) node.runtime.stop()
        left.runtime.stop()
        right.runtime.stop()
    }

    @Test
    fun committedTransactionRemainsConsistentAfterRangeLeaderFailover() = runTest {
        val leftLocal = LocalRaftTransport()
        val leftTransport = BlockingTransport(leftLocal)
        val leftIds = listOf("left-1", "left-2", "left-3")
        val left = leftIds.associateWith { id ->
            groupNode(id, (leftIds - id).toSet(), leftTransport, backgroundScope.coroutineContext)
        }
        for ((id, node) in left) leftLocal.register(id, node.runtime)
        val oldLeader = left.getValue("left-1")
        oldLeader.runtime.onElectionTimeout()
        assertIs<LeaderNode>(oldLeader.runtime.currentNode)
        oldLeader.runtime.onHeartbeatTimeout()

        val right = singleNode("right")
        right.runtime.onElectionTimeout()
        val journal = singleNode("journal")
        journal.runtime.onElectionTimeout()

        val coordinator = KvTransactionCoordinator(
            table,
            mapOf("left" to oldLeader.runtime, "right" to right.runtime),
            journal.runtime,
        )
        val txn = coordinator.begin()
        txn.write(first, old)
        txn.write(remote, old)
        assertTrue(txn.commit())
        oldLeader.runtime.onHeartbeatTimeout()
        leftTransport.unavailablePeers.add("left-1")

        val newLeader = left.getValue("left-2")
        newLeader.runtime.onElectionTimeout()
        assertIs<LeaderNode>(newLeader.runtime.currentNode)
        newLeader.runtime.onHeartbeatTimeout()

        val recovery = KvTransactionCoordinator(
            table,
            mapOf("left" to newLeader.runtime, "right" to right.runtime),
            journal.runtime,
        )
        assertEquals(
            KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, true),
            recovery.record(txn.id),
        )
        assertNull(recovery.recover())
        assertContentEquals(old, newLeader.machine.get(first))
        assertContentEquals(old, right.machine.get(remote))

        val next = recovery.begin()
        assertContentEquals(old, next.read(first))
        assertContentEquals(old, next.read(remote))
        next.write(first, updated)
        assertTrue(next.commit())
        assertContentEquals(updated, newLeader.machine.get(first))
        assertContentEquals(old, right.machine.get(remote))

        for (node in left.values) node.runtime.stop()
        right.runtime.stop()
        journal.runtime.stop()
    }

    private suspend fun TestScope.singleNode(id: String): Node {
        val log = HookLog(MemoryRaftLog())
        val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
        val node = RaftNodeBuilder(
            nodeId = id,
            peerIds = emptySet(),
            persistentStateStore = MemoryRaftPersistentStateStore(),
            volatileState = RaftVolatileState(),
            log = log,
            stateMachine = machine,
        ).build()
        val runtime = RaftRuntime(node, LocalRaftTransport(), backgroundScope.coroutineContext)
        return Node(runtime, log, machine)
    }

    private suspend fun TestScope.groupNode(
        id: String,
        peers: Set<String>,
        transport: RaftTransport,
        context: CoroutineContext,
    ): Node {
        val log = HookLog(MemoryRaftLog())
        val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
        val node = RaftNodeBuilder(
            nodeId = id,
            peerIds = peers,
            persistentStateStore = MemoryRaftPersistentStateStore(RaftPersistentState(0)),
            volatileState = RaftVolatileState(),
            log = log,
            stateMachine = machine,
        ).build()
        val runtime = RaftRuntime(node, transport, context)
        return Node(runtime, log, machine)
    }

    private fun RaftLogEntry.journalPhase(): JournalPhase? {
        val batch = command as? RaftCommand.ConditionalBatch ?: return null
        val mutation = batch.request.mutations.firstOrNull() as? KvMutation.Put ?: return null
        return JournalRecord.decode(mutation.value).phase
    }

    private data class Node(
        val runtime: RaftRuntime,
        val log: HookLog,
        val machine: StorageEngineStateMachine,
    )

    private class HookLog(private val delegate: RaftLog) : RaftLog by delegate {
        var beforeAppend: suspend (RaftLogEntry) -> Unit = {}

        override suspend fun append(entry: RaftLogEntry) {
            beforeAppend(entry)
            delegate.append(entry)
        }
    }

    private class BlockingTransport(private val delegate: LocalRaftTransport) : RaftTransport {
        val unavailablePeers = mutableSetOf<String>()

        override suspend fun requestVote(peerId: String, request: RequestVoteRequest): RequestVoteResponse {
            if (peerId in unavailablePeers) throw RaftPeerUnavailableException(peerId)
            return delegate.requestVote(peerId, request)
        }

        override suspend fun appendEntries(peerId: String, request: AppendEntriesRequest): AppendEntriesResponse {
            if (peerId in unavailablePeers) throw RaftPeerUnavailableException(peerId)
            return delegate.appendEntries(peerId, request)
        }
    }

    private class SimulatedCrash : RuntimeException()
}
