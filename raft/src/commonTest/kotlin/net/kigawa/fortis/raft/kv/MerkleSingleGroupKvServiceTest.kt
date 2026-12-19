package net.kigawa.fortis.raft.kv

import kotlin.coroutines.CoroutineContext
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.raft.MerkleKvStateMachine
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftPersistentState
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore

class MerkleSingleGroupKvServiceTest {
    private val key = "t/a".encodeToByteArray()
    private val value = "v1".encodeToByteArray()
    private val principal = "recl"

    private fun batch(vararg mutations: KvMutation) =
        KvConditionalBatch(conditions = emptyList(), mutations = mutations.toList())

    @Test
    fun submitAndReadServeLatestValueAndRevision() = runTest {
        val runtime = leaderRuntime(backgroundScope.coroutineContext)
        val service = MerkleSingleGroupKvService(runtime)

        assertEquals(
            KvResponse.Absent,
            service.handle(principal, KvRequest.GetWithRevision("g1", key)),
        )

        val submit = assertIs<KvResponse.Stored>(
            service.handle(principal, KvRequest.Submit("s1", batch(KvMutation.Put(key, value)))),
        )
        assertEquals(KvOutcome.Applied, submit.receipt.outcome)

        val read = assertIs<KvResponse.Value>(
            service.handle(principal, KvRequest.GetWithRevision("g2", key)),
        )
        assertContentEquals(value, read.value)
        assertEquals(submit.receipt.logIndex, read.revision)

        // 削除は tombstone 経由で Absent になる
        assertIs<KvResponse.Stored>(
            service.handle(principal, KvRequest.Submit("s2", batch(KvMutation.Delete(key)))),
        )
        assertEquals(KvResponse.Absent, service.handle(principal, KvRequest.GetWithRevision("g3", key)))
    }

    @Test
    fun sameValueSharesRootAcrossKeys() = runTest {
        val runtime = leaderRuntime(backgroundScope.coroutineContext)
        val service = MerkleSingleGroupKvService(runtime)
        val otherKey = "t/b".encodeToByteArray()

        service.handle(principal, KvRequest.Submit("s1", batch(KvMutation.Put(key, value))))
        service.handle(principal, KvRequest.Submit("s2", batch(KvMutation.Put(otherKey, value))))

        val machine = runtime.currentNode.stateMachine as MerkleKvStateMachine
        val recordA = machine.getRecord(key)!!
        val recordB = machine.getRecord(otherKey)!!
        assertEquals(recordA.root, recordB.root)
    }

    @Test
    fun unsupportedOperationsAreRejectedHonestly() = runTest {
        val runtime = leaderRuntime(backgroundScope.coroutineContext)
        val service = MerkleSingleGroupKvService(runtime)

        // 条件付き batch（条件付き batch 機構は MVCC の範囲）
        val conditional = KvConditionalBatch(
            conditions = listOf(net.kigawa.fortis.raft.batch.KvCondition.Absent(key)),
            mutations = listOf(KvMutation.Put(key, value)),
        )
        assertIs<KvResponse.Unsupported>(
            service.handle(principal, KvRequest.Submit("c1", conditional)),
        )

        // 複数 mutation の原子バッチ
        assertIs<KvResponse.Unsupported>(
            service.handle(principal, KvRequest.Submit("m1", batch(KvMutation.Put(key, value), KvMutation.Delete(key)))),
        )

        // Scan / Lookup
        assertIs<KvResponse.Unsupported>(
            service.handle(principal, KvRequest.Scan("p1", "t/".encodeToByteArray(), 0L, null, 10)),
        )
        assertIs<KvResponse.Unsupported>(
            service.handle(principal, KvRequest.Lookup("l1", batch(KvMutation.Put(key, value)))),
        )
    }

    @Test
    fun followerAnswersNotLeaderInsteadOfProposing() = runTest {
        val runtime = nodeRuntime(backgroundScope.coroutineContext, elect = false)
        val service = MerkleSingleGroupKvService(runtime)

        val error = assertIs<KvResponse.Error>(
            service.handle(principal, KvRequest.Submit("s1", batch(KvMutation.Put(key, value)))),
        )
        assertEquals(KvErrorCode.NOT_LEADER, error.code)
    }

    @Test
    fun principalIsAuthenticatedAndAuthorized() = runTest {
        val runtime = leaderRuntime(backgroundScope.coroutineContext)
        val service = MerkleSingleGroupKvService(runtime, allowedPrincipals = setOf("recl"))

        assertEquals(
            KvErrorCode.UNAUTHENTICATED,
            assertIs<KvResponse.Error>(service.handle("", KvRequest.GetWithRevision("g1", key))).code,
        )
        assertEquals(
            KvErrorCode.PERMISSION_DENIED,
            assertIs<KvResponse.Error>(service.handle("intruder", KvRequest.GetWithRevision("g2", key))).code,
        )
    }

    private suspend fun leaderRuntime(context: CoroutineContext): RaftRuntime {
        val runtime = nodeRuntime(context, elect = true)
        assertIs<LeaderNode>(runtime.currentNode)
        return runtime
    }

    private suspend fun nodeRuntime(context: CoroutineContext, elect: Boolean): RaftRuntime {
        val machine = MerkleKvStateMachine(KvEngine(MemoryKvRecordStore(), MemoryMerkleNodeStore()))
        val node = RaftNodeBuilder(
            nodeId = "node-1",
            peerIds = emptySet(),
            persistentStateStore = MemoryRaftPersistentStateStore(RaftPersistentState(0)),
            volatileState = RaftVolatileState(),
            log = MemoryRaftLog(),
            stateMachine = machine,
        ).build()
        val runtime = RaftRuntime(node, LocalRaftTransport(), context)
        if (elect) runtime.onElectionTimeout()
        return runtime
    }
}
