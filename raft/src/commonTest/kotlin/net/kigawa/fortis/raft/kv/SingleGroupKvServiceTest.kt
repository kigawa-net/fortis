package net.kigawa.fortis.raft.kv

import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftPersistentState
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/** 単一 Raft Group の [SingleGroupKvService] を仮想時間で検証する（QUIC は jvmTest の統合テストで検証）。 */
class SingleGroupKvServiceTest {
    private val key = "t/a".encodeToByteArray()
    private val value = "v1".encodeToByteArray()
    private val principal = "recl"

    private fun batch(vararg mutations: KvMutation) =
        KvConditionalBatch(conditions = emptyList(), mutations = mutations.toList())

    @Test
    fun getSubmitLookupAndScanServeOneGroup() = runTest {
        val runtime = leaderRuntime(backgroundScope.coroutineContext)
        val service = SingleGroupKvService(runtime)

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

        assertIs<KvResponse.Found>(
            service.handle(principal, KvRequest.Lookup("s1", batch(KvMutation.Put(key, value)))),
        )
        // 同じ requestId・別内容 → digest 不一致（実行しない）
        assertEquals(
            KvResponse.DigestMismatch,
            service.handle(principal, KvRequest.Lookup("s1", batch(KvMutation.Put(key, "v2".encodeToByteArray())))),
        )
        // 未接触の requestId は「未実行の証明ではない」
        assertEquals(
            KvResponse.ReceiptExpiredOrUnknown,
            service.handle(principal, KvRequest.Lookup("s9", batch(KvMutation.Put(key, value)))),
        )

        // 再送は再提案せず同じ結果を返す
        val resent = assertIs<KvResponse.Stored>(
            service.handle(principal, KvRequest.Submit("s1", batch(KvMutation.Put(key, value)))),
        )
        assertEquals(submit.receipt, resent.receipt)

        val page = assertIs<KvResponse.ScanPage>(
            service.handle(principal, KvRequest.Scan("c1", "t/".encodeToByteArray(), 0L, null, 10)),
        )
        assertEquals(1, page.entries.size)
        assertContentEquals(key, page.entries.single().key)
        assertEquals(null, page.nextCursor)
        assertTrue(page.revision >= submit.receipt.logIndex)
    }

    @Test
    fun rejectedConditionIsReportedAsRejectedReceipt() = runTest {
        val runtime = leaderRuntime(backgroundScope.coroutineContext)
        val service = SingleGroupKvService(runtime)
        assertIs<KvResponse.Stored>(
            service.handle(principal, KvRequest.Submit("seed", batch(KvMutation.Put(key, value)))),
        )
        // 既に存在するキーへ Absent 条件で書く → Rejected
        val rejected = assertIs<KvResponse.Stored>(
            service.handle(
                principal,
                KvRequest.Submit(
                    "loser",
                    KvConditionalBatch(
                        conditions = listOf(KvCondition.Absent(key)),
                        mutations = listOf(KvMutation.Put(key, value)),
                    ),
                ),
            ),
        )
        val outcome = assertIs<KvOutcome.Rejected>(rejected.receipt.outcome)
        assertEquals(0, outcome.failedCondition)
        assertEquals(rejected.receipt.logIndex, outcome.raftIndex)
    }

    @Test
    fun allowListDeniesUnknownPrincipals() = runTest {
        val runtime = leaderRuntime(backgroundScope.coroutineContext)
        val service = SingleGroupKvService(runtime, allowedPrincipals = setOf("allowed"))
        val denied = assertIs<KvResponse.Error>(
            service.handle("intruder", KvRequest.GetWithRevision("g1", key)),
        )
        assertEquals(KvErrorCode.PERMISSION_DENIED, denied.code)
        assertIs<KvResponse.Stored>(
            service.handle("allowed", KvRequest.Submit("s1", batch(KvMutation.Put(key, value)))),
        )
        val noPrincipal = assertIs<KvResponse.Error>(
            service.handle("", KvRequest.GetWithRevision("g2", key)),
        )
        assertEquals(KvErrorCode.UNAUTHENTICATED, noPrincipal.code)
    }

    @Test
    fun followerAnswersNotLeaderInsteadOfProposing() = runTest {
        val runtime = nodeRuntime(backgroundScope.coroutineContext, elect = false)
        val service = SingleGroupKvService(runtime)
        for (response in listOf(
            service.handle(principal, KvRequest.Submit("s1", batch(KvMutation.Put(key, value)))),
            service.handle(principal, KvRequest.GetWithRevision("g1", key)),
            // Scan も Error(NOT_LEADER) で返す。Unavailable には leaderHint を
            // 運ぶ場所がなく、クライアントのリダイレクトが効かないため。
            service.handle(principal, KvRequest.Scan(prefix = "p/".toByteArray(), readRevision = 0L)),
        )) {
            val error = assertIs<KvResponse.Error>(response)
            assertEquals(KvErrorCode.NOT_LEADER, error.code)
        }
    }

    private suspend fun TestScope.leaderRuntime(context: CoroutineContext): RaftRuntime {
        val runtime = nodeRuntime(context, elect = true)
        return runtime
    }

    private suspend fun TestScope.nodeRuntime(context: CoroutineContext, elect: Boolean): RaftRuntime {
        val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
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
