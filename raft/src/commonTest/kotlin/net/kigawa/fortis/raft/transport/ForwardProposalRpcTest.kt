package net.kigawa.fortis.raft.transport

import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvOutcome
import net.kigawa.fortis.raft.kv.KvReceipt
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.fail

/**
 * 提案転送（docs/kv-transaction-protocol.md 5 節 案 2）の RPC 処理。
 * ハンドラが転送要求を受け口に渡すこと、受け口が無い・自己宛ての構成でも
 * 型付きの応答を返すこと（転送元を運搬例外にしない）を検証する。
 */
class ForwardProposalRpcTest {
    private val request = KvRequest.SubmitTxn(
        "txn-1",
        KvConditionalBatch(emptyList(), listOf(KvMutation.Put(byteArrayOf(1), byteArrayOf(2)))),
    )

    @Test
    fun handlerDelegatesForwardedProposalToTheSink() = runTest {
        val handler = handler { principal, forwarded ->
            assertEquals(PRINCIPAL, principal)
            assertEquals(this@ForwardProposalRpcTest.request, forwarded)
            KvResponse.Stored(KvReceipt(9L, KvOutcome.Applied))
        }
        val result = assertIs<RaftRpcMessage.ForwardProposalResult>(
            handler.handle(RaftRpcMessage.ForwardProposal("peer-1", PRINCIPAL, request)),
        )
        val stored = assertIs<KvResponse.Stored>(result.response)
        assertEquals(9L, stored.receipt.logIndex)
    }

    @Test
    fun handlerAnswersUnavailableWithoutASink() = runTest {
        val handler = handler(sink = null)
        val result = assertIs<RaftRpcMessage.ForwardProposalResult>(
            handler.handle(RaftRpcMessage.ForwardProposal("peer-1", PRINCIPAL, request)),
        )
        assertIs<KvResponse.Unavailable>(result.response)
    }

    @Test
    fun handlerRejectsSelfForwardedProposal() = runTest {
        // nodeId と同じ senderId はリーダー解決が自分自身に収束している兆候。処理せず拒否する
        val handler = handler { _, _ -> fail("sink must not be called") }
        val result = assertIs<RaftRpcMessage.ForwardProposalResult>(
            handler.handle(RaftRpcMessage.ForwardProposal(NODE_ID, PRINCIPAL, request)),
        )
        assertIs<KvResponse.Unavailable>(result.response)
    }

    @Test
    fun handlerPassesThePrincipalThroughUntouched() = runTest {
        // 空の principal もそのまま受け口へ渡す（認可は受け口のサービス側の責務）
        val handler = handler { principal, _ ->
            if (principal.isEmpty()) KvResponse.Error(KvErrorCode.UNAUTHENTICATED, "no principal") else fail("unexpected principal")
        }
        val result = assertIs<RaftRpcMessage.ForwardProposalResult>(
            handler.handle(RaftRpcMessage.ForwardProposal("peer-1", "", request)),
        )
        assertEquals(KvErrorCode.UNAUTHENTICATED, assertIs<KvResponse.Error>(result.response).code)
    }

    @Test
    fun forwardProposalResultIsNotARequest() = runTest {
        val handler = handler { _, _ -> fail("sink must not be called") }
        assertFailsWith<RaftTransportException> {
            handler.handle(RaftRpcMessage.ForwardProposalResult(KvResponse.OutcomeUnknown))
        }
    }

    private suspend fun handler(sink: (suspend (String, KvRequest) -> KvResponse)?): RaftRpcHandler {
        val node = RaftNodeBuilder(
            NODE_ID,
            setOf("peer-1"),
            MemoryRaftPersistentStateStore(),
            RaftVolatileState(),
            MemoryRaftLog(),
            StorageEngineStateMachine(MemoryMvccStorageEngine()),
        ).build()
        return RaftRpcHandler(RaftRuntime(node, LocalRaftTransport()), sink)
    }

    private companion object {
        const val NODE_ID = "node-1"
        const val PRINCIPAL = "forward-test"
    }
}
