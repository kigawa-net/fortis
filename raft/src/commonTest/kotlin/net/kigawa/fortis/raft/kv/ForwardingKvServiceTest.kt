package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.batch.KvMutation
import kotlin.test.Test
import kotlin.test.assertEquals

class ForwardingKvServiceTest {
    private val key = "k".encodeToByteArray()

    @Test
    fun followerSubmitIsForwardedToTheHintedLeader() = runTest {
        val forwarded = mutableListOf<Triple<String, String, KvRequest.Submit>>()
        val expected = KvResponse.Stored(KvReceipt(7, KvOutcome.Applied))
        val service = ForwardingKvService(
            delegate = KvService { _, _ -> KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", "n2") },
            nodeId = "n1",
            forward = { nodeId, principal, request ->
                forwarded += Triple(nodeId, principal, request)
                expected
            },
        )
        val request = submit()
        assertEquals(expected, service.handle("alice", request))
        assertEquals(listOf(Triple("n2", "alice", request)), forwarded)
    }

    @Test
    fun leaderSubmitIsHandledLocallyWithoutForwarding() = runTest {
        var calls = 0
        val expected = KvResponse.Stored(KvReceipt(3, KvOutcome.Applied))
        val service = ForwardingKvService(
            delegate = KvService { _, _ ->
                calls++
                expected
            },
            nodeId = "n1",
            forward = { _, _, _ -> error("must not forward") },
        )
        assertEquals(expected, service.handle("alice", submit()))
        assertEquals(1, calls)
    }

    @Test
    fun nonSubmitRequestsAreNotForwardedEvenWithAHint() = runTest {
        val response = KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", "n2")
        var calls = 0
        val service = ForwardingKvService(
            delegate = KvService { _, _ -> response },
            nodeId = "n1",
            forward = { _, _, _ ->
                calls++
                error("must not forward")
            },
        )
        assertEquals(response, service.handle("alice", KvRequest.GetWithRevision("g", key)))
        assertEquals(0, calls)
    }

    @Test
    fun forwardedRequestsAreNotForwardedAgain() = runTest {
        var calls = 0
        val response = KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", "n3")
        val service = ForwardingKvService(
            delegate = object : KvService {
                override suspend fun handle(principal: String, request: KvRequest): KvResponse = error("not called")
                override suspend fun handleForwarded(principal: String, request: KvRequest): KvResponse = response
            },
            nodeId = "n2",
            forward = { _, _, _ ->
                calls++
                error("must not forward")
            },
        )
        assertEquals(response, service.handleForwarded("alice", submit()))
        assertEquals(0, calls)
    }

    @Test
    fun selfHintAndMissingForwarderReturnNotLeaderUnchanged() = runTest {
        val selfHint = KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", "n1")
        var calls = 0
        val selfService = ForwardingKvService(
            delegate = KvService { _, _ -> selfHint },
            nodeId = "n1",
            forward = { _, _, _ ->
                calls++
                error("must not forward to self")
            },
        )
        assertEquals(selfHint, selfService.handle("alice", submit()))
        assertEquals(0, calls)

        val noHint = KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader", null)
        val noHintService = ForwardingKvService(
            delegate = KvService { _, _ -> noHint },
            nodeId = "n1",
            forward = { _, _, _ -> error("must not forward without a hint") },
        )
        assertEquals(noHint, noHintService.handle("alice", submit()))

        val noForwarder = ForwardingKvService(
            delegate = KvService { _, _ -> selfHint.copy(leaderHint = "n2") },
            nodeId = "n1",
            forward = null,
        )
        assertEquals(selfHint.copy(leaderHint = "n2"), noForwarder.handle("alice", submit()))
    }

    private fun submit(): KvRequest.Submit =
        KvRequest.Submit("r1", KvConditionalBatch(emptyList(), listOf(KvMutation.Put(key, "v".encodeToByteArray()))))
}
