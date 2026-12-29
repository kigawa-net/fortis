package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RaftGroupManager
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.sharding.RangeResponse
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull

class RangeScanKvApiTest {
    private val key = "alpha".encodeToByteArray()
    private val value = "v".encodeToByteArray()

    @Test
    fun rangeScanCodecRoundTripsRequestAndResponses() {
        val request = KvRequest.RangeScan(
            requestId = "r1",
            startInclusive = byteArrayOf(1),
            endExclusive = byteArrayOf(9),
            prefix = "p".encodeToByteArray(),
            readRevisions = mapOf("left" to 3L, "right" to 7L),
            cursor = byteArrayOf(4, 5),
            pageSize = 10,
        )
        val decodedRequest = assertIs<KvRequest.RangeScan>(
            KvApiCodec.decodeRequest(KvApiCodec.encodeRequest(request)),
        )
        assertEquals(request, decodedRequest)
        assertContentEquals(byteArrayOf(1), decodedRequest.startInclusive)
        assertNull(
            assertIs<KvRequest.RangeScan>(
                KvApiCodec.decodeRequest(
                    KvApiCodec.encodeRequest(
                        KvRequest.RangeScan("r2", null, null, byteArrayOf(), null, null, 1),
                    ),
                ),
            ).readRevisions,
        )

        val page = KvResponse.RangeScanPage(
            entries = listOf(KvRangeScanEntry(key, value, 5L, "left")),
            revisions = mapOf("left" to 5L, "right" to 2L),
            nextCursor = byteArrayOf(9, 8),
        )
        val responses = listOf(
            page,
            KvResponse.RangeRevisionCompacted("left", 4L),
            KvResponse.RangeRevisionUnavailable("right", 7L, 5L),
            KvResponse.RangeUnavailable("left", "NOT_LEADER"),
            KvResponse.InvalidRangeChange("left"),
        )
        for (response in responses) {
            assertEquals(response, KvApiCodec.decodeResponse(KvApiCodec.encodeResponse(response)))
        }
        val decodedPage = assertIs<KvResponse.RangeScanPage>(
            KvApiCodec.decodeResponse(KvApiCodec.encodeResponse(page)),
        )
        assertContentEquals(byteArrayOf(9, 8), decodedPage.nextCursor)
        assertEquals("left", decodedPage.entries.single().rangeId)
    }

    @Test
    fun servicePagesAcrossTwoRangesAndEnforcesPrincipal() = runTest {
        val fixture = fixture()
        fixture.put("alpha", "1")
        fixture.put("mango", "2")
        val service = MultiRangeKvService(fixture.manager, fixture.router, setOf("recl"))

        val denied = assertIs<KvResponse.Error>(
            service.handle("other", KvRequest.RangeScan("s0", null, null, byteArrayOf(), null, null, 10)),
        )
        assertEquals(KvErrorCode.PERMISSION_DENIED, denied.code)

        val first = assertIs<KvResponse.RangeScanPage>(
            service.handle("recl", KvRequest.RangeScan("s1", null, null, byteArrayOf(), null, null, 1)),
        )
        assertEquals(listOf("alpha"), first.entries.map { it.key.decodeToString() })
        assertEquals("left", first.entries.single().rangeId)
        val cursor = assertNotNull(first.nextCursor)

        val second = assertIs<KvResponse.RangeScanPage>(
            service.handle("recl", KvRequest.RangeScan("s2", null, null, byteArrayOf(), null, cursor, 1)),
        )
        assertEquals(listOf("mango"), second.entries.map { it.key.decodeToString() })
        assertEquals("right", second.entries.single().rangeId)
        assertNull(second.nextCursor)

        val unsupported = assertIs<KvResponse.Unsupported>(
            service.handle("recl", KvRequest.GetWithRevision("g1", key)),
        )
        assertNotNull(unsupported.reason)
    }

    private suspend fun TestScope.fixture(): Fixture {
        val left = RangeMetadata(KeyRange("left", null, byteArrayOf(0x6D)), epoch = 3)
        val right = RangeMetadata(KeyRange("right", byteArrayOf(0x6D), null), epoch = 4)
        val router = MultiRaftRouter.fromMetadata(listOf(right, left))
        val resolver = RaftPeerResolver { RaftPeerAddress("127.0.0.1", 1) }
        val manager = RaftGroupManager("n1", resolver)
        for (meta in listOf(left, right)) {
            val node = RaftNodeBuilder(
                "n1",
                emptySet(),
                MemoryRaftPersistentStateStore(),
                RaftVolatileState(),
                MemoryRaftLog(),
                StorageEngineStateMachine(MemoryMvccStorageEngine()),
            ).build()
            val runtime = RaftRuntime(node, LocalRaftTransport(), backgroundScope.coroutineContext)
            manager.create(meta, runtime)
            runtime.onElectionTimeout()
            assertIs<LeaderNode>(runtime.currentNode)
        }
        return Fixture(manager, router)
    }

    private class Fixture(
        val manager: RaftGroupManager,
        val router: MultiRaftRouter,
    ) {
        suspend fun put(key: String, value: String) {
            val keyBytes = key.encodeToByteArray()
            val route = router.routeWithEpoch(keyBytes)
            assertIs<RangeResponse.Success<*>>(manager.put(route, keyBytes, value.encodeToByteArray()))
        }
    }
}
