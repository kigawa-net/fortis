package net.kigawa.fortis.raft.scan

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
import kotlin.test.assertNull

class MultiRangeScanTest {
    private val left = RangeMetadata(KeyRange("left", null, byteArrayOf(0x6D)), epoch = 3)
    private val right = RangeMetadata(KeyRange("right", byteArrayOf(0x6D), null), epoch = 4)
    private val router = MultiRaftRouter.fromMetadata(listOf(right, left))
    private val resolver = RaftPeerResolver { RaftPeerAddress("127.0.0.1", 1) }

    @Test
    fun pagesAcrossTwoRangesInKeyOrder() = runTest {
        val fixture = fixture()
        fixture.put("alpha", "1")
        fixture.put("beta", "2")
        fixture.put("mango", "3")
        fixture.put("zeta", "4")

        val first = assertIs<RangeScanResult.Page>(
            fixture.client.scan(router, RangeScanRequest(pageSize = 2)),
        )
        assertEquals(listOf("alpha", "beta"), first.entries.map(::keyString))
        assertEquals(listOf("left", "left"), first.entries.map { it.rangeId })
        assertEquals(setOf("left", "right"), first.revisions.keys)
        val cursor = first.nextCursor
        checkNotNull(cursor)

        val second = assertIs<RangeScanResult.Page>(
            fixture.client.scan(router, RangeScanRequest(cursor = cursor, pageSize = 2)),
        )
        assertEquals(listOf("mango", "zeta"), second.entries.map(::keyString))
        assertEquals(listOf("right", "right"), second.entries.map { it.rangeId })
        assertNull(second.nextCursor)
        assertEquals(first.revisions, second.revisions)
    }

    @Test
    fun fixedRevisionsHideLaterUpdatesAndInserts() = runTest {
        val fixture = fixture()
        fixture.put("alpha", "a1")
        fixture.put("beta", "b1")
        fixture.put("mango", "m1")
        fixture.put("zeta", "z1")

        val first = assertIs<RangeScanResult.Page>(
            fixture.client.scan(router, RangeScanRequest(pageSize = 1)),
        )
        assertEquals(listOf("alpha"), first.entries.map(::keyString))
        var cursor = checkNotNull(first.nextCursor)

        // 初回ページ確定後に更新・挿入しても、固定 revision の continuation には見えない
        fixture.put("alpha", "a2")
        fixture.put("aa", "aa1")
        fixture.put("zeta", "z2")
        fixture.put("n", "n1")

        val seen = mutableListOf<String>()
        while (true) {
            val page = assertIs<RangeScanResult.Page>(
                fixture.client.scan(router, RangeScanRequest(cursor = cursor, pageSize = 1)),
            )
            seen += page.entries.map(::keyString)
            if (page.entries.any { keyString(it) == "zeta" }) {
                assertContentEquals("z1".encodeToByteArray(), page.entries.first().value)
            }
            if (page.nextCursor == null) break
            cursor = page.nextCursor
        }
        assertEquals(listOf("beta", "mango", "zeta"), seen)
    }

    @Test
    fun prefixLimitsScanToMatchingKeys() = runTest {
        val fixture = fixture()
        fixture.put("alpha", "1")
        fixture.put("beta", "2")
        fixture.put("bingo", "3")
        fixture.put("mango", "4")

        val page = assertIs<RangeScanResult.Page>(
            fixture.client.scan(router, RangeScanRequest(prefix = "bi".encodeToByteArray(), pageSize = 10)),
        )
        assertEquals(listOf("bingo"), page.entries.map(::keyString))
        assertNull(page.nextCursor)
    }

    @Test
    fun rejectsTamperedCursorAndMismatchedBounds() = runTest {
        val fixture = fixture()
        fixture.put("alpha", "1")
        fixture.put("mango", "2")
        val first = assertIs<RangeScanResult.Page>(
            fixture.client.scan(router, RangeScanRequest(pageSize = 1)),
        )
        val cursor = checkNotNull(first.nextCursor)
        val bytes = cursor.toBytes()
        bytes[bytes.size - 1] = (bytes[bytes.size - 1].toInt() xor 1).toByte()
        assertIs<RangeScanResult.InvalidCursor>(
            fixture.client.scan(router, RangeScanRequest(cursor = OpaqueCursor(bytes), pageSize = 1)),
        )
        assertIs<RangeScanResult.InvalidCursor>(
            fixture.client.scan(
                router,
                RangeScanRequest(startInclusive = "a".encodeToByteArray(), cursor = cursor, pageSize = 1),
            ),
        )
    }

    @Test
    fun rejectsContinuationAfterPlacementEpochChange() = runTest {
        val fixture = fixture()
        fixture.put("alpha", "1")
        fixture.put("mango", "2")
        val first = assertIs<RangeScanResult.Page>(
            fixture.client.scan(router, RangeScanRequest(pageSize = 1)),
        )
        val cursor = checkNotNull(first.nextCursor)
        fixture.manager.advancePlacementEpoch(router.routeWithEpoch("alpha".encodeToByteArray()))
        val result = assertIs<RangeScanResult.InvalidRangeChange>(
            fixture.client.scan(router, RangeScanRequest(cursor = cursor, pageSize = 1)),
        )
        assertEquals("left", result.rangeId)
    }

    private fun keyString(entry: RangeScanEntry): String = entry.key.decodeToString()

    private suspend fun TestScope.fixture(): Fixture {
        val manager = RaftGroupManager("n1", resolver)
        val runtimes = mutableMapOf<String, RaftRuntime>()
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
            runtimes[meta.rangeId.value] = runtime
        }
        return Fixture(manager, runtimes, router)
    }

    private class Fixture(
        val manager: RaftGroupManager,
        val runtimes: Map<String, RaftRuntime>,
        val router: MultiRaftRouter,
    ) {
        val client = MultiRangeScanClient(manager)

        suspend fun put(key: String, value: String) {
            val keyBytes = key.encodeToByteArray()
            val route = router.routeWithEpoch(keyBytes)
            assertIs<RangeResponse.Success<*>>(manager.put(route, keyBytes, value.encodeToByteArray()))
        }
    }
}
