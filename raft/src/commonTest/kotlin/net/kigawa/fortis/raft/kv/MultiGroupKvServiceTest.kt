package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RaftGroupManager
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs

class MultiGroupKvServiceTest {
    // 境界は "m\u0000"。単一バイトの prefix "m" はこの境界を跨ぐ。
    private val boundary = byteArrayOf(0x6D, 0x00)
    private val left = RangeMetadata(KeyRange("left", null, boundary))
    private val right = RangeMetadata(KeyRange("right", boundary, null))
    private val router = MultiRaftRouter.fromMetadata(listOf(right, left))
    private val resolver = RaftPeerResolver { RaftPeerAddress("127.0.0.1", 1) }

    @Test
    fun routesSingleKeyOperationsToTheOwningRange() = runTest {
        val service = fixture().service
        val principal = PRINCIPAL

        // 値は requestId から作る（lookup の digest が一致するように）
        assertIs<KvResponse.Stored>(service.handle(principal, submit("r1", "alpha")))
        assertIs<KvResponse.Stored>(service.handle(principal, submit("r2", "zeta")))

        val leftValue = assertIs<KvResponse.Value>(service.handle(principal, get("g1", "alpha")))
        assertContentEquals("vr1".encodeToByteArray(), leftValue.value)
        val rightValue = assertIs<KvResponse.Value>(service.handle(principal, get("g2", "zeta")))
        assertContentEquals("vr2".encodeToByteArray(), rightValue.value)
        assertIs<KvResponse.Absent>(service.handle(principal, get("g3", "beta")))
        assertIs<KvResponse.Found>(service.handle(principal, lookup("r1", "alpha")))
    }

    @Test
    fun rejectsBatchesAndPrefixesThatSpanRanges() = runTest {
        val service = fixture().service
        val principal = PRINCIPAL

        val crossRange = service.handle(principal, submit("r1", "alpha", "a", "zeta"))
        assertInvalid(crossRange)

        // 境界を跨ぐ prefix（"m" は left 末尾と right 先頭にまたがる）
        val spanning = service.handle(principal, KvRequest.Scan("s1", byteArrayOf(0x6D), 0L, null, 10))
        assertInvalid(spanning)
        assertInvalid(service.handle(principal, KvRequest.Scan("s2", byteArrayOf(), 0L, null, 10)))

        // 単一レンジに収まる prefix はそのレンジへ振り分けられる
        assertIs<KvResponse.ScanPage>(service.handle(principal, KvRequest.Scan("s3", "al".encodeToByteArray(), 0L, null, 10)))
        assertIs<KvResponse.ScanPage>(service.handle(principal, KvRequest.Scan("s4", "ze".encodeToByteArray(), 0L, null, 10)))
    }

    @Test
    fun delegatesRangeScanAndAuthorizesPrincipals() = runTest {
        val fixture = fixture()
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("r1", "alpha")))
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("r2", "zeta")))

        val page = assertIs<KvResponse.RangeScanPage>(
            fixture.service.handle(PRINCIPAL, KvRequest.RangeScan("rs1", null, null, byteArrayOf(), null, null, 10)),
        )
        assertEquals(listOf("left", "right"), page.entries.map { it.rangeId })
        assertEquals(setOf("left", "right"), page.revisions.keys)

        val denied = service(fixture).handle("intruder", get("g1", "alpha"))
        assertEquals(KvErrorCode.PERMISSION_DENIED, assertIs<KvResponse.Error>(denied).code)
        val anonymous = fixture.service.handle("", get("g2", "alpha"))
        assertEquals(KvErrorCode.UNAUTHENTICATED, assertIs<KvResponse.Error>(anonymous).code)
    }

    @Test
    fun singleRangeConfigurationAcceptsWholeKeyScans() = runTest {
        // レンジが 1 つしかない構成では、跨ぎ得るレンジがないので空 prefix の Scan もそのまま処理される
        val service = fixture(listOf(RangeMetadata(KeyRange("only", null, null)))).service
        assertIs<KvResponse.Stored>(service.handle(PRINCIPAL, submit("r1", "alpha", "zeta")))
        assertIs<KvResponse.ScanPage>(service.handle(PRINCIPAL, KvRequest.Scan("s1", byteArrayOf(), 0L, null, 10)))
    }

    private fun service(fixture: Fixture): KvService = fixture.service

    private fun assertInvalid(response: KvResponse) {
        val error = assertIs<KvResponse.Error>(response)
        assertEquals(KvErrorCode.INVALID_ARGUMENT, error.code)
    }

    private fun submit(requestId: String, vararg keys: String): KvRequest.Submit = KvRequest.Submit(
        requestId,
        KvConditionalBatch(
            conditions = emptyList(),
            mutations = keys.map { KvMutation.Put(it.encodeToByteArray(), "v$requestId".encodeToByteArray()) },
        ),
    )

    private fun lookup(requestId: String, vararg keys: String): KvRequest.Lookup = KvRequest.Lookup(
        requestId,
        KvConditionalBatch(
            conditions = emptyList(),
            mutations = keys.map { KvMutation.Put(it.encodeToByteArray(), "v$requestId".encodeToByteArray()) },
        ),
    )

    private fun get(requestId: String, key: String) = KvRequest.GetWithRevision(requestId, key.encodeToByteArray())

    private suspend fun TestScope.fixture(ranges: List<RangeMetadata> = listOf(left, right)): Fixture {
        val manager = RaftGroupManager("n1", resolver)
        val router = MultiRaftRouter.fromMetadata(ranges)
        val runtimes = mutableMapOf<String, RaftRuntime>()
        for (meta in ranges) {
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
        val groups = runtimes.mapValues { (_, runtime) -> SingleGroupKvService(runtime) }
        val service = MultiGroupKvService(
            router,
            groups,
            MultiRangeKvService(manager, router),
            allowedPrincipals = setOf(PRINCIPAL),
        )
        return Fixture(service)
    }

    private class Fixture(val service: KvService)

    private companion object {
        const val PRINCIPAL = "multi-range-test"
    }
}
