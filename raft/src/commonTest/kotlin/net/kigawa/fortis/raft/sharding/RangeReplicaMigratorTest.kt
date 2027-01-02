package net.kigawa.fortis.raft.sharding

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.test.assertNull
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.meta.MetaOperationPhase
import net.kigawa.fortis.raft.meta.MetaRaft
import net.kigawa.fortis.raft.meta.ReplicaMigration
import net.kigawa.fortis.raft.meta.RebalanceController
import net.kigawa.fortis.raft.meta.RegisteredNode
import net.kigawa.fortis.raft.meta.RegisteredNodeState
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine

/**
 * レプリカ移行の実データ移動（#23）。
 *
 * - 旧レプリカを freeze して書き込みを止め、新レプリカ構成のグループへデータをコピーする
 * - tombstone は移行されず、Meta の SetReplicas でルーティングが切り替わる
 * - Meta 切替前に失敗しても、旧レプリカを残しているため同じ操作を再開できる
 */
class RangeReplicaMigratorTest {
    private val addresses = mapOf(
        "n1" to RaftPeerAddress("127.0.0.1", 9401),
        "n2" to RaftPeerAddress("127.0.0.1", 9402),
        "n3" to RaftPeerAddress("127.0.0.1", 9403),
    )
    private val resolver = RaftPeerResolver(addresses::getValue)

    @Test
    fun migratesRecordsToNewReplicasAndSwitchesMetaPlacement() = runTest {
        val fixture = fixture()
        val values = fixture.insertData()

        val controller = RebalanceController(fixture.meta, fixture.migrator)
        controller.run("op-1", listOf(ReplicaMigration(fixture.range.rangeId, "n1", "n3")))

        val switched = fixture.meta.snapshot()
        val range = switched.ranges.getValue(fixture.range.rangeId)
        assertEquals(setOf("n2", "n3"), range.replicas)
        assertEquals(1L, range.epoch)
        assertEquals(MetaOperationPhase.COMPLETED, switched.operations.getValue("op-1").phase)

        val newRoute = switched.toRouter().routeWithEpoch(key(1))
        val leader = fixture.managers.getValue("n2")
        assertContentEquals(values[1], read(leader, newRoute, key(1)))
        assertContentEquals(values[2], read(leader, newRoute, key(2)))
        assertNull(read(leader, newRoute, key(3)))

        // 旧レプリカは reconcile で破棄され、旧経路は利用不可になる
        for (manager in fixture.managers.values) {
            manager.reconcile(switched.ranges.values) { error("groups prepared by migrate") }
        }
        assertFailsWith<RangeUnavailableException> { fixture.managers.getValue("n1").get(fixture.oldRoute, key(1)) }
        assertContentEquals(values[1], read(fixture.managers.getValue("n2"), newRoute, key(1)))
        val redirect = assertIs<RedirectResponse>(fixture.managers.getValue("n3").get(newRoute, key(2)))
        assertEquals("n2", redirect.leaderId)
        assertContentEquals(values[2], read(fixture.managers.getValue(redirect.leaderId), redirect.route, key(2)))
    }

    @Test
    fun resumesIdempotentlyBeforeMetaSwitch() = runTest {
        val fixture = fixture()
        val values = fixture.insertData()
        val move = ReplicaMigration(fixture.range.rangeId, "n1", "n3")

        // COPYING 中に executor が完了したが Meta 切替前に落ちた状態を再現する
        fixture.meta.beginOperation("op-resume", listOf(move))
        fixture.meta.advanceOperation("op-resume", MetaOperationPhase.PLANNED, MetaOperationPhase.COPYING)
        fixture.migrator.migrate(move)
        assertEquals(setOf("n1", "n2"), fixture.meta.snapshot().ranges.getValue(fixture.range.rangeId).replicas)
        assertEquals(MetaOperationPhase.COPYING, fixture.meta.snapshot().operations.getValue("op-resume").phase)

        RebalanceController(fixture.meta, fixture.migrator).resume("op-resume")
        val switched = fixture.meta.snapshot()
        assertEquals(setOf("n2", "n3"), switched.ranges.getValue(fixture.range.rangeId).replicas)
        assertEquals(MetaOperationPhase.COMPLETED, switched.operations.getValue("op-resume").phase)
        val newRoute = switched.toRouter().routeWithEpoch(key(1))
        assertContentEquals(values[1], read(fixture.managers.getValue("n2"), newRoute, key(1)))
        assertContentEquals(values[2], read(fixture.managers.getValue("n2"), newRoute, key(2)))
        assertNull(read(fixture.managers.getValue("n2"), newRoute, key(3)))
    }

    @Test
    fun drainsTransactionsBeforeFreeze() = runTest {
        lateinit var fixture: Fixture
        var drains = 0
        var activeDuringDrain = false
        fixture = fixture(
            drainTransactions = {
                drains++
                // freeze 前なので旧レンジへの書き込みがまだ通る。ここで書いた値も移行対象になる。
                activeDuringDrain =
                    fixture.managers.getValue("n1").put(fixture.oldRoute, key(9), byteArrayOf(9)) is RangeResponse.Success<*>
            },
        )
        val values = fixture.insertData()

        RebalanceController(fixture.meta, fixture.migrator)
            .run("op-drain", listOf(ReplicaMigration(fixture.range.rangeId, "n1", "n3")))

        assertEquals(1, drains)
        assertTrue(activeDuringDrain)
        val switched = fixture.meta.snapshot()
        val newRoute = switched.toRouter().routeWithEpoch(key(1))
        val leader = fixture.managers.getValue("n2")
        // insertData の 2 件 + drain 中の書き込み 1 件が移行される
        assertContentEquals(values[1], read(leader, newRoute, key(1)))
        assertContentEquals(values[2], read(leader, newRoute, key(2)))
        assertContentEquals(byteArrayOf(9), read(leader, newRoute, key(9)))
        assertNull(read(leader, newRoute, key(3)))
    }

    private suspend fun TestScope.fixture(
        drainTransactions: suspend () -> Unit = {},
    ): Fixture {
        val channel = InMemoryRaftRpcChannel()
        val managers = listOf("n1", "n2", "n3").associateWith { nodeId ->
            RaftGroupManager(nodeId, resolver).also { manager -> channel.registerGroupManager(manager) }
        }
        val meta = MetaRaft.open(
            "meta", "meta", RpcRaftTransport(channel),
            coroutineContext = backgroundScope.coroutineContext,
        )
        meta.bootstrap()
        for (nodeId in managers.keys) {
            meta.registerNode(RegisteredNode(nodeId, "$nodeId:9000", RegisteredNodeState.ACTIVE, 0))
        }
        val range = RangeMetadata(KeyRange("all", null, null), replicas = setOf("n1", "n2"))
        meta.putRange(range)
        val oldRoute = meta.snapshot().toRouter().routeWithEpoch(key(1))
        val first = newRuntime(managers.getValue("n1"), range, channel, peers = setOf("n2"))
        managers.getValue("n1").create(range, first)
        val second = newRuntime(managers.getValue("n2"), range, channel, peers = setOf("n1"))
        managers.getValue("n2").create(range, second)
        first.onElectionTimeout()

        val migrator = RangeReplicaMigrator(
            managers = managers,
            meta = meta,
            prepareReplica = { target ->
                val created = target.replicas.associateWith { nodeId ->
                    newRuntime(managers.getValue(nodeId), target, channel, peers = target.replicas - nodeId)
                }
                for ((nodeId, runtime) in created) {
                    managers.getValue(nodeId).create(target, runtime)
                }
                // 新レプリカの先頭をリーダーにする
                created.getValue(target.replicas.first()).onElectionTimeout()
            },
            drainTransactions = drainTransactions,
        )
        return Fixture(meta, managers, range, oldRoute, migrator)
    }

    private inner class Fixture(
        val meta: MetaRaft,
        val managers: Map<String, RaftGroupManager>,
        val range: RangeMetadata,
        val oldRoute: RangeRoute,
        val migrator: RangeReplicaMigrator,
    ) {
        suspend fun insertData(): Map<Int, ByteArray> {
            val values = mapOf(1 to byteArrayOf(1, 2, 3), 2 to byteArrayOf(4, 5, 6))
            for ((id, value) in values) {
                assertIs<RangeResponse.Success<*>>(managers.getValue("n1").put(oldRoute, key(id), value))
            }
            assertIs<RangeResponse.Success<*>>(managers.getValue("n1").delete(oldRoute, key(3)))
            return values
        }
    }

    private suspend fun read(manager: RaftGroupManager, route: RangeRoute, key: ByteArray): ByteArray? =
        assertIs<RangeResponse.Success<ByteArray?>>(manager.get(route, key)).value

    private suspend fun TestScope.newRuntime(
        manager: RaftGroupManager,
        metadata: RangeMetadata,
        channel: InMemoryRaftRpcChannel,
        peers: Set<String>,
    ): RaftRuntime {
        val node = RaftNodeBuilder(
            manager.nodeId, peers, MemoryRaftPersistentStateStore(), RaftVolatileState(),
            MemoryRaftLog(), StorageEngineStateMachine(MemoryMvccStorageEngine()),
        ).build()
        val transport = RpcRaftTransport.forGroup(metadata.rangeId.value, channel)
        return RaftRuntime(node, transport, proposalCoroutineContext = backgroundScope.coroutineContext)
    }

    private fun key(value: Int): ByteArray = byteArrayOf(value.toByte())
}
