package net.kigawa.fortis.raft.sharding

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.MerkleKvStateMachine
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.meta.MetaRaft
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.node.RaftTimer
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * split 時の実データ移行の検証（全体設計 §6/§7）。
 *
 * - 移行中は親レンジが SPLITTING で書き込み・読み取りが拒否され、Meta split 後に
 *   ルーティングが子へ切り替わる（データ欠損なし）
 * - Meta の原子 split（メタデータ切替）と `reconcile` で親が retire される
 * - tombstone は移行されない（子レンジでは不在）、Value は Content Hash で
 *   重複排除されるので移行の前後でノード数が増えない
 * - 子のリーダーが別ノードの場合もリダイレクト追従で移行が完了する
 */
class RangeSplitMigratorTest {
    private val parent = RangeMetadata(KeyRange("parent", null, null), epoch = 1)
    private val leftId = RangeId("left")
    private val rightId = RangeId("right")
    private val splitKey = key(128)
    private val addresses = mapOf(
        "n1" to RaftPeerAddress("127.0.0.1", 9201),
        "n2" to RaftPeerAddress("127.0.0.1", 9202),
    )
    private val resolver = RaftPeerResolver(addresses::getValue)

    /** ノードごとの共有ノードストア（親も子も同じ Value ならノードは増えない）。 */
    private val stores = mapOf(
        "n1" to MemoryMerkleNodeStore(),
        "n2" to MemoryMerkleNodeStore(),
    )

    @Test
    fun migrateCopiesDataBeforeMetaSplitAndSwitchesRouting() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val first = RaftGroupManager("n1", resolver)
        val second = RaftGroupManager("n2", resolver)
        channel.registerGroupManager(first)
        channel.registerGroupManager(second)
        val parentOnFirst = runtime(first, parent, channel, peers = setOf("n2"))
        runtime(second, parent, channel, peers = setOf("n1"))
        parentOnFirst.onElectionTimeout()
        assertIs<LeaderNode>(parentOnFirst.currentNode)

        // Meta に親レンジを登録し、Meta の経路と epoch を正とする
        val meta = MetaRaft.open(
            "n1", "n1", RpcRaftTransport(channel),
            coroutineContext = backgroundScope.coroutineContext,
        )
        meta.bootstrap()
        meta.putRange(parent)
        val initial = meta.snapshot()
        val parentMeta = initial.ranges.getValue(parent.rangeId)
        val parentRoute = initial.toRouter().routeWithEpoch(key(1))

        // 左右にデータを書き、Value を一部共有し、1 件削除する
        val shared = bytes(2048, seed = 7)
        val leftKeys = listOf(key(1), key(2), key(3))
        val rightKeys = listOf(key(128), key(160), key(255))
        for (entry in leftKeys + rightKeys) {
            val value = if (entry.contentEquals(key(1)) || entry.contentEquals(key(128))) {
                shared
            } else {
                bytes(64, seed = entry[0].toInt())
            }
            assertIs<RangeResponse.Success<*>>(first.put(parentRoute, entry, value))
        }
        assertIs<RangeResponse.Success<*>>(first.delete(parentRoute, key(3)))
        val nodesBefore = stores.getValue("n1").nodes.size

        // 移行: 親を SPLITTING にして全レコードを子へ転送する
        val managers = mapOf("n1" to first, "n2" to second)
        val migrator = RangeSplitMigrator(managers)
        var leftLeader: RaftRuntime? = null
        var rightLeader: RaftRuntime? = null
        val result = migrator.migrate(
            leaderNodeId = "n1",
            parent = parentRoute,
            splitKey = splitKey,
            left = leftId,
            right = rightId,
        ) { leftMeta, rightMeta ->
            // 全ノードで子グループを作り、左=n1、右=n2 をリーダーにする
            val leftRuntimes = mutableMapOf<String, RaftRuntime>()
            val rightRuntimes = mutableMapOf<String, RaftRuntime>()
            for ((nodeId, manager) in managers) {
                val peers = managers.keys - nodeId
                leftRuntimes[nodeId] = runtime(manager, leftMeta, channel, peers)
                rightRuntimes[nodeId] = runtime(manager, rightMeta, channel, peers)
            }
            leftRuntimes.getValue("n1").onElectionTimeout()
            rightRuntimes.getValue("n2").onElectionTimeout()
            leftLeader = leftRuntimes.getValue("n1")
            rightLeader = rightRuntimes.getValue("n2")
        }

        // tombstone（key 3）を除く 5 件が移動し、世代は Meta の split と一致する
        assertEquals(5, result.moved)
        assertEquals(parentMeta.epoch + 1, result.parent.epoch)
        assertEquals(parentMeta.epoch + 2, result.left.epoch)
        assertEquals(parentMeta.epoch + 2, result.right.epoch)
        assertIs<LeaderNode>(checkNotNull(leftLeader).currentNode)
        assertIs<LeaderNode>(checkNotNull(rightLeader).currentNode)

        // 移行中の親: 旧経路は世代超過、新経路は SPLITTING で拒否（リーダー・フォロワー両方）
        assertFailsWith<StaleRangeEpochException> { first.put(parentRoute, key(9), key(9)) }
        assertFailsWith<StaleRangeEpochException> { second.put(parentRoute, key(9), key(9)) }
        assertFailsWith<RangeUnavailableException> { first.put(result.parent, key(9), key(9)) }
        assertFailsWith<RangeUnavailableException> { second.get(result.parent, key(1)) }

        // beginSplit は冪等（移行の再試行用）
        val retried = first.beginSplit(result.parent)
        assertEquals(result.parent.epoch, retried.epoch)

        // Meta で原子 split を確定し、全ノードで reconcile して親を retire する
        meta.splitRange(parentMeta.rangeId, parentMeta.epoch, splitKey, leftId, rightId)
        val split = meta.snapshot()
        assertEquals(RangeState.DELETED, split.ranges.getValue(parentMeta.rangeId).state)
        for (manager in managers.values) {
            manager.reconcile(split.ranges.values) { error("children were prepared by migrate") }
        }

        // ルーティングは子へ切り替わり、全 Value が読める
        val router = split.toRouter()
        val leftRoute = router.routeWithEpoch(key(1))
        val rightRoute = router.routeWithEpoch(key(200))
        assertEquals(leftId, leftRoute.rangeId)
        assertEquals(rightId, rightRoute.rangeId)
        assertEquals(parentMeta.epoch + 2, leftRoute.epoch)
        for (entry in listOf(key(1), key(2))) {
            val expected = if (entry.contentEquals(key(1))) shared else bytes(64, seed = entry[0].toInt())
            assertContentEquals(expected, assertIs<RangeResponse.Success<ByteArray?>>(
                first.get(leftRoute, entry)).value)
        }
        // tombstone は移行されない（子レンジでは不在と同じ扱い）
        assertEquals(null, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(leftRoute, key(3))).value)
        for (entry in rightKeys) {
            val expected = if (entry.contentEquals(key(128))) shared else bytes(64, seed = entry[0].toInt())
            assertContentEquals(expected, assertIs<RangeResponse.Success<ByteArray?>>(
                second.get(rightRoute, entry)).value)
        }
        // 左のリーダーから右レンジを読むとリダイレクトされ、追従すれば読める
        val redirect = assertIs<RedirectResponse>(first.get(rightRoute, key(128)))
        assertEquals(addresses.getValue("n2"), redirect.leaderAddress)
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            second.get(redirect.route, key(128))).value)

        // 親は retire 済みで、どの経路からも使えない
        val deletedEpoch = split.ranges.getValue(parentMeta.rangeId).epoch
        assertFailsWith<RangeUnavailableException> {
            first.get(parentRoute.copy(epoch = deletedEpoch), key(1))
        }

        // 重複排除: 移行の前後でノード数が増えない（同じ Value は Content Hash で共有）
        assertEquals(nodesBefore, stores.getValue("n1").nodes.size)
        assertEquals(nodesBefore, stores.getValue("n2").nodes.size)
        assertTrue(result.moved > 0)
    }

    @Test
    fun metaBeginSplitFencesEveryReplicaBeforeMigration() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val first = RaftGroupManager("n1", resolver)
        val second = RaftGroupManager("n2", resolver)
        channel.registerGroupManager(first)
        channel.registerGroupManager(second)
        val parentOnFirst = runtime(first, parent, channel, peers = setOf("n2"))
        runtime(second, parent, channel, peers = setOf("n1"))
        parentOnFirst.onElectionTimeout()

        val meta = MetaRaft.open(
            "n1", "n1", RpcRaftTransport(channel),
            coroutineContext = backgroundScope.coroutineContext,
        )
        meta.bootstrap()
        meta.putRange(parent)
        val initial = meta.snapshot()
        val parentMeta = initial.ranges.getValue(parent.rangeId)
        val parentRoute = initial.toRouter().routeWithEpoch(key(1))

        val shared = bytes(2048, seed = 11)
        for (entry in listOf(key(1), key(2), key(128), key(200))) {
            assertIs<RangeResponse.Success<*>>(first.put(parentRoute, entry, shared))
        }

        // Meta 経由で fence を配信し、全ノードが snapshot → reconcile でローカル fence する
        // （migrator を動かす前。プロセスをまたいでもこの経路だけが効く）
        meta.beginSplit(parentMeta.rangeId, parentMeta.epoch)
        val fenced = meta.snapshot()
        val splittingMeta = fenced.ranges.getValue(parentMeta.rangeId)
        assertEquals(RangeState.SPLITTING, splittingMeta.state)
        assertEquals(parentMeta.epoch + 1, splittingMeta.epoch)
        val splittingRoute = fenced.toRouter().routeWithEpoch(key(1))
        for (manager in listOf(first, second)) {
            manager.reconcile(fenced.ranges.values) { error("no new ranges yet") }
        }
        // リーダーでもフォロワーでも、Meta 由来の fence だけで全 KV アクセスが拒否される
        assertFailsWith<StaleRangeEpochException> { first.put(parentRoute, key(9), key(9)) }
        assertFailsWith<RangeUnavailableException> { first.put(splittingRoute, key(9), key(9)) }
        assertFailsWith<RangeUnavailableException> { second.put(splittingRoute, key(9), key(9)) }
        assertFailsWith<RangeUnavailableException> { second.get(splittingRoute, key(1)) }

        // 移行（ローカル fence ループは Meta fence に対して冪等）
        val managers = mapOf("n1" to first, "n2" to second)
        val result = RangeSplitMigrator(managers).migrate(
            leaderNodeId = "n1",
            parent = parentRoute,
            splitKey = splitKey,
            left = leftId,
            right = rightId,
        ) { leftMeta, rightMeta ->
            val leftRuntimes = mutableMapOf<String, RaftRuntime>()
            val rightRuntimes = mutableMapOf<String, RaftRuntime>()
            for ((nodeId, manager) in managers) {
                val peers = managers.keys - nodeId
                leftRuntimes[nodeId] = runtime(manager, leftMeta, channel, peers)
                rightRuntimes[nodeId] = runtime(manager, rightMeta, channel, peers)
            }
            leftRuntimes.getValue("n1").onElectionTimeout()
            rightRuntimes.getValue("n2").onElectionTimeout()
        }
        assertEquals(4, result.moved)
        assertEquals(splittingMeta.epoch, result.parent.epoch)

        // Meta で原子 split（expectedEpoch = SPLITTING の世代）
        meta.splitRange(parentMeta.rangeId, result.parent.epoch, splitKey, leftId, rightId)
        val split = meta.snapshot()
        assertEquals(RangeState.DELETED, split.ranges.getValue(parentMeta.rangeId).state)
        for (manager in managers.values) {
            manager.reconcile(split.ranges.values) { error("children were prepared by migrate") }
        }

        // ルーティングが子へ切り替わり、値が読める
        val router = split.toRouter()
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(router.routeWithEpoch(key(1)), key(1))).value)
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            second.get(router.routeWithEpoch(key(200)), key(200))).value)
        // 親は retire 済みでどの経路からも使えない
        val deletedEpoch = split.ranges.getValue(parentMeta.rangeId).epoch
        assertFailsWith<RangeUnavailableException> {
            first.get(parentRoute.copy(epoch = deletedEpoch), key(1))
        }
    }

    @Test
    fun drainsTransactionsBeforeFence() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val first = RaftGroupManager("n1", resolver)
        val second = RaftGroupManager("n2", resolver)
        channel.registerGroupManager(first)
        channel.registerGroupManager(second)
        val parentOnFirst = runtime(first, parent, channel, peers = setOf("n2"))
        runtime(second, parent, channel, peers = setOf("n1"))
        parentOnFirst.onElectionTimeout()

        val meta = MetaRaft.open(
            "n1", "n1", RpcRaftTransport(channel),
            coroutineContext = backgroundScope.coroutineContext,
        )
        meta.bootstrap()
        meta.putRange(parent)
        val parentRoute = meta.snapshot().toRouter().routeWithEpoch(key(1))
        assertIs<RangeResponse.Success<*>>(first.put(parentRoute, key(1), key(1)))

        val managers = mapOf("n1" to first, "n2" to second)
        var drains = 0
        var activeDuringDrain = false
        val result = RangeSplitMigrator(managers).migrate(
            leaderNodeId = "n1",
            parent = parentRoute,
            splitKey = splitKey,
            left = leftId,
            right = rightId,
            drainTransactions = {
                drains++
                // fence 前なので親レンジへの書き込みがまだ通る。ここで書いた値も移行対象になる。
                activeDuringDrain = first.put(parentRoute, key(200), key(200)) is RangeResponse.Success<*>
            },
        ) { leftMeta, rightMeta ->
            val leftRuntimes = mutableMapOf<String, RaftRuntime>()
            val rightRuntimes = mutableMapOf<String, RaftRuntime>()
            for ((nodeId, manager) in managers) {
                val peers = managers.keys - nodeId
                leftRuntimes[nodeId] = runtime(manager, leftMeta, channel, peers)
                rightRuntimes[nodeId] = runtime(manager, rightMeta, channel, peers)
            }
            leftRuntimes.getValue("n1").onElectionTimeout()
            rightRuntimes.getValue("n2").onElectionTimeout()
        }

        assertEquals(1, drains)
        assertTrue(activeDuringDrain)
        // drain 中に書いた key(200) も含めて移行される
        assertEquals(2, result.moved)
    }

    private suspend fun TestScope.runtime(
        manager: RaftGroupManager,
        metadata: RangeMetadata,
        channel: InMemoryRaftRpcChannel,
        peers: Set<String> = emptySet(),
    ): RaftRuntime {
        val node = RaftNodeBuilder(
            manager.nodeId, peers, MemoryRaftPersistentStateStore(), RaftVolatileState(),
            MemoryRaftLog(), MerkleKvStateMachine(
                KvEngine(MemoryKvRecordStore(), stores.getValue(manager.nodeId)),
            ), RaftTimer.None,
        ).build()
        val transport = RpcRaftTransport.forGroup(metadata.rangeId.value, channel)
        val runtime = RaftRuntime(node, transport, proposalCoroutineContext = backgroundScope.coroutineContext)
        manager.create(metadata, runtime)
        return runtime
    }

    private fun key(value: Int): ByteArray = byteArrayOf(value.toByte())

    private fun bytes(size: Int, seed: Int): ByteArray = ByteArray(size).also { Random(seed).nextBytes(it) }
}
