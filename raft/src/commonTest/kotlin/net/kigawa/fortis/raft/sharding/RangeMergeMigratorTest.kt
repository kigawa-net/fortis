package net.kigawa.fortis.raft.sharding

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.kv.engine.NamespaceId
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

/**
 * merge 時の実データ移行の検証（全体設計 §6/§7、split の逆）。
 *
 * - Meta の `beginMerge` 配信 → reconcile だけで、左右どちらのレンジもクライアントアクセスが止まる
 * - 移行中は MERGING、Meta の原子 merge 後にルーティングが統合先へ切り替わる（データ欠損なし）
 * - tombstone は移行されない、Value は Content Hash で重複排除される（移行前後でノード数不変）
 * - 左右のリーダーが別ノードでも、リダイレクト追従・ローテーションで移行が完了する
 */
class RangeMergeMigratorTest {
    private val leftRange = RangeMetadata(KeyRange("left", null, key(128)), epoch = 1)
    private val rightRange = RangeMetadata(KeyRange("right", key(128), null), epoch = 1)
    private val mergedId = RangeId("merged")
    private val addresses = mapOf(
        "n1" to RaftPeerAddress("127.0.0.1", 9301),
        "n2" to RaftPeerAddress("127.0.0.1", 9302),
    )
    private val resolver = RaftPeerResolver(addresses::getValue)

    /** ノードごとの共有ノードストア（左右・統合先で同じ Value ならノードは増えない）。 */
    private val stores = mapOf(
        "n1" to MemoryMerkleNodeStore(),
        "n2" to MemoryMerkleNodeStore(),
    )

    @Test
    fun drainsTransactionsBeforeFence() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val first = RaftGroupManager("n1", resolver)
        val second = RaftGroupManager("n2", resolver)
        channel.registerGroupManager(first)
        channel.registerGroupManager(second)
        val leftOnFirst = runtime(first, leftRange, channel, peers = setOf("n2"))
        runtime(second, leftRange, channel, peers = setOf("n1"))
        runtime(first, rightRange, channel, peers = setOf("n2"))
        val rightOnSecond = runtime(second, rightRange, channel, peers = setOf("n1"))
        leftOnFirst.onElectionTimeout()
        rightOnSecond.onElectionTimeout()

        val meta = MetaRaft.open(
            "n1", "n1", RpcRaftTransport(channel),
            coroutineContext = backgroundScope.coroutineContext,
        )
        meta.bootstrap()
        meta.putRange(leftRange)
        meta.putRange(rightRange)
        val initialRouter = meta.snapshot().toRouter()
        val leftRoute = initialRouter.routeWithEpoch(key(1))
        val rightRoute = initialRouter.routeWithEpoch(key(200))
        assertIs<RangeResponse.Success<*>>(first.put(leftRoute, key(1), key(1)))
        assertIs<RangeResponse.Success<*>>(second.put(rightRoute, key(128), key(128)))

        val managers = mapOf("n1" to first, "n2" to second)
        var drains = 0
        var activeDuringDrain = false
        val result = RangeMergeMigrator(managers).migrate(
            leftLeaderNodeId = "n1",
            rightLeaderNodeId = "n2",
            left = leftRoute,
            right = rightRoute,
            merged = mergedId,
            drainTransactions = {
                drains++
                // fence 前なので左右レンジへの書き込みがまだ通る。ここで書いた値も移行対象になる。
                activeDuringDrain =
                    first.put(leftRoute, key(2), key(2)) is RangeResponse.Success<*> &&
                        second.put(rightRoute, key(129), key(129)) is RangeResponse.Success<*>
            },
        ) { mergedMeta ->
            val mergedRuntimes = mutableMapOf<String, RaftRuntime>()
            for ((nodeId, manager) in managers) {
                mergedRuntimes[nodeId] = runtime(manager, mergedMeta, channel, managers.keys - nodeId)
            }
            mergedRuntimes.getValue("n1").onElectionTimeout()
        }

        assertEquals(1, drains)
        assertTrue(activeDuringDrain)
        // drain 中に書いた 2 件を含めて移行される
        assertEquals(4, result.moved)
    }

    @Test
    fun metaBeginMergeFencesAndMergeMigratesIntoOneRange() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val first = RaftGroupManager("n1", resolver)
        val second = RaftGroupManager("n2", resolver)
        channel.registerGroupManager(first)
        channel.registerGroupManager(second)
        val leftOnFirst = runtime(first, leftRange, channel, peers = setOf("n2"))
        runtime(second, leftRange, channel, peers = setOf("n1"))
        runtime(first, rightRange, channel, peers = setOf("n2"))
        val rightOnSecond = runtime(second, rightRange, channel, peers = setOf("n1"))
        leftOnFirst.onElectionTimeout() // 左リーダー = n1
        rightOnSecond.onElectionTimeout() // 右リーダー = n2
        assertIs<LeaderNode>(leftOnFirst.currentNode)
        assertIs<LeaderNode>(rightOnSecond.currentNode)

        val meta = MetaRaft.open(
            "n1", "n1", RpcRaftTransport(channel),
            coroutineContext = backgroundScope.coroutineContext,
        )
        meta.bootstrap()
        meta.putRange(leftRange)
        meta.putRange(rightRange)
        val initial = meta.snapshot()
        val leftMeta = initial.ranges.getValue(leftRange.rangeId)
        val rightMeta = initial.ranges.getValue(rightRange.rangeId)
        val initialRouter = initial.toRouter()
        val leftRoute = initialRouter.routeWithEpoch(key(1))
        val rightRoute = initialRouter.routeWithEpoch(key(200))

        // 左右にデータを書き、Value を 1 つ共有し、右で 1 件削除する
        val shared = bytes(2048, seed = 13)
        assertIs<RangeResponse.Success<*>>(first.put(leftRoute, key(1), shared))
        assertIs<RangeResponse.Success<*>>(first.put(leftRoute, key(2), bytes(64, seed = 2)))
        assertIs<RangeResponse.Success<*>>(second.put(rightRoute, key(128), shared))
        assertIs<RangeResponse.Success<*>>(second.put(rightRoute, key(200), bytes(64, seed = 200)))
        assertIs<RangeResponse.Success<*>>(second.put(rightRoute, key(255), bytes(64, seed = 255)))
        assertIs<RangeResponse.Success<*>>(second.delete(rightRoute, key(255)))

        // Meta 経由で fence を配信し、全ノードが snapshot → reconcile でローカル fence する
        meta.beginMerge(leftMeta.rangeId, leftMeta.epoch, rightMeta.rangeId, rightMeta.epoch)
        val fenced = meta.snapshot()
        assertEquals(RangeState.MERGING, fenced.ranges.getValue(leftMeta.rangeId).state)
        assertEquals(RangeState.MERGING, fenced.ranges.getValue(rightMeta.rangeId).state)
        val managers = mapOf("n1" to first, "n2" to second)
        for (manager in managers.values) {
            manager.reconcile(fenced.ranges.values) { error("no new ranges yet") }
        }
        // リーダーでもフォロワーでも、Meta 由来の fence だけで左右の全 KV アクセスが拒否される
        assertFailsWith<StaleRangeEpochException> { first.put(leftRoute, key(3), key(3)) }
        assertFailsWith<StaleRangeEpochException> { second.put(rightRoute, key(129), key(129)) }
        assertFailsWith<RangeUnavailableException> {
            first.put(leftRoute.copy(epoch = leftMeta.epoch + 1), key(3), key(3))
        }
        assertFailsWith<RangeUnavailableException> { first.get(leftRoute.copy(epoch = leftMeta.epoch + 1), key(1)) }
        assertFailsWith<RangeUnavailableException> { second.get(rightRoute.copy(epoch = rightMeta.epoch + 1), key(128)) }

        // 移行（ローカル fence ループは Meta fence に対して冪等）
        var mergedLeader: RaftRuntime? = null
        val result = RangeMergeMigrator(managers).migrate(
            leftLeaderNodeId = "n1",
            rightLeaderNodeId = "n2",
            left = leftRoute,
            right = rightRoute,
            merged = mergedId,
        ) { mergedMeta ->
            // 全ノードで統合先グループを作り、n1 をリーダーにする
            val mergedRuntimes = mutableMapOf<String, RaftRuntime>()
            for ((nodeId, manager) in managers) {
                mergedRuntimes[nodeId] = runtime(manager, mergedMeta, channel, managers.keys - nodeId)
            }
            mergedRuntimes.getValue("n1").onElectionTimeout()
            mergedLeader = mergedRuntimes.getValue("n1")
        }
        assertEquals(4, result.moved) // 5 writes - 1 tombstone = 4
        assertEquals(leftMeta.epoch + 1, result.left.epoch)
        assertEquals(rightMeta.epoch + 1, result.right.epoch)
        assertEquals(maxOf(leftMeta.epoch, rightMeta.epoch) + 2, result.merged.epoch)
        assertIs<LeaderNode>(checkNotNull(mergedLeader).currentNode)

        // Meta で原子 merge（expectedEpoch = MERGING の世代）
        meta.merge(leftMeta.rangeId, result.left.epoch, rightMeta.rangeId, result.right.epoch, mergedId)
        val merged = meta.snapshot()
        assertEquals(RangeState.DELETED, merged.ranges.getValue(leftMeta.rangeId).state)
        assertEquals(RangeState.DELETED, merged.ranges.getValue(rightMeta.rangeId).state)
        assertEquals(RangeState.ACTIVE, merged.ranges.getValue(mergedId).state)
        for (manager in managers.values) {
            manager.reconcile(merged.ranges.values) { error("merged was prepared by migrate") }
        }

        // ルーティングは統合先へ切り替わり、全 Value が読める
        val router = merged.toRouter()
        val mergedRoute = router.routeWithEpoch(key(1))
        assertEquals(mergedId, mergedRoute.rangeId)
        assertEquals(mergedId, router.routeWithEpoch(key(200)).rangeId)
        assertEquals(mergedId, router.routeWithEpoch(key(128)).rangeId)
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(mergedRoute, key(1))).value)
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(mergedRoute, key(128))).value)
        assertContentEquals(bytes(64, seed = 2), assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(mergedRoute, key(2))).value)
        assertContentEquals(bytes(64, seed = 200), assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(mergedRoute, key(200))).value)
        // tombstone は移行されない（統合先では不在と同じ扱い）
        assertEquals(null, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(mergedRoute, key(255))).value)
        // フォロワーはリダイレクトされ、追従すれば読める
        val redirect = assertIs<RedirectResponse>(second.get(mergedRoute, key(1)))
        assertEquals(addresses.getValue("n1"), redirect.leaderAddress)
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(redirect.route, key(1))).value)

        // 左右は retire 済みでどの経路からも使えない
        assertFailsWith<RangeUnavailableException> {
            first.get(leftRoute.copy(epoch = merged.ranges.getValue(leftMeta.rangeId).epoch), key(1))
        }
        assertFailsWith<RangeUnavailableException> {
            second.get(rightRoute.copy(epoch = merged.ranges.getValue(rightMeta.rangeId).epoch), key(128))
        }

        // 重複排除: 統合先へ書き写しても同じ Value のノードは複製されない。
        // 空のストアに一意な Value（削除済み seed255 のノードは GC 前なので含む）を書いた
        // ときのノード数と一致し、重複が無いことを確かめる（リーダー n1 は同期適用済み）。
        val baselineStore = MemoryMerkleNodeStore()
        val baseline = KvEngine(MemoryKvRecordStore(), baselineStore)
        for ((index, value) in listOf(
            shared, bytes(64, seed = 2), bytes(64, seed = 200), bytes(64, seed = 255),
        ).withIndex()) {
            baseline.put(KeyRef(NamespaceId(0), byteArrayOf(index.toByte())), value, index + 1L)
        }
        assertEquals(baselineStore.nodes.size, stores.getValue("n1").nodes.size)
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
