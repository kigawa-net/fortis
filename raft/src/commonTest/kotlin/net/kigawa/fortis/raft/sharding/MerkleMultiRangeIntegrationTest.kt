package net.kigawa.fortis.raft.sharding

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.MerkleKvStateMachine
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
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
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * 複数レンジに [MerkleKvStateMachine] を載せた構成の検証（全体設計 §6/§7）。
 *
 * - 各レンジは独立にリーダーを選出し、範囲ごとにリダイレクトされる
 * - ノードごとに共有される Merkle ノードストアに、異なるレンジの同じ Value が
 *   Content Hash 単位で重複排除される（複数レンジを同じノードで受けてもノードは増えない）
 * - 削除は tombstone 経由で動く
 */
class MerkleMultiRangeIntegrationTest {
    private val left = RangeMetadata(KeyRange("left", null, key(128)), epoch = 1)
    private val right = RangeMetadata(KeyRange("right", key(128), null), epoch = 1)
    private val router = MultiRaftRouter.fromMetadata(listOf(right, left))
    private val addresses = mapOf(
        "n1" to RaftPeerAddress("127.0.0.1", 9101),
        "n2" to RaftPeerAddress("127.0.0.1", 9102),
    )
    private val resolver = RaftPeerResolver(addresses::getValue)

    /** ノードごとの共有ノードストア。同じノードが複数レンジを受けてもノードは共有される。 */
    private val stores = mapOf(
        "n1" to MemoryMerkleNodeStore(),
        "n2" to MemoryMerkleNodeStore(),
    )

    @Test
    fun rangesElectIndependentlyRedirectAndShareNodesOnEachNode() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val first = RaftGroupManager("n1", resolver)
        val second = RaftGroupManager("n2", resolver)
        channel.registerGroupManager(first)
        channel.registerGroupManager(second)
        val leftOnFirst = runtime(first, left, channel, setOf("n2"))
        runtime(second, left, channel, setOf("n1"))
        runtime(first, right, channel, setOf("n2"))
        val rightOnSecond = runtime(second, right, channel, setOf("n1"))

        // レンジごとに独立に選出: 左のリーダーは n1、右のリーダーは n2
        leftOnFirst.onElectionTimeout()
        rightOnSecond.onElectionTimeout()
        assertIs<LeaderNode>(leftOnFirst.currentNode)
        assertIs<LeaderNode>(rightOnSecond.currentNode)

        val shared = bytes(2048, seed = 1)
        val leftKey = key(1)
        val rightKey = key(200)
        val leftRoute = router.routeWithEpoch(leftKey)
        val rightRoute = router.routeWithEpoch(rightKey)

        assertIs<RangeResponse.Success<*>>(first.put(leftRoute, leftKey, shared))
        assertIs<RangeResponse.Success<*>>(second.put(rightRoute, rightKey, shared))

        // 同じ Value を左右のレンジに書いた。各ノードは両方のレンジを複製しても
        // Content Hash で重複排除され、ノードは増えない（左レンジの3ノードのみ）
        assertEquals(3, stores.getValue("n1").nodes.size)
        assertEquals(3, stores.getValue("n2").nodes.size)

        // 各ノードは自分のリーダーのレンジを直接読める
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(leftRoute, leftKey)).value)
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            second.get(rightRoute, rightKey)).value)

        // 非リーダーは範囲ごとにリダイレクトされる
        val redirect = assertIs<RedirectResponse>(second.get(leftRoute, leftKey))
        assertEquals(addresses.getValue("n1"), redirect.leaderAddress)
        // リダイレクト先（リーダーのノード）に問い合わせ直す
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(redirect.route, leftKey)).value)

        // 削除は tombstone 経由（ノードは残り、GC は後で回収する）
        assertIs<RangeResponse.Success<*>>(first.delete(leftRoute, leftKey))
        assertEquals(null, assertIs<RangeResponse.Success<ByteArray?>>(
            first.get(leftRoute, leftKey)).value)
        assertTrue(stores.getValue("n1").nodes.isNotEmpty())

        // 右レンジは影響を受けない
        assertContentEquals(shared, assertIs<RangeResponse.Success<ByteArray?>>(
            second.get(rightRoute, rightKey)).value)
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
