package net.kigawa.fortis.raft.meta

import kotlin.coroutines.CoroutineContext
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withContext
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.FsPath
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.follower.FollowerNode
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.log.RaftLogEntryPayload
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.GroupHandle
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.sharding.RangeRoute
import net.kigawa.fortis.raft.sharding.RangeState
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.SnapshotMetadata
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftRpcHandler
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.transport.codec.RaftRpcCodec
import net.kigawa.fortis.raft.transport.codec.RaftRpcDecodeResult
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage
import net.kigawa.fortis.raft.vote.RequestVoteRequest

class MetaRaftTest {
    @Test
    fun bootstrapCommitsInitialConfigAndIsRepeatable() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val first = cluster.open("first")
        val other = cluster.open("other")
        assertNull(first.localSnapshot().membership)
        assertFailsWith<IllegalArgumentException> { other.bootstrap() }

        first.bootstrap()
        val leader = assertIs<LeaderNode>(first.runtime.currentNode)
        assertEquals(2L, leader.volatileState.lastApplied)
        assertEquals(leader.volatileState.lastApplied, leader.volatileState.commitIndex)
        assertEquals(ClusterMembership.initial(listOf(ClusterMember("first"))), first.snapshot().membership)

        first.bootstrap()
        assertEquals(2L, leader.log.lastIndex())
        first.registerNode(node)
        assertEquals(node, first.snapshot().nodes["first"])
    }

    @Test
    fun registryChangesReplicateAndRejectStaleHeartbeats() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val first = cluster.open("first")
        val second = cluster.open("second")
        first.bootstrap()
        first.addLearner("second")

        first.registerNode(node)
        assertTrue(first.catchUpLearner("second"))
        assertEquals(node, second.localSnapshot().nodes["first"])

        val updated = node.copy(address = "next:9000", state = RegisteredNodeState.DRAINING, lastHeartbeat = 11)
        first.updateNode(updated)
        assertFailsWith<IllegalArgumentException> { first.updateNode(node) }
        assertTrue(first.catchUpLearner("second"))
        assertEquals(updated, second.localSnapshot().nodes["first"])

        first.removeNode("first")
        first.removeNode("first")
        assertTrue(first.catchUpLearner("second"))
        assertTrue(first.snapshot().nodes.isEmpty())
        assertTrue(second.localSnapshot().nodes.isEmpty())
    }

    @Test
    fun rangeMetadataAndAtomicSplitReplicateWithEpochsAndTombstone() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val first = cluster.open("first")
        val second = cluster.open("second")
        first.bootstrap()
        first.addLearner("second")
        val parent = RangeMetadata(KeyRange("parent", byteArrayOf(1), byteArrayOf(9)), epoch = 7)
        val left = RangeId("left")
        val right = RangeId("right")
        first.putRange(parent)
        assertTrue(first.catchUpLearner("second"))
        val replicated = second.localSnapshot().ranges.getValue(parent.rangeId)
        assertEquals(parent.keyRange, replicated.keyRange)
        assertEquals(7L, replicated.epoch)
        assertEquals(RangeState.ACTIVE, replicated.state)

        assertFailsWith<IllegalArgumentException> {
            first.splitRange(parent.rangeId, 6, byteArrayOf(5), left, right)
        }
        assertFailsWith<IllegalArgumentException> {
            first.splitRange(parent.rangeId, 7, byteArrayOf(9), left, right)
        }
        assertEquals(setOf(parent.rangeId), first.snapshot().ranges.keys)

        first.splitRange(parent.rangeId, 7, byteArrayOf(5), left, right)
        assertTrue(first.catchUpLearner("second"))
        for (replica in listOf(first, second)) {
            val ranges = replica.localSnapshot().ranges
            assertEquals(setOf(parent.rangeId, left, right), ranges.keys)
            assertEquals(RangeState.DELETED, ranges.getValue(parent.rangeId).state)
            assertTrue(ranges.values.all { it.epoch > parent.epoch })
            assertTrue(ranges.getValue(left).keyRange.contains(byteArrayOf(4)))
            assertFalse(ranges.getValue(left).keyRange.contains(byteArrayOf(5)))
            assertContentEquals(byteArrayOf(5), ranges.getValue(right).keyRange.startInclusive)
            assertContentEquals(byteArrayOf(9), ranges.getValue(right).keyRange.endExclusive)
        }
        assertFailsWith<IllegalArgumentException> {
            first.putRange(RangeMetadata(parent.keyRange, 10))
        }
    }

    @Test
    fun mergeReplicatesFenceAndAtomicMergeWithTombstones() = runTest {
        val first = Cluster(backgroundScope.coroutineContext).open("first")
        first.bootstrap()
        val left = RangeMetadata(KeyRange("left", null, byteArrayOf(5)), epoch = 2)
        val right = RangeMetadata(KeyRange("right", byteArrayOf(5), byteArrayOf(9)), epoch = 4)
        val gap = RangeMetadata(KeyRange("gap", byteArrayOf(9), null), epoch = 1)
        first.putRange(left)
        first.putRange(right)
        first.putRange(gap)

        // 非隣接・古い世代は拒否
        assertFailsWith<IllegalArgumentException> {
            first.beginMerge(RangeId("left"), 2, RangeId("gap"), 1)
        }
        assertFailsWith<IllegalArgumentException> {
            first.beginMerge(RangeId("left"), 1, RangeId("right"), 4)
        }
        assertEquals(RangeState.ACTIVE, first.snapshot().ranges.getValue(RangeId("left")).state)

        // fence を配信（冪等: 同じ引数で再送しても世代が進まない）
        first.beginMerge(RangeId("left"), 2, RangeId("right"), 4)
        first.beginMerge(RangeId("left"), 2, RangeId("right"), 4)
        val fenced = first.snapshot().ranges
        assertEquals(RangeState.MERGING, fenced.getValue(RangeId("left")).state)
        assertEquals(3L, fenced.getValue(RangeId("left")).epoch)
        assertEquals(RangeState.MERGING, fenced.getValue(RangeId("right")).state)
        assertEquals(5L, fenced.getValue(RangeId("right")).epoch)
        assertEquals(RangeState.ACTIVE, fenced.getValue(RangeId("gap")).state)

        // 使用済み ID・古い世代の merge は拒否
        assertFailsWith<IllegalArgumentException> {
            first.merge(RangeId("left"), 3, RangeId("right"), 5, RangeId("gap"))
        }
        assertFailsWith<IllegalArgumentException> {
            first.merge(RangeId("left"), 2, RangeId("right"), 5, RangeId("merged"))
        }

        // 原子 merge: 左右は DELETED（墓標）、統合先は ACTIVE（epoch = max + 1）
        first.merge(RangeId("left"), 3, RangeId("right"), 5, RangeId("merged"))
        val merged = first.snapshot()
        assertEquals(RangeState.DELETED, merged.ranges.getValue(RangeId("left")).state)
        assertEquals(4L, merged.ranges.getValue(RangeId("left")).epoch)
        assertEquals(RangeState.DELETED, merged.ranges.getValue(RangeId("right")).state)
        assertEquals(6L, merged.ranges.getValue(RangeId("right")).epoch)
        val target = merged.ranges.getValue(RangeId("merged"))
        assertEquals(RangeState.ACTIVE, target.state)
        assertEquals(6L, target.epoch)
        assertNull(target.keyRange.startInclusive)
        assertContentEquals(byteArrayOf(9), target.keyRange.endExclusive)

        val router = merged.toRouter()
        assertEquals(setOf("merged", "gap"), router.groups.keys)
        assertEquals(RangeId("merged"), router.routeWithEpoch(byteArrayOf(1)).rangeId)
        assertEquals(RangeId("merged"), router.routeWithEpoch(byteArrayOf(8)).rangeId)
        assertEquals(RangeId("gap"), router.routeWithEpoch(byteArrayOf(9)).rangeId)
    }

    @Test
    fun setReplicasRejectsStaleEpochsAndUnregisteredNodesAndRetriesOnce() = runTest {
        val first = Cluster(backgroundScope.coroutineContext).open("first")
        first.bootstrap()
        first.registerNode(node)
        val range = RangeMetadata(KeyRange("all", null, null), epoch = 7)
        first.putRange(range)
        val before = first.localSnapshot()
        assertFailsWith<IllegalArgumentException> { first.setReplicas(range.rangeId, 6, emptySet()) }
        assertFailsWith<IllegalArgumentException> { first.setReplicas(range.rangeId, 7, setOf("unknown")) }
        assertEquals(before, first.localSnapshot())

        first.setReplicas(range.rangeId, 7, setOf("first"))
        val updated = first.localSnapshot()
        assertEquals(8L, updated.ranges.getValue(range.rangeId).epoch)
        assertEquals(setOf("first"), updated.ranges.getValue(range.rangeId).replicas)
        first.setReplicas(range.rangeId, 7, setOf("first"))
        assertEquals(updated, first.localSnapshot())
        assertFailsWith<IllegalArgumentException> { first.setReplicas(range.rangeId, 7, emptySet()) }

        first.putRange(updated.ranges.getValue(range.rangeId).relocated())
        assertFailsWith<IllegalArgumentException> { first.setReplicas(range.rangeId, 8, setOf("first")) }
        val splitting = first.localSnapshot().ranges.getValue(range.rangeId).beginSplit()
        first.putRange(splitting)
        assertEquals(setOf("first"), first.localSnapshot().ranges.getValue(range.rangeId).replicas)
        assertFailsWith<IllegalArgumentException> { first.setReplicas(range.rangeId, splitting.epoch, setOf("first")) }
    }

    @Test
    fun setReplicasRemainsIdempotentAfterSnapshotInstallAndLeaderChange() = runTest {
        val file = FsPath(
            listOf(FsPath.Element.Name("tmp"), FsPath.Element.Name("fortis-meta-${Random.nextLong()}")),
            isAbsolute = true,
        ).toFile()
        try {
            val cluster = Cluster(backgroundScope.coroutineContext)
            val first = cluster.open("first", FileRaftSnapshotStore(file))
            first.bootstrap()
            first.addLearner("second")
            first.registerNode(node)
            first.registerNode(RegisteredNode("second", "second:9000", RegisteredNodeState.ACTIVE, 10))
            val range = RangeMetadata(KeyRange("all", null, null))
            first.putRange(range)
            first.setReplicas(range.rangeId, 0, setOf("first", "second"))
            val boundary = first.saveSnapshot()

            val second = cluster.open("second")
            assertTrue(withContext(Dispatchers.Default) { first.catchUpLearner("second") })
            assertEquals(listOf(boundary), cluster.installedSnapshots)
            first.promoteLearner("second")
            first.runtime.replicate()
            second.runtime.onElectionTimeout()
            assertIs<LeaderNode>(second.runtime.currentNode)
            second.setReplicas(range.rangeId, 0, setOf("second", "first"))
            assertEquals(1L, second.snapshot().ranges.getValue(range.rangeId).epoch)
            second.setReplicas(range.rangeId, 1, setOf("second"))
            second.runtime.replicate()
            for (replica in listOf(first, second)) {
                val updated = replica.localSnapshot().ranges.getValue(range.rangeId)
                assertEquals(2L, updated.epoch)
                assertEquals(setOf("second"), updated.replicas)
            }
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun snapshotRouterRebuildsSplitBoundariesAndExcludesDeletedParent() = runTest {
        val first = Cluster(backgroundScope.coroutineContext).open("first")
        first.bootstrap()
        first.registerNode(node)
        val parent = RangeMetadata(KeyRange("parent", null, byteArrayOf(9)), epoch = 7, replicas = setOf("first"))
        first.putRange(parent)
        first.putRange(RangeMetadata(KeyRange("tail", byteArrayOf(9), null), epoch = 4))
        val before = first.snapshot().toRouter()
        fun route(id: String, epoch: Long) = RangeRoute(GroupHandle(id), epoch)
        assertEquals(route("parent", 7), before.routeWithEpoch(byteArrayOf(5)))
        assertEquals(route("tail", 4), before.routeWithEpoch(byteArrayOf(9)))

        first.splitRange(parent.rangeId, 7, byteArrayOf(5), RangeId("left"), RangeId("right"))
        val snapshot = first.snapshot()
        val after = snapshot.toRouter()
        assertEquals(RangeState.DELETED, snapshot.ranges.getValue(parent.rangeId).state)
        assertTrue(snapshot.ranges.filterKeys { it.value != "tail" }.values.all { it.replicas == setOf("first") })
        assertEquals(setOf("left", "right", "tail"), after.groups.keys)
        assertEquals(route("left", 9), after.routeWithEpoch(byteArrayOf(4)))
        assertEquals(route("right", 9), after.routeWithEpoch(byteArrayOf(5)))
        assertEquals(route("right", 9), after.routeWithEpoch(byteArrayOf(8)))
        assertEquals(route("tail", 4), after.routeWithEpoch(byteArrayOf(9)))
        assertEquals(route("parent", 7), before.routeWithEpoch(byteArrayOf(5)))
    }

    @Test
    fun learnerInstallsCompactedSnapshotAndReplaysTailBeforePromotion() = runTest {
        val file = FsPath(
            listOf(FsPath.Element.Name("tmp"), FsPath.Element.Name("fortis-meta-${Random.nextLong()}")),
            isAbsolute = true,
        ).toFile()
        try {
            val cluster = Cluster(backgroundScope.coroutineContext)
            val first = cluster.open("first", FileRaftSnapshotStore(file))
            first.bootstrap()
            first.addLearner("second")
            first.registerNode(node)
            val range = RangeMetadata(KeyRange("all", null, null), epoch = 3, state = RangeState.SPLITTING)
            first.putRange(range)
            val boundary = first.saveSnapshot()
            assertNull(first.runtime.currentNode.log.get(boundary.lastIncludedIndex))
            val updated = node.copy(lastHeartbeat = 22)
            first.updateNode(updated)
            val tailIndex = first.runtime.currentNode.log.lastIndex()
            assertEquals(boundary.lastIncludedIndex + 1, tailIndex)
            assertFalse(withContext(Dispatchers.Default) { first.catchUpLearner("second") })
            assertFailsWith<IllegalStateException> { first.promoteLearner("second") }

            val second = cluster.open("second")
            second.runtime.onElectionTimeout()
            assertIs<FollowerNode>(second.runtime.currentNode)
            assertFalse(second.runtime.handleRequestVote(RequestVoteRequest(0, "first", 0, 0)).voteGranted)
            assertTrue(withContext(Dispatchers.Default) { first.catchUpLearner("second") })
            assertEquals(listOf(boundary), cluster.installedSnapshots)
            assertEquals(boundary, second.runtime.currentNode.log.snapshotMetadata())
            val tail = assertIs<RaftLogEntryPayload.Command>(second.runtime.currentNode.log.get(tailIndex)?.payload)
            assertEquals(MetaCommand.UpdateNode(updated), tail.command.toMetaCommand())
            assertEquals(tailIndex, second.runtime.currentNode.volatileState.lastApplied)
            assertEquals(updated, second.localSnapshot().nodes["first"])
            val restoredRange = second.localSnapshot().ranges.getValue(range.rangeId)
            assertEquals(range.keyRange, restoredRange.keyRange)
            assertEquals(3L, restoredRange.epoch)
            assertEquals(RangeState.SPLITTING, restoredRange.state)
            assertEquals(first.localSnapshot().membership, second.localSnapshot().membership)
            assertEquals(ClusterMemberRole.LEARNER, second.localSnapshot().membership?.members?.get("second")?.role)

            first.promoteLearner("second")
            first.runtime.replicate()
            assertEquals(setOf("first", "second"), second.localSnapshot().membership?.voters())
        } finally {
            file.deleteIfExists()
        }
    }

    @Test
    fun promotionRequiresNewQuorumAndCanResumeAcrossLeadershipChange() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val first = cluster.open("first")
        val second = cluster.open("second")
        first.bootstrap()
        first.addLearner("second")
        assertTrue(first.catchUpLearner("second"))

        cluster.blocked.add("second")
        assertFailsWith<TimeoutCancellationException> { first.promoteLearner("second", 100.milliseconds) }
        assertEquals(setOf("first"), first.localSnapshot().membership?.voters())
        assertNull(first.localSnapshot().pendingPromotion)
        assertFailsWith<IllegalStateException> { first.registerNode(node) }

        cluster.blocked.remove("second")
        first.runtime.replicate()
        first.runtime.replicate()
        assertEquals("second", second.localSnapshot().pendingPromotion)
        assertEquals(setOf("first"), second.localSnapshot().membership?.voters())
        second.runtime.onElectionTimeout()
        assertIs<LeaderNode>(second.runtime.currentNode)
        second.runtime.replicate()
        second.promoteLearner("second")
        second.runtime.replicate()
        for (replica in listOf(first, second)) {
            val snapshot = replica.localSnapshot()
            assertEquals(setOf("first", "second"), snapshot.membership?.voters())
            assertEquals(2L, snapshot.membership?.version)
            assertNull(snapshot.pendingPromotion)
        }

        cluster.blocked.add("first")
        assertFailsWith<TimeoutCancellationException> { second.registerNode(node, 100.milliseconds) }
        assertTrue(second.localSnapshot().nodes.isEmpty())
    }

    @Test
    fun removeVoterRequiresJointQuorumAndCanResume() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val first = cluster.open("first")
        val second = cluster.open("second")
        val third = cluster.open("third")
        first.bootstrap()
        first.addLearner("second")
        assertTrue(first.catchUpLearner("second"))
        first.addLearner("third")
        assertTrue(first.catchUpLearner("third"))
        first.promoteLearner("second")
        first.promoteLearner("third")
        first.runtime.replicate()
        first.runtime.replicate()
        val version = first.localSnapshot().membership?.version
        assertEquals(setOf("first", "second", "third"), first.localSnapshot().membership?.voters())

        // 新構成 {first, second} の多数派が欠けると joint 構成の完了は進まない。
        cluster.blocked.add("second")
        assertFailsWith<TimeoutCancellationException> { first.removeVoter("third", 100.milliseconds) }
        assertEquals(setOf("first", "second", "third"), first.localSnapshot().membership?.voters())

        cluster.blocked.remove("second")
        first.runtime.replicate()
        first.runtime.replicate()
        assertEquals("third", first.localSnapshot().pendingRemoval)
        first.removeVoter("third")
        first.runtime.replicate()
        first.runtime.replicate()
        for (replica in listOf(first, second)) {
            val snapshot = replica.localSnapshot()
            assertEquals(setOf("first", "second"), snapshot.membership?.voters())
            assertEquals(version?.plus(1), snapshot.membership?.version)
            assertNull(snapshot.pendingRemoval)
        }
    }

    @Test
    fun removeVoterRejectsLastVoterAndLearner() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val first = cluster.open("first")
        cluster.open("second")
        first.bootstrap()
        assertFailsWith<IllegalArgumentException> { first.removeVoter("first") }

        first.addLearner("second")
        assertTrue(first.catchUpLearner("second"))
        assertFailsWith<IllegalArgumentException> { first.removeVoter("second") }
        assertEquals(setOf("first"), first.snapshot().membership?.voters())
    }

    @Test
    fun metaMajorityLossStopsMetadataChangesButKeepsExistingSnapshotAndRouter() = runTest {
        val cluster = Cluster(backgroundScope.coroutineContext)
        val first = cluster.open("first")
        val second = cluster.open("second")
        val third = cluster.open("third")
        first.bootstrap()
        first.addLearner("second")
        assertTrue(first.catchUpLearner("second"))
        first.addLearner("third")
        assertTrue(first.catchUpLearner("third"))
        first.promoteLearner("second")
        first.promoteLearner("third")
        first.runtime.replicate()
        first.runtime.replicate()
        first.registerNode(node)
        val range = RangeMetadata(KeyRange("all", null, null), replicas = setOf("first", "second", "third"))
        first.putRange(range)
        first.runtime.replicate()
        first.runtime.replicate()
        val before = first.snapshot()
        val router = before.toRouter()
        val route = router.routeWithEpoch(byteArrayOf(1))
        assertEquals(setOf("first", "second", "third"), before.membership?.voters())

        // Meta 多数派を失うと新しい metadata 更新と quorum 読み取りは止まる
        cluster.blocked.add("second")
        cluster.blocked.add("third")
        assertFailsWith<TimeoutCancellationException> {
            first.updateNode(node.copy(lastHeartbeat = 11), 100.milliseconds)
        }
        assertFailsWith<TimeoutCancellationException> { first.snapshot(100.milliseconds) }

        // 既存データグループのルーティングに使うスナップショットと router はそのまま使える
        assertEquals(before.ranges.keys, first.localSnapshot().ranges.keys)
        assertEquals(before.ranges, first.localSnapshot().ranges)
        assertEquals(range.rangeId, route.rangeId)

        // 多数派が戻れば metadata 更新を再開できる
        cluster.blocked.remove("second")
        cluster.blocked.remove("third")
        first.runtime.replicate()
        first.runtime.replicate()
        first.updateNode(node.copy(lastHeartbeat = 11))
        first.runtime.replicate()
        first.runtime.replicate()
        assertEquals(11, first.snapshot().nodes.getValue("first").lastHeartbeat)
        assertEquals(11, second.localSnapshot().nodes.getValue("first").lastHeartbeat)
    }

    @Test
    fun seedReplaysBootstrapAndRegistryAfterRestart() = runTest {
        val firstCluster = Cluster(backgroundScope.coroutineContext)
        val log = MemoryRaftLog()
        val termStore = MemoryRaftPersistentStateStore()
        val first = firstCluster.open("first", log = log, termStore = termStore)
        first.bootstrap()
        first.registerNode(node)
        first.runtime.stop()

        val recovered = Cluster(backgroundScope.coroutineContext).open("first", log = log, termStore = termStore)
        recovered.bootstrap()
        assertEquals(first.localSnapshot().membership, recovered.snapshot().membership)
        assertEquals(node, recovered.snapshot().nodes["first"])
    }

    private val node = RegisteredNode("first", "first:9000", RegisteredNodeState.ACTIVE, 10)

    private class Cluster(private val context: CoroutineContext) {
        private val channel = InMemoryRaftRpcChannel()
        private val codec = RaftRpcCodec()
        val blocked = mutableSetOf<String>()
        val installedSnapshots = mutableListOf<SnapshotMetadata>()
        private val transport = RpcRaftTransport(object : RaftRpcChannel {
            override suspend fun request(peerId: String, frame: ByteArray): ByteArray {
                if (peerId in blocked) throw RaftPeerUnavailableException(peerId)
                val message = (codec.decode(frame) as RaftRpcDecodeResult.Success).message
                val response = channel.request(peerId, frame)
                if (message is RaftRpcMessage.InstallSnapshot) installedSnapshots.add(message.request.metadata)
                return response
            }
        })

        suspend fun open(
            nodeId: String,
            snapshotStore: FileRaftSnapshotStore? = null,
            log: MemoryRaftLog = MemoryRaftLog(),
            termStore: MemoryRaftPersistentStateStore = MemoryRaftPersistentStateStore(),
        ): MetaRaft = MetaRaft.open(nodeId, "first", transport, log, termStore, snapshotStore,
            coroutineContext = context).also { channel.register(nodeId, RaftRpcHandler(it.runtime)) }
    }
}
