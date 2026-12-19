package net.kigawa.fortis.raft

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.storage.engine.segment.SegmentMerkleNodeStore
import net.kigawa.fortis.raft.runtime.RaftRuntime
import kotlin.coroutines.CoroutineContext
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftRpcHandler
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import kotlin.time.Duration.Companion.seconds

/**
 * MerkleKvStateMachine のノードを Segment ファイルに永続化した 3 ノードクラスタの検証。
 *
 * - 再起動: ログ再生でレコードを復元し、セグメント上のノードは重複排除で再書き込みされない。
 * - InstallSnapshot: 遅延フォロワーのセグメントは到達ノードだけの状態に置き換わり、
 *   flush まで含めて永続化される。
 */
class MerkleKvSegmentPersistenceTest {
    private fun bytes(size: Int, seed: Int): ByteArray = ByteArray(size).also { Random(seed).nextBytes(it) }

    private fun key(name: String): ByteArray = name.encodeToByteArray()

    @OptIn(ExperimentalUuidApi::class)
    @Test
    fun restartReusesSegmentNodesWithoutRewrite() = runTest {
        val prefix = "./fortis-merkle-seg-test-${Uuid.random()}"
        try {
            withContext(Dispatchers.Default) {
                withTimeout(60.seconds) {
                    val cluster = Cluster(backgroundScope.coroutineContext + Dispatchers.Default, prefix)
                    val a = cluster.open("a")
                    val b = cluster.open("b")
                    val c = cluster.open("c")
                    a.elect()

                    val shared = bytes(2048, seed = 1)
                    a.propose(RaftCommand.Put(key("a"), shared))
                    a.propose(RaftCommand.Put(key("b"), shared)) // 同じ Value → 同じ Root
                    a.propose(RaftCommand.Put(key("c"), bytes(1024, seed = 2)))
                    for (replica in listOf(a, b, c)) {
                        replica.merkle.flush()
                    }
                    assertEquals(4, a.merkle.entryCount()) // 2 Leaf + Branch + 1 Leaf

                    // リーダーをスナップショットなしで再起動。ログ再生でレコードを復元する
                    a.runtime.stop()
                    val restarted = cluster.open("a")
                    restarted.elect()

                    assertContentEquals(shared, restarted.machine.get(key("a")))
                    assertContentEquals(shared, restarted.machine.get(key("b")))
                    // 再生でノードは再書き込みされない（Content Hash による重複排除）
                    assertEquals(4, restarted.merkle.entryCount())

                    // 再起動後も追記できる
                    restarted.propose(RaftCommand.Put(key("d"), bytes(1024, seed = 3)))
                    assertSameState(restarted, b)
                    assertSameState(restarted, c)
                }
            }
        } finally {
            cleanup(prefix)
        }
    }

    @OptIn(ExperimentalUuidApi::class)
    @Test
    fun installSnapshotReplacesSegmentFile() = runTest {
        val prefix = "./fortis-merkle-seg-test-${Uuid.random()}"
        try {
            withContext(Dispatchers.Default) {
                withTimeout(60.seconds) {
                    val cluster = Cluster(backgroundScope.coroutineContext + Dispatchers.Default, prefix)
                    val leader = cluster.open("a")
                    cluster.open("b")
                    val lagging = cluster.open("c")
                    leader.elect()

                    val initial = bytes(2048, seed = 10)
                    leader.propose(RaftCommand.Put(key("a"), initial))
                    lagging.merkle.flush()
                    val countBeforeInstall = lagging.merkle.entryCount()
                    cluster.setAvailable("c", false)

                    val updated = bytes(2048, seed = 11)
                    val another = bytes(1024, seed = 12)
                    leader.propose(RaftCommand.Put(key("a"), updated))
                    leader.propose(RaftCommand.Put(key("b"), another))
                    val metadata = leader.runtime.saveAppliedSnapshot { leader.machine.snapshotData() }
                    assertNullLeaderLogAt(leader, metadata.lastIncludedIndex)
                    leader.runtime.stop()

                    val restarted = cluster.open("a")
                    restarted.elect()
                    cluster.setAvailable("c", true)
                    restarted.runtime.onHeartbeatTimeout()

                    // 遅延フォロワーは InstallSnapshot で追従し、セグメントは
                    // 到達ノードだけの状態に置き換わって flush されている
                    assertEquals(metadata, lagging.runtime.currentNode.log.snapshotMetadata())
                    val reachable = restarted.machine.kv.exportRecordsAndNodes().second.size
                    assertEquals(reachable, lagging.merkle.entryCount())
                    assertSameState(restarted, lagging)
                    assertContentEquals(updated, lagging.machine.get(key("a")))
                    assertContentEquals(another, lagging.machine.get(key("b")))

                    // セグメントの内容は再オープン後も読める（flush 済み）
                    val reopened = lagging.reopenMerkle()
                    assertTrue(reopened.get(restarted.machine.getRecord(key("a"))!!.root) != null)
                    assertTrue(countBeforeInstall != lagging.merkle.entryCount())
                }
            }
        } finally {
            cleanup(prefix)
        }
    }

    private suspend fun assertNullLeaderLogAt(leader: Replica, index: Long) {
        assertEquals(null, leader.runtime.currentNode.log.get(index))
    }

    private suspend fun cleanup(prefix: String) {
        withContext(NonCancellable) {
            for (id in nodeIds) {
                for (suffix in listOf("log", "state", "snapshot", "merkle", "log.snapshot-tmp", "state.tmp", "snapshot.snapshot-tmp")) {
                    Fs.getPath("$prefix-$id.$suffix").toFile().deleteIfExists()
                }
            }
        }
    }

    private suspend fun assertSameState(expected: Replica, actual: Replica) {
        val source = expected.machine.kv.exportRecordsAndNodes()
        val target = actual.machine.kv.exportRecordsAndNodes()
        assertEquals(
            source.first.map { Triple(it.key, it.revision, it.root) }.toSet(),
            target.first.map { Triple(it.key, it.revision, it.root) }.toSet(),
        )
        assertEquals(source.second.map { it.first }.toSet(), target.second.map { it.first }.toSet())
        for (record in source.first) {
            val value = expected.machine.get(record.key.key)
            val actualValue = actual.machine.get(record.key.key)
            if (value == null) {
                assertEquals(null, actualValue)
            } else {
                assertContentEquals(value, actualValue)
            }
        }
    }

    private class Cluster(private val context: CoroutineContext, private val prefix: String) {
        private val network = Mutex()
        private var channel = InMemoryRaftRpcChannel()
        private val handlers = mutableMapOf<String, RaftRpcHandler>()
        private val unavailable = mutableSetOf<String>()
        private val transport = RpcRaftTransport(object : RaftRpcChannel {
            override suspend fun request(peerId: String, frame: ByteArray): ByteArray {
                val target = network.withLock {
                    if (peerId in unavailable) throw RaftPeerUnavailableException(peerId)
                    channel
                }
                return target.request(peerId, frame)
            }
        })

        suspend fun setAvailable(id: String, available: Boolean) = network.withLock {
            if (available) unavailable.remove(id) else unavailable.add(id)
        }

        suspend fun open(id: String): Replica {
            val merkleFile = Fs.getPath("$prefix-$id.merkle").toFile()
            val merkle = SegmentMerkleNodeStore(merkleFile).also { it.open() }
            val machine = MerkleKvStateMachine(KvEngine(MemoryKvRecordStore(), merkle))
            val snapshots = FileRaftSnapshotStore(Fs.getPath("$prefix-$id.snapshot").toFile())
            val log = FileRaftLog.open(Fs.getPath("$prefix-$id.log").toFile())
            val state = FileRaftPersistentStateStore(Fs.getPath("$prefix-$id.state").toFile())
            val node = RaftNodeBuilder(id, nodeIds - id, state, RaftVolatileState(), log, machine)
                .build(snapshots, RaftSnapshotApplier { _, data -> machine.restoreSnapshot(data) })
            val runtime = RaftRuntime(
                node, transport, snapshots, proposalCoroutineContext = context,
                snapshotApplier = RaftSnapshotApplier { _, data -> machine.installSnapshot(data) },
            )
            network.withLock {
                handlers[id] = RaftRpcHandler(runtime)
                channel = InMemoryRaftRpcChannel().also { next ->
                    handlers.forEach { (peer, handler) -> next.register(peer, handler) }
                }
            }
            return Replica(runtime, machine, merkle, merkleFile)
        }
    }

    private class Replica(
        val runtime: RaftRuntime,
        val machine: MerkleKvStateMachine,
        val merkle: SegmentMerkleNodeStore,
        private val merkleFile: net.kigawa.fortis.io.fs.FortisFile,
    ) {
        suspend fun elect() {
            runtime.onElectionTimeout()
            assertIs<LeaderNode>(runtime.currentNode)
            runtime.onHeartbeatTimeout()
        }

        suspend fun propose(command: RaftCommand): Long {
            val entry = runtime.propose(command)
            runtime.onHeartbeatTimeout()
            return entry.index
        }

        /** セグメントを閉じて開き直す（永続化の確認用）。 */
        suspend fun reopenMerkle(): SegmentMerkleNodeStore {
            val reopened = SegmentMerkleNodeStore(merkleFile)
            reopened.open()
            return reopened
        }
    }

    private companion object {
        val nodeIds = setOf("a", "b", "c")
    }
}
