package net.kigawa.fortis.raft

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite
import net.kigawa.fortis.raft.batch.BatchMode
import net.kigawa.fortis.raft.batch.BatchOutcome
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.batch.PREPARED_BATCH_SUFFIX
import net.kigawa.fortis.raft.follower.FollowerNode
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftPeerUnavailableException
import net.kigawa.fortis.raft.transport.RaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftRpcHandler
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.FileMvccStorageEngine
import kotlin.coroutines.CoroutineContext
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * 永続 MVCC エンジン（[FileMvccStorageEngine]）を Raft の状態機械に繋いだときの再起動・スナップショット
 * ・InstallSnapshot を実ファイルで検証する。受付記録はデータと同じレコードで永続化されるので、
 * スナップショットより新しい状態で再起動してもログの再適用で失われない。
 */
class FileMvccRaftIntegrationTest {
    private val key = byteArrayOf(1)
    private val otherKey = byteArrayOf(2)
    private val first = byteArrayOf(10)
    private val second = byteArrayOf(20)

    @Test
    fun restartWithoutSnapshotRestoresDataAndReceipts() = runTest {
        withCluster(setOf("a")) { cluster ->
            val a = cluster.open("a")
            a.elect()
            val initial = a.propose(RaftCommand.Put(key, first))
            val update = ConditionalBatchRequest(
                "client", "update", listOf(KvCondition.RevisionEquals(key, initial)), listOf(KvMutation.Put(key, second)),
            )
            val updated = a.propose(RaftCommand.ConditionalBatch(update))
            val prepare = ConditionalBatchRequest(
                "client", "pending$PREPARED_BATCH_SUFFIX", listOf(KvCondition.Absent(otherKey)),
                listOf(KvMutation.Put(otherKey, first)), BatchMode.PREPARE,
            )
            val prepared = a.propose(RaftCommand.ConditionalBatch(prepare))
            val history = a.storage.exportHistory().map { it.version }
            assertEquals(setOf(initial, updated), history.toSet())
            a.runtime.stop()

            // スナップショットは無い。tail からデータと受付記録が復元され、log の再適用は省かれる
            val restarted = cluster.open("a")
            assertEquals(0, restarted.storage.generation())
            assertEquals(BatchOutcome.Applied(updated), restarted.machine.receipts.find("client", update.requestId)?.outcome)
            assertEquals(BatchOutcome.Applied(prepared), restarted.machine.receipts.find("client", prepare.requestId)?.outcome)
            assertEquals(history, restarted.storage.exportHistory().map { it.version })
            assertContentEquals(second, restarted.machine.get(key))
            assertNull(restarted.machine.get(otherKey))

            restarted.elect()
            // 再選挙で commit が進み (0, lastLog] が再適用されるが、復元済みの版は二重に適用されない
            assertEquals(history, restarted.storage.exportHistory().map { it.version })
            assertEquals(2, restarted.machine.receipts.size)
            assertContentEquals(second, restarted.machine.get(key))

            // 同じ要求の再提出は受付記録で再生され、状態を変えない
            restarted.propose(RaftCommand.ConditionalBatch(update))
            assertEquals(history, restarted.storage.exportHistory().map { it.version })
            assertEquals(2, restarted.machine.receipts.size)
            restarted.propose(RaftCommand.Put(otherKey, second))
            assertContentEquals(second, restarted.machine.get(otherKey))
        }
    }

    @Test
    fun snapshotPublishRewritesBaseAndRestartRestoresFromSnapshot() = runTest {
        withCluster(setOf("a")) { cluster ->
            val a = cluster.open("a")
            a.elect()
            val initial = a.propose(RaftCommand.Put(key, first))
            val update = ConditionalBatchRequest(
                "client", "update", listOf(KvCondition.RevisionEquals(key, initial)), listOf(KvMutation.Put(key, second)),
            )
            val updated = a.propose(RaftCommand.ConditionalBatch(update))

            val metadata = a.runtime.saveMvccSnapshot()
            // publish に合わせて base が書き直され、tail と付随記録は空になる（受付記録はスナップショットが持つ）
            assertEquals(1, a.storage.generation())
            assertEquals(FileMvccStorageEngine.TAIL_HEADER_BYTES, cluster.tailSize("a"))
            assertTrue(a.storage.sideRecords().isEmpty())
            a.runtime.stop()

            val restarted = cluster.open("a")
            assertEquals(metadata, restarted.runtime.currentNode.log.snapshotMetadata())
            assertEquals(metadata.lastIncludedIndex, restarted.runtime.currentNode.volatileState.lastApplied)
            // スナップショットをエンジンへ復元すると base がもう一段書き直る
            assertEquals(2, restarted.storage.generation())
            assertEquals(BatchOutcome.Applied(updated), restarted.machine.receipts.find("client", update.requestId)?.outcome)
            assertContentEquals(second, restarted.machine.get(key))

            restarted.elect()
            restarted.propose(RaftCommand.Put(otherKey, first))
            assertEquals(listOf(initial, updated), restarted.storage.exportHistory().filter { it.key.contentEquals(key) }.map { it.version })
            assertContentEquals(first, restarted.machine.get(otherKey))
        }
    }

    @Test
    fun engineAheadOfSnapshotKeepsStateAndReceipts() = runTest {
        withCluster(setOf("a")) { cluster ->
            val a = cluster.open("a")
            a.elect()
            val initial = a.propose(RaftCommand.Put(key, first))
            val update = ConditionalBatchRequest(
                "client", "update", listOf(KvCondition.RevisionEquals(key, initial)), listOf(KvMutation.Put(key, second)),
            )
            val updated = a.propose(RaftCommand.ConditionalBatch(update))
            val metadata = a.runtime.saveMvccSnapshot()

            // スナップショットの後に確定したエントリ。publish はまだなので、これらは tail にだけある
            val later = a.propose(RaftCommand.Put(otherKey, first))
            val rejectedRequest = ConditionalBatchRequest(
                "client", "rejected", listOf(KvCondition.RevisionEquals(key, initial)), listOf(KvMutation.Put(key, first)),
            )
            val rejected = a.propose(RaftCommand.ConditionalBatch(rejectedRequest))
            assertTrue(metadata.lastIncludedIndex < later)
            a.runtime.stop()

            val restarted = cluster.open("a")
            // エンジンの方が新しいので、スナップショットはエンジンに復元しない（base の書き直しも無い）
            assertEquals(1, restarted.storage.generation())
            assertEquals(metadata, restarted.runtime.currentNode.log.snapshotMetadata())
            assertEquals(metadata.lastIncludedIndex, restarted.runtime.currentNode.volatileState.lastApplied)
            // 受付記録: スナップショット分と、tail の付随記録（適用・拒否の両方）から再構築される
            assertEquals(BatchOutcome.Applied(updated), restarted.machine.receipts.find("client", update.requestId)?.outcome)
            assertEquals(BatchOutcome.Rejected(0, updated, rejected), restarted.machine.receipts.find("client", rejectedRequest.requestId)?.outcome)
            assertContentEquals(first, restarted.machine.get(otherKey))
            assertContentEquals(second, restarted.machine.get(key))

            restarted.elect()
            // (S, E] の再適用は省かれる。拒否された batch が新しい状態で再評価されることもない
            assertEquals(listOf(initial, updated, later), restarted.storage.exportHistory().map { it.version })
            assertContentEquals(second, restarted.machine.get(key))
            assertEquals(2, restarted.machine.receipts.size)
            restarted.propose(RaftCommand.Put(otherKey, second))
            // 再選挙の NoOp が rejected の次に入り、その次がこの Put
            assertEquals(listOf(initial, updated, later, rejected + 2), restarted.storage.exportHistory().map { it.version })
        }
    }

    @Test
    fun laggingFollowerInstallsSnapshotIntoPersistentEngine() = runTest {
        withCluster(setOf("a", "b", "c")) { cluster ->
            val leader = cluster.open("a")
            cluster.open("b")
            val lagging = cluster.open("c")
            leader.elect()
            val initial = leader.propose(RaftCommand.Put(key, first))
            assertContentEquals(first, lagging.machine.get(key))
            cluster.setAvailable("c", false)
            val update = ConditionalBatchRequest(
                "client", "update", listOf(KvCondition.RevisionEquals(key, initial)), listOf(KvMutation.Put(key, second)),
            )
            val updated = leader.propose(RaftCommand.ConditionalBatch(update))
            val metadata = leader.runtime.saveMvccSnapshot()
            assertEquals(initial, lagging.storage.exportHistory().single().version)
            leader.runtime.stop()

            val restarted = cluster.open("a")
            restarted.elect()
            // 旧 follower のログにない境界を使うため、通常の AppendEntries では追いつけない
            cluster.setAvailable("c", true)
            restarted.runtime.onHeartbeatTimeout()
            assertEquals(metadata, lagging.runtime.currentNode.log.snapshotMetadata())
            // InstallSnapshot はエンジンの状態を置き換え、base に反映する
            assertEquals(1, lagging.storage.generation())
            assertTrue(lagging.storage.sideRecords().isEmpty())
            assertContentEquals(second, lagging.machine.get(key))
            assertEquals(BatchOutcome.Applied(updated), lagging.machine.receipts.find("client", update.requestId)?.outcome)
            // インストール後に続く NoOp（index 4）も同じ heartbeat で追従する
            assertEquals(updated + 1, lagging.runtime.currentNode.volatileState.lastApplied)
            lagging.runtime.stop()

            // 受信側を再起動してもスナップショットから同じ状態に復元される
            val restartedLagging = cluster.open("c")
            assertIs<FollowerNode>(restartedLagging.runtime.currentNode)
            assertContentEquals(second, restartedLagging.machine.get(key))
            assertEquals(BatchOutcome.Applied(updated), restartedLagging.machine.receipts.find("client", update.requestId)?.outcome)
            assertEquals(metadata.lastIncludedIndex, restartedLagging.runtime.currentNode.volatileState.lastApplied)
            restarted.propose(RaftCommand.Put(otherKey, first))
            restarted.runtime.onHeartbeatTimeout()
            assertContentEquals(first, restartedLagging.machine.get(otherKey))
        }
    }

    @Test
    fun tornTailRecoversEntryFromLogReplay() = runTest {
        withCluster(setOf("a")) { cluster ->
            val a = cluster.open("a")
            a.elect()
            a.propose(RaftCommand.Put(key, first))
            val before = cluster.tailSize("a")
            val update = ConditionalBatchRequest(
                "client", "update", listOf(KvCondition.Absent(otherKey)), listOf(KvMutation.Put(otherKey, second)),
            )
            val updated = a.propose(RaftCommand.ConditionalBatch(update))
            val after = cluster.tailSize("a")
            assertTrue(after > before)
            a.runtime.stop()

            // 最後の ENTRY の書き込みが途中で止まった状態にする（変更も受付記録も残らない）
            cluster.truncateTail("a", before + (after - before) / 2)
            val restarted = cluster.open("a")
            assertNull(restarted.machine.receipts.find("client", update.requestId))
            assertNull(restarted.machine.get(otherKey))

            // log の再適用で失われたエントリが適用され、受付記録もデータと一緒に復元される
            restarted.elect()
            assertEquals(BatchOutcome.Applied(updated), restarted.machine.receipts.find("client", update.requestId)?.outcome)
            assertContentEquals(second, restarted.machine.get(otherKey))
            assertEquals(1, restarted.storage.exportHistory().count { it.key.contentEquals(otherKey) })
            restarted.propose(RaftCommand.ConditionalBatch(update))
            assertEquals(1, restarted.storage.exportHistory().count { it.key.contentEquals(otherKey) })
            assertEquals(1, restarted.machine.receipts.size)
        }
    }

    private suspend fun withCluster(nodeIds: Set<String>, block: suspend (Cluster) -> Unit) {
        val prefix = "fmvcc-raft-${Random.nextLong()}"
        val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
        try {
            withContext(Dispatchers.Default) {
                block(Cluster(scope.coroutineContext, prefix, nodeIds))
            }
        } finally {
            withContext(NonCancellable) {
                scope.cancel()
                for (id in nodeIds) {
                    for (suffix in listOf("log", "state", "snapshot", "log.snapshot-tmp", "state.tmp", "snapshot.snapshot-tmp", "base", "tail", "base.base.tmp", "tail.tail.tmp")) {
                        Fs.getPath("$prefix-$id.$suffix").toFile().deleteIfExists()
                    }
                }
            }
        }
    }

    private class Cluster(
        private val context: CoroutineContext,
        private val prefix: String,
        private val nodeIds: Set<String>,
    ) {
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

        fun base(id: String): FortisFile = Fs.getPath("$prefix-$id.base").toFile()
        fun tail(id: String): FortisFile = Fs.getPath("$prefix-$id.tail").toFile()

        suspend fun setAvailable(id: String, available: Boolean) = network.withLock {
            if (available) unavailable.remove(id) else unavailable.add(id)
        }

        suspend fun tailSize(id: String): Int {
            var size = -1
            tail(id).openRead { input -> size = input.size().toInt() }
            return checkNotNull(size)
        }

        suspend fun truncateTail(id: String, size: Int) {
            tail(id).openWrite(isCreate = true) { output ->
                output.truncate(size.toLong())
                output.sync()
            }
        }

        suspend fun open(id: String): Replica {
            val storage = FileMvccStorageEngine.open(base(id), tail(id), syncEveryWrite = false)
            val machine = StorageEngineStateMachine(storage)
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
            return Replica(runtime, machine, storage)
        }
    }

    private class Replica(
        val runtime: RaftRuntime,
        val machine: StorageEngineStateMachine,
        val storage: FileMvccStorageEngine,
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
    }
}
