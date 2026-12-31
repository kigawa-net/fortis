package net.kigawa.fortis.raft.txn

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.raft.FileRaftPersistentStateStore
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.RaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.BatchMode
import net.kigawa.fortis.raft.batch.BatchOutcome
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.log.RaftLog
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.metrics.FortisMetrics
import net.kigawa.fortis.raft.metrics.InMemoryMetrics
import net.kigawa.fortis.raft.metrics.RaftMetrics
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftProposalNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.scan.RevisionScanClient
import net.kigawa.fortis.raft.scan.ScanRequest
import net.kigawa.fortis.raft.scan.ScanResult
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.ByteArrayKey
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid

class KvTransactionCoordinatorTest {
    private val first = byteArrayOf(1)
    private val second = byteArrayOf(2)
    private val remote = byteArrayOf(20)
    private val old = byteArrayOf(40)
    private val updated = byteArrayOf(41)
    private val table = MultiRaftRouter.fromMetadata(
        listOf(
            RangeMetadata(KeyRange("left", null, byteArrayOf(10)), epoch = 2),
            RangeMetadata(KeyRange("right", byteArrayOf(10), null), epoch = 3),
        ),
    )

    @Test
    fun durableCoordinatorCountsPreparedCommitAndAbort() = runTest {
        val cluster = cluster()
        try {
            val metrics = InMemoryMetrics()
            val coordinator = cluster.coordinator(metrics)

            val multi = coordinator.begin()
            multi.write(first, old)
            multi.write(remote, updated)
            assertTrue(multi.commit())

            val open = coordinator.begin()
            open.write(first, updated)
            assertEquals(KvTransactionState.ABORTED, open.abort())

            val snapshot = metrics.snapshot()
            assertEquals(1L, snapshot.counters[RaftMetrics.TXN_PREPARED])
            assertEquals(1L, snapshot.counters[RaftMetrics.TXN_COMMITTED])
            assertEquals(1L, snapshot.counters[RaftMetrics.TXN_ABORTED])
        } finally {
            cluster.stop()
        }
    }







    // issue #80: active transaction が保持する読み取り版を GC 境界決定が保護することを確認する


    @Test
    fun gcFloorGuardProtectsActiveTransactionReads() = runTest {
        val cluster = cluster()
        try {
            val coordinator = cluster.coordinator()
            // 各レンジのランタイムに GC 下限 guard を設定する（単独リーダーなので各ノードが決定する）
            for ((rangeId, runtime) in mapOf("left" to cluster.left.runtime, "right" to cluster.right.runtime)) {
                runtime.gcFloorGuard = { coordinator.minActiveReadRevision(rangeId) }
            }

            cluster.left.runtime.propose(RaftCommand.Put(first, old))
            cluster.left.runtime.propose(RaftCommand.Put(first, updated))
            val txn = coordinator.begin()
            val readRevision = coordinator.minActiveReadRevision("left")!!
            assertContentEquals(updated, txn.read(first))

            // トランザクションが触らないキーで版を進め、保有版より先に GC 境界を提案しても
            // 保有版の読み取りは壊れない
            cluster.left.runtime.propose(RaftCommand.Put(second, old))
            cluster.left.runtime.proposeCollectGarbage(retainRevisions = 0)
            assertContentEquals(updated, txn.read(first))
            assertIs<ScanResult.Page>(
                RevisionScanClient(cluster.left.runtime)
                    .scanAtRevision(ScanRequest(first, readRevision, null, 10)),
            )

            // 確定後は保護が解除され、読み取り版は圧縮対象に戻る
            assertTrue(txn.commit())
            cluster.left.runtime.propose(RaftCommand.Put(second, updated))
            cluster.left.runtime.proposeCollectGarbage(retainRevisions = 0)
            assertNull(coordinator.minActiveReadRevision("left"))
            assertIs<ScanResult.RevisionCompacted>(
                RevisionScanClient(cluster.left.runtime)
                    .scanAtRevision(ScanRequest(first, readRevision, null, 10)),
            )
        } finally {
            cluster.stop()
        }
    }

    @Test
    fun minActiveReadRevisionTracksTransactionsPerRange() = runTest {
        val cluster = cluster()
        try {
            val coordinator = cluster.coordinator()
            assertNull(coordinator.minActiveReadRevision("left"))
            assertNull(coordinator.minActiveReadRevision("right"))

            cluster.left.runtime.propose(RaftCommand.Put(first, old))
            val txn = coordinator.begin()
            val firstRevision = coordinator.minActiveReadRevision("left")!!
            assertTrue(firstRevision > 0)
            // 書き込みのないレンジの読み取り版は 0 のままで GC を止めない
            assertEquals(0L, coordinator.minActiveReadRevision("right"))

            cluster.left.runtime.propose(RaftCommand.Put(first, updated))
            val newer = coordinator.begin()
            // 保有中のトランザクションが複数あっても最小の版を返す
            assertEquals(firstRevision, coordinator.minActiveReadRevision("left"))
            assertTrue(newer.commit())

            assertTrue(txn.commit())
            assertNull(coordinator.minActiveReadRevision("left"))
        } finally {
            cluster.stop()
        }
    }

    @Test
    fun unguardedGcRejectsCompactedTransactionReads() = runTest {
        // guard 未設定では active transaction の読み取り版が GC で失われ得る。
        // getAt は明示的な例外で拒否する（再試行契約）。このテストはその契約の観察である。
        val cluster = cluster()
        try {
            val coordinator = cluster.coordinator()
            cluster.left.runtime.propose(RaftCommand.Put(first, old))
            cluster.left.runtime.propose(RaftCommand.Put(first, updated))
            val txn = coordinator.begin()
            assertContentEquals(updated, txn.read(first))

            // トランザクションが触らないキーで版を進め、GC で保有版より先に floor を進める
            cluster.left.runtime.propose(RaftCommand.Put(second, old))
            cluster.left.runtime.proposeCollectGarbage(retainRevisions = 0)
            cluster.left.runtime.propose(RaftCommand.Put(second, updated))
            cluster.left.runtime.proposeCollectGarbage(retainRevisions = 0)
            assertFailsWith<IllegalArgumentException> { txn.read(first) }
        } finally {
            cluster.stop()
        }
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun concurrentOperationCountsTransactionLockWait() = runTest {
        val cluster = cluster()
        try {
            val metrics = InMemoryMetrics()
            val coordinator = cluster.coordinator(metrics)
            val txn = coordinator.begin()
            txn.write(first, old)
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            cluster.journal.log.beforeAppend = { entry ->
                if (entry.journalPhase() == JournalPhase.EXECUTING) {
                    entered.complete(Unit)
                    release.await()
                }
            }

            val commit = async { txn.commit() }
            entered.await()
            val contender = async { runCatching { txn.write(second, updated) } }
            runCurrent()
            release.complete(Unit)
            assertTrue(commit.await())
            contender.await()

            assertEquals(1L, metrics.snapshot().counters[RaftMetrics.TXN_LOCK_WAITS])
        } finally {
            cluster.stop()
        }
    }

    @Test
    fun singleRangeWritesUseOneBatchAndOneVersion() = runTest {
        val cluster = cluster()
        val before = cluster.left.log.lastIndex()
        val txn = cluster.coordinator().begin()
        assertEquals(KvTransactionState.IN_FLIGHT, cluster.coordinator().record(txn.id)?.state)
        txn.write(first, old)
        txn.write(second, updated)
        assertContentEquals(old, txn.read(first))
        assertNull(cluster.left.machine.get(first))
        assertTrue(txn.commit())
        assertTrue(txn.commit())

        val index = cluster.left.log.lastIndex()
        assertEquals(before + 1, index)
        val batch = assertIs<RaftCommand.ConditionalBatch>(cluster.left.log.get(index)?.command)
        assertEquals(2, batch.request.mutations.size)
        assertEquals(BatchMode.APPLY, batch.request.mode)
        assertEquals(index, cluster.left.machine.versionOf(first))
        assertEquals(index, cluster.left.machine.versionOf(second))
        assertContentEquals(old, cluster.left.machine.get(first))
        assertContentEquals(updated, cluster.left.machine.get(second))
        assertEquals(KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, true), cluster.coordinator().record(txn.id))

        val deletion = cluster.coordinator().begin()
        deletion.write(first, null)
        assertNull(deletion.read(first))
        assertTrue(deletion.commit())
        assertNull(cluster.left.machine.get(first))
    }

    @Test
    fun readModifyWriteRechecksVersionAtRaftApplyAndRejectsAba() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val seed = service.begin()
        seed.write(first, old)
        assertTrue(seed.commit())

        val stale = service.begin()
        val observed = checkNotNull(stale.read(first))
        stale.write(first, byteArrayOf((observed.single() + 1).toByte()))
        stale.write(second, updated)
        // Advance the version after the coordinator's read, before the participant batch applies.
        cluster.journal.log.beforeAppend = { entry ->
            if (entry.journalPhase() == JournalPhase.EXECUTING) {
                cluster.left.runtime.propose(RaftCommand.Put(first, updated))
                cluster.left.runtime.propose(RaftCommand.Put(first, old))
            }
        }
        assertFalse(stale.commit())
        val batch = assertIs<RaftCommand.ConditionalBatch>(cluster.left.log.get(cluster.left.log.lastIndex())?.command)
        val receipt = cluster.left.machine.receipts.find(batch.request.principal, stale.id.value)
        val rejected = assertIs<BatchOutcome.Rejected>(receipt?.outcome)
        assertEquals(cluster.left.machine.versionOf(first), rejected.observedRevision)
        assertContentEquals(old, cluster.left.machine.get(first))
        assertNull(cluster.left.machine.get(second))
    }

    @Test
    fun concurrentReadModifyWritesPreserveBothIncrementsAfterRetry() = runTest {
        val cluster = cluster()
        val seed = cluster.coordinator().begin()
        seed.write(first, old)
        seed.write(remote, old)
        assertTrue(seed.commit())

        val a = cluster.coordinator().begin()
        val b = cluster.coordinator().begin()
        suspend fun increment(txn: KvTransactionCoordinator.Transaction, expected: ByteArray) {
            for (key in listOf(first, remote)) {
                val value = checkNotNull(txn.read(key))
                assertContentEquals(expected, value)
                txn.write(key, byteArrayOf((value.single() + 1).toByte()))
            }
        }
        increment(a, old)
        increment(b, old)
        val aResult = async { a.commit() }
        val bResult = async { b.commit() }
        assertEquals(1, listOf(aResult.await(), bResult.await()).count { it })

        val retry = cluster.coordinator().begin()
        increment(retry, updated)
        assertTrue(retry.commit())

        val reader = cluster.coordinator().begin()
        val twice = byteArrayOf((updated.single() + 1).toByte())
        assertContentEquals(twice, reader.read(first))
        assertContentEquals(twice, reader.read(remote))
        assertTrue(reader.commit())
    }

    @Test
    fun readsStayOnOneSnapshotAndStaleReadOnlyCommitFails() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val seed = service.begin()
        seed.write(first, old)
        seed.write(remote, old)
        assertTrue(seed.commit())

        val reader = service.begin()
        assertContentEquals(old, reader.read(first))
        val writer = cluster.coordinator().begin()
        writer.write(first, updated)
        writer.write(remote, updated)
        assertTrue(writer.commit())
        assertContentEquals(old, reader.read(remote))
        assertContentEquals(old, reader.read(first))
        assertFalse(reader.commit())

        val fresh = service.begin()
        assertContentEquals(updated, fresh.read(first))
        assertContentEquals(updated, fresh.read(remote))
        assertTrue(fresh.commit())
    }

    @Test
    fun readOnlyParticipantCanRejectAndPreviouslyPreparedWritesStayHidden() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val txn = service.begin()
        assertNull(txn.read(remote))
        txn.write(first, updated)
        cluster.journal.log.beforeAppend = { entry ->
            if (entry.journalPhase() == JournalPhase.EXECUTING) {
                cluster.right.runtime.propose(RaftCommand.Put(remote, old))
            }
        }

        assertFalse(txn.commit())
        assertEquals(KvTransactionRecord(txn.id, KvTransactionState.ABORTED, true), service.record(txn.id))
        assertNull(cluster.left.machine.get(first))
        val prepare = assertIs<RaftCommand.ConditionalBatch>(cluster.left.log.get(cluster.left.log.lastIndex())?.command)
        assertEquals(BatchMode.PREPARE, prepare.request.mode)
        assertIs<BatchOutcome.Applied>(
            cluster.left.machine.receipts.find(prepare.request.principal, prepare.request.requestId)?.outcome,
        )
        assertNull(service.recover())
    }

    @Test
    fun twoCoordinatorsCannotCommitWriteSkew() = runTest {
        val cluster = cluster()
        val a = cluster.coordinator().begin()
        val b = cluster.coordinator().begin()
        assertNull(a.read(remote))
        assertNull(b.read(first))
        a.write(first, updated)
        b.write(remote, updated)
        val firstCommit = async { a.commit() }
        val secondCommit = async { b.commit() }
        assertEquals(1, listOf(firstCommit.await(), secondCommit.await()).count { it })
    }

    @Test
    fun restartAfterPrepareRecoversDurableStateAndCommits() = runTest {
        withRaftFiles { prefix ->
            val original = cluster(prefix)
            val service = original.coordinator()
            val open = service.begin()
            val abandoned = service.begin()
            abandoned.write(second, updated)
            assertEquals(KvTransactionState.ABORTED, abandoned.abort())
            val txn = service.begin()
            txn.write(first, updated)
            txn.write(remote, updated)
            original.journal.log.beforeAppend = { entry ->
                if (entry.journalPhase() == JournalPhase.COMMIT_DECIDED) throw SimulatedCrash()
            }
            assertFailsWith<SimulatedCrash> { txn.commit() }
            assertNull(original.left.machine.get(first))
            assertNull(original.right.machine.get(remote))
            original.stop()

            val restarted = cluster(prefix)
            val recovery = restarted.coordinator()
            assertEquals(KvTransactionRecord(txn.id, KvTransactionState.PREPARED, false), recovery.record(txn.id))
            assertEquals(KvTransactionRecord(open.id, KvTransactionState.IN_FLIGHT, false), recovery.record(open.id))
            assertEquals(KvTransactionState.ABORTED, recovery.abort(open.id))
            assertEquals(KvTransactionRecord(abandoned.id, KvTransactionState.ABORTED, true), recovery.record(abandoned.id))
            assertNull(restarted.left.machine.get(second))
            assertEquals(KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, true), recovery.recover())
            assertContentEquals(updated, restarted.left.machine.get(first))
            assertContentEquals(updated, restarted.right.machine.get(remote))
            assertNull(recovery.recover())
            restarted.stop()
        }
    }

    @Test
    fun restartAfterOnePrepareAbortsWhenTheOtherRangeHasAConflict() = runTest {
        withRaftFiles { prefix ->
            val original = cluster(prefix)
            val service = original.coordinator()
            val txn = service.begin()
            assertNull(txn.read(remote))
            txn.write(first, updated)
            txn.write(remote, updated)
            original.journal.log.beforeAppend = { entry ->
                if (entry.journalPhase() == JournalPhase.EXECUTING) {
                    original.right.runtime.propose(RaftCommand.Put(remote, old))
                }
            }
            original.right.log.beforeAppend = { entry ->
                val command = entry.command as? RaftCommand.ConditionalBatch
                if (command?.request?.mode == BatchMode.PREPARE) throw SimulatedCrash()
            }

            assertFailsWith<SimulatedCrash> { txn.commit() }
            val prepareIndex = original.left.log.lastIndex()
            val prepare = assertIs<RaftCommand.ConditionalBatch>(original.left.log.get(prepareIndex)?.command)
            assertEquals(BatchMode.PREPARE, prepare.request.mode)
            assertIs<BatchOutcome.Applied>(
                original.left.machine.receipts.find(prepare.request.principal, prepare.request.requestId)?.outcome,
            )
            assertNull(original.left.machine.get(first))
            original.stop()

            val restarted = cluster(prefix)
            val recovery = restarted.coordinator()
            assertEquals(KvTransactionRecord(txn.id, KvTransactionState.IN_FLIGHT, false), recovery.record(txn.id))
            val aborted = KvTransactionRecord(txn.id, KvTransactionState.ABORTED, true)
            assertEquals(aborted, recovery.recover())
            assertEquals(aborted, recovery.record(txn.id))
            assertNull(recovery.recover())

            val reader = recovery.begin()
            assertNull(reader.read(first))
            assertContentEquals(old, reader.read(remote))
            assertTrue(reader.commit())
            restarted.stop()
        }
    }

    @Test
    fun restartAfterPartialCommitResumesWithoutReapplyingTheFirstRange() = runTest {
        withRaftFiles { prefix ->
            val original = cluster(prefix)
            val service = original.coordinator()
            val reader = service.begin()
            val txn = service.begin()
            txn.write(first, updated)
            txn.write(remote, updated)
            original.right.log.beforeAppend = { entry ->
                val command = entry.command as? RaftCommand.ConditionalBatch
                if (command?.request?.mode == BatchMode.COMMIT_PREPARED) throw SimulatedCrash()
            }
            assertFailsWith<SimulatedCrash> { txn.commit() }
            assertEquals(KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, false), service.record(txn.id))
            assertNull(reader.read(first))
            assertNull(reader.read(remote))
            assertContentEquals(updated, original.left.machine.get(first))
            assertNull(original.right.machine.get(remote))
            val firstVersion = original.left.machine.versionOf(first)
            original.stop()

            val restarted = cluster(prefix)
            val recovery = restarted.coordinator()
            // begin resolves the durable decision before choosing its snapshot.
            val read = recovery.begin()
            assertContentEquals(updated, read.read(first))
            assertContentEquals(updated, read.read(remote))
            assertTrue(read.commit())
            assertEquals(firstVersion, restarted.left.machine.versionOf(first))
            assertEquals(KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, true), recovery.record(txn.id))
            restarted.stop()
        }
    }

    @Test
    fun collectGarbageRemovesOnlyCompletedRecordsAndKeepsRetention() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val committed = service.begin()
        committed.write(first, old)
        assertTrue(committed.commit())
        val aborted = service.begin()
        aborted.write(second, updated)
        assertEquals(KvTransactionState.ABORTED, aborted.abort())
        val inFlight = service.begin()
        inFlight.write(remote, updated)

        // 新しい完了済み 1 件だけ残し、古い完了済み記録を削除する。実行中は削除しない。
        assertEquals(1, service.collectGarbage(retainCompleted = 1))
        assertNull(service.record(committed.id))
        assertEquals(KvTransactionRecord(aborted.id, KvTransactionState.ABORTED, true), service.record(aborted.id))
        assertEquals(KvTransactionRecord(inFlight.id, KvTransactionState.IN_FLIGHT, false), service.record(inFlight.id))
        assertContentEquals(old, cluster.left.machine.get(first))
        assertNull(cluster.left.machine.get(second))
        assertEquals(KvTransactionState.ABORTED, inFlight.abort())

        // retainCompleted=0 で残りの完了済み記録も削除でき、再実行は無操作になる。
        assertEquals(2, service.collectGarbage())
        assertNull(service.record(aborted.id))
        assertNull(service.record(inFlight.id))
        assertEquals(0, service.collectGarbage())
        assertNull(cluster.right.machine.get(remote))
    }

    @Test
    fun collectedHandleFailsClosedWhileNewTransactionsStillWork() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val seed = service.begin()
        seed.write(first, old)
        assertTrue(seed.commit())
        val done = service.begin()
        done.write(first, updated)
        assertTrue(done.commit())

        assertEquals(2, service.collectGarbage())
        assertNull(service.record(seed.id))
        assertNull(service.record(done.id))
        assertFailsWith<KvTransactionOutcomeUnknownException> { done.commit() }
        assertNull(cluster.left.machine.get(second))

        val next = service.begin()
        assertContentEquals(updated, next.read(first))
        next.write(second, updated)
        assertTrue(next.commit())
        assertContentEquals(updated, cluster.left.machine.get(second))
        assertEquals(KvTransactionRecord(next.id, KvTransactionState.COMMITTED, true), service.record(next.id))
    }

    @Test
    fun crossRangePrepareAndCommitRunInParallel() = runTest {
        val cluster = cluster()
        val txn = cluster.coordinator().begin()
        txn.write(first, old)
        txn.write(remote, old)

        val leftPreparing = CompletableDeferred<Unit>()
        val rightPrepared = CompletableDeferred<Unit>()
        val releaseLeftPrepare = CompletableDeferred<Unit>()
        val leftCommitting = CompletableDeferred<Unit>()
        val rightCommitted = CompletableDeferred<Unit>()
        val releaseLeftCommit = CompletableDeferred<Unit>()
        cluster.left.log.beforeAppend = { entry ->
            val request = (entry.command as? RaftCommand.ConditionalBatch)?.request
            when (request?.mode) {
                BatchMode.PREPARE -> {
                    leftPreparing.complete(Unit)
                    releaseLeftPrepare.await()
                }
                BatchMode.COMMIT_PREPARED -> {
                    leftCommitting.complete(Unit)
                    releaseLeftCommit.await()
                }
                else -> Unit
            }
        }
        cluster.right.log.beforeAppend = { entry ->
            val request = (entry.command as? RaftCommand.ConditionalBatch)?.request
            when (request?.mode) {
                BatchMode.PREPARE -> rightPrepared.complete(Unit)
                BatchMode.COMMIT_PREPARED -> rightCommitted.complete(Unit)
                else -> Unit
            }
        }

        val committing = async { txn.commit() }
        leftPreparing.await()
        // 左の prepare がブロック中でも右の prepare が提案される。
        rightPrepared.await()
        releaseLeftPrepare.complete(Unit)
        // 左の commit がブロック中でも右の commit が提案される。
        leftCommitting.await()
        rightCommitted.await()
        releaseLeftCommit.complete(Unit)
        assertTrue(committing.await())
        assertContentEquals(old, cluster.left.machine.get(first))
        assertContentEquals(old, cluster.right.machine.get(remote))
    }

    @Test
    fun concurrentHistoryIsStrictSerializable() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val seed = service.begin()
        seed.write(first, old)
        seed.write(remote, old)
        assertTrue(seed.commit())

        val observations = mutableListOf<ObservedTxn>()
        var order = 0L
        suspend fun increment(key: ByteArray, writeOther: Boolean) {
            val txn = service.begin()
            val beginOrder = order++
            val reads = mutableMapOf<ByteArrayKey, ByteArray?>()
            val writes = mutableMapOf<ByteArrayKey, ByteArray?>()
            val keyRef = ByteArrayKey(key.copyOf())
            val observed = txn.read(key)?.copyOf()
            reads[keyRef] = observed
            val next = byteArrayOf(((observed?.single() ?: 0) + 1).toByte())
            writes[keyRef] = next
            txn.write(key, next)
            if (writeOther) {
                val other = if (key.contentEquals(first)) remote else first
                val otherRef = ByteArrayKey(other.copyOf())
                val otherObserved = txn.read(other)?.copyOf()
                reads[otherRef] = otherObserved
                val otherNext = byteArrayOf(((otherObserved?.single() ?: 0) + 1).toByte())
                writes[otherRef] = otherNext
                txn.write(other, otherNext)
            }
            val committed = txn.commit()
            val endOrder = order++
            if (committed) {
                observations += ObservedTxn(txn.id.value, beginOrder, endOrder, reads, writes)
            }
        }

        List(6) { index ->
            async { increment(if (index % 2 == 0) first else remote, index >= 4) }
        }.awaitAll()
        assertTrue(observations.isNotEmpty())
        val checker = TransactionHistoryChecker(
            mapOf(
                ByteArrayKey(first.copyOf()) to old,
                ByteArrayKey(remote.copyOf()) to old,
            ),
        )
        assertTrue(checker.isStrictSerializable(observations))

        // 存在しないキーの読み取りを捏造した履歴は拒否される。
        val tampered = observations.map { txn ->
            if (txn === observations.first()) {
                ObservedTxn(
                    txn.id,
                    txn.beginOrder,
                    txn.endOrder,
                    txn.reads + (ByteArrayKey(second.copyOf()) to updated),
                    txn.writes,
                )
            } else {
                txn
            }
        }
        assertFalse(checker.isStrictSerializable(tampered))
    }

    @Test
    fun collectGarbageCanReclaimAbandonedOpenRecordsWithRevisionCutoff() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val abandoned = service.begin()
        abandoned.write(first, old)
        val keep = service.begin()
        val abandonedRevision = cluster.journal.machine.versionOf(
            "record/${abandoned.id.value}".encodeToByteArray(),
        )
        val keepRevision = cluster.journal.machine.versionOf(
            "record/${keep.id.value}".encodeToByteArray(),
        )
        assertEquals(0, service.collectGarbage(openBeforeRevision = abandonedRevision - 1))
        assertEquals(KvTransactionRecord(abandoned.id, KvTransactionState.IN_FLIGHT, false), service.record(abandoned.id))

        assertEquals(1, service.collectGarbage(openBeforeRevision = abandonedRevision))
        assertNull(service.record(abandoned.id))
        assertEquals(KvTransactionRecord(keep.id, KvTransactionState.IN_FLIGHT, false), service.record(keep.id))
        assertFailsWith<KvTransactionOutcomeUnknownException> { abandoned.commit() }
        assertNull(cluster.left.machine.get(first))
        assertEquals(KvTransactionState.ABORTED, keep.abort())
        assertTrue(abandonedRevision < keepRevision)
    }

    @Test
    fun collectedRecordsStayRemovedAfterRestart() {
        runTest {
            withRaftFiles { prefix ->
                val original = cluster(prefix)
                val service = original.coordinator()
                val txn = service.begin()
                txn.write(first, updated)
                txn.write(remote, updated)
                assertTrue(txn.commit())
                assertEquals(1, service.collectGarbage())
                assertNull(service.record(txn.id))
                original.stop()

                val restarted = cluster(prefix)
                val recovery = restarted.coordinator()
                assertNull(recovery.record(txn.id))
                assertContentEquals(updated, restarted.left.machine.get(first))
                assertContentEquals(updated, restarted.right.machine.get(remote))
                val next = recovery.begin()
                assertContentEquals(updated, next.read(first))
                next.write(second, old)
                assertTrue(next.commit())
                assertContentEquals(old, restarted.left.machine.get(second))
                restarted.stop()
            }
        }
    }

    @Test
    fun collectGarbageKeepsExecutingTransactionAndActiveRecordReportsIt() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val txn = service.begin()
        txn.write(first, old)
        txn.write(remote, old)

        val leftPreparing = CompletableDeferred<Unit>()
        val releaseLeft = CompletableDeferred<Unit>()
        cluster.left.log.beforeAppend = { entry ->
            val request = (entry.command as? RaftCommand.ConditionalBatch)?.request
            if (request?.mode == BatchMode.PREPARE) {
                leftPreparing.complete(Unit)
                releaseLeft.await()
            }
        }
        val committing = async { txn.commit() }
        leftPreparing.await()
        val executing = service.activeRecord()
        assertEquals(txn.id, executing?.id)
        assertEquals(KvTransactionState.IN_FLIGHT, executing?.state)
        assertEquals(0, service.collectGarbage())
        assertEquals(executing, service.activeRecord())
        releaseLeft.complete(Unit)
        assertTrue(committing.await())
        assertNull(service.activeRecord())
        assertEquals(KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, true), service.record(txn.id))
        assertEquals(1, service.collectGarbage())
        assertNull(service.record(txn.id))
    }

    @Test
    fun perRangeAccessedKeyLimitIsEnforcedBeforeCommit() = runTest {
        val cluster = cluster()
        val txn = cluster.coordinator().begin()
        for (index in 0 until 64) {
            txn.write(byteArrayOf(1, index.toByte()), old)
        }
        val overflow = byteArrayOf(1, 64.toByte())
        assertFailsWith<IllegalArgumentException> { txn.write(overflow, old) }
        assertFailsWith<IllegalArgumentException> { txn.read(overflow) }
        assertTrue(txn.commit())
        assertContentEquals(old, cluster.left.machine.get(byteArrayOf(1, 63.toByte())))
    }

    @Test
    fun retryAfterUnknownCommitOutcomeCompletesOnce() = runTest {
        val cluster = cluster()
        val txn = cluster.coordinator().begin()
        txn.write(first, updated)
        txn.write(remote, updated)
        var injected = false
        cluster.journal.log.beforeAppend = { entry ->
            if (!injected && entry.journalPhase() == JournalPhase.COMMIT_DECIDED) {
                injected = true
                throw RaftProposalNotLeaderException()
            }
        }

        assertFailsWith<KvTransactionOutcomeUnknownException> { txn.commit() }
        assertNull(cluster.left.machine.get(first))
        assertNull(cluster.right.machine.get(remote))
        assertEquals(KvTransactionState.PREPARED, cluster.coordinator().record(txn.id)?.state)

        assertTrue(txn.commit())
        assertContentEquals(updated, cluster.left.machine.get(first))
        assertContentEquals(updated, cluster.right.machine.get(remote))
        val leftVersion = cluster.left.machine.versionOf(first)
        val rightVersion = cluster.right.machine.versionOf(remote)
        assertTrue(txn.commit())
        assertEquals(leftVersion, cluster.left.machine.versionOf(first))
        assertEquals(rightVersion, cluster.right.machine.versionOf(remote))
    }

    @Test
    fun drainForReconfigurationRecoversActiveAndAbortsOpen() = runTest {
        val cluster = cluster()
        val service = cluster.coordinator()
        val abandoned = service.begin()
        abandoned.write(first, old)
        val txn = service.begin()
        txn.write(first, updated)
        txn.write(remote, updated)
        cluster.journal.log.beforeAppend = { entry ->
            if (entry.journalPhase() == JournalPhase.COMMIT_DECIDED) throw SimulatedCrash()
        }
        assertFailsWith<SimulatedCrash> { txn.commit() }
        assertNull(cluster.left.machine.get(first))
        assertNull(cluster.right.machine.get(remote))
        cluster.journal.log.beforeAppend = {}

        assertEquals(1, service.drainForReconfiguration())
        assertEquals(KvTransactionRecord(txn.id, KvTransactionState.COMMITTED, true), service.record(txn.id))
        assertEquals(KvTransactionRecord(abandoned.id, KvTransactionState.ABORTED, true), service.record(abandoned.id))
        assertNull(service.activeRecord())
        assertContentEquals(updated, cluster.left.machine.get(first))
        assertContentEquals(updated, cluster.right.machine.get(remote))
        assertNull(cluster.left.machine.get(second))
        assertEquals(0, service.drainForReconfiguration())
        assertFalse(abandoned.commit())
    }

    private fun RaftLogEntry.journalPhase(): JournalPhase? {
        val batch = command as? RaftCommand.ConditionalBatch ?: return null
        val mutation = batch.request.mutations.first() as KvMutation.Put
        return JournalRecord.decode(mutation.value).phase
    }

    @OptIn(ExperimentalUuidApi::class)
    private suspend fun withRaftFiles(test: suspend (String) -> Unit) {
        val prefix = "./fortis-txn-test-${Uuid.random()}"
        try {
            // File operations dispatch to real I/O threads; Raft deadlines use real time here.
            withContext(Dispatchers.Default) { test(prefix) }
        } finally {
            withContext(NonCancellable) {
                for (id in listOf("left", "right", "journal")) {
                    for (suffix in listOf("log", "state", "state.tmp")) {
                        Fs.getPath("$prefix-$id.$suffix").toFile().deleteIfExists()
                    }
                }
            }
        }
    }

    private suspend fun TestScope.cluster(prefix: String? = null): Cluster =
        Cluster(node("left", prefix), node("right", prefix), node("journal", prefix))

    private suspend fun TestScope.node(id: String, prefix: String?): Node {
        val store: RaftPersistentStateStore = if (prefix == null) MemoryRaftPersistentStateStore()
        else FileRaftPersistentStateStore(Fs.getPath("$prefix-$id.state").toFile())
        val log = TestLog(
            if (prefix == null) MemoryRaftLog() else FileRaftLog.open(Fs.getPath("$prefix-$id.log").toFile()),
        )
        val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
        val node = RaftNodeBuilder(id, emptySet(), store, RaftVolatileState(), log, machine).build()
        val context = if (prefix == null) backgroundScope.coroutineContext
        else backgroundScope.coroutineContext + Dispatchers.Default
        val runtime = RaftRuntime(node, LocalRaftTransport(), context)
        runtime.onElectionTimeout()
        return Node(runtime, log, machine)
    }

    private inner class Cluster(val left: Node, val right: Node, val journal: Node) {
        fun coordinator(metrics: FortisMetrics? = null) = KvTransactionCoordinator(
            table, mapOf("left" to left.runtime, "right" to right.runtime), journal.runtime, metrics,
        )

        suspend fun stop() {
            for (node in listOf(left, right, journal)) node.runtime.stop()
        }
    }

    private class TestLog(private val delegate: RaftLog) : RaftLog by delegate {
        var beforeAppend: suspend (RaftLogEntry) -> Unit = {}

        override suspend fun append(entry: RaftLogEntry) {
            beforeAppend(entry)
            delegate.append(entry)
        }
    }

    private data class Node(val runtime: RaftRuntime, val log: TestLog, val machine: StorageEngineStateMachine)

    private class SimulatedCrash : RuntimeException()
}
