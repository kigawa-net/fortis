package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.KvCondition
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
import net.kigawa.fortis.raft.txn.KvTransactionCoordinator
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * 複数レンジ構成の公開 `SubmitTxn` 経路。単一レンジは既存 Submit と同じ経路、
 * 跨レンジは journal の 2PC で確定することを検証する。
 */
class MultiGroupKvSubmitTxnTest {
    private val boundary = byteArrayOf(0x6D, 0x00)
    private val leftMeta = RangeMetadata(KeyRange("left", null, boundary))
    private val rightMeta = RangeMetadata(KeyRange("right", boundary, null))
    private val router = MultiRaftRouter.fromMetadata(listOf(rightMeta, leftMeta))
    private val leftKey = "alpha".encodeToByteArray()
    private val rightKey = "zeta".encodeToByteArray()

    @Test
    fun crossRangeSubmissionCommitsBothRangesAndReplaysTheSameReceipt() = runTest {
        val fixture = fixture()
        val request = submitTxn(
            "txn-1",
            emptyList(),
            KvMutation.Put(leftKey, "a1".encodeToByteArray()),
            KvMutation.Put(rightKey, "z1".encodeToByteArray()),
        )
        val first = assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, request))
        assertIs<KvOutcome.Applied>(first.receipt.outcome)
        assertContentEquals("a1".encodeToByteArray(), fixture.value(leftKey))
        assertContentEquals("z1".encodeToByteArray(), fixture.value(rightKey))

        assertEquals(first, fixture.service.handle(PRINCIPAL, request))
        assertContentEquals("a1".encodeToByteArray(), fixture.value(leftKey))
    }

    @Test
    fun staleConditionAbortsTheWholeCrossRangeTransaction() = runTest {
        val fixture = fixture()
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("seed", leftKey, "a0")))
        val observed = assertIs<KvResponse.Value>(fixture.service.handle(PRINCIPAL, get("get-1", leftKey)))
        assertContentEquals("a0".encodeToByteArray(), observed.value)

        // 提出前に他者が alpha を動かす
        assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submit("conflict", leftKey, "a-conflict"),
            ),
        )
        val aborted = assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn(
                    "txn-2",
                    listOf(KvCondition.RevisionEquals(leftKey, observed.revision)),
                    KvMutation.Put(leftKey, "a-txn".encodeToByteArray()),
                    KvMutation.Put(rightKey, "z-txn".encodeToByteArray()),
                ),
            ),
        )
        assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
        assertContentEquals("a-conflict".encodeToByteArray(), fixture.value(leftKey))
        assertEquals(null, fixture.value(rightKey))
    }

    @Test
    fun sameRequestIdWithDifferentContentIsRejectedAsDigestMismatch() = runTest {
        val fixture = fixture()
        val first = assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn(
                    "txn-3",
                    emptyList(),
                    KvMutation.Put(leftKey, "a3".encodeToByteArray()),
                    KvMutation.Put(rightKey, "z3".encodeToByteArray()),
                ),
            ),
        )
        val mismatch = fixture.service.handle(
            PRINCIPAL,
            submitTxn(
                "txn-3",
                emptyList(),
                KvMutation.Put(leftKey, "a3-again".encodeToByteArray()),
                KvMutation.Put(rightKey, "z3-again".encodeToByteArray()),
            ),
        )
        assertEquals(KvResponse.DigestMismatch, mismatch)
        assertContentEquals("a3".encodeToByteArray(), fixture.value(leftKey))
        assertContentEquals("z3".encodeToByteArray(), fixture.value(rightKey))
    }

    @Test
    fun singleRangeSubmissionBypassesTheTransactionJournal() = runTest {
        val fixture = fixture()
        val before = fixture.journalRevision()
        val stored = assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn("txn-4", emptyList(), KvMutation.Put(leftKey, "a4".encodeToByteArray())),
            ),
        )
        assertIs<KvOutcome.Applied>(stored.receipt.outcome)
        assertContentEquals("a4".encodeToByteArray(), fixture.value(leftKey))
        assertEquals(before, fixture.journalRevision())
    }

    @Test
    fun crossRangeSubmissionWithoutJournalIsUnsupported() = runTest {
        val fixture = fixture(withJournal = false)
        val response = fixture.service.handle(
            PRINCIPAL,
            submitTxn("txn-5", emptyList(), KvMutation.Put(leftKey, "a5".encodeToByteArray()), KvMutation.Put(rightKey, "z5".encodeToByteArray())),
        )
        val unsupported = assertIs<KvResponse.Unsupported>(response)
        assertEquals("cross-range SubmitTxn requires a transaction journal", unsupported.reason)
    }

    @Test
    fun followerNodeReturnsNotLeaderWithJournalHint() = runTest {
        // ジャーナルの選挙を行わない（このノードはジャーナルのフォロワーのまま）
        val fixture = fixture(journalLeader = false)
        val error = assertIs<KvResponse.Error>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn("txn-6", emptyList(), KvMutation.Put(leftKey, "a6".encodeToByteArray()), KvMutation.Put(rightKey, "z6".encodeToByteArray())),
            ),
        )
        assertEquals(KvErrorCode.NOT_LEADER, error.code)
    }

    @Test
    fun participantFollowerIsUnavailableUntilElection() = runTest {
        // ジャーナルと left はリーダー、right はフォロワーのまま。案 1 では転送せず UNAVAILABLE
        val fixture = fixture(participantFollowers = setOf("right"))
        val unavailable = assertIs<KvResponse.Unavailable>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn("txn-7", emptyList(), KvMutation.Put(leftKey, "a7".encodeToByteArray()), KvMutation.Put(rightKey, "z7".encodeToByteArray())),
            ),
        )
        assertTrue("right" in unavailable.reason, unavailable.reason)
        // 変更はどちらのレンジにも適用されていない
        assertEquals(null, fixture.value(leftKey))
        assertEquals(null, fixture.value(rightKey))
    }

    @Test
    fun conditionOnlyParticipantPreparesWithoutMutations() = runTest {
        // left は条件のみ（変更なし）、right に変更。条件のみの参加者は PREPARE で参加する
        val fixture = fixture()
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("seed", leftKey, "a0")))
        val observed = assertIs<KvResponse.Value>(fixture.service.handle(PRINCIPAL, get("get-1", leftKey)))

        val applied = assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn(
                    "txn-8",
                    listOf(KvCondition.RevisionEquals(leftKey, observed.revision)),
                    KvMutation.Put(rightKey, "z8".encodeToByteArray()),
                ),
            ),
        )
        assertIs<KvOutcome.Applied>(applied.receipt.outcome)

        // 条件が動いた後の提出は abort する
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("bump", leftKey, "a1")))
        val aborted = assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn(
                    "txn-9",
                    listOf(KvCondition.RevisionEquals(leftKey, observed.revision)),
                    KvMutation.Put(rightKey, "z9".encodeToByteArray()),
                ),
            ),
        )
        assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
        assertContentEquals("z8".encodeToByteArray(), fixture.value(rightKey))
    }

    @Test
    fun oversizedJournalRecordIsRejectedAsInvalidArgument() = runTest {
        // ジャーナル記録 1 件に参加者全員の batch を載せるため、上限超過は INVALID_ARGUMENT
        val fixture = fixture()
        val bigValue = ByteArray(600 * 1024) { it.toByte() }
        val error = assertIs<KvResponse.Error>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn(
                    "txn-10",
                    emptyList(),
                    KvMutation.Put(leftKey, bigValue),
                    KvMutation.Put(rightKey, bigValue),
                ),
            ),
        )
        assertEquals(KvErrorCode.INVALID_ARGUMENT, error.code)
    }

    private fun submit(requestId: String, key: ByteArray, value: String) = KvRequest.Submit(
        requestId,
        KvConditionalBatch(emptyList(), listOf(KvMutation.Put(key, value.encodeToByteArray()))),
    )

    private fun submitTxn(
        requestId: String,
        conditions: List<KvCondition>,
        vararg mutations: KvMutation,
    ) = KvRequest.SubmitTxn(requestId, KvConditionalBatch(conditions, mutations.toList()))

    private fun get(requestId: String, key: ByteArray) = KvRequest.GetWithRevision(requestId, key)

    private suspend fun TestScope.fixture(
        withJournal: Boolean = true,
        journalLeader: Boolean = true,
        participantFollowers: Set<String> = emptySet(),
    ): Fixture {
        val manager = RaftGroupManager("n1", RaftPeerResolver { RaftPeerAddress("127.0.0.1", 1) })
        val runtimes = mutableMapOf<String, RaftRuntime>()
        val machines = mutableMapOf<String, StorageEngineStateMachine>()
        for (meta in listOf(leftMeta, rightMeta)) {
            val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
            // 選挙を行わなければフォロワーのまま（リーダー配置のフォールバックの検証用）
            val runtime = runtime("n1", emptySet(), machine, elect = meta.rangeId.value !in participantFollowers)
            manager.create(meta, runtime)
            runtimes[meta.rangeId.value] = runtime
            machines[meta.rangeId.value] = machine
        }
        val journalMachine = StorageEngineStateMachine(MemoryMvccStorageEngine())
        val journalRuntime = runtime("n1", emptySet(), journalMachine, elect = journalLeader)
        val transactions = if (withJournal) {
            KvTransactionCoordinator(
                router,
                mapOf("left" to runtimes.getValue("left"), "right" to runtimes.getValue("right")),
                journalRuntime,
            )
        } else {
            null
        }
        val groups = runtimes.mapValues { (_, runtime) -> SingleGroupKvService(runtime) }
        val service = MultiGroupKvService(
            router,
            groups,
            MultiRangeKvService(manager, router),
            allowedPrincipals = setOf(PRINCIPAL),
            transactions = transactions,
        )
        return Fixture(service, machines.getValue("left"), machines.getValue("right"), journalMachine)
    }

    private suspend fun TestScope.runtime(
        id: String,
        peers: Set<String>,
        machine: StorageEngineStateMachine,
        elect: Boolean,
    ): RaftRuntime {
        val node = RaftNodeBuilder(
            id,
            peers,
            MemoryRaftPersistentStateStore(),
            RaftVolatileState(),
            MemoryRaftLog(),
            machine,
        ).build()
        val runtime = RaftRuntime(node, LocalRaftTransport(), backgroundScope.coroutineContext)
        if (elect) {
            runtime.onElectionTimeout()
            assertIs<LeaderNode>(runtime.currentNode)
        }
        return runtime
    }

    private inner class Fixture(
        val service: KvService,
        private val left: StorageEngineStateMachine,
        private val right: StorageEngineStateMachine,
        private val journal: StorageEngineStateMachine,
    ) {
        suspend fun value(key: ByteArray): ByteArray? =
            if (key.contentEquals(leftKey)) left.get(key) else right.get(key)

        suspend fun journalRevision(): Long = journal.latestRevision()
    }

    private companion object {
        const val PRINCIPAL = "submit-txn-test"
    }
}
