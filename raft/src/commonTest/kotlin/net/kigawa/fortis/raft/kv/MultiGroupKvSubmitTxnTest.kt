package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.BatchMode
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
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
import net.kigawa.fortis.raft.transport.InMemoryRaftRpcChannel
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.transport.codec.GroupRaftRpcMessage
import net.kigawa.fortis.raft.transport.codec.RaftRpcCodec
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage
import net.kigawa.fortis.raft.txn.KvTransactionCoordinator
import net.kigawa.fortis.raft.txn.KvTransactionState
import net.kigawa.fortis.raft.txn.ParticipantProposalOutcome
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
        val conflict = assertIs<KvResponse.Value>(
            fixture.service.handle(PRINCIPAL, get("get-2", leftKey)),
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
        val rejected = assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
        assertEquals(0, rejected.failedCondition)
        assertEquals(conflict.revision, rejected.observedRevision)
        assertEquals(aborted.receipt.logIndex, rejected.raftIndex)
        assertContentEquals("a-conflict".encodeToByteArray(), fixture.value(leftKey))
        assertEquals(null, fixture.value(rightKey))

        // 再送も失敗詳細を含む同じ結果に収束する
        assertEquals(
            aborted,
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
    }

    @Test
    fun failedConditionIsMappedToPublicConditionOrder() = runTest {
        val fixture = fixture()
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("seed-left", leftKey, "l0")))
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("seed-right", rightKey, "r0")))
        val rightObserved = assertIs<KvResponse.Value>(fixture.service.handle(PRINCIPAL, get("get-r", rightKey)))
        val staleLeft = assertIs<KvResponse.Value>(fixture.service.handle(PRINCIPAL, get("get-l", leftKey)))
        // left だけ動かし、公開条件列 [right（成立）, left（不成立）] の 2 番目を失敗させる
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("bump-left", leftKey, "l1")))
        val leftNow = assertIs<KvResponse.Value>(fixture.service.handle(PRINCIPAL, get("get-l2", leftKey)))

        val aborted = assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn(
                    "txn-order",
                    listOf(
                        KvCondition.RevisionEquals(rightKey, rightObserved.revision),
                        KvCondition.RevisionEquals(leftKey, staleLeft.revision),
                    ),
                    KvMutation.Put(leftKey, "l-txn".encodeToByteArray()),
                    KvMutation.Put(rightKey, "r-txn".encodeToByteArray()),
                ),
            ),
        )
        val rejected = assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
        // 参加者 batch 内では left の条件が先頭（index 0）だが、公開条件列の位置 1 に写像される
        assertEquals(1, rejected.failedCondition)
        assertEquals(leftNow.revision, rejected.observedRevision)
        assertContentEquals("l1".encodeToByteArray(), fixture.value(leftKey))
        assertContentEquals("r0".encodeToByteArray(), fixture.value(rightKey))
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
    fun singleRangeSubmissionGoesThroughTheTransactionJournal() = runTest {
        // 複数レンジ構成では単一レンジの提出もジャーナル経由に統一し、冪等性の名前空間を一本化する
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
        assertTrue(fixture.journalRevision() > before, "the journal records the single-range submission")

        // 同じ (principal, requestId) で別内容はジャーナルの受付記録で DigestMismatch
        val mismatch = fixture.service.handle(
            PRINCIPAL,
            submitTxn("txn-4", emptyList(), KvMutation.Put(leftKey, "a4-again".encodeToByteArray())),
        )
        assertEquals(KvResponse.DigestMismatch, mismatch)
        assertContentEquals("a4".encodeToByteArray(), fixture.value(leftKey))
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
    fun txnStatusReportsJournalStateAndUnknownRequest() = runTest {
        val fixture = fixture()
        assertIs<KvResponse.ReceiptExpiredOrUnknown>(
            fixture.service.handle(PRINCIPAL, KvRequest.TxnStatus("txn-status-none")),
        )

        // コミット済みトランザクションの状態
        assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn("txn-status-1", emptyList(), KvMutation.Put(leftKey, "s1".encodeToByteArray())),
            ),
        )
        val committed = assertIs<KvResponse.TxnStatus>(
            fixture.service.handle(PRINCIPAL, KvRequest.TxnStatus("txn-status-1")),
        )
        assertEquals(KvTransactionState.COMMITTED, committed.state)
        assertTrue(committed.complete)

        // 版競合で abort したトランザクションの状態
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("seed-s", leftKey, "s0")))
        val observed = assertIs<KvResponse.Value>(fixture.service.handle(PRINCIPAL, get("get-s", leftKey)))
        assertIs<KvResponse.Stored>(
            fixture.service.handle(PRINCIPAL, submit("conflict-s", leftKey, "s-conflict")),
        )
        val aborted = assertIs<KvResponse.Stored>(
            fixture.service.handle(
                PRINCIPAL,
                submitTxn(
                    "txn-status-2",
                    listOf(KvCondition.RevisionEquals(leftKey, observed.revision)),
                    KvMutation.Put(leftKey, "s-txn".encodeToByteArray()),
                ),
            ),
        )
        assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
        val abortedStatus = assertIs<KvResponse.TxnStatus>(
            fixture.service.handle(PRINCIPAL, KvRequest.TxnStatus("txn-status-2")),
        )
        assertEquals(KvTransactionState.ABORTED, abortedStatus.state)
        assertTrue(abortedStatus.complete)
    }

    @Test
    fun txnStatusWithoutJournalIsUnsupported() = runTest {
        val fixture = fixture(withJournal = false)
        val unsupported = assertIs<KvResponse.Unsupported>(
            fixture.service.handle(PRINCIPAL, KvRequest.TxnStatus("txn-status-3")),
        )
        assertEquals("transaction status requires a transaction journal", unsupported.reason)
    }

    @Test
    fun txnStatusOnJournalFollowerReturnsNotLeader() = runTest {
        val fixture = fixture(journalLeader = false)
        val error = assertIs<KvResponse.Error>(
            fixture.service.handle(PRINCIPAL, KvRequest.TxnStatus("txn-status-4")),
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

        // 条件が動いた後の提出は abort する（条件のみの参加者の失敗も公開条件列へ写像する）
        assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, submit("bump", leftKey, "a1")))
        val bumped = assertIs<KvResponse.Value>(fixture.service.handle(PRINCIPAL, get("get-2", leftKey)))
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
        val rejected = assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
        assertEquals(0, rejected.failedCondition)
        assertEquals(bumped.revision, rejected.observedRevision)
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
        return Fixture(service, machines.getValue("left"), machines.getValue("right"), journalMachine, journalRuntime)
    }

    private suspend fun TestScope.runtime(
        id: String,
        peers: Set<String>,
        machine: StorageEngineStateMachine,
        elect: Boolean,
        transport: RaftTransport = LocalRaftTransport(),
    ): RaftRuntime {
        val node = RaftNodeBuilder(
            id,
            peers,
            MemoryRaftPersistentStateStore(),
            RaftVolatileState(),
            MemoryRaftLog(),
            machine,
        ).build()
        val runtime = RaftRuntime(node, transport, backgroundScope.coroutineContext)
        if (elect) {
            runtime.onElectionTimeout()
            assertIs<LeaderNode>(runtime.currentNode)
        }
        return runtime
    }

    @Test
    fun completedRetryReplaysWithoutReachableParticipantLeaders() = runTest {
        val fixture = fixture()
        val request = submitTxn(
            "txn-replay-done",
            emptyList(),
            KvMutation.Put(leftKey, "rd-left".encodeToByteArray()),
            KvMutation.Put(rightKey, "rd-right".encodeToByteArray()),
        )
        val first = assertIs<KvResponse.Stored>(fixture.service.handle(PRINCIPAL, request))

        // 参加レンジはリーダーでなく、既知のリーダーも無い（選挙の過渡期相当）。
        // ジャーナルは同じリーダーなので完了済み記録を読める。
        val leftFollower = runtime(
            "follower-left",
            emptySet(),
            StorageEngineStateMachine(MemoryMvccStorageEngine()),
            elect = false,
        )
        val rightFollower = runtime(
            "follower-right",
            emptySet(),
            StorageEngineStateMachine(MemoryMvccStorageEngine()),
            elect = false,
        )
        val transactions = KvTransactionCoordinator(
            router,
            mapOf("left" to leftFollower, "right" to rightFollower),
            fixture.journalRuntime,
        )
        val manager = RaftGroupManager("follower-node", RaftPeerResolver { RaftPeerAddress("127.0.0.1", 1) })
        val service = MultiGroupKvService(
            router,
            mapOf(
                "left" to SingleGroupKvService(leftFollower),
                "right" to SingleGroupKvService(rightFollower),
            ),
            MultiRangeKvService(manager, router),
            allowedPrincipals = setOf(PRINCIPAL),
            transactions = transactions,
        )

        // 同じ内容の再送は参加レンジに触れず同じ結果を返す
        assertEquals(first, service.handle(PRINCIPAL, request))

        // 同じ requestId の別内容は参加レンジの到達性に関係なく DigestMismatch
        val mismatch = submitTxn(
            "txn-replay-done",
            emptyList(),
            KvMutation.Put(leftKey, "rd-other".encodeToByteArray()),
            KvMutation.Put(rightKey, "rd-other".encodeToByteArray()),
        )
        assertEquals(KvResponse.DigestMismatch, service.handle(PRINCIPAL, mismatch))

        // 未記録の新しい要求は従来どおり参加レンジへ届けられないため Unavailable
        val fresh = submitTxn(
            "txn-replay-new",
            emptyList(),
            KvMutation.Put(leftKey, "rd-new".encodeToByteArray()),
            KvMutation.Put(rightKey, "rd-new".encodeToByteArray()),
        )
        assertIs<KvResponse.Unavailable>(service.handle(PRINCIPAL, fresh))
    }

    private inner class Fixture(
        val service: KvService,
        private val left: StorageEngineStateMachine,
        private val right: StorageEngineStateMachine,
        private val journal: StorageEngineStateMachine,
        val journalRuntime: RaftRuntime,
    ) {
        suspend fun value(key: ByteArray): ByteArray? =
            if (key.contentEquals(leftKey)) left.get(key) else right.get(key)

        suspend fun journalRevision(): Long = journal.latestRevision()
    }

    /**
     * 提案転送（案 2）: ジャーナルのフォロワーに届いた SubmitTxn が、リーダーへ 1 ホップで
     * 転送されて確定すること。転送先で全参加レンジがリーダーでなければ UNAVAILABLE が返る。
     */
    @Test
    fun followerForwardsSubmitTxnToTheJournalLeader() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val leaders = twoNodeFixture(channel, followerNodeId = "n2")
        val request = submitTxn(
            "txn-f1",
            emptyList(),
            KvMutation.Put(leftKey, "f1".encodeToByteArray()),
            KvMutation.Put(rightKey, "f2".encodeToByteArray()),
        )

        // n2 はジャーナルのフォロワー。転送で n1 が処理して確定する
        val stored = assertIs<KvResponse.Stored>(leaders.followerService.handle(PRINCIPAL, request))
        assertIs<KvOutcome.Applied>(stored.receipt.outcome)
        assertContentEquals("f1".encodeToByteArray(), leaders.leaderValue(leftKey))
        assertContentEquals("f2".encodeToByteArray(), leaders.leaderValue(rightKey))

        // 再送も同じ結果に収束する
        assertEquals(stored, assertIs<KvResponse.Stored>(leaders.followerService.handle(PRINCIPAL, request)))
    }

    @Test
    fun forwardedProposalIsUnavailableWhenParticipantLeaderIsElsewhere() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val leaders = twoNodeFixture(channel, followerNodeId = "n2", participantFollowers = setOf("right"))
        val response = leaders.followerService.handle(
            PRINCIPAL,
            submitTxn("txn-f2", emptyList(), KvMutation.Put(leftKey, "f3".encodeToByteArray()), KvMutation.Put(rightKey, "f4".encodeToByteArray())),
        )
        val unavailable = assertIs<KvResponse.Unavailable>(response)
        assertTrue("right" in unavailable.reason, unavailable.reason)
        assertEquals(null, leaders.leaderValue(leftKey))
    }

    /**
     * 1 ホップ制限: 転送された要求（handleForwarded）をジャーナルのリーダーでないノードが
     * 受けても再転送せず `NOT_LEADER` を返す。
     */
    @Test
    fun forwardedRequestIsNotForwardedAgain() = runTest {
        val leaders = twoNodeFixture(InMemoryRaftRpcChannel(), followerNodeId = "n2")
        val request = submitTxn(
            "txn-f3",
            emptyList(),
            KvMutation.Put(leftKey, "f5".encodeToByteArray()),
            KvMutation.Put(rightKey, "f6".encodeToByteArray()),
        )

        // n2 はジャーナルのフォロワー。転送済みの要求は再転送されず NOT_LEADER になる
        val error = assertIs<KvResponse.Error>(
            leaders.followerService.handleForwarded(PRINCIPAL, request),
        )
        assertEquals(KvErrorCode.NOT_LEADER, error.code)
        assertEquals(null, leaders.leaderValue(leftKey))
        assertEquals(null, leaders.leaderValue(rightKey))
    }

    /**
     * 参加者レンジのリーダーが別ノードのとき、ジャーナルリーダーのコーディネーターが
     * 参加者提案（PREPARE / COMMIT_PREPARED）をそのレンジのリーダーへ 1 ホップ転送して確定する。
     */
    @Test
    fun participantLeaderOnAnotherNodeReceivesForwardedProposals() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val cluster = twoNodeFixture(channel, rangeLeaders = mapOf("right" to "n2"))
        val request = submitTxn(
            "txn-p1",
            emptyList(),
            KvMutation.Put(leftKey, "p1-left".encodeToByteArray()),
            KvMutation.Put(rightKey, "p1-right".encodeToByteArray()),
        )
        // n1 はジャーナルと left のリーダー。right のリーダーは n2 なので提案が転送される
        val stored = assertIs<KvResponse.Stored>(cluster.leaderService.handle(PRINCIPAL, request))
        assertIs<KvOutcome.Applied>(stored.receipt.outcome)
        assertContentEquals("p1-left".encodeToByteArray(), cluster.valueOn("n1", leftKey))
        assertContentEquals("p1-right".encodeToByteArray(), cluster.valueOn("n2", rightKey))

        // 再送も同じ結果に収束する
        assertEquals(stored, assertIs<KvResponse.Stored>(cluster.leaderService.handle(PRINCIPAL, request)))
    }

    /**
     * 転送先（n2 の right リーダー）で条件不成立になった参加者提案の失敗詳細が、
     * 転送応答を通って公開条件列へ写像されること。
     */
    @Test
    fun forwardedParticipantRejectionCarriesFailureDetail() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val cluster = twoNodeFixture(channel, rangeLeaders = mapOf("right" to "n2"))
        assertIs<KvResponse.Stored>(
            cluster.leaderService.handle(
                PRINCIPAL,
                submitTxn("seed-r", emptyList(), KvMutation.Put(rightKey, "r0".encodeToByteArray())),
            ),
        )
        // right のリーダーは n2 なので読み取りは n2 に届ける
        val observed = assertIs<KvResponse.Value>(cluster.followerService.handle(PRINCIPAL, get("get-r", rightKey)))
        assertIs<KvResponse.Stored>(
            cluster.leaderService.handle(
                PRINCIPAL,
                submitTxn("bump-r", emptyList(), KvMutation.Put(rightKey, "r1".encodeToByteArray())),
            ),
        )
        val current = assertIs<KvResponse.Value>(cluster.followerService.handle(PRINCIPAL, get("get-r2", rightKey)))
        val request = submitTxn(
            "txn-remote-abort",
            listOf(KvCondition.RevisionEquals(rightKey, observed.revision)),
            KvMutation.Put(leftKey, "l1".encodeToByteArray()),
            KvMutation.Put(rightKey, "r2".encodeToByteArray()),
        )
        val aborted = assertIs<KvResponse.Stored>(cluster.leaderService.handle(PRINCIPAL, request))
        val rejected = assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
        assertEquals(0, rejected.failedCondition)
        assertEquals(current.revision, rejected.observedRevision)
        assertEquals(null, cluster.valueOn("n1", leftKey))
        assertContentEquals("r1".encodeToByteArray(), cluster.valueOn("n2", rightKey))
        // 再送も同じ失敗詳細を返す（ジャーナル記録から復元する）
        assertEquals(aborted, assertIs<KvResponse.Stored>(cluster.leaderService.handle(PRINCIPAL, request)))
    }

    /**
     * フォロワーに届いた SubmitTxn が、ジャーナルリーダー（n1）を経由し、さらに参加レンジの
     * リーダー（n2）へ転送されて確定する端到端の経路。
     */
    @Test
    fun followerForwardsSubmitTxnThroughJournalLeaderToParticipantLeader() = runTest {
        val channel = InMemoryRaftRpcChannel()
        val cluster = twoNodeFixture(channel, rangeLeaders = mapOf("right" to "n2"))
        val request = submitTxn(
            "txn-p2",
            emptyList(),
            KvMutation.Put(leftKey, "p2-left".encodeToByteArray()),
            KvMutation.Put(rightKey, "p2-right".encodeToByteArray()),
        )
        // n2（ジャーナルのフォロワー）→ n1（ジャーナルリーダー）→ n2（right リーダー）
        val stored = assertIs<KvResponse.Stored>(cluster.followerService.handle(PRINCIPAL, request))
        assertIs<KvOutcome.Applied>(stored.receipt.outcome)
        assertContentEquals("p2-left".encodeToByteArray(), cluster.valueOn("n1", leftKey))
        assertContentEquals("p2-right".encodeToByteArray(), cluster.valueOn("n2", rightKey))
    }

    /**
     * 転送された参加者提案を、対象レンジのリーダーでないノードが受けても再転送せず
     * OutcomeUnknown を返す（1 ホップ制限）。
     */
    @Test
    fun forwardedParticipantProposalIsUnknownOnNonLeader() = runTest {
        val channel = InMemoryRaftRpcChannel()
        twoNodeFixture(channel, rangeLeaders = mapOf("right" to "n2"))
        val request = ConditionalBatchRequest(
            "fortis/kv-transaction-participant",
            "txn-p3",
            emptyList(),
            listOf(KvMutation.Put(rightKey, "p3".encodeToByteArray())),
            BatchMode.PREPARE,
        )
        // right のリーダーは n2。n1 の right フォロワーへ転送すると OutcomeUnknown
        val outcome = RpcRaftTransport.forGroup("right", channel)
            .forwardParticipantProposal("n1", "n2", request)
        assertEquals(ParticipantProposalOutcome.OutcomeUnknown, outcome)
    }

    /**
     * 2 ノード構成を作る。既定ではリーダーノード（n1）がジャーナルと全参加レンジのリーダーで、
     * フォロワーノード（n2）の SubmitTxn は InMemory チャネル経由でリーダーへ転送される。
     * [rangeLeaders] で対象レンジのリーダーを別ノードに置ける（参加者提案の転送検証用）。
     */
    private suspend fun TestScope.twoNodeFixture(
        channel: InMemoryRaftRpcChannel,
        followerNodeId: String = "n2",
        leaderNodeId: String = "n1",
        participantFollowers: Set<String> = emptySet(),
        rangeLeaders: Map<String, String> = emptyMap(),
    ): TwoNodeFixture {
        val resolver = RaftPeerResolver { RaftPeerAddress("127.0.0.1", 1) }
        val leaderManager = RaftGroupManager(leaderNodeId, resolver)
        val followerManager = RaftGroupManager(followerNodeId, resolver)
        // グループごとに 1 つの共有 transport で 2 ノードの Raft 複製を結ぶ（heartbeat で
        // フォロワーがリーダーを知り、転送先のヒントが決まる）。2 voter の選挙は
        // 両方のランタイムを transport に登録してから行う
        val metas = listOf(leftMeta, rightMeta)
        val groupIds = metas.map { it.rangeId.value } + JOURNAL_RANGE_ID
        val transports = groupIds.associateWith { LocalRaftTransport() }
        val runtimes = mutableMapOf<Pair<String, String>, RaftRuntime>()
        val machines = mutableMapOf<Pair<String, String>, StorageEngineStateMachine>()

        suspend fun startTwoVoterGroup(meta: RangeMetadata, groupId: String) {
            for (nodeId in listOf(leaderNodeId, followerNodeId)) {
                val peer = if (nodeId == leaderNodeId) followerNodeId else leaderNodeId
                val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
                val nodeRuntime = runtime(
                    nodeId,
                    setOf(peer),
                    machine,
                    elect = false,
                    transport = transports.getValue(groupId),
                )
                transports.getValue(groupId).register(nodeId, nodeRuntime)
                val manager = if (nodeId == leaderNodeId) leaderManager else followerManager
                manager.create(meta, nodeRuntime)
                runtimes[nodeId to groupId] = nodeRuntime
                machines[nodeId to groupId] = machine
            }
        }

        for (meta in metas) {
            val rangeId = meta.rangeId.value
            startTwoVoterGroup(meta, rangeId)
            if (rangeId !in participantFollowers) {
                val elected = runtimes.getValue((rangeLeaders[rangeId] ?: leaderNodeId) to rangeId)
                elected.onElectionTimeout()
                assertIs<LeaderNode>(elected.currentNode)
                // 選挙後に heartbeat を 1 回送り、フォロワーがリーダーのヒントを保持するようにする
                elected.replicate()
            }
        }

        // ジャーナルグループも 2 voter。選挙後に heartbeat を 1 回送り、フォロワーが
        // リーダーのヒント（journalLeaderHint の source）を保持してから転送を検証する
        startTwoVoterGroup(RangeMetadata(KeyRange(JOURNAL_RANGE_ID, null, null)), JOURNAL_RANGE_ID)
        val leaderJournalRuntime = runtimes.getValue(leaderNodeId to JOURNAL_RANGE_ID)
        leaderJournalRuntime.onElectionTimeout()
        assertIs<LeaderNode>(leaderJournalRuntime.currentNode)
        leaderJournalRuntime.replicate()

        val leaderRuntimes = metas.associate { it.rangeId.value to runtimes.getValue(leaderNodeId to it.rangeId.value) }
        val followerRuntimes = metas.associate { it.rangeId.value to runtimes.getValue(followerNodeId to it.rangeId.value) }

        // 参加者提案の転送（案 2）: ジャーナルリーダー（leaderNodeId）は、自分がリーダーでない
        // 参加レンジの提案を、そのレンジのリーダーへグループ付きピア RPC で 1 ホップ転送する
        val forwardParticipant: suspend (String, String, ConditionalBatchRequest) -> ParticipantProposalOutcome =
            { nodeId, rangeId, request ->
                RpcRaftTransport.forGroup(rangeId, channel)
                    .forwardParticipantProposal(nodeId, leaderNodeId, request)
            }
        val leaderTransactions = KvTransactionCoordinator(
            router,
            leaderRuntimes,
            leaderJournalRuntime,
            forwardParticipant = forwardParticipant,
        )
        val leaderService = MultiGroupKvService(
            router,
            leaderRuntimes.mapValues { (_, runtime) -> SingleGroupKvService(runtime) },
            MultiRangeKvService(leaderManager, router),
            allowedPrincipals = setOf(PRINCIPAL),
            transactions = leaderTransactions,
        )
        // 転送された要求は handleForwarded として処理する（1 ホップ制限を効かせる）
        leaderManager.forwardSink = { principal, request -> leaderService.handleForwarded(principal, request) }

        val codec = RaftRpcCodec()
        val forwarder: suspend (String, String, KvRequest.SubmitTxn) -> KvResponse = { nodeId, principal, request ->
            val frame = codec.encodeGroup(
                GroupRaftRpcMessage(
                    JOURNAL_RANGE_ID,
                    RaftRpcMessage.ForwardProposal(followerNodeId, principal, request),
                ),
            )
            val response = codec.decodeGroup(channel.request(nodeId, frame))
            (response.message as? RaftRpcMessage.ForwardProposalResult)?.response
                ?: error("unexpected forward response from $nodeId")
        }
        val followerTransactions = KvTransactionCoordinator(
            router,
            followerRuntimes,
            runtimes.getValue(followerNodeId to JOURNAL_RANGE_ID),
        )
        val followerService = MultiGroupKvService(
            router,
            followerRuntimes.mapValues { (_, runtime) -> SingleGroupKvService(runtime) },
            MultiRangeKvService(followerManager, router),
            allowedPrincipals = setOf(PRINCIPAL),
            transactions = followerTransactions,
            forwardSubmitTxn = forwarder,
        )
        followerManager.forwardSink = { principal, request -> followerService.handleForwarded(principal, request) }

        channel.registerGroupManager(leaderManager)
        channel.registerGroupManager(followerManager)

        return TwoNodeFixture(
            leaderService,
            followerService,
            leaderNodeId,
            machines,
        )
    }

    private inner class TwoNodeFixture(
        val leaderService: KvService,
        val followerService: KvService,
        private val leaderNodeId: String,
        private val machines: Map<Pair<String, String>, StorageEngineStateMachine>,
    ) {
        suspend fun leaderValue(key: ByteArray): ByteArray? = valueOn(leaderNodeId, key)

        suspend fun valueOn(nodeId: String, key: ByteArray): ByteArray? {
            val rangeId = if (key.contentEquals(leftKey)) "left" else "right"
            return machines.getValue(nodeId to rangeId).get(key)
        }
    }

    private companion object {
        const val PRINCIPAL = "submit-txn-test"
        const val JOURNAL_RANGE_ID = "kv-transaction-journal"
    }
}
