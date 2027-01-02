package net.kigawa.fortis.raft.sim

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.raft.RaftCommand
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * シードで決定的な Raft シミュレーションによる安全性の検証（#57）。
 *
 * 分断・喪失・重複・遅延・クラッシュ再起動の下で [SimCluster.checkInvariants] が
 * 常に空であること、および回復後に全ノードが収束して台帳（commit 済みコマンド）を
 * 保持し続けることを確認する。壊れた実装（vote の喪失・fsync 前の追記の喪失）を
 * 模した故障が不変条件違反として検出できることも確認する（harness 効果の証明）。
 */
class RaftSimSafetyTest {
    @Test
    fun threeVoterSeededRunsPreserveSafetyUnderFaults() = runTest {
        for (seed in 1L..3L) {
            val cluster = SimCluster(
                scope = this,
                nodeIds = listOf("node-1", "node-2", "node-3"),
                seed = seed,
                policy = FaultPolicy(dropProbability = 0.08, duplicateProbability = 0.08, delayedResponseProbability = 0.2),
            )
            runFaultScenario(cluster, seed, steps = 25)
        }
    }

    @Test
    fun fiveVoterSeededRunsPreserveSafetyUnderFaults() = runTest {
        for (seed in 1L..2L) {
            val cluster = SimCluster(
                scope = this,
                nodeIds = listOf("node-1", "node-2", "node-3", "node-4", "node-5"),
                seed = seed,
                policy = FaultPolicy(dropProbability = 0.08, duplicateProbability = 0.08, delayedResponseProbability = 0.2),
            )
            runFaultScenario(cluster, seed, steps = 15)
        }
    }

    @Test
    fun asymmetricNetworkCutOnlyBlocksOneDirection() {
        val network = SimNetwork(setOf("a", "b"))
        network.cutOneWay("a", "b")
        assertTrue(!network.connected("a", "b"))
        assertTrue(network.connected("b", "a"))
        network.isolateOutgoing("b")
        assertTrue(!network.connected("b", "a"))
        network.heal()
        assertTrue(network.connected("a", "b"))
        assertTrue(network.connected("b", "a"))
    }

    /**
     * 非対称分断のシナリオ: リーダーからの送信だけを落とす。リーダーのハートビートは届かず、
     * 他のノードが選挙を始めて新しい任期の RequestVote をリーダーへ送る（受信は通る）ので、
     * 旧リーダーは降格し、残りの多数派が新しいリーダーを選ぶ。回復後は全ノードが収束する。
     */
    @Test
    fun outgoingIsolatedLeaderLosesLeadershipAndClusterRecovers() = runTest {
        val cluster = SimCluster(this, listOf("node-1", "node-2", "node-3"))
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.settle()
        cluster.recordApplied()

        val oldLeader = cluster.nodes().single { it.isLeader }
        cluster.isolateOutgoing(oldLeader.nodeId)
        cluster.advance(2.seconds)
        cluster.settle()
        cluster.recordApplied()
        assertTrue(!oldLeader.isLeader, "outgoing-isolated leader must step down")
        assertTrue(cluster.checkInvariants().isEmpty(), "violations: ${cluster.checkInvariants()}")

        val outcome = cluster.clientPut()
        assertEquals(PutOutcome.COMMITTED, outcome.outcome)
        assertTrue(cluster.checkInvariants().isEmpty(), "violations: ${cluster.checkInvariants()}")

        cluster.healAndSettle()
        cluster.advance(1.seconds)
        cluster.settle()
        cluster.recordApplied()
        val violations = cluster.checkInvariants()
        assertTrue(violations.isEmpty(), "final violations=$violations")
        val coverage = cluster.checkLedgerCoverage()
        assertTrue(coverage.isEmpty(), "ledger violations=$coverage")
        cluster.stopAll()
    }

    /**
     * 選挙タイムアウトの偏り: 大きな偏りを入れたノードは他ノードが応答できる間は
     * リーダーになりにくく、偏りがある状態でも故障混在の安全性不変条件と収束を保つ。
     */
    @Test
    fun timerSkewSteersElectionAndPreservesSafety() = runTest {
        val cluster = SimCluster(
            scope = this,
            nodeIds = listOf("node-1", "node-2", "node-3"),
            timerSkewMs = mapOf("node-1" to 2000L),
        )
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.settle()
        cluster.recordApplied()
        val leader = cluster.nodes().single { it.isLeader }
        assertTrue(leader.nodeId != "node-1", "heavily skewed node must not win the initial election")
        assertEquals(PutOutcome.COMMITTED, cluster.clientPut().outcome)
        assertTrue(cluster.checkInvariants().isEmpty(), "violations: ${cluster.checkInvariants()}")
        cluster.stopAll()

        val skewed = SimCluster(
            scope = this,
            nodeIds = listOf("node-1", "node-2", "node-3"),
            seed = 7L,
            policy = FaultPolicy(
                dropProbability = 0.08,
                duplicateProbability = 0.08,
                delayedResponseProbability = 0.2,
            ),
            timerSkewMs = mapOf("node-1" to 1200L, "node-3" to 600L),
        )
        runFaultScenario(skewed, seed = 7L, steps = 10)
    }

    /**
     * クライアント履歴の接続: seed 固定の故障シナリオで Put / Read を記録し、
     * 実際の Raft 実装が返した履歴が線形化可能であることを検査する。
     */
    @Test
    fun recordedClientHistoryIsLinearizableUnderFaults() = runTest {
        val cluster = SimCluster(
            scope = this,
            nodeIds = listOf("node-1", "node-2", "node-3"),
            seed = 11L,
            policy = FaultPolicy(
                dropProbability = 0.05,
                duplicateProbability = 0.05,
                delayedResponseProbability = 0.1,
            ),
        )
        val rng = Random(11L * 17 + 3)
        val deletedKeys = mutableSetOf<String>()
        var nextValue = 1
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.settle()
        cluster.recordApplied()

        repeat(12) { step ->
            when (rng.nextInt(10)) {
                in 0..2 -> cluster.randomCut()
                3 -> cluster.heal()
                4 -> {
                    val target = cluster.nodes()[rng.nextInt(cluster.nodes().size)].nodeId
                    cluster.crashAndRestart(target)
                }
                else -> {}
            }
            val key = "k" + rng.nextInt(1, 3)
            when (rng.nextInt(4)) {
                0 -> cluster.clientKvPut(key, "v${nextValue++}")
                1 -> cluster.clientKvRead(key)
                2 -> if (deletedKeys.add(key)) {
                    cluster.clientKvDelete(key)
                } else {
                    cluster.clientKvRead(key)
                }
                else -> cluster.clientKvPutIfAbsent(key, "v${nextValue++}")
            }
            cluster.advance(SimCluster.HEARTBEAT * 2)
            cluster.recordApplied()
            val violations = cluster.checkInvariants()
            assertTrue(violations.isEmpty(), "step=$step violations=$violations")
        }

        cluster.healAndSettle()
        cluster.advance(1.seconds)
        cluster.settle()
        cluster.recordApplied()
        val violations = cluster.checkInvariants()
        assertTrue(violations.isEmpty(), "final violations=$violations")
        val coverage = cluster.checkLedgerCoverage()
        assertTrue(coverage.isEmpty(), "ledger violations=$coverage")

        val history = cluster.history()
        assertTrue(history.isNotEmpty(), "history must contain recorded operations")
        val check = LinearizabilityChecker.check(history)
        assertTrue(check.ok, "history is not linearizable: ${check.violation} history=$history")
        cluster.stopAll()
    }

    /**
     * 条件付き batch の履歴と冪等再送: 不在時の PutIfAbsent は適用され、存在時は
     * ConditionFailed になる。同じ requestId の再送は再適用せず同じ結果を返し、
     * 1 度目の呼び出しと再送をまとめた履歴も線形化可能である。
     */
    @Test
    fun conditionalBatchHistoryAndRetryIdempotencyAreChecked() = runTest {
        val cluster = SimCluster(this, listOf("node-1", "node-2", "node-3"))
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.settle()
        cluster.recordApplied()

        assertEquals(KvOperationResult.Ok, cluster.clientKvPut("cond-k", "v1")?.result)
        assertEquals(
            KvOperationResult.ConditionFailed,
            cluster.clientKvPutIfAbsent("cond-k", "v2")?.result,
        )
        assertEquals(KvOperationResult.ReadValue("v1"), cluster.clientKvRead("cond-k")?.result)
        assertEquals(KvOperationResult.Ok, cluster.clientKvDelete("cond-k")?.result)

        assertEquals(
            KvOperationResult.Ok,
            cluster.clientKvPutIfAbsent("cond-k", "v3", requestId = "batch-retry")?.result,
        )
        val appliedBefore = cluster.nodes().sumOf { node ->
            node.stateMachine.applied.count { it is RaftCommand.ConditionalBatch }
        }
        assertEquals(
            KvOperationResult.Ok,
            cluster.clientKvPutIfAbsent("cond-k", "v3", requestId = "batch-retry")?.result,
        )
        val appliedAfter = cluster.nodes().sumOf { node ->
            node.stateMachine.applied.count { it is RaftCommand.ConditionalBatch }
        }
        assertEquals(appliedBefore, appliedAfter, "retry must not re-apply the conditional batch")
        assertEquals(KvOperationResult.ReadValue("v3"), cluster.clientKvRead("cond-k")?.result)

        val history = cluster.history()
        val check = LinearizabilityChecker.check(history)
        assertTrue(check.ok, "history is not linearizable: ${check.violation} history=$history")
        assertTrue(cluster.checkInvariants().isEmpty(), "violations: ${cluster.checkInvariants()}")
        cluster.healAndSettle()
        assertTrue(cluster.checkLedgerCoverage().isEmpty(), "ledger violations=${cluster.checkLedgerCoverage()}")
        cluster.stopAll()
    }

    /**
     * フォロワーの一時停止: 残りの多数派で書き込みを続け、再開後に遅れて追いつく。
     * その後リーダーも一時停止し、残りの 2 ノードで再選挙して書き込みを続けられること。
     */
    @Test
    fun pausedFollowerCatchesUpAndPausedLeaderIsReplaced() = runTest {
        val cluster = SimCluster(this, listOf("node-1", "node-2", "node-3"))
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.settle()
        cluster.recordApplied()

        val leader = cluster.nodes().single { it.isLeader }
        val follower = cluster.nodes().first { it != leader }
        cluster.pause(follower.nodeId)
        val first = cluster.clientKvPut("paused-k", "v1")
        assertEquals(KvOperationResult.Ok, first?.result)
        cluster.advance(SimCluster.HEARTBEAT * 2)
        cluster.settle()
        cluster.recordApplied()
        assertTrue(cluster.checkInvariants().isEmpty(), "violations: ${cluster.checkInvariants()}")

        cluster.resume(follower.nodeId)
        cluster.advance(500.milliseconds)
        cluster.settle()
        cluster.recordApplied()
        val afterResume = cluster.checkInvariants()
        assertTrue(afterResume.isEmpty(), "violations after resume=$afterResume")
        assertEquals(KvOperationResult.ReadValue("v1"), cluster.clientKvRead("paused-k")?.result)

        val currentLeader = cluster.nodes().single { it.isLeader }
        cluster.pause(currentLeader.nodeId)
        cluster.advance(2.seconds)
        cluster.settle()
        cluster.recordApplied()
        val newLeader = cluster.nodes().singleOrNull { it.isLeader }
        assertTrue(newLeader != null, "a new leader must be elected without the paused leader")
        assertEquals(KvOperationResult.Ok, cluster.clientKvPut("new-k", "v2")?.result)

        cluster.resume(currentLeader.nodeId)
        cluster.advance(1.seconds)
        cluster.settle()
        cluster.recordApplied()
        cluster.healAndSettle()
        cluster.advance(1.seconds)
        cluster.settle()
        cluster.recordApplied()
        val violations = cluster.checkInvariants()
        assertTrue(violations.isEmpty(), "final violations=$violations")
        val coverage = cluster.checkLedgerCoverage()
        assertTrue(coverage.isEmpty(), "ledger violations=$coverage")
        cluster.stopAll()
    }

    @Test
    fun crashRestartLosesVolatileProgressAndRecoversCommittedState() = runTest {
        val cluster = SimCluster(this, listOf("node-1", "node-2", "node-3"))
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.settle()
        cluster.recordApplied()
        val committed = cluster.clientKvPut("crash-k", "v1")
        assertEquals(KvOperationResult.Ok, committed?.result)

        val follower = cluster.nodes().first { !it.isLeader }
        cluster.crashAndRestart(follower.nodeId)
        val restarted = cluster.node(follower.nodeId).observe()
        assertEquals(0L, restarted.commitIndex, "commitIndex is volatile and must reset on restart")
        assertEquals(0L, restarted.lastApplied, "lastApplied is volatile and must reset on restart")

        // 状態機械の適用済み状態は残っているため、リーダーからの読み取りは引き続き可能。
        assertEquals(KvOperationResult.ReadValue("v1"), cluster.clientKvRead("crash-k")?.result)

        cluster.healAndSettle()
        cluster.advance(1.seconds)
        cluster.settle()
        cluster.recordApplied()
        val violations = cluster.checkInvariants()
        assertTrue(violations.isEmpty(), "final violations=$violations")
        val coverage = cluster.checkLedgerCoverage()
        assertTrue(coverage.isEmpty(), "ledger violations=$coverage")
        assertTrue(cluster.node(follower.nodeId).observe().lastApplied >= 1L, "restarted follower must catch up")
        cluster.stopAll()
    }

    /**
     * harness 効果の証明 1: 「fsync 前の追記を失う」壊れたディスクを模す。
     * リーダーと分断された多数派パートナだけが知る commit 済みエントリが、
     * 両ノードの喪失（片方は log だけ破壊）で失われたとき、台帳の網羅検査がそれを検出する。
     */
    @Test
    fun truncatedFollowerLogLosesCommittedEntryAndIsDetected() = runTest {
        val cluster = SimCluster(this, listOf("node-1", "node-2", "node-3"))
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.recordApplied()
        val leader = cluster.nodes().first { it.isLeader }
        val others = cluster.nodes().filter { it != leader }
        val keeper = others[0] // 分断されて put を受け取れない側
        val target = others[1] // リーダーとだけ多数派を組み、後で log を壊す側

        // put 1 は全ノードに複製して commit する。
        val first = cluster.clientPut()
        assertEquals(PutOutcome.COMMITTED, first.outcome)

        // keeper を孤立させ、リーダー + target だけで put 2 を commit する。
        cluster.cut(keeper.nodeId, leader.nodeId)
        cluster.cut(keeper.nodeId, target.nodeId)
        val second = cluster.clientPut()
        assertEquals(PutOutcome.COMMITTED, second.outcome)
        assertTrue(second.index != null && second.index > first.index!!)

        // リーダーは二度と戻らないクラッシュ。target は fsync 前の追記（put 2）を失って再起動する。
        leader.stop()
        cluster.crashAndRestart(target.nodeId, truncateLogFrom = second.index)

        // 回復する。残り 2 voter で選挙が進み、commit 済みだった put 2 はどこにも残らない。
        cluster.healAndSettle()
        cluster.advance(1.seconds)
        cluster.settle()
        cluster.recordApplied()

        // クラスタ自体は機能し続ける（リーダーはちょうど 1 台）。
        val leaders = cluster.nodes().count { it.isLeader }
        assertEquals(1, leaders, "cluster should recover with exactly one leader")

        // 安全性不変条件（選挙・log・適用・単調性）は壊れていない。
        assertTrue(cluster.checkInvariants().isEmpty(), "invariants: ${cluster.checkInvariants()}")

        // しかし commit 済みコマンドが失われたことは、台帳の網羅検査で検出されなければならない。
        val coverage = cluster.checkLedgerCoverage()
        assertTrue(coverage.isNotEmpty(), "lost committed entry must be detected, got: $coverage")
        cluster.stopAll()
    }

    /**
     * harness 効果の証明 2: 「再起動で vote の記憶を失う」壊れた実装を模す。
     * 同じ term で 2 人の候補に票を渡す経路を作り、選挙安全性の検査が検出することを確認する。
     */
    @Test
    fun forgottenVoteIsDetectedByElectionSafetyCheck() = runTest {
        // 選挙安全性の検査は、票の観測記録に対して直接検証できる。
        // 実機では RequestVoteHandler が term と votedFor を durable に保存してから
        // 票を渡すため起こらないが、検査単体の有効性をここで固定する。
        val cluster = SimCluster(this, listOf("node-1", "node-2", "node-3"))
        cluster.start()
        cluster.settle()

        // 観測記録に同じ (投票者, term) の別候補への票を注入する。実機では
        // RequestVoteHandler が term と votedFor を durable に保存してから票を渡すため
        // 起こらないが、検査単体の有効性をここで固定する。
        val observer = cluster.node("node-1").transport
        if (observer.grantedVotes.isEmpty()) {
            observer.grantedVotes += Triple("node-2", 1L, "node-1")
        }
        val (voter, term, candidate) = observer.grantedVotes.first()
        val impostor = listOf("node-1", "node-2", "node-3").first { it != candidate }
        observer.grantedVotes += Triple(voter, term, impostor)

        val violations = cluster.checkInvariants()
        assertTrue(
            violations.any { it.contains("granted multiple candidates") },
            "double vote must be detected, got: $violations",
        )
        cluster.stopAll()
    }

    /** 故障シナリオ: 分断・回復・クラッシュ再起動を繰り返し、各ステップで不変条件を検査する。 */
    private suspend fun TestScope.runFaultScenario(
        cluster: SimCluster,
        seed: Long,
        steps: Int,
    ) {
        val rng = Random(seed * 17 + 3)
        cluster.start()
        cluster.advance(400.milliseconds)
        cluster.recordApplied()

        repeat(steps) { step ->
            // スクリプト化した故障（シードで決まる）。再起動は log を壊さない正当なもの。
            when (rng.nextInt(10)) {
                in 0..2 -> cluster.randomCut()
                3 -> cluster.heal()
                4 -> {
                    val target = cluster.nodes()[rng.nextInt(cluster.nodes().size)].nodeId
                    cluster.crashAndRestart(target)
                }
                else -> {}
            }

            val outcome = cluster.clientPut()
            cluster.advance(SimCluster.HEARTBEAT * 2)
            cluster.recordApplied()

            val violations = cluster.checkInvariants()
            assertTrue(
                violations.isEmpty(),
                "seed=$seed step=$step outcome=$outcome violations=$violations",
            )
        }

        // 回復して収束する。全ノードが同じ適用履歴に到達し、台帳を保持し続けること。
        cluster.healAndSettle()
        cluster.advance(1.seconds)
        cluster.settle()
        cluster.recordApplied()

        val violations = cluster.checkInvariants()
        assertTrue(violations.isEmpty(), "seed=$seed final violations=$violations")
        val coverage = cluster.checkLedgerCoverage()
        assertTrue(coverage.isEmpty(), "seed=$seed ledger violations=$coverage")
        cluster.stopAll()
    }
}
