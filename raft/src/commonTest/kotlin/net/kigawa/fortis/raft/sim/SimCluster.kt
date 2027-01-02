package net.kigawa.fortis.raft.sim

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.RaftPersistentState
import net.kigawa.fortis.raft.RaftStateMachine
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.CoroutineRaftTimer
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.node.RaftTimeoutEvent
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/** 再起動で破棄される（揮発性の）進行状態の 1 サンプル。 */
data class ObservedProgress(
    val generation: Int,
    val term: Long,
    val commitIndex: Long,
    val lastApplied: Long,
)

enum class PutOutcome { COMMITTED, UNKNOWN, NO_LEADER }

/** クライアント書き込みの結果。UNKNOWN は結果不明（失敗ではない）。[index] は commit した log index。 */
data class ClientPut(val outcome: PutOutcome, val index: Long?)

/**
 * 条件付き batch の適用結果。`applied = false` のときは [failedCondition] が最初に
 * 成立しなかった条件の位置（conditions の添字）を表す。
 */
data class SimBatchOutcome(val applied: Boolean, val failedCondition: Int?)

/** シミュレーションで書き込むコマンド。値で一意に識別できる。 */
fun put(value: Int): RaftCommand = RaftCommand.Put(byteArrayOf(value.toByte()), byteArrayOf(value.toByte()))

/**
 * シードで決定的に動く Raft シミュレーションクラスタ（#57）。
 *
 * 仮想時間（`runTest`）の上で 3 / 5 voter の Raft を動かし、[FaultPolicy] と [SimNetwork] による
 * 故障・分断・クラッシュ再起動を注入する。適用結果と観測は [checkInvariants] /
 * [checkLedgerCoverage] で検証する。
 */
@OptIn(ExperimentalCoroutinesApi::class)
class SimCluster(
    private val scope: TestScope,
    nodeIds: List<String>,
    seed: Long = 0L,
    policy: FaultPolicy = FaultPolicy(),
    /**
     * ノードごとに選挙タイムアウトの基準値へ加える偏り（ms、既定 0）。非負のみ。
     * 値が大きいノードほど選挙を起こしにくく、小さいノードがリーダーになりやすい。
     */
    timerSkewMs: Map<String, Long> = emptyMap(),
) {
    private val network = SimNetwork(nodeIds.toSet())
    private val local = LocalRaftTransport()
    private val nodes: Map<String, SimNode>
    private val random = Random(seed)

    /** 観測された適用（= commit 確定）コマンドの台帳。一度入ったら二度と失われないこと。 */
    private val committedLedger = LinkedHashSet<RaftCommand>()
    private var nextPutValue = 1

    private val clientHistory = mutableListOf<HistoryOperation>()
    private var historyClock = 0L
    private var nextRequestId = 1

    init {
        require(nodeIds.size >= 3) { "simulation needs at least 3 voters" }
        require(timerSkewMs.keys.all { it in nodeIds }) { "timerSkewMs has unknown node: $timerSkewMs" }
        require(timerSkewMs.values.all { it >= 0L }) { "timerSkewMs must be non-negative: $timerSkewMs" }
        nodes = nodeIds.associateWith { nodeId ->
            SimNode(
                scope = scope,
                nodeId = nodeId,
                peerIds = nodeIds.toSet() - nodeId,
                nodeIndex = nodeIds.indexOf(nodeId),
                seed = seed * 31 + nodeIds.indexOf(nodeId),
                network = network,
                local = local,
                policy = policy,
                timerSkewMs = timerSkewMs[nodeId] ?: 0L,
            )
        }
    }

    class SimNode(
        private val scope: TestScope,
        val nodeId: String,
        private val peerIds: Set<String>,
        nodeIndex: Int,
        seed: Long,
        network: SimNetwork,
        private val local: LocalRaftTransport,
        policy: FaultPolicy,
        timerSkewMs: Long = 0L,
    ) {
        val transport = FaultyTransport(nodeId, network, local, seed, policy)
        val log = MemoryRaftLog()
        val stateMachine = SimStateMachine()

        /** 再起動で破棄される揮発状態。クラッシュ再起動のたびに新しいインスタンスへ置き換える。 */
        var volatileState = RaftVolatileState()
            private set
        private val electionRandom = Random(seed)
        private val electionTimeoutBaseMs = 150L + nodeIndex * 40L + timerSkewMs

        /** 再起動のたびに 1 進める。進行の単調性は同一 generation 内でのみ検証する。 */
        var generation = 0
            private set

        lateinit var runtime: RaftRuntime
            private set

        /** この generation 内の観測履歴。再起動でリセットする。 */
        val observations = mutableListOf<ObservedProgress>()

        /** 初回の構築と開始。以降の操作の前に必ず呼ぶ。 */
        suspend fun start(): Unit = startWith(RaftPersistentState())

        private suspend fun startWith(durable: RaftPersistentState) {
            buildRuntime(durable)
            runtime.start()
        }

        private suspend fun buildRuntime(durable: RaftPersistentState) {
            lateinit var runtime: RaftRuntime
            val timer = CoroutineRaftTimer(
                scope = scope,
                electionTimeoutProvider = {
                    // 決定的だが対称でない選挙タイムアウト（スプリット投票の回避と再現性の両立）
                    (electionTimeoutBaseMs + electionRandom.nextLong(0L, 120L)).milliseconds
                },
                heartbeatInterval = HEARTBEAT,
                onTimeout = { event ->
                    when (event) {
                        RaftTimeoutEvent.Election -> runtime.onElectionTimeout()
                        RaftTimeoutEvent.Heartbeat -> runtime.onHeartbeatTimeout()
                    }
                },
            )
            val node = RaftNodeBuilder(
                nodeId = nodeId,
                peerIds = peerIds,
                persistentStateStore = MemoryRaftPersistentStateStore(durable),
                volatileState = volatileState,
                log = log,
                stateMachine = stateMachine,
                timer = timer,
            ).build()
            runtime = RaftRuntime(
                node,
                transport,
                proposalCoroutineContext = scope.coroutineContext,
            )
            this.runtime = runtime
            local.register(nodeId, runtime)
            generation += 1
            observations.clear()
        }

        suspend fun stop() = runtime.stop()

        /**
         * クラッシュして再起動する。揮発状態（commitIndex / lastApplied）は失われ、
         * durable な term / vote と log は残る。
         *
         * [forgetVote] は「再起動で vote の記憶を失う」壊れた実装を模す（harness 効果証明用）。
         * [truncateLogFrom] は「fsync 前の追記を失う」壊れたディスクを模す。どちらも不変条件違反を
         * 検出できることを [RaftSimSafetyTest] で確認する。
         */
        suspend fun crashAndRestart(forgetVote: Boolean = false, truncateLogFrom: Long? = null) {
            val durableTerm = runtime.currentNode.persistentState.currentTerm
            val durableVote = if (forgetVote) null else runtime.currentNode.persistentState.votedFor
            stop()
            check(local.unregister(nodeId)) { "node was not registered: $nodeId" }
            if (truncateLogFrom != null) log.truncateFrom(truncateLogFrom)
            // 揮発状態（commitIndex / lastApplied）はプロセスとともに失われる。
            // 永続化された term / vote / log と状態機械の状態から作り直す。
            volatileState = RaftVolatileState()
            startWith(RaftPersistentState(durableTerm, durableVote))
        }

        fun observe(): ObservedProgress = ObservedProgress(
            generation = generation,
            term = runtime.currentNode.persistentState.currentTerm,
            commitIndex = volatileState.commitIndex,
            lastApplied = volatileState.lastApplied,
        )

        /** 一時停止中（タイマも RPC も動かない）なら true。 */
        var paused: Boolean = false
            private set

        val isLeader: Boolean
            get() = !paused && runtime.currentNode is LeaderNode

        /** プロセスを一時停止する。状態とログは保持し、タイマと RPC への参加だけ止める。 */
        suspend fun pause() {
            check(!paused) { "node is already paused: $nodeId" }
            paused = true
            stop()
            check(local.unregister(nodeId)) { "node was not registered: $nodeId" }
        }

        /** 一時停止したノードを再開する。揮発状態も保持したまま選挙タイマを張り直す。 */
        suspend fun resume() {
            check(paused) { "node is not paused: $nodeId" }
            val current = runtime.currentNode.persistentState
            val durable = RaftPersistentState(current.currentTerm, current.votedFor)
            paused = false
            startWith(durable)
        }
    }

    /** 再適用（再起動後の log リプレイ）を冪等に扱う状態機械。 */
    class SimStateMachine : RaftStateMachine {
        private val seen = mutableSetOf<List<Byte>>()
        private val seenDeleteKeys = mutableSetOf<List<Byte>>()
        private val values = mutableMapOf<String, String>()
        private val revisions = mutableMapOf<String, Long>()
        private val batchReceipts = mutableMapOf<Pair<String, String>, BatchReceipt>()

        /** 初回適用順の適用履歴。再起動後の同一コマンドの再適用は追記しない。 */
        val applied = mutableListOf<RaftCommand>()

        override suspend fun apply(command: RaftCommand) {
            when (command) {
                is RaftCommand.Put -> {
                    if (!seen.add(command.value.toList())) return
                    val key = command.key.decodeToString()
                    values[key] = command.value.decodeToString()
                    revisions[key] = (revisions[key] ?: 0L) + 1L
                }
                is RaftCommand.Delete -> {
                    // シミュレーションでは Delete は同じキーについて高々 1 回だけ発行する
                    // （内容で重複を判定するため、同じキーの再削除は再生と区別できない）。
                    if (!seenDeleteKeys.add(command.key.toList())) return
                    val key = command.key.decodeToString()
                    values.remove(key)
                    revisions[key] = (revisions[key] ?: 0L) + 1L
                }
                is RaftCommand.ConditionalBatch -> {
                    val request = command.request
                    val receiptKey = request.principal to request.requestId
                    val digest = request.requestDigest.toList()
                    val existing = batchReceipts[receiptKey]
                    if (existing != null) {
                        // 同じ requestId は何度適用しても最初の結果だけを記録し、状態を変えない。
                        // 別内容の再適用は受付記録の照会で DigestMismatch になる契約のため無視する。
                        return
                    }
                    val failed = request.conditions.indexOfFirst { !conditionHolds(it) }
                    val outcome = if (failed >= 0) {
                        SimBatchOutcome(applied = false, failedCondition = failed)
                    } else {
                        for (mutation in request.mutations) applyMutation(mutation)
                        SimBatchOutcome(applied = true, failedCondition = null)
                    }
                    batchReceipts[receiptKey] = BatchReceipt(digest, outcome)
                }
                else -> {}
            }
            applied += command
        }

        /** 線形化読み取り用に、適用済みのキーの値を返す（無ければ null）。 */
        fun value(key: String): String? = values[key]

        /** キーのシミュレーション上の revision（初回書き込み前は 0）。 */
        fun revision(key: String): Long = revisions[key] ?: 0L

        /** 適用済みの条件付き batch の結果（未適用・未記録なら null）。 */
        fun batchOutcome(principal: String, requestId: String): SimBatchOutcome? =
            batchReceipts[principal to requestId]?.outcome

        private fun conditionHolds(condition: KvCondition): Boolean = when (condition) {
            is KvCondition.Absent -> values[condition.key.decodeToString()] == null
            is KvCondition.RevisionEquals -> revision(condition.key.decodeToString()) == condition.revision
        }

        private fun applyMutation(mutation: KvMutation) {
            val key = mutation.key.decodeToString()
            when (mutation) {
                is KvMutation.Put -> values[key] = mutation.value.decodeToString()
                is KvMutation.Delete -> values.remove(key)
            }
            revisions[key] = (revisions[key] ?: 0L) + 1L
        }

        private data class BatchReceipt(val digest: List<Byte>, val outcome: SimBatchOutcome)
    }

    fun node(nodeId: String): SimNode = nodes.getValue(nodeId)

    fun nodes(): List<SimNode> = nodes.values.toList()

    suspend fun start() {
        nodes.values.forEach { it.start() }
    }

    suspend fun stopAll() {
        nodes.values.forEach { it.runtime.stop() }
    }

    /** 仮想時間を [duration] 進め、期限の来たタイマーと RPC を処理する。 */
    fun advance(duration: Duration) {
        scope.advanceTimeBy(duration)
        scope.runCurrent()
    }

    /** commit 確定後の伝播と適用が終わるまで進める。 */
    fun settle() = advance(HEARTBEAT * 4)

    /**
     * 現在のリーダーに 1 件書き込む。commit と適用を [settle] で確定させる。
     * リーダー不在・追放・失敗は UNKNOWN として返す（結果不明は失敗ではない）。
     */
    suspend fun clientPut(): ClientPut {
        val leader = nodes.values.firstOrNull { it.isLeader } ?: return ClientPut(PutOutcome.NO_LEADER, null)
        val command = put(nextPutValue)
        nextPutValue += 1
        return try {
            val entry = leader.runtime.appendCommand(command)
            settle()
            recordApplied()
            val outcome =
                if (leader.stateMachine.applied.contains(command)) PutOutcome.COMMITTED else PutOutcome.UNKNOWN
            ClientPut(outcome, entry.index)
        } catch (failure: Exception) {
            recordApplied()
            ClientPut(PutOutcome.UNKNOWN, null)
        }
    }

    /**
     * クライアント履歴（[HistoryOperation]）を記録する Put。値は一意にし、結果が確定できなければ
     * UNKNOWN（pending）として残す。リーダーがいないときは何も記録しない。
     */
    suspend fun clientKvPut(key: String, value: String): HistoryOperation? {
        val leader = nodes.values.firstOrNull { it.isLeader } ?: return null
        val requestId = "kv-${nextRequestId++}"
        val invoke = ++historyClock
        val operation = KvOperation.Put(key, value)
        val command = RaftCommand.Put(key.encodeToByteArray(), value.encodeToByteArray())
        val result = try {
            leader.runtime.appendCommand(command)
            settle()
            recordApplied()
            if (leader.stateMachine.applied.contains(command)) {
                KvOperationResult.Ok
            } else {
                KvOperationResult.Unknown
            }
        } catch (_: Exception) {
            recordApplied()
            KvOperationResult.Unknown
        }
        val recorded = HistoryOperation(requestId, operation, invoke, ++historyClock, result)
        clientHistory += recorded
        return recorded
    }

    /**
     * クライアント履歴を記録する Delete。同じキーへの Delete は各シミュレーションで 1 回まで。
     * リーダーがいないときは何も記録しない。
     */
    suspend fun clientKvDelete(key: String): HistoryOperation? {
        val leader = nodes.values.firstOrNull { it.isLeader } ?: return null
        val requestId = "kv-${nextRequestId++}"
        val invoke = ++historyClock
        val operation = KvOperation.Delete(key)
        val command = RaftCommand.Delete(key.encodeToByteArray())
        val result = try {
            leader.runtime.appendCommand(command)
            settle()
            recordApplied()
            if (leader.stateMachine.applied.contains(command)) {
                KvOperationResult.Ok
            } else {
                KvOperationResult.Unknown
            }
        } catch (_: Exception) {
            recordApplied()
            KvOperationResult.Unknown
        }
        val recorded = HistoryOperation(requestId, operation, invoke, ++historyClock, result)
        clientHistory += recorded
        return recorded
    }

    /**
     * クライアント履歴を記録する条件付き書き込み（キーが不在のときだけ Put する）
     * 単一キー条件付き batch（#44 / #57）。
     *
     * [requestId] を指定すると同じ要求の再送を模せる。受付記録が既にある場合は再適用せず
     * 同じ結果を返す。リーダーがいないときは何も記録しない。
     */
    suspend fun clientKvPutIfAbsent(
        key: String,
        value: String,
        requestId: String? = null,
    ): HistoryOperation? {
        val leader = nodes.values.firstOrNull { it.isLeader } ?: return null
        val id = requestId ?: "batch-${nextRequestId++}"
        val invoke = ++historyClock
        val operation = KvOperation.PutIfAbsent(key, value)
        val request = ConditionalBatchRequest(
            principal = "sim",
            requestId = id,
            conditions = listOf(KvCondition.Absent(key.encodeToByteArray())),
            mutations = listOf(KvMutation.Put(key.encodeToByteArray(), value.encodeToByteArray())),
        )
        val command = RaftCommand.ConditionalBatch(request)
        val result = try {
            val known = leader.stateMachine.batchOutcome(request.principal, request.requestId)
            if (known != null) {
                batchResult(known)
            } else {
                leader.runtime.appendCommand(command)
                settle()
                recordApplied()
                val outcome = leader.stateMachine.batchOutcome(request.principal, request.requestId)
                if (outcome == null) KvOperationResult.Unknown else batchResult(outcome)
            }
        } catch (_: Exception) {
            recordApplied()
            KvOperationResult.Unknown
        }
        val recorded = HistoryOperation(id, operation, invoke, ++historyClock, result)
        clientHistory += recorded
        return recorded
    }

    private fun batchResult(outcome: SimBatchOutcome): KvOperationResult =
        if (outcome.applied) KvOperationResult.Ok else KvOperationResult.ConditionFailed

    /**
     * クライアント履歴を記録する線形化可能読み取り。リーダーがいないときは何も記録しない。
     * リーダー交代などで結果が得られなければ UNKNOWN（pending の読み取り）として残す。
     */
    suspend fun clientKvRead(key: String): HistoryOperation? {
        val leader = nodes.values.firstOrNull { it.isLeader } ?: return null
        val requestId = "kv-${nextRequestId++}"
        val invoke = ++historyClock
        val result = try {
            val value = leader.runtime.linearizableRead { machine ->
                (machine as SimStateMachine).value(key)
            }
            KvOperationResult.ReadValue(value)
        } catch (_: Exception) {
            KvOperationResult.Unknown
        }
        val recorded = HistoryOperation(requestId, KvOperation.Read(key), invoke, ++historyClock, result)
        clientHistory += recorded
        return recorded
    }

    /** ここまでに記録したクライアント履歴のコピー。 */
    fun history(): List<HistoryOperation> = clientHistory.toList()

    /** 観測された適用を台帳に追加し、進行の観測を取る。各ステップの末尾で呼ぶ。 */
    fun recordApplied() {
        for (node in nodes.values) {
            committedLedger.addAll(node.stateMachine.applied)
        }
        for (node in nodes.values) node.observations += node.observe()
    }

    suspend fun crashAndRestart(nodeId: String, forgetVote: Boolean = false, truncateLogFrom: Long? = null) {
        nodes.getValue(nodeId).crashAndRestart(forgetVote, truncateLogFrom)
    }

    /** ノードを一時停止する（タイマ・RPC・クライアント操作から外す）。状態とログは保持する。 */
    suspend fun pause(nodeId: String) = nodes.getValue(nodeId).pause()

    /** 一時停止したノードを再開する。 */
    suspend fun resume(nodeId: String) = nodes.getValue(nodeId).resume()

    fun cut(a: String, b: String) = network.cut(a, b)

    /** [from] から [to] への RPC だけを落とす非対称分断。逆方向は通る。 */
    fun cutOneWay(from: String, to: String) = network.cutOneWay(from, to)

    fun isolate(alone: String) = network.isolate(alone)

    /** [alone] からの送信だけを落とす（受信と応答は通る）。 */
    fun isolateOutgoing(alone: String) = network.isolateOutgoing(alone)

    fun heal() = network.heal()

    /** すべてのノード対の分断を解いて収束させる。 */
    fun healAndSettle() {
        heal()
        settle()
        recordApplied()
    }

    /** ランダムな 1 対の分断を作る（シードで決まる）。 */
    fun randomCut(): Pair<String, String> {
        val ids = nodes.keys.toList()
        val a = ids[random.nextInt(ids.size)]
        var b = ids[random.nextInt(ids.size)]
        while (b == a) b = ids[random.nextInt(ids.size)]
        network.cut(a, b)
        return a to b
    }

    /** ランダムに 1 台だけ孤立させる（シードで決まる）。 */
    fun randomIsolate(): String {
        val alone = nodes.keys.toList()[random.nextInt(nodes.size)]
        isolate(alone)
        return alone
    }

    /**
     * 安全性不変条件の検証。違反の説明（反例の種）を返す。空なら違反なし。
     * - 選挙安全性: 同一 (投票者, term) は高々 1 候補、同一 term のリーダーは高々 1 台
     * - commit 済み接頭辞の一貫性: commit 済み範囲（min(commitIndex) まで）の log は同一
     * - 適用の接頭辞一貫性: 任意の 2 ノードの適用履歴は片方が他方の接頭辞
     * - 単調性: 同一 generation 内で term / commitIndex / lastApplied は非減少
     */
    suspend fun checkInvariants(): List<String> {
        val violations = mutableListOf<String>()
        checkElectionSafety(violations)
        checkCommittedPrefixConsistency(violations)
        checkAppliedPrefixCompatibility(violations)
        checkMonotonicity(violations)
        return violations
    }

    /**
     * 台帳の網羅: 一度適用（commit 確定）が観測されたコマンドは、すべてのノードの適用履歴に
     * 残る（commit 済みエントリの喪失・上書きがないこと）。収束後の最終確認に使う。
     */
    fun checkLedgerCoverage(): List<String> {
        val violations = mutableListOf<String>()
        for (node in nodes.values) {
            val missing = committedLedger.filterNot { node.stateMachine.applied.contains(it) }
            if (missing.isNotEmpty()) {
                violations += "node ${node.nodeId} lost committed commands: $missing"
            }
        }
        return violations
    }

    private fun checkElectionSafety(violations: MutableList<String>) {
        val granted = nodes.values.flatMap { it.transport.grantedVotes }
        granted.groupBy { it.first to it.second }.forEach { (voterAndTerm, votes) ->
            val candidates = votes.map { it.third }.toSet()
            if (candidates.size > 1) {
                violations += "voter ${voterAndTerm.first} granted multiple candidates in term ${voterAndTerm.second}: $candidates"
            }
        }
        val leaders = nodes.values.flatMap { it.transport.leaderTerms }.toSet()
        leaders.groupBy({ it.first }, { it.second }).forEach { (term, ids) ->
            if (ids.size > 1) violations += "term $term had multiple leaders: $ids"
        }
    }

    /**
     * commit 済み接頭辞の一貫性: 任意の 2 ノードで、両方が commit 済みとみなしている範囲
     * （min(commitIndex) まで）の log の term は同一である（commit 済みエントリは上書きされない）。
     * 同一 index に異なる term が一時的に共存するのは正規の挙動なので、未 commit の範囲は見ない。
     */
    private suspend fun checkCommittedPrefixConsistency(violations: MutableList<String>) {
        val list = nodes.values.toList()
        for (i in list.indices) {
            for (j in i + 1 until list.size) {
                val a = list[i]
                val b = list[j]
                val common = minOf(
                    minOf(a.volatileState.commitIndex, b.volatileState.commitIndex),
                    minOf(a.log.lastIndex(), b.log.lastIndex()),
                )
                for (index in 1L..common) {
                    val termA = checkNotNull(a.log.get(index)).term
                    val termB = checkNotNull(b.log.get(index)).term
                    if (termA != termB) {
                        violations += "committed prefix diverges at index $index between ${a.nodeId} (term $termA, commit ${a.volatileState.commitIndex}) and ${b.nodeId} (term $termB, commit ${b.volatileState.commitIndex})"
                        return
                    }
                }
            }
        }
    }

    private fun checkAppliedPrefixCompatibility(violations: MutableList<String>) {
        val list = nodes.values.toList()
        for (i in list.indices) {
            for (j in i + 1 until list.size) {
                val a = list[i].stateMachine.applied
                val b = list[j].stateMachine.applied
                val shorter = minOf(a.size, b.size)
                if ((0 until shorter).any { a[it] != b[it] }) {
                    violations += "applied histories diverge between ${list[i].nodeId} and ${list[j].nodeId} at index ${shorter - 1}"
                    return
                }
            }
        }
    }

    private fun checkMonotonicity(violations: MutableList<String>) {
        for (node in nodes.values) {
            var previous: ObservedProgress? = null
            for (observation in node.observations) {
                val last = previous
                if (last != null && last.generation == observation.generation) {
                    if (observation.term < last.term ||
                        observation.commitIndex < last.commitIndex ||
                        observation.lastApplied < last.lastApplied
                    ) {
                        violations += "non-monotonic progress on ${node.nodeId}: $last -> $observation"
                        return
                    }
                }
                previous = observation
            }
        }
    }

    companion object {
        val HEARTBEAT = 40.milliseconds
    }
}
