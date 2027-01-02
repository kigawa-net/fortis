package net.kigawa.fortis.raft.txn

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.BatchMode
import net.kigawa.fortis.raft.batch.ConditionalBatchClient
import net.kigawa.fortis.raft.batch.ConditionalBatchCodec
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.batch.PREPARED_BATCH_SUFFIX
import net.kigawa.fortis.raft.metrics.FortisMetrics
import net.kigawa.fortis.raft.metrics.RaftMetrics
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RangeRoute
import net.kigawa.fortis.storage.engine.ByteArrayKey
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid

enum class KvTransactionState { IN_FLIGHT, PREPARED, COMMITTED, ABORTED }

/** 確定判断と、全参加者への適用が完了したかを表す。 */
data class KvTransactionRecord(val id: TxnId, val state: KvTransactionState, val complete: Boolean)

class KvTransactionOutcomeUnknownException(val transactionId: TxnId) :
    IllegalStateException("Transaction outcome is unconfirmed: ${transactionId.value}")

class KvTransactionDigestMismatchException(val transactionId: TxnId) :
    IllegalStateException("A different request is recorded for transaction: ${transactionId.value}")

/**
 * 公開 API の冪等提出結果。[journalRevision] はジャーナル記録の最終 Raft log index。
 * [state] が ABORTED のとき、[failedCondition] は公開条件列のうち成立しなかった条件の位置
 * （写像できない・条件失敗以外なら -1）、[observedRevision] は参加者が観測したそのキーの revision
 * （不明なら 0）。
 */
data class KvTransactionSubmission(
    val id: TxnId,
    val state: KvTransactionState,
    val journalRevision: Long,
    val failedCondition: Int = -1,
    val observedRevision: Long = 0L,
)

/**
 * 専用の記録用 Raft グループで確定を直列化する。
 * 管理対象レンジへのクライアント操作はすべてこの API を経由し、確定中はレンジ構成を固定する。
 */
class KvTransactionCoordinator(
    private val router: MultiRaftRouter,
    ranges: Map<String, RaftRuntime>,
    private val journalRuntime: RaftRuntime,
    private val metrics: FortisMetrics? = null,
    /**
     * 参加レンジのリーダーが他ノードのとき、そのリーダーへ参加者提案を 1 ホップ転送する経路
     * （docs/kv-transaction-protocol.md 5 節 案 2）。[net.kigawa.fortis.raft.txn.ParticipantProposalOutcome]
     * を返す。null なら転送せず、リーダーでない参加レンジへの提案は結果不明になる。
     */
    private val forwardParticipant: (suspend (nodeId: String, rangeId: String, request: ConditionalBatchRequest) -> ParticipantProposalOutcome)? = null,
) {
    private val ranges = ranges.toMap()
    private val clients = this.ranges.mapValues { (_, runtime) -> ConditionalBatchClient(runtime) }
    private val journal = KvTransactionJournal(journalRuntime)
    private val trackingMutex = Mutex()

    /** ローカルで開始・未完了のトランザクションの読み取り版（レンジ別）。GC 保護のために保持する。 */
    private val activeSnapshots = mutableMapOf<TxnId, Map<String, Long>>()

    init {
        require(ranges.keys == router.groups.keys) { "Raft runtimes must cover the routed ranges" }
        require(ranges.values.toSet().size == ranges.size && journalRuntime !in ranges.values) {
            "Each range and the transaction journal need separate Raft runtimes"
        }
    }

    /**
     * ローカルで開始・未完了のトランザクションが [rangeId] のレンジで保持する読み取り版の最小値。
     * 開いているトランザクションがなければ null。
     * リーダーが GC 境界を決めるとき [net.kigawa.fortis.raft.runtime.RaftRuntime.gcFloorGuard]
     * に渡し、保持中の版が圧縮されないようにする。
     */
    suspend fun minActiveReadRevision(rangeId: String): Long? = trackingMutex.withLock {
        activeSnapshots.values.mapNotNull { it[rangeId] }.minOrNull()
    }

    /** 一貫した読取版を確保し、開始を Raft に記録する。 */
    @OptIn(ExperimentalUuidApi::class)
    suspend fun begin(): Transaction {
        val id = TxnId(Uuid.random().toString())
        try {
            while (true) {
                val before = journal.gate()
                if (before.value != null) {
                    recover()
                    continue
                }
                val snapshots = snapshotVersions()
                // 読み取り版の確定から記録までの間に GC が進んでも read が壊れないよう、先に保護を登録する。
                trackingMutex.withLock { activeSnapshots[id] = snapshots }
                if (snapshots != snapshotVersions() || before != journal.gate()) continue
                check(journal.update(id, Versioned(null, 0), JournalRecord(JournalPhase.OPEN)))
                return Transaction(id, snapshots)
            }
        } catch (cause: Throwable) {
            untrack(id)
            throw cause
        }
    }

    /**
     * Raft の記録から状態を照会する。
     * GC で削除された完了済みの記録は null になる（結果不明として扱うこと）。
     */
    suspend fun record(id: TxnId): KvTransactionRecord? = journal.record(id).value?.view(id)

    /**
     * 公開 API の `(principal, requestId)` に対応するトランザクションの状態を照会する。
     * [record] と同じく、記録が無い（未提出または GC 済み）場合は null。
     * ジャーナルのリーダーでなければ線形化読み取りが失敗する。
     */
    suspend fun status(principal: String, requestId: String): KvTransactionRecord? {
        require(principal.isNotEmpty()) { "principal must not be empty" }
        require(requestId.isNotEmpty()) { "requestId must not be empty" }
        return record(TxnId(publicRequestId(principal, requestId)))
    }

    /** 現在確定処理中（gate が指す）トランザクションの状態。処理中がなければ null。 */
    suspend fun activeRecord(): KvTransactionRecord? {
        val (gate, record) = journal.active()
        val id = gate.value ?: return null
        return record.value?.view(id)
    }

    /**
     * レンジ再構成の前に未確定トランザクションを片付ける。
     *
     * gate が指す確定処理は [recover] で確定まで進め、未着手の OPEN 記録はすべて ABORTED
     * にする。削除済みの OPEN 記録は対象外とする。呼び出し側は、新しい [begin] を止めた
     * 状態で全 coordinator インスタンスに対して呼ぶこと。
     *
     * @return この呼び出しで ABORTED にした OPEN 記録数。
     */
    suspend fun drainForReconfiguration(): Int {
        var aborted = 0
        while (true) {
            recover()
            val open = journal.entries().filter { it.phase == JournalPhase.OPEN }
            if (open.isEmpty()) return aborted
            for (entry in open) {
                if (abort(entry.id) == KvTransactionState.ABORTED) {
                    aborted += 1
                }
            }
        }
    }

    /** ジャーナルのリーダーなら true。公開 API の 2PC 提案はこのノードから行う。 */
    suspend fun isJournalLeader(): Boolean = journalRuntime.currentNode is LeaderNode

    /** 既知のジャーナル Leader nodeId。不明なら null。 */
    suspend fun journalLeaderHint(): String? = journalRuntime.knownLeaderId()

    /**
     * 指定レンジのうち、このノードがリーダーでないレンジを返す。
     * 転送経路（[forwardParticipant]）が無い構成では、空でない場合は提出を受け付けられない。
     */
    fun rangesNotLedHere(rangeIds: Collection<String>): List<String> =
        rangeIds.filter { rangeId ->
            val runtime = ranges.getValue(rangeId)
            runtime.currentNode !is LeaderNode
        }

    /**
     * 指定レンジのうち、このノードから 2PC の参加者提案を送れないレンジを返す。
     * 自分がリーダーでないレンジでも、転送経路があり既知のリーダー（ヒント）があれば送れる。
     */
    suspend fun rangesNotReachable(rangeIds: Collection<String>): List<String> =
        rangeIds.filter { rangeId ->
            val runtime = ranges.getValue(rangeId)
            runtime.currentNode !is LeaderNode &&
                (forwardParticipant == null || runtime.knownLeaderId() == null)
        }

    /**
     * 既に確定・適用が完了したジャーナル記録があれば、その提出結果を返す（参加者へは触れない）。
     * 記録が無い・未完了なら null。同じ requestId で別内容なら
     * [KvTransactionDigestMismatchException] を投げる。
     * 引数と記録サイズの検証は [submit] と同じくジャーナル参照前に行う。
     */
    suspend fun existingSubmission(
        principal: String,
        requestId: String,
        conditions: List<KvCondition>,
        mutations: List<KvMutation>,
    ): KvTransactionSubmission? {
        val input = encodeSubmission(principal, requestId, conditions, mutations)
        val id = TxnId(publicRequestId(principal, requestId))
        val current = journal.record(id)
        val stored = current.value ?: return null
        if (stored.clientRequest != input.client) throw KvTransactionDigestMismatchException(id)
        if (!stored.phase.complete) return null
        return submission(id, stored, current.revision, conditions)
    }

    /**
     * 条件付き batch を、参加レンジを跨ぐ 2PC として冪等に提出する。
     *
     * TxnId は `(principal, requestId)` から決定的に導出する。再送は同じジャーナル記録に
     * 収束し、確定済みなら同じ結果を返す。別内容が同じ `(principal, requestId)` で来た場合は
     * [KvTransactionDigestMismatchException] を投げる。確定判断は参加者の受付記録で冪等なため、
     * ジャーナル記録が GC 済みでも再提出は同じ結果に収束する。
     */
    suspend fun submit(
        principal: String,
        requestId: String,
        conditions: List<KvCondition>,
        mutations: List<KvMutation>,
    ): KvTransactionSubmission {
        val input = encodeSubmission(principal, requestId, conditions, mutations)
        val client = input.client
        val batches = input.batches
        val id = TxnId(publicRequestId(principal, requestId))
        while (true) {
            val current = journal.record(id)
            val stored = current.value
            if (stored != null) {
                if (stored.clientRequest != client) throw KvTransactionDigestMismatchException(id)
                if (stored.phase.complete) return submission(id, stored, current.revision, conditions)
                val gate = journal.gate()
                if (gate.value == null && stored.phase == JournalPhase.OPEN) {
                    journal.update(id, current, JournalRecord(JournalPhase.EXECUTING, batches, client), gate)
                    continue
                }
                recover()
                continue
            }
            val gate = journal.gate()
            if (gate.value != null) {
                recover()
                continue
            }
            journal.update(
                id,
                Versioned(null, 0),
                JournalRecord(JournalPhase.OPEN, clientRequest = client),
            )
        }
    }

    /**
     * トランザクション記録を GC する。
     *
     * - 完了済み（COMMITTED / ABORTED）は新しい順に [retainCompleted] 件を状態照会用に残す。
     * - 公開 API の [submit] 由来の記録（clientRequest 付き）は、冪等再試行を壊さないため
     *   現段階では GC しない。retention は参加者受付記録と合わせて後段で設計する。
     * - [openBeforeRevision] を指定すると、その journal revision 以前の OPEN 記録も削除する
     *   （クライアントが応答不能になった未着手トランザクションの回収用。既定は残す）。
     * - EXECUTING / PREPARED と gate が指す記録は削除しない。
     * - 削除は revision 条件付きなので、同時に状態が進んだ記録は削除されない。
     * - 参加グループ側の受付記録は冪等性のため削除しない。
     * - 削除済み ID に対する [record] は null、[Transaction.commit] は
     *   [KvTransactionOutcomeUnknownException] を返す。
     *
     * @return この呼び出しで削除した記録数。
     */
    suspend fun collectGarbage(
        retainCompleted: Int = 0,
        openBeforeRevision: Long? = null,
    ): Int {
        require(retainCompleted >= 0) { "retainCompleted must not be negative" }
        require(openBeforeRevision == null || openBeforeRevision >= 0) {
            "openBeforeRevision must not be negative"
        }
        val entries = journal.entries()
        val completed = entries
            .filter { it.phase.complete && it.clientRequest == null }
            .sortedByDescending { it.revision }
            .drop(retainCompleted)
        val staleOpen = if (openBeforeRevision == null) {
            emptyList()
        } else {
            entries.filter {
                it.phase == JournalPhase.OPEN && it.revision <= openBeforeRevision
            }
        }
        var removed = 0
        for (record in completed + staleOpen) {
            if (journal.deleteRecord(record)) {
                untrack(record.id)
                removed += 1
            }
        }
        return removed
    }

    /**
     * 中断した確定処理を再開し、全参加者への適用まで進める。
     * 確定が完了したトランザクションの読み取り版の保護を解除する。
     */
    suspend fun recover(): KvTransactionRecord? {
        var active = journal.active()
        val id = active.first.value ?: return null
        while (active.first.value == id) {
            resolveActive(id, active.first, active.second)
            active = journal.active()
        }
        val record = record(id)
        if (record?.complete == true) untrack(id)
        return record
    }

    /** ID で未着手の取引を破棄する。確定処理中なら決定に従って復旧する。 */
    suspend fun abort(id: TxnId): KvTransactionState? {
        while (true) {
            val current = journal.record(id)
            val phase = current.value?.phase ?: run {
                // 記録が GC で消えた取引は結果を復元できず、読み取り版の保護も不要になる。
                untrack(id)
                return null
            }
            if (phase.complete) {
                untrack(id)
                return phase.publicState
            }
            if (phase == JournalPhase.OPEN) {
                val stored = checkNotNull(current.value)
                if (journal.update(
                        id,
                        current,
                        JournalRecord(JournalPhase.ABORTED, clientRequest = stored.clientRequest),
                    )
                ) {
                    untrack(id)
                    metrics?.incrementCounter(RaftMetrics.TXN_ABORTED)
                }
            } else {
                recover()
            }
        }
    }

    private suspend fun snapshotVersions(): Map<String, Long> = ranges.mapValues { (_, runtime) ->
        runtime.linearizableRead { (it as StorageEngineStateMachine).latestRevision() }
    }

    inner class Transaction internal constructor(
        val id: TxnId,
        private val snapshots: Map<String, Long>,
    ) {
        private val lock = Mutex()
        private val accesses = mutableMapOf<RangeRoute, Accesses>()
        private var sealing = false

        /** ロックを取得する。競合を検出した場合は `TXN_LOCK_WAITS` を加算する。 */
        private suspend inline fun <T> withTxnLock(block: suspend () -> T): T {
            if (!lock.tryLock()) {
                metrics?.incrementCounter(RaftMetrics.TXN_LOCK_WAITS)
                lock.lock()
            }
            try {
                return block()
            } finally {
                lock.unlock()
            }
        }

        /** 開始時点の値を読む。自身の書き込みを優先する。 */
        suspend fun read(key: ByteArray): ByteArray? = withTxnLock {
            check(!sealing) { "Transaction has finished accepting operations" }
            val target = checkedKey(key)
            val route = router.routeWithEpoch(target.bytes)
            val access = accesses.getOrPut(route, ::Accesses)
            if (target in access.writes) return access.writes.getValue(target)?.copyOf()
            if (target !in access.keys) {
                require(access.keys.size < ConditionalBatchRequest.MAX_ITEMS) {
                    "Too many accessed keys in range ${route.rangeId.value}: limit ${ConditionalBatchRequest.MAX_ITEMS}"
                }
                access.keys += target
            }
            val value = ranges.getValue(route.rangeId.value).linearizableRead { machine ->
                (machine as StorageEngineStateMachine).getAt(target.bytes, snapshots.getValue(route.rangeId.value))
            }
            value?.copyOf()
        }

        /** 書き込みを蓄える。value が null の場合は削除する。 */
        suspend fun write(key: ByteArray, value: ByteArray?) = withTxnLock {
            check(!sealing) { "Transaction has finished accepting operations" }
            require(value == null || value.size <= ConditionalBatchRequest.MAX_VALUE_BYTES)
            val target = checkedKey(key)
            val access = accesses.getOrPut(router.routeWithEpoch(target.bytes), ::Accesses)
            if (target !in access.writes && target !in access.keys) {
                require(access.keys.size < ConditionalBatchRequest.MAX_ITEMS) {
                    "Too many accessed keys in a range: limit ${ConditionalBatchRequest.MAX_ITEMS}"
                }
                access.keys += target
            }
            access.writes[target] = value?.copyOf()
        }

        /** 版競合があれば false を返す。確定結果が不明な場合は同じ操作を再試行できる。 */
        suspend fun commit(): Boolean = withTxnLock {
            sealing = true
            val result = commitSealed()
            // 確定完了後は読み取り版を保護する必要がない。結果不明（例外）では保護を維持する。
            untrack(id)
            result
        }

        private suspend fun commitSealed(): Boolean {
            while (true) {
                val current = journal.record(id)
                val stored = current.value ?: throw KvTransactionOutcomeUnknownException(id)
                when (stored.phase) {
                    JournalPhase.COMMITTED -> return true
                    JournalPhase.ABORTED -> return false
                    JournalPhase.OPEN -> {
                        val gate = journal.gate()
                        if (gate.value != null) {
                            recover()
                            continue
                        }
                        // Build against one idle generation, then acquire it with the same CAS.
                        val batches = plan()
                        if (batches == null || batches.isEmpty()) {
                            val phase = if (batches == null) JournalPhase.ABORTED else JournalPhase.COMMITTED
                            if (journal.update(id, current, JournalRecord(phase), gate)) {
                                metrics?.incrementCounter(
                                    if (phase == JournalPhase.ABORTED) {
                                        RaftMetrics.TXN_ABORTED
                                    } else {
                                        RaftMetrics.TXN_COMMITTED
                                    },
                                )
                            }
                        } else {
                            journal.update(id, current, JournalRecord(JournalPhase.EXECUTING, batches), gate)
                        }
                    }
                    else -> recover()
                }
            }
        }

        /** 確定処理の開始前に破棄する。既に確定を開始していればその結果を返す。 */
        suspend fun abort(): KvTransactionState = withTxnLock {
            sealing = true
            checkNotNull(this@KvTransactionCoordinator.abort(id))
        }

        private suspend fun plan(): List<RangeBatch>? {
            val batches = mutableListOf<RangeBatch>()
            for ((route, access) in accesses.entries.sortedBy { it.key.rangeId.value }) {
                val rangeId = route.rangeId.value
                val snapshot = snapshots.getValue(rangeId)
                if (access.keys.isEmpty()) continue
                val revisions = ranges.getValue(rangeId).linearizableRead { machine ->
                    access.keys.associateWith { (machine as StorageEngineStateMachine).versionOf(it.bytes) }
                }
                if (revisions.values.any { it > snapshot }) return null
                val conditions = revisions.map { (key, revision) -> KvCondition.RevisionEquals(key.bytes, revision) }
                val mutations = access.writes.map { (key, value) ->
                    if (value == null) KvMutation.Delete(key.bytes) else KvMutation.Put(key.bytes, value)
                }
                val mode = if (mutations.isEmpty()) BatchMode.PREPARE else BatchMode.APPLY
                val request = ConditionalBatchRequest(PARTICIPANT_PRINCIPAL, id.value, conditions, mutations, mode)
                batches += RangeBatch(rangeId, route.epoch, request)
            }
            return batches
        }
    }

    private fun submission(
        id: TxnId,
        record: JournalRecord,
        revision: Long,
        conditions: List<KvCondition>,
    ): KvTransactionSubmission {
        val failure = record.abortFailure
        return KvTransactionSubmission(
            id = id,
            state = record.phase.publicState,
            journalRevision = revision,
            failedCondition = failure?.let { failed ->
                conditions.indexOfFirst { it.key.contentEquals(failed.key) }
            } ?: -1,
            observedRevision = failure?.observedRevision ?: 0L,
        )
    }

    /**
     * 公開 batch を参加レンジごとに分割する。条件は参加者の適用時点で評価される。
     *
     * 変更を持たない参加者（条件のみ）は `PREPARE` で参加する。2PC の確定判断だけを
     * ジャーナルに記録し、条件の評価は prepare の受付記録で確定させる。
     */
    private data class SubmissionInput(
        val client: JournalClientRequest,
        val batches: List<RangeBatch>,
    )

    /**
     * 公開提出の入力を検証し、参加者への分割と記録サイズを確定する。
     * 上限超過はジャーナルに触れる前に IllegalArgumentException（API では INVALID_ARGUMENT）にする。
     */
    private fun encodeSubmission(
        principal: String,
        requestId: String,
        conditions: List<KvCondition>,
        mutations: List<KvMutation>,
    ): SubmissionInput {
        require(principal.isNotEmpty()) { "principal must not be empty" }
        require(requestId.isNotEmpty()) { "requestId must not be empty" }
        require(mutations.isNotEmpty()) { "a transaction needs at least one mutation" }
        val client = JournalClientRequest(
            principal,
            ConditionalBatchCodec.encodeRequestBody(conditions, mutations, BatchMode.APPLY).toHexString(),
        )
        val id = TxnId(publicRequestId(principal, requestId))
        val batches = planFor(id, conditions, mutations)
        JournalRecord(JournalPhase.EXECUTING, batches, client).encode()
        return SubmissionInput(client, batches)
    }

    private fun planFor(
        id: TxnId,
        conditions: List<KvCondition>,
        mutations: List<KvMutation>,
    ): List<RangeBatch> {
        val grouped = linkedMapOf<RangeRoute, Pair<MutableList<KvCondition>, MutableList<KvMutation>>>()
        for (condition in conditions) {
            val route = router.routeWithEpoch(condition.key)
            val access = grouped.getOrPut(route) { mutableListOf<KvCondition>() to mutableListOf() }
            access.first += condition
        }
        for (mutation in mutations) {
            val route = router.routeWithEpoch(mutation.key)
            val access = grouped.getOrPut(route) { mutableListOf<KvCondition>() to mutableListOf() }
            access.second += mutation
        }
        return grouped.entries
            .sortedBy { it.key.rangeId.value }
            .map { (route, access) ->
                val mode = if (access.second.isEmpty()) BatchMode.PREPARE else BatchMode.APPLY
                val request = ConditionalBatchRequest(
                    PARTICIPANT_PRINCIPAL,
                    id.value,
                    access.first,
                    access.second,
                    mode,
                )
                RangeBatch(route.rangeId.value, route.epoch, request)
            }
    }

    private fun publicRequestId(principal: String, requestId: String): String {
        var first = 0xcbf29ce484222325UL
        var second = 0x9e3779b97f4a7c15UL
        for (byte in (principal + "\u0000" + requestId).encodeToByteArray()) {
            val unsigned = byte.toULong() and 0xffUL
            first = (first xor unsigned) * 0x100000001b3UL
            second = (second + unsigned) * 0x100000001b3UL
        }
        return "kv-${first.toString(16).padStart(16, '0')}-${second.toString(16).padStart(16, '0')}"
    }

    private fun ByteArray.toHexString(): String = joinToString(separator = "") { byte ->
        ((byte.toInt() and 0xff)).toString(16).padStart(2, '0')
    }

    // Every helper advances the same durable record. Receipts make proposals safe to replay
    // after a timeout or when a different coordinator was already driving this transaction.
    private suspend fun resolveActive(
        id: TxnId,
        gate: Versioned<TxnId?>,
        current: Versioned<JournalRecord?>,
    ) {
        val record = checkNotNull(current.value)
        record.batches.forEach(::checkRoute)
        val execution = when (record.phase) {
            JournalPhase.EXECUTING -> execute(id, record.batches)
            JournalPhase.PREPARED -> Execution(JournalPhase.COMMIT_DECIDED)
            JournalPhase.COMMIT_DECIDED -> {
                val results = fanOut(
                    record.batches
                        .filter { it.request.mutations.isNotEmpty() }
                        .map { batch ->
                            {
                                val commit = batch.request.withMode(id.value, BatchMode.COMMIT_PREPARED)
                                val result = submitParticipant(id, batch.rangeId, commit)
                                check(result.applied) {
                                    "A prepared transaction must accept its commit decision"
                                }
                            }
                        },
                )
                results.firstOrNull { it.isFailure }?.getOrThrow()
                Execution(JournalPhase.COMMITTED)
            }
            else -> error("Unexpected active transaction phase: ${record.phase}")
        }
        val next = execution.phase
        val nextRecord = if (next.complete) {
            JournalRecord(next, clientRequest = record.clientRequest, abortFailure = execution.failure)
        } else {
            record.copy(phase = next)
        }
        if (journal.update(id, current, nextRecord, gate)) {
            when (next) {
                JournalPhase.PREPARED -> metrics?.incrementCounter(RaftMetrics.TXN_PREPARED)
                JournalPhase.COMMITTED -> metrics?.incrementCounter(RaftMetrics.TXN_COMMITTED)
                JournalPhase.ABORTED -> metrics?.incrementCounter(RaftMetrics.TXN_ABORTED)
                else -> Unit
            }
        }
    }

    /** 参加者への提案を並列に実行し、全件の完了を待ってから結果を返す。1件の失敗で他を打ち切らない。 */
    private suspend fun <T> fanOut(tasks: List<suspend () -> T>): List<Result<T>> = supervisorScope {
        tasks.map { task ->
            async {
                try {
                    Result.success(task())
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failure: Throwable) {
                    Result.failure(failure)
                }
            }
        }.awaitAll()
    }

    private suspend fun execute(id: TxnId, batches: List<RangeBatch>): Execution {
        if (batches.size == 1) {
            val batch = batches.single()
            val submission = submitParticipant(id, batch.rangeId, batch.request)
            return if (submission.applied) {
                Execution(JournalPhase.COMMITTED)
            } else {
                Execution(JournalPhase.ABORTED, failureOf(batch, submission))
            }
        }
        val results = fanOut(
            batches.map { batch ->
                {
                    val prepare = batch.request.withMode(id.value + PREPARED_BATCH_SUFFIX, BatchMode.PREPARE)
                    submitParticipant(id, batch.rangeId, prepare)
                }
            },
        )
        results.firstOrNull { it.isFailure }?.getOrThrow()
        val submissions = results.map { it.getOrThrow() }
        val failed = submissions.indexOfFirst { !it.applied }
        return if (failed < 0) {
            Execution(JournalPhase.PREPARED)
        } else {
            Execution(JournalPhase.ABORTED, failureOf(batches[failed], submissions[failed]))
        }
    }

    /** 拒否された参加者 batch の失敗条件を、公開条件列へ写像するためのキーと観測 revision に直す。 */
    private fun failureOf(batch: RangeBatch, submission: ParticipantSubmission): JournalAbortFailure? {
        val index = submission.failedCondition
        if (index !in batch.request.conditions.indices) return null
        return JournalAbortFailure(batch.request.conditions[index].key, submission.observedRevision)
    }

    /**
     * 参加レンジへ 2PC の提案を提出する。自分がリーダーなら直接、そうでなければ既知の
     * レンジリーダーへ 1 ホップ転送する（docs/kv-transaction-protocol.md 5 節 案 2）。
     * 転送できない・結果不明なら [KvTransactionOutcomeUnknownException] を投げ、
     * 確定判断はジャーナルに残して再送・[recover] に任せる。
     */
    private suspend fun submitParticipant(
        id: TxnId,
        rangeId: String,
        request: ConditionalBatchRequest,
    ): ParticipantSubmission {
        val runtime = ranges.getValue(rangeId)
        if (runtime.currentNode is LeaderNode) {
            return clients.getValue(rangeId).submitParticipantFor(id, request)
        }
        val forwarder = forwardParticipant
        val leaderId = runtime.knownLeaderId()
        if (forwarder == null || leaderId == null) {
            throw KvTransactionOutcomeUnknownException(id)
        }
        return when (val outcome = forwarder(leaderId, rangeId, request)) {
            is ParticipantProposalOutcome.Settled -> ParticipantSubmission(
                applied = outcome.applied,
                failedCondition = outcome.failedCondition,
                observedRevision = outcome.observedRevision,
            )
            ParticipantProposalOutcome.DigestMismatch -> throw KvTransactionDigestMismatchException(id)
            ParticipantProposalOutcome.OutcomeUnknown -> throw KvTransactionOutcomeUnknownException(id)
        }
    }

    /** [execute] の結果。中断のときは公開条件へ写像するための失敗詳細を運ぶ。 */
    private data class Execution(
        val phase: JournalPhase,
        val failure: JournalAbortFailure? = null,
    )

    private fun checkRoute(batch: RangeBatch) {
        for (condition in batch.request.conditions) {
            val current = router.routeWithEpoch(condition.key)
            check(current.rangeId.value == batch.rangeId && current.epoch == batch.epoch) {
                "Transaction range changed before recovery: ${batch.rangeId}"
            }
        }
    }

    private fun JournalRecord.view(id: TxnId) = KvTransactionRecord(id, phase.publicState, phase.complete)

    /** トランザクションの読み取り版の保護を解除する。 */
    private suspend fun untrack(id: TxnId) = trackingMutex.withLock { activeSnapshots.remove(id) }

    private fun checkedKey(key: ByteArray): ByteArrayKey {
        require(key.size in 1..ConditionalBatchRequest.MAX_KEY_BYTES)
        return ByteArrayKey(key.copyOf())
    }

    private class Accesses {
        val keys = linkedSetOf<ByteArrayKey>()
        val writes = linkedMapOf<ByteArrayKey, ByteArray?>()
    }

    private companion object {
        const val PARTICIPANT_PRINCIPAL = "fortis/kv-transaction-participant"
    }
}
