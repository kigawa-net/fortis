package net.kigawa.fortis.raft.meta

import kotlin.coroutines.CoroutineContext
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withTimeout
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftPersistentStateStore
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.log.RaftLog
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.node.RaftTimer
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.SnapshotMetadata
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState

/** クラスタ管理専用の Raft グループ。RPC とタイマーは [runtime] に接続する。 */
class MetaRaft private constructor(
    val runtime: RaftRuntime,
    private val initialVoterId: String,
    private val stateMachine: MetaRaftStateMachine,
    private val snapshotStore: FileRaftSnapshotStore?,
) {
    /** 最初の voter を選出し、初期構成をコミットする。 */
    suspend fun bootstrap(timeout: Duration = 5.seconds) {
        require(runtime.currentNode.nodeId == initialVoterId) { "Only the first voter can bootstrap" }
        if (localSnapshot().membership != null) return
        if (runtime.knownLeaderId() != initialVoterId) runtime.onElectionTimeout()
        submit(MetaCommand.Bootstrap(initialVoterId), timeout)
    }

    /** このノードに適用済みの状態を返す。 */
    suspend fun localSnapshot(): MetaRaftSnapshot = stateMachine.snapshot()

    /** リーダーの quorum を確認してから状態を読む。 */
    suspend fun snapshot(timeout: Duration = 5.seconds): MetaRaftSnapshot =
        runtime.linearizableRead(timeout) { stateMachine.snapshot() }

    suspend fun registerNode(node: RegisteredNode, timeout: Duration = 5.seconds) =
        submit(MetaCommand.Register(node), timeout)

    suspend fun updateNode(node: RegisteredNode, timeout: Duration = 5.seconds) =
        submit(MetaCommand.UpdateNode(node), timeout)

    suspend fun removeNode(nodeId: String, timeout: Duration = 5.seconds) =
        submit(MetaCommand.RemoveNode(nodeId), timeout)

    suspend fun putRange(range: RangeMetadata, timeout: Duration = 5.seconds) =
        submit(MetaCommand.PutRange(range), timeout)

    /** ACTIVE なレンジの配置を更新し、epoch を進める。 */
    suspend fun setReplicas(
        rangeId: RangeId,
        expectedEpoch: Long,
        replicas: Set<String>,
        timeout: Duration = 5.seconds,
    ) = submit(MetaCommand.SetReplicas(rangeId, expectedEpoch, replicas), timeout)

    /**
     * 親レンジを SPLITTING にして全レプリカへの fence を配信する。
     * 受け取った各ノードは snapshot を `reconcile` に渡してローカルの親グループを SPLITTING にする。
     * この後の [splitRange] は `expectedEpoch` にこの世代（親 epoch + 1）を渡す。
     */
    suspend fun beginSplit(
        rangeId: RangeId,
        expectedEpoch: Long,
        timeout: Duration = 5.seconds,
    ) = submit(MetaCommand.BeginSplit(rangeId, expectedEpoch), timeout)

    /**
     * 隣接する二つのレンジを MERGING にして全レプリカへの fence を配信する（冪等）。
     * 受け取った各ノードは snapshot を `reconcile` に渡してローカルの対象グループを MERGING にする。
     * この後の [merge] は `expectedLeftEpoch`・`expectedRightEpoch` にそれぞれの世代 + 1 を渡す。
     */
    suspend fun beginMerge(
        left: RangeId,
        expectedLeftEpoch: Long,
        right: RangeId,
        expectedRightEpoch: Long,
        timeout: Duration = 5.seconds,
    ) = submit(MetaCommand.BeginMerge(left, right, expectedLeftEpoch, expectedRightEpoch), timeout)

    /** メタデータ上で左右を廃止し、統合先レンジの境界を確定する。データとグループの準備は呼び出し側が行う。 */
    suspend fun merge(
        left: RangeId,
        expectedLeftEpoch: Long,
        right: RangeId,
        expectedRightEpoch: Long,
        merged: RangeId,
        timeout: Duration = 5.seconds,
    ) = submit(MetaCommand.Merge(left, right, expectedLeftEpoch, expectedRightEpoch, merged), timeout)

    /** メタデータ上で親を廃止し、子の境界を確定する。データとグループの準備は呼び出し側が行う。 */
    suspend fun splitRange(
        parent: RangeId,
        expectedEpoch: Long,
        key: ByteArray,
        left: RangeId,
        right: RangeId,
        timeout: Duration = 5.seconds,
    ) = submit(MetaCommand.Split(parent, expectedEpoch, key, left, right), timeout)

    /** 再配置操作を PLANNED で記録する。同じ ID・同じ移動計画の再送は冪等。 */
    suspend fun beginOperation(
        operationId: String,
        moves: List<ReplicaMigration>,
        timeout: Duration = 5.seconds,
    ) = submit(MetaCommand.BeginOperation(operationId, moves), timeout)

    /** 再配置操作の Phase を進める。CAS のため現在 Phase を指定する。 */
    suspend fun advanceOperation(
        operationId: String,
        expectedPhase: MetaOperationPhase,
        nextPhase: MetaOperationPhase,
        timeout: Duration = 5.seconds,
    ) = submit(MetaCommand.AdvanceOperation(operationId, expectedPhase, nextPhase), timeout)

    suspend fun addLearner(nodeId: String, timeout: Duration = 5.seconds) =
        submit(MetaCommand.AddLearner(nodeId), timeout)

    /** snapshot と後続ログを転送し、learner が現在のログ末尾まで到達したかを返す。 */
    suspend fun catchUpLearner(nodeId: String, timeout: Duration = 5.seconds): Boolean {
        require(localSnapshot().membership?.members?.get(nodeId)?.role == ClusterMemberRole.LEARNER) {
            "Unknown learner: $nodeId"
        }
        require(timeout.isPositive() && timeout.isFinite())
        return withTimeout(timeout) { runtime.catchUpPeer(nodeId) }
    }

    /** 追いついた learner を投票構成に加える。 */
    suspend fun promoteLearner(nodeId: String, timeout: Duration = 5.seconds) {
        require(timeout.isPositive() && timeout.isFinite())
        withTimeout(timeout) {
            val state = localSnapshot()
            if (state.pendingPromotion != nodeId && state.membership?.members?.get(nodeId)?.isVoter() != true) {
                submit(MetaCommand.BeginPromotion(nodeId), timeout)
            }
            submit(MetaCommand.FinishPromotion(nodeId), timeout)
        }
    }

    /**
     * voter を joint 構成（旧構成と新構成の両方の多数派が必要）を経て除外する。
     *
     * 最後の voter は除外できない。除外済みの再実行は冪等に成功する。
     */
    suspend fun removeVoter(nodeId: String, timeout: Duration = 5.seconds) {
        require(timeout.isPositive() && timeout.isFinite())
        withTimeout(timeout) {
            val state = localSnapshot()
            val member = state.membership?.members?.get(nodeId)
            require(state.pendingRemoval == nodeId || member?.isVoter() == true) {
                "Unknown voter: $nodeId"
            }
            if (state.pendingRemoval != nodeId && member?.isVoter() == true) {
                submit(MetaCommand.BeginRemoveVoter(nodeId), timeout)
            }
            submit(MetaCommand.FinishRemoveVoter(nodeId), timeout)
        }
    }

    /** 適用済み状態を永続化し、その境界までログを圧縮する。 */
    suspend fun saveSnapshot(): SnapshotMetadata = runtime.saveAppliedSnapshot { stateMachine.encodeSnapshot() }

    /**
     * スナップショットとログ末尾をまとめたバックアップを取得する。
     *
     * スナップショットストアが必要。スナップショット保存とログ圧縮を伴う。
     */
    suspend fun createBackup(): MetaBackup {
        val store = requireNotNull(snapshotStore) { "Snapshot store is required for Meta backup" }
        val metadata = saveSnapshot()
        val (savedMetadata, data) = requireNotNull(store.load()) { "Meta snapshot was not saved" }
        check(savedMetadata == metadata) { "Meta snapshot metadata mismatch" }
        val log = runtime.currentNode.log
        val entries = ArrayList<RaftLogEntry>()
        var index = metadata.lastIncludedIndex + 1
        val lastIndex = log.lastIndex()
        while (index <= lastIndex) {
            val entry = checkNotNull(log.get(index)) { "Meta log is missing entry at index $index" }
            entries.add(entry)
            index++
        }
        val state = runtime.currentNode.persistentState
        return MetaBackup(state.currentTerm, state.votedFor, metadata, data, entries)
    }

    private suspend fun submit(command: MetaCommand, timeout: Duration) {
        runtime.propose(command.toRaftCommand(), timeout)
    }

    companion object {
        /** 各レプリカに同じ initialVoterId を指定する。永続構成ではログと snapshot store を渡す。 */
        suspend fun open(
            nodeId: String,
            initialVoterId: String,
            transport: RaftTransport,
            log: RaftLog = MemoryRaftLog(),
            persistentStateStore: RaftPersistentStateStore = MemoryRaftPersistentStateStore(),
            snapshotStore: FileRaftSnapshotStore? = null,
            timer: RaftTimer = RaftTimer.None,
            coroutineContext: CoroutineContext = Dispatchers.Default,
        ): MetaRaft {
            require(nodeId.isNotBlank() && initialVoterId.isNotBlank())
            val machine = MetaRaftStateMachine(initialVoterId)
            val node = RaftNodeBuilder(
                nodeId, emptySet(), persistentStateStore, RaftVolatileState(), log, machine, timer,
            ).build(snapshotStore, machine.snapshotApplier)
            val runtime = RaftRuntime(
                node, transport, snapshotStore, proposalCoroutineContext = coroutineContext,
                snapshotApplier = machine.snapshotApplier,
            )
            return MetaRaft(runtime, initialVoterId, machine, snapshotStore)
        }
    }
}
