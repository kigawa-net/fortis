package net.kigawa.fortis.raft.meta

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.RaftPeerProgress
import net.kigawa.fortis.raft.RaftStateMachine
import net.kigawa.fortis.raft.log.RaftLog
import net.kigawa.fortis.raft.log.RaftLogEntryPayload
import net.kigawa.fortis.raft.sharding.KeyOrder
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.mergedRange
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.sharding.RangeState
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.vote.RaftVotingConfiguration

internal class MetaRaftStateMachine(private val initialVoterId: String) : RaftStateMachine {
    private val mutex = Mutex()
    private var state = MetaRaftSnapshot(null, emptyMap(), emptyMap())
    // For each marked range, its last transition was SetReplicas at epoch - 1.
    private var lastReplicaUpdates = emptySet<RangeId>()

    val snapshotApplier = RaftSnapshotApplier { _, data ->
        val (restored, replicaUpdates) = decodeMetaSnapshotState(data)
        require(restored.membership == null || initialVoterId in restored.membership.voters()) {
            "Meta Raft snapshot does not contain the initial voter"
        }
        mutex.withLock {
            state = restored
            lastReplicaUpdates = replicaUpdates
        }
    }

    suspend fun snapshot(): MetaRaftSnapshot = mutex.withLock {
        state.copy(
            membership = state.membership?.let { ClusterMembership(it.version, it.members) },
            nodes = state.nodes.toMap(),
            ranges = state.ranges.toMap(),
            operations = state.operations.toMap(),
        )
    }

    suspend fun encodeSnapshot(): ByteArray = mutex.withLock { state.encode(lastReplicaUpdates) }

    override suspend fun apply(command: RaftCommand) = mutex.withLock {
        val meta = command.toMetaCommand()
        val next = nextState(meta)
        if (next !== state) {
            lastReplicaUpdates = when (meta) {
                is MetaCommand.SetReplicas -> lastReplicaUpdates + meta.rangeId
                is MetaCommand.PutRange -> lastReplicaUpdates - meta.range.rangeId
                is MetaCommand.Split -> lastReplicaUpdates - meta.parent
                is MetaCommand.Merge -> lastReplicaUpdates - meta.left - meta.right
                else -> lastReplicaUpdates
            }
            state = next
        }
    }

    suspend fun members(): Set<String> = mutex.withLock {
        state.membership?.members?.keys?.toSet() ?: setOf(initialVoterId)
    }

    // A configuration takes effect locally as soon as it is appended. The joint
    // entry needs both majorities; the final entry can only follow a committed joint entry.
    suspend fun votingConfiguration(log: RaftLog, lastApplied: Long): RaftVotingConfiguration {
        val (appliedVoters, promotion, removal) = mutex.withLock {
            Triple(
                state.membership?.voters() ?: setOf(initialVoterId),
                state.pendingPromotion,
                state.pendingRemoval,
            )
        }
        var current = appliedVoters
        var joining = promotion
        var removing = removal
        for (index in lastApplied + 1..log.lastIndex()) {
            val payload = log.get(index)?.payload as? RaftLogEntryPayload.Command ?: continue
            if (!payload.command.isVotingChange()) continue
            when (val command = payload.command.toMetaCommand()) {
                is MetaCommand.BeginPromotion -> if (command.nodeId !in current) joining = command.nodeId
                is MetaCommand.FinishPromotion -> if (joining == command.nodeId) {
                    current = current + command.nodeId
                    joining = null
                }
                is MetaCommand.BeginRemoveVoter -> if (command.nodeId in current) removing = command.nodeId
                is MetaCommand.FinishRemoveVoter -> if (removing == command.nodeId) {
                    current = current - command.nodeId
                    removing = null
                }
                else -> error("Expected a voting change entry")
            }
        }
        val next = when {
            joining != null -> current + joining
            removing != null -> current - removing
            else -> null
        }
        return RaftVotingConfiguration(current, next)
    }

    suspend fun validate(
        command: RaftCommand,
        log: RaftLog,
        lastApplied: Long,
        progress: Map<String, RaftPeerProgress>,
    ) {
        val lastIndex = log.lastIndex()
        for (index in lastApplied + 1..lastIndex) {
            check(log.get(index)?.payload !is RaftLogEntryPayload.Command) {
                "A Meta Raft command is awaiting commitment"
            }
        }
        val meta = command.toMetaCommand()
        mutex.withLock {
            if (meta is MetaCommand.BeginPromotion && state.pendingPromotion != meta.nodeId &&
                state.membership?.members?.get(meta.nodeId)?.isVoter() != true
            ) {
                check((progress[meta.nodeId]?.matchIndex ?: 0) >= lastIndex) {
                    "Learner ${meta.nodeId} has not caught up through index $lastIndex"
                }
            }
            nextState(meta)
        }
    }

    private fun nextState(command: MetaCommand): MetaRaftSnapshot {
        val config = state.membership
        if (command is MetaCommand.Bootstrap) {
            require(command.voterId == initialVoterId)
            return if (config == null) {
                state.copy(membership = ClusterMembership.initial(listOf(ClusterMember(initialVoterId))))
            } else {
                state
            }
        }
        checkNotNull(config) { "Meta Raft must be bootstrapped first" }
        return when (command) {
            is MetaCommand.Bootstrap -> error("Bootstrap was already handled")
            is MetaCommand.AddLearner -> {
                require(command.nodeId.isNotBlank())
                if (command.nodeId in config.members) {
                    state
                } else {
                    state.copy(membership = config.join(ClusterMember(
                        command.nodeId, ClusterMemberRole.LEARNER, ClusterMemberStatus.JOINING,
                    )))
                }
            }
            is MetaCommand.BeginPromotion -> {
                val member = requireNotNull(config.members[command.nodeId]) { "Unknown learner: ${command.nodeId}" }
                if (member.isVoter()) {
                    state
                } else {
                    check(state.pendingPromotion == null || state.pendingPromotion == command.nodeId) {
                        "Another promotion is in progress"
                    }
                    state.copy(pendingPromotion = command.nodeId)
                }
            }
            is MetaCommand.FinishPromotion -> {
                val member = requireNotNull(config.members[command.nodeId]) { "Unknown learner: ${command.nodeId}" }
                if (member.isVoter()) {
                    state
                } else {
                    check(state.pendingPromotion == command.nodeId) { "Joint configuration is not committed" }
                    state.copy(
                        membership = config.join(member.copy(
                            role = ClusterMemberRole.VOTER, status = ClusterMemberStatus.ACTIVE,
                        )),
                        pendingPromotion = null,
                    )
                }
            }
            is MetaCommand.BeginRemoveVoter -> {
                val member = requireNotNull(config.members[command.nodeId]) { "Unknown voter: ${command.nodeId}" }
                require(member.isVoter()) { "Not a voter: ${command.nodeId}" }
                if (state.pendingRemoval == command.nodeId) {
                    state
                } else {
                    check(state.pendingPromotion == null && state.pendingRemoval == null) {
                        "Another membership change is in progress"
                    }
                    require(config.voters().size > 1) { "Cannot remove the last voter" }
                    state.copy(pendingRemoval = command.nodeId)
                }
            }
            is MetaCommand.FinishRemoveVoter -> {
                val member = config.members[command.nodeId]
                if (member == null) {
                    // 既に除外済みなら冪等に成功させる。
                    state
                } else {
                    require(member.isVoter()) { "Not a voter: ${command.nodeId}" }
                    check(state.pendingRemoval == command.nodeId) { "Joint configuration is not committed" }
                    check(state.pendingPromotion == null) { "Another membership change is in progress" }
                    state.copy(membership = config.leave(command.nodeId), pendingRemoval = null)
                }
            }
            is MetaCommand.BeginOperation -> beginOperation(command)
            is MetaCommand.AdvanceOperation -> advanceOperation(command)
            is MetaCommand.Register -> {
                val node = command.node
                require(state.nodes[node.nodeId].let { it == null || it == node }) { "Node already registered" }
                state.copy(nodes = state.nodes + (node.nodeId to node))
            }
            is MetaCommand.UpdateNode -> {
                val node = command.node
                val previous = requireNotNull(state.nodes[node.nodeId]) { "Unknown node: ${node.nodeId}" }
                require(node.lastHeartbeat >= previous.lastHeartbeat) { "Node heartbeat moved backwards" }
                state.copy(nodes = state.nodes + (node.nodeId to node))
            }
            is MetaCommand.RemoveNode -> state.copy(nodes = state.nodes - command.nodeId)
            is MetaCommand.PutRange -> putRange(command.range)
            is MetaCommand.SetReplicas -> setReplicas(command)
            is MetaCommand.Split -> split(command)
            is MetaCommand.BeginSplit -> beginSplit(command)
            is MetaCommand.BeginMerge -> beginMerge(command)
            is MetaCommand.Merge -> merge(command)
        }
    }

    private fun beginOperation(command: MetaCommand.BeginOperation): MetaRaftSnapshot {
        val operation = MetaOperation(command.operationId, MetaOperationPhase.PLANNED, command.moves)
        val existing = state.operations[operation.operationId]
        if (existing != null) {
            require(existing.moves == operation.moves) {
                "Operation ID already used with different moves: ${operation.operationId}"
            }
            return state
        }
        for (move in operation.moves) {
            val range = requireNotNull(state.ranges[move.rangeId]) {
                "Unknown range in operation: ${move.rangeId.value}"
            }
            require(range.state == RangeState.ACTIVE) {
                "Range is not active: ${move.rangeId.value}"
            }
            require(move.fromNodeId in range.replicas) {
                "Move source is not a replica: range=${move.rangeId.value} node=${move.fromNodeId}"
            }
            require(move.toNodeId !in range.replicas) {
                "Move target is already a replica: range=${move.rangeId.value} node=${move.toNodeId}"
            }
            require(state.operations.values.none { other ->
                !other.isFinished() && other.moves.any { it.rangeId == move.rangeId }
            }) { "Range already has an active operation: ${move.rangeId.value}" }
        }
        return state.copy(operations = state.operations + (operation.operationId to operation))
    }

    private fun advanceOperation(command: MetaCommand.AdvanceOperation): MetaRaftSnapshot {
        val operation = requireNotNull(state.operations[command.operationId]) {
            "Unknown operation: ${command.operationId}"
        }
        if (operation.phase == command.nextPhase) return state
        require(operation.phase == command.expectedPhase) {
            "Operation phase mismatch: current=${operation.phase} expected=${command.expectedPhase}"
        }
        require(operation.canTransitionTo(command.nextPhase)) {
            "Invalid operation phase transition: ${operation.phase} -> ${command.nextPhase}"
        }
        return state.copy(
            operations = state.operations + (
                operation.operationId to operation.copy(phase = command.nextPhase)
            ),
        )
    }

    private fun putRange(range: RangeMetadata): MetaRaftSnapshot {
        val previous = state.ranges[range.rangeId]
        if (previous != null) {
            if (previous.hasSameMetadata(range)) return state
            require(previous.state != RangeState.DELETED && range.epoch > previous.epoch) {
                "Stale range epoch or deleted range: ${range.rangeId.value}"
            }
        }
        if (range.state != RangeState.DELETED) {
            require(state.ranges.values.none {
                it.rangeId != range.rangeId && it.state != RangeState.DELETED && overlaps(it.keyRange, range.keyRange)
            }) { "Range overlaps an existing range: ${range.rangeId.value}" }
        }
        return state.copy(ranges = state.ranges + (range.rangeId to range))
    }

    private fun setReplicas(command: MetaCommand.SetReplicas): MetaRaftSnapshot {
        val range = requireNotNull(state.ranges[command.rangeId]) { "Unknown range: ${command.rangeId.value}" }
        require(range.state == RangeState.ACTIVE) { "Range is not active: ${range.rangeId.value}" }
        require(command.replicas.all { it in state.nodes }) { "Replica nodes must be registered" }
        if (range.rangeId in lastReplicaUpdates && command.expectedEpoch == range.epoch - 1 &&
            range.replicas == command.replicas
        ) return state
        require(command.expectedEpoch == range.epoch) { "Stale range epoch: ${range.epoch}" }
        return putRange(range.relocated(command.replicas))
    }

    /**
     * 親レンジを SPLITTING に進める（世代 +1）。全レプリカがこの状態を snapshot 経由で
     * 受け取ってローカル fence に使う。冪等: 既に次の世代で SPLITTING なら何もしない。
     */
    private fun beginSplit(command: MetaCommand.BeginSplit): MetaRaftSnapshot {
        val parent = requireNotNull(state.ranges[command.parent]) { "Unknown parent range: ${command.parent.value}" }
        if (parent.state == RangeState.SPLITTING && parent.epoch == command.expectedEpoch + 1) return state
        require(parent.state == RangeState.ACTIVE) { "Range is not splittable: ${command.parent.value}" }
        require(parent.epoch == command.expectedEpoch) { "Stale parent epoch: ${parent.epoch}" }
        return putRange(parent.beginSplit())
    }

    /**
     * 隣接する二つのレンジを MERGING に進める（それぞれ世代 +1）。全レプリカが snapshot 経由で
     * 受け取ってローカル fence に使う。冪等: 既に両方が次の世代で MERGING なら何もしない。
     */
    private fun beginMerge(command: MetaCommand.BeginMerge): MetaRaftSnapshot {
        val left = requireNotNull(state.ranges[command.left]) { "Unknown range: ${command.left.value}" }
        val right = requireNotNull(state.ranges[command.right]) { "Unknown range: ${command.right.value}" }
        if (left.state == RangeState.MERGING && left.epoch == command.expectedLeftEpoch + 1 &&
            right.state == RangeState.MERGING && right.epoch == command.expectedRightEpoch + 1
        ) return state
        require(left.state == RangeState.ACTIVE) { "Range is not mergeable: ${command.left.value}" }
        require(right.state == RangeState.ACTIVE) { "Range is not mergeable: ${command.right.value}" }
        require(left.epoch == command.expectedLeftEpoch) { "Stale range epoch: ${left.epoch}" }
        require(right.epoch == command.expectedRightEpoch) { "Stale range epoch: ${right.epoch}" }
        requireAdjacent(left, right)
        return state.copy(ranges = state.ranges + listOf(
            left.rangeId to left.beginMerge(), right.rangeId to right.beginMerge(),
        ))
    }

    private fun merge(command: MetaCommand.Merge): MetaRaftSnapshot {
        val left = requireNotNull(state.ranges[command.left]) { "Unknown range: ${command.left.value}" }
        val right = requireNotNull(state.ranges[command.right]) { "Unknown range: ${command.right.value}" }
        require(command.merged !in state.ranges) { "Merge requires an unused range ID" }
        require(left.state != RangeState.DELETED && right.state != RangeState.DELETED) {
            "Range is already deleted"
        }
        require(left.epoch == command.expectedLeftEpoch) { "Stale range epoch: ${left.epoch}" }
        require(right.epoch == command.expectedRightEpoch) { "Stale range epoch: ${right.epoch}" }
        val mergingLeft = if (left.state == RangeState.MERGING) left else left.beginMerge()
        val mergingRight = if (right.state == RangeState.MERGING) right else right.beginMerge()
        val merged = mergedRange(mergingLeft, mergingRight, command.merged)
        val leftDeleted = mergingLeft.deleted()
        val rightDeleted = mergingRight.deleted()
        return state.copy(ranges = state.ranges + listOf(
            leftDeleted.rangeId to leftDeleted,
            rightDeleted.rangeId to rightDeleted,
            merged.rangeId to merged,
        ))
    }

    private fun requireAdjacent(left: RangeMetadata, right: RangeMetadata) {
        val boundary = left.keyRange.endExclusive
        require(boundary != null && boundary.contentEquals(right.keyRange.startInclusive)) {
            "Merge requires adjacent ranges: ${left.rangeId.value}, ${right.rangeId.value}"
        }
    }

    private fun split(command: MetaCommand.Split): MetaRaftSnapshot {
        val parent = requireNotNull(state.ranges[command.parent]) { "Unknown parent range: ${command.parent.value}" }
        require(parent.epoch == command.expectedEpoch) { "Stale parent epoch: ${parent.epoch}" }
        require(command.left !in state.ranges && command.right !in state.ranges) { "Split requires unused range IDs" }
        val splitting = if (parent.state == RangeState.SPLITTING) parent else parent.beginSplit()
        val (left, right) = splitting.splitAt(command.key, command.left, command.right)
        val deleted = splitting.deleted()
        return state.copy(ranges = state.ranges + listOf(
            deleted.rangeId to deleted, left.rangeId to left, right.rangeId to right,
        ))
    }

    private fun overlaps(left: KeyRange, right: KeyRange): Boolean =
        startsBeforeEnd(left.startInclusive, right.endExclusive) &&
            startsBeforeEnd(right.startInclusive, left.endExclusive)

    private fun startsBeforeEnd(start: ByteArray?, end: ByteArray?): Boolean =
        start == null || end == null || KeyOrder.compare(start, end) < 0
}
