package net.kigawa.fortis.raft.meta

import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.sharding.RangeState

internal class MetaWriter {
    private val fields = ArrayList<ByteArray>()

    fun long(value: Long) {
        fields.add(ByteArray(8) { offset -> (value ushr ((7 - offset) * 8)).toByte() })
    }

    fun bytes(value: ByteArray?) {
        long(value?.size?.toLong() ?: -1)
        if (value != null) fields.add(value)
    }

    fun string(value: String) = bytes(value.encodeToByteArray())

    fun node(node: RegisteredNode) {
        string(node.nodeId)
        string(node.address)
        string(node.state.name)
        long(node.lastHeartbeat)
    }

    fun strings(values: Set<String>) {
        long(values.size.toLong())
        values.sorted().forEach(::string)
    }

    fun range(range: RangeMetadata, includeReplicas: Boolean = true) {
        string(range.rangeId.value)
        bytes(range.keyRange.startInclusive)
        bytes(range.keyRange.endExclusive)
        long(range.epoch)
        string(range.state.name)
        if (includeReplicas) strings(range.replicas)
    }

    fun encode(): ByteArray {
        val size = fields.sumOf { it.size.toLong() }
        require(size <= Int.MAX_VALUE) { "Meta Raft payload is too large" }
        val result = ByteArray(size.toInt())
        var offset = 0
        for (field in fields) {
            field.copyInto(result, offset)
            offset += field.size
        }
        return result
    }
}

internal class MetaReader(private val data: ByteArray) {
    private var offset = 0

    fun long(): Long {
        require(data.size - offset >= 8) { "Truncated Meta Raft payload" }
        var value = 0L
        repeat(8) { value = (value shl 8) or (data[offset++].toLong() and 0xff) }
        return value
    }

    fun count(): Int {
        val value = long()
        require(value in 0..(data.size - offset).toLong()) { "Invalid Meta Raft length" }
        return value.toInt()
    }

    fun bytes(): ByteArray? {
        val size = long()
        if (size == -1L) return null
        require(size in 0..(data.size - offset).toLong()) { "Invalid Meta Raft field length" }
        val end = offset + size.toInt()
        return data.copyOfRange(offset, end).also { offset = end }
    }

    fun string(): String = requireNotNull(bytes()).decodeToString(throwOnInvalidSequence = true)

    fun node(): RegisteredNode = RegisteredNode(string(), string(), RegisteredNodeState.valueOf(string()), long())

    fun strings(): Set<String> {
        val size = count()
        return buildSet {
            repeat(size) { require(add(string())) { "Duplicate Meta Raft set entry" } }
        }
    }

    fun range(includeReplicas: Boolean = true): RangeMetadata =
        RangeMetadata(
            KeyRange(string(), bytes(), bytes()), long(), RangeState.valueOf(string()),
            if (includeReplicas) strings() else emptySet(),
        )

    fun requireEnd() = require(offset == data.size) { "Trailing bytes in Meta Raft payload" }
}

internal fun MetaRaftSnapshot.encode(lastReplicaUpdates: Set<RangeId> = emptySet()): ByteArray = MetaWriter().apply {
    long(4)
    val config = membership
    long(config?.version ?: -1)
    if (config != null) {
        long(config.members.size.toLong())
        for (member in config.members.values.sortedBy { it.memberId }) {
            string(member.memberId)
            string(member.role.name)
            string(member.status.name)
        }
    }
    bytes(pendingPromotion?.encodeToByteArray())
    bytes(pendingRemoval?.encodeToByteArray())
    long(nodes.size.toLong())
    nodes.values.sortedBy { it.nodeId }.forEach(::node)
    long(ranges.size.toLong())
    ranges.values.sortedBy { it.rangeId.value }.forEach { range(it) }
    strings(lastReplicaUpdates.map { it.value }.toSet())
    long(operations.size.toLong())
    for (operation in operations.values.sortedBy { it.operationId }) {
        string(operation.operationId)
        string(operation.phase.name)
        long(operation.moves.size.toLong())
        for (move in operation.moves) {
            string(move.rangeId.value)
            string(move.fromNodeId)
            string(move.toNodeId)
        }
    }
}.encode()

internal data class DecodedMetaSnapshot(val snapshot: MetaRaftSnapshot, val lastReplicaUpdates: Set<RangeId>)

internal fun decodeMetaSnapshot(data: ByteArray): MetaRaftSnapshot = decodeMetaSnapshotState(data).snapshot

internal fun decodeMetaSnapshotState(data: ByteArray): DecodedMetaSnapshot = with(MetaReader(data)) {
    val format = long()
    require(format in 1L..4L) { "Unsupported Meta Raft snapshot format" }
    val version = long()
    val membership = if (version == -1L) null else {
        val memberCount = count()
        val members = buildMap {
            repeat(memberCount) {
                val member = ClusterMember(string(), ClusterMemberRole.valueOf(string()), ClusterMemberStatus.valueOf(string()))
                require(put(member.memberId, member) == null)
            }
        }
        ClusterMembership(version, members)
    }
    val pendingPromotion = bytes()?.decodeToString(throwOnInvalidSequence = true)
    if (pendingPromotion != null) {
        require(membership?.members?.get(pendingPromotion)?.role == ClusterMemberRole.LEARNER)
    }
    val pendingRemoval = if (format >= 3) bytes()?.decodeToString(throwOnInvalidSequence = true) else null
    if (pendingRemoval != null) {
        require(pendingPromotion == null) { "Multiple membership changes in progress" }
        val active = requireNotNull(membership) { "Pending removal requires membership" }
        require(active.members[pendingRemoval]?.isVoter() == true)
        require(active.voters().size > 1) { "Cannot remove the last voter" }
    }
    val nodeCount = count()
    val nodes = buildMap {
        repeat(nodeCount) {
            val node = node()
            require(put(node.nodeId, node) == null)
        }
    }
    val rangeCount = count()
    val ranges = buildMap {
        repeat(rangeCount) {
            val range = range(includeReplicas = format >= 2)
            require(put(range.rangeId, range) == null)
        }
    }
    val lastReplicaUpdates = if (format >= 2) strings().map(::RangeId).toSet() else emptySet()
    require(lastReplicaUpdates.all { id -> ranges[id]?.let { it.state == RangeState.ACTIVE && it.epoch > 0 } == true })
    val operations = if (format >= 4) {
        val operationCount = count()
        buildMap {
            repeat(operationCount) {
                val operationId = string()
                val phase = MetaOperationPhase.valueOf(string())
                val moveCount = this@with.count()
                val moves = List(moveCount) {
                    ReplicaMigration(RangeId(string()), string(), string())
                }
                val operation = MetaOperation(operationId, phase, moves)
                require(put(operationId, operation) == null) { "Duplicate operation ID: $operationId" }
            }
        }
    } else {
        emptyMap()
    }
    requireEnd()
    DecodedMetaSnapshot(
        MetaRaftSnapshot(membership, nodes, ranges, pendingPromotion, pendingRemoval, operations),
        lastReplicaUpdates,
    )
}
