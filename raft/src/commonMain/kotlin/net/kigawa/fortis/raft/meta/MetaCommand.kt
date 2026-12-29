package net.kigawa.fortis.raft.meta

import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.sharding.RangeId
import net.kigawa.fortis.raft.sharding.RangeMetadata

internal sealed interface MetaCommand {
    data class Bootstrap(val voterId: String) : MetaCommand
    data class AddLearner(val nodeId: String) : MetaCommand
    data class BeginPromotion(val nodeId: String) : MetaCommand
    data class FinishPromotion(val nodeId: String) : MetaCommand
    data class BeginRemoveVoter(val nodeId: String) : MetaCommand
    data class FinishRemoveVoter(val nodeId: String) : MetaCommand
    data class BeginOperation(val operationId: String, val moves: List<ReplicaMigration>) : MetaCommand
    data class AdvanceOperation(
        val operationId: String,
        val expectedPhase: MetaOperationPhase,
        val nextPhase: MetaOperationPhase,
    ) : MetaCommand
    data class Register(val node: RegisteredNode) : MetaCommand
    data class UpdateNode(val node: RegisteredNode) : MetaCommand
    data class RemoveNode(val nodeId: String) : MetaCommand
    data class PutRange(val range: RangeMetadata) : MetaCommand
    data class SetReplicas(val rangeId: RangeId, val expectedEpoch: Long, val replicas: Set<String>) : MetaCommand
    data class Split(
        val parent: RangeId,
        val expectedEpoch: Long,
        val key: ByteArray,
        val left: RangeId,
        val right: RangeId,
    ) : MetaCommand

    /** 親レンジを SPLITTING にして、全レプリカへの fence を配信する（split の 2 段階目の第 1 段）。 */
    data class BeginSplit(val parent: RangeId, val expectedEpoch: Long) : MetaCommand

    /** 隣接する二つのレンジを MERGING にして、全レプリカへの fence を配信する（merge の第 1 段）。 */
    data class BeginMerge(
        val left: RangeId,
        val right: RangeId,
        val expectedLeftEpoch: Long,
        val expectedRightEpoch: Long,
    ) : MetaCommand

    /** 隣接する二つのレンジを廃止し、一つにまとめたレンジの境界を確定する（merge の第 2 段）。 */
    data class Merge(
        val left: RangeId,
        val right: RangeId,
        val expectedLeftEpoch: Long,
        val expectedRightEpoch: Long,
        val merged: RangeId,
    ) : MetaCommand
}

// The Meta group owns these keys. Put lets it reuse the log and RPC formats unchanged.
internal fun MetaCommand.toRaftCommand(): RaftCommand = RaftCommand.Put(
    ("fortis/meta/1/" + when (this) {
        is MetaCommand.Bootstrap -> "bootstrap"
        is MetaCommand.AddLearner -> "learner"
        is MetaCommand.BeginPromotion -> "begin-promotion"
        is MetaCommand.FinishPromotion -> "finish-promotion"
        is MetaCommand.BeginRemoveVoter -> "begin-remove-voter"
        is MetaCommand.FinishRemoveVoter -> "finish-remove-voter"
        is MetaCommand.BeginOperation -> "begin-operation"
        is MetaCommand.AdvanceOperation -> "advance-operation"
        is MetaCommand.Register -> "register"
        is MetaCommand.UpdateNode -> "update-node"
        is MetaCommand.RemoveNode -> "remove-node"
        is MetaCommand.PutRange -> if (range.replicas.isEmpty()) "put-range" else "put-range-with-replicas"
        is MetaCommand.SetReplicas -> "set-replicas"
        is MetaCommand.Split -> "split"
        is MetaCommand.BeginSplit -> "begin-split"
        is MetaCommand.BeginMerge -> "begin-merge"
        is MetaCommand.Merge -> "merge"
    }).encodeToByteArray(),
    MetaWriter().apply {
        when (val command = this@toRaftCommand) {
            is MetaCommand.Bootstrap -> string(command.voterId)
            is MetaCommand.AddLearner -> string(command.nodeId)
            is MetaCommand.BeginPromotion -> string(command.nodeId)
            is MetaCommand.FinishPromotion -> string(command.nodeId)
            is MetaCommand.BeginRemoveVoter -> string(command.nodeId)
            is MetaCommand.FinishRemoveVoter -> string(command.nodeId)
            is MetaCommand.BeginOperation -> {
                string(command.operationId)
                long(command.moves.size.toLong())
                for (move in command.moves) {
                    string(move.rangeId.value)
                    string(move.fromNodeId)
                    string(move.toNodeId)
                }
            }
            is MetaCommand.AdvanceOperation -> {
                string(command.operationId)
                string(command.expectedPhase.name)
                string(command.nextPhase.name)
            }
            is MetaCommand.Register -> node(command.node)
            is MetaCommand.UpdateNode -> node(command.node)
            is MetaCommand.RemoveNode -> string(command.nodeId)
            is MetaCommand.PutRange -> range(command.range, includeReplicas = command.range.replicas.isNotEmpty())
            is MetaCommand.SetReplicas -> {
                string(command.rangeId.value)
                long(command.expectedEpoch)
                strings(command.replicas)
            }
            is MetaCommand.Split -> {
                string(command.parent.value)
                long(command.expectedEpoch)
                bytes(command.key)
                string(command.left.value)
                string(command.right.value)
            }
            is MetaCommand.BeginSplit -> {
                string(command.parent.value)
                long(command.expectedEpoch)
            }
            is MetaCommand.BeginMerge -> {
                string(command.left.value)
                string(command.right.value)
                long(command.expectedLeftEpoch)
                long(command.expectedRightEpoch)
            }
            is MetaCommand.Merge -> {
                string(command.left.value)
                string(command.right.value)
                long(command.expectedLeftEpoch)
                long(command.expectedRightEpoch)
                string(command.merged.value)
            }
        }
    }.encode(),
)

internal fun RaftCommand.toMetaCommand(): MetaCommand {
    require(this is RaftCommand.Put) { "Invalid Meta Raft command" }
    return MetaReader(value).let { reader ->
        val command = with(reader) {
            when (key.decodeToString()) {
                "fortis/meta/1/bootstrap" -> MetaCommand.Bootstrap(string())
                "fortis/meta/1/learner" -> MetaCommand.AddLearner(string())
                "fortis/meta/1/begin-promotion" -> MetaCommand.BeginPromotion(string())
                "fortis/meta/1/finish-promotion" -> MetaCommand.FinishPromotion(string())
                "fortis/meta/1/begin-remove-voter" -> MetaCommand.BeginRemoveVoter(string())
                "fortis/meta/1/finish-remove-voter" -> MetaCommand.FinishRemoveVoter(string())
                "fortis/meta/1/begin-operation" -> {
                    val id = string()
                    val count = count()
                    val moves = List(count) {
                        ReplicaMigration(RangeId(string()), string(), string())
                    }
                    MetaCommand.BeginOperation(id, moves)
                }
                "fortis/meta/1/advance-operation" -> MetaCommand.AdvanceOperation(
                    string(),
                    MetaOperationPhase.valueOf(string()),
                    MetaOperationPhase.valueOf(string()),
                )
                "fortis/meta/1/register" -> MetaCommand.Register(node())
                "fortis/meta/1/update-node" -> MetaCommand.UpdateNode(node())
                "fortis/meta/1/remove-node" -> MetaCommand.RemoveNode(string())
                "fortis/meta/1/put-range" -> MetaCommand.PutRange(range(includeReplicas = false))
                "fortis/meta/1/put-range-with-replicas" -> MetaCommand.PutRange(range())
                "fortis/meta/1/set-replicas" -> MetaCommand.SetReplicas(RangeId(string()), long(), strings())
                "fortis/meta/1/split" -> MetaCommand.Split(
                    RangeId(string()), long(), checkNotNull(bytes()), RangeId(string()), RangeId(string()),
                )
                "fortis/meta/1/begin-split" -> MetaCommand.BeginSplit(RangeId(string()), long())
                "fortis/meta/1/begin-merge" -> MetaCommand.BeginMerge(
                    RangeId(string()), RangeId(string()), long(), long(),
                )
                "fortis/meta/1/merge" -> MetaCommand.Merge(
                    RangeId(string()), RangeId(string()), long(), long(), RangeId(string()),
                )
                else -> error("Unknown Meta Raft command")
            }
        }
        reader.requireEnd()
        command
    }
}

internal fun RaftCommand.isPromotion(): Boolean = this is RaftCommand.Put &&
    (key.contentEquals(beginPromotionKey) || key.contentEquals(finishPromotionKey))

/** 投票構成を段階的に変えるコマンド（昇格・除外）かを返す。 */
internal fun RaftCommand.isVotingChange(): Boolean = isPromotion() || this is RaftCommand.Put &&
    (key.contentEquals(beginRemoveVoterKey) || key.contentEquals(finishRemoveVoterKey))

private val beginPromotionKey = "fortis/meta/1/begin-promotion".encodeToByteArray()
private val finishPromotionKey = "fortis/meta/1/finish-promotion".encodeToByteArray()
private val beginRemoveVoterKey = "fortis/meta/1/begin-remove-voter".encodeToByteArray()
private val finishRemoveVoterKey = "fortis/meta/1/finish-remove-voter".encodeToByteArray()
