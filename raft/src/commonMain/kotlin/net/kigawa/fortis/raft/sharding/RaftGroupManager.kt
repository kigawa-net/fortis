package net.kigawa.fortis.raft.sharding

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.BatchOutcome
import net.kigawa.fortis.raft.batch.ConditionalBatchClient
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.ConditionalBatchResponse
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.runtime.RaftReadLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftReadNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftProposalNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.scan.ScanEntry
import net.kigawa.fortis.raft.txn.ParticipantProposalOutcome
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.transport.RaftRpcHandler
import net.kigawa.fortis.raft.transport.RaftTransportException
import net.kigawa.fortis.raft.transport.codec.GroupRaftRpcMessage
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage
import net.kigawa.fortis.raft.transport.codec.senderId
import net.kigawa.fortis.storage.engine.mvcc.MvccScanResult

/** 提案転送の受け口。転送された要求は受け側ノードの公開 KV サービスで処理される。 */
typealias ForwardedKvProposal = suspend (principal: String, request: KvRequest) -> KvResponse

/** 同一ノードのレンジ別 Raft ランタイムを管理する。 */
class RaftGroupManager(
    val nodeId: String,
    private val peerResolver: RaftPeerResolver,
) {
    /**
     * 提案転送（docs/kv-transaction-protocol.md 5 節）の受け口。フォロワーがリーダーへ
     * 1 ホップで転送したクライアント提案を、このノードの KV サービスとして処理する。
     * 起動後に公開 KV サービスを束縛するため可変。転送が使えない構成（ピアなし・単一レンジ）
     * では null のままでよい。送信者の真正性はピアチャネルの mTLS が保証する。
     */
    var forwardSink: ForwardedKvProposal? = null

    private val metadataLock = Mutex()
    private val registryLock = Mutex()
    private val groups = mutableMapOf<RangeId, Group>()
    private val tombstones = mutableMapOf<RangeId, RangeMetadata>()

    /** レンジ専用のログ・永続状態・スナップショット・状態機械を持つランタイムを起動する。 */
    suspend fun create(metadata: RangeMetadata, runtime: RaftRuntime) = metadataLock.withLock {
        startGroup(metadata, runtime)
    }

    private suspend fun startGroup(metadata: RangeMetadata, runtime: RaftRuntime) {
        require(metadata.state == RangeState.ACTIVE)
        val node = runtime.currentNode
        require(node.nodeId == nodeId) { "runtime belongs to another node" }
        val id = metadata.rangeId
        val group = Group(metadata, runtime, forwardSink)
        registryLock.withLock {
            require(id !in groups && id !in tombstones) { "range ID already registered: $id" }
            for (other in groups.values) {
                val otherNode = other.runtime.currentNode
                require(node.log !== otherNode.log && node.stateMachine !== otherNode.stateMachine &&
                    node.persistentStateStore !== otherNode.persistentStateStore &&
                    node.volatileState !== otherNode.volatileState) { "range groups must own independent Raft state" }
            }
        }
        try {
            runtime.start()
            registryLock.withLock { groups[id] = group }
        } catch (failure: Throwable) {
            withContext(NonCancellable) {
                try {
                    runtime.stop()
                } catch (cleanupFailure: Throwable) {
                    failure.addSuppressed(cleanupFailure)
                }
            }
            throw failure
        }
    }

    /**
     * 分割開始を反映し、この世代から親レンジへの KV アクセスを止める（クライアント経路は
     * SPLITTING で [RangeUnavailableException]、旧経路は [StaleRangeEpochException]）。
     * SPLITTING 中の再呼び出しは冪等（同じ世代を返す）。移行の再試行に使う。
     */
    suspend fun beginSplit(route: RangeRoute): RangeMetadata = metadataLock.withLock {
        val group = find(route)
        group.clientLock.withLock {
            val current = group.metadata
            if (current.state == RangeState.SPLITTING && current.epoch >= route.epoch) {
                return@withLock current
            }
            current.checkEpoch(route)
            if (current.state != RangeState.ACTIVE) throw RangeUnavailableException(route.rangeId)
            current.beginSplit().also { group.metadata = it }
        }
    }

    /**
     * 統合開始を反映し、この世代から対象レンジへの KV アクセスを止める（クライアント経路は
     * MERGING で [RangeUnavailableException]、旧経路は [StaleRangeEpochException]）。
     * MERGING 中の再呼び出しは冪等（同じ世代を返す）。
     */
    suspend fun beginMerge(route: RangeRoute): RangeMetadata = metadataLock.withLock {
        val group = find(route)
        group.clientLock.withLock {
            val current = group.metadata
            if (current.state == RangeState.MERGING && current.epoch >= route.epoch) {
                return@withLock current
            }
            current.checkEpoch(route)
            if (current.state != RangeState.ACTIVE) throw RangeUnavailableException(route.rangeId)
            current.beginMerge().also { group.metadata = it }
        }
    }

    /** 再配置の切り替えを反映する。 */
    suspend fun advancePlacementEpoch(route: RangeRoute): RangeMetadata = change(route, RangeMetadata::relocated)

    /**
     * 担当レンジのリーダーを [targetNodeId] へ移す（レプリカ移行とは別操作）。
     *
     * 呼び出し元のレンジがこのノードのリーダーで、対象が追いついている必要がある。
     */
    suspend fun transferLeadership(route: RangeRoute, targetNodeId: String) {
        withRange(route) { group ->
            group.runtime.transferLeadership(targetNodeId)
        }
    }

    /**
     * レプリカ移行のためレンジを停止し、以降のクライアント操作と RPC を拒否する。
     *
     * 再呼び出しは冪等。停止後も [migrationRecords] でローカル状態を読める。
     */
    suspend fun freezeForMigration(route: RangeRoute): RangeMetadata = metadataLock.withLock {
        val group = find(route)
        group.clientLock.withLock {
            group.metadata.checkEpoch(route)
            if (group.frozen) return@withLock group.metadata
            if (group.metadata.state != RangeState.ACTIVE) throw RangeUnavailableException(route.rangeId)
            group.frozen = true
            withContext(NonCancellable) {
                group.runtime.stop()
            }
            group.metadata
        }
    }

    /**
     * 停止済みレンジのローカル状態から [after] より大きいキーを最大 [limit] 件読む。
     *
     * 移行元リーダーの停止後に一貫したスナップショットを読むための internal 用途。
     */
    suspend fun migrationRecords(route: RangeRoute, after: ByteArray?, limit: Int): List<ScanEntry> {
        require(limit > 0) { "scan limit must be positive" }
        return withRange(route, allowFenced = true) { group ->
            check(group.frozen) { "Range ${route.rangeId.value} must be frozen for migration" }
            val reader = group.runtime.currentNode.stateMachine as? LocalKvReader
                ?: error("State machine does not support local reads")
            reader.scanAfter(group.metadata.keyRange, after, limit)
        }
    }

    /**
     * 移行の再試行・後始末のため、ローカルグループを墓標を残さず停止・登録解除する。
     *
     * 対象が存在しない場合は false を返す。通常のレンジ削除には [reconcile] / [delete] を使うこと。
     */
    suspend fun discardLocalGroup(rangeId: RangeId): Boolean = metadataLock.withLock {
        val group = registryLock.withLock { groups[rangeId] } ?: return@withLock false
        group.clientLock.withLock {
            unload(group)
        }
        true
    }

    private suspend fun change(route: RangeRoute, update: (RangeMetadata) -> RangeMetadata): RangeMetadata =
        metadataLock.withLock {
            withRange(route) { group -> update(group.metadata).also { group.metadata = it } }
        }

    /** グループを停止し、廃止した ID と最終世代を保持する。 */
    suspend fun delete(route: RangeRoute): RangeMetadata = metadataLock.withLock {
        val group = find(route)
        group.clientLock.withLock {
            group.metadata.checkEpoch(route)
            if (group.metadata.state == RangeState.DELETED) throw RangeUnavailableException(route.rangeId)
            group.metadata.deleted().also { retire(group, it) }
        }
    }

    /**
     * Meta のレンジ状態を適用する。新規 ACTIVE レンジの起動には [createRuntime] を使う。
     * ファクトリは準備済みのランタイムを返す。ローカルで起動しないレンジには null を返す。
     * ファクトリや起動処理が失敗した場合は、同じ構成で再試行できる。
     */
    suspend fun reconcile(
        desired: Collection<RangeMetadata>,
        createRuntime: suspend (RangeMetadata) -> RaftRuntime? = { null },
    ) = metadataLock.withLock {
        val ranges = desired.toList()
        require(ranges.map { it.rangeId }.toSet().size == ranges.size) { "Duplicate range IDs in Meta metadata" }
        for (metadata in ranges) {
            val current = groups[metadata.rangeId]?.metadata ?: tombstones[metadata.rangeId] ?: continue
            if (metadata.epoch < current.epoch) {
                throw StaleRangeEpochException(metadata.rangeId, metadata.epoch, current.epoch)
            }
            require(metadata.epoch != current.epoch || current.hasSameMetadata(metadata)) {
                "Conflicting metadata at epoch ${current.epoch} for ${current.rangeId.value}"
            }
            require(current.state != RangeState.DELETED || metadata.state == RangeState.DELETED) {
                "Range ID already deleted: ${current.rangeId.value}"
            }
        }
        // Fence the old routes before asking the caller to supply any new runtimes.
        for (metadata in ranges) applyMetaMetadata(metadata)
        for (metadata in ranges) {
            val locallyPlaced = metadata.replicas.isEmpty() || nodeId in metadata.replicas
            if (metadata.state == RangeState.ACTIVE && metadata.rangeId !in groups && locallyPlaced) {
                val runtime = createRuntime(metadata) ?: continue
                startGroup(metadata, runtime)
            }
        }
    }

    private suspend fun applyMetaMetadata(metadata: RangeMetadata) {
        val group = groups[metadata.rangeId]
        if (group == null) {
            if (metadata.state == RangeState.DELETED) registryLock.withLock {
                tombstones[metadata.rangeId] = metadata
            }
            return
        }
        group.clientLock.withLock {
            val movedAway = metadata.state == RangeState.ACTIVE &&
                metadata.replicas.isNotEmpty() && nodeId !in metadata.replicas
            if (metadata.epoch == group.metadata.epoch) {
                if (movedAway) unload(group)
                return
            }
            when {
                metadata.state == RangeState.DELETED -> retire(group, metadata)
                movedAway -> unload(group)
                else -> group.metadata = metadata
            }
        }
    }

    /** 墓標を残さずローカルグループを停止して取り除く。呼び出し側は clientLock を保持する。 */
    private suspend fun unload(group: Group) {
        group.rpcLock.withLock {
            withContext(NonCancellable) {
                group.frozen = true
                try {
                    group.runtime.stop()
                } finally {
                    registryLock.withLock { groups.remove(group.metadata.rangeId) }
                }
            }
        }
    }

    private suspend fun retire(group: Group, deleted: RangeMetadata) {
        group.rpcLock.withLock {
            withContext(NonCancellable) {
                group.retired = true
                group.metadata = deleted
                registryLock.withLock { tombstones[deleted.rangeId] = deleted }
                try {
                    group.runtime.stop()
                } finally {
                    registryLock.withLock { groups.remove(deleted.rangeId) }
                }
            }
        }
    }

    /** 担当レンジの quorum を確認して値を読む。 */
    suspend fun get(route: RangeRoute, key: ByteArray): RangeResponse<ByteArray?> {
        val target = key.copyOf()
        return withRange(route) { group ->
            group.metadata.requireKey(target)
            responding(group) { group.runtime.linearizableRead { (it as LocalKvReader).get(target) } }
        }
    }

    /**
     * split / merge のデータ移行元として、SPLITTING・MERGING 中のレンジの全レコードを
     * quorum 確認して読む。[after] より大きいキーから [limit] 件ずつページングする（移行ループ用）。
     * tombstone は返さない（移行先では不在と同じ扱い）。
     */
    suspend fun migrationSource(
        route: RangeRoute,
        after: ByteArray?,
        limit: Int,
    ): RangeResponse<List<ScanEntry>> {
        require(limit > 0) { "scan limit must be positive" }
        return withRange(route, allowFenced = true) { group ->
            val bounds = group.metadata.keyRange
            responding(group) {
                group.runtime.linearizableRead { (it as LocalKvReader).scanAfter(bounds, after, limit) }
            }
        }
    }

    suspend fun put(route: RangeRoute, key: ByteArray, value: ByteArray): RangeResponse<RaftLogEntry> =
        RaftCommand.Put(key, value).let { command -> propose(route, command, command.key) }

    suspend fun delete(route: RangeRoute, key: ByteArray): RangeResponse<RaftLogEntry> =
        RaftCommand.Delete(key).let { command -> propose(route, command, command.key) }

    private suspend fun propose(route: RangeRoute, command: RaftCommand, key: ByteArray): RangeResponse<RaftLogEntry> {
        return withRange(route) { group ->
            group.metadata.requireKey(key)
            responding(group) { group.runtime.propose(command) }
        }
    }

    /** shard 内の指定区間を quorum 確認後の revision で読む。 */
    suspend fun scan(slice: RangeScanSlice, limit: Int): RangeResponse<List<ScanEntry>> {
        require(limit > 0) { "scan limit must be positive" }
        return withRange(slice.route) { group ->
            group.metadata.requireBounds(slice.bounds)
            responding(group) {
                group.runtime.linearizableRead { (it as LocalKvReader).scanAfter(slice.bounds, null, limit) }
            }
        }
    }

    /**
     * 担当レンジの quorum を確認し、適用済みの最大 revision を返す。
     * 状態機械が revision 固定スキャンに未対応なら null。
     */
    suspend fun currentRevision(route: RangeRoute): RangeResponse<Long?> {
        return withRange(route) { group ->
            responding(group) {
                group.runtime.linearizableRead { machine ->
                    (machine as? StorageEngineStateMachine)?.latestRevision()
                }
            }
        }
    }

    /**
     * 担当レンジの範囲 [bounds] と prefix を固定 revision [readRevision] で走査する。
     * 返すのは `after` より大きい可視キーをキー順に最大 [limit] 件。
     * compact 失効・未適用 revision・非対応状態機械は [RangeFixedScanResult] で明示する。
     */
    suspend fun scanAtRevision(
        route: RangeRoute,
        bounds: KeyRange,
        prefix: ByteArray,
        readRevision: Long,
        after: ByteArray?,
        limit: Int,
    ): RangeResponse<RangeFixedScanResult> {
        require(limit > 0) { "limit must be positive" }
        val targetPrefix = prefix.copyOf()
        val targetAfter = after?.copyOf()
        return withRange(route) { group ->
            group.metadata.requireBounds(bounds)
            responding(group) {
                group.runtime.linearizableRead { machine ->
                    val state = machine as? StorageEngineStateMachine
                        ?: return@linearizableRead RangeFixedScanResult.Unsupported
                    scanRangeAt(state, bounds, targetPrefix, readRevision, targetAfter, limit)
                }
            }
        }
    }

    private suspend fun scanRangeAt(
        state: StorageEngineStateMachine,
        bounds: KeyRange,
        prefix: ByteArray,
        readRevision: Long,
        after: ByteArray?,
        limit: Int,
    ): RangeFixedScanResult {
        val latest = state.latestRevision()
        if (readRevision > latest) return RangeFixedScanResult.RevisionUnavailable(readRevision, latest)
        val entries = mutableListOf<ScanEntry>()
        var cursor = after
        while (true) {
            when (val page = state.scanPrefixAt(prefix, readRevision, cursor, 256)) {
                is MvccScanResult.Compacted -> return RangeFixedScanResult.Compacted(page.floor)
                is MvccScanResult.Page -> {
                    for (entry in page.entries) {
                        val key = entry.key
                        val end = bounds.endExclusive
                        if (end != null && KeyOrder.compare(key, end) >= 0) {
                            return RangeFixedScanResult.Page(entries, hasMore = false)
                        }
                        if (!bounds.contains(key)) continue
                        if (entries.size == limit) {
                            return RangeFixedScanResult.Page(entries, hasMore = true)
                        }
                        entries += ScanEntry(key, entry.value, entry.version)
                    }
                    if (!page.hasMore) {
                        return RangeFixedScanResult.Page(entries, hasMore = false)
                    }
                    cursor = page.entries.lastOrNull()?.key
                        ?: return RangeFixedScanResult.Page(entries, hasMore = false)
                }
            }
        }
    }

    /** 指定グループのピアから届いた Raft RPC を処理する。 */
    suspend fun handleRpc(request: GroupRaftRpcMessage): GroupRaftRpcMessage {
        val inbound = request.message
        if (inbound is RaftRpcMessage.ForwardProposal) {
            val sink = forwardSink
                ?: throw RaftTransportException("Proposal forwarding is not enabled on this node")
            if (inbound.senderId.isEmpty() || inbound.senderId == nodeId) {
                throw RaftTransportException("Invalid proposal forwarder: ${inbound.senderId}")
            }
            return GroupRaftRpcMessage(request.groupId, RaftRpcMessage.ForwardProposalResult(sink(inbound.principal, inbound.request)))
        }
        if (inbound is RaftRpcMessage.ForwardParticipantProposal) {
            if (inbound.senderId.isEmpty() || inbound.senderId == nodeId) {
                throw RaftTransportException("Invalid proposal forwarder: ${inbound.senderId}")
            }
            val target = registryLock.withLock { groups[RangeId(request.groupId)] }
                ?: throw RaftTransportException("Unknown Raft group: ${request.groupId}")
            return GroupRaftRpcMessage(
                request.groupId,
                RaftRpcMessage.ForwardParticipantProposalResult(forwardParticipant(target, inbound.request)),
            )
        }
        val group = registryLock.withLock { groups[RangeId(request.groupId)] }
            ?: throw RaftTransportException("Unknown Raft group: ${request.groupId}")
        return group.rpcLock.withLock {
            val sender = request.message.senderId()
            if (group.retired || group.frozen || !group.handler.isKnownPeer(sender)) {
                throw RaftTransportException("Raft peer $sender is unavailable in group ${request.groupId}")
            }
            GroupRaftRpcMessage(request.groupId, group.handler.handle(request.message))
        }
    }

    /**
     * 転送された 2PC の参加者提案を、このノードの対象レンジグループへ提案する
     * （docs/kv-transaction-protocol.md 5 節 案 2）。リーダーでなければ再転送せず
     * [ParticipantProposalOutcome.OutcomeUnknown] を返す（1 ホップ制限）。
     */
    private suspend fun forwardParticipant(
        group: Group,
        request: ConditionalBatchRequest,
    ): ParticipantProposalOutcome {
        if (group.runtime.currentNode !is LeaderNode) {
            return ParticipantProposalOutcome.OutcomeUnknown
        }
        return when (val response = ConditionalBatchClient(group.runtime).submit(request)) {
            is ConditionalBatchResponse.Stored -> when (val outcome = response.receipt.outcome) {
                is BatchOutcome.Applied -> ParticipantProposalOutcome.Settled(applied = true)
                is BatchOutcome.Rejected -> ParticipantProposalOutcome.Settled(
                    applied = false,
                    failedCondition = outcome.failedCondition,
                    observedRevision = outcome.observedRevision,
                )
            }
            ConditionalBatchResponse.DigestMismatch -> ParticipantProposalOutcome.DigestMismatch
            ConditionalBatchResponse.OutcomeUnknown -> ParticipantProposalOutcome.OutcomeUnknown
        }
    }

    private suspend fun <T> responding(group: Group, operation: suspend () -> T): RangeResponse<T> = try {
        RangeResponse.Success(operation())
    } catch (failure: RaftProposalNotLeaderException) {
        redirect(group)
    } catch (failure: RaftReadNotLeaderException) {
        redirect(group)
    } catch (failure: RaftReadLeadershipLostException) {
        redirect(group)
    }

    private suspend fun redirect(group: Group): RangeResponse<Nothing> {
        val metadata = group.metadata
        val route = RangeRoute(GroupHandle(metadata.rangeId.value), metadata.epoch)
        val leaderId = group.runtime.knownLeaderId()
        if (leaderId == null || leaderId == nodeId) return RangeResponse.LeaderUnavailable(route)
        return RedirectResponse(route, leaderId, peerResolver.resolve(leaderId))
    }

    private suspend fun <T> withRange(route: RangeRoute, operation: suspend (Group) -> T): T =
        withRange(route, allowFenced = false, operation)

    private suspend fun <T> withRange(
        route: RangeRoute,
        allowFenced: Boolean,
        operation: suspend (Group) -> T,
    ): T {
        val group = find(route)
        return group.clientLock.withLock {
            group.metadata.checkEpoch(route)
            val state = group.metadata.state
            if (state == RangeState.DELETED ||
                (!allowFenced && (group.frozen || state == RangeState.SPLITTING || state == RangeState.MERGING))
            ) {
                throw RangeUnavailableException(route.rangeId)
            }
            operation(group)
        }
    }

    private suspend fun find(route: RangeRoute): Group = registryLock.withLock {
        groups[route.rangeId] ?: run {
            tombstones[route.rangeId]?.checkEpoch(route)
            throw RangeUnavailableException(route.rangeId)
        }
    }

    private fun RangeMetadata.checkEpoch(route: RangeRoute) {
        if (epoch != route.epoch) throw StaleRangeEpochException(rangeId, route.epoch, epoch)
    }

    private fun RangeMetadata.requireKey(key: ByteArray) {
        require(keyRange.contains(key)) { "key is outside range ${rangeId.value}" }
    }

    private fun RangeMetadata.requireBounds(bounds: KeyRange) {
        val start = bounds.startInclusive
        val end = bounds.endExclusive
        val lower = keyRange.startInclusive
        val upper = keyRange.endExclusive
        require(lower == null || (start != null && KeyOrder.compare(lower, start) <= 0)) {
            "scan starts outside range ${rangeId.value}"
        }
        require(upper == null || (end != null && KeyOrder.compare(end, upper) <= 0)) {
            "scan ends outside range ${rangeId.value}"
        }
    }

    private class Group(var metadata: RangeMetadata, val runtime: RaftRuntime, forwarded: ForwardedKvProposal?) {
        val clientLock = Mutex()
        val rpcLock = Mutex()
        var retired = false // Protected by rpcLock.
        var frozen = false // Protected by clientLock and rpcLock.

        // forwardSink は起動後に差し替えられるため、呼び出し時点の値を読む
        val handler = RaftRpcHandler(runtime) { principal, request ->
            forwarded?.invoke(principal, request) ?: KvResponse.Unavailable("proposal forwarding is not enabled")
        }
    }
}
