package net.kigawa.fortis.server

import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withContext
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.toJvmPath
import net.kigawa.fortis.io.fs.JvmExclusiveFileOwner
import net.kigawa.fortis.io.fs.verifyDirectorySyncSupport
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.raft.FileRaftPersistentStateStore
import net.kigawa.fortis.raft.MerkleKvStateMachine
import net.kigawa.fortis.raft.RaftStateMachine
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.kv.ForwardingKvService
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.KvService
import net.kigawa.fortis.raft.kv.MerkleSingleGroupKvService
import net.kigawa.fortis.raft.kv.MultiGroupKvService
import net.kigawa.fortis.raft.kv.MultiRangeKvService
import net.kigawa.fortis.raft.kv.NettyQuicKvServer
import net.kigawa.fortis.raft.kv.SingleGroupKvService
import net.kigawa.fortis.raft.candidate.CandidateNode
import net.kigawa.fortis.raft.follower.FollowerNode
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.logging.LogLevel
import net.kigawa.fortis.raft.logging.RaftLogger
import net.kigawa.fortis.raft.metrics.FortisMetrics
import net.kigawa.fortis.raft.metrics.NoOpMetrics
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.node.CoroutineRaftTimer
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.node.RaftTimeoutEvent
import net.kigawa.fortis.raft.node.RaftTimer
import net.kigawa.fortis.raft.node.RandomizedRaftElectionTimeoutProvider
import net.kigawa.fortis.raft.runtime.RaftProposalLeadershipLostException
import net.kigawa.fortis.raft.runtime.RaftProposalNotLeaderException
import net.kigawa.fortis.raft.runtime.RaftProposalStoppedException
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RaftGroupManager
import net.kigawa.fortis.raft.sharding.RaftStorageNamespace
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.transport.RaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftRpcHandler
import net.kigawa.fortis.raft.transport.RaftTransportException
import net.kigawa.fortis.raft.transport.codec.GroupRaftRpcMessage
import net.kigawa.fortis.raft.transport.codec.RaftRpcCodec
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.transport.netty.NettyQuicRaftRpcChannel
import net.kigawa.fortis.raft.transport.netty.NettyQuicRaftRpcServer
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsMaterial
import net.kigawa.fortis.raft.txn.KvTransactionCoordinator
import net.kigawa.fortis.raft.txn.ParticipantProposalOutcome
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore
import net.kigawa.fortis.storage.engine.mvcc.FileMvccStorageEngine
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 単一ノードまたは複数ノードの Fortis KV サーバ（Raft + 公開 KV API）。
 *
 * [ServerConfig] から次の順に組み立てる。
 *
 * 1. レプリカディレクトリの writer ロックを取る（[JvmExclusiveFileOwner]）。取れるまで WAL / ログを開かない
 * 2. [ServerConfig.ranges] のレンジごとに Raft Group を構築する。`FORTIS_PEERS` が空なら各 Group は
 *    単一 voter として即座にリーダーになり、空でなければピア RPC を共有チャネルで待ち受けて選挙タイマで選ぶ
 * 3. [NettyQuicKvServer] で KV API を待ち受け、[HealthEndpoint] で probe と `GET /metrics` を出す
 *
 * 複数レンジでは、単一キーの操作と単一レンジに収まる batch / prefix scan をキーで各 Group へ振り分け、
 * レンジを跨ぐ `Submit` は `INVALID_ARGUMENT` で拒否する（[MultiGroupKvService]）。跨レンジの
 * `SubmitTxn` はトランザクション・ジャーナル Group（[TXN_JOURNAL_RANGE_ID]）の 2PC で確定する
 * （docs/kv-transaction-protocol.md）。`RangeScan` は [MultiRangeKvService] が全レンジを横断して処理する。
 *
 * 単一レンジ `default` の構成では、永続ファイルの配置（`log` / `state` / `snapshot`）とピア RPC の
 * 形式（単一 Group）を従来どおりに保ち、既存の配置と互換にする。
 */
class FortisKvServer private constructor(
    private val config: ServerConfig,
    private val owner: JvmExclusiveFileOwner,
    private val groups: Map<String, RaftRuntime>,
    private val transactionJournal: RaftRuntime?,
    private val durableEngines: List<FileMvccStorageEngine>,
    val kvServer: NettyQuicKvServer,
    private val health: HealthEndpoint,
    private val metrics: ServerMetrics,
    private val peerServer: NettyQuicRaftRpcServer?,
    private val peerChannel: NettyQuicRaftRpcChannel?,
    private val job: Job,
    private val snapshotEvery: Duration,
) : AutoCloseable {
    private var closed = false
    private val snapshotLoop = CoroutineScope(Dispatchers.IO + job).launch {
        while (isActive) {
            delay(snapshotEvery)
            // スナップショットの書き出しは開始したら完了まで待つ（クローズとの競合を避ける）
            withContext(NonCancellable) {
                maintainedRuntimes().forEach { runtime ->
                    collectMvccGarbage(runtime)
                    saveSnapshotIfBehind(runtime)
                }
            }
        }
    }

    /** スナップショットと MVCC GC の対象。データレンジに加え、複数レンジ構成のジャーナル Group も含む。 */
    private fun maintainedRuntimes(): List<RaftRuntime> =
        transactionJournal?.let { groups.values.toList() + it } ?: groups.values.toList()

    /** KV API の実アドレス（ポート0指定時は割り当て後の値）。 */
    val kvAddress: RaftPeerAddress get() = kvServer.boundAddress

    /** probe の実ポート。 */
    val healthPort: Int get() = health.boundPort

    /** 起動しているレンジ ID（設定順）。 */
    val rangeIds: List<String> get() = groups.keys.toList()

    /** 全レンジでリーダーなら true。単一ノードでは起動直後から true。停止後は false。 */
    val isLeader: Boolean get() = !closed && groups.values.all { it.currentNode is LeaderNode }

    /** 指定レンジでリーダーなら true。停止後は false。 */
    fun isLeader(rangeId: String): Boolean = !closed && groups.getValue(rangeId).currentNode is LeaderNode

    /** テスト用: トランザクション・ジャーナルでリーダーなら true。ジャーナルが無い構成では false。 */
    internal fun isJournalLeader(): Boolean = !closed && transactionJournal?.currentNode is LeaderNode

    /**
     * テスト用: 指定レンジ（[TXN_JOURNAL_RANGE_ID] ならトランザクション・ジャーナル）の
     * リーダーを [targetNodeId] へ移す。対象の投票者が追いついている必要がある。
     */
    internal suspend fun transferLeadership(rangeId: String, targetNodeId: String) {
        val runtime = if (rangeId == TXN_JOURNAL_RANGE_ID) transactionJournal else groups[rangeId]
        requireNotNull(runtime) { "unknown range: $rangeId" }.transferLeadership(targetNodeId)
    }

    /**
     * テストのタイムアウト診断用に、指定レンジの Raft 進行状態を 1 行で返す。
     * 状態ロックを取らずに読むため、厳密なスナップショットではない。
     */
    internal suspend fun rangeDiagnostics(rangeId: String): String {
        val runtime = groups[rangeId] ?: return "$rangeId:missing"
        val node = runtime.currentNode
        val role = when (node) {
            is LeaderNode -> "leader"
            is CandidateNode -> "candidate"
            is FollowerNode -> "follower"
            else -> "other"
        }
        val persistent = node.persistentState
        val volatile = node.volatileState
        val lastIndex = node.log.lastIndex()
        return "$rangeId:role=$role,term=${persistent.currentTerm}," +
            "votedFor=${persistent.votedFor ?: "-"}," +
            "commit=${volatile.commitIndex},applied=${volatile.lastApplied}," +
            "lastLog=$lastIndex,lastLogTerm=${node.log.termAt(lastIndex) ?: 0}"
    }

    /**
     * `GET /metrics` と同じ本文（Prometheus text 形式）。
     * [ServerConfig.metricsEnabled] が false のときも HTTP には出さないが、ここからは取得できる。
     */
    suspend fun renderMetrics(): String = renderMetricsOf(metrics, config, groups.keys, ::isLeader, isLeaderReady(groups))

    @Synchronized
    override fun close() {
        if (closed) return
        closed = true
        runBlocking {
            withContext(NonCancellable) {
                try {
                    snapshotLoop.cancelAndJoin()
                } finally {
                    try {
                        maintainedRuntimes().forEach { saveSnapshotIfBehind(it) }
                    } finally {
                        try {
                            kvServer.stop()
                        } finally {
                            try {
                                peerServer?.stop()
                            } finally {
                                try {
                                    peerChannel?.close()
                                } finally {
                                    try {
                                        health.close()
                                    } finally {
                                        try {
                                            try {
                                                groups.values.reversed().forEach { it.stop() }
                                            } finally {
                                                transactionJournal?.stop()
                                            }
                                            durableEngines.forEach { it.close() }
                                        } finally {
                                            job.cancelAndJoin()
                                            owner.close()
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    private suspend fun saveSnapshotIfBehind(runtime: RaftRuntime) {
        // フォロワーは readIndex を持たないので、リーダーのときだけ書き出す
        if (runtime.currentNode !is LeaderNode) return
        val appliedIndex = runtime.readIndex(SNAPSHOT_TIMEOUT).index
        val compactedIndex = runtime.currentNode.log.snapshotMetadata()?.lastIncludedIndex ?: 0L
        if (appliedIndex > compactedIndex) {
            owner.verifyLockFileIdentity()
            runtime.saveMvccSnapshot()
        }
    }

    /**
     * リーダーなら、最後のスナップショット以降に適用があるときに MVCC GC の境界をログで複製する。
     * 境界は `latest - [ServerConfig.mvccGcRetainRevisions]` を基本とし、active transaction が
     * 保持する読み取り版は [RaftRuntime.gcFloorGuard]（[KvTransactionCoordinator.minActiveReadRevision]）
     * で下限を下げる。スナップショットと同じ間隔で、スナップショットより前に呼ぶ。
     */
    private suspend fun collectMvccGarbage(runtime: RaftRuntime) {
        if (!ServerConfig.isMvcc(config.valueEngine)) return
        if (config.mvccGcRetainRevisions < 0) return
        if (runtime.currentNode !is LeaderNode) return
        val appliedIndex = runtime.readIndex(SNAPSHOT_TIMEOUT).index
        val compactedIndex = runtime.currentNode.log.snapshotMetadata()?.lastIncludedIndex ?: 0L
        // 新しい適用が無ければ GC する版も無い（GC 提案自体が新しい適用になるため、ここで止める）
        if (appliedIndex <= compactedIndex) return
        try {
            runtime.proposeCollectGarbage(config.mvccGcRetainRevisions)
        } catch (_: TimeoutCancellationException) {
            // 確定できなかった。次の周期で再試行する
        } catch (_: RaftProposalNotLeaderException) {
            // リーダー交代。次の周期で新しいリーダーが行う
        } catch (_: RaftProposalLeadershipLostException) {
            // 同上
        } catch (_: RaftProposalStoppedException) {
            // 停止中
        }
    }

    companion object {
        private val LOGGER = System.getLogger(FortisKvServer::class.java.name)
        private val SNAPSHOT_TIMEOUT: Duration = 5.seconds

        /** 跨レンジ `SubmitTxn` の確定を直列化するトランザクション・ジャーナル Group のレンジ ID。 */
        const val TXN_JOURNAL_RANGE_ID = "kv-transaction-journal"

        /**
         * サーバを起動する。[ServerConfig] の必須設定が欠けている場合は [IllegalArgumentException]。
         * 失敗した場合は取得済みのロックと起動済みの部品をすべて閉じてから例外を投げる。
         *
         * `FORTIS_PEERS` が空なら各 Group は単一 voter として即座にリーダーになる。空でなければ
         * ピア RPC を待ち受け、選挙タイマでリーダーを選ぶ（起動直後はフォロワー）。
         */
        suspend fun start(config: ServerConfig): FortisKvServer {
            val owner = JvmExclusiveFileOwner.tryAcquire(Files.createDirectories(config.dataDir))
            // ディレクトリ flush に非対応の環境では、WAL / ログを開く前に起動を拒否する（fail closed）
            Fs.getPath(owner.dataDirectory.toString()).toFile().verifyDirectorySyncSupport()
            val job = SupervisorJob()
            var peerChannel: NettyQuicRaftRpcChannel? = null
            var peerServer: NettyQuicRaftRpcServer? = null
            val started = mutableListOf<RaftRuntime>()
            val durableEngines = mutableListOf<FileMvccStorageEngine>()
            try {
                val directory = owner.dataDirectory
                val ranges = config.ranges
                val legacyLayout = ranges.size == 1 && ranges.single().rangeId == ServerConfig.DEFAULT_RANGE_ID
                val tls = NettyRaftTlsMaterial.config(
                    certificatePath = config.tlsCertificatePath,
                    privateKeyPath = config.tlsPrivateKeyPath,
                    caPath = config.tlsCaPath,
                )
                val tlsConfig = NettyRaftTlsConfig(tls.identity, tls.trustedCertificates)
                val raftLogger = SystemRaftLogger.fromEnv()
                val serverMetrics = ServerMetrics(config.nodeId)
                val peerAddress: (String) -> RaftPeerAddress = { peerId ->
                    val (host, port) = config.peers[peerId] ?: error("unknown Raft peer: $peerId")
                    RaftPeerAddress(host, port)
                }
                val manager = RaftGroupManager(config.nodeId, RaftPeerResolver(peerAddress))

                peerChannel = if (config.peers.isEmpty()) {
                    null
                } else {
                    NettyQuicRaftRpcChannel(
                        RaftPeerResolver(peerAddress),
                        tlsConfig,
                        connectTimeout = config.raftConnectTimeout,
                        requestTimeout = config.raftRequestTimeout,
                    )
                }
                val groups = linkedMapOf<String, RaftRuntime>()
                val services = linkedMapOf<String, KvService>()
                for (range in ranges) {
                    val files = storageFiles(directory, config.nodeId, range.rangeId, legacyLayout)
                    val machine = newStateMachine(config.valueEngine, files, durableEngines)
                    // ランタイム（提案・ReadIndex・タームなど）と applier（適用件数）で同じ集計先を共有する
                    val runtime = startGroup(
                        config = config,
                        files = files,
                        keyRange = range,
                        legacyLayout = legacyLayout,
                        machine = machine,
                        job = job,
                        peerChannel = peerChannel,
                        raftLogger = raftLogger,
                        metrics = serverMetrics.register(range.rangeId),
                        started = started,
                        manager = manager,
                    )
                    groups[range.rangeId] = runtime
                    services[range.rangeId] = singleGroupService(machine, runtime, config.allowedPrincipals)
                }

                // 複数レンジの MVCC 系構成では、跨レンジ SubmitTxn 用のトランザクション・ジャーナル Group を起動する
                var transactionJournal: RaftRuntime? = null
                if (ranges.size > 1 && ServerConfig.isMvcc(config.valueEngine)) {
                    val journalRange = KeyRange(TXN_JOURNAL_RANGE_ID, null, null)
                    val journalFiles = storageFiles(directory, config.nodeId, journalRange.rangeId, legacyLayout = false)
                    transactionJournal = startGroup(
                        config = config,
                        files = journalFiles,
                        keyRange = journalRange,
                        legacyLayout = false,
                        machine = newStateMachine(config.valueEngine, journalFiles, durableEngines),
                        job = job,
                        peerChannel = peerChannel,
                        raftLogger = raftLogger,
                        metrics = null,
                        started = started,
                        manager = manager,
                    )
                }

                // ピア RPC サーバは転送の受け口（served）を組み立てた後に起動する
                val router = MultiRaftRouter.fromMetadata(ranges.map { RangeMetadata(it) })
                val rangeScan: KvService = if (ServerConfig.isMvcc(config.valueEngine)) {
                    MultiRangeKvService(manager, router, config.allowedPrincipals)
                } else {
                    // Merkle エンジンは RangeScan を提供しない。認証と allow-list は他の操作と同じ順で先に検証する
                    KvService { principal, _ ->
                        if (principal.isEmpty()) {
                            KvResponse.Error(KvErrorCode.UNAUTHENTICATED, "client certificate carries no principal")
                        } else if (principal !in config.allowedPrincipals) {
                            KvResponse.Error(KvErrorCode.PERMISSION_DENIED, "principal is not allowed")
                        } else {
                            KvResponse.Unsupported("range scan requires the mvcc value engine")
                        }
                    }
                }
                val baseServices = services.values.toList()
                val service: KvService = if (ranges.size == 1) {
                    // 単一 Group のサーバを既定レンジとして登録し、RangeScan だけ複数レンジ用のサービスへ回す。
                    val base = baseServices.single()
                    KvService { principal, request ->
                        if (request is KvRequest.RangeScan) rangeScan.handle(principal, request) else base.handle(principal, request)
                    }
                } else {
                    // 跨レンジ SubmitTxn はトランザクション・ジャーナルの 2PC で確定する（docs/kv-transaction-protocol.md）
                    val forwardParticipant: (suspend (String, String, ConditionalBatchRequest) -> ParticipantProposalOutcome)? =
                        if (peerChannel == null) {
                            null
                        } else {
                            val channel = peerChannel
                            suspend fun forward(
                                nodeId: String,
                                rangeId: String,
                                request: ConditionalBatchRequest,
                            ): ParticipantProposalOutcome = try {
                                // 参加者提案は対象レンジのグループ付きピア RPC で 1 ホップ転送する
                                RpcRaftTransport.forGroup(rangeId, channel)
                                    .forwardParticipantProposal(nodeId, config.nodeId, request)
                            } catch (cause: TimeoutCancellationException) {
                                ParticipantProposalOutcome.OutcomeUnknown
                            } catch (cause: CancellationException) {
                                throw cause
                            } catch (cause: Exception) {
                                ParticipantProposalOutcome.OutcomeUnknown
                            }
                            ::forward
                        }
                    val transactions = transactionJournal?.let { journal ->
                        KvTransactionCoordinator(
                            router,
                            groups.toMap(),
                            journal,
                            metrics = serverMetrics.transactionMetrics,
                            forwardParticipant = forwardParticipant,
                        )
                    }
                    if (transactions != null) {
                        // active transaction の読み取り版は GC 境界の下限にする（docs/mvcc-contract.md）
                        for ((rangeId, runtime) in groups) {
                            runtime.gcFloorGuard = { transactions.minActiveReadRevision(rangeId) }
                        }
                    }
                    // 提案転送（docs/kv-transaction-protocol.md 5 節）: フォロワーはジャーナルの
                    // リーダーへ SubmitTxn を 1 ホップで転送する。転送先がさらに転送することはない
                    val forwardSubmitTxn: (suspend (String, String, KvRequest.SubmitTxn) -> KvResponse)? =
                        if (peerChannel == null) {
                            null
                        } else {
                            val channel = peerChannel
                            suspend fun forward(nodeId: String, principal: String, request: KvRequest.SubmitTxn): KvResponse {
                                if (nodeId == config.nodeId) {
                                    return KvResponse.Error(KvErrorCode.NOT_LEADER, "journal leader hint points to this node")
                                }
                                try {
                                    // 転送はグループ付きピア RPC の型付きメソッドで行う
                                    val transport = RpcRaftTransport.forGroup(TXN_JOURNAL_RANGE_ID, channel)
                                    return transport.forwardProposal(nodeId, config.nodeId, principal, request)
                                } catch (cause: TimeoutCancellationException) {
                                    // 転送先で処理が進んだか分からないため、結果不明として同じ要求の再送に任せる
                                    return KvResponse.OutcomeUnknown
                                } catch (cause: CancellationException) {
                                    throw cause
                                } catch (cause: Exception) {
                                    return KvResponse.OutcomeUnknown
                                }
                            }
                            ::forward
                        }
                    MultiGroupKvService(router, services, rangeScan, config.allowedPrincipals, transactions, forwardSubmitTxn)
                    // 転送を受けたノードは、自分の KV サービスとして処理する（served は下で差し替える）
                }
                // フォロワーに届いた単一レンジの Submit は、応答のリーダーヒントが指すノードへ
                // 1 ホップ転送する（docs/kv-transaction-protocol.md 5 節 案 2）
                val forwardSubmit: (suspend (String, String, KvRequest.Submit) -> KvResponse)? =
                    if (peerChannel == null) {
                        null
                    } else {
                        val channel = peerChannel
                        suspend fun forward(nodeId: String, principal: String, request: KvRequest.Submit): KvResponse {
                            if (nodeId == config.nodeId) {
                                return KvResponse.Error(KvErrorCode.NOT_LEADER, "range leader hint points to this node")
                            }
                            val transport = if (legacyLayout) {
                                RpcRaftTransport(channel)
                            } else {
                                // 複数レンジでは、キーの担当レンジのグループ付きピア RPC で送る
                                val rangeId = if (ranges.size == 1) {
                                    ranges.single().rangeId
                                } else {
                                    val key = request.batch.conditions.firstOrNull()?.key
                                        ?: request.batch.mutations.first().key
                                    router.rangeIdOf(key)
                                }
                                RpcRaftTransport.forGroup(rangeId, channel)
                            }
                            return try {
                                transport.forwardProposal(nodeId, config.nodeId, principal, request)
                            } catch (cause: TimeoutCancellationException) {
                                // 転送先で処理が進んだか分からないため、結果不明として同じ要求の再送に任せる
                                KvResponse.OutcomeUnknown
                            } catch (cause: CancellationException) {
                                throw cause
                            } catch (cause: Exception) {
                                KvResponse.OutcomeUnknown
                            }
                        }
                        ::forward
                    }
                val forwarding = ForwardingKvService(service, config.nodeId, forwardSubmit)
                // KV API の要求数を種別と応答の型で数えてから処理へ回す。
                // 転送された要求（handleForwarded）も同じ集計対象なので、1 ホップ制限を保持する
                val counted: KvService = object : KvService {
                    override suspend fun handle(principal: String, request: KvRequest): KvResponse {
                        val began = System.nanoTime()
                        val response = forwarding.handle(principal, request)
                        serverMetrics.countRequest(request, response, System.nanoTime() - began)
                        return response
                    }

                    override suspend fun handleForwarded(principal: String, request: KvRequest): KvResponse {
                        val began = System.nanoTime()
                        val response = forwarding.handleForwarded(principal, request)
                        serverMetrics.countRequest(request, response, System.nanoTime() - began)
                        return response
                    }
                }
                // 要求単位の構造化ログは FORTIS_REQUEST_LOG=true のときだけ。Raft ログとは別の
                // ロガー名と水位にして、FORTIS_RAFT_LOG の既定（WARN 以上）に握りつぶされないようにする
                val served: KvService = if (config.requestLogEnabled) {
                    RequestLoggingKvService(counted, SystemRaftLogger("net.kigawa.fortis.kv", LogLevel.INFO))
                } else {
                    counted
                }
                // フォロワーから転送された提案は、このノードの KV サービス（メトリクス・要求ログ込み）で
                // handleForwarded として処理する。転送済みの要求が再転送されないよう 1 ホップ制限を効かせる
                suspend fun handleForwarded(principal: String, request: KvRequest): KvResponse = try {
                    served.handleForwarded(principal, request)
                } catch (cause: IllegalArgumentException) {
                    KvResponse.Error(KvErrorCode.INVALID_ARGUMENT, cause.message ?: "invalid forwarded request")
                } catch (cause: CancellationException) {
                    throw cause
                } catch (cause: Exception) {
                    KvResponse.Error(KvErrorCode.INTERNAL, cause.message ?: "forwarded request failed")
                }
                if (!legacyLayout) {
                    manager.forwardSink = ::handleForwarded
                }
                if (peerChannel != null) {
                    peerServer = if (legacyLayout) {
                        NettyQuicRaftRpcServer(
                            RaftPeerAddress(config.peerHost, config.peerPort),
                            RaftRpcHandler(groups.getValue(ServerConfig.DEFAULT_RANGE_ID), ::handleForwarded),
                            tlsConfig,
                        )
                    } else {
                        NettyQuicRaftRpcServer.forGroups(
                            RaftPeerAddress(config.peerHost, config.peerPort),
                            manager,
                            tlsConfig,
                        )
                    }
                    peerServer.start()
                }
                val kvServer = NettyQuicKvServer(
                    RaftPeerAddress(config.kvHost, config.kvPort),
                    tls,
                    served,
                )
                kvServer.start()
                val metricsProvider = if (config.metricsEnabled) {
                    // probe のスレッドから呼ばれるので、ここでだけ同期待ちする
                    {
                        runBlocking {
                            renderMetricsOf(
                                serverMetrics, config, groups.keys,
                                leader = { rangeId -> groups.getValue(rangeId).currentNode is LeaderNode },
                                ready = isLeaderReady(groups),
                            )
                        }
                    }
                } else {
                    null
                }
                val health = HealthEndpoint(config.healthHost, config.healthPort, { isLeaderReady(groups) }, metricsProvider)
                health.start()

                LOGGER.log(
                    System.Logger.Level.INFO,
                    "Fortis KV server listening on ${kvServer.boundAddress} " +
                        "(node ${config.nodeId}, health :${health.boundPort}, ranges ${groups.keys}, " +
                        "metrics ${if (health.servesMetrics) "on" else "off"}, " +
                        "principals ${config.allowedPrincipals.size}, peers ${config.peers.size})",
                )
                return FortisKvServer(
                    config, owner, groups, transactionJournal, durableEngines, kvServer, health, serverMetrics,
                    peerServer, peerChannel, job, config.snapshotInterval,
                )
            } catch (failure: Throwable) {
                runCatching {
                    withContext(NonCancellable) { started.asReversed().forEach { it.stop() } }
                }.onFailure(failure::addSuppressed)
                runCatching {
                    withContext(NonCancellable) { durableEngines.forEach { it.close() } }
                }.onFailure(failure::addSuppressed)
                runCatching {
                    withContext(NonCancellable) { job.cancelAndJoin() }
                }.onFailure(failure::addSuppressed)
                runCatching { peerServer?.stop() }.onFailure(failure::addSuppressed)
                runCatching { peerChannel?.close() }.onFailure(failure::addSuppressed)
                runCatching { owner.close() }.onFailure(failure::addSuppressed)
                throw failure
            }
        }

        private fun isLeaderReady(groups: Map<String, RaftRuntime>): Boolean =
            groups.values.all { it.currentNode is LeaderNode }

        /** `/metrics` の本文。起動中は [FortisKvServer] の生成前に、停止後は HTTP が閉じた後にしか呼ばれない。 */
        private suspend fun renderMetricsOf(
            metrics: ServerMetrics,
            config: ServerConfig,
            rangeIds: Collection<String>,
            leader: (String) -> Boolean,
            ready: Boolean,
        ): String = metrics.render(
            leader,
            ready,
            info = mapOf(
                "ranges" to rangeIds.joinToString(","),
                "value_engine" to config.valueEngine,
                "peers" to config.peers.size.toString(),
            ),
        )

        /**
         * 1 個の Raft Group（データレンジまたはトランザクション・ジャーナル）を組み立てて
         * [RaftGroupManager] に登録する。単一 voter 構成では即座にリーダー選出まで進める。
         */
        private suspend fun startGroup(
            config: ServerConfig,
            files: GroupFiles,
            keyRange: KeyRange,
            legacyLayout: Boolean,
            machine: RaftStateMachine,
            job: Job,
            peerChannel: NettyQuicRaftRpcChannel?,
            raftLogger: RaftLogger,
            metrics: FortisMetrics?,
            started: MutableList<RaftRuntime>,
            manager: RaftGroupManager,
        ): RaftRuntime {
            val rangeId = keyRange.rangeId
            val log = FileRaftLog.open(files.log, metrics = metrics)
            val state = FileRaftPersistentStateStore(files.state)
            val snapshots = FileRaftSnapshotStore.open(files.snapshot)
            var runtimeRef: RaftRuntime? = null
            val timer = if (config.peers.isEmpty()) {
                RaftTimer.None
            } else {
                CoroutineRaftTimer(
                    CoroutineScope(job + Dispatchers.Default),
                    RandomizedRaftElectionTimeoutProvider(
                        config.electionTimeoutMin,
                        config.electionTimeoutMax,
                    ),
                    config.heartbeatInterval,
                ) { event ->
                    val runtime = runtimeRef ?: return@CoroutineRaftTimer
                    when (event) {
                        RaftTimeoutEvent.Election -> runtime.onElectionTimeout()
                        RaftTimeoutEvent.Heartbeat -> runtime.onHeartbeatTimeout()
                    }
                }
            }
            val node = RaftNodeBuilder(
                nodeId = config.nodeId,
                peerIds = config.peers.keys,
                persistentStateStore = state,
                volatileState = RaftVolatileState(),
                log = log,
                stateMachine = machine,
                timer = timer,
            ).withMetrics(metrics).build(snapshots, RaftSnapshotApplier { _, data -> restore(machine, data) })
            val transport: RaftTransport = when {
                peerChannel == null -> RpcRaftTransport(NoPeers)
                legacyLayout -> RpcRaftTransport(peerChannel)
                else -> RpcRaftTransport.forGroup(rangeId, peerChannel)
            }
            val runtime = RaftRuntime(
                initialNode = node,
                transport = transport,
                snapshotStore = snapshots,
                proposalCoroutineContext = Dispatchers.IO + job,
                snapshotApplier = RaftSnapshotApplier { _, data -> install(machine, data) },
                logger = raftLogger,
                metrics = metrics ?: NoOpMetrics,
            )
            runtimeRef = runtime
            started += runtime
            manager.create(RangeMetadata(keyRange), runtime)
            if (config.peers.isEmpty()) {
                runtime.onElectionTimeout()
                if (runtime.currentNode !is LeaderNode) {
                    // 単一 voter は即座に過半数に達するはず。達せなかったら設定か状態が壊れている。
                    error("single-node Fortis did not become leader (node ${config.nodeId}, range $rangeId)")
                }
            }
            return runtime
        }

        private suspend fun newStateMachine(
            valueEngine: String,
            files: GroupFiles,
            durableEngines: MutableList<FileMvccStorageEngine>,
        ): RaftStateMachine = when (valueEngine) {
            ServerConfig.VALUE_ENGINE_MERKLE ->
                MerkleKvStateMachine(KvEngine(MemoryKvRecordStore(), MemoryMerkleNodeStore()))
            ServerConfig.VALUE_ENGINE_MVCC_DISK -> {
                // 永続 MVCC エンジンのファイルはレンジの永続ディレクトリの mvcc/ に置く
                files.mvccBase.path.toJvmPath().parent?.let { Files.createDirectories(it) }
                val engine = FileMvccStorageEngine.open(files.mvccBase, files.mvccTail)
                durableEngines += engine
                StorageEngineStateMachine(engine)
            }
            else -> StorageEngineStateMachine(MemoryMvccStorageEngine())
        }

        private fun singleGroupService(machine: RaftStateMachine, runtime: RaftRuntime, allowedPrincipals: Set<String>): KvService =
            when (machine) {
                is StorageEngineStateMachine -> SingleGroupKvService(runtime, allowedPrincipals = allowedPrincipals)
                is MerkleKvStateMachine -> MerkleSingleGroupKvService(runtime, allowedPrincipals = allowedPrincipals)
                else -> error("unsupported state machine: ${machine::class.simpleName}")
            }

        private suspend fun restore(machine: RaftStateMachine, data: ByteArray) {
            when (machine) {
                is StorageEngineStateMachine -> machine.restoreSnapshot(data)
                is MerkleKvStateMachine -> machine.restoreSnapshot(data)
                else -> error("unsupported state machine: ${machine::class.simpleName}")
            }
        }

        private suspend fun install(machine: RaftStateMachine, data: ByteArray) {
            when (machine) {
                is StorageEngineStateMachine -> machine.installSnapshot(data)
                is MerkleKvStateMachine -> machine.installSnapshot(data)
                else -> error("unsupported state machine: ${machine::class.simpleName}")
            }
        }

        /**
         * レンジの永続ファイル配置。既定の単一レンジは従来の `log` / `state` / `snapshot` を使い、
         * 複数レンジでは `nodes/{nodeId}/ranges/{rangeId}/` の下に置く。親ディレクトリはここで作る。
         * 永続 MVCC の `mvcc/base` / `mvcc/tail` はレンジのディレクトリの `mvcc/` に置き、
         * ディレクトリはエンジンを開くときに作る（mvcc / merkle では作らない）。
         */
        private fun storageFiles(directory: Path, nodeId: String, rangeId: String, legacyLayout: Boolean): GroupFiles {
            val files = if (legacyLayout) {
                val mvccDirectory = directory.resolve("mvcc")
                GroupFiles(
                    Fs.getPath(directory.resolve("log").toString()).toFile(),
                    Fs.getPath(directory.resolve("state").toString()).toFile(),
                    Fs.getPath(directory.resolve("snapshot").toString()).toFile(),
                    Fs.getPath(mvccDirectory.resolve("base").toString()).toFile(),
                    Fs.getPath(mvccDirectory.resolve("tail").toString()).toFile(),
                )
            } else {
                val namespace = RaftStorageNamespace(Fs.getPath(directory.toString()), nodeId).range(rangeId)
                GroupFiles(
                    namespace.log,
                    namespace.state,
                    namespace.snapshot,
                    namespace.mvccBase,
                    namespace.mvccTail,
                )
            }
            for (file in listOf(files.log, files.state, files.snapshot)) {
                file.path.toJvmPath().parent?.let { Files.createDirectories(it) }
            }
            return files
        }

        /** 単一ノードなので peer RPC は使わない。 */
        private object NoPeers : RaftRpcChannel {
            override suspend fun request(peerId: String, frame: ByteArray): ByteArray =
                error("single-node Fortis has no Raft peers (peer $peerId)")
        }

        private data class GroupFiles(
            val log: FortisFile,
            val state: FortisFile,
            val snapshot: FortisFile,
            val mvccBase: FortisFile,
            val mvccTail: FortisFile,
        )
    }
}
