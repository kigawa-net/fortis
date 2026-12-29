package net.kigawa.fortis.server

import java.nio.file.Files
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
import kotlinx.coroutines.withContext
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.JvmExclusiveFileOwner
import net.kigawa.fortis.raft.FileRaftPersistentStateStore
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.raft.MerkleKvStateMachine
import net.kigawa.fortis.raft.RaftStateMachine
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.KvService
import net.kigawa.fortis.raft.kv.MerkleSingleGroupKvService
import net.kigawa.fortis.raft.kv.MultiRangeKvService
import net.kigawa.fortis.raft.kv.NettyQuicKvServer
import net.kigawa.fortis.raft.kv.SingleGroupKvService
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RaftGroupManager
import net.kigawa.fortis.raft.sharding.RangeMetadata
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.node.CoroutineRaftTimer
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.node.RaftTimeoutEvent
import net.kigawa.fortis.raft.node.RaftTimer
import net.kigawa.fortis.raft.node.RandomizedRaftElectionTimeoutProvider
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.transport.RaftRpcChannel
import net.kigawa.fortis.raft.transport.RaftRpcHandler
import net.kigawa.fortis.raft.transport.RaftTransport
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.transport.netty.NettyQuicRaftRpcChannel
import net.kigawa.fortis.raft.transport.netty.NettyQuicRaftRpcServer
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsMaterial
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 単一ノードまたは複数ノードの Fortis KV サーバ（Raft + 公開 KV API）。
 *
 * [ServerConfig] から次の順に組み立てる。
 *
 * 1. レプリカディレクトリの writer ロックを取る（[JvmExclusiveFileOwner]）。取れるまで WAL / ログを開かない
 * 2. Raft ノードを構築する。`FORTIS_PEERS` が空なら単一 voter として即座にリーダーになり、
 *    空でなければピア RPC を待ち受けて選挙タイマでリーダーを選ぶ
 * 3. [NettyQuicKvServer] で KV API を待ち受け、[HealthEndpoint] で probe を出す
 *
 * 複数 Group へのルーティングは未対応（単一 Group 前提）。
 */
class FortisKvServer private constructor(
    private val config: ServerConfig,
    private val owner: JvmExclusiveFileOwner,
    private val runtime: RaftRuntime,
    val kvServer: NettyQuicKvServer,
    private val health: HealthEndpoint,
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
            withContext(NonCancellable) { saveSnapshotIfBehind() }
        }
    }

    /** KV API の実アドレス（ポート0指定時は割り当て後の値）。 */
    val kvAddress: RaftPeerAddress get() = kvServer.boundAddress

    /** probe の実ポート。 */
    val healthPort: Int get() = health.boundPort

    /** 現在リーダーなら true。単一ノードでは起動直後から true。 */
    val isLeader: Boolean get() = runtime.currentNode is LeaderNode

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
                        saveSnapshotIfBehind()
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
                                            runtime.stop()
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

    private suspend fun saveSnapshotIfBehind() {
        // フォロワーは readIndex を持たないので、リーダーのときだけ書き出す
        if (!isLeaderReady(runtime)) return
        val appliedIndex = runtime.readIndex(SNAPSHOT_TIMEOUT).index
        val compactedIndex = runtime.currentNode.log.snapshotMetadata()?.lastIncludedIndex ?: 0L
        if (appliedIndex > compactedIndex) {
            owner.verifyLockFileIdentity()
            runtime.saveMvccSnapshot()
        }
    }

    companion object {
        private val LOGGER = System.getLogger(FortisKvServer::class.java.name)
        private val SNAPSHOT_TIMEOUT: Duration = 5.seconds
        private val START_TIMEOUT: Duration = 10.seconds

        /**
         * サーバを起動する。[ServerConfig] の必須設定が欠けている場合は [IllegalArgumentException]。
         * 失敗した場合は取得済みのロックと起動済みの部品をすべて閉じてから例外を投げる。
         *
         * `FORTIS_PEERS` が空なら単一 voter として即座にリーダーになる。空でなければ
         * ピア RPC を待ち受け、選挙タイマでリーダーを選ぶ（起動直後はフォロワー）。
         */
        suspend fun start(config: ServerConfig): FortisKvServer {
            val owner = JvmExclusiveFileOwner.tryAcquire(Files.createDirectories(config.dataDir))
            val job = SupervisorJob()
            var peerChannel: NettyQuicRaftRpcChannel? = null
            var peerServer: NettyQuicRaftRpcServer? = null
            try {
                val directory = owner.dataDirectory
                val machine: RaftStateMachine = when (config.valueEngine) {
                    "merkle" -> MerkleKvStateMachine(KvEngine(MemoryKvRecordStore(), MemoryMerkleNodeStore()))
                    else -> StorageEngineStateMachine(MemoryMvccStorageEngine())
                }
                val restoreSnapshot: suspend (ByteArray) -> Unit = when (machine) {
                    is StorageEngineStateMachine -> { data -> machine.restoreSnapshot(data) }
                    is MerkleKvStateMachine -> { data -> machine.restoreSnapshot(data) }
                    else -> error("unsupported state machine: ${machine::class.simpleName}")
                }
                val installSnapshot: suspend (ByteArray) -> Unit = when (machine) {
                    is StorageEngineStateMachine -> { data -> machine.installSnapshot(data) }
                    is MerkleKvStateMachine -> { data -> machine.installSnapshot(data) }
                    else -> error("unsupported state machine: ${machine::class.simpleName}")
                }
                val log = FileRaftLog.open(Fs.getPath(directory.resolve("log").toString()).toFile())
                val state = FileRaftPersistentStateStore(Fs.getPath(directory.resolve("state").toString()).toFile())
                val snapshots = FileRaftSnapshotStore.open(
                    Fs.getPath(directory.resolve("snapshot").toString()).toFile(),
                )
                val tls = NettyRaftTlsMaterial.config(
                    certificatePath = config.tlsCertificatePath,
                    privateKeyPath = config.tlsPrivateKeyPath,
                    caPath = config.tlsCaPath,
                )
                val tlsConfig = NettyRaftTlsConfig(tls.identity, tls.trustedCertificates)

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
                ).build(snapshots, RaftSnapshotApplier { _, data -> restoreSnapshot(data) })

                peerChannel = if (config.peers.isEmpty()) {
                    null
                } else {
                    NettyQuicRaftRpcChannel(
                        { peerId ->
                            config.peers[peerId]?.let { (host, port) -> RaftPeerAddress(host, port) }
                                ?: error("unknown Raft peer: $peerId")
                        },
                        tlsConfig,
                        connectTimeout = config.raftConnectTimeout,
                        requestTimeout = config.raftRequestTimeout,
                    )
                }
                val transport: RaftTransport =
                    if (peerChannel == null) RpcRaftTransport(NoPeers) else RpcRaftTransport(peerChannel)
                val raftLogger = SystemRaftLogger.fromEnv()
                val runtime = RaftRuntime(
                    initialNode = node,
                    transport = transport,
                    snapshotStore = snapshots,
                    proposalCoroutineContext = Dispatchers.IO + job,
                    snapshotApplier = RaftSnapshotApplier { _, data -> installSnapshot(data) },
                    logger = raftLogger,
                )
                runtimeRef = runtime
                runtime.start()
                if (config.peers.isEmpty()) {
                    runtime.onElectionTimeout()
                    if (runtime.currentNode !is LeaderNode) {
                        // 単一 voter は即座に過半数に達するはず。達せなかったら設定か状態が壊れている。
                        error("single-node Fortis did not become leader (node ${config.nodeId})")
                    }
                } else {
                    peerServer = NettyQuicRaftRpcServer(
                        RaftPeerAddress(config.peerHost, config.peerPort),
                        RaftRpcHandler(runtime),
                        tlsConfig,
                    )
                    peerServer.start()
                }

                val baseService: KvService = when (machine) {
                    is StorageEngineStateMachine -> SingleGroupKvService(runtime, allowedPrincipals = config.allowedPrincipals)
                    is MerkleKvStateMachine -> MerkleSingleGroupKvService(runtime, allowedPrincipals = config.allowedPrincipals)
                    else -> error("unsupported state machine: ${machine::class.simpleName}")
                }
                // 現在の単一 Group サーバを既定レンジ "default" の 1 レンジ構成として登録し、
                // 公開 API の RangeScan を利用できるようにする（複数レンジ構成は別段階）。
                val service: KvService = if (machine is StorageEngineStateMachine) {
                    val metadata = RangeMetadata(KeyRange(DEFAULT_RANGE_ID, null, null))
                    val manager = RaftGroupManager(
                        config.nodeId,
                        RaftPeerResolver { error("single-range server has no peer resolver") },
                    )
                    manager.create(metadata, runtime)
                    val router = MultiRaftRouter.fromMetadata(listOf(metadata))
                    val rangeScanService = MultiRangeKvService(manager, router, config.allowedPrincipals)
                    object : KvService {
                        override suspend fun handle(principal: String, request: KvRequest): KvResponse =
                            if (request is KvRequest.RangeScan) {
                                rangeScanService.handle(principal, request)
                            } else {
                                baseService.handle(principal, request)
                            }
                    }
                } else {
                    baseService
                }
                val kvServer = NettyQuicKvServer(
                    RaftPeerAddress(config.kvHost, config.kvPort),
                    tls,
                    service,
                )
                kvServer.start()
                val health = HealthEndpoint(config.healthHost, config.healthPort) { isLeaderReady(runtime) }
                health.start()

                LOGGER.log(
                    System.Logger.Level.INFO,
                    "Fortis KV server listening on ${kvServer.boundAddress} " +
                        "(node ${config.nodeId}, health :${health.boundPort}, " +
                        "principals ${config.allowedPrincipals.size}, peers ${config.peers.size})",
                )
                return FortisKvServer(
                    config, owner, runtime, kvServer, health, peerServer, peerChannel,
                    job, config.snapshotInterval,
                )
            } catch (failure: Throwable) {
                runCatching {
                    withContext(NonCancellable) { job.cancelAndJoin() }
                }.onFailure(failure::addSuppressed)
                runCatching { peerServer?.stop() }.onFailure(failure::addSuppressed)
                runCatching { peerChannel?.close() }.onFailure(failure::addSuppressed)
                runCatching { owner.close() }.onFailure(failure::addSuppressed)
                throw failure
            }
        }

        private fun isLeaderReady(runtime: RaftRuntime): Boolean = runtime.currentNode is LeaderNode

        private const val DEFAULT_RANGE_ID = "default"

        /** 単一ノードなので peer RPC は使わない。 */
        private object NoPeers : RaftRpcChannel {
            override suspend fun request(peerId: String, frame: ByteArray): ByteArray =
                error("single-node Fortis has no Raft peers (peer $peerId)")
        }
    }
}
