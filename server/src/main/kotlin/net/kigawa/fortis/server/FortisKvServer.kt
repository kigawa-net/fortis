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
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.kv.NettyQuicKvServer
import net.kigawa.fortis.raft.kv.SingleGroupKvService
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.RaftSnapshotApplier
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftRpcChannel
import net.kigawa.fortis.raft.transport.RpcRaftTransport
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsMaterial
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * 単一ノードの Fortis KV サーバ（Raft + 公開 KV API）。
 *
 * [ServerConfig] から次の順に組み立てる。
 *
 * 1. レプリカディレクトリの writer ロックを取る（[JvmExclusiveFileOwner]）。取れるまで WAL / ログを開かない
 * 2. Raft ノードを単一 voter として構築し、リーダーになる
 * 3. [NettyQuicKvServer] で KV API を待ち受け、[HealthEndpoint] で probe を出す
 *
 * 複数 Group へのルーティングは未対応（単一 Group 前提）。クラスタは現状 1 ノードのみ。
 */
class FortisKvServer private constructor(
    private val config: ServerConfig,
    private val owner: JvmExclusiveFileOwner,
    private val runtime: RaftRuntime,
    val kvServer: NettyQuicKvServer,
    private val health: HealthEndpoint,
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

    /** 単一ノードなので、起動直後は必ずリーダー。 */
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

    private suspend fun saveSnapshotIfBehind() {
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
         */
        suspend fun start(config: ServerConfig): FortisKvServer {
            val owner = JvmExclusiveFileOwner.tryAcquire(Files.createDirectories(config.dataDir))
            val job = SupervisorJob()
            try {
                val directory = owner.dataDirectory
                val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
                val log = FileRaftLog.open(Fs.getPath(directory.resolve("log").toString()).toFile())
                val state = FileRaftPersistentStateStore(Fs.getPath(directory.resolve("state").toString()).toFile())
                val snapshots = FileRaftSnapshotStore.open(
                    Fs.getPath(directory.resolve("snapshot").toString()).toFile(),
                )
                val node = RaftNodeBuilder(
                    nodeId = config.nodeId,
                    peerIds = emptySet(),
                    persistentStateStore = state,
                    volatileState = RaftVolatileState(),
                    log = log,
                    stateMachine = machine,
                ).build(snapshots, RaftSnapshotApplier { _, data -> machine.restoreSnapshot(data) })

                val runtime = RaftRuntime(
                    node,
                    RpcRaftTransport(NoPeers),
                    snapshots,
                    proposalCoroutineContext = Dispatchers.IO + job,
                    snapshotApplier = RaftSnapshotApplier { _, data -> machine.installSnapshot(data) },
                )
                runtime.start()
                runtime.onElectionTimeout()
                if (runtime.currentNode !is LeaderNode) {
                    // 単一 voter は即座に過半数に達するはず。達せなかったら設定か状態が壊れている。
                    error("single-node Fortis did not become leader (node ${config.nodeId})")
                }

                val service = SingleGroupKvService(runtime, allowedPrincipals = config.allowedPrincipals)
                val tls = NettyRaftTlsMaterial.config(
                    certificatePath = config.tlsCertificatePath,
                    privateKeyPath = config.tlsPrivateKeyPath,
                    caPath = config.tlsCaPath,
                )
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
                        "principals ${config.allowedPrincipals.size})",
                )
                return FortisKvServer(
                    config, owner, runtime, kvServer, health, job, config.snapshotInterval,
                )
            } catch (failure: Throwable) {
                runCatching {
                    withContext(NonCancellable) { job.cancelAndJoin() }
                }.onFailure(failure::addSuppressed)
                runCatching { owner.close() }.onFailure(failure::addSuppressed)
                throw failure
            }
        }

        private fun isLeaderReady(runtime: RaftRuntime): Boolean = runtime.currentNode is LeaderNode

        /** 単一ノードなので peer RPC は使わない。 */
        private object NoPeers : RaftRpcChannel {
            override suspend fun request(peerId: String, frame: ByteArray): ByteArray =
                error("single-node Fortis has no Raft peers (peer $peerId)")
        }
    }
}
