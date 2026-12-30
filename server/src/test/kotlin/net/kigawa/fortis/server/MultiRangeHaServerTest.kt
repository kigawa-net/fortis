package net.kigawa.fortis.server

import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * 3 ノード × 2 レンジのクラスタを実 QUIC で起動し、レンジごとの選出・書き込み・リダイレクト・
 * リーダー喪失からの復旧を検証する。ピア RPC は共有 QUIC サーバ上でグループ多重化される。
 */
class MultiRangeHaServerTest {
    private val nodeIds = listOf("ha-1", "ha-2", "ha-3")
    private val ranges = listOf(
        KeyRange("left", null, byteArrayOf(0x80.toByte())),
        KeyRange("right", byteArrayOf(0x80.toByte()), null),
    )
    private val leftKey = "recl/v1/t/ha/c/1".encodeToByteArray()
    private val rightKey = byteArrayOf(0x80.toByte()) + "ha/c/1".encodeToByteArray()
    private val value = "ha-payload".encodeToByteArray()

    @Test
    fun eachRangeElectsItsOwnLeaderAndSurvivesLeaderLoss() = runBlocking<Unit> {
        val directory = Files.createTempDirectory("fortis-ha-ranges-")
        val certificates = ServerTestCertificates.create()
        val kvPorts = nodeIds.associateWith { freePort() }
        val peerPorts = nodeIds.associateWith { freePort() }
        try {
            val servers = withContext(Dispatchers.IO) {
                nodeIds.map { nodeId ->
                    async {
                        nodeId to FortisKvServer.start(
                            certificates.writeServerMaterial(
                                directory.resolve(nodeId).toFile().also { it.mkdirs() },
                                nodeId,
                            ).let { (ca, cert, privateKey) ->
                                serverConfig(
                                    directory.resolve("$nodeId-data"),
                                    nodeId,
                                    ca,
                                    cert,
                                    privateKey,
                                    kvPorts.getValue(nodeId),
                                    peerPorts.getValue(nodeId),
                                    nodeIds.filter { it != nodeId }
                                        .associateWith { "127.0.0.1" to peerPorts.getValue(it) },
                                )
                            },
                        )
                    }
                }.awaitAll().toMap()
            }
            try {
                // レンジごとに独立してリーダーが選出される
                val leftLeader = withTimeout(90.seconds) { awaitLeader(servers, "left") }
                val rightLeader = withTimeout(90.seconds) { awaitLeader(servers, "right") }

                val clients = servers.mapValues { (_, server) -> client(server, certificates) }
                try {
                    val storedLeft = submitViaLeader(servers, clients, "left", "ha-l1", leftKey)
                    assertNotNull(storedLeft.receipt.logIndex)
                    val storedRight = submitViaLeader(servers, clients, "right", "ha-r1", rightKey)
                    assertNotNull(storedRight.receipt.logIndex)

                    // リーダーでないノードへの書き込みは NOT_LEADER（ヒント付き）。レンジごとに判定される
                    val rejected = withTimeout(90.seconds) {
                        var observed: KvResponse.Error? = null
                        while (observed == null || observed.code != KvErrorCode.NOT_LEADER || observed.leaderHint == null) {
                            val leaderNow = currentLeader(servers, "left") ?: leftLeader
                            val followerNow = nodeIds.first { it != leaderNow }
                            observed = submit(clients.getValue(followerNow), followerNow, "ha-l2", leftKey) as? KvResponse.Error
                            if (observed == null || observed.code != KvErrorCode.NOT_LEADER || observed.leaderHint == null) {
                                delay(200.milliseconds)
                                observed = null
                            }
                        }
                        assertNotNull(observed.leaderHint)
                        observed
                    }
                    assertEquals(KvErrorCode.NOT_LEADER, rejected.code)

                    // 左レンジのリーダーを落としても、残り 2 ノードで新しいリーダーが選ばれデータは残る
                    val leaderToDrop = currentLeader(servers, "left") ?: leftLeader
                    clients.getValue(leaderToDrop).close()
                    servers.getValue(leaderToDrop).close()
                    val survivors = servers.filterKeys { it != leaderToDrop }
                    withTimeout(90.seconds) { awaitLeader(survivors, "left") }
                    val read = readViaLeader(survivors, clients, "left", "ha-g1", leftKey)
                    assertContentEquals(value, read.value)

                    // 影響を受けていない右レンジは読み書きを続けられる
                    assertContentEquals(value, readViaLeader(survivors, clients, "right", "ha-g2", rightKey).value)
                    submitViaLeader(survivors, clients, "right", "ha-r2", rightKey)
                } finally {
                    clients.values.forEach { runCatching { it.close() } }
                }
            } finally {
                servers.values.forEach { runCatching { it.close() } }
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    /** 現在のレンジのリーダーへ、確定するまで同じ requestId で再送する（受付記録で冪等）。 */
    private suspend fun submitViaLeader(
        servers: Map<String, FortisKvServer>,
        clients: Map<String, NettyQuicKvClient>,
        rangeId: String,
        requestId: String,
        key: ByteArray,
    ): KvResponse.Stored = withTimeout(90.seconds) {
        var stored: KvResponse.Stored? = null
        while (stored == null) {
            val leader = currentLeader(servers, rangeId)
            if (leader != null) {
                stored = submit(clients.getValue(leader), leader, requestId, key) as? KvResponse.Stored
            }
            if (stored == null) delay(200.milliseconds)
        }
        stored
    }

    /** 現在のレンジのリーダーから、値が読めるまで再試行する。 */
    private suspend fun readViaLeader(
        servers: Map<String, FortisKvServer>,
        clients: Map<String, NettyQuicKvClient>,
        rangeId: String,
        requestId: String,
        key: ByteArray,
    ): KvResponse.Value = withTimeout(90.seconds) {
        var value: KvResponse.Value? = null
        while (value == null) {
            val leader = currentLeader(servers, rangeId)
            if (leader != null) {
                value = clients[leader]?.call(leader, KvRequest.GetWithRevision(requestId, key)) as? KvResponse.Value
            }
            if (value == null) delay(200.milliseconds)
        }
        value
    }

    private suspend fun submit(client: NettyQuicKvClient, nodeId: String, requestId: String, key: ByteArray): KvResponse =
        client.call(nodeId, KvRequest.Submit(requestId, KvConditionalBatch(emptyList(), listOf(KvMutation.Put(key, value)))))

    private suspend fun awaitLeader(servers: Map<String, FortisKvServer>, rangeId: String): String {
        while (true) {
            val leader = currentLeader(servers, rangeId)
            if (leader != null) return leader
            delay(100.milliseconds)
        }
    }

    /** そのレンジでリーダーが 1 台だけ立っているときのノード ID。0 / 複数のときは null。 */
    private fun currentLeader(servers: Map<String, FortisKvServer>, rangeId: String): String? =
        servers.filterValues { runCatching { it.isLeader(rangeId) }.getOrDefault(false) }.keys.singleOrNull()

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    private fun serverConfig(
        directory: Path,
        nodeId: String,
        ca: Path,
        cert: Path,
        privateKey: Path,
        kvPort: Int,
        peerPort: Int,
        peers: Map<String, Pair<String, Int>>,
    ) = ServerConfig(
        dataDir = directory,
        nodeId = nodeId,
        kvHost = "127.0.0.1",
        kvPort = kvPort,
        healthHost = "127.0.0.1",
        healthPort = 0,
        tlsCertificatePath = cert.toString(),
        tlsPrivateKeyPath = privateKey.toString(),
        tlsCaPath = ca.toString(),
        allowedPrincipals = setOf(PRINCIPAL),
        snapshotInterval = 60.seconds,
        peers = peers,
        peerHost = "127.0.0.1",
        peerPort = peerPort,
        raftConnectTimeout = 5.seconds,
        raftRequestTimeout = 5.seconds,
        // CI ランナーは負荷が高く coroutine タイマーが大きく遅れるため余裕を持たせる
        electionTimeoutMin = 1.seconds,
        electionTimeoutMax = 2.seconds,
        heartbeatInterval = 200.milliseconds,
        ranges = ranges,
    )

    private fun client(server: FortisKvServer, certificates: ServerTestCertificates): NettyQuicKvClient =
        NettyQuicKvClient(
            KvNodeResolver { server.kvAddress },
            NettyRaftTlsConfig(certificates.clientTls(PRINCIPAL), listOf(certificates.caCertificate)),
            connectTimeout = 5.seconds,
            requestTimeout = 10.seconds,
        )

    companion object {
        private const val PRINCIPAL = "ha-ranges-test"
    }
}
