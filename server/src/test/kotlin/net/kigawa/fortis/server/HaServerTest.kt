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
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * 3 ノードのクラスタを実 QUIC で起動し、選出・書き込み・リーダー交代・データ残存を検証する。
 */
class HaServerTest {
    private val nodeIds = listOf("ha-1", "ha-2", "ha-3")
    private val key = "recl/v1/t/ha/c/1".encodeToByteArray()
    private val value = "ha-payload".encodeToByteArray()

    @Test
    fun electsLeaderSurvivesLeaderLoss() = runBlocking {
        val directory = Files.createTempDirectory("fortis-ha-")
        val certificates = ServerTestCertificates.create()
        // ポート0ではピアの待ち受け先を事前に知らせられないので、空きポートを確保して使う
        val kvPorts = nodeIds.associateWith { freePort() }
        val peerPorts = nodeIds.associateWith { freePort() }
        try {
            withContext(Dispatchers.IO) {
                val servers = nodeIds.map { nodeId ->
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
                try {
                    val leaderId = withTimeout(30.seconds) { awaitLeader(servers) }
                    val followerIds = nodeIds.filter { it != leaderId }
                    assertEquals(2, followerIds.size)

                    val clients = servers.mapValues { (_, server) -> client(server, certificates) }
                    try {
                        // リーダーへの書き込み
                        val stored = assertIs<KvResponse.Stored>(
                            clients.getValue(leaderId).call(
                                leaderId,
                                KvRequest.Submit("ha-s1", batch()),
                            ),
                        )
                        assertNotNull(stored.receipt.logIndex)

                        // フォロワーへの書き込みは NOT_LEADER（ヒント付き）
                        val followerId = followerIds.first()
                        val rejected = assertIs<KvResponse.Error>(
                            clients.getValue(followerId).call(
                                followerId,
                                KvRequest.Submit("ha-s2", batch()),
                            ),
                        )
                        assertEquals(KvErrorCode.NOT_LEADER, rejected.code)
                        assertNotNull(rejected.leaderHint)

                        // リーダーを落としても、残り 2 ノードで新しいリーダーが選ばれる
                        clients.getValue(leaderId).close()
                        servers.getValue(leaderId).close()
                        val survivors = servers.filterKeys { it != leaderId }
                        val newLeaderId = withTimeout(30.seconds) { awaitLeader(survivors) }

                        // データは残っている
                        val read = assertIs<KvResponse.Value>(
                            clients.getValue(newLeaderId).call(
                                newLeaderId,
                                KvRequest.GetWithRevision("ha-g1", key),
                            ),
                        )
                        assertContentEquals(value, read.value)
                    } finally {
                        clients.values.forEach { runCatching { it.close() } }
                    }
                } finally {
                    servers.values.forEach { runCatching { it.close() } }
                }
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    private suspend fun awaitLeader(servers: Map<String, FortisKvServer>): String {
        while (true) {
            val leaders = servers.filterValues { it.isLeader }.keys.toList()
            if (leaders.size == 1) return leaders.single()
            delay(100.milliseconds)
        }
    }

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
        electionTimeoutMin = 150.milliseconds,
        electionTimeoutMax = 300.milliseconds,
        heartbeatInterval = 50.milliseconds,
    )

    private fun client(server: FortisKvServer, certificates: ServerTestCertificates): NettyQuicKvClient =
        NettyQuicKvClient(
            KvNodeResolver { server.kvAddress },
            NettyRaftTlsConfig(certificates.clientTls(PRINCIPAL), listOf(certificates.caCertificate)),
            connectTimeout = 5.seconds,
            requestTimeout = 10.seconds,
        )

    private fun batch(): KvConditionalBatch = KvConditionalBatch(
        conditions = emptyList(),
        mutations = listOf(KvMutation.Put(key, value)),
    )

    companion object {
        private const val PRINCIPAL = "ha-test"
    }
}
