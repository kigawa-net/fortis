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
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.fail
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
                    val leaderId = HaTestSupport.awaitSingleLeader(servers, ServerConfig.DEFAULT_RANGE_ID)
                    val followerIds = nodeIds.filter { it != leaderId }
                    assertEquals(2, followerIds.size)

                    val clients = servers.mapValues { (_, server) -> client(server, certificates) }
                    try {
                        // リーダーへの書き込み。負荷の高い CI では heartbeat が遅れてリーダーが
                        // 揺れることがあるため、確定結果（Stored）が得られるまで現在のリーダーを
                        // 取り直して同じ requestId で再送する（受付記録で冪等）。
                        val stored = withTimeout(HaTestSupport.AWAIT) {
                            var observed: KvResponse.Stored? = null
                            while (observed == null) {
                                val leaderNow = currentLeader(servers, leaderId)
                                observed = clients.getValue(leaderNow).call(
                                    leaderNow,
                                    KvRequest.Submit("ha-s1", batch()),
                                ) as? KvResponse.Stored
                                if (observed == null) delay(200.milliseconds)
                            }
                            observed
                        }
                        assertNotNull(stored.receipt.logIndex)

                        // フォロワーへの書き込みは、リーダーへ 1 ホップ転送されて確定する
                        // （Submit のフォロワー受付）。リーダーが揺れても Stored が得られるまで
                        // 現在のフォロワーを取り直して同じ requestId でリトライする。
                        val forwarded = withTimeout(HaTestSupport.AWAIT) {
                            var observed: KvResponse.Stored? = null
                            while (observed == null) {
                                val leaderNow = currentLeader(servers, leaderId)
                                val followerNow = nodeIds.first { it != leaderNow }
                                observed =
                                    clients.getValue(followerNow).call(
                                        followerNow,
                                        KvRequest.Submit("ha-s2", batch()),
                                    ) as? KvResponse.Stored
                                if (observed == null) delay(200.milliseconds)
                            }
                            observed
                        }
                        assertNotNull(forwarded.receipt.logIndex)

                        // 転送された書き込みもリーダーに適用されている（読み取りはリーダーで確認）
                        val forwardedRead = withTimeout(HaTestSupport.AWAIT) {
                            var observed: KvResponse.Value? = null
                            while (observed == null) {
                                val leaderNow = currentLeader(servers, leaderId)
                                observed = clients.getValue(leaderNow).call(
                                    leaderNow,
                                    KvRequest.GetWithRevision("ha-g2", key),
                                ) as? KvResponse.Value
                                if (observed == null) delay(200.milliseconds)
                            }
                            observed
                        }
                        assertContentEquals(value, forwardedRead.value)

                        // リーダーを落としても、残り 2 ノードで新しいリーダーが選ばれる
                        clients.getValue(leaderId).close()
                        servers.getValue(leaderId).close()
                        val survivors = servers.filterKeys { it != leaderId }
                        val newLeaderId = HaTestSupport.awaitSingleLeader(survivors, ServerConfig.DEFAULT_RANGE_ID)

                        // データは残っている。新リーダーへの経路が安定するまで Value を待つ
                        // （Absent はデータ喪失なのでリトライしない）。
                        val read = withTimeout(HaTestSupport.AWAIT) {
                            var observed: KvResponse.Value? = null
                            while (observed == null) {
                                val leaderNow = currentLeader(survivors, newLeaderId)
                                when (val response = clients.getValue(leaderNow).call(
                                    leaderNow,
                                    KvRequest.GetWithRevision("ha-g1", key),
                                )) {
                                    is KvResponse.Value -> observed = response
                                    is KvResponse.Absent -> fail("committed entry was lost after leader loss")
                                    else -> delay(200.milliseconds)
                                }
                            }
                            observed
                        }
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

    /** 現在リーダーFlagが立っているノードを返す。揺れで 0 / 複数のときは [fallback] を返す。 */
    private fun currentLeader(servers: Map<String, FortisKvServer>, fallback: String): String =
        servers.filterValues { it.isLeader }.keys.singleOrNull() ?: fallback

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
        // CI ランナーは負荷が高く coroutine タイマーも QUIC の接続・応答も大きく遅れる。
        // 短いタイムアウトのままだとピア RPC が全て失敗して選挙が決まらないため、余裕のある値にする。
        raftConnectTimeout = 15.seconds,
        raftRequestTimeout = 15.seconds,
        // 選挙タイマが遅れると選挙が連鎖してリーダーが安定しないため、これも余裕を見る。
        electionTimeoutMin = 1.seconds,
        electionTimeoutMax = 2.seconds,
        heartbeatInterval = 200.milliseconds,
    )

    private fun client(server: FortisKvServer, certificates: ServerTestCertificates): NettyQuicKvClient =
        NettyQuicKvClient(
            KvNodeResolver { server.kvAddress },
            NettyRaftTlsConfig(certificates.clientTls(PRINCIPAL), listOf(certificates.caCertificate)),
            connectTimeout = 10.seconds,
            requestTimeout = 20.seconds,
        )

    private fun batch(): KvConditionalBatch = KvConditionalBatch(
        conditions = emptyList(),
        mutations = listOf(KvMutation.Put(key, value)),
    )

    companion object {
        private const val PRINCIPAL = "ha-test"
    }
}
