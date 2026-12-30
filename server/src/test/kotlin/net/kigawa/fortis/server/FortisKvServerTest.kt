package net.kigawa.fortis.server

import java.net.HttpURLConnection
import java.net.URI
import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * 設定 → 起動 → mTLS QUIC で書き込み/読み取り → 再起動で残存、までを実ネットワークで検証する。
 */
class FortisKvServerTest {
    private val key = "recl/v1/t/tenant-a/c/1".encodeToByteArray()
    private val value = "payload".encodeToByteArray()

    @Test
    fun servesWritesReadsAndSurvivesRestart() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        try {
            // 1 回目: 書き込む
            val first = start(directory, ca, cert, privateKey)
            val client = client(first, certificates)
            try {
                val stored = assertIs<KvResponse.Stored>(
                    client.call(NODE_ID, KvRequest.Submit("s1", batch())),
                )
                val read = assertIs<KvResponse.Value>(
                    client.call(NODE_ID, KvRequest.GetWithRevision("g1", key)),
                )
                assertContentEquals(value, read.value)
                assertEquals(stored.receipt.logIndex, read.revision)
                assertEquals(200, status(first.healthPort, "/health"))
                assertEquals(200, status(first.healthPort, "/ready"))
            } finally {
                client.close()
            }
            first.close()

            // 2 回目: 同じディレクトリで起動し直して残存を確認する
            val second = start(directory, ca, cert, privateKey)
            val reopened = client(second, certificates)
            try {
                val read = assertIs<KvResponse.Value>(
                    reopened.call(NODE_ID, KvRequest.GetWithRevision("g2", key)),
                )
                assertContentEquals(value, read.value)
            } finally {
                reopened.close()
            }
            second.close()
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun secondWriterOnTheSameDirectoryIsRefused() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val holding = start(directory, ca, cert, privateKey)
        try {
            val failure = assertFailsWith<java.io.IOException> { start(directory, ca, cert, privateKey) }
            assertTrue(
                failure.message.orEmpty().contains("owns replica directory"),
                failure.message,
            )
        } finally {
            holding.close()
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun allowListRejectsUnknownPrincipals() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val server = start(directory, ca, cert, privateKey, principals = "allowed")
        val client = NettyQuicKvClient(
            KvNodeResolver { server.kvAddress },
            NettyRaftTlsConfig(certificates.clientTls("intruder"), listOf(certificates.caCertificate)),
            connectTimeout = 5.seconds,
            requestTimeout = 5.seconds,
        )
        try {
            val error = assertIs<KvResponse.Error>(
                client.call(NODE_ID, KvRequest.GetWithRevision("g1", key)),
            )
            assertEquals(KvErrorCode.PERMISSION_DENIED, error.code)
        } finally {
            client.close()
            server.close()
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun rangeScanIsAvailableOverPublicApi() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val server = start(directory, ca, cert, privateKey)
        val client = client(server, certificates)
        try {
            val secondKey = "recl/v1/t/tenant-a/c/2".encodeToByteArray()
            val batch = KvConditionalBatch(
                conditions = emptyList(),
                mutations = listOf(
                    KvMutation.Put(key, value),
                    KvMutation.Put(secondKey, "payload2".encodeToByteArray()),
                ),
            )
            assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.Submit("s1", batch)))

            val first = assertIs<KvResponse.RangeScanPage>(
                client.call(
                    NODE_ID,
                    KvRequest.RangeScan("r1", null, null, byteArrayOf(), null, null, 1),
                ),
            )
            assertEquals(1, first.entries.size)
            assertEquals("default", first.entries.single().rangeId)
            assertContentEquals(key, first.entries.single().key)
            val cursor = assertNotNull(first.nextCursor)

            val second = assertIs<KvResponse.RangeScanPage>(
                client.call(
                    NODE_ID,
                    KvRequest.RangeScan("r2", null, null, byteArrayOf(), null, cursor, 1),
                ),
            )
            assertEquals(1, second.entries.size)
            assertContentEquals(secondKey, second.entries.single().key)
            assertEquals(null, second.nextCursor)
        } finally {
            client.close()
            server.close()
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun twoRangesRouteKeysByRangeAndRestoreBothOnRestart() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val ranges = listOf(
            KeyRange("left", null, byteArrayOf(0x80.toByte())),
            KeyRange("right", byteArrayOf(0x80.toByte()), null),
        )
        val leftKey = "recl/v1/t/tenant-a/c/1".encodeToByteArray()
        val rightKey = byteArrayOf(0x80.toByte()) + "tenant-b/c/1".encodeToByteArray()
        val server = start(directory, ca, cert, privateKey, ranges = ranges)
        val client = client(server, certificates)
        try {
            assertEquals(listOf("left", "right"), server.rangeIds)
            assertTrue(server.isLeader("left") && server.isLeader("right"))

            // キーは担当レンジの Group へ振り分けられる
            assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.Submit("s1", put(leftKey, "left"))))
            assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.Submit("s2", put(rightKey, "right"))))
            val left = assertIs<KvResponse.Value>(client.call(NODE_ID, KvRequest.GetWithRevision("g1", leftKey)))
            assertContentEquals("left".encodeToByteArray(), left.value)
            val right = assertIs<KvResponse.Value>(client.call(NODE_ID, KvRequest.GetWithRevision("g2", rightKey)))
            assertContentEquals("right".encodeToByteArray(), right.value)
            assertIs<KvResponse.Absent>(client.call(NODE_ID, KvRequest.GetWithRevision("g3", byteArrayOf(0x80.toByte()))))

            // レンジを跨ぐ batch と、範囲を特定できない空 prefix の Scan は拒否される
            val cross = assertIs<KvResponse.Error>(
                client.call(NODE_ID, KvRequest.Submit("s3", KvConditionalBatch(emptyList(), listOf(KvMutation.Put(leftKey, value), KvMutation.Put(rightKey, value))))),
            )
            assertEquals(KvErrorCode.INVALID_ARGUMENT, cross.code)
            val scan = assertIs<KvResponse.Error>(client.call(NODE_ID, KvRequest.Scan("q1", byteArrayOf(), 0L, null, 10)))
            assertEquals(KvErrorCode.INVALID_ARGUMENT, scan.code)
            // 単一レンジに収まる prefix の Scan はそのレンジで処理される
            val leftScan = assertIs<KvResponse.ScanPage>(client.call(NODE_ID, KvRequest.Scan("q2", "recl/".encodeToByteArray(), 0L, null, 10)))
            assertEquals(listOf(leftKey.toList()), leftScan.entries.map { it.key.toList() })

            // RangeScan は両レンジをキー順に横断する
            val page = assertIs<KvResponse.RangeScanPage>(
                client.call(NODE_ID, KvRequest.RangeScan("r1", null, null, byteArrayOf(), null, null, 10)),
            )
            assertEquals(listOf("left", "right"), page.entries.map { it.rangeId })
            assertEquals(listOf(leftKey.toList(), rightKey.toList()), page.entries.map { it.key.toList() })
            assertEquals(setOf("left", "right"), page.revisions.keys)

            // 永続ファイルはレンジごとの名前空間に置かれる
            // dataDir は正規化（シンボリックリンク解決）後に使われるため、実パスで確認する
            val rangesDirectory = directory.resolve("data").toRealPath().resolve("nodes").resolve(NODE_ID).resolve("ranges")
            for (rangeId in listOf("left", "right")) {
                assertTrue(Files.isDirectory(rangesDirectory.resolve(rangeId)), "missing directory for $rangeId")
            }
        } finally {
            client.close()
            server.close()
        }
        try {
            // 再起動しても両レンジのデータが残る
            val restarted = start(directory, ca, cert, privateKey, ranges = ranges)
            val clientAfterRestart = client(restarted, certificates)
            try {
                val left = assertIs<KvResponse.Value>(clientAfterRestart.call(NODE_ID, KvRequest.GetWithRevision("g4", leftKey)))
                assertContentEquals("left".encodeToByteArray(), left.value)
                val right = assertIs<KvResponse.Value>(clientAfterRestart.call(NODE_ID, KvRequest.GetWithRevision("g5", rightKey)))
                assertContentEquals("right".encodeToByteArray(), right.value)
            } finally {
                clientAfterRestart.close()
                restarted.close()
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    private suspend fun start(
        directory: Path,
        ca: Path,
        cert: Path,
        privateKey: Path,
        principals: String = "recl",
        ranges: List<KeyRange> = listOf(KeyRange(ServerConfig.DEFAULT_RANGE_ID, null, null)),
    ): FortisKvServer = withContext(Dispatchers.IO) {
        FortisKvServer.start(serverConfig(directory, ca, cert, privateKey, principals, ranges))
    }

    private fun put(key: ByteArray, value: String) = KvConditionalBatch(
        conditions = emptyList(),
        mutations = listOf(KvMutation.Put(key, value.encodeToByteArray())),
    )

    private fun serverConfig(
        directory: Path,
        ca: Path,
        cert: Path,
        privateKey: Path,
        principals: String,
        ranges: List<KeyRange> = listOf(KeyRange(ServerConfig.DEFAULT_RANGE_ID, null, null)),
    ) = ServerConfig(
        dataDir = directory.resolve("data"),
        nodeId = NODE_ID,
        kvHost = "127.0.0.1",
        // ポート0で競合を避ける
        kvPort = 0,
        healthHost = "127.0.0.1",
        healthPort = 0,
        tlsCertificatePath = cert.toString(),
        tlsPrivateKeyPath = privateKey.toString(),
        tlsCaPath = ca.toString(),
        allowedPrincipals = principals.split(',').map { it.trim() }.toSet(),
        snapshotInterval = 60.seconds,
        peers = emptyMap(),
        peerHost = "127.0.0.1",
        peerPort = 0,
        raftConnectTimeout = 5.seconds,
        raftRequestTimeout = 5.seconds,
        electionTimeoutMin = 150.milliseconds,
        electionTimeoutMax = 300.milliseconds,
        heartbeatInterval = 50.milliseconds,
        ranges = ranges,
    )

    private fun client(server: FortisKvServer, certificates: ServerTestCertificates): NettyQuicKvClient =
        NettyQuicKvClient(
            KvNodeResolver { server.kvAddress },
            NettyRaftTlsConfig(certificates.clientTls("recl"), listOf(certificates.caCertificate)),
            connectTimeout = 5.seconds,
            requestTimeout = 5.seconds,
        )

    private fun batch(): KvConditionalBatch = KvConditionalBatch(
        conditions = emptyList(),
        mutations = listOf(KvMutation.Put(key, value)),
    )

    private fun status(port: Int, path: String): Int {
        val connection = URI("http://127.0.0.1:$port$path").toURL().openConnection() as HttpURLConnection
        return try {
            connection.connectTimeout = 5_000
            connection.readTimeout = 5_000
            connection.responseCode
        } finally {
            connection.disconnect()
        }
    }

    companion object {
        private const val NODE_ID = "kv-server"
    }
}
