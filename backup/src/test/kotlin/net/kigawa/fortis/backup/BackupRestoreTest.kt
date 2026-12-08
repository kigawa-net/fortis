package net.kigawa.fortis.backup

import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.server.FortisKvServer
import net.kigawa.fortis.server.ServerConfig

/**
 * バックアップ → 別ディレクトリのサーバへリストア → 値が一致すること、を実 QUIC で検証する。
 */
class BackupRestoreTest {
    private val keys = listOf("backup-test/a", "backup-test/b", "backup-test/c")
    private val values = listOf("v-a".encodeToByteArray(), "v-b".encodeToByteArray(), "v-c".encodeToByteArray())

    @Test
    fun backupAndRestoreRoundTrip() = runBlocking {
        val directory = Files.createTempDirectory("fortis-backup-test-")
        val certificates = BackupTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val (clientCa, clientCert, clientKey) = certificates.writeClientMaterial(directory.toFile(), "backup")
        try {
            withContext(Dispatchers.IO) {
                val server = FortisKvServer.start(
                    serverConfig(directory.resolve("src").toString(), ca, cert, privateKey, "backup"),
                )
                val client = testClient(server, certificates)
                try {
                    // 種データを書く（3 キーを 1 batch で）
                    val stored = assertIs<KvResponse.Stored>(
                        client.call(
                            NODE_ID,
                            KvRequest.Submit(
                                "seed-1",
                                KvConditionalBatch(
                                    emptyList(),
                                    keys.mapIndexed { i, k -> KvMutation.Put(k.encodeToByteArray(), values[i]) },
                                ),
                            ),
                        ),
                    )
                    check(stored.receipt.logIndex > 0)
                } finally {
                    client.close()
                }
                server.close()

                // バックアップを取る（サーバは再起動 …データディレクトリは同じ）
                val backupFile = directory.resolve("dump.jsonl")
                val backupConfig = BackupConfig(
                    nodes = mapOf(NODE_ID to ("127.0.0.1" to 0)),
                    nodeId = NODE_ID,
                    tlsCertificatePath = clientCert,
                    tlsPrivateKeyPath = clientKey,
                    tlsCaPath = clientCa,
                    prefix = ByteArray(0),
                    pageSize = 100,
                    outputPath = backupFile,
                    inputPath = null,
                    connectTimeout = 5.seconds,
                    requestTimeout = 10.seconds,
                )
                // バックアップは起動中のサーバ相手に行う
                val server2 = FortisKvServer.start(
                    serverConfig(directory.resolve("src").toString(), ca, cert, privateKey, "backup"),
                )
                val patched = backupConfig.copy(
                    nodes = mapOf(NODE_ID to ("127.0.0.1" to server2.kvAddress.port)),
                )
                try {
                    val summary = BackupRunner.run(patched)
                    assertEquals(3, summary.keys)
                    val dump = readBackup(backupFile)
                    assertEquals(3, dump.entries.size)
                    val byKey = dump.entries.associate { it.key.fromBase64().toString(Charsets.UTF_8) to it }
                    for (i in keys.indices) {
                        val entry = byKey[keys[i]] ?: error("missing key ${keys[i]}")
                        assertContentEquals(values[i], entry.value.fromBase64())
                    }
                } finally {
                    server2.close()
                }

                // 別ディレクトリの空サーバへリストア
                val server3 = FortisKvServer.start(
                    serverConfig(directory.resolve("dst").toString(), ca, cert, privateKey, "backup"),
                )
                val restoreConfig = patched.copy(
                    nodes = mapOf(NODE_ID to ("127.0.0.1" to server3.kvAddress.port)),
                    outputPath = null,
                    inputPath = backupFile,
                )
                try {
                    val summary = RestoreRunner.run(restoreConfig)
                    assertEquals(3, summary.keys)
                    assertEquals(3, summary.verified)
                } finally {
                    server3.close()
                }
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    private fun serverConfig(
        dataDir: String,
        ca: String,
        cert: String,
        privateKey: String,
        principal: String,
    ) = ServerConfig(
        dataDir = java.nio.file.Path.of(dataDir),
        nodeId = NODE_ID,
        kvHost = "127.0.0.1",
        kvPort = 0,
        healthHost = "127.0.0.1",
        healthPort = 0,
        tlsCertificatePath = cert,
        tlsPrivateKeyPath = privateKey,
        tlsCaPath = ca,
        allowedPrincipals = setOf(principal),
        snapshotInterval = 60.seconds,
        peers = emptyMap(),
        peerHost = "127.0.0.1",
        peerPort = 0,
        raftConnectTimeout = 5.seconds,
        raftRequestTimeout = 10.seconds,
        electionTimeoutMin = 150.milliseconds,
        electionTimeoutMax = 300.milliseconds,
        heartbeatInterval = 50.milliseconds,
    )

    private fun testClient(server: FortisKvServer, certificates: BackupTestCertificates): NettyQuicKvClient =
        NettyQuicKvClient(
            KvNodeResolver { server.kvAddress },
            NettyRaftTlsConfig(certificates.clientTls("backup"), listOf(certificates.caCertificate)),
            connectTimeout = 5.seconds,
            requestTimeout = 10.seconds,
        )

    companion object {
        private const val NODE_ID = "backup-node"
    }
}
