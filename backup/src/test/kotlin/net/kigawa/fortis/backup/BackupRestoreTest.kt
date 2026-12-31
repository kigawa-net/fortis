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
import net.kigawa.fortis.raft.sharding.KeyRange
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

    /**
     * 複数レンジ構成のサーバで、レンジを跨ぐキーをバックアップして別サーバへリストアする。
     * 復元の batch はレンジを跨げないので、CLI が batch をレンジごとに分割する経路も検証する。
     */
    @Test
    fun backupAndRestoreAcrossRanges() = runBlocking {
        val directory = Files.createTempDirectory("fortis-backup-ranges-")
        val certificates = BackupTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val (clientCa, clientCert, clientKey) = certificates.writeClientMaterial(directory.toFile(), "backup")
        // 境界は 0x80。左レンジに通常のキー、右レンジに 0x80 から始まるキーを置く
        val ranges = listOf(
            KeyRange("left", null, byteArrayOf(0x80.toByte())),
            KeyRange("right", byteArrayOf(0x80.toByte()), null),
        )
        val leftKeys = listOf("backup-test/a", "backup-test/b")
        val rightKeys = listOf("/backup-test/a", "/backup-test/b")
        val rightKeyBytes = rightKeys.map { byteArrayOf(0x80.toByte()) + it.encodeToByteArray() }
        val leftValues = listOf("v-left-a", "v-left-b").map { it.encodeToByteArray() }
        val rightValues = listOf("v-right-a", "v-right-b").map { it.encodeToByteArray() }
        try {
            withContext(Dispatchers.IO) {
                val source = FortisKvServer.start(
                    serverConfig(directory.resolve("src").toString(), ca, cert, privateKey, "backup", ranges),
                )
                val client = testClient(source, certificates)
                try {
                    // レンジを跨ぐ Submit は拒否されるので、レンジごとに書く
                    assertIs<KvResponse.Stored>(
                        client.call(
                            NODE_ID,
                            KvRequest.Submit(
                                "seed-left",
                                KvConditionalBatch(
                                    emptyList(),
                                    leftKeys.mapIndexed { i, k -> KvMutation.Put(k.encodeToByteArray(), leftValues[i]) },
                                ),
                            ),
                        ),
                    )
                    assertIs<KvResponse.Stored>(
                        client.call(
                            NODE_ID,
                            KvRequest.Submit(
                                "seed-right",
                                KvConditionalBatch(
                                    emptyList(),
                                    rightKeys.mapIndexed { i, k -> KvMutation.Put(rightKeyBytes[i], rightValues[i]) },
                                ),
                            ),
                        ),
                    )
                } finally {
                    client.close()
                }
                source.close()

                val backupFile = directory.resolve("dump-ranges.jsonl")
                val baseConfig = BackupConfig(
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
                val running = FortisKvServer.start(
                    serverConfig(directory.resolve("src").toString(), ca, cert, privateKey, "backup", ranges),
                )
                val backupConfig = baseConfig.copy(nodes = mapOf(NODE_ID to ("127.0.0.1" to running.kvAddress.port)))
                try {
                    val summary = BackupRunner.run(backupConfig)
                    assertEquals(4, summary.keys)
                    assertEquals(listOf("left", "right"), summary.ranges.sorted())
                    val dump = readBackup(backupFile)
                    // レンジごとの固定版がヘッダに記録され、revision はその最大値
                    assertEquals(setOf("left", "right"), dump.header.revisions.keys)
                    check(dump.header.revisions.values.all { it >= 2 })
                    assertEquals(dump.header.revisions.values.max(), dump.header.revision)
                    val entries = dump.entries
                    for (i in leftKeys.indices) {
                        val left = entries.first { it.key.fromBase64().contentEquals(leftKeys[i].encodeToByteArray()) }
                        assertContentEquals(leftValues[i], left.value.fromBase64())
                        val right = entries.first { it.key.fromBase64().contentEquals(rightKeyBytes[i]) }
                        assertContentEquals(rightValues[i], right.value.fromBase64())
                    }
                } finally {
                    running.close()
                }

                // 同じレンジ構成の空サーバへリストア。跨ぎの batch はレンジごとに分割される
                val destination = FortisKvServer.start(
                    serverConfig(directory.resolve("dst").toString(), ca, cert, privateKey, "backup", ranges),
                )
                val restoreConfig = backupConfig.copy(
                    nodes = mapOf(NODE_ID to ("127.0.0.1" to destination.kvAddress.port)),
                    outputPath = null,
                    inputPath = backupFile,
                )
                try {
                    val summary = RestoreRunner.run(restoreConfig)
                    assertEquals(4, summary.keys)
                    assertEquals(2, summary.batches)
                    assertEquals(4, summary.verified)
                } finally {
                    destination.close()
                }
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun backupWithScanModeMatchesRangeScanOnSingleRangeServer() = runBlocking {
        val directory = Files.createTempDirectory("fortis-backup-scan-")
        val certificates = BackupTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val (clientCa, clientCert, clientKey) = certificates.writeClientMaterial(directory.toFile(), "backup")
        try {
            withContext(Dispatchers.IO) {
                val server = FortisKvServer.start(
                    serverConfig(directory.resolve("src").toString(), ca, cert, privateKey, "backup"),
                )
                val client = testClient(server, certificates)
                val config = BackupConfig(
                    nodes = mapOf(NODE_ID to ("127.0.0.1" to server.kvAddress.port)),
                    nodeId = NODE_ID,
                    tlsCertificatePath = clientCert,
                    tlsPrivateKeyPath = clientKey,
                    tlsCaPath = clientCa,
                    prefix = ByteArray(0),
                    pageSize = 100,
                    outputPath = directory.resolve("dump-scan.jsonl"),
                    inputPath = null,
                    connectTimeout = 5.seconds,
                    requestTimeout = 10.seconds,
                )
                val dumpPath = checkNotNull(config.outputPath)
                try {
                    assertIs<KvResponse.Stored>(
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
                    // RangeScan を持たない旧サーバを想定して、Scan モードを直接呼ぶ
                    val summary = BackupRunner.dumpWithinRange(client, config, dumpPath, "test")
                    assertEquals(3, summary.keys)
                    assertEquals(emptyList(), summary.ranges)
                } finally {
                    client.close()
                    server.close()
                }
                val dump = readBackup(dumpPath)
                assertEquals(3, dump.entries.size)
                // 単一レンジの Scan ではレンジ別の固定版を記録しない（旧 CLI との互換）
                assertEquals(emptyMap(), dump.header.revisions)
                for (i in keys.indices) {
                    val entry = dump.entries.first { it.key.fromBase64().contentEquals(keys[i].encodeToByteArray()) }
                    assertContentEquals(values[i], entry.value.fromBase64())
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
        ranges: List<KeyRange> = listOf(KeyRange(ServerConfig.DEFAULT_RANGE_ID, null, null)),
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
        ranges = ranges,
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
