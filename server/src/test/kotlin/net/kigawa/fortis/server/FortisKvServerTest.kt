package net.kigawa.fortis.server

import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvOutcome
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertFalse
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration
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
                val diagnostics = first.rangeDiagnostics(first.rangeIds.single())
                assertTrue(diagnostics.contains("role=leader"), diagnostics)
                assertTrue(diagnostics.contains("term="), diagnostics)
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
    fun mvccDiskPersistsValuesAndSurvivesRestart() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        try {
            val first = start(directory, ca, cert, privateKey, valueEngine = ServerConfig.VALUE_ENGINE_MVCC_DISK)
            val client = client(first, certificates)
            try {
                assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.Submit("s1", batch())))
                val read = assertIs<KvResponse.Value>(
                    client.call(NODE_ID, KvRequest.GetWithRevision("g1", key)),
                )
                assertContentEquals(value, read.value)
            } finally {
                client.close()
            }
            first.close()

            // 永続 MVCC エンジンは単一レンジのデータディレクトリの mvcc/ に base と tail を書く
            val data = directory.resolve("data").toRealPath()
            assertTrue(Files.isRegularFile(data.resolve("mvcc").resolve("base")), "missing mvcc/base")
            assertTrue(Files.isRegularFile(data.resolve("mvcc").resolve("tail")), "missing mvcc/tail")

            val second = start(directory, ca, cert, privateKey, valueEngine = ServerConfig.VALUE_ENGINE_MVCC_DISK)
            val reopened = client(second, certificates)
            try {
                val read = assertIs<KvResponse.Value>(
                    reopened.call(NODE_ID, KvRequest.GetWithRevision("g2", key)),
                )
                assertContentEquals(value, read.value)
            } finally {
                reopened.close()
                second.close()
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun defaultMvccEngineDoesNotCreateMvccDirectory() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        try {
            val server = start(directory, ca, cert, privateKey)
            try {
                val client = client(server, certificates)
                try {
                    assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.Submit("s1", batch())))
                } finally {
                    client.close()
                }
            } finally {
                server.close()
            }
            val data = directory.resolve("data").toRealPath()
            assertFalse(Files.exists(data.resolve("mvcc")), "mvcc/ must not exist for the default mvcc engine")
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun twoRangesWithMvccDiskCommitCrossRangeSubmitTxnAndPersistJournal() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val ranges = listOf(
            KeyRange("left", null, byteArrayOf(0x80.toByte())),
            KeyRange("right", byteArrayOf(0x80.toByte()), null),
        )
        val leftKey = "txn/tenant-a/c/1".encodeToByteArray()
        val rightKey = byteArrayOf(0x80.toByte()) + "tenant-b/c/1".encodeToByteArray()
        val crossRange = KvConditionalBatch(
            conditions = emptyList(),
            mutations = listOf(
                KvMutation.Put(leftKey, "l1".encodeToByteArray()),
                KvMutation.Put(rightKey, "r1".encodeToByteArray()),
            ),
        )
        try {
            val server = start(
                directory, ca, cert, privateKey, ranges = ranges,
                valueEngine = ServerConfig.VALUE_ENGINE_MVCC_DISK,
            )
            val client = client(server, certificates)
            try {
                val stored = assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.SubmitTxn("t1", crossRange)))
                assertIs<KvOutcome.Applied>(stored.receipt.outcome)
                // RangeScan も mvcc-disk で使える
                val page = assertIs<KvResponse.RangeScanPage>(
                    client.call(NODE_ID, KvRequest.RangeScan("r1", null, null, byteArrayOf(), null, null, 10)),
                )
                assertEquals(listOf("left", "right"), page.entries.map { it.rangeId })
            } finally {
                client.close()
                server.close()
            }
            // データレンジとトランザクション・ジャーナルのすべてに永続 MVCC のファイルができる。
            // データレンジは close 時のスナップショット publish で base が書き直され、
            // ジャーナルはスナップショットを取らないので tail だけを持つ
            val rangesDirectory = directory.resolve("data").toRealPath().resolve("nodes").resolve(NODE_ID).resolve("ranges")
            for (rangeId in listOf("left", "right", FortisKvServer.TXN_JOURNAL_RANGE_ID)) {
                val mvccDirectory = rangesDirectory.resolve(rangeId).resolve("mvcc")
                assertTrue(Files.isDirectory(mvccDirectory), "missing mvcc directory for $rangeId")
                assertTrue(Files.isRegularFile(mvccDirectory.resolve("tail")), "missing mvcc/tail for $rangeId")
            }
            for (rangeId in listOf("left", "right")) {
                val base = rangesDirectory.resolve(rangeId).resolve("mvcc").resolve("base")
                assertTrue(Files.isRegularFile(base), "missing mvcc/base for $rangeId")
            }

            val restarted = start(
                directory, ca, cert, privateKey, ranges = ranges,
                valueEngine = ServerConfig.VALUE_ENGINE_MVCC_DISK,
            )
            val reopened = client(restarted, certificates)
            try {
                // 再起動後もジャーナル記録から冪等に同じ結果を返す
                val replayed = assertIs<KvResponse.Stored>(reopened.call(NODE_ID, KvRequest.SubmitTxn("t1", crossRange)))
                assertIs<KvOutcome.Applied>(replayed.receipt.outcome)
                assertContentEquals(
                    "r1".encodeToByteArray(),
                    assertIs<KvResponse.Value>(reopened.call(NODE_ID, KvRequest.GetWithRevision("g1", rightKey))).value,
                )
            } finally {
                reopened.close()
                restarted.close()
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun journalGroupIsIncludedInSnapshotAndGcLoop() = runBlocking {
        val certificates = ServerTestCertificates.create()
        for (engine in listOf(ServerConfig.VALUE_ENGINE_MVCC, ServerConfig.VALUE_ENGINE_MVCC_DISK)) {
            val directory = Files.createTempDirectory("fortis-server-")
            val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
            val ranges = listOf(
                KeyRange("left", null, byteArrayOf(0x80.toByte())),
                KeyRange("right", byteArrayOf(0x80.toByte()), null),
            )
            val leftKey = "journal/tenant-a/c/1".encodeToByteArray()
            val rightKey = byteArrayOf(0x80.toByte()) + "tenant-b/c/1".encodeToByteArray()
            val crossRange = KvConditionalBatch(
                conditions = emptyList(),
                mutations = listOf(
                    KvMutation.Put(leftKey, "l1".encodeToByteArray()),
                    KvMutation.Put(rightKey, "r1".encodeToByteArray()),
                ),
            )
            try {
                val server = start(
                    directory, ca, cert, privateKey,
                    ranges = ranges,
                    valueEngine = engine,
                    snapshotInterval = 200.milliseconds,
                    mvccGcRetainRevisions = 1,
                )
                val client = client(server, certificates)
                try {
                    for (i in 1..3) {
                        assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.SubmitTxn("journal-$i", crossRange)))
                    }
                    // スナップショットループがジャーナル Group も対象にしていること
                    val snapshot = directory.resolve("data").toRealPath()
                        .resolve("nodes").resolve(NODE_ID).resolve("ranges")
                        .resolve(FortisKvServer.TXN_JOURNAL_RANGE_ID).resolve("raft.snapshot")
                    val deadline = System.nanoTime() + 15_000_000_000L
                    while (!Files.isRegularFile(snapshot) && System.nanoTime() < deadline) delay(50)
                    assertTrue(Files.isRegularFile(snapshot), "journal snapshot was not written ($engine)")
                } finally {
                    client.close()
                }
                server.close()

                // ジャーナルのスナップショットから復元しても冪等再送は同じ結果に収束する
                val restarted = start(
                    directory, ca, cert, privateKey,
                    ranges = ranges,
                    valueEngine = engine,
                    snapshotInterval = 60.seconds,
                    mvccGcRetainRevisions = 1,
                )
                val reopened = client(restarted, certificates)
                try {
                    val replayed = assertIs<KvResponse.Stored>(
                        reopened.call(NODE_ID, KvRequest.SubmitTxn("journal-1", crossRange)),
                    )
                    assertIs<KvOutcome.Applied>(replayed.receipt.outcome)
                } finally {
                    reopened.close()
                    restarted.close()
                }
            } finally {
                directory.toFile().deleteRecursively()
            }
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

    @Test
    fun twoRangesCommitCrossRangeSubmitTxnThroughTheTransactionJournal() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val ranges = listOf(
            KeyRange("left", null, byteArrayOf(0x80.toByte())),
            KeyRange("right", byteArrayOf(0x80.toByte()), null),
        )
        val leftKey = "txn/tenant-a/c/1".encodeToByteArray()
        val rightKey = byteArrayOf(0x80.toByte()) + "tenant-b/c/1".encodeToByteArray()
        val leftValue = "l1".encodeToByteArray()
        val rightValue = "r1".encodeToByteArray()
        val crossRange = KvConditionalBatch(
            conditions = emptyList(),
            mutations = listOf(KvMutation.Put(leftKey, leftValue), KvMutation.Put(rightKey, rightValue)),
        )
        val server = start(directory, ca, cert, privateKey, ranges = ranges)
        val client = client(server, certificates)
        try {
            // 跨レンジ SubmitTxn はジャーナルの 2PC で確定し、両レンジに値が入る
            val stored = assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.SubmitTxn("t1", crossRange)))
            assertIs<KvOutcome.Applied>(stored.receipt.outcome)
            val left = assertIs<KvResponse.Value>(client.call(NODE_ID, KvRequest.GetWithRevision("g1", leftKey)))
            assertContentEquals(leftValue, left.value)
            val right = assertIs<KvResponse.Value>(client.call(NODE_ID, KvRequest.GetWithRevision("g2", rightKey)))
            assertContentEquals(rightValue, right.value)

            // 同じ要求の再送は同じ確定結果に収束する（ジャーナル記録で冪等）
            assertEquals(stored, client.call(NODE_ID, KvRequest.SubmitTxn("t1", crossRange)))
            // 同じ requestId で別内容の跨レンジ提出は DigestMismatch（単一レンジに収まる内容はジャーナルを介さない別経路）
            assertEquals(
                KvResponse.DigestMismatch,
                client.call(
                    NODE_ID,
                    KvRequest.SubmitTxn(
                        "t1",
                        KvConditionalBatch(
                            emptyList(),
                            listOf(KvMutation.Put(leftKey, "other".encodeToByteArray()), KvMutation.Put(rightKey, rightValue)),
                        ),
                    ),
                ),
            )

            // 片方の版が動いた条件付きの跨レンジ提出は abort し、もう片方にも適用しない
            assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.Submit("bump", put(leftKey, "bumped"))))
            val aborted = assertIs<KvResponse.Stored>(
                client.call(
                    NODE_ID,
                    KvRequest.SubmitTxn(
                        "t2",
                        KvConditionalBatch(
                            conditions = listOf(KvCondition.RevisionEquals(leftKey, left.revision)),
                            mutations = listOf(KvMutation.Put(rightKey, "r2".encodeToByteArray())),
                        ),
                    ),
                ),
            )
            assertIs<KvOutcome.Rejected>(aborted.receipt.outcome)
            assertContentEquals(
                rightValue,
                assertIs<KvResponse.Value>(client.call(NODE_ID, KvRequest.GetWithRevision("g3", rightKey))).value,
            )

            // ジャーナル Group はデータレンジと同じ名前空間に置かれ、公開するレンジには含まれない
            assertEquals(listOf("left", "right"), server.rangeIds)
            val rangesDirectory = directory.resolve("data").toRealPath().resolve("nodes").resolve(NODE_ID).resolve("ranges")
            assertTrue(Files.isDirectory(rangesDirectory.resolve(FortisKvServer.TXN_JOURNAL_RANGE_ID)))

            // トランザクション計はノード単位（range ラベルなし）で /metrics に出る
            val txnMetrics = httpGet(server.healthPort, "/metrics").body.lines()
            assertTrue("fortis_raft_txn_prepared_total 1" in txnMetrics)
            assertTrue("fortis_raft_txn_committed_total 1" in txnMetrics)
            assertTrue("fortis_raft_txn_aborted_total 1" in txnMetrics)
            assertFalse(txnMetrics.any { it.startsWith("fortis_raft_txn_committed_total{") })
        } finally {
            client.close()
            server.close()
        }
        try {
            // 再起動後もジャーナル記録は残り、同じ要求は再実行せず同じ結果を返す
            val restarted = start(directory, ca, cert, privateKey, ranges = ranges)
            val clientAfterRestart = client(restarted, certificates)
            try {
                val replayed = assertIs<KvResponse.Stored>(clientAfterRestart.call(NODE_ID, KvRequest.SubmitTxn("t1", crossRange)))
                assertIs<KvOutcome.Applied>(replayed.receipt.outcome)
                assertContentEquals(
                    rightValue,
                    assertIs<KvResponse.Value>(clientAfterRestart.call(NODE_ID, KvRequest.GetWithRevision("g4", rightKey))).value,
                )
            } finally {
                clientAfterRestart.close()
                restarted.close()
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun exposesPrometheusMetricsOnTheHealthPort() = runBlocking<Unit> {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        val server = start(directory, ca, cert, privateKey)
        val client = client(server, certificates)
        try {
            val port = server.healthPort
            // 起動直後: 単一ノードなのでリーダーで ready。要求はまだ無い
            val before = httpGet(port, "/metrics")
            assertEquals(200, before.status)
            assertEquals("text/plain; version=0.0.4; charset=utf-8", before.contentType)
            assertTrue("fortis_kv_is_leader{range=\"default\"} 1" in before.body.lines())
            assertTrue("fortis_kv_ready 1" in before.body.lines())
            assertTrue("fortis_kv_info{node=\"kv-server\",ranges=\"default\",value_engine=\"mvcc\",peers=\"0\"} 1" in before.body.lines())
            assertFalse(before.body.contains("fortis_kv_requests_total"))
            assertEquals(404, status(port, "/not-found"))

            assertIs<KvResponse.Stored>(client.call(NODE_ID, KvRequest.Submit("m1", batch())))
            assertIs<KvResponse.Value>(client.call(NODE_ID, KvRequest.GetWithRevision("m2", key)))

            // 書き込み 1 件が Raft の提案・適用と KV の要求数の両方に現れる
            val after = httpGet(port, "/metrics").body.lines()
            assertTrue("fortis_kv_requests_total{kind=\"Submit\",response=\"Stored\"} 1" in after)
            assertTrue("fortis_kv_requests_total{kind=\"GetWithRevision\",response=\"Value\"} 1" in after)
            assertTrue(after.any { it.matches(Regex("fortis_raft_proposals_submitted_total\\{range=\"default\"} [1-9][0-9]*")) })
            assertTrue(after.any { it.matches(Regex("fortis_raft_applied_entries_total\\{range=\"default\"} [1-9][0-9]*")) })
            assertTrue("# TYPE fortis_kv_is_leader gauge" in after)
            // HTTP と renderMetrics() は同じ宣言（値は刻々変わるので本文は比較しない）
            assertEquals(server.renderMetrics().lines().filter { it.startsWith("#") }, after.filter { it.startsWith("#") })
        } finally {
            client.close()
            server.close()
        }
        // FORTIS_METRICS=false なら /metrics だけを出さない。probe と renderMetrics() は使える
        val disabled = start(directory, ca, cert, privateKey, metricsEnabled = false)
        try {
            assertEquals(404, status(disabled.healthPort, "/metrics"))
            assertEquals(200, status(disabled.healthPort, "/health"))
            assertEquals(200, status(disabled.healthPort, "/ready"))
            assertTrue("fortis_kv_ready 1" in disabled.renderMetrics().lines())
        } finally {
            disabled.close()
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun periodicGcCompactsOldRevisionsOnLeader() = runBlocking {
        val certificates = ServerTestCertificates.create()
        for (engine in listOf(ServerConfig.VALUE_ENGINE_MVCC, ServerConfig.VALUE_ENGINE_MVCC_DISK)) {
            val directory = Files.createTempDirectory("fortis-server-")
            val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
            try {
                val server = start(
                    directory, ca, cert, privateKey,
                    valueEngine = engine,
                    snapshotInterval = 200.milliseconds,
                    mvccGcRetainRevisions = 1,
                )
                val client = client(server, certificates)
                var firstRevision = 0L
                try {
                    for (i in 1..5) {
                        val stored = assertIs<KvResponse.Stored>(
                            client.call(NODE_ID, KvRequest.Submit("gc-$i", put(key, "v$i"))),
                        )
                        if (i == 1) firstRevision = stored.receipt.logIndex
                    }
                    // スナップショット間隔ごとの GC 提案で、保持窓（1 版）より古い版が圧縮されるのを待つ
                    val deadline = System.nanoTime() + 15_000_000_000L
                    var compacted = false
                    while (System.nanoTime() < deadline) {
                        val response = client.call(
                            NODE_ID,
                            KvRequest.Scan("old-rev-${System.nanoTime()}", "recl/".encodeToByteArray(), firstRevision, null, 10),
                        )
                        if (response is KvResponse.RevisionCompacted) {
                            compacted = true
                            assertTrue(response.floor >= firstRevision)
                            break
                        }
                        delay(50)
                    }
                    assertTrue(compacted, "old revision $firstRevision was not compacted by periodic GC ($engine)")
                    // 最新版は読める
                    val latest = assertIs<KvResponse.Value>(client.call(NODE_ID, KvRequest.GetWithRevision("latest", key)))
                    assertContentEquals("v5".encodeToByteArray(), latest.value)
                } finally {
                    client.close()
                }
                server.close()

                // 再起動しても floor は保たれ、古い revision は拒否されたまま最新版は読める
                val restarted = start(
                    directory, ca, cert, privateKey,
                    valueEngine = engine,
                    snapshotInterval = 60.seconds,
                    mvccGcRetainRevisions = 1,
                )
                val reopened = client(restarted, certificates)
                try {
                    val old = reopened.call(
                        NODE_ID,
                        KvRequest.Scan("old-rev-after-restart", "recl/".encodeToByteArray(), firstRevision, null, 10),
                    )
                    assertIs<KvResponse.RevisionCompacted>(old)
                    val latest = assertIs<KvResponse.Value>(reopened.call(NODE_ID, KvRequest.GetWithRevision("latest-2", key)))
                    assertContentEquals("v5".encodeToByteArray(), latest.value)
                } finally {
                    reopened.close()
                    restarted.close()
                }
            } finally {
                directory.toFile().deleteRecursively()
            }
        }
    }

    @Test
    fun periodicGcDoesNotAdvanceRevisionsWhenDisabled() = runBlocking {
        val directory = Files.createTempDirectory("fortis-server-")
        val certificates = ServerTestCertificates.create()
        val (ca, cert, privateKey) = certificates.writeServerMaterial(directory.toFile(), NODE_ID)
        try {
            val server = start(
                directory, ca, cert, privateKey,
                snapshotInterval = 150.milliseconds,
                mvccGcRetainRevisions = -1,
            )
            val client = client(server, certificates)
            try {
                var firstRevision = 0L
                for (i in 1..5) {
                    val stored = assertIs<KvResponse.Stored>(
                        client.call(NODE_ID, KvRequest.Submit("nogc-$i", put(key, "v$i"))),
                    )
                    if (i == 1) firstRevision = stored.receipt.logIndex
                }
                // 無効時はスナップショットが書き出されても旧版は残る
                delay(800)
                val page = assertIs<KvResponse.ScanPage>(
                    client.call(
                        NODE_ID,
                        KvRequest.Scan("old-rev", "recl/".encodeToByteArray(), firstRevision, null, 10),
                    ),
                )
                assertEquals(firstRevision, page.revision)
                assertEquals(1, page.entries.size)
            } finally {
                client.close()
            }
            server.close()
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
        metricsEnabled: Boolean = true,
        valueEngine: String = ServerConfig.DEFAULT_VALUE_ENGINE,
        snapshotInterval: Duration = 60.seconds,
        mvccGcRetainRevisions: Long = ServerConfig.DEFAULT_MVCC_GC_RETAIN_REVISIONS,
    ): FortisKvServer = withContext(Dispatchers.IO) {
        FortisKvServer.start(
            serverConfig(
                directory, ca, cert, privateKey, principals, ranges, metricsEnabled, valueEngine,
                snapshotInterval, mvccGcRetainRevisions,
            ),
        )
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
        metricsEnabled: Boolean = true,
        valueEngine: String = ServerConfig.DEFAULT_VALUE_ENGINE,
        snapshotInterval: Duration = 60.seconds,
        mvccGcRetainRevisions: Long = ServerConfig.DEFAULT_MVCC_GC_RETAIN_REVISIONS,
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
        snapshotInterval = snapshotInterval,
        mvccGcRetainRevisions = mvccGcRetainRevisions,
        peers = emptyMap(),
        peerHost = "127.0.0.1",
        peerPort = 0,
        raftConnectTimeout = 5.seconds,
        raftRequestTimeout = 5.seconds,
        electionTimeoutMin = 150.milliseconds,
        electionTimeoutMax = 300.milliseconds,
        heartbeatInterval = 50.milliseconds,
        ranges = ranges,
        metricsEnabled = metricsEnabled,
        valueEngine = valueEngine,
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

    private fun status(port: Int, path: String): Int = httpGet(port, path).status

    private data class HttpResult(val status: Int, val contentType: String?, val body: String)

    /** keep-alive の使い回しで閉じ済みの接続につかむと EOF になることがあるため、失敗したら少し待ってやり直す。 */
    private fun httpGet(port: Int, path: String): HttpResult {
        var lastFailure: IOException? = null
        repeat(3) {
            try {
                return httpGetOnce(port, path)
            } catch (failure: IOException) {
                lastFailure = failure
                Thread.sleep(200)
            }
        }
        throw checkNotNull(lastFailure)
    }

    private fun httpGetOnce(port: Int, path: String): HttpResult {
        val connection = URI("http://127.0.0.1:$port$path").toURL().openConnection() as HttpURLConnection
        return try {
            connection.connectTimeout = 5_000
            connection.readTimeout = 5_000
            connection.setRequestProperty("Connection", "close")
            val status = connection.responseCode
            val stream = if (status in 200..299) connection.inputStream else connection.errorStream
            HttpResult(status, connection.contentType, stream?.use { it.readBytes().decodeToString() } ?: "")
        } finally {
            connection.disconnect()
        }
    }

    companion object {
        private const val NODE_ID = "kv-server"
    }
}
