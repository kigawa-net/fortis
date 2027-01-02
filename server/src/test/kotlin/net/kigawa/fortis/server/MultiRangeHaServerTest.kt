package net.kigawa.fortis.server

import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvOutcome
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.txn.KvTransactionState
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.test.fail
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
            val servers = startCluster(directory, certificates, kvPorts, peerPorts)
            try {
                // レンジごとに独立してリーダーが選出される
                val leftLeader = HaTestSupport.awaitSingleLeader(servers, "left")
                val rightLeader = HaTestSupport.awaitSingleLeader(servers, "right")

                val clients = servers.mapValues { (_, server) -> client(server, certificates) }
                try {
                    val storedLeft = submitViaLeader(servers, clients, "left", "ha-l1", leftKey)
                    assertNotNull(storedLeft.receipt.logIndex)
                    val storedRight = submitViaLeader(servers, clients, "right", "ha-r1", rightKey)
                    assertNotNull(storedRight.receipt.logIndex)

                    // リーダーでないノードへの書き込みは NOT_LEADER（ヒント付き）。レンジごとに判定される
                    val rejected = withTimeout(HaTestSupport.AWAIT) {
                        var observed: KvResponse.Error? = null
                        while (observed == null || observed.code != KvErrorCode.NOT_LEADER || observed.leaderHint == null) {
                            val leaderNow = HaTestSupport.singleLeader(servers, "left") ?: leftLeader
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
                    val leaderToDrop = HaTestSupport.singleLeader(servers, "left") ?: leftLeader
                    clients.getValue(leaderToDrop).close()
                    servers.getValue(leaderToDrop).close()
                    val survivors = servers.filterKeys { it != leaderToDrop }
                    HaTestSupport.awaitSingleLeader(survivors, "left")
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

    /**
     * 3 ノード × 2 レンジ + ジャーナルの各グループのリーダーを 3 台に分散させた状態で、
     * フォロワーに届いた跨レンジ `SubmitTxn` がクライアント提案転送 → 参加者提案転送の
     * 両方を経由して確定することを検証する（docs/kv-transaction-protocol.md 9 節 4）。
     */
    @Test
    fun crossRangeSubmitTxnCommitsWithDistributedLeaders() = runBlocking<Unit> {
        val directory = Files.createTempDirectory("fortis-ha-txn-")
        val certificates = ServerTestCertificates.create()
        val kvPorts = nodeIds.associateWith { freePort() }
        val peerPorts = nodeIds.associateWith { freePort() }
        try {
            val servers = startCluster(directory, certificates, kvPorts, peerPorts)
            try {
                val leftLeaderNode = nodeIds[0]
                val rightLeaderNode = nodeIds[1]
                val journalLeaderNode = nodeIds[2]
                HaTestSupport.awaitSingleLeader(servers, "left")
                HaTestSupport.awaitSingleLeader(servers, "right")
                awaitJournalLeader(servers)
                transferLeader(servers, "left", leftLeaderNode)
                transferLeader(servers, "right", rightLeaderNode)
                transferLeader(servers, FortisKvServer.TXN_JOURNAL_RANGE_ID, journalLeaderNode)
                assertEquals(leftLeaderNode, HaTestSupport.singleLeader(servers, "left"))
                assertEquals(rightLeaderNode, HaTestSupport.singleLeader(servers, "right"))
                assertEquals(journalLeaderNode, journalLeader(servers))

                val clients = servers.mapValues { (_, server) -> client(server, certificates) }
                try {
                    val leftValue = "ha-left-payload".encodeToByteArray()
                    val rightValue = "ha-right-payload".encodeToByteArray()
                    val batch = KvConditionalBatch(
                        conditions = emptyList(),
                        mutations = listOf(
                            KvMutation.Put(leftKey, leftValue),
                            KvMutation.Put(rightKey, rightValue),
                        ),
                    )

                    // 提出先はジャーナルのフォロワー（左レンジのリーダー）。ジャーナルリーダーへの
                    // クライアント提案転送と、そこから両参加レンジリーダーへの参加者提案転送を通る
                    val stored = assertIs<KvResponse.Stored>(
                        retryUntil(
                            description = "SubmitTxn via follower",
                            servers = servers,
                        ) {
                            clients.getValue(leftLeaderNode)
                                .call(leftLeaderNode, KvRequest.SubmitTxn("ha-txn-1", batch))
                        },
                    )
                    assertIs<KvOutcome.Applied>(stored.receipt.outcome)

                    // 再送は別ノード（もう一方のフォロワーとジャーナルリーダー）でも同じ確定結果になる
                    for (nodeId in listOf(rightLeaderNode, journalLeaderNode)) {
                        val replayed = assertIs<KvResponse.Stored>(
                            retryUntil(
                                description = "SubmitTxn replay via $nodeId",
                                servers = servers,
                            ) {
                                clients.getValue(nodeId)
                                    .call(nodeId, KvRequest.SubmitTxn("ha-txn-1", batch))
                            },
                        )
                        assertEquals(stored, replayed)
                    }

                    // 両レンジのリーダーから確定値を読める
                    assertContentEquals(leftValue, readViaLeader(servers, clients, "left", "ha-g1", leftKey).value)
                    assertContentEquals(rightValue, readViaLeader(servers, clients, "right", "ha-g2", rightKey).value)

                    // ジャーナルリーダーで状態を照会できる
                    val status = assertIs<KvResponse.TxnStatus>(
                        retryUntil(
                            description = "TxnStatus via journal leader",
                            servers = servers,
                        ) {
                            clients.getValue(journalLeaderNode)
                                .call(journalLeaderNode, KvRequest.TxnStatus("ha-txn-1"))
                        },
                    )
                    assertEquals(KvTransactionState.COMMITTED, status.state)
                    assertTrue(status.complete)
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

    private suspend fun startCluster(
        directory: Path,
        certificates: ServerTestCertificates,
        kvPorts: Map<String, Int>,
        peerPorts: Map<String, Int>,
    ): Map<String, FortisKvServer> = withContext(Dispatchers.IO) {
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

    private suspend fun awaitJournalLeader(servers: Map<String, FortisKvServer>): String =
        withTimeoutOrNull(HaTestSupport.AWAIT) {
            var leader: String? = null
            while (leader == null) {
                leader = journalLeader(servers)
                if (leader == null) delay(100.milliseconds)
            }
            leader
        } ?: fail("no journal leader within ${HaTestSupport.AWAIT}: ${HaTestSupport.describe(servers)}")

    /** トランザクション・ジャーナルのちょうど 1 台のリーダー。0 / 複数なら null。 */
    private fun journalLeader(servers: Map<String, FortisKvServer>): String? =
        servers.filterValues { runCatching { it.isJournalLeader() }.getOrDefault(false) }.keys.singleOrNull()

    /** リーダーを [targetNodeId] へ移し、実現するまで（追いつき待ちや再選挙を含めて）繰り返す。 */
    private suspend fun transferLeader(
        servers: Map<String, FortisKvServer>,
        rangeId: String,
        targetNodeId: String,
    ) {
        var lastError: Any? = null
        val transferred = withTimeoutOrNull(HaTestSupport.AWAIT) {
            while (true) {
                val leader = if (rangeId == FortisKvServer.TXN_JOURNAL_RANGE_ID) {
                    journalLeader(servers)
                } else {
                    HaTestSupport.singleLeader(servers, rangeId)
                }
                if (leader == targetNodeId) return@withTimeoutOrNull true
                if (leader != null) {
                    try {
                        servers.getValue(leader).transferLeadership(rangeId, targetNodeId)
                    } catch (cause: Exception) {
                        // 外側のタイムアウトによるキャンセルはそのまま伝播させる
                        currentCoroutineContext().ensureActive()
                        lastError = cause
                    }
                }
                delay(100.milliseconds)
            }
            error("unreachable")
        }
        if (transferred != true) {
            fail(
                "failed to transfer leadership of $rangeId to $targetNodeId within ${HaTestSupport.AWAIT}; " +
                    "last=$lastError; ${HaTestSupport.describe(servers)}",
            )
        }
    }

    /**
     * [call] が再試行可能でない応答（確定結果・型付きエラー）を返すまで、同じ要求を再送する。
     * リーダー交代中の NOT_LEADER / UNAVAILABLE / OutcomeUnknown・一時的な RPC 失敗を吸収する。
     */
    private suspend fun retryUntil(
        description: String,
        servers: Map<String, FortisKvServer>,
        call: suspend () -> KvResponse,
    ): KvResponse {
        var last: Any? = null
        val result = withTimeoutOrNull(HaTestSupport.AWAIT) {
            while (true) {
                val response = try {
                    call()
                } catch (cause: Exception) {
                    currentCoroutineContext().ensureActive()
                    last = cause
                    delay(200.milliseconds)
                    continue
                }
                if (!isRetryable(response)) return@withTimeoutOrNull response
                last = response
                delay(200.milliseconds)
            }
            error("unreachable")
        }
        if (result == null) {
            fail("$description: no conclusive response within ${HaTestSupport.AWAIT}; last=$last; ${HaTestSupport.describe(servers)}")
        }
        return result
    }

    private fun isRetryable(response: KvResponse): Boolean = when (response) {
        is KvResponse.Unavailable, KvResponse.OutcomeUnknown -> true
        is KvResponse.Error -> response.code in setOf(
            KvErrorCode.NOT_LEADER,
            KvErrorCode.UNAVAILABLE,
            KvErrorCode.DEADLINE_EXCEEDED,
        )
        else -> false
    }

    /** 現在のレンジのリーダーへ、確定するまで同じ requestId で再送する（受付記録で冪等）。 */
    private suspend fun submitViaLeader(
        servers: Map<String, FortisKvServer>,
        clients: Map<String, NettyQuicKvClient>,
        rangeId: String,
        requestId: String,
        key: ByteArray,
    ): KvResponse.Stored = withTimeout(HaTestSupport.AWAIT) {
        var stored: KvResponse.Stored? = null
        while (stored == null) {
            val leader = HaTestSupport.singleLeader(servers, rangeId)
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
    ): KvResponse.Value = withTimeout(HaTestSupport.AWAIT) {
        var value: KvResponse.Value? = null
        while (value == null) {
            val leader = HaTestSupport.singleLeader(servers, rangeId)
            if (leader != null) {
                value = clients[leader]?.call(leader, KvRequest.GetWithRevision(requestId, key)) as? KvResponse.Value
            }
            if (value == null) delay(200.milliseconds)
        }
        value
    }

    private suspend fun submit(client: NettyQuicKvClient, nodeId: String, requestId: String, key: ByteArray): KvResponse =
        client.call(nodeId, KvRequest.Submit(requestId, KvConditionalBatch(emptyList(), listOf(KvMutation.Put(key, value)))))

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
        ranges = ranges,
    )

    private fun client(server: FortisKvServer, certificates: ServerTestCertificates): NettyQuicKvClient =
        NettyQuicKvClient(
            KvNodeResolver { server.kvAddress },
            NettyRaftTlsConfig(certificates.clientTls(PRINCIPAL), listOf(certificates.caCertificate)),
            connectTimeout = 10.seconds,
            requestTimeout = 20.seconds,
        )

    companion object {
        private const val PRINCIPAL = "ha-ranges-test"
    }
}
