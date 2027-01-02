package net.kigawa.fortis.server

import java.nio.file.Path
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.test.assertFalse

class ServerConfigTest {
    private fun env(vararg pairs: Pair<String, String>): Map<String, String> = buildMap {
        put("FORTIS_DATA_DIR", "/var/lib/fortis")
        put("FORTIS_NODE_ID", "node-1")
        put("FORTIS_TLS_CERT", "/etc/fortis/server.pem")
        put("FORTIS_TLS_KEY", "/etc/fortis/server-key.pem")
        put("FORTIS_TLS_CA", "/etc/fortis/ca.pem")
        put("FORTIS_ALLOWED_PRINCIPALS", "recl,other")
        putAll(pairs)
    }

    @Test
    fun defaultsAndParsedValues() {
        val config = ServerConfig.fromEnv(env())
        assertEquals(Path.of("/var/lib/fortis"), config.dataDir)
        assertEquals("node-1", config.nodeId)
        assertEquals(ServerConfig.DEFAULT_KV_HOST, config.kvHost)
        assertEquals(ServerConfig.DEFAULT_KV_PORT, config.kvPort)
        assertEquals(ServerConfig.DEFAULT_HEALTH_PORT, config.healthPort)
        assertEquals(setOf("recl", "other"), config.allowedPrincipals)
        assertEquals(ServerConfig.DEFAULT_SNAPSHOT_INTERVAL, config.snapshotInterval)
        assertEquals(ServerConfig.DEFAULT_MVCC_GC_RETAIN_REVISIONS, config.mvccGcRetainRevisions)
    }

    @Test
    fun mvccGcRetainRevisionsIsParsedAndValidated() {
        assertEquals(
            500L,
            ServerConfig.fromEnv(env("FORTIS_MVCC_GC_RETAIN_REVISIONS" to "500")).mvccGcRetainRevisions,
        )
        assertEquals(
            0L,
            ServerConfig.fromEnv(env("FORTIS_MVCC_GC_RETAIN_REVISIONS" to "0")).mvccGcRetainRevisions,
        )
        // -1 は GC 無効
        assertEquals(
            -1L,
            ServerConfig.fromEnv(env("FORTIS_MVCC_GC_RETAIN_REVISIONS" to "-1")).mvccGcRetainRevisions,
        )
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_MVCC_GC_RETAIN_REVISIONS" to "-2"))
        }
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_MVCC_GC_RETAIN_REVISIONS" to "many"))
        }
    }

    @Test
    fun valueEngineDefaultsToMvccAndRejectsUnknown() {
        assertEquals("mvcc", ServerConfig.fromEnv(env()).valueEngine)
        assertEquals("merkle", ServerConfig.fromEnv(env("FORTIS_VALUE_ENGINE" to "MERKLE")).valueEngine)
        assertEquals("mvcc-disk", ServerConfig.fromEnv(env("FORTIS_VALUE_ENGINE" to "mvcc-disk")).valueEngine)
        assertTrue(ServerConfig.isMvcc(ServerConfig.VALUE_ENGINE_MVCC))
        assertTrue(ServerConfig.isMvcc(ServerConfig.VALUE_ENGINE_MVCC_DISK))
        assertFalse(ServerConfig.isMvcc(ServerConfig.VALUE_ENGINE_MERKLE))
        val failure = assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_VALUE_ENGINE" to "unknown"))
        }
        assertContains(failure.message!!, "FORTIS_VALUE_ENGINE")
    }

    @Test
    fun explicitOverridesAreRead() {
        val config = ServerConfig.fromEnv(
            env(
                "FORTIS_KV_HOST" to "127.0.0.1",
                "FORTIS_KV_PORT" to "9443",
                "FORTIS_HEALTH_PORT" to "9090",
                "FORTIS_SNAPSHOT_INTERVAL_SECONDS" to "60",
                "FORTIS_ALLOWED_PRINCIPALS" to "recl",
            ),
        )
        assertEquals("127.0.0.1", config.kvHost)
        assertEquals(9443, config.kvPort)
        assertEquals(9090, config.healthPort)
        assertEquals(60.seconds, config.snapshotInterval)
        assertEquals(setOf("recl"), config.allowedPrincipals)
    }

    @Test
    fun missingRequiredSettingsFailClosed() {
        for (key in listOf(
            "FORTIS_DATA_DIR",
            "FORTIS_NODE_ID",
            "FORTIS_TLS_CERT",
            "FORTIS_TLS_KEY",
            "FORTIS_TLS_CA",
            "FORTIS_ALLOWED_PRINCIPALS",
        )) {
            val failure = assertFailsWith<IllegalArgumentException>("$key should be required") {
                ServerConfig.fromEnv(env() - key)
            }
            assertContains(failure.message.orEmpty(), key)
        }
    }

    @Test
    fun blankAndEmptyAllowListsAreRejected() {
        assertFailsWith<IllegalArgumentException> { ServerConfig.fromEnv(env("FORTIS_ALLOWED_PRINCIPALS" to " ")) }
        assertFailsWith<IllegalArgumentException> { ServerConfig.fromEnv(env("FORTIS_ALLOWED_PRINCIPALS" to ",")) }
    }

    @Test
    fun invalidPortsAndIntervalsAreRejected() {
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_KV_PORT" to "not-a-port"))
        }
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_KV_PORT" to "70000"))
        }
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_SNAPSHOT_INTERVAL_SECONDS" to "0"))
        }
    }

    @Test
    fun peerDefaultsAreSingleNode() {
        val config = ServerConfig.fromEnv(env())
        assertEquals(emptyMap(), config.peers)
        assertEquals(ServerConfig.DEFAULT_PEER_HOST, config.peerHost)
        assertEquals(ServerConfig.DEFAULT_PEER_PORT, config.peerPort)
        assertEquals(ServerConfig.DEFAULT_RAFT_CONNECT_TIMEOUT, config.raftConnectTimeout)
        assertEquals(ServerConfig.DEFAULT_RAFT_REQUEST_TIMEOUT, config.raftRequestTimeout)
        assertEquals(ServerConfig.DEFAULT_ELECTION_TIMEOUT_MIN, config.electionTimeoutMin)
        assertEquals(ServerConfig.DEFAULT_ELECTION_TIMEOUT_MAX, config.electionTimeoutMax)
        assertEquals(ServerConfig.DEFAULT_HEARTBEAT_INTERVAL, config.heartbeatInterval)
    }

    @Test
    fun peerSettingsAreRead() {
        val config = ServerConfig.fromEnv(
            env(
                "FORTIS_PEERS" to "node-2=10.0.0.2:7444,node-3=10.0.0.3:7444",
                "FORTIS_PEER_PORT" to "8444",
                "FORTIS_RAFT_CONNECT_TIMEOUT_MS" to "1000",
                "FORTIS_RAFT_REQUEST_TIMEOUT_MS" to "500",
                "FORTIS_ELECTION_TIMEOUT_MIN_MS" to "200",
                "FORTIS_ELECTION_TIMEOUT_MAX_MS" to "400",
                "FORTIS_HEARTBEAT_INTERVAL_MS" to "100",
            ),
        )
        assertEquals(
            mapOf("node-2" to ("10.0.0.2" to 7444), "node-3" to ("10.0.0.3" to 7444)),
            config.peers,
        )
        assertEquals(8444, config.peerPort)
        assertEquals(1000.milliseconds, config.raftConnectTimeout)
        assertEquals(500.milliseconds, config.raftRequestTimeout)
        assertEquals(200.milliseconds, config.electionTimeoutMin)
        assertEquals(400.milliseconds, config.electionTimeoutMax)
        assertEquals(100.milliseconds, config.heartbeatInterval)
    }

    @Test
    fun rangesDefaultToASingleFullCoverageRange() {
        val config = ServerConfig.fromEnv(env())
        assertEquals(listOf("default"), config.ranges.map { it.rangeId })
        assertEquals(null, config.ranges.single().startInclusive)
        assertEquals(null, config.ranges.single().endExclusive)
    }

    @Test
    fun rangesAreParsedAndValidatedForFullCoverage() {
        val config = ServerConfig.fromEnv(env("FORTIS_RANGES" to "left=..80,right=80.."))
        assertEquals(listOf("left", "right"), config.ranges.map { it.rangeId })
        assertEquals(byteArrayOf(0x80.toByte()).toList(), config.ranges.first().endExclusive?.toList())
        assertEquals(byteArrayOf(0x80.toByte()).toList(), config.ranges.last().startInclusive?.toList())

        // 3 レンジ。先頭の start と末尾の end は省略できる
        val three = ServerConfig.fromEnv(env("FORTIS_RANGES" to "a=..10,b=10..20ff,c=20ff.."))
        assertEquals(listOf("a", "b", "c"), three.ranges.map { it.rangeId })
        assertEquals(byteArrayOf(0x20.toByte(), 0xFF.toByte()).toList(), three.ranges[1].endExclusive?.toList())
    }

    @Test
    fun invalidRangesAreRejected() {
        // 形式が壊れている
        for (spec in listOf("left", "left=80", "left=8..80", "left=zz..80", "left=80..=..")) {
            val failure = assertFailsWith<IllegalArgumentException>("$spec should be rejected") {
                ServerConfig.fromEnv(env("FORTIS_RANGES" to spec))
            }
            assertContains(failure.message.orEmpty(), "FORTIS_RANGES")
        }
        // ギャップ・重なり・全域カバーの欠如
        for (spec in listOf("left=..80,right=81..", "left=..80,right=70..", "left=10..80")) {
            val failure = assertFailsWith<IllegalArgumentException>("$spec should be rejected") {
                ServerConfig.fromEnv(env("FORTIS_RANGES" to spec))
            }
            assertContains(failure.message.orEmpty(), "FORTIS_RANGES must cover the key space")
        }
    }

    @Test
    fun requestLogIsOffUnlessEnabled() {
        assertFalse(ServerConfig.fromEnv(env()).requestLogEnabled)
        assertTrue(ServerConfig.fromEnv(env("FORTIS_REQUEST_LOG" to "true")).requestLogEnabled)
        assertTrue(ServerConfig.fromEnv(env("FORTIS_REQUEST_LOG" to "1")).requestLogEnabled)
        assertFalse(ServerConfig.fromEnv(env("FORTIS_REQUEST_LOG" to "false")).requestLogEnabled)
        assertFailsWith<IllegalArgumentException> { ServerConfig.fromEnv(env("FORTIS_REQUEST_LOG" to "maybe")) }
    }

    @Test
    fun metricsAreServedUnlessDisabled() {
        assertTrue(ServerConfig.fromEnv(env()).metricsEnabled)
        assertTrue(ServerConfig.fromEnv(env("FORTIS_METRICS" to "on")).metricsEnabled)
        assertFalse(ServerConfig.fromEnv(env("FORTIS_METRICS" to "false")).metricsEnabled)
        assertFalse(ServerConfig.fromEnv(env("FORTIS_METRICS" to "0")).metricsEnabled)
        assertFalse(ServerConfig.fromEnv(env("FORTIS_METRICS" to "OFF")).metricsEnabled)
        assertFailsWith<IllegalArgumentException> { ServerConfig.fromEnv(env("FORTIS_METRICS" to "maybe")) }
    }

    @Test
    fun invalidPeerSettingsAreRejected() {
        // 自分自身はピアに含めない
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_PEERS" to "node-1=127.0.0.1:7444"))
        }
        // 形式が壊れている
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_PEERS" to "not-a-pair"))
        }
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_PEERS" to "node-2=127.0.0.1:notaport"))
        }
        // アドレスの重複
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(env("FORTIS_PEERS" to "node-2=127.0.0.1:7444,node-3=127.0.0.1:7444"))
        }
        // heartbeat は選挙タイムアウトの最小より短く
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(
                env(
                    "FORTIS_PEERS" to "node-2=127.0.0.1:7444",
                    "FORTIS_HEARTBEAT_INTERVAL_MS" to "300",
                ),
            )
        }
        assertFailsWith<IllegalArgumentException> {
            ServerConfig.fromEnv(
                env(
                    "FORTIS_PEERS" to "node-2=127.0.0.1:7444",
                    "FORTIS_ELECTION_TIMEOUT_MIN_MS" to "400",
                    "FORTIS_ELECTION_TIMEOUT_MAX_MS" to "200",
                ),
            )
        }
    }
}
