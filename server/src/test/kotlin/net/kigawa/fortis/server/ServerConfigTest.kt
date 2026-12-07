package net.kigawa.fortis.server

import java.nio.file.Path
import kotlin.time.Duration.Companion.seconds
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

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
}
