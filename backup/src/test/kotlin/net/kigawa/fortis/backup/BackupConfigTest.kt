package net.kigawa.fortis.backup

import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.milliseconds

class BackupConfigTest {
    private fun env(vararg pairs: Pair<String, String>): Map<String, String> = buildMap {
        put("FORTIS_NODES", "kv-server=127.0.0.1:7443")
        put("FORTIS_TLS_CERT", "/etc/fortis/server.pem")
        put("FORTIS_TLS_KEY", "/etc/fortis/server-key.pem")
        put("FORTIS_TLS_CA", "/etc/fortis/ca.pem")
        putAll(pairs)
    }

    @Test
    fun defaultsAreRead() {
        val config = BackupConfig.fromEnv(env())
        assertEquals(mapOf("kv-server" to ("127.0.0.1" to 7443)), config.nodes)
        assertEquals("kv-server", config.nodeId)
        assertEquals(0, config.prefix.size)
        assertEquals(500, config.pageSize)
        assertNull(config.outputPath)
        assertNull(config.inputPath)
        assertEquals(5_000.milliseconds, config.connectTimeout)
        assertEquals(30_000.milliseconds, config.requestTimeout)
    }

    @Test
    fun explicitValuesAreRead() {
        val config = BackupConfig.fromEnv(
            env(
                "FORTIS_NODES" to "a=10.0.0.1:7443,b=10.0.0.2:7443",
                "FORTIS_NODE_ID" to "b",
                "FORTIS_BACKUP_PREFIX" to "recl/",
                "FORTIS_BACKUP_PAGE_SIZE" to "100",
                "FORTIS_BACKUP_OUTPUT" to "/backup/f.jsonl",
                "FORTIS_BACKUP_INPUT" to "/backup/f.jsonl",
            ),
        )
        assertEquals("b", config.nodeId)
        assertEquals("recl/", config.prefix.toString(Charsets.UTF_8))
        assertEquals(100, config.pageSize)
        assertEquals(Path.of("/backup/f.jsonl"), config.outputPath)
        assertEquals(Path.of("/backup/f.jsonl"), config.inputPath)
    }

    @Test
    fun missingRequiredSettingsFailClosed() {
        for (key in listOf("FORTIS_NODES", "FORTIS_TLS_CERT", "FORTIS_TLS_KEY", "FORTIS_TLS_CA")) {
            val failure = assertFailsWith<IllegalArgumentException>("$key should be required") {
                BackupConfig.fromEnv(env() - key)
            }
            assertContains(failure.message.orEmpty(), key)
        }
    }

    @Test
    fun invalidNodesAndNodeIdAreRejected() {
        assertFailsWith<IllegalArgumentException> {
            BackupConfig.fromEnv(env("FORTIS_NODES" to "not-a-pair"))
        }
        assertFailsWith<IllegalArgumentException> {
            BackupConfig.fromEnv(env("FORTIS_NODES" to "a=host:notaport"))
        }
        assertFailsWith<IllegalArgumentException> {
            BackupConfig.fromEnv(env("FORTIS_NODES" to "a=127.0.0.1:7443", "FORTIS_NODE_ID" to "b"))
        }
    }
}
