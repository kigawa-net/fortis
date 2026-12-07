package net.kigawa.fortis.server

import java.nio.file.Path
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * KV サーバの起動設定。すべて環境変数から読む（コンテナ前提）。
 *
 * 必須: [dataDir] [nodeId] [tlsCertificatePath] [tlsPrivateKeyPath] [tlsCaPath] [allowedPrincipals]
 * 任意: [kvHost] [kvPort] [healthHost] [healthPort] [snapshotInterval]
 *
 * 必須項目が欠けている場合は fail-closed で [IllegalArgumentException] を投げる。
 */
data class ServerConfig(
    val dataDir: Path,
    val nodeId: String,
    val kvHost: String,
    val kvPort: Int,
    val healthHost: String,
    val healthPort: Int,
    val tlsCertificatePath: String,
    val tlsPrivateKeyPath: String,
    val tlsCaPath: String,
    val allowedPrincipals: Set<String>,
    val snapshotInterval: Duration,
) {
    companion object {
        const val DEFAULT_KV_HOST = "0.0.0.0"
        const val DEFAULT_KV_PORT = 7443
        const val DEFAULT_HEALTH_HOST = "0.0.0.0"
        const val DEFAULT_HEALTH_PORT = 8081
        val DEFAULT_SNAPSHOT_INTERVAL: Duration = 300.seconds

        fun fromEnv(env: Map<String, String> = System.getenv()): ServerConfig = ServerConfig(
            dataDir = Path.of(
                env.required("FORTIS_DATA_DIR") { "FORTIS_DATA_DIR is the writable replica directory" },
            ),
            nodeId = env.required("FORTIS_NODE_ID") {
                "FORTIS_NODE_ID identifies this node; it must match the fortis://raft/<nodeId> SAN of the server certificate"
            },
            kvHost = env["FORTIS_KV_HOST"]?.takeIf { it.isNotBlank() } ?: DEFAULT_KV_HOST,
            kvPort = env.port("FORTIS_KV_PORT", DEFAULT_KV_PORT),
            healthHost = env["FORTIS_HEALTH_HOST"]?.takeIf { it.isNotBlank() } ?: DEFAULT_HEALTH_HOST,
            healthPort = env.port("FORTIS_HEALTH_PORT", DEFAULT_HEALTH_PORT),
            tlsCertificatePath = env.required("FORTIS_TLS_CERT") {
                "FORTIS_TLS_CERT is the PEM server certificate chain (SAN fortis://raft/${
                    env["FORTIS_NODE_ID"] ?: "<nodeId>"
                })"
            },
            tlsPrivateKeyPath = env.required("FORTIS_TLS_KEY") {
                "FORTIS_TLS_KEY is the PEM PKCS#8 private key of FORTIS_TLS_CERT (unencrypted)"
            },
            tlsCaPath = env.required("FORTIS_TLS_CA") {
                "FORTIS_TLS_CA is the PEM CA that signs the client certificates"
            },
            allowedPrincipals = env.required("FORTIS_ALLOWED_PRINCIPALS") {
                "FORTIS_ALLOWED_PRINCIPALS is the comma-separated allow-list of KV client principals"
            }.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .toSet()
                .also { principals ->
                    require(principals.isNotEmpty()) {
                        "FORTIS_ALLOWED_PRINCIPALS must list at least one principal"
                    }
                },
            snapshotInterval = env.duration("FORTIS_SNAPSHOT_INTERVAL_SECONDS", DEFAULT_SNAPSHOT_INTERVAL),
        )

        private fun Map<String, String>.required(key: String, describe: () -> String): String {
            val value = this[key]?.takeIf { it.isNotBlank() }
                ?: throw IllegalArgumentException("${describe()} (set $key)")
            return value
        }

        private fun Map<String, String>.port(key: String, default: Int): Int {
            val raw = this[key]?.takeIf { it.isNotBlank() } ?: return default
            val port = raw.toIntOrNull()
            require(port != null && port in 1..65535) { "$key must be a port number in 1..65535: $raw" }
            return port
        }

        private fun Map<String, String>.duration(key: String, default: Duration): Duration {
            val raw = this[key]?.takeIf { it.isNotBlank() } ?: return default
            val seconds = raw.toLongOrNull()?.takeIf { it > 0 }
                ?: throw IllegalArgumentException("$key must be a positive integer (seconds): $raw")
            return seconds.seconds
        }
    }
}
