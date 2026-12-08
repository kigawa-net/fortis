package net.kigawa.fortis.backup

import java.nio.file.Path
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * バックアップ / リストアの起動設定。すべて環境変数から読む。
 *
 * 必須: [nodes] [tlsCertificatePath] [tlsPrivateKeyPath] [tlsCaPath]
 * backup は [outputPath]、restore は [inputPath] も必須。
 */
data class BackupConfig(
    val nodes: Map<String, Pair<String, Int>>,
    val nodeId: String,
    val tlsCertificatePath: String,
    val tlsPrivateKeyPath: String,
    val tlsCaPath: String,
    val prefix: ByteArray,
    val pageSize: Int,
    val outputPath: Path?,
    val inputPath: Path?,
    val connectTimeout: Duration,
    val requestTimeout: Duration,
) {
    companion object {
        fun fromEnv(env: Map<String, String> = System.getenv()): BackupConfig {
            val nodes = parseNodes(
                env["FORTIS_NODES"]?.takeIf { it.isNotBlank() }
                    ?: throw IllegalArgumentException("FORTIS_NODES is required (nodeId=host:port,...)"),
            )
            val nodeId = env["FORTIS_NODE_ID"]?.takeIf { it.isNotBlank() } ?: nodes.keys.first()
            require(nodeId in nodes) { "FORTIS_NODE_ID $nodeId is not listed in FORTIS_NODES" }
            val prefix = env["FORTIS_BACKUP_PREFIX"]?.encodeToByteArray() ?: ByteArray(0)
            require(prefix.size <= 1024) { "FORTIS_BACKUP_PREFIX must be at most 1024 bytes" }
            val pageSize = env["FORTIS_BACKUP_PAGE_SIZE"]?.takeIf { it.isNotBlank() }?.toIntOrNull()
                ?: 500
            require(pageSize in 1..1000) { "FORTIS_BACKUP_PAGE_SIZE must be in 1..1000" }
            return BackupConfig(
                nodes = nodes,
                nodeId = nodeId,
                tlsCertificatePath = env.required("FORTIS_TLS_CERT"),
                tlsPrivateKeyPath = env.required("FORTIS_TLS_KEY"),
                tlsCaPath = env.required("FORTIS_TLS_CA"),
                prefix = prefix,
                pageSize = pageSize,
                outputPath = env["FORTIS_BACKUP_OUTPUT"]?.takeIf { it.isNotBlank() }?.let(Path::of),
                inputPath = env["FORTIS_BACKUP_INPUT"]?.takeIf { it.isNotBlank() }?.let(Path::of),
                connectTimeout = env.duration("FORTIS_CONNECT_TIMEOUT_MS", 5_000.milliseconds),
                requestTimeout = env.duration("FORTIS_REQUEST_TIMEOUT_MS", 30_000.milliseconds),
            )
        }

        private fun Map<String, String>.required(key: String): String =
            this[key]?.takeIf { it.isNotBlank() }
                ?: throw IllegalArgumentException("$key is required")

        private fun Map<String, String>.duration(key: String, default: Duration): Duration {
            val raw = this[key]?.takeIf { it.isNotBlank() } ?: return default
            val millis = raw.toLongOrNull()?.takeIf { it > 0 }
                ?: throw IllegalArgumentException("$key must be a positive integer (milliseconds): $raw")
            return millis.milliseconds
        }

        private fun parseNodes(spec: String): Map<String, Pair<String, Int>> {
            val nodes = spec.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .associate { entry ->
                    val parts = entry.split('=', limit = 2)
                    require(parts.size == 2 && parts[0].isNotBlank() && parts[1].isNotBlank()) {
                        "FORTIS_NODES must be nodeId=host:port pairs separated by commas: $entry"
                    }
                    val address = parts[1]
                    val separator = address.lastIndexOf(':')
                    require(separator > 0 && separator < address.length - 1) {
                        "node address must be host:port: $address"
                    }
                    val port = address.substring(separator + 1).toIntOrNull()
                    require(port != null && port in 1..65535) { "invalid port in node address: $address" }
                    parts[0] to (address.substring(0, separator) to port)
                }
            require(nodes.isNotEmpty()) { "FORTIS_NODES must list at least one node" }
            require(nodes.values.distinct().size == nodes.size) {
                "FORTIS_NODES must not contain duplicate addresses"
            }
            return nodes
        }
    }
}
