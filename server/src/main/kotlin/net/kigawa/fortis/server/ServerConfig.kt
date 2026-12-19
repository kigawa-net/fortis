package net.kigawa.fortis.server

import java.nio.file.Path
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * KV サーバの起動設定。すべて環境変数から読む（コンテナ前提）。
 *
 * 必須: [dataDir] [nodeId] [tlsCertificatePath] [tlsPrivateKeyPath] [tlsCaPath] [allowedPrincipals]
 * 任意: [kvHost] [kvPort] [healthHost] [healthPort] [snapshotInterval] [peers] ほか Raft 関連
 *
 * 必須項目が欠けている場合は fail-closed で [IllegalArgumentException] を投げる。
 *
 * 単一ノード: `FORTIS_PEERS` を空にする（既定）。起動時に即座にリーダーになる。
 * 複数ノード: `FORTIS_PEERS` に自分以外の全 voter を `nodeId=host:port` で列挙する。
 * 各ノードはピア RPC（QUIC）を [peerPort] で待ち受け、選挙タイマでリーダーを選ぶ。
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
    /** Value を保持するエンジン: "mvcc"（既存）または "merkle"（重複排除型 Merkle Storage）。 */
    val valueEngine: String = DEFAULT_VALUE_ENGINE,
    val snapshotInterval: Duration,
    val peers: Map<String, Pair<String, Int>>,
    val peerHost: String,
    val peerPort: Int,
    val raftConnectTimeout: Duration,
    val raftRequestTimeout: Duration,
    val electionTimeoutMin: Duration,
    val electionTimeoutMax: Duration,
    val heartbeatInterval: Duration,
) {
    companion object {
        const val DEFAULT_KV_HOST = "0.0.0.0"
        const val DEFAULT_KV_PORT = 7443
        const val DEFAULT_HEALTH_HOST = "0.0.0.0"
        const val DEFAULT_HEALTH_PORT = 8081
        val DEFAULT_SNAPSHOT_INTERVAL: Duration = 300.seconds
        const val DEFAULT_VALUE_ENGINE: String = "mvcc"
        val VALUE_ENGINES: Set<String> = setOf("mvcc", "merkle")
        const val DEFAULT_PEER_HOST = "0.0.0.0"
        const val DEFAULT_PEER_PORT = 7444
        val DEFAULT_RAFT_CONNECT_TIMEOUT: Duration = 5.seconds
        val DEFAULT_RAFT_REQUEST_TIMEOUT: Duration = 2.seconds
        val DEFAULT_ELECTION_TIMEOUT_MIN: Duration = 150.milliseconds
        val DEFAULT_ELECTION_TIMEOUT_MAX: Duration = 300.milliseconds
        val DEFAULT_HEARTBEAT_INTERVAL: Duration = 50.milliseconds

        fun fromEnv(env: Map<String, String> = System.getenv()): ServerConfig {
            val nodeId = env.required("FORTIS_NODE_ID") {
                "FORTIS_NODE_ID identifies this node; it must match the fortis://raft/<nodeId> SAN of the server certificate"
            }
            val peers = parsePeers(env["FORTIS_PEERS"])
            require(nodeId !in peers) { "FORTIS_PEERS must not contain this node ($nodeId)" }
            val electionMin = env.millis("FORTIS_ELECTION_TIMEOUT_MIN_MS", DEFAULT_ELECTION_TIMEOUT_MIN)
            val electionMax = env.millis("FORTIS_ELECTION_TIMEOUT_MAX_MS", DEFAULT_ELECTION_TIMEOUT_MAX)
            require(electionMax >= electionMin) {
                "FORTIS_ELECTION_TIMEOUT_MAX_MS must not be less than FORTIS_ELECTION_TIMEOUT_MIN_MS"
            }
            val valueEngine = env["FORTIS_VALUE_ENGINE"]?.takeIf { it.isNotBlank() }?.lowercase()
                ?: DEFAULT_VALUE_ENGINE
            require(valueEngine in VALUE_ENGINES) {
                "FORTIS_VALUE_ENGINE must be one of ${VALUE_ENGINES.joinToString(", ")}"
            }
            val heartbeat = env.millis("FORTIS_HEARTBEAT_INTERVAL_MS", DEFAULT_HEARTBEAT_INTERVAL)
            if (peers.isNotEmpty()) {
                require(heartbeat < electionMin) {
                    "FORTIS_HEARTBEAT_INTERVAL_MS must be less than FORTIS_ELECTION_TIMEOUT_MIN_MS"
                }
            }
            return ServerConfig(
                dataDir = Path.of(
                    env.required("FORTIS_DATA_DIR") { "FORTIS_DATA_DIR is the writable replica directory" },
                ),
                nodeId = nodeId,
                kvHost = env["FORTIS_KV_HOST"]?.takeIf { it.isNotBlank() } ?: DEFAULT_KV_HOST,
                kvPort = env.port("FORTIS_KV_PORT", DEFAULT_KV_PORT),
                healthHost = env["FORTIS_HEALTH_HOST"]?.takeIf { it.isNotBlank() } ?: DEFAULT_HEALTH_HOST,
                healthPort = env.port("FORTIS_HEALTH_PORT", DEFAULT_HEALTH_PORT),
                tlsCertificatePath = env.required("FORTIS_TLS_CERT") {
                    "FORTIS_TLS_CERT is the PEM server certificate chain (SAN fortis://raft/$nodeId)"
                },
                tlsPrivateKeyPath = env.required("FORTIS_TLS_KEY") {
                    "FORTIS_TLS_KEY is the PEM PKCS#8 private key of FORTIS_TLS_CERT (unencrypted)"
                },
                tlsCaPath = env.required("FORTIS_TLS_CA") {
                    "FORTIS_TLS_CA is the PEM CA that signs the client certificates"
                },
                valueEngine = valueEngine,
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
                peers = peers,
                peerHost = env["FORTIS_PEER_HOST"]?.takeIf { it.isNotBlank() } ?: DEFAULT_PEER_HOST,
                peerPort = env.port("FORTIS_PEER_PORT", DEFAULT_PEER_PORT),
                raftConnectTimeout = env.millis("FORTIS_RAFT_CONNECT_TIMEOUT_MS", DEFAULT_RAFT_CONNECT_TIMEOUT),
                raftRequestTimeout = env.millis("FORTIS_RAFT_REQUEST_TIMEOUT_MS", DEFAULT_RAFT_REQUEST_TIMEOUT),
                electionTimeoutMin = electionMin,
                electionTimeoutMax = electionMax,
                heartbeatInterval = heartbeat,
            )
        }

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

        private fun Map<String, String>.millis(key: String, default: Duration): Duration {
            val raw = this[key]?.takeIf { it.isNotBlank() } ?: return default
            val millis = raw.toLongOrNull()?.takeIf { it > 0 }
                ?: throw IllegalArgumentException("$key must be a positive integer (milliseconds): $raw")
            return millis.milliseconds
        }

        private fun parsePeers(spec: String?): Map<String, Pair<String, Int>> {
            if (spec.isNullOrBlank()) return emptyMap()
            val peers = spec.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .associate { entry ->
                    val parts = entry.split('=', limit = 2)
                    require(parts.size == 2 && parts[0].isNotBlank() && parts[1].isNotBlank()) {
                        "FORTIS_PEERS must be nodeId=host:port pairs separated by commas: $entry"
                    }
                    val address = parts[1]
                    val separator = address.lastIndexOf(':')
                    require(separator > 0 && separator < address.length - 1) {
                        "peer address must be host:port: $address"
                    }
                    val port = address.substring(separator + 1).toIntOrNull()
                    require(port != null && port in 1..65535) { "invalid port in peer address: $address" }
                    parts[0] to (address.substring(0, separator) to port)
                }
            require(peers.isNotEmpty()) { "FORTIS_PEERS must list at least one peer when set" }
            require(peers.values.distinct().size == peers.size) {
                "FORTIS_PEERS must not contain duplicate addresses"
            }
            return peers
        }
    }
}
