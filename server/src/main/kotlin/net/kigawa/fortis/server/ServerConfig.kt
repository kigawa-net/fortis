package net.kigawa.fortis.server

import java.nio.file.Path
import net.kigawa.fortis.raft.sharding.KeyRange
import net.kigawa.fortis.raft.sharding.RangeTable
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * KV サーバの起動設定。すべて環境変数から読む（コンテナ前提）。
 *
 * 必須: [dataDir] [nodeId] [tlsCertificatePath] [tlsPrivateKeyPath] [tlsCaPath] [allowedPrincipals]
 * 任意: [kvHost] [kvPort] [healthHost] [healthPort] [snapshotInterval] [mvccGcRetainRevisions] [peers] [ranges] [metricsEnabled] [requestLogEnabled]
 * ほか Raft 関連
 *
 * 必須項目が欠けている場合は fail-closed で [IllegalArgumentException] を投げる。
 *
 * 単一ノード: `FORTIS_PEERS` を空にする（既定）。起動時に即座にリーダーになる。
 * 複数ノード: `FORTIS_PEERS` に自分以外の全 voter を `nodeId=host:port` で列挙する。
 * 各ノードはピア RPC（QUIC）を [peerPort] で待ち受け、選挙タイマでリーダーを選ぶ。
 *
 * 複数レンジ: `FORTIS_RANGES` に `rangeId=startHex..endHex` をカンマ区切りで列挙する
 * （先頭の start と末尾の end は省略可）。レンジごとに独立した Raft Group が起動する。
 * 未指定なら全キー範囲を担う単一レンジ `default` として起動する。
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
    /** Value を保持するエンジン: "mvcc"（メモリ、既定）、"mvcc-disk"（永続 MVCC、base + tail）、"merkle"（重複排除型 Merkle Storage）。 */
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
    /** 起動するレンジ構成。キー順に並び全域を覆う。既定は単一レンジ [DEFAULT_RANGE_ID]。 */
    val ranges: List<KeyRange> = listOf(KeyRange(DEFAULT_RANGE_ID, null, null)),
    /**
     * MVCC GC の保持窓（Raft log index の差）。スナップショット間隔ごとにリーダーが
     * `latest - retain` 未満を圧縮する境界をログで複製する。`-1` で無効。
     */
    val mvccGcRetainRevisions: Long = DEFAULT_MVCC_GC_RETAIN_REVISIONS,
    /** Prometheus text 形式のメトリクスを probe ポートの `GET /metrics` で出すか。既定は出す。 */
    val metricsEnabled: Boolean = true,
    /** KV API の要求単位の構造化ログ（`FORTIS_REQUEST_LOG`）を出すか。流量が多いため既定は出さない。 */
    val requestLogEnabled: Boolean = false,
) {
    companion object {
        const val DEFAULT_KV_HOST = "0.0.0.0"
        const val DEFAULT_KV_PORT = 7443
        const val DEFAULT_HEALTH_HOST = "0.0.0.0"
        const val DEFAULT_HEALTH_PORT = 8081
        val DEFAULT_SNAPSHOT_INTERVAL: Duration = 300.seconds
        const val VALUE_ENGINE_MVCC: String = "mvcc"
        const val VALUE_ENGINE_MVCC_DISK: String = "mvcc-disk"
        const val VALUE_ENGINE_MERKLE: String = "merkle"
        const val DEFAULT_VALUE_ENGINE: String = VALUE_ENGINE_MVCC
        val VALUE_ENGINES: Set<String> = setOf(VALUE_ENGINE_MVCC, VALUE_ENGINE_MVCC_DISK, VALUE_ENGINE_MERKLE)
        const val DEFAULT_MVCC_GC_RETAIN_REVISIONS: Long = 10_000

        /** MVCC 系（RangeScan と跨レンジ SubmitTxn に対応する）のエンジンか。 */
        fun isMvcc(valueEngine: String): Boolean =
            valueEngine == VALUE_ENGINE_MVCC || valueEngine == VALUE_ENGINE_MVCC_DISK
        const val DEFAULT_PEER_HOST = "0.0.0.0"
        const val DEFAULT_PEER_PORT = 7444
        val DEFAULT_RAFT_CONNECT_TIMEOUT: Duration = 5.seconds
        val DEFAULT_RAFT_REQUEST_TIMEOUT: Duration = 2.seconds
        val DEFAULT_ELECTION_TIMEOUT_MIN: Duration = 150.milliseconds
        val DEFAULT_ELECTION_TIMEOUT_MAX: Duration = 300.milliseconds
        val DEFAULT_HEARTBEAT_INTERVAL: Duration = 50.milliseconds
        const val DEFAULT_RANGE_ID = "default"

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
                ranges = parseRanges(env["FORTIS_RANGES"]),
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
                mvccGcRetainRevisions = env.long(
                    "FORTIS_MVCC_GC_RETAIN_REVISIONS",
                    DEFAULT_MVCC_GC_RETAIN_REVISIONS,
                    minimum = -1,
                ),
                peers = peers,
                peerHost = env["FORTIS_PEER_HOST"]?.takeIf { it.isNotBlank() } ?: DEFAULT_PEER_HOST,
                peerPort = env.port("FORTIS_PEER_PORT", DEFAULT_PEER_PORT),
                raftConnectTimeout = env.millis("FORTIS_RAFT_CONNECT_TIMEOUT_MS", DEFAULT_RAFT_CONNECT_TIMEOUT),
                raftRequestTimeout = env.millis("FORTIS_RAFT_REQUEST_TIMEOUT_MS", DEFAULT_RAFT_REQUEST_TIMEOUT),
                electionTimeoutMin = electionMin,
                electionTimeoutMax = electionMax,
                heartbeatInterval = heartbeat,
                metricsEnabled = env.flag("FORTIS_METRICS", true),
                requestLogEnabled = env.flag("FORTIS_REQUEST_LOG", false),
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

        /** 真偽値。`true/1/yes/on` と `false/0/no/off`（大文字小文字は問わない）を受け付ける。 */
        private fun Map<String, String>.flag(key: String, default: Boolean): Boolean {
            val raw = this[key]?.takeIf { it.isNotBlank() } ?: return default
            return when (raw.lowercase()) {
                "true", "1", "yes", "on" -> true
                "false", "0", "no", "off" -> false
                else -> throw IllegalArgumentException("$key must be a boolean (true/false): $raw")
            }
        }

        private fun Map<String, String>.millis(key: String, default: Duration): Duration {
            val raw = this[key]?.takeIf { it.isNotBlank() } ?: return default
            val millis = raw.toLongOrNull()?.takeIf { it > 0 }
                ?: throw IllegalArgumentException("$key must be a positive integer (milliseconds): $raw")
            return millis.milliseconds
        }

        private fun Map<String, String>.long(key: String, default: Long, minimum: Long): Long {
            val raw = this[key]?.takeIf { it.isNotBlank() } ?: return default
            val value = raw.toLongOrNull()
                ?: throw IllegalArgumentException("$key must be an integer: $raw")
            require(value >= minimum) { "$key must be >= $minimum: $raw" }
            return value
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

        /**
         * `FORTIS_RANGES` を `rangeId=startHex..endHex` のカンマ区切りとして解釈する。
         * 未指定なら単一レンジ `default`。隣接・重複・ギャップ・全域カバーは [RangeTable] で検証する。
         */
        fun parseRanges(spec: String?): List<KeyRange> {
            if (spec.isNullOrBlank()) return listOf(KeyRange(DEFAULT_RANGE_ID, null, null))
            val ranges = spec.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .map { entry ->
                    val idAndBounds = entry.split('=', limit = 2)
                    require(idAndBounds.size == 2 && idAndBounds[0].isNotBlank()) {
                        "FORTIS_RANGES must be rangeId=startHex..endHex pairs separated by commas: $entry"
                    }
                    val rangeId = idAndBounds[0].trim()
                    require(rangeId != "." && rangeId != ".." && '/' !in rangeId && '\\' !in rangeId) {
                        "FORTIS_RANGES rangeId must be a single path segment: $rangeId"
                    }
                    val bounds = idAndBounds[1].split("..", limit = 2)
                    require(bounds.size == 2) { "FORTIS_RANGES bounds must be startHex..endHex: $entry" }
                    KeyRange(
                        rangeId,
                        hex(bounds[0].trim()),
                        hex(bounds[1].trim()),
                    )
                }
            require(ranges.isNotEmpty()) { "FORTIS_RANGES must list at least one range when set" }
            try {
                RangeTable(ranges)
            } catch (invalid: IllegalArgumentException) {
                throw IllegalArgumentException("FORTIS_RANGES must cover the key space: ${invalid.message}", invalid)
            }
            return ranges
        }

        private fun hex(value: String): ByteArray? {
            if (value.isEmpty()) return null
            require(value.length % 2 == 0 && value.all { it in '0'..'9' || it.lowercaseChar() in 'a'..'f' }) {
                "FORTIS_RANGES bound must be a hex string: $value"
            }
            return ByteArray(value.length / 2) { index -> value.substring(index * 2, index * 2 + 2).toInt(16).toByte() }
        }
    }
}
