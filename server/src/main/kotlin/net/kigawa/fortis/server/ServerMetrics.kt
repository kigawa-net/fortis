package net.kigawa.fortis.server

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.metrics.FortisMetrics
import net.kigawa.fortis.raft.metrics.InMemoryMetrics
import net.kigawa.fortis.raft.metrics.MetricsSnapshot
import net.kigawa.fortis.raft.metrics.RaftMetrics

/**
 * サーバのメトリクスを保持し、Prometheus の text 形式（0.0.4）で書き出す。
 *
 * - レンジごとに [FortisMetrics] を持ち、Raft ランタイムのカウンタ・ゲージを `range` ラベルで出す
 * - トランザクション計（`KvTransactionCoordinator` が記録する `raft.txn_*`）はノード単位なので
 *   `range` ラベルなしで出す
 * - KV API の要求数を `kind`（要求の型）と `response`（応答の型）で数える
 * - 型付きエラー（[KvResponse.Error]）は `fortis_kv_errors_total{kind,code}` でエラーコード別にも数える
 * - リーダー状態と readiness は書き出し時に [FortisKvServer] から聞いた値で出す
 *
 * 名前は `fortis_` + [RaftMetrics] の名前（`.` は `_`、カウンタは `_total` 付き）。
 */
internal class ServerMetrics(private val nodeId: String) {
    private val groups = LinkedHashMap<String, FortisMetrics>()
    private val transactions = InMemoryMetrics()
    private val requests = ConcurrentHashMap<String, LongAdder>()
    private val errors = ConcurrentHashMap<String, LongAdder>()

    /** トランザクション・コーディネーターに渡す [FortisMetrics]。`/metrics` にはノード単位で出る。 */
    val transactionMetrics: FortisMetrics
        get() = transactions

    /** レンジの Raft ランタイムに渡す [FortisMetrics] を作って登録する。 */
    @Synchronized
    fun register(rangeId: String): FortisMetrics = InMemoryMetrics().also { groups[rangeId] = it }

    /** KV API の要求と応答を 1 件数える。型付きエラーは [KvErrorCode] 別にも数える。 */
    fun countRequest(request: KvRequest, response: KvResponse) {
        val kind = request::class.simpleName ?: "Unknown"
        val result = response::class.simpleName ?: "Unknown"
        requests.computeIfAbsent("$kind/$result") { LongAdder() }.increment()
        if (response is KvResponse.Error) {
            errors.computeIfAbsent("$kind/${response.code.name}") { LongAdder() }.increment()
        }
    }

    /**
     * 現在値を Prometheus text 形式で返す。
     *
     * @param leader レンジ ID について、このノードがリーダーなら true
     * @param ready readiness（全レンジでリーダー）
     */
    suspend fun render(
        leader: (String) -> Boolean,
        ready: Boolean,
        info: Map<String, String> = emptyMap(),
    ): String {
        // register と同じ排他で登録済みの Group を取り出し、各スナップショットはロック外で取る
        val registered = synchronized(this) { groups.toList() }
        val snapshots = registered.associate { (rangeId, metrics) -> rangeId to metrics.snapshot() }
        val families = mutableListOf<Family>()
        for (spec in RAFT_METRICS) {
            families += Family(
                name = prometheusName(spec.source, spec.counter),
                type = if (spec.counter) "counter" else "gauge",
                help = spec.help,
                samples = snapshots.map { (rangeId, snapshot) ->
                    val values = if (spec.counter) snapshot.counters else snapshot.gauges
                    Sample(mapOf(RANGE_LABEL to rangeId), values[spec.source] ?: 0L)
                },
            )
        }
        // トランザクション計はレンジに属さないノード単位の値なので、range ラベルなしで出す
        val txnSnapshot = transactions.snapshot()
        for (spec in TXN_METRICS) {
            families += Family(
                name = prometheusName(spec.source, spec.counter),
                type = if (spec.counter) "counter" else "gauge",
                help = spec.help,
                samples = listOf(Sample(emptyMap(), txnSnapshot.counters[spec.source] ?: 0L)),
            )
        }
        // 表に無い名前も、記録されていれば同じ規則で出す（将来追加されるメトリクス取りこぼし防止）
        for (source in snapshots.values.flatMap { it.counters.keys + it.gauges.keys }.distinct().sorted()) {
            if (source in RAFT_SOURCES) continue
            val counter = snapshots.values.any { source in it.counters }
            families += Family(
                name = prometheusName(source, counter),
                type = if (counter) "counter" else "gauge",
                help = null,
                samples = snapshots.map { (rangeId, snapshot) ->
                    val values = if (counter) snapshot.counters else snapshot.gauges
                    Sample(mapOf(RANGE_LABEL to rangeId), values[source] ?: 0L)
                },
            )
        }
        val counted = requests.entries.sortedWith(compareBy({ it.key.substringBefore('/') }, { it.key.substringAfter('/') }))
        families += Family(
            name = "$PREFIX${KV_REQUESTS}_total",
            type = "counter",
            help = "KV API の要求数（kind=要求の型、response=応答の型）",
            samples = counted.map { (key, count) ->
                Sample(
                    mapOf(KIND_LABEL to key.substringBefore('/'), RESPONSE_LABEL to key.substringAfter('/')),
                    count.sum(),
                )
            },
        )
        val errorSamples = errors.entries
            .sortedWith(compareBy({ it.key.substringBefore('/') }, { it.key.substringAfter('/') }))
            .map { (key, count) ->
                Sample(
                    mapOf(KIND_LABEL to key.substringBefore('/'), CODE_LABEL to key.substringAfter('/')),
                    count.sum(),
                )
            }
        families += Family(
            name = "$PREFIX${KV_ERRORS}_total",
            type = "counter",
            help = "KV API の型付きエラー応答数（kind=要求の型、code=[KvErrorCode]。[KvResponse.Error] のみ）",
            samples = errorSamples,
        )
        families += Family(
            name = "$PREFIX${KV_IS_LEADER}",
            type = "gauge",
            help = "このノードがそのレンジのリーダーなら 1",
            samples = snapshots.keys.map { Sample(mapOf(RANGE_LABEL to it), if (leader(it)) 1L else 0L) },
        )
        families += Family(
            name = "$PREFIX${KV_READY}",
            type = "gauge",
            help = "全レンジでリーダーなら 1（`/ready` と同じ）",
            samples = listOf(Sample(emptyMap(), if (ready) 1L else 0L)),
        )
        families += Family(
            name = "$PREFIX${KV_INFO}",
            type = "gauge",
            help = "起動構成（常に 1）",
            samples = listOf(Sample(mapOf(NODE_LABEL to nodeId) + info, 1L)),
        )
        return PrometheusText.render(families)
    }

    private data class Spec(val source: String, val counter: Boolean, val help: String)

    private companion object {
        const val PREFIX = "fortis_"
        const val RANGE_LABEL = "range"
        const val NODE_LABEL = "node"
        const val KIND_LABEL = "kind"
        const val RESPONSE_LABEL = "response"
        const val KV_REQUESTS = "kv_requests"
        const val KV_ERRORS = "kv_errors"
        const val KV_IS_LEADER = "kv_is_leader"
        const val KV_READY = "kv_ready"
        const val KV_INFO = "kv_info"
        const val CODE_LABEL = "code"

        /** Raft ランタイムと applier が記録するメトリクス（range ラベル付き）。トランザクション系は [TXN_METRICS]。 */
        val RAFT_METRICS = listOf(
            Spec(RaftMetrics.APPLIED_ENTRIES, counter = true, help = "適用済みログエントリ数"),
            Spec(RaftMetrics.PROPOSALS_SUBMITTED, counter = true, help = "受理した提案数"),
            Spec(RaftMetrics.READ_INDEX_REQUESTS, counter = true, help = "ReadIndex 要求数"),
            Spec(RaftMetrics.SNAPSHOTS_TAKEN, counter = true, help = "取得したスナップショット数"),
            Spec(RaftMetrics.SNAPSHOTS_SENT, counter = true, help = "フォロワーへ送信したスナップショット数"),
            Spec(RaftMetrics.SNAPSHOTS_INSTALLED, counter = true, help = "フォロワーでインストールしたスナップショット数"),
            Spec(RaftMetrics.COMPACTIONS, counter = true, help = "ログ圧縮の実行回数"),
            Spec(RaftMetrics.LEADER_CHANGES, counter = true, help = "新リーダー就任の回数"),
            Spec(RaftMetrics.CURRENT_TERM, counter = false, help = "現在のターム"),
            Spec(RaftMetrics.COMMIT_INDEX, counter = false, help = "確定インデックス"),
            Spec(RaftMetrics.LAST_APPLIED, counter = false, help = "適用済みインデックス"),
            Spec(
                RaftMetrics.CURRENT_ROLE,
                counter = false,
                help = "現在のロール（${RaftMetrics.ROLE_FOLLOWER}=フォロワー、${RaftMetrics.ROLE_CANDIDATE}=候補者、${RaftMetrics.ROLE_LEADER}=リーダー）",
            ),
            Spec(RaftMetrics.REPLICATION_LAG, counter = false, help = "リーダーから見たフォロワーの最大複製遅延"),
            Spec(RaftMetrics.LOG_ENTRIES_APPENDED, counter = true, help = "追記したログエントリ数"),
            Spec(RaftMetrics.LOG_BYTES_WRITTEN, counter = true, help = "ログへ書き込んだバイト数"),
            Spec(RaftMetrics.LOG_FSYNCS, counter = true, help = "ログの fsync 実行回数"),
            Spec(RaftMetrics.LOG_TRUNCATIONS, counter = true, help = "ログの切り詰め回数"),
        )
        val RAFT_SOURCES = RAFT_METRICS.map { it.source }.toSet()

        /**
         * トランザクション計（range ラベルなしのノード単位）。サーバのコーディネーター
         * （`KvTransactionCoordinator`）が記録する 4 種。`raft.txn_recovered` は旧
         * `TxnCoordinator`（presumed-abort）用で、サーバでは使わない。
         */
        val TXN_METRICS = listOf(
            Spec(RaftMetrics.TXN_PREPARED, counter = true, help = "全参加者の prepare が成功したトランザクション数"),
            Spec(RaftMetrics.TXN_COMMITTED, counter = true, help = "確定したトランザクション数"),
            Spec(RaftMetrics.TXN_ABORTED, counter = true, help = "中断したトランザクション数"),
            Spec(RaftMetrics.TXN_LOCK_WAITS, counter = true, help = "トランザクションロックの取得待ちが発生した回数"),
        )

        fun prometheusName(source: String, counter: Boolean): String =
            PREFIX + source.replace('.', '_') + if (counter) "_total" else ""
    }
}

/** 同じ名前の時系列の集まり。[help] は無い場合がある。 */
internal data class Family(val name: String, val type: String, val help: String?, val samples: List<Sample>)

/** ラベル付きの測定値 1 件。 */
internal data class Sample(val labels: Map<String, String>, val value: Long)

/** Prometheus text 形式（0.0.4）の書き出し。サンプルが無い族は出力しない。 */
internal object PrometheusText {
    const val CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

    fun render(families: List<Family>): String = buildString {
        for (family in families) {
            if (family.samples.isEmpty()) continue
            family.help?.let { append("# HELP ").append(family.name).append(' ').append(escapeText(it)).append('\n') }
            append("# TYPE ").append(family.name).append(' ').append(family.type).append('\n')
            for (sample in family.samples) {
                append(family.name)
                if (sample.labels.isNotEmpty()) {
                    append('{')
                    append(sample.labels.entries.joinToString(",") { (name, value) -> "$name=\"${escapeLabel(value)}\"" })
                    append('}')
                }
                append(' ').append(sample.value).append('\n')
            }
        }
    }

    fun escapeLabel(value: String): String =
        value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")

    fun escapeText(value: String): String = value.replace("\\", "\\\\").replace("\n", "\\n")
}
