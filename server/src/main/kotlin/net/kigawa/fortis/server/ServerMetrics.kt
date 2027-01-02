package net.kigawa.fortis.server

import java.util.Locale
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
 * - 所要時間を渡された要求は `fortis_kv_request_duration_seconds` のヒストグラム（kind, response 別）に記録する
 * - リーダー状態と readiness は書き出し時に [FortisKvServer] から聞いた値で出す
 *
 * 名前は `fortis_` + [RaftMetrics] の名前（`.` は `_`、カウンタは `_total` 付き）。
 */
internal class ServerMetrics(private val nodeId: String) {
    private val groups = LinkedHashMap<String, FortisMetrics>()
    private val transactions = InMemoryMetrics()
    private val requests = ConcurrentHashMap<String, LongAdder>()
    private val errors = ConcurrentHashMap<String, LongAdder>()
    private val durations = ConcurrentHashMap<String, HistogramState>()

    /** トランザクション・コーディネーターに渡す [FortisMetrics]。`/metrics` にはノード単位で出る。 */
    val transactionMetrics: FortisMetrics
        get() = transactions

    /** レンジの Raft ランタイムに渡す [FortisMetrics] を作って登録する。 */
    @Synchronized
    fun register(rangeId: String): FortisMetrics = InMemoryMetrics().also { groups[rangeId] = it }

    /**
     * KV API の要求と応答を 1 件数える。型付きエラーは [KvErrorCode] 別にも数える。
     * [durationNanos] を渡した場合は所要時間のヒストグラムにも記録する。
     */
    fun countRequest(request: KvRequest, response: KvResponse, durationNanos: Long? = null) {
        val kind = request::class.simpleName ?: "Unknown"
        val result = response::class.simpleName ?: "Unknown"
        requests.computeIfAbsent("$kind/$result") { LongAdder() }.increment()
        if (response is KvResponse.Error) {
            errors.computeIfAbsent("$kind/${response.code.name}") { LongAdder() }.increment()
        }
        if (durationNanos != null) {
            durations.computeIfAbsent("$kind/$result") { HistogramState() }.observe(durationNanos)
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
                    Sample(mapOf(RANGE_LABEL to rangeId), (values[spec.source] ?: 0L).toDouble())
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
                samples = listOf(Sample(emptyMap(), (txnSnapshot.counters[spec.source] ?: 0L).toDouble())),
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
                    Sample(mapOf(RANGE_LABEL to rangeId), (values[source] ?: 0L).toDouble())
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
                    count.sum().toDouble(),
                )
            },
        )
        val errorSamples = errors.entries
            .sortedWith(compareBy({ it.key.substringBefore('/') }, { it.key.substringAfter('/') }))
            .map { (key, count) ->
                Sample(
                    mapOf(KIND_LABEL to key.substringBefore('/'), CODE_LABEL to key.substringAfter('/')),
                    count.sum().toDouble(),
                )
            }
        families += Family(
            name = "$PREFIX${KV_ERRORS}_total",
            type = "counter",
            help = "KV API の型付きエラー応答数（kind=要求の型、code=[KvErrorCode]。[KvResponse.Error] のみ）",
            samples = errorSamples,
        )
        val durationEntries = durations.entries
            .sortedWith(compareBy({ it.key.substringBefore('/') }, { it.key.substringAfter('/') }))
        if (durationEntries.isNotEmpty()) {
            families += Family(
                name = "$PREFIX$KV_REQUEST_DURATION_SECONDS",
                type = "histogram",
                help = "KV API 要求の処理時間（秒。kind=要求の型、response=応答の型。ReadIndex・合意・fsync を含む）",
                samples = histogramSamples(durationEntries),
            )
        }
        families += Family(
            name = "$PREFIX${KV_IS_LEADER}",
            type = "gauge",
            help = "このノードがそのレンジのリーダーなら 1",
            samples = snapshots.keys.map { Sample(mapOf(RANGE_LABEL to it), if (leader(it)) 1.0 else 0.0) },
        )
        families += Family(
            name = "$PREFIX${KV_READY}",
            type = "gauge",
            help = "全レンジでリーダーなら 1（`/ready` と同じ）",
            samples = listOf(Sample(emptyMap(), if (ready) 1.0 else 0.0)),
        )
        families += Family(
            name = "$PREFIX${KV_INFO}",
            type = "gauge",
            help = "起動構成（常に 1）",
            samples = listOf(Sample(mapOf(NODE_LABEL to nodeId) + info, 1.0)),
        )
        return PrometheusText.render(families)
    }

    /** kind / response 別の所要時間ヒストグラムのサンプル（累積バケット・sum・count）を組み立てる。 */
    private fun histogramSamples(entries: List<Map.Entry<String, HistogramState>>): List<Sample> {
        val familyName = "$PREFIX$KV_REQUEST_DURATION_SECONDS"
        val samples = mutableListOf<Sample>()
        for ((key, state) in entries) {
            val kind = key.substringBefore('/')
            val response = key.substringAfter('/')
            var cumulative = 0L
            for (index in BUCKET_BOUNDS.indices) {
                cumulative += state.buckets[index].sum()
                samples += Sample(
                    linkedMapOf(KIND_LABEL to kind, RESPONSE_LABEL to response, LE_LABEL to BUCKET_LABELS[index]),
                    cumulative.toDouble(),
                    name = "${familyName}_bucket",
                )
            }
            cumulative += state.buckets.last().sum()
            samples += Sample(
                linkedMapOf(KIND_LABEL to kind, RESPONSE_LABEL to response, LE_LABEL to "+Inf"),
                cumulative.toDouble(),
                name = "${familyName}_bucket",
            )
            samples += Sample(
                linkedMapOf(KIND_LABEL to kind, RESPONSE_LABEL to response),
                state.sumNanos.sum() / 1_000_000_000.0,
                name = "${familyName}_sum",
            )
            samples += Sample(
                linkedMapOf(KIND_LABEL to kind, RESPONSE_LABEL to response),
                state.count.sum().toDouble(),
                name = "${familyName}_count",
            )
        }
        return samples
    }

    /** kind / response 別に所要時間（ナノ秒）をバケットへ数える。 */
    private class HistogramState {
        val buckets = Array(BUCKET_BOUNDS.size + 1) { LongAdder() }
        val sumNanos = LongAdder()
        val count = LongAdder()

        fun observe(durationNanos: Long) {
            var index = 0
            while (index < BUCKET_BOUNDS.size && durationNanos > (BUCKET_BOUNDS[index] * 1_000_000_000.0).toLong()) {
                index += 1
            }
            buckets[index].increment()
            sumNanos.add(durationNanos)
            count.increment()
        }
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
        const val KV_REQUEST_DURATION_SECONDS = "kv_request_duration_seconds"
        const val LE_LABEL = "le"
        const val KV_IS_LEADER = "kv_is_leader"
        const val KV_READY = "kv_ready"
        const val KV_INFO = "kv_info"
        const val CODE_LABEL = "code"

        /** 要求の処理時間ヒストグラムのバケット上限（秒）。最後の +Inf は [histogramSamples] が足す。 */
        val BUCKET_BOUNDS = doubleArrayOf(
            0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
        )
        val BUCKET_LABELS = BUCKET_BOUNDS.map { value ->
            String.format(Locale.ROOT, "%.6f", value).trimEnd('0').trimEnd('.')
        }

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

/**
 * ラベル付きの測定値 1 件。
 *
 * [name] を指定すると族の名前の代わりにその名前で出力する（ヒストグラムの `_bucket` など）。
 * 整数値は小数を付けずに、小数は末尾の 0 を落として出力する。
 */
internal data class Sample(
    val labels: Map<String, String>,
    val value: Double,
    val name: String? = null,
)

/** Prometheus text 形式（0.0.4）の書き出し。サンプルが無い族は出力しない。 */
internal object PrometheusText {
    const val CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

    fun render(families: List<Family>): String = buildString {
        for (family in families) {
            if (family.samples.isEmpty()) continue
            family.help?.let { append("# HELP ").append(family.name).append(' ').append(escapeText(it)).append('\n') }
            append("# TYPE ").append(family.name).append(' ').append(family.type).append('\n')
            for (sample in family.samples) {
                append(sample.name ?: family.name)
                if (sample.labels.isNotEmpty()) {
                    append('{')
                    append(sample.labels.entries.joinToString(",") { (name, value) -> "$name=\"${escapeLabel(value)}\"" })
                    append('}')
                }
                append(' ').append(formatValue(sample.value)).append('\n')
            }
        }
    }

    /** 整数なら小数点なし、そうでなければ小数 6 桁までで末尾の 0 を落とす。 */
    internal fun formatValue(value: Double): String {
        if (value.isFinite() && value == Math.floor(value) && Math.abs(value) < 1e15) {
            return value.toLong().toString()
        }
        return String.format(Locale.ROOT, "%.6f", value).trimEnd('0').trimEnd('.')
    }

    fun escapeLabel(value: String): String =
        value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")

    fun escapeText(value: String): String = value.replace("\\", "\\\\").replace("\n", "\\n")
}
