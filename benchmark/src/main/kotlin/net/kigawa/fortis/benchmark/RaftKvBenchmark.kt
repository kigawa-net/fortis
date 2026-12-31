package net.kigawa.fortis.benchmark

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.raft.FileRaftPersistentStateStore
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftPersistentState
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.KvService
import net.kigawa.fortis.raft.kv.SingleGroupKvService
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import java.nio.file.Files
import java.nio.file.Path
import kotlin.math.roundToLong

/**
 * 単一 Raft Group の KV API ベースライン計測ランナー（issue #58 の最小スライス）。
 *
 * 2 つの構成を**別々の実行として**計測し、混ぜて比較しない:
 * - `memory` : ログ・永続状態・KV エンジンがすべてメモリ（同期 I/O の影響が無い上限に近い値）
 * - `file-log` : Raft ログと term/vote だけ 1 提案ごとにディスクへ fsync する構成。KV エンジンはメモリ
 *
 * 計測は KV API（[SingleGroupKvService.handle]）越しに行う。3 voter・WAN・耐久 KV エンジンの
 * 計測と SLO の決定はこのランナーの対象外（docs/benchmark.md を参照）。
 */
object RaftKvBenchmark {
    /** 計測構成。 */
    enum class Config(val id: String) {
        MEMORY("memory"),
        FILE_LOG("file-log"),
        ;

        companion object {
            fun of(id: String): Config? = entries.firstOrNull { it.id == id }
        }
    }

    /** 1 フェーズの計測結果。レイテンシはミリ秒（小数。内部はナノ秒計測）。 */
    data class PhaseResult(
        val name: String,
        val ops: Int,
        val errors: Int,
        val concurrency: Int,
        val p50Ms: Double,
        val p95Ms: Double,
        val p99Ms: Double,
        val maxMs: Double,
        val opsPerSec: Double,
    )

    /** 実行環境と結果をまとめた機械可読な成果物。 */
    data class Report(
        val config: String,
        val startedAt: String,
        val jvmVersion: String,
        val osName: String,
        val availableCores: Int,
        val payloadBytes: Int,
        val distinctKeys: Int,
        val opsPerPhase: Int,
        val warmupOps: Int,
        val commitSha: String,
        val notes: List<String>,
        val phases: List<PhaseResult>,
    )

    private const val PRINCIPAL = "benchmark"

    /** 実行する。 */
    suspend fun run(
        configs: List<Config>,
        opsPerPhase: Int,
        concurrency: Int,
        valueBytes: Int,
        distinctKeys: Int,
        warmupOps: Int,
        commitSha: String,
    ): List<Report> {
        require(opsPerPhase > 0) { "ops must be positive" }
        require(concurrency > 0) { "concurrency must be positive" }
        require(valueBytes > 0) { "value-bytes must be positive" }
        require(distinctKeys > 0) { "keys must be positive" }
        return configs.map { config ->
            // memory 構成ではディスクを使わない。file-log 構成だけが workdir に log / state を書く
            val workdir = Files.createTempDirectory("fortis-benchmark-${config.id}-")
            val benchmark = SingleNodeBenchmark.open(config, workdir, valueBytes, distinctKeys)
            try {
                runPhases(benchmark, config, opsPerPhase, concurrency, warmupOps, commitSha)
            } finally {
                benchmark.close()
                Files.walk(workdir).use { paths ->
                    paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
                }
            }
        }
    }

    private suspend fun runPhases(
        benchmark: SingleNodeBenchmark,
        config: Config,
        opsPerPhase: Int,
        concurrency: Int,
        warmupOps: Int,
        commitSha: String,
    ): Report {
        // 慣らし運転: 測定対象外（JIT と内部状態の慣らし）
        repeat(warmupOps) { index -> benchmark.put("warmup", index) }

        val phases = listOf(
            runPhase("sequential_put", opsPerPhase, 1) { index -> benchmark.put("sp", index) },
            runPhase("concurrent_put", opsPerPhase, concurrency) { index -> benchmark.put("cp", index) },
            runPhase("sequential_get", opsPerPhase, 1) { index -> benchmark.get("sp", index) },
            runPhase("concurrent_get", opsPerPhase, concurrency) { index -> benchmark.get("cp", index) },
        )
        return Report(
            config = config.id,
            startedAt = java.time.Instant.now().toString(),
            jvmVersion = System.getProperty("java.version"),
            osName = "${System.getProperty("os.name")}/${System.getProperty("os.arch")}",
            availableCores = Runtime.getRuntime().availableProcessors(),
            payloadBytes = benchmark.valueBytes,
            distinctKeys = benchmark.distinctKeys,
            opsPerPhase = opsPerPhase,
            warmupOps = warmupOps,
            commitSha = commitSha,
            notes = listOf(
                "single voter, single group; the KV engine stays in memory in every config",
                "file-log fsyncs the raft log and term/vote per proposal; the value engine is not durable",
                "no SLO is derived from this artifact; record the environment together with results",
            ),
            phases = phases,
        )
    }

    private suspend fun runPhase(
        name: String,
        ops: Int,
        concurrency: Int,
        op: suspend (index: Int) -> KvResponse,
    ): PhaseResult {
        val start = System.nanoTime()
        val durations: List<Long> = if (concurrency == 1) {
            val single = ArrayList<Long>(ops)
            for (index in 0 until ops) {
                val began = System.nanoTime()
                val response = op(index)
                single.add(System.nanoTime() - began)
                check(response !is KvResponse.Error) { "unexpected error response: $response" }
            }
            single
        } else {
            // ワーカーへ round-robin で index を割り、キー空間の被りを避けつつ全 index を網羅する
            coroutineScope {
                (0 until concurrency).map { worker ->
                    async(Dispatchers.Default) {
                        val local = ArrayList<Long>(ops / concurrency + 1)
                        var index = worker
                        while (index < ops) {
                            val began = System.nanoTime()
                            val response = op(index)
                            local.add(System.nanoTime() - began)
                            check(response !is KvResponse.Error) { "unexpected error response: $response" }
                            index += concurrency
                        }
                        local
                    }
                }.awaitAll().flatten()
            }
        }
        val wallMs = (System.nanoTime() - start) / 1_000_000.0
        val sorted = durations.sorted()
        return PhaseResult(
            name = name,
            ops = ops,
            errors = 0,
            concurrency = concurrency,
            p50Ms = percentile(sorted, 0.50),
            p95Ms = percentile(sorted, 0.95),
            p99Ms = percentile(sorted, 0.99),
            maxMs = sorted.last() / 1_000_000.0,
            opsPerSec = ops * 1000.0 / wallMs,
        )
    }

    /** ソート済みのナノ秒列からパーセンタイルをミリ秒で返す。 */
    internal fun percentile(sortedNanos: List<Long>, quantile: Double): Double {
        require(sortedNanos.isNotEmpty())
        val position = ((sortedNanos.size - 1) * quantile).roundToLong().toInt()
        return sortedNanos[position.coerceIn(0, sortedNanos.lastIndex)] / 1_000_000.0
    }

    /** 1 構成 1 実行のベンチマーク対象。使い終わったら [close] で Raft を停止する。 */
    class SingleNodeBenchmark private constructor(
        private val runtime: RaftRuntime,
        val valueBytes: Int,
        val distinctKeys: Int,
    ) {
        private val service = SingleGroupKvService(runtime)
        private val payload = ByteArray(valueBytes) { (it % 251).toByte() }

        suspend fun put(tag: String, index: Int): KvResponse {
            val key = "bench/$tag/${index % distinctKeys}".encodeToByteArray()
            return service.handle(
                PRINCIPAL,
                KvRequest.Submit(
                    "req-put-$tag-$index",
                    KvConditionalBatch(emptyList(), listOf(KvMutation.Put(key, payload))),
                ),
            )
        }

        suspend fun get(tag: String, index: Int): KvResponse {
            val key = "bench/$tag/${index % distinctKeys}".encodeToByteArray()
            return service.handle(PRINCIPAL, KvRequest.GetWithRevision("req-get-$tag-$index", key))
        }

        suspend fun close() {
            runtime.stop()
        }

        companion object {
            /** 構成に応じて単一 voter の Raft Group を組み、即座にリーダーにする。`file-log` 構成は [workdir] に log と state を書く。 */
            suspend fun open(
                config: Config,
                workdir: Path,
                valueBytes: Int,
                distinctKeys: Int,
            ): SingleNodeBenchmark {
                val (log, store) = when (config) {
                    Config.MEMORY -> MemoryRaftLog() to MemoryRaftPersistentStateStore(RaftPersistentState(0))
                    Config.FILE_LOG -> FileRaftLog.open(workdir.resolve("raft.log").toFortisFile()) to
                        FileRaftPersistentStateStore(workdir.resolve("raft.state").toFortisFile())
                }
                val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
                val node = RaftNodeBuilder(
                    nodeId = "bench-1",
                    peerIds = emptySet(),
                    persistentStateStore = store,
                    volatileState = RaftVolatileState(),
                    log = log,
                    stateMachine = machine,
                ).build()
                val context = CoroutineScope(Dispatchers.Default + SupervisorJob()).coroutineContext
                val runtime = RaftRuntime(node, LocalRaftTransport(), context)
                runtime.start()
                // 単一 voter なので即座に選挙を決めてリーダーにする
                runtime.onElectionTimeout()
                return SingleNodeBenchmark(runtime, valueBytes, distinctKeys)
            }
        }
    }

    private fun Path.toFortisFile(): FortisFile = FortisFile(
        net.kigawa.fortis.io.fs.FsPath(
            elements = toAbsolutePath().map { net.kigawa.fortis.io.fs.FsPath.Element.Name(it.toString()) },
            isAbsolute = true,
        ),
    )
}
