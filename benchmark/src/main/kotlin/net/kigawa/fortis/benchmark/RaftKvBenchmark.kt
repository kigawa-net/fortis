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
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.FileRaftLog
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.FileMvccStorageEngine
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import net.kigawa.fortis.storage.engine.mvcc.RaftManagedMvccEngine
import java.nio.file.Files
import java.nio.file.Path
import kotlin.math.roundToLong

/**
 * 単一 Raft Group の KV API ベースライン計測ランナー（issue #58 の最小スライス）。
 *
 * 構成ごとに**別々の実行として**計測し、混ぜて比較しない:
 * - `memory` / `file-log` : 単一 voter。後者は Raft ログと term/vote だけ 1 提案ごとに fsync する
 * - `memory-3voter` / `file-log-3voter` : 同一プロセス内の 3 voter（[LocalRaftTransport]）。
 *   過半数の承認で確定する**本物の合意パス**を、ネットワーク（QUIC）を介さずに計測する
 * - `file-log-mvcc` / `file-log-mvcc-3voter` : 上記の `file-log*` に加えて KV エンジンも
 *   永続 MVCC（[FileMvccStorageEngine]、base + tail、書き込みごとに sync）にする
 *
 * タイマーは動かさず、選挙は 1 回だけ手動で起こす（ハートビート無し）。
 * WAN・QUIC と SLO の決定は対象外（docs/benchmark.md）。
 */
object RaftKvBenchmark {
    /** 計測構成。[voters]・[durableLog]・[durableValue] は成果物にも載せる。 */
    enum class Config(
        val id: String,
        val voters: Int,
        val durableLog: Boolean,
        val durableValue: Boolean,
    ) {
        MEMORY("memory", voters = 1, durableLog = false, durableValue = false),
        FILE_LOG("file-log", voters = 1, durableLog = true, durableValue = false),
        MEMORY_3_VOTER("memory-3voter", voters = 3, durableLog = false, durableValue = false),
        FILE_LOG_3_VOTER("file-log-3voter", voters = 3, durableLog = true, durableValue = false),
        FILE_LOG_MVCC("file-log-mvcc", voters = 1, durableLog = true, durableValue = true),
        FILE_LOG_MVCC_3_VOTER("file-log-mvcc-3voter", voters = 3, durableLog = true, durableValue = true),
        ;

        /** 成果物に載せる KV エンジン種別。 */
        val valueEngine: String get() = if (durableValue) "mvcc-disk" else "memory"

        companion object {
            fun of(id: String): Config? = entries.firstOrNull { it.id == id }

            fun ids(): String = entries.joinToString(" / ") { it.id }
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
        val voters: Int,
        val durableLog: Boolean,
        val valueEngine: String,
        val startedAt: String,
        val jvmVersion: String,
        val osName: String,
        val availableCores: Int,
        val payloadBytes: Int,
        val distinctKeys: Int,
        val opsPerPhase: Int,
        val warmupOps: Int,
        val commitSha: String,
        val workdirRoot: String,
        val notes: List<String>,
        val phases: List<PhaseResult>,
    )

    private const val PRINCIPAL = "benchmark"

    /** 実行する。[workdirRoot] を渡すとその下に構成ごとの作業ディレクトリを作る（既定はシステムの一時領域）。 */
    suspend fun run(
        configs: List<Config>,
        opsPerPhase: Int,
        concurrency: Int,
        valueBytes: Int,
        distinctKeys: Int,
        warmupOps: Int,
        commitSha: String,
        workdirRoot: Path? = null,
    ): List<Report> {
        require(opsPerPhase > 0) { "ops must be positive" }
        require(concurrency > 0) { "concurrency must be positive" }
        require(valueBytes > 0) { "value-bytes must be positive" }
        require(distinctKeys > 0) { "keys must be positive" }
        workdirRoot?.let { Files.createDirectories(it) }
        val workdirLabel = workdirRoot?.toAbsolutePath().toString() ?: "system temp"
        return configs.map { config ->
            // ログを永続化する構成だけが workdir に log / state を書く
            val workdir = if (workdirRoot == null) {
                Files.createTempDirectory("fortis-benchmark-${config.id}-")
            } else {
                Files.createTempDirectory(workdirRoot, "fortis-benchmark-${config.id}-")
            }
            val benchmark = BenchmarkGroup.open(config, workdir, valueBytes, distinctKeys)
            try {
                runPhases(benchmark, config, opsPerPhase, concurrency, warmupOps, commitSha, workdirLabel)
            } finally {
                benchmark.close()
                Files.walk(workdir).use { paths ->
                    paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
                }
            }
        }
    }

    private suspend fun runPhases(
        benchmark: BenchmarkGroup,
        config: Config,
        opsPerPhase: Int,
        concurrency: Int,
        warmupOps: Int,
        commitSha: String,
        workdirRoot: String,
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
            voters = config.voters,
            durableLog = config.durableLog,
            valueEngine = config.valueEngine,
            startedAt = java.time.Instant.now().toString(),
            jvmVersion = System.getProperty("java.version"),
            osName = "${System.getProperty("os.name")}/${System.getProperty("os.arch")}",
            availableCores = Runtime.getRuntime().availableProcessors(),
            payloadBytes = benchmark.valueBytes,
            distinctKeys = benchmark.distinctKeys,
            opsPerPhase = opsPerPhase,
            warmupOps = warmupOps,
            commitSha = commitSha,
            workdirRoot = workdirRoot,
            notes = notesFor(config),
            phases = phases,
        )
    }

    /** 構成の解釈に必要な固定文言。数値は構成間で比較しない方針もここに書く。 */
    private fun notesFor(config: Config): List<String> = buildList {
        add("single group, ${config.voters} voter(s)")
        if (config.durableValue) {
            add("the MVCC value engine is persisted to base + tail files and fsynced on every apply")
        } else {
            add("the KV engine stays in memory")
        }
        if (config.durableLog) {
            add("the raft log and term/vote are fsynced on every append and vote")
            if (!config.durableValue) add("the value engine is not durable")
        } else {
            add("the raft log and term/vote are not persisted; no fsync is involved")
        }
        if (config.voters > 1) {
            add("voters run in one process over LocalRaftTransport: quorum agreement without QUIC or a network")
            add("timers are not driven: one manual election, no heartbeats, followers never time out")
        }
        add("no SLO is derived from this artifact; record the environment together with results")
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

    /** 1 構成 1 実行のベンチマーク対象。要求は先頭ノード（リーダー）へ送る。使い終わったら [close] で Raft を停止する。 */
    class BenchmarkGroup private constructor(
        private val runtimes: List<RaftRuntime>,
        private val durableEngines: List<FileMvccStorageEngine>,
        leader: RaftRuntime,
        val valueBytes: Int,
        val distinctKeys: Int,
    ) {
        private val service = SingleGroupKvService(leader)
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
            runtimes.forEach { it.stop() }
            durableEngines.forEach { it.close() }
        }

        companion object {
            /**
             * 構成に応じて Raft Group を組み、先頭ノードをリーダーにする。
             * ログを永続化する構成は [workdir] のノード別ディレクトリに log と state を書く。
             * KV エンジンが永続の構成は同じノードディレクトリの `mvcc/` に base と tail を書く。
             * タイマーは動かさず、選挙は先頭ノードの [RaftRuntime.onElectionTimeout] を 1 回だけ呼んで決める。
             */
            suspend fun open(
                config: Config,
                workdir: Path,
                valueBytes: Int,
                distinctKeys: Int,
            ): BenchmarkGroup {
                val transport = LocalRaftTransport()
                val nodeIds = (1..config.voters).map { "bench-$it" }
                val context = CoroutineScope(Dispatchers.Default + SupervisorJob()).coroutineContext
                val built = nodeIds.map { nodeId ->
                    buildRuntime(config, nodeId, nodeIds, workdir, transport, context)
                }
                val runtimes = built.map { it.first }
                val durableEngines = built.mapNotNull { it.second }
                // 全ノードの生成後に登録する（転送先は実行中の runtime を参照するため）
                nodeIds.zip(runtimes).forEach { (nodeId, runtime) -> transport.register(nodeId, runtime) }
                runtimes.forEach { it.start() }
                val leader = runtimes.first()
                leader.onElectionTimeout()
                check(leader.currentNode is LeaderNode) {
                    "leader election did not complete for ${config.id}: ${leader.currentNode}"
                }
                return BenchmarkGroup(runtimes, durableEngines, leader, valueBytes, distinctKeys)
            }

            /** ノードの runtime と、永続 KV エンジンを使う場合のそのエンジンを返す。 */
            private suspend fun buildRuntime(
                config: Config,
                nodeId: String,
                nodeIds: List<String>,
                workdir: Path,
                transport: LocalRaftTransport,
                context: kotlin.coroutines.CoroutineContext,
            ): Pair<RaftRuntime, FileMvccStorageEngine?> {
                val nodeDir = workdir.resolve(nodeId).also { Files.createDirectories(it) }
                val (log, store) = if (config.durableLog) {
                    FileRaftLog.open(nodeDir.resolve("raft.log").toFortisFile()) to
                        FileRaftPersistentStateStore(nodeDir.resolve("raft.state").toFortisFile())
                } else {
                    MemoryRaftLog() to MemoryRaftPersistentStateStore(RaftPersistentState(0))
                }
                val durableEngine = if (config.durableValue) {
                    val mvccDir = nodeDir.resolve("mvcc").also { Files.createDirectories(it) }
                    FileMvccStorageEngine.open(
                        mvccDir.resolve("base").toFortisFile(),
                        mvccDir.resolve("tail").toFortisFile(),
                    )
                } else {
                    null
                }
                val engine: RaftManagedMvccEngine = durableEngine ?: MemoryMvccStorageEngine()
                val machine = StorageEngineStateMachine(engine)
                val node = RaftNodeBuilder(
                    nodeId = nodeId,
                    peerIds = nodeIds.filter { it != nodeId }.toSet(),
                    persistentStateStore = store,
                    volatileState = RaftVolatileState(),
                    log = log,
                    stateMachine = machine,
                ).build()
                return RaftRuntime(node, transport, context) to durableEngine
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
