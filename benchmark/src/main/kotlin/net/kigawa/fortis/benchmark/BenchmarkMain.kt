package net.kigawa.fortis.benchmark

import kotlinx.coroutines.runBlocking
import java.nio.file.Paths

/**
 * ベンチマークの CLI エントリポイント。
 *
 * 使い方（docs/benchmark.md）:
 * ```
 * ./gradlew :benchmark:run --args="--ops 2000 --concurrency 4 --output bench-result.json"
 * ```
 *
 * コミット SHA は `FORTIS_BENCHMARK_COMMIT_SHA` 環境変数か `--commit-sha` で渡す。
 * 無い場合は実行時に `git rev-parse HEAD` を試す。
 */
suspend fun main(args: Array<String>) {
    val options = parseArgs(args)
    val configs = options.configId?.let { id ->
        listOf(RaftKvBenchmark.Config.of(id) ?: error("unknown config: $id (${RaftKvBenchmark.Config.ids()})"))
    } ?: RaftKvBenchmark.Config.entries
    val commitSha = options.commitSha
        ?: System.getenv("FORTIS_BENCHMARK_COMMIT_SHA")
        ?: readGitHead()
        ?: "unknown"

    val reports = RaftKvBenchmark.run(
        configs = configs,
        opsPerPhase = options.ops,
        concurrency = options.concurrency,
        valueBytes = options.valueBytes,
        distinctKeys = options.keys,
        warmupOps = options.warmup,
        commitSha = commitSha,
        workdirRoot = options.workdir?.let { Paths.get(it) },
    )
    val json = BenchmarkJson.render(reports)
    print(json)
    options.output?.let { path ->
        BenchmarkJson.write(reports, Paths.get(path))
        System.err.println("written: $path")
    }
}

private data class Options(
    val configId: String? = null,
    val ops: Int = 2000,
    val concurrency: Int = 4,
    val valueBytes: Int = 1024,
    val keys: Int = 1024,
    val warmup: Int = 64,
    val output: String? = null,
    val commitSha: String? = null,
    val workdir: String? = null,
)

private fun parseArgs(args: Array<String>): Options {
    var options = Options()
    var index = 0
    fun next(name: String): String {
        index += 1
        return args.getOrNull(index) ?: error("missing value for $name")
    }
    while (index < args.size) {
        when (args[index]) {
            "--config" -> options = options.copy(configId = next("--config"))
            "--ops" -> options = options.copy(ops = next("--ops").toInt())
            "--concurrency" -> options = options.copy(concurrency = next("--concurrency").toInt())
            "--value-bytes" -> options = options.copy(valueBytes = next("--value-bytes").toInt())
            "--keys" -> options = options.copy(keys = next("--keys").toInt())
            "--warmup" -> options = options.copy(warmup = next("--warmup").toInt())
            "--output" -> options = options.copy(output = next("--output"))
            "--commit-sha" -> options = options.copy(commitSha = next("--commit-sha"))
            "--workdir" -> options = options.copy(workdir = next("--workdir"))
            else -> error("unknown argument: ${args[index]}")
        }
        index += 1
    }
    return options
}

/** 実行ディレクトリが git リポジトリなら HEAD の SHA を返す。 */
private fun readGitHead(): String? = runCatching {
    val process = ProcessBuilder("git", "rev-parse", "HEAD")
        .redirectErrorStream(true)
        .start()
    val output = process.inputStream.readBytes().decodeToString().trim()
    process.waitFor()
    output.takeIf { process.exitValue() == 0 && output.matches(Regex("[0-9a-f]{40}")) }
}.getOrNull()
