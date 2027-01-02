package net.kigawa.fortis.benchmark

import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.writeText

/**
 * [RaftKvBenchmark.Report] を機械可読な JSON に書き出す。依存を増やさないため手書きの最小構成。
 */
object BenchmarkJson {
    /** レポートを JSON 文字列にする。 */
    fun render(reports: List<RaftKvBenchmark.Report>): String = buildString {
        append("[\n")
        reports.forEachIndexed { reportIndex, report ->
            append("  {\n")
            append("    \"config\": \"${report.config}\",\n")
            append("    \"voters\": ${report.voters},\n")
            append("    \"durable_log\": ${report.durableLog},\n")
            append("    \"value_engine\": \"${report.valueEngine}\",\n")
            append("    \"started_at\": \"${report.startedAt}\",\n")
            append("    \"jvm_version\": \"${report.jvmVersion}\",\n")
            append("    \"os\": \"${escape(report.osName)}\",\n")
            append("    \"available_cores\": ${report.availableCores},\n")
            append("    \"payload_bytes\": ${report.payloadBytes},\n")
            append("    \"distinct_keys\": ${report.distinctKeys},\n")
            append("    \"ops_per_phase\": ${report.opsPerPhase},\n")
            append("    \"warmup_ops\": ${report.warmupOps},\n")
            append("    \"commit_sha\": \"${report.commitSha}\",\n")
            append("    \"workdir_root\": \"${escape(report.workdirRoot)}\",\n")
            append("    \"notes\": [")
            report.notes.forEachIndexed { index, note ->
                if (index > 0) append(", ")
                append("\"${escape(note)}\"")
            }
            append("],\n")
            append("    \"phases\": [\n")
            report.phases.forEachIndexed { phaseIndex, phase ->
                append("      {\n")
                append("        \"name\": \"${phase.name}\",\n")
                append("        \"ops\": ${phase.ops},\n")
                append("        \"errors\": ${phase.errors},\n")
                append("        \"concurrency\": ${phase.concurrency},\n")
                append("        \"p50_ms\": ${latency(phase.p50Ms)},\n")
                append("        \"p95_ms\": ${latency(phase.p95Ms)},\n")
                append("        \"p99_ms\": ${latency(phase.p99Ms)},\n")
                append("        \"max_ms\": ${latency(phase.maxMs)},\n")
                append("        \"ops_per_sec\": ${round(phase.opsPerSec)}\n")
                append("      }")
                append(if (phaseIndex < report.phases.lastIndex) ",\n" else "\n")
            }
            append("    ]\n")
            append("  }")
            append(if (reportIndex < reports.lastIndex) ",\n" else "\n")
        }
        append("]\n")
    }

    /** レポートを [path] に書き込む。親ディレクトリは作る。 */
    fun write(reports: List<RaftKvBenchmark.Report>, path: Path) {
        path.parent?.let { Files.createDirectories(it) }
        path.writeText(render(reports))
    }

    internal fun round(value: Double): String = String.format(java.util.Locale.ROOT, "%.2f", value)

    internal fun latency(value: Double): String = String.format(java.util.Locale.ROOT, "%.3f", value)

    private fun escape(value: String): String =
        value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")
}
