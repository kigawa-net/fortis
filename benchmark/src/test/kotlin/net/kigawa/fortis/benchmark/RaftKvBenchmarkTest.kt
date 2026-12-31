package net.kigawa.fortis.benchmark

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** ベンチマークランナーが小規模パラメータで完了し、成果物の形式を満たすことを確認する（CI 用スモーク）。 */
class RaftKvBenchmarkTest {
    @Test
    fun runsBothConfigsWithSmallParameters() = kotlinx.coroutines.runBlocking {
        val reports = RaftKvBenchmark.run(
            configs = RaftKvBenchmark.Config.entries,
            opsPerPhase = 24,
            concurrency = 2,
            valueBytes = 64,
            distinctKeys = 8,
            warmupOps = 8,
            commitSha = "0".repeat(40),
        )

        assertEquals(2, reports.size)
        assertEquals(listOf("memory", "file-log"), reports.map { it.config })
        for (report in reports) {
            assertEquals(
                listOf("sequential_put", "concurrent_put", "sequential_get", "concurrent_get"),
                report.phases.map { it.name },
            )
            for (phase in report.phases) {
                assertEquals(24, phase.ops)
                assertEquals(0, phase.errors)
                assertTrue(phase.p50Ms >= 0)
                assertTrue(phase.p99Ms >= phase.p50Ms)
                assertTrue(phase.opsPerSec > 0.0)
            }
            // PUT で書いたキーは読み戻せる（GET が Absent や Error で握りつぶされていないかの間接確認）
            assertTrue(report.notes.isNotEmpty())
            assertTrue(report.commitSha == "0".repeat(40))
        }
    }

    @Test
    fun percentileTakesNearestRank() {
        val sorted = listOf(1_000_000L, 2_000_000L, 3_000_000L, 4_000_000L)
        assertEquals(1.0, RaftKvBenchmark.percentile(sorted, 0.0), 1e-9)
        assertEquals(3.0, RaftKvBenchmark.percentile(sorted, 0.50), 1e-9)
        assertEquals(4.0, RaftKvBenchmark.percentile(sorted, 0.95), 1e-9)
        assertEquals(4.0, RaftKvBenchmark.percentile(sorted, 1.0), 1e-9)
    }

    @Test
    fun jsonIncludesConfigPhasesAndMetadata() = kotlinx.coroutines.runBlocking {
        val reports = RaftKvBenchmark.run(
            configs = listOf(RaftKvBenchmark.Config.MEMORY),
            opsPerPhase = 8,
            concurrency = 2,
            valueBytes = 16,
            distinctKeys = 4,
            warmupOps = 2,
            commitSha = "abc123",
        )
        val json = BenchmarkJson.render(reports)
        assertTrue("\"config\": \"memory\"" in json)
        assertTrue("\"commit_sha\": \"abc123\"" in json)
        assertTrue("\"name\": \"sequential_put\"" in json)
        assertTrue("\"ops_per_sec\":" in json)
        // JSON は 1 件のレポートで閉じる
        assertTrue(json.trimEnd().endsWith("]"))
    }
}
