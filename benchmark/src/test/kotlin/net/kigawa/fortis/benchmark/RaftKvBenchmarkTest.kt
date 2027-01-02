package net.kigawa.fortis.benchmark

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** ベンチマークランナーが小規模パラメータで完了し、成果物の形式を満たすことを確認する（CI 用スモーク）。 */
class RaftKvBenchmarkTest {
    @Test
    fun runsAllConfigsWithSmallParameters() = kotlinx.coroutines.runBlocking {
        val reports = RaftKvBenchmark.run(
            configs = RaftKvBenchmark.Config.entries,
            opsPerPhase = 24,
            concurrency = 2,
            valueBytes = 64,
            distinctKeys = 8,
            warmupOps = 8,
            commitSha = "0".repeat(40),
        )

        assertEquals(
            listOf("memory", "file-log", "memory-3voter", "file-log-3voter", "file-log-mvcc", "file-log-mvcc-3voter"),
            reports.map { it.config },
        )
        assertEquals(listOf(1, 1, 3, 3, 1, 3), reports.map { it.voters })
        assertEquals(listOf(false, true, false, true, true, true), reports.map { it.durableLog })
        assertEquals(
            listOf("memory", "memory", "memory", "memory", "mvcc-disk", "mvcc-disk"),
            reports.map { it.valueEngine },
        )
        for (report in reports) {
            assertEquals(
                listOf("sequential_put", "concurrent_put", "sequential_get", "concurrent_get"),
                report.phases.map { it.name },
            )
            for (phase in report.phases) {
                assertEquals(24, phase.ops)
                assertEquals(0, phase.errors)
                assertTrue(phase.p50Ms >= 0.0)
                assertTrue(phase.p99Ms >= phase.p50Ms)
                assertTrue(phase.opsPerSec > 0.0)
            }
            assertTrue(report.notes.isNotEmpty())
            assertTrue(report.commitSha == "0".repeat(40))
        }
        // 3 voter 構成だけがクォーラムと手動選挙について明記する
        val threeVoterNotes = reports.last().notes.joinToString("\n")
        assertTrue("quorum" in threeVoterNotes && "manual election" in threeVoterNotes)
        assertTrue(reports.first().notes.none { "quorum" in it })
    }

    @Test
    fun threeVoterReplicatesToFollowersThroughQuorum() = kotlinx.coroutines.runBlocking<Unit> {
        // リーダーへの PUT が過半数の承認を経てフォロワーまで複製されることを確認する
        val workdir = java.nio.file.Files.createTempDirectory("fortis-benchmark-test-3voter-")
        val group = RaftKvBenchmark.BenchmarkGroup.open(
            RaftKvBenchmark.Config.MEMORY_3_VOTER,
            workdir,
            valueBytes = 32,
            distinctKeys = 4,
        )
        try {
            val stored = group.put("quorum", 0)
            assertTrue(stored is net.kigawa.fortis.raft.kv.KvResponse.Stored, "unexpected: $stored")
            val read = group.get("quorum", 0)
            assertTrue(read is net.kigawa.fortis.raft.kv.KvResponse.Value, "unexpected: $read")
        } finally {
            group.close()
            java.nio.file.Files.walk(workdir).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { java.nio.file.Files.deleteIfExists(it) }
            }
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
        assertTrue("\"voters\": 1" in json)
        assertTrue("\"durable_log\": false" in json)
        assertTrue("\"value_engine\": \"memory\"" in json)
        assertTrue("\"commit_sha\": \"abc123\"" in json)
        assertTrue("\"name\": \"sequential_put\"" in json)
        assertTrue("\"ops_per_sec\":" in json)
        // JSON は 1 件のレポートで閉じる
        assertTrue(json.trimEnd().endsWith("]"))
    }
}
