package net.kigawa.fortis.backup

import java.nio.file.Files
import kotlin.io.path.writeText
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * [VerifyRunner] が保存済みダンプを検証することを確認する。サーバは使わない。
 */
class BackupVerifyTest {
    @Test
    fun verifiesMultiRangeDump() {
        val directory = Files.createTempDirectory("fortis-verify-")
        val path = directory.resolve("dump.jsonl")
        try {
            writeBackup(
                path,
                BackupHeader(
                    revision = 9,
                    nodeId = "kv-server",
                    createdAt = "2026-12-31T00:00:00Z",
                    count = 2,
                    revisions = mapOf("right" to 9, "left" to 5),
                ),
                listOf(
                    BackupEntry("bGVmdC1rZXk=", "dmFs", 5),
                    BackupEntry("cmlnaHQta2V5", "dmFsMg==", 9),
                ),
            )

            val summary = VerifyRunner.run(path)

            assertEquals(9, summary.revision)
            assertEquals(2, summary.keys)
            assertEquals(listOf("left", "right"), summary.ranges)
            assertEquals("2026-12-31T00:00:00Z", summary.createdAt)
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun verifiesSingleRangeDumpWithoutRevisions() {
        val directory = Files.createTempDirectory("fortis-verify-")
        val path = directory.resolve("dump.jsonl")
        try {
            writeBackup(
                path,
                BackupHeader(
                    revision = 3,
                    nodeId = "kv-server",
                    createdAt = "2026-12-31T00:00:00Z",
                    count = 1,
                ),
                listOf(BackupEntry("a2V5", "dmFs", 3)),
            )

            val summary = VerifyRunner.run(path)

            assertEquals(3, summary.revision)
            assertEquals(1, summary.keys)
            assertTrue(summary.ranges.isEmpty())
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun rejectsDumpWithoutCompletionMarker() {
        val directory = Files.createTempDirectory("fortis-verify-")
        val path = directory.resolve("dump.jsonl")
        try {
            path.writeText(
                BackupJson.encodeToString(
                    BackupHeader.serializer(),
                    BackupHeader(revision = 1, nodeId = "kv-server", createdAt = "t", count = 1),
                ) + "\n" +
                    BackupJson.encodeToString(
                        BackupEntry.serializer(),
                        BackupEntry("a2V5", "dmFs", 1),
                    ) + "\n",
            )

            assertFailsWith<IllegalArgumentException> { VerifyRunner.run(path) }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun rejectsDumpWithFlippedByteInsideValue() {
        val directory = Files.createTempDirectory("fortis-verify-")
        val path = directory.resolve("dump.jsonl")
        try {
            writeBackup(
                path,
                BackupHeader(revision = 1, nodeId = "kv-server", createdAt = "t", count = 1),
                listOf(BackupEntry("a2V5", "dmFs", 1)),
            )
            // value の base64 の中身を 1 バイト書き換えて、値が黙って変わることを検出できるようにする
            val corrupted = Files.readAllBytes(path)
            val marker = "\"value\":\"dmFs\"".encodeToByteArray()
            val position = indexOf(corrupted, marker)
            assertTrue(position >= 0)
            corrupted[position + marker.size - 2] = 'X'.code.toByte()
            Files.write(path, corrupted)

            val failure = assertFailsWith<IllegalArgumentException> { VerifyRunner.run(path) }
            assertTrue(failure.message.orEmpty().contains("digest mismatch"))
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun verifiesLegacyDumpWithoutDigest() {
        val directory = Files.createTempDirectory("fortis-verify-")
        val path = directory.resolve("dump.jsonl")
        try {
            // 旧 CLI が書いた digest 無しのダンプ（構造検証のみで読める）
            path.writeText(
                "{" +
                    "\"format\":\"fortis-backup/1\",\"mode\":\"full\",\"revision\":5," +
                    "\"nodeId\":\"n1\",\"createdAt\":\"2026-01-01T00:00:00Z\",\"count\":1" +
                    "}\n" +
                    "{\"key\":\"aGVsbG8=\",\"value\":\"dmFsdWU=\",\"revision\":5}\n" +
                    "{\"format\":\"fortis-backup/1\",\"complete\":true,\"count\":1}\n",
            )

            val summary = VerifyRunner.run(path)

            assertEquals(5, summary.revision)
            assertEquals(1, summary.keys)
            assertTrue(summary.ranges.isEmpty())
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    @Test
    fun rejectsEmptyFile() {
        val directory = Files.createTempDirectory("fortis-verify-")
        val path = directory.resolve("dump.jsonl")
        try {
            assertFailsWith<IllegalArgumentException> { VerifyRunner.run(path) }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    private fun indexOf(data: ByteArray, pattern: ByteArray): Int {
        outer@ for (start in 0..data.size - pattern.size) {
            for (offset in pattern.indices) {
                if (data[start + offset] != pattern[offset]) continue@outer
            }
            return start
        }
        return -1
    }
}
