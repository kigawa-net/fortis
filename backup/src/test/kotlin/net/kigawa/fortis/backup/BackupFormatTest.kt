package net.kigawa.fortis.backup

import java.nio.file.Files
import kotlin.io.path.bufferedWriter
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** ダンプ形式の検証。複数レンジの `revisions` と、旧形式（revisions 無し）の互換性。 */
class BackupFormatTest {
    private fun header(revision: Long, revisions: Map<String, Long>) = BackupHeader(
        revision = revision,
        nodeId = "n1",
        createdAt = "2026-12-31T00:00:00Z",
        count = 1,
        revisions = revisions,
    )

    private fun file(path: java.nio.file.Path, header: BackupHeader) {
        writeBackup(path, header, listOf(BackupEntry("aGVsbG8=", "dmFsdWU=", revision = header.revision)))
    }

    /** 書き出し先は既存ファイルにできない（`Files.move` が上書きしない）ので、一時ディレクトリに作る。 */
    private fun newDump(): java.nio.file.Path {
        val directory = Files.createTempDirectory("fortis-backup-format-")
        return directory.resolve("dump.jsonl")
    }

    @Test
    fun revisionsRoundTrip() {
        val path = newDump()
        try {
            file(path, header(revision = 7, revisions = mapOf("left" to 3L, "right" to 7L)))
            val dump = readBackup(path)
            assertEquals(mapOf("left" to 3L, "right" to 7L), dump.header.revisions)
            assertEquals(7, dump.header.revision)
            assertEquals("hello", dump.entries.single().key.fromBase64().decodeToString())
        } finally {
            Files.deleteIfExists(path)
        }
    }

    @Test
    fun headerWithoutRevisionsIsStillReadable() {
        val path = newDump()
        try {
            Files.createDirectories(path.parent)
            path.bufferedWriter().use { out ->
                // 旧 CLI が書いた revisions 無しのヘッダ
                out.write(
                    "{" +
                        "\"format\":\"fortis-backup/1\",\"mode\":\"full\",\"revision\":5," +
                        "\"nodeId\":\"n1\",\"createdAt\":\"2026-01-01T00:00:00Z\",\"count\":1" +
                        "}",
                )
                out.newLine()
                out.write("{\"key\":\"aGVsbG8=\",\"value\":\"dmFsdWU=\",\"revision\":5}")
                out.newLine()
                out.write("{\"format\":\"fortis-backup/1\",\"complete\":true,\"count\":1}")
                out.newLine()
            }
            val dump = readBackup(path)
            assertEquals(emptyMap(), dump.header.revisions)
            assertEquals(1, dump.entries.size)
        } finally {
            Files.deleteIfExists(path)
        }
    }

    @Test
    fun headerRevisionMustBeTheMaxOfRevisions() {
        val path = newDump()
        try {
            file(path, header(revision = 3, revisions = mapOf("left" to 3L, "right" to 7L)))
            val failure = assertFailsWith<IllegalArgumentException> { readBackup(path) }
            assertTrue(failure.message.orEmpty().contains("max of revisions"))
        } finally {
            Files.deleteIfExists(path)
        }
    }

    @Test
    fun entryRevisionMustNotExceedHeaderRevision() {
        val path = newDump()
        try {
            writeBackup(path, header(revision = 7, revisions = mapOf("left" to 7L)), listOf(BackupEntry("aGVsbG8=", "dmFsdWU=", revision = 9)))
            val failure = assertFailsWith<IllegalArgumentException> { readBackup(path) }
            assertTrue(failure.message.orEmpty().contains("outside dump revision"))
        } finally {
            Files.deleteIfExists(path)
            path.parent?.let { Files.deleteIfExists(it) }
        }
    }
}
