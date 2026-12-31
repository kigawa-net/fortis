package net.kigawa.fortis.backup

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.Base64
import kotlin.io.path.bufferedReader
import kotlin.io.path.bufferedWriter
import kotlin.io.path.createParentDirectories
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

/**
 * ダンプ形式 `fortis-backup/1`（JSON Lines、UTF-8）。
 *
 * - 1 行目: ヘッダ（版・作成時刻・件数）
 * - 中間行: エントリ（key / value は base64、revision は取得時の版）
 * - 最終行: 完了マーカー（件数がヘッダと一致すること）
 *
 * revision は「取得時の版」の記録であり、リストアで再現される保証はない
 * （リストアは新しい版で書き直す）。値のバイト列が一致することが保証の内容。
 *
 * 複数レンジのサーバからは [revisions] にレンジ別の固定版を記録する（このとき
 * [revision] はその最大値）。単一レンジの Scan で取ったダンプは空のままで、旧 CLI との
 * 互換を保つ（旧 CLI が書いた `revisions` 無しのダンプもそのまま読める）。
 */
@Serializable
data class BackupHeader(
    val format: String = FORMAT,
    val mode: String = "full",
    val revision: Long,
    val nodeId: String,
    val createdAt: String,
    val count: Int,
    /** レンジ別の固定版。単一レンジの Scan で取ったダンプでは空。 */
    val revisions: Map<String, Long> = emptyMap(),
)

@Serializable
data class BackupEntry(
    val key: String,
    val value: String,
    val revision: Long,
)

@Serializable
data class BackupFooter(
    val format: String = FORMAT,
    val complete: Boolean = true,
    val count: Int,
)

const val FORMAT = "fortis-backup/1"

val BackupJson = Json { ignoreUnknownKeys = false; encodeDefaults = true }

fun ByteArray.toBase64(): String = Base64.getEncoder().encodeToString(this)

fun String.fromBase64(): ByteArray = try {
    Base64.getDecoder().decode(this)
} catch (cause: IllegalArgumentException) {
    throw IllegalArgumentException("invalid base64: ${cause.message}", cause)
}

/** ダンプ全体を読み、形式・件数・完了マーカーを検証して返す。 */
fun readBackup(path: Path): BackupFile {
    val lines = try {
        path.bufferedReader().readLines().filter { it.isNotBlank() }
    } catch (cause: Exception) {
        throw IllegalArgumentException("could not read backup file $path: ${cause.message}", cause)
    }
    require(lines.isNotEmpty()) { "backup file is empty: $path" }
    val header = try {
        BackupJson.decodeFromString<BackupHeader>(lines.first())
    } catch (cause: Exception) {
        throw IllegalArgumentException("invalid backup header in $path: ${cause.message}", cause)
    }
    require(header.format == FORMAT) { "unsupported backup format: ${header.format}" }
    val footer = try {
        BackupJson.decodeFromString<BackupFooter>(lines.last())
    } catch (cause: Exception) {
        throw IllegalArgumentException("invalid backup footer in $path: ${cause.message}", cause)
    }
    require(footer.format == FORMAT && footer.complete) { "backup is incomplete (no completion marker): $path" }
    val entries = lines.subList(1, lines.size - 1).mapIndexed { index, line ->
        try {
            BackupJson.decodeFromString<BackupEntry>(line)
        } catch (cause: Exception) {
            throw IllegalArgumentException("invalid backup entry at line ${index + 2} in $path", cause)
        }
    }
    require(entries.size == header.count) {
        "backup entry count ${entries.size} does not match header ${header.count}: $path"
    }
    require(footer.count == header.count) {
        "backup footer count ${footer.count} does not match header ${header.count}: $path"
    }
    for ((rangeId, pinned) in header.revisions) {
        require(rangeId.isNotBlank()) { "header has an empty rangeId in revisions: $path" }
        require(pinned >= 0) { "header has a negative revision for range $rangeId: $path" }
    }
    if (header.revisions.isNotEmpty()) {
        require(header.revision == header.revisions.values.max()) {
            "header revision ${header.revision} is not the max of revisions ${header.revisions}: $path"
        }
    }
    for ((index, entry) in entries.withIndex()) {
        val key = entry.key.fromBase64()
        val value = entry.value.fromBase64()
        require(key.isNotEmpty() && key.size <= 1024) { "entry $index has invalid key size: $path" }
        require(value.size <= (1 shl 20)) { "entry $index exceeds 1 MiB: $path" }
        require(entry.revision >= 0 && entry.revision <= header.revision) {
            "entry $index has revision ${entry.revision} outside dump revision ${header.revision}: $path"
        }
    }
    return BackupFile(header, entries)
}

data class BackupFile(val header: BackupHeader, val entries: List<BackupEntry>)

fun writeBackup(path: Path, header: BackupHeader, entries: List<BackupEntry>) {
    path.createParentDirectories()
    val tmp = path.resolveSibling("${path.fileName}.partial")
    try {
        tmp.bufferedWriter().use { out ->
            out.write(BackupJson.encodeToString(BackupHeader.serializer(), header))
            out.newLine()
            for (entry in entries) {
                out.write(BackupJson.encodeToString(BackupEntry.serializer(), entry))
                out.newLine()
            }
            out.write(BackupJson.encodeToString(BackupFooter.serializer(), BackupFooter(count = entries.size)))
            out.newLine()
        }
        Files.move(tmp, path)
    } finally {
        Files.deleteIfExists(tmp)
    }
}

fun nowIso(): String = Instant.now().toString()
