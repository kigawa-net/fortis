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
 * - 最終行: 完了マーカー（件数がヘッダと一致すること。先頭行から最終行の直前までの
 *   SHA-256 ダイジェスト [BackupFooter.digest] を持つ）
 *
 * revision は「取得時の版」の記録であり、リストアで再現される保証はない
 * （リストアは新しい版で書き直す）。値のバイト列が一致することが保証の内容。
 *
 * 複数レンジのサーバからは [revisions] にレンジ別の固定版を記録する（このとき
 * [revision] はその最大値）。単一レンジの Scan で取ったダンプは空のままで、旧 CLI との
 * 互換を保つ（旧 CLI が書いた `revisions` 無しのダンプもそのまま読める）。
 * ダイジェストを持たない旧ダンプも読める（その場合は構造検証のみ。値の一致は
 * リストア時の照合で保証する）。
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
    /** 先頭行からこの行の直前までの SHA-256。旧 CLI のダンプでは null。 */
    val digest: String? = null,
)

const val FORMAT = "fortis-backup/1"

val BackupJson = Json { ignoreUnknownKeys = false; encodeDefaults = true }

fun ByteArray.toBase64(): String = Base64.getEncoder().encodeToString(this)

fun String.fromBase64(): ByteArray = try {
    Base64.getDecoder().decode(this)
} catch (cause: IllegalArgumentException) {
    throw IllegalArgumentException("invalid base64: ${cause.message}", cause)
}

/** ダンプ全体を読み、形式・件数・完了マーカー・ダイジェストを検証して返す。 */
fun readBackup(path: Path): BackupFile {
    // ダイジェスト検証のために改行を含むバイト列を正確に保持する
    val text = try {
        path.bufferedReader().readText()
    } catch (cause: Exception) {
        throw IllegalArgumentException("could not read backup file $path: ${cause.message}", cause)
    }
    require(text.isNotEmpty()) { "backup file is empty: $path" }
    val rawLines = text.split('\n').let { if (it.lastOrNull()?.isEmpty() == true) it.dropLast(1) else it }
    val lines = rawLines.filter { it.isNotBlank() }
    require(lines.isNotEmpty()) { "backup file is empty: $path" }
    val footer = try {
        BackupJson.decodeFromString<BackupFooter>(rawLines.last())
    } catch (cause: Exception) {
        throw IllegalArgumentException("invalid backup footer in $path: ${cause.message}", cause)
    }
    require(footer.format == FORMAT && footer.complete) { "backup is incomplete (no completion marker): $path" }
    if (footer.digest != null) {
        val digest = sha256Hex(rawLines.dropLast(1).joinToString("\n") + "\n")
        require(digest == footer.digest) {
            "backup digest mismatch (the dump is corrupted): $path"
        }
    }
    val header = try {
        BackupJson.decodeFromString<BackupHeader>(lines.first())
    } catch (cause: Exception) {
        throw IllegalArgumentException("invalid backup header in $path: ${cause.message}", cause)
    }
    require(header.format == FORMAT) { "unsupported backup format: ${header.format}" }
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
    // ダイジェストは「先頭行から最終行の直前まで」の正確なバイト列に対して計算する
    val payload = buildList {
        add(BackupJson.encodeToString(BackupHeader.serializer(), header))
        for (entry in entries) {
            add(BackupJson.encodeToString(BackupEntry.serializer(), entry))
        }
    }.joinToString("\n") + "\n"
    val footer = BackupJson.encodeToString(
        BackupFooter.serializer(),
        BackupFooter(count = entries.size, digest = sha256Hex(payload)),
    )
    val tmp = path.resolveSibling("${path.fileName}.partial")
    try {
        tmp.bufferedWriter().use { out ->
            out.write(payload)
            out.write(footer)
            out.newLine()
        }
        Files.move(tmp, path)
    } finally {
        Files.deleteIfExists(tmp)
    }
}

/** [payload] の UTF-8 バイト列の SHA-256 を 16 進で返す。 */
internal fun sha256Hex(payload: String): String =
    java.security.MessageDigest.getInstance("SHA-256")
        .digest(payload.encodeToByteArray())
        .joinToString("") { "%02x".format(it) }

fun nowIso(): String = Instant.now().toString()
