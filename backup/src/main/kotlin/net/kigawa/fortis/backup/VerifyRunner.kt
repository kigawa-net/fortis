package net.kigawa.fortis.backup

import java.nio.file.Path

/**
 * 保存済みダンプを単独で検証する。サーバへの接続・TLS は不要。
 *
 * [readBackup] の検証（形式・件数・完了マーカー・key/value 上限・revision の整合）を
 * そのまま使い、破損は例外で失敗させる（silent reset しない）。
 * 世代保存したダンプの日次点検に使う。
 */
object VerifyRunner {
    fun run(inputPath: Path): VerifySummary {
        val dump = readBackup(inputPath)
        return VerifySummary(
            path = inputPath,
            revision = dump.header.revision,
            keys = dump.entries.size,
            ranges = dump.header.revisions.keys.sorted(),
            createdAt = dump.header.createdAt,
        )
    }
}

data class VerifySummary(
    val path: Path,
    val revision: Long,
    val keys: Int,
    /** ダンプに記録されたレンジ ID（昇順）。単一レンジの Scan ダンプでは空。 */
    val ranges: List<String>,
    val createdAt: String,
)
