package net.kigawa.fortis.backup

import kotlin.system.exitProcess
import kotlinx.coroutines.runBlocking
import net.kigawa.fortis.raft.kv.NettyQuicKvClient

/**
 * Fortis KV のバックアップ / リストア CLI。
 *
 * ```sh
 * # バックアップ（revision 固定のフルスキャンを JSONL に書く）
 * FORTIS_NODES=kv-server=fortis:7443 FORTIS_TLS_CERT=... FORTIS_TLS_KEY=... \
 * FORTIS_TLS_CA=... FORTIS_BACKUP_OUTPUT=/backup/fortis-20261208.jsonl ./backup/bin/backup backup
 *
 * # リストア（空のサーバに書き戻し、全キーの値を照合）
 * FORTIS_NODES=kv-server=fortis-test:7443 ... FORTIS_BACKUP_INPUT=/backup/fortis-20261208.jsonl \
 * ./backup/bin/backup restore
 *
 * # 検証（保存済みダンプの破損点検。サーバ・TLS は不要）
 * FORTIS_BACKUP_INPUT=/backup/fortis-20261208.jsonl ./backup/bin/backup verify
 * ```
 */
fun main(args: Array<String>) {
    if (args.size != 1 || (args[0] != "backup" && args[0] != "restore" && args[0] != "verify")) {
        System.err.println("usage: backup (backup|restore|verify)")
        exitProcess(2)
    }
    try {
        when (args[0]) {
            "verify" -> {
                // 検証はサーバ・TLS を使わないため BackupConfig を経由しない
                val input = System.getenv("FORTIS_BACKUP_INPUT")?.takeIf { it.isNotBlank() }
                    ?: throw IllegalArgumentException("FORTIS_BACKUP_INPUT is required for verify")
                val summary = VerifyRunner.run(java.nio.file.Path.of(input))
                println(
                    "VERIFY_OK path=${summary.path} revision=${summary.revision} keys=${summary.keys}" +
                        " createdAt=${summary.createdAt}" +
                        if (summary.ranges.isEmpty()) "" else " ranges=${summary.ranges.joinToString(",")}",
                )
            }
            else -> {
                val config = try {
                    BackupConfig.fromEnv()
                } catch (failure: IllegalArgumentException) {
                    System.err.println("refused to start: ${failure.message}")
                    exitProcess(2)
                }
                when (args[0]) {
                    "backup" -> {
                        val summary = BackupRunner.run(config)
                        println(
                            "BACKUP_OK path=${summary.path} revision=${summary.revision} keys=${summary.keys} pages=${summary.pages}" +
                                if (summary.ranges.isEmpty()) "" else " ranges=${summary.ranges.joinToString(",")}",
                        )
                    }
                    else -> {
                        val summary = RestoreRunner.run(config)
                        println("RESTORE_OK keys=${summary.keys} batches=${summary.batches} verified=${summary.verified}")
                    }
                }
            }
        }
    } catch (failure: Throwable) {
        System.err.println("${args[0]} failed: ${failure.message}")
        failure.printStackTrace()
        exitProcess(1)
    }
}
