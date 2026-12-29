package net.kigawa.fortis.server

import net.kigawa.fortis.raft.logging.LogLevel
import net.kigawa.fortis.raft.logging.RaftLogger

/**
 * [RaftLogger] を JVM の [System.Logger] へ出す。運用時の切り分け用。
 *
 * 出力は 1 行1イベント（`component event key=value ...`）。[minimumLevel] 未満は
 * 出力しない。`FORTIS_RAFT_LOG=true` で DEBUG まで出し、既定でも WARN/ERROR
 * （投票 RPC の失敗・リーダー降格など）は出す。
 */
class SystemRaftLogger(
    name: String,
    private val minimumLevel: LogLevel = LogLevel.DEBUG,
) : RaftLogger {
    private val logger = System.getLogger(name).also {
        // System.Logger 側に水準設定 API は無い。バックエンド（JUL）の水準を直接上げる。
        // JUL は既定で INFO 以上しか出さない。運用時の切り分けに DEBUG まで要る。
        java.util.logging.Logger.getLogger(name).level = java.util.logging.Level.ALL
        java.util.logging.Logger.getLogger("").handlers.forEach { handler ->
            handler.level = java.util.logging.Level.ALL
        }
    }

    override fun log(level: LogLevel, component: String, event: String, fields: Map<String, String>) {
        if (level.ordinal < minimumLevel.ordinal) return
        val message = buildString {
            append(component)
            append(' ')
            append(event)
            for ((key, value) in fields) {
                append(' ')
                append(key)
                append('=')
                append(value)
            }
        }
        logger.log(level.toSystemLevel(), message)
    }

    private fun LogLevel.toSystemLevel(): System.Logger.Level = when (this) {
        LogLevel.DEBUG -> System.Logger.Level.DEBUG
        LogLevel.INFO -> System.Logger.Level.INFO
        LogLevel.WARN -> System.Logger.Level.WARNING
        LogLevel.ERROR -> System.Logger.Level.ERROR
    }

    companion object {
        /**
         * `FORTIS_RAFT_LOG` が `true`/`1` なら DEBUG まで、それ以外は WARN/ERROR だけ出す
         * ロガーを返す（失敗ログが既定で消えないようにする）。
         */
        fun fromEnv(env: Map<String, String> = System.getenv()): RaftLogger {
            val enabled = env["FORTIS_RAFT_LOG"]?.trim()?.lowercase() in setOf("true", "1")
            return SystemRaftLogger(
                "net.kigawa.fortis.raft",
                if (enabled) LogLevel.DEBUG else LogLevel.WARN,
            )
        }
    }
}
