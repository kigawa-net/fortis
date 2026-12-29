package net.kigawa.fortis.server

import java.util.logging.Handler
import java.util.logging.Level
import java.util.logging.LogRecord
import java.util.logging.Logger
import net.kigawa.fortis.raft.logging.RaftLogger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class SystemRaftLoggerTest {
    private class CapturingHandler : Handler() {
        val messages = mutableListOf<String>()

        override fun publish(record: LogRecord) {
            messages += record.message ?: ""
        }

        override fun flush() = Unit

        override fun close() = Unit
    }

    private fun capture(logger: RaftLogger, block: (RaftLogger) -> Unit): List<String> {
        val handler = CapturingHandler().also { it.level = Level.ALL }
        val jul = Logger.getLogger("net.kigawa.fortis.raft")
        jul.addHandler(handler)
        try {
            block(logger)
        } finally {
            jul.removeHandler(handler)
        }
        return handler.messages
    }

    @Test
    fun disabledByDefaultStillLogsWarningsAndErrors() {
        val logger = SystemRaftLogger.fromEnv(emptyMap())
        assertEquals(SystemRaftLogger::class, logger::class)
        val messages = capture(logger) {
            it.debug("c", "debug-event")
            it.info("c", "info-event")
            it.warn("c", "warn-event")
            it.error("c", "error-event")
        }
        assertFalse(messages.any { it.contains("debug-event") })
        assertFalse(messages.any { it.contains("info-event") })
        assertTrue(messages.any { it.contains("warn-event") })
        assertTrue(messages.any { it.contains("error-event") })
    }

    @Test
    fun enabledLogsDebug() {
        val logger = SystemRaftLogger.fromEnv(mapOf("FORTIS_RAFT_LOG" to "true"))
        val messages = capture(logger) { it.debug("c", "debug-event") }
        assertTrue(messages.any { it.contains("debug-event") })
    }

    @Test
    fun minimumLevelFiltersLowerLevels() {
        val logger = SystemRaftLogger("net.kigawa.fortis.raft.test.level", net.kigawa.fortis.raft.logging.LogLevel.ERROR)
        val handler = CapturingHandler().also { it.level = Level.ALL }
        val jul = Logger.getLogger("net.kigawa.fortis.raft.test.level")
        jul.addHandler(handler)
        try {
            logger.warn("c", "warn-event")
            logger.error("c", "error-event")
        } finally {
            jul.removeHandler(handler)
        }
        assertEquals(1, handler.messages.size)
        assertTrue(handler.messages[0].contains("error-event"))
    }
}
