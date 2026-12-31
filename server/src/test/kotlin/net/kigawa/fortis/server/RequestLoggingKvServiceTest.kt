package net.kigawa.fortis.server

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.KvService
import net.kigawa.fortis.raft.logging.LogLevel
import net.kigawa.fortis.raft.logging.RaftLogger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** 要求単位の構造化ログの内容（requestId での相関、エラーコード、所要時間、例外）を確認する。 */
class RequestLoggingKvServiceTest {
    private class RecordingLogger : RaftLogger {
        val entries = mutableListOf<Triple<LogLevel, String, Map<String, String>>>()
        override fun log(level: LogLevel, component: String, event: String, fields: Map<String, String>) {
            entries += Triple(level, "$component $event", fields)
        }
    }

    @Test
    fun logsRequestWithIdKindResponseAndDuration() = runBlocking<Unit> {
        val logger = RecordingLogger()
        var now = 1_000_000_000L
        val service = RequestLoggingKvService(
            delegate = KvService { _, request -> KvResponse.Value(byteArrayOf(1), revision = 7) },
            logger = logger,
            clock = { now.also { now += 2_500_000L } },
        )

        val response = service.handle("recl", KvRequest.GetWithRevision("req-42", byteArrayOf(9)))

        assertTrue(response is KvResponse.Value)
        val (level, event, fields) = logger.entries.single()
        assertEquals(LogLevel.INFO, level)
        assertEquals("kv request", event)
        assertEquals("req-42", fields["request_id"])
        assertEquals("GetWithRevision", fields["kind"])
        assertEquals("Value", fields["response"])
        assertEquals("recl", fields["principal"])
        // clock を 2 回呼んだ差（2.5ms）
        assertEquals("2.500", fields["duration_ms"])
        assertTrue("code" !in fields)
    }

    @Test
    fun typedErrorCarriesErrorCode() = runBlocking<Unit> {
        val logger = RecordingLogger()
        val service = RequestLoggingKvService(
            delegate = KvService { _, _ -> KvResponse.Error(KvErrorCode.NOT_LEADER, "not leader", "node-2") },
            logger = logger,
            clock = { 0L },
        )

        service.handle("recl", KvRequest.GetWithRevision("req-7", byteArrayOf(1)))

        val fields = logger.entries.single().third
        assertEquals("Error", fields["response"])
        assertEquals("NOT_LEADER", fields["code"])
    }

    @Test
    fun throwableIsLoggedAndRethrown() = runBlocking<Unit> {
        val logger = RecordingLogger()
        val service = RequestLoggingKvService(
            delegate = KvService { _, _ -> throw IllegalStateException("boom") },
            logger = logger,
            clock = { 0L },
        )

        assertFailsWith<IllegalStateException> {
            service.handle("recl", KvRequest.GetWithRevision("req-1", byteArrayOf(1)))
        }

        val fields = logger.entries.single().third
        assertEquals("Throwable", fields["response"])
        assertEquals("IllegalStateException", fields["error"])
    }

    @Test
    fun cancellationIsNotLoggedAsFailure() = runBlocking<Unit> {
        val logger = RecordingLogger()
        val service = RequestLoggingKvService(
            delegate = KvService { _, _ -> throw CancellationException("stopped") },
            logger = logger,
            clock = { 0L },
        )

        assertFailsWith<CancellationException> {
            service.handle("recl", KvRequest.GetWithRevision("req-1", byteArrayOf(1)))
        }

        assertTrue(logger.entries.isEmpty())
    }
}
