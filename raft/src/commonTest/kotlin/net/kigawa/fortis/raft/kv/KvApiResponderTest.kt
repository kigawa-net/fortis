package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import net.kigawa.fortis.raft.batch.KvMutation

class KvApiResponderTest {
    private val key = "t/a".encodeToByteArray()

    @Test
    fun versionMismatchIsReportedAsUnsupported() = runTest {
        val frame = KvApiCodec.encodeRequest(KvRequest.GetWithRevision("r1", key))
        frame[0] = 99
        val error = assertIs<KvResponse.Error>(
            KvApiResponder.respond({ _, _ -> error("must not run") }, "recl", frame),
        )
        assertEquals(KvErrorCode.PROTOCOL_VERSION_UNSUPPORTED, error.code)
    }

    @Test
    fun emptyFrameIsReportedAsInvalidArgument() = runTest {
        val error = assertIs<KvResponse.Error>(
            KvApiResponder.respond({ _, _ -> error("must not run") }, "recl", byteArrayOf()),
        )
        assertEquals(KvErrorCode.INVALID_ARGUMENT, error.code)
    }

    @Test
    fun truncatedFrameIsReportedAsInvalidArgument() = runTest {
        val frame = KvApiCodec.encodeRequest(KvRequest.GetWithRevision("r1", key))
        val error = assertIs<KvResponse.Error>(
            KvApiResponder.respond({ _, _ -> error("must not run") }, "recl", frame.copyOf(frame.size - 1)),
        )
        assertEquals(KvErrorCode.INVALID_ARGUMENT, error.code)
    }

    @Test
    fun handlerFailureIsReportedAsInternal() = runTest {
        val frame = KvApiCodec.encodeRequest(KvRequest.GetWithRevision("r1", key))
        val error = assertIs<KvResponse.Error>(
            KvApiResponder.respond({ _, _ -> throw IllegalStateException("boom") }, "recl", frame),
        )
        assertEquals(KvErrorCode.INTERNAL, error.code)
        assertEquals("boom", error.message)
    }

    @Test
    fun validRequestReachesTheHandlerWithDecodedPayload() = runTest {
        val request = KvRequest.Submit(
            "s1",
            KvConditionalBatch(emptyList(), listOf(KvMutation.Put(key, "v".encodeToByteArray()))),
        )
        val frame = KvApiCodec.encodeRequest(request)
        var seen: KvRequest? = null
        val response = KvApiResponder.respond({ principal, decoded ->
            seen = decoded
            assertEquals("recl", principal)
            KvResponse.Absent
        }, "recl", frame)
        assertEquals(KvResponse.Absent, response)
        assertEquals(request, seen)
    }
}
