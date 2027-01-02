package net.kigawa.fortis.raft.kv

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.txn.KvTransactionState

class KvApiCodecTest {
    private val key = "tenant/a".encodeToByteArray()
    private val value = "value".encodeToByteArray()

    @Test
    fun getWithRevisionRoundTrips() {
        val request = KvRequest.GetWithRevision("req-1", key)
        val decoded = KvApiCodec.decodeRequest(KvApiCodec.encodeRequest(request))
        assertEquals(request, decoded)
        assertContentEquals(key, (decoded as KvRequest.GetWithRevision).key)
    }

    @Test
    fun submitAndLookupRoundTripTheSameBatch() {
        val batch = KvConditionalBatch(
            conditions = listOf(KvCondition.Absent(key), KvCondition.RevisionEquals(key, 7L)),
            mutations = listOf(KvMutation.Put(key, value), KvMutation.Delete("tenant/b".encodeToByteArray())),
        )
        for (request in listOf(
            KvRequest.Submit("req-2", batch),
            KvRequest.SubmitTxn("req-txn", batch),
            KvRequest.Lookup("req-3", batch),
        )) {
            val decoded = KvApiCodec.decodeRequest(KvApiCodec.encodeRequest(request))
            assertEquals(request, decoded)
            val decodedBatch = when (decoded) {
                is KvRequest.Submit -> decoded.batch
                is KvRequest.SubmitTxn -> decoded.batch
                is KvRequest.Lookup -> decoded.batch
                else -> error("unexpected request $decoded")
            }
            assertEquals(batch, decodedBatch)
        }
    }

    @Test
    fun scanRoundTripsWithAndWithoutCursor() {
        val withCursor = KvRequest.Scan("req-4", key, 12L, byteArrayOf(1, 2, 3), 10)
        val withoutCursor = KvRequest.Scan("req-5", key, 0L, null, 1)
        assertEquals(withCursor, KvApiCodec.decodeRequest(KvApiCodec.encodeRequest(withCursor)))
        assertEquals(withoutCursor, KvApiCodec.decodeRequest(KvApiCodec.encodeRequest(withoutCursor)))
    }

    @Test
    fun everyResponseKindRoundTrips() {
        val receipt = KvReceipt(42L, KvOutcome.Applied)
        val rejected = KvReceipt(43L, KvOutcome.Rejected(1, 9L, 43L))
        val page = KvResponse.ScanPage(
            entries = listOf(KvScanEntry(key, value, 5L)),
            revision = 5L,
            nextCursor = byteArrayOf(9, 8),
        )
        val responses: List<KvResponse> = listOf(
            KvResponse.Value(value, 3L),
            KvResponse.Absent,
            KvResponse.Stored(receipt),
            KvResponse.Found(rejected),
            KvResponse.DigestMismatch,
            KvResponse.ReceiptExpiredOrUnknown,
            KvResponse.OutcomeUnknown,
            page,
            KvResponse.RevisionCompacted(4L),
            KvResponse.InvalidCursor("stale cursor"),
            KvResponse.Unsupported("scan unsupported"),
            KvResponse.Unavailable("NOT_LEADER"),
            KvResponse.Error(KvErrorCode.NOT_LEADER, "not leader", "node-2"),
            KvResponse.Error(KvErrorCode.INVALID_ARGUMENT, "bad key"),
        )
        for (response in responses) {
            val decoded = KvApiCodec.decodeResponse(KvApiCodec.encodeResponse(response))
            assertEquals(response, decoded, "round trip failed for $response")
        }
        val decodedPage = KvApiCodec.decodeResponse(KvApiCodec.encodeResponse(page)) as KvResponse.ScanPage
        assertContentEquals(byteArrayOf(9, 8), decodedPage.nextCursor)
        assertContentEquals(key, decodedPage.entries.single().key)
        val decodedError = KvApiCodec.decodeResponse(
            KvApiCodec.encodeResponse(KvResponse.Error(KvErrorCode.NOT_LEADER, "x", "node-2")),
        ) as KvResponse.Error
        assertEquals("node-2", decodedError.leaderHint)
        assertNull((KvApiCodec.decodeResponse(KvApiCodec.encodeResponse(KvResponse.Error(KvErrorCode.UNAVAILABLE, "x"))) as KvResponse.Error).leaderHint)
    }

    @Test
    fun txnStatusRequestAndResponseRoundTrip() {
        val request = KvRequest.TxnStatus("req-status")
        assertEquals(request, KvApiCodec.decodeRequest(KvApiCodec.encodeRequest(request)))
        for (state in KvTransactionState.entries) {
            for (complete in listOf(true, false)) {
                val response = KvResponse.TxnStatus(state, complete)
                assertEquals(response, KvApiCodec.decodeResponse(KvApiCodec.encodeResponse(response)))
            }
        }
    }

    @Test
    fun versionMismatchIsDetectableBeforeDecoding() {
        val frame = KvApiCodec.encodeRequest(KvRequest.GetWithRevision("req-6", key))
        assertEquals(KvApiCodec.VERSION, KvApiCodec.versionOf(frame))
        frame[0] = 99
        assertEquals(99.toByte(), KvApiCodec.versionOf(frame))
        assertFailsWith<IllegalArgumentException> { KvApiCodec.decodeRequest(frame) }
        assertFailsWith<IllegalArgumentException> { KvApiCodec.decodeResponse(frame) }
        assertNull(KvApiCodec.versionOf(byteArrayOf()))
    }

    @Test
    fun trailingBytesAndUnknownKindsAreRejected() {
        val frame = KvApiCodec.encodeRequest(KvRequest.GetWithRevision("req-7", key))
        assertFailsWith<IllegalArgumentException> { KvApiCodec.decodeRequest(frame + byteArrayOf(0)) }
        val unknownKind = frame.copyOf().also { it[2] = 77 }
        assertFailsWith<IllegalArgumentException> { KvApiCodec.decodeRequest(unknownKind) }
        val response = KvApiCodec.encodeResponse(KvResponse.Absent)
        assertFailsWith<IllegalArgumentException> { KvApiCodec.decodeResponse(response + byteArrayOf(1)) }
    }

    @Test
    fun oversizedAndEmptyKeysAreRejected() {
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(KvRequest.GetWithRevision("req-8", ByteArray(2048)))
        }
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(KvRequest.GetWithRevision("req-9", byteArrayOf()))
        }
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(KvRequest.GetWithRevision("", key))
        }
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(KvRequest.Scan("req-10", key, 1L, ByteArray(16 * 1024), 1))
        }
        assertFailsWith<IllegalArgumentException> { KvRequest.Scan("req-11", key, 1L, null, 0) }
    }

    @Test
    fun malformedBatchBodyIsRejected() {
        val request = KvRequest.Submit(
            "req-12",
            KvConditionalBatch(listOf(KvCondition.Absent(key)), listOf(KvMutation.Put(key, value))),
        )
        val frame = KvApiCodec.encodeRequest(request)
        // body の長さプレフィックスを壊す（[version][kind][requestId(len+bytes)][body(len+bytes)]）。
        val bodyLengthOffset = 2 + 4 + "req-12".encodeToByteArray().size
        val badLength = frame.copyOf().also { it[bodyLengthOffset] = 0x7f.toByte() }
        assertFailsWith<IllegalArgumentException> { KvApiCodec.decodeRequest(badLength) }
        // body を途中で切る。
        assertFailsWith<IllegalArgumentException> { KvApiCodec.decodeRequest(frame.copyOf(frame.size - 2)) }
        // 正規な要求は通る。
        assertEquals(request, KvApiCodec.decodeRequest(frame))
    }
}
