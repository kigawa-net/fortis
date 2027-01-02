package net.kigawa.fortis.raft.txn

import net.kigawa.fortis.raft.batch.BatchMode
import net.kigawa.fortis.raft.batch.BinaryWriter
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class JournalRecordTest {
    @Test
    fun roundTripsAbortFailure() {
        val record = JournalRecord(
            phase = JournalPhase.ABORTED,
            clientRequest = JournalClientRequest("alice", "digest"),
            abortFailure = JournalAbortFailure(byteArrayOf(1, 2), 7),
        )
        val decoded = JournalRecord.decode(record.encode())
        assertEquals(JournalPhase.ABORTED, decoded.phase)
        assertEquals(JournalClientRequest("alice", "digest"), decoded.clientRequest)
        assertEquals(JournalAbortFailure(byteArrayOf(1, 2), 7), decoded.abortFailure)
    }

    @Test
    fun roundTripsBatchesWithoutAbortFailure() {
        val request = ConditionalBatchRequest(
            "fortis/kv-transaction-participant",
            "txn-1",
            listOf(KvCondition.RevisionEquals(byteArrayOf(1), 3)),
            listOf(KvMutation.Put(byteArrayOf(1), byteArrayOf(2))),
            BatchMode.PREPARE,
        )
        val record = JournalRecord(
            phase = JournalPhase.EXECUTING,
            batches = listOf(RangeBatch("left", 2, request)),
            clientRequest = JournalClientRequest("alice", "digest"),
        )
        val decoded = JournalRecord.decode(record.encode())
        assertEquals(JournalPhase.EXECUTING, decoded.phase)
        assertEquals(1, decoded.batches.size)
        assertEquals("left", decoded.batches.single().rangeId)
        assertEquals(2, decoded.batches.single().epoch)
        assertEquals(request, decoded.batches.single().request)
        assertNull(decoded.abortFailure)
    }

    @Test
    fun decodesVersion2AndVersion1Records() {
        val v2 = BinaryWriter().apply {
            byte(2)
            byte(JournalPhase.COMMITTED.tag)
            int(0)
            byte(1)
            string("alice")
            string("digest")
        }.toByteArray()
        val decoded2 = JournalRecord.decode(v2)
        assertEquals(JournalPhase.COMMITTED, decoded2.phase)
        assertEquals(JournalClientRequest("alice", "digest"), decoded2.clientRequest)
        assertNull(decoded2.abortFailure)

        val v1 = BinaryWriter().apply {
            byte(1)
            byte(JournalPhase.ABORTED.tag)
            int(0)
        }.toByteArray()
        val decoded1 = JournalRecord.decode(v1)
        assertEquals(JournalPhase.ABORTED, decoded1.phase)
        assertNull(decoded1.clientRequest)
        assertNull(decoded1.abortFailure)
    }
}
