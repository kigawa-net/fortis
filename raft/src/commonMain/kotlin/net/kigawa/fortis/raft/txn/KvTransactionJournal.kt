package net.kigawa.fortis.raft.txn

import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.BatchMode
import net.kigawa.fortis.raft.batch.BatchOutcome
import net.kigawa.fortis.raft.batch.BinaryReader
import net.kigawa.fortis.raft.batch.BinaryWriter
import net.kigawa.fortis.raft.batch.ConditionalBatchClient
import net.kigawa.fortis.raft.batch.ConditionalBatchCodec
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.ConditionalBatchResponse
import net.kigawa.fortis.raft.batch.KvCondition
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.storage.engine.mvcc.MvccScanResult

internal class KvTransactionJournal(private val runtime: RaftRuntime) {
    private val client = ConditionalBatchClient(runtime)

    suspend fun gate(): Versioned<TxnId?> = read { gateOf(it) }

    suspend fun record(id: TxnId): Versioned<JournalRecord?> = read { recordOf(it, id) }

    suspend fun active(): Pair<Versioned<TxnId?>, Versioned<JournalRecord?>> = read { machine ->
        val gate = gateOf(machine)
        val id = gate.value
        gate to if (id == null) Versioned(null, 0) else recordOf(machine, id)
    }

    /**
     * ジャーナル内の全記録を、状態と最終 revision とともに返す。
     * revision は GC 削除時の条件付き batch に使う。
     */
    suspend fun entries(): List<JournalRecordEntry> = read { machine ->
        val revision = machine.latestRevision()
        val entries = mutableListOf<JournalRecordEntry>()
        var after: ByteArray? = null
        while (true) {
            val page = machine.scanPrefixAt(RECORD_PREFIX, revision, after, 256)
            check(page is MvccScanResult.Page) { "Transaction journal revision $revision was compacted" }
            for (entry in page.entries) {
                val record = JournalRecord.decode(entry.value)
                val id = TxnId(entry.key.decodeToString().removePrefix(RECORD_PREFIX_TEXT))
                entries += JournalRecordEntry(id, record.phase, entry.version, record.clientRequest)
            }
            if (!page.hasMore) break
            after = page.entries.lastOrNull()?.key ?: break
        }
        entries
    }

    /** 記録を revision 条件付きで削除する。既に削除済みなら再送の受付記録を Applied として返す。 */
    suspend fun deleteRecord(record: JournalRecordEntry): Boolean {
        val key = recordKey(record.id)
        val request = ConditionalBatchRequest(
            JOURNAL_PRINCIPAL,
            "journal-gc/${record.id.value}/${record.revision}",
            listOf(KvCondition.RevisionEquals(key, record.revision)),
            listOf(KvMutation.Delete(key)),
        )
        return client.submitFor(record.id, request)
    }

    suspend fun update(
        id: TxnId,
        current: Versioned<JournalRecord?>,
        next: JournalRecord,
        gate: Versioned<TxnId?>? = null,
    ): Boolean {
        val key = recordKey(id)
        val conditions = mutableListOf<KvCondition>(KvCondition.RevisionEquals(key, current.revision))
        val mutations = mutableListOf<KvMutation>(KvMutation.Put(key, next.encode()))
        val requestId = if (gate == null) {
            "${id.value}/${current.revision}/${next.phase.name}"
        } else {
            conditions += KvCondition.RevisionEquals(GATE, gate.revision)
            if (next.phase == JournalPhase.EXECUTING) {
                check(gate.value == null)
                mutations += KvMutation.Put(GATE, id.value.encodeToByteArray())
            } else if (next.phase.complete && gate.value != null) {
                check(gate.value == id)
                mutations += KvMutation.Delete(GATE)
            }
            "${id.value}/${current.revision}/${next.phase.name}/${gate.revision}"
        }
        val request = ConditionalBatchRequest(JOURNAL_PRINCIPAL, requestId, conditions, mutations)
        return client.submitFor(id, request)
    }

    private suspend fun gateOf(machine: StorageEngineStateMachine): Versioned<TxnId?> =
        Versioned(machine.get(GATE)?.decodeToString()?.let(::TxnId), machine.versionOf(GATE))

    private suspend fun recordOf(machine: StorageEngineStateMachine, id: TxnId): Versioned<JournalRecord?> {
        val key = recordKey(id)
        return Versioned(machine.get(key)?.let(JournalRecord::decode), machine.versionOf(key))
    }

    private suspend inline fun <T> read(crossinline block: suspend (StorageEngineStateMachine) -> T): T =
        runtime.linearizableRead { block(it as StorageEngineStateMachine) }

    private fun recordKey(id: TxnId) = "record/${id.value}".encodeToByteArray()

    private companion object {
        const val RECORD_PREFIX_TEXT = "record/"
        val RECORD_PREFIX = RECORD_PREFIX_TEXT.encodeToByteArray()
        val GATE = "active".encodeToByteArray()
        const val JOURNAL_PRINCIPAL = "fortis/kv-transaction-journal"
    }
}

/** GC 候補のトランザクション記録（状態と最終 revision）。 */
internal data class JournalRecordEntry(
    val id: TxnId,
    val phase: JournalPhase,
    val revision: Long,
    val clientRequest: JournalClientRequest? = null,
)

internal data class Versioned<out T>(val value: T, val revision: Long)

internal enum class JournalPhase(val tag: Byte, val publicState: KvTransactionState, val complete: Boolean = false) {
    OPEN(1, KvTransactionState.IN_FLIGHT),
    EXECUTING(2, KvTransactionState.IN_FLIGHT),
    PREPARED(3, KvTransactionState.PREPARED),
    COMMIT_DECIDED(4, KvTransactionState.COMMITTED),
    COMMITTED(5, KvTransactionState.COMMITTED, complete = true),
    ABORTED(6, KvTransactionState.ABORTED, complete = true),
}

internal data class RangeBatch(val rangeId: String, val epoch: Long, val request: ConditionalBatchRequest)

/** 公開 API による提出の冪等性を保証するメタデータ。digest は正規形 requestDigest の16進表現。 */
internal data class JournalClientRequest(val principal: String, val digest: String)

internal data class JournalRecord(
    val phase: JournalPhase,
    val batches: List<RangeBatch> = emptyList(),
    val clientRequest: JournalClientRequest? = null,
) {
    fun encode(): ByteArray {
        val writer = BinaryWriter()
        writer.byte(FORMAT_VERSION)
        writer.byte(phase.tag)
        writer.int(batches.size)
        for (batch in batches) {
            writer.string(batch.rangeId)
            writer.long(batch.epoch)
            writer.bytes(ConditionalBatchCodec.encode(batch.request))
        }
        val client = clientRequest
        if (client == null) {
            writer.byte(0)
        } else {
            writer.byte(1)
            writer.string(client.principal)
            writer.string(client.digest)
        }
        val bytes = writer.toByteArray()
        require(bytes.size <= ConditionalBatchRequest.MAX_VALUE_BYTES) { "Transaction plan exceeds the Raft record limit" }
        return bytes
    }

    companion object {
        private const val FORMAT_VERSION: Byte = 2

        fun decode(bytes: ByteArray): JournalRecord {
            val reader = BinaryReader(bytes)
            val version = reader.byte()
            require(version == FORMAT_VERSION || version == 1.toByte()) {
                "Unsupported transaction record format"
            }
            val tag = reader.byte()
            val phase = JournalPhase.entries.firstOrNull { it.tag == tag }
                ?: throw IllegalArgumentException("Unknown transaction phase: $tag")
            val count = reader.int()
            require(count in 0..reader.remaining / 16) { "Invalid transaction participant count" }
            val batches = List(count) {
                RangeBatch(reader.string(), reader.long(), ConditionalBatchCodec.decode(reader.bytes()))
            }
            val client = if (version == FORMAT_VERSION) {
                when (reader.byte()) {
                    0.toByte() -> null
                    1.toByte() -> JournalClientRequest(reader.string(), reader.string())
                    else -> throw IllegalArgumentException("Invalid client request presence flag")
                }
            } else {
                null
            }
            reader.requireEnd()
            return JournalRecord(phase, batches, client)
        }
    }
}

internal suspend fun ConditionalBatchClient.submitFor(id: TxnId, request: ConditionalBatchRequest): Boolean =
    when (val result = submit(request)) {
        is ConditionalBatchResponse.Stored -> result.receipt.outcome is BatchOutcome.Applied
        ConditionalBatchResponse.DigestMismatch -> throw KvTransactionDigestMismatchException(id)
        ConditionalBatchResponse.OutcomeUnknown -> throw KvTransactionOutcomeUnknownException(id)
    }

internal fun ConditionalBatchRequest.withMode(requestId: String, mode: BatchMode) =
    ConditionalBatchRequest(principal, requestId, conditions, mutations, mode)
