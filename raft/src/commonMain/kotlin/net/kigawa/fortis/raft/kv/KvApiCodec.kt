package net.kigawa.fortis.raft.kv

import net.kigawa.fortis.raft.batch.BatchMode
import net.kigawa.fortis.raft.batch.BinaryReader
import net.kigawa.fortis.raft.batch.BinaryWriter
import net.kigawa.fortis.raft.batch.ConditionalBatchCodec
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest

/**
 * KV API のバイナリ表現（docs/kv-api-protocol.md 7 節）。
 *
 * 正規形は一意。デコードは末尾バイトまでを要求し、不正な入力は [IllegalArgumentException]。
 * バージョン不一致は [versionOf] で先に検出して [KvErrorCode.PROTOCOL_VERSION_UNSUPPORTED] にすること。
 */
object KvApiCodec {
    const val VERSION: Byte = 1
    const val MAX_PAYLOAD_LENGTH: Int = 16 * 1024 * 1024
    const val MAX_REASON_BYTES: Int = 1024
    private const val MAX_CURSOR_BYTES: Int = 8 * 1024

    private const val REQUEST_GET_WITH_REVISION: Byte = 1
    private const val REQUEST_SUBMIT: Byte = 2
    private const val REQUEST_LOOKUP: Byte = 3
    private const val REQUEST_SCAN: Byte = 4

    private const val RESPONSE_VALUE: Byte = 16
    private const val RESPONSE_ABSENT: Byte = 17
    private const val RESPONSE_STORED: Byte = 18
    private const val RESPONSE_FOUND: Byte = 19
    private const val RESPONSE_DIGEST_MISMATCH: Byte = 20
    private const val RESPONSE_RECEIPT_EXPIRED: Byte = 21
    private const val RESPONSE_OUTCOME_UNKNOWN: Byte = 22
    private const val RESPONSE_SCAN_PAGE: Byte = 23
    private const val RESPONSE_REVISION_COMPACTED: Byte = 24
    private const val RESPONSE_INVALID_CURSOR: Byte = 25
    private const val RESPONSE_UNSUPPORTED: Byte = 26
    private const val RESPONSE_UNAVAILABLE: Byte = 27
    private const val RESPONSE_ERROR: Byte = 28

    private const val OUTCOME_APPLIED: Byte = 1
    private const val OUTCOME_REJECTED: Byte = 2

    /** フレーム先頭のバージョン。不一致ならクライアント/サーバは交渉不能として扱う。 */
    fun versionOf(frame: ByteArray): Byte? = frame.firstOrNull()

    fun encodeRequest(request: KvRequest): ByteArray {
        val writer = BinaryWriter()
        writer.byte(VERSION)
        writer.string(request.requestId.also(::requireIdentity))
        when (request) {
            is KvRequest.GetWithRevision -> {
                writer.byte(REQUEST_GET_WITH_REVISION)
                requireKey(request.key)
                writer.bytes(request.key)
            }

            is KvRequest.Submit -> {
                writer.byte(REQUEST_SUBMIT)
                writer.bytes(encodeBatch(request.batch))
            }

            is KvRequest.Lookup -> {
                writer.byte(REQUEST_LOOKUP)
                writer.bytes(encodeBatch(request.batch))
            }

            is KvRequest.Scan -> {
                writer.byte(REQUEST_SCAN)
                require(request.prefix.size <= ConditionalBatchRequest.MAX_KEY_BYTES) {
                    "prefix exceeds ${ConditionalBatchRequest.MAX_KEY_BYTES} bytes"
                }
                writer.bytes(request.prefix)
                writer.long(request.readRevision)
                val cursor = request.cursor
                if (cursor == null) {
                    writer.byte(0)
                } else {
                    require(cursor.size <= MAX_CURSOR_BYTES) { "cursor is too large" }
                    writer.byte(1)
                    writer.bytes(cursor)
                }
                writer.int(request.pageSize)
            }
        }
        return checked(writer)
    }

    fun decodeRequest(data: ByteArray): KvRequest {
        requirePayload(data)
        val reader = BinaryReader(data)
        val version = reader.byte()
        require(version == VERSION) { "Unsupported KV API version: $version" }
        val requestId = reader.string().also(::requireIdentity)
        val request = when (val tag = reader.byte()) {
            REQUEST_GET_WITH_REVISION -> {
                val key = reader.bytes().also(::requireKey)
                KvRequest.GetWithRevision(requestId, key)
            }

            REQUEST_SUBMIT -> KvRequest.Submit(requestId, decodeBatch(reader.bytes()))
            REQUEST_LOOKUP -> KvRequest.Lookup(requestId, decodeBatch(reader.bytes()))
            REQUEST_SCAN -> {
                val prefix = reader.bytes()
                require(prefix.size <= ConditionalBatchRequest.MAX_KEY_BYTES) {
                    "prefix exceeds ${ConditionalBatchRequest.MAX_KEY_BYTES} bytes"
                }
                val readRevision = reader.long()
                require(readRevision >= 0) { "readRevision must not be negative" }
                val cursor = when (reader.byte()) {
                    0.toByte() -> null
                    1.toByte() -> reader.bytes().also {
                        require(it.size <= MAX_CURSOR_BYTES) { "cursor is too large" }
                    }

                    else -> throw IllegalArgumentException("Invalid cursor presence flag")
                }
                val pageSize = reader.int()
                require(pageSize in 1..KvRequest.Scan.MAX_SCAN_PAGE_SIZE) {
                    "pageSize must be in 1..${KvRequest.Scan.MAX_SCAN_PAGE_SIZE}"
                }
                KvRequest.Scan(requestId, prefix, readRevision, cursor, pageSize)
            }

            else -> throw IllegalArgumentException("Unknown KV request kind: $tag")
        }
        reader.requireEnd()
        return request
    }

    fun encodeResponse(response: KvResponse): ByteArray {
        val writer = BinaryWriter()
        writer.byte(VERSION)
        when (response) {
            is KvResponse.Value -> {
                writer.byte(RESPONSE_VALUE)
                writer.long(response.revision)
                writer.bytes(response.value)
            }

            KvResponse.Absent -> writer.byte(RESPONSE_ABSENT)
            is KvResponse.Stored -> {
                writer.byte(RESPONSE_STORED)
                writeReceipt(writer, response.receipt)
            }

            is KvResponse.Found -> {
                writer.byte(RESPONSE_FOUND)
                writeReceipt(writer, response.receipt)
            }

            KvResponse.DigestMismatch -> writer.byte(RESPONSE_DIGEST_MISMATCH)
            KvResponse.ReceiptExpiredOrUnknown -> writer.byte(RESPONSE_RECEIPT_EXPIRED)
            KvResponse.OutcomeUnknown -> writer.byte(RESPONSE_OUTCOME_UNKNOWN)
            is KvResponse.ScanPage -> {
                writer.byte(RESPONSE_SCAN_PAGE)
                writer.long(response.revision)
                writer.int(response.entries.size)
                for (entry in response.entries) {
                    writer.bytes(entry.key)
                    writer.bytes(entry.value)
                    writer.long(entry.revision)
                }
                val cursor = response.nextCursor
                if (cursor == null) {
                    writer.byte(0)
                } else {
                    require(cursor.size <= MAX_CURSOR_BYTES) { "cursor is too large" }
                    writer.byte(1)
                    writer.bytes(cursor)
                }
            }

            is KvResponse.RevisionCompacted -> {
                writer.byte(RESPONSE_REVISION_COMPACTED)
                writer.long(response.floor)
            }

            is KvResponse.InvalidCursor -> {
                writer.byte(RESPONSE_INVALID_CURSOR)
                writer.string(requireReason(response.reason))
            }

            is KvResponse.Unsupported -> {
                writer.byte(RESPONSE_UNSUPPORTED)
                writer.string(requireReason(response.reason))
            }

            is KvResponse.Unavailable -> {
                writer.byte(RESPONSE_UNAVAILABLE)
                writer.string(requireReason(response.reason))
            }

            is KvResponse.Error -> {
                writer.byte(RESPONSE_ERROR)
                writer.byte(response.code.ordinal.toByte())
                writer.string(requireReason(response.message))
                val hint = response.leaderHint
                if (hint == null) {
                    writer.byte(0)
                } else {
                    require(hint.encodeToByteArray().size <= ConditionalBatchRequest.MAX_IDENTITY_LENGTH) {
                        "leaderHint is too long"
                    }
                    writer.byte(1)
                    writer.string(hint)
                }
            }
        }
        return checked(writer)
    }

    fun decodeResponse(data: ByteArray): KvResponse {
        requirePayload(data)
        val reader = BinaryReader(data)
        val version = reader.byte()
        require(version == VERSION) { "Unsupported KV API version: $version" }
        val response = when (val tag = reader.byte()) {
            RESPONSE_VALUE -> {
                val revision = reader.long()
                KvResponse.Value(reader.bytes(), revision)
            }
            RESPONSE_ABSENT -> KvResponse.Absent
            RESPONSE_STORED -> KvResponse.Stored(readReceipt(reader))
            RESPONSE_FOUND -> KvResponse.Found(readReceipt(reader))
            RESPONSE_DIGEST_MISMATCH -> KvResponse.DigestMismatch
            RESPONSE_RECEIPT_EXPIRED -> KvResponse.ReceiptExpiredOrUnknown
            RESPONSE_OUTCOME_UNKNOWN -> KvResponse.OutcomeUnknown
            RESPONSE_SCAN_PAGE -> {
                val revision = reader.long()
                val count = reader.int()
                require(count in 0..KvRequest.Scan.MAX_SCAN_PAGE_SIZE) { "Invalid scan entry count: $count" }
                val entries = List(count) {
                    KvScanEntry(reader.bytes(), reader.bytes(), reader.long())
                }
                val cursor = when (reader.byte()) {
                    0.toByte() -> null
                    1.toByte() -> reader.bytes().also {
                        require(it.size <= MAX_CURSOR_BYTES) { "cursor is too large" }
                    }

                    else -> throw IllegalArgumentException("Invalid cursor presence flag")
                }
                KvResponse.ScanPage(entries, revision, cursor)
            }

            RESPONSE_REVISION_COMPACTED -> KvResponse.RevisionCompacted(reader.long())
            RESPONSE_INVALID_CURSOR -> KvResponse.InvalidCursor(reader.string().also(::requireReason))
            RESPONSE_UNSUPPORTED -> KvResponse.Unsupported(reader.string().also(::requireReason))
            RESPONSE_UNAVAILABLE -> KvResponse.Unavailable(reader.string().also(::requireReason))
            RESPONSE_ERROR -> {
                val ordinal = reader.byte().toInt() and 0xff
                require(ordinal < KvErrorCode.entries.size) { "Unknown KV error code: $ordinal" }
                val message = reader.string().also(::requireReason)
                val hint = when (reader.byte()) {
                    0.toByte() -> null
                    1.toByte() -> reader.string().also {
                        require(it.encodeToByteArray().size <= ConditionalBatchRequest.MAX_IDENTITY_LENGTH) {
                            "leaderHint is too long"
                        }
                    }

                    else -> throw IllegalArgumentException("Invalid leader hint flag")
                }
                KvResponse.Error(KvErrorCode.entries[ordinal], message, hint)
            }

            else -> throw IllegalArgumentException("Unknown KV response kind: $tag")
        }
        reader.requireEnd()
        return response
    }

    private fun encodeBatch(batch: KvConditionalBatch): ByteArray =
        ConditionalBatchCodec.encodeRequestBody(batch.conditions, batch.mutations, BatchMode.APPLY)

    private fun decodeBatch(body: ByteArray): KvConditionalBatch {
        val decoded = ConditionalBatchCodec.decodeBody(body)
        return KvConditionalBatch(decoded.first, decoded.second)
    }

    private fun writeReceipt(writer: BinaryWriter, receipt: KvReceipt) {
        writer.long(receipt.logIndex)
        when (val outcome = receipt.outcome) {
            KvOutcome.Applied -> writer.byte(OUTCOME_APPLIED)
            is KvOutcome.Rejected -> {
                writer.byte(OUTCOME_REJECTED)
                writer.int(outcome.failedCondition)
                writer.long(outcome.observedRevision)
                writer.long(outcome.raftIndex)
            }
        }
    }

    private fun readReceipt(reader: BinaryReader): KvReceipt {
        val logIndex = reader.long()
        val outcome = when (val tag = reader.byte()) {
            OUTCOME_APPLIED -> KvOutcome.Applied
            OUTCOME_REJECTED -> KvOutcome.Rejected(reader.int(), reader.long(), reader.long())
            else -> throw IllegalArgumentException("Unknown receipt outcome tag: $tag")
        }
        return KvReceipt(logIndex, outcome)
    }

    private fun requireIdentity(value: String) {
        val bytes = value.encodeToByteArray()
        require(value.isNotEmpty()) { "requestId must not be empty" }
        require(bytes.size <= ConditionalBatchRequest.MAX_IDENTITY_LENGTH) {
            "requestId exceeds ${ConditionalBatchRequest.MAX_IDENTITY_LENGTH} bytes"
        }
    }

    private fun requireKey(key: ByteArray) {
        require(key.isNotEmpty()) { "key must not be empty" }
        require(key.size <= ConditionalBatchRequest.MAX_KEY_BYTES) {
            "key exceeds ${ConditionalBatchRequest.MAX_KEY_BYTES} bytes"
        }
    }

    private fun requireReason(reason: String): String {
        require(reason.encodeToByteArray().size <= MAX_REASON_BYTES) {
            "reason exceeds $MAX_REASON_BYTES bytes"
        }
        return reason
    }

    private fun requirePayload(data: ByteArray) {
        require(data.size <= MAX_PAYLOAD_LENGTH) { "KV API frame exceeds $MAX_PAYLOAD_LENGTH bytes" }
    }

    private fun checked(writer: BinaryWriter): ByteArray {
        val frame = writer.toByteArray()
        requirePayload(frame)
        return frame
    }
}
