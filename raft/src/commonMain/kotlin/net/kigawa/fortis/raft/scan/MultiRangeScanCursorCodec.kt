package net.kigawa.fortis.raft.scan

import net.kigawa.fortis.raft.sharding.KeyOrder

// 複数 Range 横断 scan カーソル。
// 形式: version(1) | start | end | prefix | revisions | lastKey | checksum(8)
// 各 bytes は presence flag(1) + length(4) + 本体（null は flag 0 のみ）。
// checksum は FNV-1a 64 で破損検出のみを目的とする（真正性は #34 の認可で扱う）。
internal class RangeScanCursorRevision(
    val rangeId: String,
    val epoch: Long,
    val revision: Long,
)

internal class DecodedRangeScanCursor(
    val startInclusive: ByteArray?,
    val endExclusive: ByteArray?,
    val prefix: ByteArray,
    val revisions: List<RangeScanCursorRevision>,
    val lastKey: ByteArray?,
)

internal class InvalidRangeScanCursorException(reason: String) : IllegalArgumentException(reason)

internal object MultiRangeScanCursorCodec {
    private const val VERSION: Byte = 1
    private const val CHECKSUM_SIZE = 8
    private const val FNV_OFFSET = -3750763034362895579L // 0xcbf29ce484222325
    private const val FNV_PRIME = 0x100000001b3L
    private const val MAX_REVISIONS = 4096
    private const val MAX_CURSOR_BYTES = 64 * 1024

    fun encode(
        startInclusive: ByteArray?,
        endExclusive: ByteArray?,
        prefix: ByteArray,
        revisions: List<RangeScanCursorRevision>,
        lastKey: ByteArray?,
    ): OpaqueCursor {
        val writer = Writer()
        writer.byte(VERSION)
        writer.nullableBytes(startInclusive)
        writer.nullableBytes(endExclusive)
        writer.bytes(prefix)
        writer.int(revisions.size)
        for (revision in revisions) {
            writer.string(revision.rangeId)
            writer.long(revision.epoch)
            writer.long(revision.revision)
        }
        writer.nullableBytes(lastKey)
        val payload = writer.toByteArray()
        val cursor = payload + checksum(payload).toBytesBigEndian()
        if (cursor.size > MAX_CURSOR_BYTES) {
            throw IllegalArgumentException("range scan cursor exceeds $MAX_CURSOR_BYTES bytes")
        }
        return OpaqueCursor(cursor)
    }

    /** 形式・チェックサムを検証して復号する。不正なら [InvalidRangeScanCursorException]。 */
    fun decode(cursor: OpaqueCursor): DecodedRangeScanCursor {
        val bytes = cursor.toBytes()
        if (bytes.size < CHECKSUM_SIZE + 1 || bytes.size > MAX_CURSOR_BYTES) {
            throw InvalidRangeScanCursorException("cursor size is invalid")
        }
        val payloadSize = bytes.size - CHECKSUM_SIZE
        val expected = readLong(bytes, payloadSize)
        if (checksum(bytes.copyOf(payloadSize)) != expected) {
            throw InvalidRangeScanCursorException("cursor checksum mismatch")
        }
        val reader = Reader(bytes, payloadSize)
        if (reader.byte() != VERSION) throw InvalidRangeScanCursorException("unsupported cursor version")
        val start = reader.nullableBytes()
        val end = reader.nullableBytes()
        if (start != null && end != null && KeyOrder.compare(start, end) > 0) {
            throw InvalidRangeScanCursorException("cursor range start exceeds end")
        }
        val prefix = reader.bytes()
        if (prefix.size > ScanRequest.MAX_PREFIX_BYTES) {
            throw InvalidRangeScanCursorException("cursor prefix is too large")
        }
        val count = reader.int()
        if (count !in 0..MAX_REVISIONS) throw InvalidRangeScanCursorException("invalid cursor revision count")
        val revisions = mutableListOf<RangeScanCursorRevision>()
        val seen = mutableSetOf<String>()
        repeat(count) {
            val rangeId = reader.string()
            if (rangeId.isEmpty() || !seen.add(rangeId)) {
                throw InvalidRangeScanCursorException("invalid or duplicate rangeId in cursor")
            }
            val epoch = reader.long()
            val revision = reader.long()
            if (epoch < 0 || revision < 0) {
                throw InvalidRangeScanCursorException("negative epoch or revision in cursor")
            }
            revisions += RangeScanCursorRevision(rangeId, epoch, revision)
        }
        val lastKey = reader.nullableBytes()
        if (!reader.finished()) throw InvalidRangeScanCursorException("cursor has trailing bytes")
        if (lastKey != null) {
            val lower = start
            if (lower != null && KeyOrder.compare(lastKey, lower) < 0) {
                throw InvalidRangeScanCursorException("cursor key is outside the scan range")
            }
            val upper = end
            if (upper != null && KeyOrder.compare(lastKey, upper) >= 0) {
                throw InvalidRangeScanCursorException("cursor key is outside the scan range")
            }
            if (!lastKey.hasPrefixOf(prefix)) {
                throw InvalidRangeScanCursorException("cursor key is outside the prefix")
            }
        }
        return DecodedRangeScanCursor(start, end, prefix, revisions, lastKey)
    }

    private fun ByteArray.hasPrefixOf(prefix: ByteArray): Boolean =
        size >= prefix.size && prefix.indices.all { this[it] == prefix[it] }

    private fun checksum(data: ByteArray): Long {
        var hash = FNV_OFFSET
        for (b in data) {
            hash = (hash xor (b.toLong() and 0xFF)) * FNV_PRIME
        }
        return hash
    }

    private fun readLong(bytes: ByteArray, offset: Int): Long {
        var result = 0L
        for (i in 0 until 8) {
            result = (result shl 8) or (bytes[offset + i].toLong() and 0xFF)
        }
        return result
    }

    private fun Long.toBytesBigEndian(): ByteArray = ByteArray(8) { i -> (this ushr (56 - 8 * i)).toByte() }

    private class Writer {
        private val out = mutableListOf<Byte>()

        fun byte(value: Byte) {
            out.add(value)
        }

        fun int(value: Int) {
            for (shift in listOf(24, 16, 8, 0)) out.add((value ushr shift).toByte())
        }

        fun long(value: Long) {
            out.addAll(value.toBytesBigEndian().toList())
        }

        fun bytes(value: ByteArray) {
            int(value.size)
            out.addAll(value.toList())
        }

        fun nullableBytes(value: ByteArray?) {
            if (value == null) {
                byte(0)
            } else {
                byte(1)
                bytes(value)
            }
        }

        fun string(value: String) = bytes(value.encodeToByteArray())

        fun toByteArray(): ByteArray = out.toByteArray()
    }

    private class Reader(
        private val bytes: ByteArray,
        private val end: Int,
    ) {
        private var position = 0

        fun byte(): Byte {
            if (position + 1 > end) throw InvalidRangeScanCursorException("truncated cursor")
            return bytes[position++]
        }

        fun int(): Int {
            if (position + 4 > end) throw InvalidRangeScanCursorException("truncated cursor")
            var value = 0
            for (i in 0 until 4) {
                value = (value shl 8) or (bytes[position + i].toInt() and 0xFF)
            }
            position += 4
            return value
        }

        fun long(): Long {
            if (position + 8 > end) throw InvalidRangeScanCursorException("truncated cursor")
            val value = readLong(bytes, position)
            position += 8
            return value
        }

        fun bytes(): ByteArray {
            val length = int()
            if (length < 0 || length > end - position) {
                throw InvalidRangeScanCursorException("invalid cursor length")
            }
            val value = bytes.copyOfRange(position, position + length)
            position += length
            return value
        }

        fun nullableBytes(): ByteArray? = when (byte().toInt()) {
            0 -> null
            1 -> bytes()
            else -> throw InvalidRangeScanCursorException("invalid cursor presence flag")
        }

        fun string(): String = bytes().decodeToString()

        fun finished(): Boolean = position == end
    }
}
