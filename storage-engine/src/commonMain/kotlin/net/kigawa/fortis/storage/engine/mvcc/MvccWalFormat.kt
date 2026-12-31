package net.kigawa.fortis.storage.engine.mvcc

import net.kigawa.fortis.storage.engine.segment.Crc32

/** base / tail の内容が壊れている（形式が不正、または完全なレコードの検証に失敗）。 */
class MvccCorruptionException(detail: String) : Exception("mvcc file corrupted: $detail")

internal enum class MvccWalKind(val code: Byte) {
    PUT(1),
    DELETE(2),
    FLOOR(3),
}

/** tail の 1 レコード。FLOOR は key・value を持たず、[version] が新しい compaction floor。 */
internal class MvccWalRecord(
    val kind: MvccWalKind,
    val version: Long,
    val key: ByteArray,
    val value: ByteArray?,
)

/** base に保存する状態。[records] は tombstone を含む全履歴。 */
internal class MvccBaseCheckpoint(
    val latest: Long,
    val issuedTimestamp: Long,
    val floor: Long,
    val records: List<MvccHistoryRecord>,
)

/**
 * [FileMvccStorageEngine] のファイル形式（docs/persistent-mvcc-engine.md 5〜6 節）。
 *
 * tail（追記 WAL）はヘッダに続きレコードを追記する:
 * ```text
 * header: "FTMVWAL01" | version:u8 | generation:i32(BE)
 * record: kind:u8 | version:i64(BE) | keyLen:u16(BE) | key | valueLen:i32(BE) | value | crc32:i32(BE)
 *   kind = 1 (PUT): value は値本体
 *   kind = 2 (DELETE): valueLen = 0
 *   kind = 3 (FLOOR): keyLen = 0、valueLen = 0、version が新しい floor
 * ```
 * crc32 は crc を除くレコード全体に対する値。末尾の引き裂かれたレコード（部分書き込み）は
 * 切り捨て、完全なレコードの検証失敗は [MvccCorruptionException]。
 *
 * base（checkpoint）は 1 つのペイロードを CRC で保つ:
 * ```text
 * "FTMVCKPT01" | version:u8 | generation:i32(BE) | payloadLen:i32(BE) | payload | crc32:i32(BE)
 * payload: latest:i64 | issuedTimestamp:i64 | floor:i64 | count:i32 | record*
 * record:  version:i64 | keyLen:u16 | key | valueLen:i32 (-1 = tombstone) | value
 * ```
 *
 * generation は base と tail の対応を示す。base を書き直すときは base を先に置き換え、
 * 次に tail を空で置き換える。tail の世代が base より古ければ、その内容は base に
 * 含まれる（置き換えの中断）ので破棄できる。
 */
internal object MvccWalFormat {
    const val TAIL_MAGIC = "FTMVWAL01"
    const val BASE_MAGIC = "FTMVCKPT01"
    const val VERSION: Byte = 1
    const val MAX_KEY_BYTES = 0xFFFF
    const val MAX_VALUE_BYTES = 1 shl 30
    const val TAIL_HEADER_LENGTH = TAIL_MAGIC.length + 1 + 4
    const val BASE_HEADER_LENGTH = BASE_MAGIC.length + 1 + 4 + 4

    /** base のペイロード固定部: latest / issuedTimestamp / floor / count */
    private const val BASE_META_LENGTH = 8 + 8 + 8 + 4
    private const val TOMBSTONE = -1

    // tail レコードの固定部: kind(1) version(8) keyLen(2) valueLen(4) crc(4)
    private const val RECORD_FIXED_LENGTH = 1 + 8 + 2 + 4 + 4
    private const val RECORD_KEY_LENGTH_OFFSET = 9
    private const val RECORD_KEY_OFFSET = 11

    fun tailHeader(generation: Int): ByteArray {
        val header = ByteArray(TAIL_HEADER_LENGTH)
        TAIL_MAGIC.encodeToByteArray().copyInto(header)
        header[TAIL_MAGIC.length] = VERSION
        writeInt(header, TAIL_MAGIC.length + 1, generation)
        return header
    }

    /** tail のヘッダから世代を返す。[bytes] がヘッダ長未満なら null。 */
    fun parseTailHeader(bytes: ByteArray): Int? {
        if (bytes.size < TAIL_HEADER_LENGTH) return null
        requireMagic(bytes, TAIL_MAGIC, "tail")
        if (bytes[TAIL_MAGIC.length] != VERSION) {
            throw MvccCorruptionException("unsupported tail version ${bytes[TAIL_MAGIC.length]}")
        }
        return readInt(bytes, TAIL_MAGIC.length + 1)
    }

    fun encodeRecord(record: MvccWalRecord): ByteArray {
        val key = record.key
        val value = record.value ?: ByteArray(0)
        require(key.size <= MAX_KEY_BYTES) { "key exceeds $MAX_KEY_BYTES bytes" }
        require(value.size <= MAX_VALUE_BYTES) { "value exceeds $MAX_VALUE_BYTES bytes" }
        val length = RECORD_FIXED_LENGTH + key.size + value.size
        val buffer = ByteArray(length)
        buffer[0] = record.kind.code
        writeLong(buffer, 1, record.version)
        writeU16(buffer, RECORD_KEY_LENGTH_OFFSET, key.size)
        key.copyInto(buffer, RECORD_KEY_OFFSET)
        writeInt(buffer, RECORD_KEY_OFFSET + key.size, value.size)
        value.copyInto(buffer, RECORD_KEY_OFFSET + 4 + key.size)
        writeInt(buffer, length - 4, Crc32.value(buffer, 0, length - 4))
        return buffer
    }

    /**
     * [start] から 1 レコードを読み、レコードと長さを返す。[end] までに収まらない
     * （引き裂かれた末尾）なら null。完全なレコードの検証に失敗したら [MvccCorruptionException]。
     */
    fun parseRecord(bytes: ByteArray, start: Int, end: Int): Pair<MvccWalRecord, Int>? {
        if (start + RECORD_FIXED_LENGTH > end) return null
        val kind = MvccWalKind.entries.firstOrNull { it.code == bytes[start] }
            ?: throw MvccCorruptionException("unknown record kind ${bytes[start]} at offset $start")
        val version = readLong(bytes, start + 1)
        val keyLength = readU16(bytes, start + RECORD_KEY_LENGTH_OFFSET)
        val valueLength = readInt(bytes, start + RECORD_KEY_OFFSET + keyLength)
        if (valueLength !in 0..MAX_VALUE_BYTES) {
            throw MvccCorruptionException("value length $valueLength is out of range at offset $start")
        }
        val length = RECORD_FIXED_LENGTH + keyLength + valueLength
        if (start + length > end) return null
        val expectedCrc = readInt(bytes, start + length - 4)
        val actualCrc = Crc32.value(bytes, start, length - 4)
        if (expectedCrc != actualCrc) {
            throw MvccCorruptionException(
                "crc mismatch at offset $start (expected $expectedCrc, actual $actualCrc)",
            )
        }
        when (kind) {
            MvccWalKind.DELETE -> if (valueLength != 0) {
                throw MvccCorruptionException("delete record carries $valueLength value bytes at offset $start")
            }
            MvccWalKind.FLOOR -> if (keyLength != 0 || valueLength != 0) {
                throw MvccCorruptionException("floor record carries key or value at offset $start")
            }
            MvccWalKind.PUT -> Unit
        }
        val key = bytes.copyOfRange(start + RECORD_KEY_OFFSET, start + RECORD_KEY_OFFSET + keyLength)
        val valueStart = start + RECORD_KEY_OFFSET + 4 + keyLength
        val value = if (kind == MvccWalKind.PUT) bytes.copyOfRange(valueStart, valueStart + valueLength) else null
        return MvccWalRecord(kind, version, key, value) to length
    }

    fun encodeBase(generation: Int, checkpoint: MvccBaseCheckpoint): ByteArray {
        var bodyLength = BASE_HEADER_LENGTH + BASE_META_LENGTH + 4
        for (record in checkpoint.records) {
            require(record.key.size <= MAX_KEY_BYTES) { "key exceeds $MAX_KEY_BYTES bytes" }
            bodyLength += 8 + 2 + record.key.size + 4 + (record.value?.size ?: 0)
        }
        val body = ByteArray(bodyLength)
        BASE_MAGIC.encodeToByteArray().copyInto(body)
        body[BASE_MAGIC.length] = VERSION
        writeInt(body, BASE_MAGIC.length + 1, generation)
        writeInt(body, BASE_MAGIC.length + 5, bodyLength - BASE_HEADER_LENGTH - 4)
        var pos = BASE_HEADER_LENGTH
        writeLong(body, pos, checkpoint.latest)
        writeLong(body, pos + 8, checkpoint.issuedTimestamp)
        writeLong(body, pos + 16, checkpoint.floor)
        writeInt(body, pos + 24, checkpoint.records.size)
        pos += BASE_META_LENGTH
        for (record in checkpoint.records) {
            val value = record.value
            val keyLength = record.key.size
            val valueLength = value?.size ?: TOMBSTONE
            writeLong(body, pos, record.version)
            writeU16(body, pos + 8, keyLength)
            record.key.copyInto(body, pos + 10)
            writeInt(body, pos + 10 + keyLength, valueLength)
            value?.copyInto(body, pos + 14 + keyLength)
            pos += 8 + 2 + keyLength + 4 + (value?.size ?: 0)
        }
        writeInt(body, bodyLength - 4, Crc32.value(body, 0, bodyLength - 4))
        return body
    }

    /** base 全体を検証して復元する。検証失敗は [MvccCorruptionException]。 */
    fun parseBase(bytes: ByteArray): Pair<Int, MvccBaseCheckpoint> {
        if (bytes.size < BASE_HEADER_LENGTH + BASE_META_LENGTH + 4) {
            throw MvccCorruptionException("base is shorter than its header: ${bytes.size}")
        }
        requireMagic(bytes, BASE_MAGIC, "base")
        if (bytes[BASE_MAGIC.length] != VERSION) {
            throw MvccCorruptionException("unsupported base version ${bytes[BASE_MAGIC.length]}")
        }
        val generation = readInt(bytes, BASE_MAGIC.length + 1)
        val payloadLength = readInt(bytes, BASE_MAGIC.length + 5)
        if (payloadLength < BASE_META_LENGTH ||
            bytes.size.toLong() != BASE_HEADER_LENGTH.toLong() + payloadLength + 4
        ) {
            throw MvccCorruptionException("base size mismatch: size=${bytes.size}, payloadLength=$payloadLength")
        }
        val expectedCrc = readInt(bytes, bytes.size - 4)
        val actualCrc = Crc32.value(bytes, 0, bytes.size - 4)
        if (expectedCrc != actualCrc) {
            throw MvccCorruptionException("base crc mismatch (expected $expectedCrc, actual $actualCrc)")
        }
        var pos = BASE_HEADER_LENGTH
        val end = bytes.size - 4
        val latest = readLong(bytes, pos)
        val issuedTimestamp = readLong(bytes, pos + 8)
        val floor = readLong(bytes, pos + 16)
        val count = readInt(bytes, pos + 24)
        pos += BASE_META_LENGTH
        if (latest < 0 || issuedTimestamp < 0 || floor < 0 || count < 0) {
            throw MvccCorruptionException(
                "negative base metadata: latest=$latest issued=$issuedTimestamp floor=$floor count=$count",
            )
        }
        val records = ArrayList<MvccHistoryRecord>(count)
        repeat(count) { index ->
            if (pos + 8 + 2 + 4 > end) {
                throw MvccCorruptionException("base record $index is truncated at offset $pos")
            }
            val version = readLong(bytes, pos)
            val keyLength = readU16(bytes, pos + 8)
            val valueLength = readInt(bytes, pos + 10 + keyLength)
            val valueBytes = if (valueLength == TOMBSTONE) 0 else valueLength
            if (valueBytes < 0 || valueBytes > MAX_VALUE_BYTES) {
                throw MvccCorruptionException("base record $index has value length $valueLength")
            }
            val keyStart = pos + 10
            val valueStart = keyStart + keyLength + 4
            if (valueStart + valueBytes > end) {
                throw MvccCorruptionException("base record $index is truncated at offset $pos")
            }
            val key = bytes.copyOfRange(keyStart, keyStart + keyLength)
            val value = if (valueLength == TOMBSTONE) null else bytes.copyOfRange(valueStart, valueStart + valueBytes)
            pos = valueStart + valueBytes
            records += MvccHistoryRecord(key, version, value)
        }
        if (pos != end) {
            throw MvccCorruptionException("base has ${end - pos} trailing bytes after $count records")
        }
        for (record in records) {
            if (record.version !in 1..issuedTimestamp) {
                throw MvccCorruptionException("base record version ${record.version} is outside 1..$issuedTimestamp")
            }
        }
        return generation to MvccBaseCheckpoint(latest, issuedTimestamp, floor, records)
    }

    private fun requireMagic(bytes: ByteArray, magic: String, what: String) {
        val expected = magic.encodeToByteArray()
        if (bytes.size < expected.size) {
            throw MvccCorruptionException("$what is shorter than its magic")
        }
        for (index in expected.indices) {
            if (bytes[index] != expected[index]) {
                throw MvccCorruptionException("bad $what magic at byte $index")
            }
        }
    }

    private fun writeU16(target: ByteArray, offset: Int, value: Int) {
        target[offset] = (value ushr 8).toByte()
        target[offset + 1] = value.toByte()
    }

    private fun readU16(source: ByteArray, offset: Int): Int =
        ((source[offset].toInt() and 0xff) shl 8) or (source[offset + 1].toInt() and 0xff)

    fun writeInt(target: ByteArray, offset: Int, value: Int) {
        target[offset] = (value ushr 24).toByte()
        target[offset + 1] = (value ushr 16).toByte()
        target[offset + 2] = (value ushr 8).toByte()
        target[offset + 3] = value.toByte()
    }

    fun readInt(source: ByteArray, offset: Int): Int =
        ((source[offset].toInt() and 0xff) shl 24) or
            ((source[offset + 1].toInt() and 0xff) shl 16) or
            ((source[offset + 2].toInt() and 0xff) shl 8) or
            (source[offset + 3].toInt() and 0xff)

    fun writeLong(target: ByteArray, offset: Int, value: Long) {
        for (index in 0 until 8) {
            target[offset + index] = (value ushr (8 * (7 - index))).toByte()
        }
    }

    fun readLong(source: ByteArray, offset: Int): Long {
        var value = 0L
        for (index in 0 until 8) {
            value = (value shl 8) or (source[offset + index].toLong() and 0xffL)
        }
        return value
    }
}
