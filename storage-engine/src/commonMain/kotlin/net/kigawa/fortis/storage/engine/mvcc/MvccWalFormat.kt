package net.kigawa.fortis.storage.engine.mvcc

import net.kigawa.fortis.storage.engine.segment.Crc32

/** base / tail の内容が壊れている（形式が不正、または完全なレコードの検証に失敗）。 */
class MvccCorruptionException(detail: String) : Exception("mvcc file corrupted: $detail")

internal enum class MvccWalKind(val code: Byte) {
    PUT(1),
    DELETE(2),
    FLOOR(3),
    ENTRY(4),
}

/**
 * tail の 1 レコード。PUT / DELETE は単一キー、FLOOR は [version] が新しい compaction floor、
 * ENTRY は Raft の 1 エントリ分の変更 [mutations] と付随記録 [side] を 1 つにまとめたもの。
 */
internal class MvccWalRecord(
    val kind: MvccWalKind,
    val version: Long,
    val key: ByteArray,
    val value: ByteArray?,
    val mutations: List<MvccMutation> = emptyList(),
    val side: ByteArray? = null,
)

/** base に保存する状態。[records] は tombstone を含む全履歴、[sides] は log index ごとの付随記録。 */
internal class MvccBaseCheckpoint(
    val latest: Long,
    val issuedTimestamp: Long,
    val floor: Long,
    val records: List<MvccHistoryRecord>,
    val sides: List<Pair<Long, ByteArray>> = emptyList(),
)

/**
 * [FileMvccStorageEngine] のファイル形式（docs/persistent-mvcc-engine.md 5〜6 節）。
 *
 * tail（追記 WAL）はヘッダに続きレコードを追記する:
 * ```text
 * header: "FTMVWAL01" | version:u8 | generation:i32(BE)
 * record: kind:u8 | body | crc32:i32(BE)
 *   kind = 1 (PUT):     version:i64 | keyLen:u16 | key | valueLen:i32 | value
 *   kind = 2 (DELETE):  version:i64 | keyLen:u16 | key | valueLen:i32 (= 0)
 *   kind = 3 (FLOOR):   version:i64 | keyLen:u16 (= 0) | valueLen:i32 (= 0)
 *   kind = 4 (ENTRY):   index:i64 | count:i32 | mutation* | sideLen:i32 (-1 = 無し) | side
 *     mutation: mkind:u8 (1 = put, 2 = delete) | keyLen:u16 | key | valueLen:i32 (delete は 0) | value
 * ```
 * crc32 は crc を除くレコード全体に対する値。末尾の引き裂かれたレコード（部分書き込み）は
 * 切り捨て、完全なレコードの検証失敗は [MvccCorruptionException]。ENTRY は変更と付随記録を
 * 1 レコードにまとめるので、片方だけが残る状態にはならない。
 *
 * base（checkpoint）は 1 つのペイロードを CRC で保つ:
 * ```text
 * "FTMVCKPT01" | version:u8 | generation:i32(BE) | payloadLen:i32(BE) | payload | crc32:i32(BE)
 * payload: latest:i64 | issuedTimestamp:i64 | floor:i64 | count:i32 | record* | sideCount:i32 | side*
 * record:  version:i64 | keyLen:u16 | key | valueLen:i32 (-1 = tombstone) | value
 * side:    index:i64 | len:i32 | bytes
 * ```
 *
 * generation は base と tail の対応を示す。base を書き直すときは base を先に置き換え、
 * 次に tail を空で置き換える。tail の世代が base より古ければ、その内容は base に
 * 含まれる（置き換えの中断）ので破棄できる。
 */
internal object MvccWalFormat {
    const val TAIL_MAGIC = "FTMVWAL01"
    const val BASE_MAGIC = "FTMVCKPT01"
    const val VERSION: Byte = 2
    const val MAX_KEY_BYTES = 0xFFFF
    const val MAX_VALUE_BYTES = 1 shl 30
    const val MAX_MUTATIONS = 1 shl 20
    const val TAIL_HEADER_LENGTH = TAIL_MAGIC.length + 1 + 4
    const val BASE_HEADER_LENGTH = BASE_MAGIC.length + 1 + 4 + 4

    /** base のペイロード固定部: latest / issuedTimestamp / floor / count */
    private const val BASE_META_LENGTH = 8 + 8 + 8 + 4
    private const val TOMBSTONE = -1
    private const val NO_SIDE = -1

    // 単一キーのレコード（PUT / DELETE / FLOOR）の固定部: kind(1) version(8) keyLen(2) valueLen(4) crc(4)
    private const val RECORD_FIXED_LENGTH = 1 + 8 + 2 + 4 + 4
    private const val RECORD_KEY_LENGTH_OFFSET = 9
    private const val RECORD_KEY_OFFSET = 11

    private const val MUTATION_PUT: Byte = 1
    private const val MUTATION_DELETE: Byte = 2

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
        return when (record.kind) {
            MvccWalKind.PUT, MvccWalKind.DELETE, MvccWalKind.FLOOR -> encodeSingleRecord(record)
            MvccWalKind.ENTRY -> encodeEntryRecord(record)
        }
    }

    private fun encodeSingleRecord(record: MvccWalRecord): ByteArray {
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

    private fun encodeEntryRecord(record: MvccWalRecord): ByteArray {
        val mutations = record.mutations
        require(mutations.size <= MAX_MUTATIONS) { "entry carries too many mutations" }
        var length = 1 + 8 + 4 + 4 + 4 // kind, index, count, sideLen, crc
        for (mutation in mutations) {
            require(mutation.key.size <= MAX_KEY_BYTES) { "key exceeds $MAX_KEY_BYTES bytes" }
            val valueLength = mutation.value?.size ?: 0
            require(valueLength <= MAX_VALUE_BYTES) { "value exceeds $MAX_VALUE_BYTES bytes" }
            length += 1 + 2 + 4 + mutation.key.size + valueLength
        }
        val side = record.side
        if (side != null) {
            require(side.size <= MAX_VALUE_BYTES) { "side record exceeds $MAX_VALUE_BYTES bytes" }
            length += side.size
        }
        val buffer = ByteArray(length)
        buffer[0] = record.kind.code
        writeLong(buffer, 1, record.version)
        writeInt(buffer, 9, mutations.size)
        var pos = 13
        for (mutation in mutations) {
            val key = mutation.key
            val value = mutation.value
            buffer[pos] = if (value == null) MUTATION_DELETE else MUTATION_PUT
            writeU16(buffer, pos + 1, key.size)
            key.copyInto(buffer, pos + 3)
            val valueLength = value?.size ?: 0
            writeInt(buffer, pos + 3 + key.size, valueLength)
            value?.copyInto(buffer, pos + 7 + key.size)
            pos += 1 + 2 + 4 + key.size + valueLength
        }
        writeInt(buffer, pos, side?.size ?: NO_SIDE)
        pos += 4
        side?.copyInto(buffer, pos)
        writeInt(buffer, length - 4, Crc32.value(buffer, 0, length - 4))
        return buffer
    }

    /**
     * [start] から 1 レコードを読み、レコードと長さを返す。[end] までに収まらない
     * （引き裂かれた末尾）なら null。完全なレコードの検証に失敗したら [MvccCorruptionException]。
     */
    fun parseRecord(bytes: ByteArray, start: Int, end: Int): Pair<MvccWalRecord, Int>? {
        if (start + 1 > end) return null
        val kind = MvccWalKind.entries.firstOrNull { it.code == bytes[start] }
            ?: throw MvccCorruptionException("unknown record kind ${bytes[start]} at offset $start")
        return when (kind) {
            MvccWalKind.PUT, MvccWalKind.DELETE, MvccWalKind.FLOOR -> parseSingleRecord(kind, bytes, start, end)
            MvccWalKind.ENTRY -> parseEntryRecord(bytes, start, end)
        }
    }

    private fun parseSingleRecord(
        kind: MvccWalKind,
        bytes: ByteArray,
        start: Int,
        end: Int,
    ): Pair<MvccWalRecord, Int>? {
        if (start + RECORD_FIXED_LENGTH > end) return null
        val version = readLong(bytes, start + 1)
        val keyLength = readU16(bytes, start + RECORD_KEY_LENGTH_OFFSET)
        val valueLength = readInt(bytes, start + RECORD_KEY_OFFSET + keyLength)
        if (valueLength !in 0..MAX_VALUE_BYTES) {
            throw MvccCorruptionException("value length $valueLength is out of range at offset $start")
        }
        val length = RECORD_FIXED_LENGTH + keyLength + valueLength
        if (start + length > end) return null
        verifyCrc(bytes, start, length)
        when (kind) {
            MvccWalKind.DELETE -> if (valueLength != 0) {
                throw MvccCorruptionException("delete record carries $valueLength value bytes at offset $start")
            }
            MvccWalKind.FLOOR -> if (keyLength != 0 || valueLength != 0) {
                throw MvccCorruptionException("floor record carries key or value at offset $start")
            }
            else -> Unit
        }
        val key = bytes.copyOfRange(start + RECORD_KEY_OFFSET, start + RECORD_KEY_OFFSET + keyLength)
        val valueStart = start + RECORD_KEY_OFFSET + 4 + keyLength
        val value = if (kind == MvccWalKind.PUT) bytes.copyOfRange(valueStart, valueStart + valueLength) else null
        return MvccWalRecord(kind, version, key, value) to length
    }

    private fun parseEntryRecord(bytes: ByteArray, start: Int, end: Int): Pair<MvccWalRecord, Int>? {
        if (start + 1 + 8 + 4 > end) return null
        val index = readLong(bytes, start + 1)
        val count = readInt(bytes, start + 9)
        if (count !in 0..MAX_MUTATIONS) {
            throw MvccCorruptionException("entry mutation count $count is out of range at offset $start")
        }
        var pos = start + 13
        val mutations = ArrayList<MvccMutation>(count)
        repeat(count) { index2 ->
            if (pos + 1 + 2 + 4 > end) return null
            val mutationKind = bytes[pos]
            val keyLength = readU16(bytes, pos + 1)
            val valueLength = readInt(bytes, pos + 3 + keyLength)
            if (valueLength !in 0..MAX_VALUE_BYTES) {
                throw MvccCorruptionException("entry mutation $index2 value length $valueLength is out of range at offset $start")
            }
            val keyStart = pos + 3
            val valueStart = keyStart + keyLength + 4
            if (valueStart + valueLength > end) return null
            val key = bytes.copyOfRange(keyStart, keyStart + keyLength)
            val value = when (mutationKind) {
                MUTATION_PUT -> bytes.copyOfRange(valueStart, valueStart + valueLength)
                MUTATION_DELETE -> {
                    if (valueLength != 0) {
                        throw MvccCorruptionException("entry mutation $index2 is a delete with $valueLength value bytes at offset $start")
                    }
                    null
                }
                else -> throw MvccCorruptionException("unknown entry mutation kind $mutationKind at offset $pos")
            }
            mutations += MvccMutation(key, value)
            pos = valueStart + valueLength
        }
        if (pos + 4 > end) return null
        val sideLength = readInt(bytes, pos)
        pos += 4
        val side = when {
            sideLength == NO_SIDE -> null
            sideLength in 0..MAX_VALUE_BYTES -> {
                if (pos + sideLength > end) return null
                bytes.copyOfRange(pos, pos + sideLength)
            }
            else -> throw MvccCorruptionException("entry side length $sideLength is out of range at offset $start")
        }
        pos += side?.size ?: 0
        val length = pos - start + 4
        if (start + length > end) return null
        verifyCrc(bytes, start, length)
        return MvccWalRecord(MvccWalKind.ENTRY, index, ByteArray(0), null, mutations, side) to length
    }

    private fun verifyCrc(bytes: ByteArray, start: Int, length: Int) {
        val expectedCrc = readInt(bytes, start + length - 4)
        val actualCrc = Crc32.value(bytes, start, length - 4)
        if (expectedCrc != actualCrc) {
            throw MvccCorruptionException(
                "crc mismatch at offset $start (expected $expectedCrc, actual $actualCrc)",
            )
        }
    }

    fun encodeBase(generation: Int, checkpoint: MvccBaseCheckpoint): ByteArray {
        var bodyLength = BASE_HEADER_LENGTH + BASE_META_LENGTH + 4 + 4
        for (record in checkpoint.records) {
            require(record.key.size <= MAX_KEY_BYTES) { "key exceeds $MAX_KEY_BYTES bytes" }
            bodyLength += 8 + 2 + record.key.size + 4 + (record.value?.size ?: 0)
        }
        for ((_, side) in checkpoint.sides) {
            bodyLength += 8 + 4 + side.size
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
        writeInt(body, pos, checkpoint.sides.size)
        pos += 4
        for ((index, side) in checkpoint.sides) {
            writeLong(body, pos, index)
            writeInt(body, pos + 8, side.size)
            side.copyInto(body, pos + 12)
            pos += 8 + 4 + side.size
        }
        writeInt(body, bodyLength - 4, Crc32.value(body, 0, bodyLength - 4))
        return body
    }

    /** base 全体を検証して復元する。検証失敗は [MvccCorruptionException]。 */
    fun parseBase(bytes: ByteArray): Pair<Int, MvccBaseCheckpoint> {
        if (bytes.size < BASE_HEADER_LENGTH + BASE_META_LENGTH + 4 + 4) {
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
        if (pos + 4 > end) {
            throw MvccCorruptionException("base side section is truncated at offset $pos")
        }
        val sideCount = readInt(bytes, pos)
        pos += 4
        if (sideCount < 0 || sideCount > MAX_MUTATIONS) {
            throw MvccCorruptionException("base side count $sideCount is out of range")
        }
        val sides = ArrayList<Pair<Long, ByteArray>>(sideCount)
        repeat(sideCount) { index ->
            if (pos + 8 + 4 > end) {
                throw MvccCorruptionException("base side $index is truncated at offset $pos")
            }
            val sideIndex = readLong(bytes, pos)
            val sideLength = readInt(bytes, pos + 8)
            pos += 12
            if (sideLength < 0 || sideLength > MAX_VALUE_BYTES || pos + sideLength > end) {
                throw MvccCorruptionException("base side $index has length $sideLength")
            }
            sides += sideIndex to bytes.copyOfRange(pos, pos + sideLength)
            pos += sideLength
        }
        if (pos != end) {
            throw MvccCorruptionException("base has ${end - pos} trailing bytes after $count records and $sideCount sides")
        }
        for (record in records) {
            if (record.version !in 1..issuedTimestamp) {
                throw MvccCorruptionException("base record version ${record.version} is outside 1..$issuedTimestamp")
            }
        }
        for ((sideIndex, _) in sides) {
            if (sideIndex !in 1..issuedTimestamp) {
                throw MvccCorruptionException("base side index $sideIndex is outside 1..$issuedTimestamp")
            }
        }
        return generation to MvccBaseCheckpoint(latest, issuedTimestamp, floor, records, sides)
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
