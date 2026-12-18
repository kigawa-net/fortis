package net.kigawa.fortis.storage.engine.segment

import net.kigawa.fortis.storage.engine.merkle.BranchNode
import net.kigawa.fortis.storage.engine.merkle.LeafNode
import net.kigawa.fortis.storage.engine.merkle.MERKLE_CHUNK_BYTES
import net.kigawa.fortis.storage.engine.merkle.NodeHash
import net.kigawa.fortis.storage.engine.merkle.StorageNode

/** Segment ファイルの内容が壊れている（完全なエントリの検証に失敗）。 */
class SegmentCorruptionException(
    detail: String,
) : Exception("segment corrupted: $detail")

/**
 * Segment ファイルの直列化形式。
 *
 * ファイルは 8 バイトのマジック + バージョンで始まり、以降はエントリの追記のみ。
 *
 * エントリ:
 * ```text
 * hashLen:u8 | hash | kind:u8 | payloadLen:i32(BE) | payload | crc32:i32(BE)
 * ```
 * - kind = 0 (Leaf): payload は実データ（[MERKLE_CHUNK_BYTES] 以下）
 * - kind = 1 (Branch): payload は `left(hash) | right(hash) | size:i64(BE)`
 * - crc32 は先頭から payload まで（crc を除く全バイト）に対する値
 *
 * 同じハッシュ長を Branch の子参照にも使う（同一ハッシャー出力を前提）。
 */
internal object SegmentFormat {
    const val MAGIC: String = "FTSSEG01"
    const val HEADER_LENGTH: Int = 8
    const val KIND_LEAF: Byte = 0
    const val KIND_BRANCH: Byte = 1
    const val MAX_HASH_LENGTH: Int = 64
    const val MAX_PAYLOAD_LENGTH: Int = MERKLE_CHUNK_BYTES

    /** ノードをエントリ直列化する。 */
    fun serialize(hash: NodeHash, node: StorageNode): ByteArray {
        val hashBytes = hash.bytes
        require(hashBytes.size in 1..MAX_HASH_LENGTH) {
            "hash length must be in 1..$MAX_HASH_LENGTH, but was ${hashBytes.size}"
        }
        val payload: ByteArray = when (node) {
            is LeafNode -> node.data
            is BranchNode -> {
                val bytes = ByteArray(hashBytes.size * 2 + 8)
                node.left.bytes.copyInto(bytes, 0)
                node.right.bytes.copyInto(bytes, hashBytes.size)
                writeLong(bytes, hashBytes.size * 2, node.size)
                bytes
            }
        }
        val entry = ByteArray(1 + hashBytes.size + 1 + 4 + payload.size + 4)
        var pos = 0
        entry[pos++] = hashBytes.size.toByte()
        hashBytes.copyInto(entry, pos)
        pos += hashBytes.size
        entry[pos++] = when (node) {
            is LeafNode -> KIND_LEAF
            is BranchNode -> KIND_BRANCH
        }
        writeInt(entry, pos, payload.size)
        pos += 4
        payload.copyInto(entry, pos)
        pos += payload.size
        writeInt(entry, pos, Crc32.value(entry, 0, pos))
        return entry
    }

    /**
     * [bytes] の [start] から 1 エントリを検証付きで読む。
     * バッファ末尾までにエントリが揃っていなければ null（引き裂かれた tail = 障害時の部分書き込み）。
     * 完全なエントリの検証に失敗した場合は [SegmentCorruptionException]。
     */
    fun parse(bytes: ByteArray, start: Int, end: Int): SegmentEntry? {
        var pos = start
        if (pos + 1 > end) return null
        val hashLength = bytes[pos].toInt() and 0xff
        pos += 1
        if (hashLength !in 1..MAX_HASH_LENGTH) {
            throw SegmentCorruptionException("hash length $hashLength is out of range at entry $start")
        }
        val headerLength = 1 + hashLength + 1 + 4
        if (pos + headerLength - 1 > end) return null
        val hashBytes = bytes.copyOfRange(pos, pos + hashLength)
        pos += hashLength
        val kind = bytes[pos++]
        val payloadLength = readInt(bytes, pos)
        pos += 4
        if (payloadLength !in 0..MAX_PAYLOAD_LENGTH) {
            throw SegmentCorruptionException("payload length $payloadLength is out of range at entry $start")
        }
        val entryLength = headerLength + payloadLength + 4
        if (start + entryLength > end) return null
        val expectedCrc = readInt(bytes, start + entryLength - 4)
        val actualCrc = Crc32.value(bytes, start, entryLength - 4)
        if (expectedCrc != actualCrc) {
            throw SegmentCorruptionException(
                "crc mismatch at entry $start (expected $expectedCrc, actual $actualCrc)",
            )
        }
        val hash = NodeHash(hashBytes)
        val payloadStart = pos
        val node: StorageNode = when (kind) {
            KIND_LEAF -> LeafNode(bytes.copyOfRange(payloadStart, payloadStart + payloadLength))
            KIND_BRANCH -> {
                if (payloadLength != hashLength * 2 + 8) {
                    throw SegmentCorruptionException("branch payload length $payloadLength is invalid at entry $start")
                }
                val left = NodeHash(bytes.copyOfRange(payloadStart, payloadStart + hashLength))
                val right = NodeHash(bytes.copyOfRange(payloadStart + hashLength, payloadStart + hashLength * 2))
                val size = readLong(bytes, payloadStart + hashLength * 2)
                BranchNode(left, right, size)
            }

            else -> throw SegmentCorruptionException("unknown node kind $kind at entry $start")
        }
        return SegmentEntry(hash, node, entryLength)
    }

    fun writeInt(target: ByteArray, offset: Int, value: Int) {
        target[offset] = (value ushr 24).toByte()
        target[offset + 1] = (value ushr 16).toByte()
        target[offset + 2] = (value ushr 8).toByte()
        target[offset + 3] = value.toByte()
    }

    fun readInt(source: ByteArray, offset: Int): Int {
        return ((source[offset].toInt() and 0xff) shl 24) or
            ((source[offset + 1].toInt() and 0xff) shl 16) or
            ((source[offset + 2].toInt() and 0xff) shl 8) or
            (source[offset + 3].toInt() and 0xff)
    }

    fun writeLong(target: ByteArray, offset: Int, value: Long) {
        for (i in 0 until 8) {
            target[offset + i] = (value ushr (8 * (7 - i))).toByte()
        }
    }

    fun readLong(source: ByteArray, offset: Int): Long {
        var value = 0L
        for (i in 0 until 8) {
            value = (value shl 8) or (source[offset + i].toLong() and 0xff)
        }
        return value
    }
}

/** 直列化済みの 1 エントリ。 [length] は crc を含むエントリ全体のバイト数。 */
internal class SegmentEntry(
    val hash: NodeHash,
    val node: StorageNode,
    val length: Int,
)

/** 純 Kotlin の CRC-32（IEEE 802.3、poly 0xEDB88320）。エントリの破損検知に使う。 */
internal object Crc32 {
    private val table = IntArray(256) { i ->
        var c = i
        for (bit in 0 until 8) {
            c = if (c and 1 != 0) (c ushr 1) xor 0xEDB88320.toInt() else c ushr 1
        }
        c
    }

    fun value(data: ByteArray, offset: Int, length: Int): Int {
        var crc = 0.inv()
        for (i in offset until offset + length) {
            crc = (crc ushr 8) xor table[(crc xor data[i].toInt()) and 0xff]
        }
        return crc.inv()
    }
}
