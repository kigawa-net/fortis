package net.kigawa.fortis.raft

import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.KvRecord
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.storage.engine.merkle.BranchNode
import net.kigawa.fortis.storage.engine.merkle.LeafNode
import net.kigawa.fortis.storage.engine.merkle.NodeHash
import net.kigawa.fortis.storage.engine.merkle.StorageNode

/**
 * [MerkleKvStateMachine] のスナップショット形式。
 *
 * ```text
 * magic("FTKVSNS1") | recordCount:i32 | records... | nodeCount:i32 | nodes...
 * record = namespaceId:i64 | keyLen:i32 | key | revision:i64 | root(hash)
 * node    = hash | kind:u8 (0=Leaf, 1=Branch) | payload
 * payload(Leaf)   = dataLen:i32 | data
 * payload(Branch) = left(hash) | right(hash) | size:i64
 * hash    = hashLen:u8 | hashBytes
 * ```
 *
 * ノードは Content Hash 単位で重複排除して格納される。復元時に内容ハッシュの検証を行うのは
 * [KvEngine.importRecordsAndNodes] 側。
 */
object MerkleKvSnapshotCodec {
    private val MAGIC = "FTKVSNS2".encodeToByteArray()

    fun encode(
        records: List<KvRecord>,
        nodes: List<Pair<NodeHash, StorageNode>>,
    ): ByteArray {
        val writer = ByteWriter()
        writer.bytes(MAGIC)
        writer.i32(records.size)
        for (record in records) {
            writer.i64(record.key.namespaceId.value)
            writer.i32(record.key.key.size)
            writer.bytes(record.key.key)
            writer.i64(record.revision)
            writer.hash(record.root)
            writer.u8(if (record.deleted) 1 else 0)
        }
        writer.i32(nodes.size)
        for ((hash, node) in nodes) {
            writer.hash(hash)
            when (node) {
                is LeafNode -> {
                    writer.u8(0)
                    writer.i32(node.data.size)
                    writer.bytes(node.data)
                }

                is BranchNode -> {
                    writer.u8(1)
                    writer.hash(node.left)
                    writer.hash(node.right)
                    writer.i64(node.size)
                }
            }
        }
        return writer.toByteArray()
    }

    fun decode(data: ByteArray): Pair<List<KvRecord>, List<Pair<NodeHash, StorageNode>>> {
        val reader = ByteReader(data)
        for (i in MAGIC.indices) {
            if (reader.u8() != MAGIC[i].toInt() and 0xff) {
                throw IllegalArgumentException("snapshot magic mismatch at byte $i")
            }
        }
        val recordCount = reader.i32()
        if (recordCount < 0) throw IllegalArgumentException("negative record count $recordCount")
        val records = ArrayList<KvRecord>(recordCount)
        repeat(recordCount) {
            val namespaceId = NamespaceId(reader.i64())
            val keyLength = reader.i32()
            if (keyLength < 0) throw IllegalArgumentException("negative key length $keyLength")
            val key = reader.bytes(keyLength)
            val revision = reader.i64()
            val root = reader.hash()
            val deleted = when (reader.u8()) {
                0 -> false
                1 -> true
                else -> throw IllegalArgumentException("Invalid deleted flag in record")
            }
            records.add(KvRecord(KeyRef(namespaceId, key), root, revision, deleted))
        }
        val nodeCount = reader.i32()
        if (nodeCount < 0) throw IllegalArgumentException("negative node count $nodeCount")
        val nodes = ArrayList<Pair<NodeHash, StorageNode>>(nodeCount)
        repeat(nodeCount) {
            val hash = reader.hash()
            val kind = reader.u8()
            val node: StorageNode = when (kind) {
                0 -> LeafNode(reader.bytes(reader.i32()))
                1 -> BranchNode(reader.hash(), reader.hash(), reader.i64())
                else -> throw IllegalArgumentException("unknown node kind $kind")
            }
            nodes.add(hash to node)
        }
        if (reader.pos != data.size) {
            throw IllegalArgumentException("snapshot has ${data.size - reader.pos} trailing bytes")
        }
        return records to nodes
    }

    private class ByteWriter {
        private var buffer = ByteArray(256)
        private var size = 0

        private fun ensure(extra: Int) {
            if (size + extra <= buffer.size) return
            var capacity = buffer.size
            while (capacity < size + extra) {
                capacity *= 2
            }
            buffer = buffer.copyOf(capacity)
        }

        fun u8(value: Int) {
            ensure(1)
            buffer[size++] = value.toByte()
        }

        fun i32(value: Int) {
            ensure(4)
            for (i in 0 until 4) {
                buffer[size++] = (value ushr (24 - 8 * i)).toByte()
            }
        }

        fun i64(value: Long) {
            ensure(8)
            for (i in 0 until 8) {
                buffer[size++] = (value ushr (56 - 8 * i)).toByte()
            }
        }

        fun bytes(value: ByteArray) {
            ensure(value.size)
            value.copyInto(buffer, size)
            size += value.size
        }

        fun hash(value: NodeHash) {
            u8(value.bytes.size)
            bytes(value.bytes)
        }

        fun toByteArray(): ByteArray = buffer.copyOf(size)
    }

    private class ByteReader(private val data: ByteArray) {
        var pos = 0
            private set

        private fun require(count: Int) {
            if (pos + count > data.size) {
                throw IllegalArgumentException("snapshot truncated at byte $pos (need $count more)")
            }
        }

        fun u8(): Int {
            require(1)
            return data[pos++].toInt() and 0xff
        }

        fun i32(): Int {
            require(4)
            var value = 0
            for (i in 0 until 4) {
                value = (value shl 8) or (data[pos++].toInt() and 0xff)
            }
            return value
        }

        fun i64(): Long {
            require(8)
            var value = 0L
            for (i in 0 until 8) {
                value = (value shl 8) or (data[pos++].toLong() and 0xff)
            }
            return value
        }

        fun bytes(count: Int): ByteArray {
            require(count)
            val out = data.copyOfRange(pos, pos + count)
            pos += count
            return out
        }

        fun hash(): NodeHash {
            val length = u8()
            if (length !in 1..64) {
                throw IllegalArgumentException("hash length $length is out of range at byte $pos")
            }
            return NodeHash(bytes(length))
        }
    }
}
