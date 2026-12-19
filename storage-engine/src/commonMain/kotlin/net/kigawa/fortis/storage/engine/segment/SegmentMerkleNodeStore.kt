package net.kigawa.fortis.storage.engine.segment

import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.FsFileNotFoundException
import net.kigawa.fortis.io.fs.FsPath
import net.kigawa.fortis.io.fs.atomicReplace
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite
import net.kigawa.fortis.io.fs.syncDirectory
import net.kigawa.fortis.storage.engine.gc.MerkleReachability
import net.kigawa.fortis.storage.engine.merkle.FlushableMerkleStore
import net.kigawa.fortis.storage.engine.merkle.MerkleHasher
import net.kigawa.fortis.storage.engine.merkle.MerkleNodeStore
import net.kigawa.fortis.storage.engine.merkle.NodeHash
import net.kigawa.fortis.storage.engine.merkle.Sha256MerkleHasher
import net.kigawa.fortis.storage.engine.merkle.StorageNode

/**
 * Merkle ノードを 1 つの Segment ファイルに追記して格納する [MerkleNodeStore]。
 *
 * 物理I/Oでは複数の小さなノードを Segment にまとめ、効率的に読み書きする（全体設計 §5）。
 * - put はエントリをメモリに溜め、[flushThresholdBytes] を超えるか [flush] でまとめて追記 + sync する。
 * - 同一ハッシュの再 put は書き込まない（Content Hash による重複排除）。
 * - get は未フラッシュ分をメモリから、フラッシュ済み分をファイルから（CRC 検証つきで）返す。
 * - [open] はファイルを全スキャンして索引を再構築する。末尾の引き裂かれたエントリ
 *   （部分書き込み）は切り捨てて復旧する。完全なエントリの検証失敗は [SegmentCorruptionException]。
 *
 * ノードはイミュータブルなので追記のみでよく、圧縮（不要エントリの回収）は到達可能性 GC と
 * 一緒に別途行う。複数 Segment への分割とストリーミングスキャンは今後の課題。
 *
 * 使用前に [open] を呼ぶこと。単一プロセスからの利用を想定し、同時アクセスは想定していない。
 */
class SegmentMerkleNodeStore(
    private val file: FortisFile,
    private val hasher: MerkleHasher = Sha256MerkleHasher(),
    private val flushThresholdBytes: Int = DEFAULT_FLUSH_THRESHOLD_BYTES,
) : MerkleNodeStore, FlushableMerkleStore {
    private class EntryLocation(
        val offset: Long,
        val length: Int,
    )

    private var opened = false
    private var appendOffset = 0L
    private val index = HashMap<NodeHash, EntryLocation>()
    private val pending = LinkedHashMap<NodeHash, ByteArray>()
    private var pendingBytes = 0

    /** ファイルを開き、索引を再構築する。存在しない・空の場合はヘッダを作る。 */
    suspend fun open() {
        check(!opened) { "segment already opened" }
        // 前回の compaction が中断された leftover を掃除する（本体は置き換え前なので無傷）
        compactTmpFile().deleteIfExists()
        val size = readSize()
        if (size == null || size < SegmentFormat.HEADER_LENGTH) {
            initializeHeader()
        } else {
            recover(size)
        }
        opened = true
    }

    /** 格納済み（未フラッシュ含む）のエントリ数。重複排除の効果の確認に使う。 */
    fun entryCount(): Int = index.size + pending.size

    /**
     * ファイルにフラッシュ済みのノードのハッシュ。未フラッシュ分は含まない。
     * compaction（到達ノードの書き出し）の基準として使う。
     */
    suspend fun allHashes(): Set<NodeHash> = index.keys.toSet()

    override suspend fun get(hash: NodeHash): StorageNode? {
        check(opened) { "segment is not opened" }
        pending[hash]?.let { entry ->
            val parsed = SegmentFormat.parse(entry, 0, entry.size)
                ?: throw SegmentCorruptionException("pending entry for $hash is incomplete")
            return parsed.node
        }
        val location = index[hash] ?: return null
        val bytes = ByteArray(location.length)
        file.openRead { input ->
            val read = input.readAt(location.offset, bytes, 0, location.length)
            if (read != location.length) {
                throw SegmentCorruptionException("short read at ${location.offset} ($read of ${location.length})")
            }
        }
        val parsed = SegmentFormat.parse(bytes, 0, bytes.size)
            ?: throw SegmentCorruptionException("entry at ${location.offset} is incomplete")
        return parsed.node
    }

    override suspend fun put(hash: NodeHash, node: StorageNode) {
        check(opened) { "segment is not opened" }
        if (index.containsKey(hash) || pending.containsKey(hash)) {
            return
        }
        val entry = SegmentFormat.serialize(hash, node)
        pending[hash] = entry
        pendingBytes += entry.size
        if (pendingBytes >= flushThresholdBytes) {
            flush()
        }
    }

    /** 溜まっているエントリをファイルへ追記して sync する。これでノードが永続化される。 */
    override suspend fun flush() {
        check(opened) { "segment is not opened" }
        if (pending.isEmpty()) {
            return
        }
        var offset = appendOffset
        val flushed = ArrayList<Pair<NodeHash, EntryLocation>>(pending.size)
        file.openWrite(isCreate = true) { output ->
            for ((hash, entry) in pending) {
                val written = output.writeAppend(entry, 0, entry.size)
                if (written != entry.size) {
                    throw SegmentCorruptionException("short append at $offset ($written of ${entry.size})")
                }
                flushed.add(hash to EntryLocation(offset, entry.size))
                offset += entry.size
            }
            output.sync()
        }
        for ((hash, location) in flushed) {
            index[hash] = location
        }
        appendOffset = offset
        pending.clear()
        pendingBytes = 0
    }

    /** ファイルをヘッダだけの状態に戻す（InstallSnapshot などによる状態置き換え用）。 */
    override suspend fun clear() {
        check(opened) { "segment is not opened" }
        initializeHeader()
        index.clear()
        pending.clear()
        pendingBytes = 0
    }

    /**
     * [roots] から到達しないノードを除去した新ファイルへ到達ノードだけを書き出し、
     * 原子的に置き換える（不要ノードの回収）。除去したノード数を返す。
     *
     * 未フラッシュ分は先に flush する。置き換えの前までは旧ファイルがそのままなので、
     * 中断しても本体は壊れない（leftover の一時ファイルは次回 [open] で掃除される）。
     * 全ノードが到達可能なら書き換えずに 0 を返す。
     */
    suspend fun compact(roots: Set<NodeHash>): Int {
        check(opened) { "segment is not opened" }
        flush()
        val reachable = MerkleReachability.mark(this, roots)
        val unreachable = index.keys - reachable
        if (unreachable.isEmpty()) {
            return 0
        }

        val temporary = compactTmpFile()
        temporary.deleteIfExists()
        val compacted = SegmentMerkleNodeStore(temporary, hasher, flushThresholdBytes)
        compacted.open()
        for (hash in index.keys) {
            if (hash in reachable) {
                val node = get(hash)
                    ?: throw SegmentCorruptionException("reachable node $hash disappeared during compaction")
                compacted.put(hash, node)
            }
        }
        compacted.flush()

        temporary.atomicReplace(file)
        syncParentDirectory()

        // 置き換え後のファイルから索引を再構築する
        index.clear()
        pending.clear()
        pendingBytes = 0
        val newSize = readSize()
            ?: throw SegmentCorruptionException("segment disappeared after compaction")
        recover(newSize)
        return unreachable.size
    }

    /** compaction 用の一時ファイル（本体と同じディレクトリの sibling）。 */
    fun compactTmpFile(): FortisFile {
        val elements = file.path.elements
        val last = elements.lastOrNull()
        val name = if (last is FsPath.Element.Name) {
            FsPath.Element.Name(last.name + COMPACT_TMP_SUFFIX)
        } else {
            FsPath.Element.Name(COMPACT_TMP_SUFFIX)
        }
        return FortisFile(FsPath(elements.dropLast(1) + name, file.path.isAbsolute))
    }

    private suspend fun syncParentDirectory() {
        val parent = file.path.elements.dropLast(1)
        if (parent.isNotEmpty()) {
            FortisFile(FsPath(parent, file.path.isAbsolute)).syncDirectory()
        }
    }

    private suspend fun readSize(): Long? {
        var size = -1L
        try {
            file.openRead { input ->
                size = input.size()
            }
        } catch (_: FsFileNotFoundException) {
            return null
        }
        return size
    }

    private suspend fun initializeHeader() {
        val header = ByteArray(SegmentFormat.HEADER_LENGTH)
        SegmentFormat.MAGIC.encodeToByteArray().copyInto(header)
        file.openWrite(isCreate = true) { output ->
            output.truncate(0)
            output.writeAt(0L, header, 0, header.size)
            output.sync()
        }
        appendOffset = SegmentFormat.HEADER_LENGTH.toLong()
    }

    private suspend fun recover(size: Long) {
        val bytes = ByteArray(size.toInt())
        file.openRead { input ->
            val read = input.readAt(0L, bytes, 0, bytes.size)
            if (read != bytes.size) {
                throw SegmentCorruptionException("short read while scanning ($read of ${bytes.size})")
            }
        }
        val magic = SegmentFormat.MAGIC.encodeToByteArray()
        for (i in magic.indices) {
            if (bytes[i] != magic[i]) {
                throw SegmentCorruptionException("bad magic at header byte $i")
            }
        }

        var pos = SegmentFormat.HEADER_LENGTH
        while (pos < bytes.size) {
            val entry = SegmentFormat.parse(bytes, pos, bytes.size) ?: break
            index[entry.hash] = EntryLocation(pos.toLong(), entry.length)
            pos += entry.length
        }
        if (pos != bytes.size) {
            // 引き裂かれた tail（クラッシュ時の部分書き込み）を切り捨てて復旧する
            file.openWrite(isCreate = true) { output ->
                output.truncate(pos.toLong())
                output.sync()
            }
        }
        appendOffset = pos.toLong()
    }

    companion object {
        const val DEFAULT_FLUSH_THRESHOLD_BYTES: Int = 64 * 1024
        const val COMPACT_TMP_SUFFIX: String = ".compact.tmp"
    }
}
