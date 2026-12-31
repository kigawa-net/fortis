package net.kigawa.fortis.storage.engine.mvcc

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.FsFileNotFoundException
import net.kigawa.fortis.io.fs.FsPath
import net.kigawa.fortis.io.fs.atomicReplace
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite
import net.kigawa.fortis.io.fs.syncDirectory
import net.kigawa.fortis.storage.engine.ByteArrayKey
import net.kigawa.fortis.storage.engine.BytewiseOrder
import net.kigawa.fortis.storage.engine.hasBytePrefix

/**
 * 履歴を base（checkpoint）+ tail（追記 WAL）に永続化する MVCC エンジン
 * （設計: docs/persistent-mvcc-engine.md、形式: [MvccWalFormat]）。
 *
 * 段階 1 の範囲はスタンドアロン（ローカル版の発行）のみで、読み取りと契約は
 * [MemoryMvccStorageEngine] と同じである。Raft 管理下への配線（版 = log index、
 * InstallSnapshot による置き換え、スナップショット publish との同期）は段階 3。
 *
 * - 書き込みは tail へ追記してからメモリへ公開する。[syncEveryWrite] のときは追記ごとに
 *   sync する。FLOOR レコードは常に sync する（物理削除の前に floor を durable にするため）
 * - [open] は base → tail の順に復元する。tail の世代が base より古ければ、base 書き直しの
 *   中断（base 置き換え後・tail 置き換え前）とみなして tail を破棄する。tail 末尾の
 *   引き裂かれたレコードは切り捨てる。完全なレコードの検証失敗は [MvccCorruptionException]
 *   （empty state に暗黙変換しない）
 * - [rewriteBase] は現在の状態から base を書き直して tail を空にする。floor 以下の版の
 *   ファイルからの除去（物理削除）はここで起こる
 * - pin はプロセスローカルであり、復元時に持ち越さない
 *
 * 単一プロセスからの利用を想定し、複数プロセスからの同時オープンは想定しない。
 */
class FileMvccStorageEngine private constructor(
    private val base: FortisFile,
    private val tail: FortisFile,
    private val syncEveryWrite: Boolean,
) : VersionedFortisStorageEngine {
    private val histories = mutableMapOf<ByteArrayKey, MutableList<VersionedEntry>>()
    private var latest = 0L
    private var issuedTimestamp = 0L
    private val pins = mutableMapOf<Long, Int>()
    private var compactedFloor = 0L
    private var generation = 0
    private var tailOffset = 0L
    private var closed = false
    private val mutex = Mutex()

    companion object {
        const val BASE_TMP_SUFFIX = ".base.tmp"
        const val TAIL_TMP_SUFFIX = ".tail.tmp"

        /**
         * [base] と [tail] を開いて復元する。どちらも無ければ空の状態から始める。
         * 破損している場合は [MvccCorruptionException] を投げる。
         */
        suspend fun open(
            base: FortisFile,
            tail: FortisFile,
            syncEveryWrite: Boolean = true,
        ): FileMvccStorageEngine {
            val engine = FileMvccStorageEngine(base, tail, syncEveryWrite)
            engine.mutex.withLock { engine.recover() }
            return engine
        }
    }

    /** 現在の世代（base の generation）。base がまだ無ければ 0。 */
    fun generation(): Int = generation

    /** tail に追記済みで未 sync の分を sync する。[syncEveryWrite] のときは何もしない。 */
    suspend fun flush() = mutex.withLock {
        check(!closed) { "mvcc engine is closed" }
        tail.openWrite(isCreate = true) { output -> output.sync() }
    }

    /**
     * 現在の状態から base を書き直し、tail を空にする。物理削除（floor 以下の版の除去）はここで起こる。
     * 書き出した base は読み戻して一致を検証してから原子的に置き換える。
     */
    suspend fun rewriteBase() = mutex.withLock {
        check(!closed) { "mvcc engine is closed" }
        val next = generation + 1
        val encoded = MvccWalFormat.encodeBase(next, checkpointLocked())

        val temporary = sibling(base, BASE_TMP_SUFFIX)
        temporary.deleteIfExists()
        temporary.openWrite(isCreate = true) { output ->
            output.truncate(0)
            output.writeAt(0L, encoded, 0, encoded.size)
            output.sync()
        }
        val reread = readAll(temporary) ?: throw MvccCorruptionException("base 書き直し直後の読み戻しに失敗した")
        check(reread.contentEquals(encoded)) { "base 書き直し直後の読み戻し検証に失敗した" }

        temporary.atomicReplace(base)
        syncParentDirectory(base)

        val tailTemporary = sibling(tail, TAIL_TMP_SUFFIX)
        tailTemporary.deleteIfExists()
        val header = MvccWalFormat.tailHeader(next)
        tailTemporary.openWrite(isCreate = true) { output ->
            output.truncate(0)
            output.writeAt(0L, header, 0, header.size)
            output.sync()
        }
        tailTemporary.atomicReplace(tail)
        syncParentDirectory(tail)

        generation = next
        tailOffset = header.size.toLong()
    }

    /** 未 sync の追記を sync して閉じる。以降の操作は失敗する。 */
    suspend fun close() = mutex.withLock {
        if (closed) return@withLock
        tail.openWrite(isCreate = true) { output -> output.sync() }
        closed = true
    }

    override suspend fun get(key: ByteArray): ByteArray? = mutex.withLock {
        newestAt(histories[ByteArrayKey(key)], Long.MAX_VALUE)?.copyOf()
    }

    override suspend fun put(key: ByteArray, value: ByteArray) {
        mutex.withLock {
            check(!closed) { "mvcc engine is closed" }
            writeLocked(key.copyOf(), value.copyOf(), nextTimestampLocked())
        }
    }

    override suspend fun delete(key: ByteArray): Boolean {
        return mutex.withLock {
            check(!closed) { "mvcc engine is closed" }
            writeDeleteLocked(key.copyOf(), nextTimestampLocked())
        }
    }

    override suspend fun putAt(key: ByteArray, value: ByteArray, version: Long) {
        require(version > 0) { "version must be positive" }
        mutex.withLock { writeLocked(key.copyOf(), value.copyOf(), version) }
    }

    override suspend fun deleteAt(key: ByteArray, version: Long): Boolean {
        require(version > 0) { "version must be positive" }
        return mutex.withLock { writeDeleteLocked(key.copyOf(), version) }
    }

    override suspend fun getAt(key: ByteArray, readVersion: Long): ByteArray? = mutex.withLock {
        require(readVersion >= compactedFloor) { "version $readVersion was compacted below $compactedFloor" }
        newestAt(histories[ByteArrayKey(key)], readVersion)?.copyOf()
    }

    override suspend fun versionOf(key: ByteArray): Long = mutex.withLock {
        histories[ByteArrayKey(key)]?.maxOfOrNull { it.version } ?: 0L
    }

    override suspend fun latestVersion(): Long = mutex.withLock { latest }

    override suspend fun snapshot(): MvccSnapshot = mutex.withLock { MvccSnapshot(latest) }

    override suspend fun retain(version: Long): MvccSnapshot = mutex.withLock {
        require(version in 1..latest) { "cannot retain version $version (latest=$latest)" }
        require(version > compactedFloor) { "cannot retain version $version lost to compact($compactedFloor)" }
        pins[version] = (pins[version] ?: 0) + 1
        MvccSnapshot(version)
    }

    override suspend fun retainLatest(): MvccSnapshot = mutex.withLock {
        check(latest >= 1) { "nothing to retain (latest=$latest)" }
        check(latest > compactedFloor) { "latest version $latest lost to compact($compactedFloor)" }
        pins[latest] = (pins[latest] ?: 0) + 1
        MvccSnapshot(latest)
    }

    override suspend fun release(snapshot: MvccSnapshot) {
        mutex.withLock {
            val count = pins[snapshot.version]
            check(count != null && count > 0) { "snapshot version ${snapshot.version} is not retained" }
            if (count == 1) pins.remove(snapshot.version) else pins[snapshot.version] = count - 1
        }
    }

    override suspend fun compact(upToVersion: Long) = mutex.withLock {
        check(!closed) { "mvcc engine is closed" }
        val pinned = pins.keys.minOrNull()
        require(pinned == null || upToVersion < pinned) {
            "compact($upToVersion) would destroy retained snapshot at version $pinned"
        }
        val previousFloor = compactedFloor
        compactLocked(upToVersion)
        // floor が進んだときだけ記録する。メモリを圧縮してから追記する（拒否された compact を
        // ディスクに残さない）。追記が失敗してもディスクの floor は古いままなので復元結果は一貫する
        if (upToVersion > previousFloor) {
            appendLocked(MvccWalRecord(MvccWalKind.FLOOR, upToVersion, ByteArray(0), null), sync = true)
        }
    }

    override suspend fun scanPrefixAt(
        prefix: ByteArray,
        readVersion: Long,
        startAfter: ByteArray?,
        limit: Int,
    ): MvccScanResult = mutex.withLock {
        require(limit > 0) { "limit must be positive" }
        require(readVersion in 0..latest) { "cannot scan at version $readVersion (latest=$latest)" }
        if (readVersion < compactedFloor) return@withLock MvccScanResult.Compacted(compactedFloor)
        val keys = histories.keys
            .filter { it.bytes.hasBytePrefix(prefix) }
            .filter { startAfter == null || BytewiseOrder.compare(it.bytes, startAfter) > 0 }
            .sortedWith { a, b -> BytewiseOrder.compare(a.bytes, b.bytes) }
        val entries = mutableListOf<MvccScanEntry>()
        for (key in keys) {
            val visible = newestEntryAt(histories.getValue(key), readVersion) ?: continue
            val value = visible.value ?: continue
            if (entries.size == limit) return@withLock MvccScanResult.Page(entries, hasMore = true)
            entries.add(MvccScanEntry(key.bytes, visible.version, value))
        }
        MvccScanResult.Page(entries, hasMore = false)
    }

    override suspend fun exportHistory(): List<MvccHistoryRecord> = mutex.withLock { checkpointLocked().records }

    // ---- 以下は mutex 保持中に呼ぶ ----

    private fun checkpointLocked(): MvccBaseCheckpoint = MvccBaseCheckpoint(
        latest = latest,
        issuedTimestamp = issuedTimestamp,
        floor = compactedFloor,
        records = histories.flatMap { (key, history) ->
            history.map { MvccHistoryRecord(key.bytes, it.version, it.value) }
        }.sortedBy { it.version },
    )

    /** tail へ追記してから公開する。追記が済むまでは読み取りに見えない。 */
    private suspend fun writeLocked(key: ByteArray, value: ByteArray, version: Long) {
        check(!closed) { "mvcc engine is closed" }
        appendLocked(MvccWalRecord(MvccWalKind.PUT, version, key, value), sync = syncEveryWrite)
        addLocked(key, value, version)
    }

    private suspend fun writeDeleteLocked(key: ByteArray, version: Long): Boolean {
        check(!closed) { "mvcc engine is closed" }
        appendLocked(MvccWalRecord(MvccWalKind.DELETE, version, key, null), sync = syncEveryWrite)
        return removeLocked(key, version)
    }

    private suspend fun appendLocked(record: MvccWalRecord, sync: Boolean) {
        val encoded = MvccWalFormat.encodeRecord(record)
        tail.openWrite(isCreate = true) { output ->
            val written = output.writeAppend(encoded, 0, encoded.size)
            check(written == encoded.size) { "short append to the mvcc tail at offset $tailOffset ($written of ${encoded.size})" }
            if (sync) output.sync()
        }
        tailOffset += encoded.size
    }

    private suspend fun recover() {
        sibling(base, BASE_TMP_SUFFIX).deleteIfExists()
        sibling(tail, TAIL_TMP_SUFFIX).deleteIfExists()

        val baseBytes = readAll(base)
        if (baseBytes != null) {
            val (baseGeneration, checkpoint) = MvccWalFormat.parseBase(baseBytes)
            generation = baseGeneration
            for (record in checkpoint.records) {
                val value = record.value
                if (value == null) removeLocked(record.key, record.version) else addLocked(record.key, value, record.version)
            }
            latest = checkpoint.latest
            issuedTimestamp = checkpoint.issuedTimestamp
            compactedFloor = checkpoint.floor
        }

        val tailBytes = readAll(tail)
        if (tailBytes == null) {
            // 初回は base の世代で空の tail を作る
            replaceTail(MvccWalFormat.tailHeader(generation))
            return
        }
        val tailGeneration = MvccWalFormat.parseTailHeader(tailBytes)
            ?: throw MvccCorruptionException("tail is shorter than its header: ${tailBytes.size}")
        if (tailGeneration < generation) {
            // base の置き換え後に中断した。tail の内容は base に含まれるので破棄する
            replaceTail(MvccWalFormat.tailHeader(generation))
            return
        }
        if (tailGeneration != generation) {
            throw MvccCorruptionException("tail generation $tailGeneration is newer than base generation $generation")
        }

        var position = MvccWalFormat.TAIL_HEADER_LENGTH
        while (position < tailBytes.size) {
            val parsed = MvccWalFormat.parseRecord(tailBytes, position, tailBytes.size) ?: break
            applyRecovered(parsed.first)
            position += parsed.second
        }
        if (position != tailBytes.size) {
            // 引き裂かれた tail（クラッシュ時の部分書き込み）を切り捨てて復旧する
            tail.openWrite(isCreate = true) { output ->
                output.truncate(position.toLong())
                output.sync()
            }
        }
        tailOffset = position.toLong()
    }

    private fun applyRecovered(record: MvccWalRecord) {
        when (record.kind) {
            MvccWalKind.PUT -> addLocked(record.key, record.value ?: ByteArray(0), record.version)
            MvccWalKind.DELETE -> removeLocked(record.key, record.version)
            MvccWalKind.FLOOR -> {
                compactLocked(record.version)
                if (record.version > compactedFloor) compactedFloor = record.version
            }
        }
    }

    /** tail を[header]だけの内容で原子的に置き換える。 */
    private suspend fun replaceTail(header: ByteArray) {
        val temporary = sibling(tail, TAIL_TMP_SUFFIX)
        temporary.deleteIfExists()
        temporary.openWrite(isCreate = true) { output ->
            output.truncate(0)
            output.writeAt(0L, header, 0, header.size)
            output.sync()
        }
        temporary.atomicReplace(tail)
        syncParentDirectory(tail)
        tailOffset = header.size.toLong()
    }

    private fun nextTimestampLocked(): Long {
        val previous = maxOf(issuedTimestamp, latest, compactedFloor)
        check(previous < Long.MAX_VALUE) { "timestamp exhausted" }
        issuedTimestamp = previous + 1
        return issuedTimestamp
    }

    private fun compactLocked(upToVersion: Long) {
        for ((_, history) in histories) {
            val newer = history.filter { it.version > upToVersion }
            val older = history.filter { it.version <= upToVersion }
            if (older.size <= 1) continue
            val keep = older.maxBy { it.version }
            history.clear()
            history.addAll(newer + keep)
            history.sortBy { it.version }
        }
        if (upToVersion > compactedFloor) compactedFloor = upToVersion
    }

    private fun addLocked(key: ByteArray, value: ByteArray, version: Long) {
        val history = histories.getOrPut(ByteArrayKey(key)) { mutableListOf() }
        history.add(VersionedEntry(version, value))
        history.sortBy { it.version }
        if (version > latest) latest = version
        if (version > issuedTimestamp) issuedTimestamp = version
    }

    private fun removeLocked(key: ByteArray, version: Long): Boolean {
        val history = histories.getOrPut(ByteArrayKey(key.copyOf())) { mutableListOf() }
        val existed = newestAt(history, version - 1) != null
        history.add(VersionedEntry(version, null))
        history.sortBy { it.version }
        if (version > latest) latest = version
        if (version > issuedTimestamp) issuedTimestamp = version
        return existed
    }

    private fun newestEntryAt(history: List<VersionedEntry>, readVersion: Long): VersionedEntry? {
        var result: VersionedEntry? = null
        for (entry in history) {
            if (entry.version > readVersion) break
            result = entry
        }
        return result
    }

    private fun newestAt(history: List<VersionedEntry>?, readVersion: Long): ByteArray? {
        if (history == null) return null
        var result: ByteArray? = null
        var found = false
        for (entry in history) {
            if (entry.version > readVersion) break
            result = entry.value
            found = true
        }
        return if (found) result else null
    }

    private suspend fun readAll(file: FortisFile): ByteArray? {
        var result: ByteArray? = null
        try {
            file.openRead { input ->
                val size = input.size()
                if (size < 0 || size > Int.MAX_VALUE) {
                    throw MvccCorruptionException("invalid file size: $size")
                }
                val data = ByteArray(size.toInt())
                var offset = 0
                while (offset < data.size) {
                    val read = input.readAt(offset.toLong(), data, offset, data.size - offset)
                    if (read <= 0) throw MvccCorruptionException("unexpected EOF at offset $offset")
                    offset += read
                }
                result = data
            }
        } catch (_: FsFileNotFoundException) {
            return null
        }
        return result
    }

    private fun sibling(file: FortisFile, suffix: String): FortisFile {
        val elements = file.path.elements
        val last = elements.lastOrNull()
        val name = if (last is FsPath.Element.Name) {
            FsPath.Element.Name(last.name + suffix)
        } else {
            FsPath.Element.Name(suffix)
        }
        return FortisFile(FsPath(elements.dropLast(1) + name, file.path.isAbsolute))
    }

    private suspend fun syncParentDirectory(file: FortisFile) {
        val parent = file.path.elements.dropLast(1)
        if (parent.isNotEmpty()) {
            FortisFile(FsPath(parent, file.path.isAbsolute)).syncDirectory()
        }
    }
}
