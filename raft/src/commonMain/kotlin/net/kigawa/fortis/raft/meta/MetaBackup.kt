package net.kigawa.fortis.raft.meta

import net.kigawa.fortis.raft.RaftPersistentStateStore
import net.kigawa.fortis.raft.backup.RaftBackupCorruptionException
import net.kigawa.fortis.raft.log.RaftLog
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.log.codec.RaftLogCodec
import net.kigawa.fortis.raft.log.codec.RaftLogDecodeResult
import net.kigawa.fortis.raft.snapshot.FileRaftSnapshotStore
import net.kigawa.fortis.raft.snapshot.SnapshotMetadata

/**
 * Meta Raft のバックアップ。スナップショット境界の状態と、その直後からのログ末尾、
 * term/votedFor を一つの値として保持する。
 *
 * スナップショットが無い場合はログ先頭（index 1）から連続したエントリを保持する。
 * [snapshotData] は防御コピーを返す。
 */
class MetaBackup(
    val term: Long,
    val votedFor: String?,
    val snapshotMetadata: SnapshotMetadata?,
    snapshotData: ByteArray?,
    entries: List<RaftLogEntry>,
) {
    private val snapshotBytes: ByteArray?

    val snapshotData: ByteArray?
        get() = snapshotBytes?.copyOf()

    val entries: List<RaftLogEntry> = entries.toList()

    init {
        require(term >= 0) { "Meta backup term must not be negative" }
        require((snapshotMetadata == null) == (snapshotData == null)) {
            "Meta backup snapshot metadata and data must both exist or both be null"
        }
        if (snapshotMetadata != null) {
            require(term >= snapshotMetadata.lastIncludedTerm) {
                "Meta backup term must not be older than snapshot term"
            }
        }
        val firstIndex = (snapshotMetadata?.lastIncludedIndex ?: 0L) + 1
        entries.forEachIndexed { position, entry ->
            require(entry.index == firstIndex + position) {
                "Meta backup entries must be contiguous from index $firstIndex"
            }
        }
        snapshotBytes = snapshotData?.copyOf()
    }

    fun toSnapshotMetadata(): SnapshotMetadata? = snapshotMetadata

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is MetaBackup) return false
        return term == other.term &&
            votedFor == other.votedFor &&
            snapshotMetadata == other.snapshotMetadata &&
            snapshotBytes.contentEqualsNullable(other.snapshotBytes) &&
            entries == other.entries
    }

    override fun hashCode(): Int {
        var result = term.hashCode()
        result = 31 * result + (votedFor?.hashCode() ?: 0)
        result = 31 * result + (snapshotMetadata?.hashCode() ?: 0)
        result = 31 * result + (snapshotBytes?.contentHashCode() ?: 0)
        result = 31 * result + entries.hashCode()
        return result
    }

    override fun toString(): String =
        "MetaBackup(term=$term, votedFor=$votedFor, snapshot=$snapshotMetadata, entries=${entries.size})"

    private fun ByteArray?.contentEqualsNullable(other: ByteArray?): Boolean {
        if (this == null || other == null) return this == null && other == null
        return contentEquals(other)
    }
}

/** [MetaBackup] の符号化。破損・末尾余剰・非連続ログは [RaftBackupCorruptionException] で拒否する。 */
class MetaBackupCodec(
    private val logCodec: RaftLogCodec = RaftLogCodec(),
) {
    fun encode(backup: MetaBackup): ByteArray = MetaWriter().apply {
        string(MAGIC)
        long(VERSION)
        bytes(backup.snapshotMetadata?.let { metadata ->
            MetaWriter().apply {
                long(metadata.lastIncludedIndex)
                long(metadata.lastIncludedTerm)
            }.encode()
        })
        bytes(backup.snapshotData)
        long(backup.term)
        bytes(backup.votedFor?.encodeToByteArray())
        long(backup.entries.size.toLong())
        for (entry in backup.entries) {
            bytes(logCodec.encode(entry))
        }
    }.encode()

    fun decode(data: ByteArray): MetaBackup {
        try {
            val backup = with(MetaReader(data)) {
                require(string() == MAGIC) { "Invalid Meta backup magic" }
                require(long() == VERSION) { "Unsupported Meta backup format" }
                val snapshotMetadata = bytes()?.let { metadataBytes ->
                    with(MetaReader(metadataBytes)) {
                        val metadata = SnapshotMetadata(long(), long())
                        requireEnd()
                        metadata
                    }
                }
                val snapshotData = bytes()
                val term = long()
                val votedFor = bytes()?.decodeToString(throwOnInvalidSequence = true)
                val entryCount = count()
                val entries = ArrayList<RaftLogEntry>(entryCount)
                repeat(entryCount) { position ->
                    val entryBytes = requireNotNull(bytes()) { "Missing Meta backup entry #$position" }
                    val entry = when (val result = logCodec.decode(entryBytes)) {
                        is RaftLogDecodeResult.Success -> {
                            require(result.bytesRead == entryBytes.size) {
                                "Trailing bytes in Meta backup log entry #$position"
                            }
                            result.entry
                        }

                        RaftLogDecodeResult.Incomplete ->
                            error("Incomplete Meta backup log entry #$position")

                        is RaftLogDecodeResult.Corrupted ->
                            error("Corrupted Meta backup log entry #$position: ${result.reason}")
                    }
                    entries.add(entry)
                }
                requireEnd()
                MetaBackup(term, votedFor, snapshotMetadata, snapshotData, entries)
            }
            return backup
        } catch (failure: RaftBackupCorruptionException) {
            throw failure
        } catch (failure: Exception) {
            throw RaftBackupCorruptionException("Invalid Meta backup: ${failure.message}", failure)
        }
    }

    private companion object {
        const val MAGIC = "FMBK"
        const val VERSION = 1L
    }
}

/** Meta Raft のバックアップ復元手順。復元先は空のログ・スナップショットストアであること。 */
object MetaBackupProcedures {
    suspend fun restore(
        backup: MetaBackup,
        log: RaftLog,
        persistentStateStore: RaftPersistentStateStore,
        snapshotStore: FileRaftSnapshotStore,
    ) {
        require(log.snapshotMetadata() == null && log.lastIndex() == 0L) {
            "Meta backup restore target log must be empty"
        }
        require(snapshotStore.load() == null) {
            "Meta backup restore target snapshot store must be empty"
        }
        val metadata = backup.snapshotMetadata
        if (metadata != null) {
            snapshotStore.save(metadata, requireNotNull(backup.snapshotData))
            log.compactThrough(metadata, metadata.lastIncludedIndex)
        }
        for (entry in backup.entries) {
            log.append(entry)
        }
        persistentStateStore.save(backup.term, backup.votedFor)
    }
}
