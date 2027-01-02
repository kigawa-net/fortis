package net.kigawa.fortis.raft.log

import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.FsFileNotFoundException
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite
import net.kigawa.fortis.raft.snapshot.replaceSnapshotFile
import net.kigawa.fortis.raft.snapshot.syncSnapshotFile

/**
 * File boundary for Raft log durability. Tests inject failures at each write / sync /
 * rename boundary so interruption and reopen can be verified deterministically.
 */
internal interface RaftLogFileAccess {
    suspend fun readAll(file: FortisFile): ByteArray?
    suspend fun readExact(file: FortisFile, offset: Long, length: Int): ByteArray
    suspend fun createEmpty(file: FortisFile)
    suspend fun appendAndSync(file: FortisFile, offset: Long, data: ByteArray)
    suspend fun truncateAndSync(file: FortisFile, size: Long)
    suspend fun replaceAndSync(file: FortisFile, data: ByteArray)
    suspend fun syncExistingAndDirectory(file: FortisFile)
}

internal object FortisRaftLogFileAccess : RaftLogFileAccess {
    override suspend fun readAll(file: FortisFile): ByteArray? {
        var result: ByteArray? = null
        try {
            file.openRead { input ->
                val size = input.size()
                if (size > Int.MAX_VALUE) {
                    throw RaftLogCorruptionException("Raft log file is too large: $size")
                }
                val data = ByteArray(size.toInt())
                var offset = 0
                while (offset < data.size) {
                    val read = input.readAt(
                        offset = offset.toLong(),
                        buffer = data,
                        bufferOffset = offset,
                        length = data.size - offset,
                    )
                    if (read <= 0) {
                        throw RaftLogCorruptionException("Unexpected EOF in Raft log at offset $offset")
                    }
                    offset += read
                }
                result = data
            }
        } catch (_: FsFileNotFoundException) {
            return null
        }
        return result
    }

    override suspend fun readExact(file: FortisFile, offset: Long, length: Int): ByteArray {
        val bytes = ByteArray(length)
        file.openRead { input ->
            var dataOffset = 0
            while (dataOffset < bytes.size) {
                val read = input.readAt(
                    offset = offset + dataOffset,
                    buffer = bytes,
                    bufferOffset = dataOffset,
                    length = bytes.size - dataOffset,
                )
                if (read <= 0) {
                    throw RaftLogCorruptionException("Unexpected EOF in Raft log at offset ${offset + dataOffset}")
                }
                dataOffset += read
            }
        }
        return bytes
    }

    override suspend fun createEmpty(file: FortisFile) {
        file.openWrite(isCreate = true) { output -> output.sync() }
    }

    override suspend fun appendAndSync(file: FortisFile, offset: Long, data: ByteArray) {
        file.openWrite(isCreate = true) { output ->
            var dataOffset = 0
            while (dataOffset < data.size) {
                val written = output.writeAt(
                    offset = offset + dataOffset,
                    data = data,
                    dataOffset = dataOffset,
                    length = data.size - dataOffset,
                )
                check(written > 0) { "Raft log write made no progress" }
                dataOffset += written
            }
            output.sync()
        }
    }

    override suspend fun truncateAndSync(file: FortisFile, size: Long) {
        file.openWrite(isCreate = true) { output ->
            output.truncate(size)
            output.sync()
        }
    }

    override suspend fun replaceAndSync(file: FortisFile, data: ByteArray) {
        replaceSnapshotFile(file, data)
    }

    override suspend fun syncExistingAndDirectory(file: FortisFile) {
        syncSnapshotFile(file)
    }
}
