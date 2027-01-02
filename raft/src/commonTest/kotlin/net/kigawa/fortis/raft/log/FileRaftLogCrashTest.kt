package net.kigawa.fortis.raft.log

import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FsException
import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.log.codec.RaftLogCodec
import net.kigawa.fortis.raft.snapshot.SnapshotMetadata
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/**
 * FileRaftLog の書き込み / fsync / truncate / compact publish / reopen の各境界に
 * 決定論的な障害を注入し、再起動後の状態を検証する。
 */
class FileRaftLogCrashTest {
    private val codec = RaftLogCodec()
    private val file = Fs.getPath("log").toFile()

    private fun entry(index: Long, term: Long = 2) = RaftLogEntry(
        index,
        term,
        RaftCommand.Put(byteArrayOf(index.toByte()), byteArrayOf(9)),
    )

    private suspend fun open(fs: Filesystem): FileRaftLog =
        FileRaftLog.openWithAccess(file, codec, null, fs)

    @Test
    fun appendFsyncFailureIsNotDurableAfterPowerLoss() = runTest {
        val fs = Filesystem()
        val log = open(fs)
        log.append(entry(1))
        fs.failAt = "appendFsync"
        assertFailsWith<FsException> { log.append(entry(2)) }
        assertEquals(1L, log.lastIndex())
        assertNull(log.get(2))

        fs.powerLoss()
        fs.failAt = null
        val reopened = open(fs)
        assertEquals(1L, reopened.lastIndex())
        assertEquals(entry(1), reopened.get(1))
        assertNull(reopened.get(2))
    }

    @Test
    fun partialAppendTailIsDiscardedOnProcessCrash() = runTest {
        val fs = Filesystem()
        val log = open(fs)
        log.append(entry(1))
        fs.failAt = "appendPartialWrite"
        assertFailsWith<FsException> { log.append(entry(2)) }
        fs.failAt = null

        // プロセス crash（電源断なし）: page cache の部分レコードが見えるが reopen で切り捨てる
        val reopened = open(fs)
        assertEquals(1L, reopened.lastIndex())
        assertEquals(entry(1), reopened.get(1))
        assertNull(reopened.get(2))
        reopened.append(entry(2))
        fs.powerLoss()
        val afterRestart = open(fs)
        assertEquals(2L, afterRestart.lastIndex())
        assertEquals(entry(2), afterRestart.get(2))
    }

    @Test
    fun truncateFsyncFailureRestoresPreviousEntriesAfterPowerLoss() = runTest {
        val fs = Filesystem()
        val log = open(fs)
        for (i in 1L..3L) log.append(entry(i))
        fs.failAt = "truncateFsync"
        assertFailsWith<FsException> { log.truncateFrom(2) }
        assertEquals(3L, log.lastIndex())

        fs.powerLoss()
        fs.failAt = null
        val reopened = open(fs)
        assertEquals(3L, reopened.lastIndex())
        assertEquals(entry(3), reopened.get(3))

        reopened.truncateFrom(2)
        fs.powerLoss()
        val truncated = open(fs)
        assertEquals(1L, truncated.lastIndex())
        assertEquals(entry(1), truncated.get(1))
    }

    @Test
    fun compactionRenameFailureKeepsOldLogAndBlocksFurtherPublication() = runTest {
        val fs = Filesystem()
        val log = open(fs)
        for (i in 1L..5L) log.append(entry(i))
        fs.failAt = "replaceRename"
        assertFailsWith<FsException> { log.compactThrough(SnapshotMetadata(3, 2), 3) }
        assertFailsWith<IllegalStateException> { log.lastIndex() }

        fs.powerLoss()
        fs.failAt = null
        val reopened = open(fs)
        assertNull(reopened.snapshotMetadata())
        assertEquals(5L, reopened.lastIndex())
        assertEquals(entry(4), reopened.get(4))
        reopened.compactThrough(SnapshotMetadata(3, 2), 3)
        fs.powerLoss()
        val compacted = open(fs)
        assertEquals(SnapshotMetadata(3, 2), compacted.snapshotMetadata())
        assertEquals(5L, compacted.lastIndex())
        assertNull(compacted.get(3))
        assertEquals(entry(4), compacted.get(4))
    }

    @Test
    fun compactionDirectorySyncFailureIsCompletedOnReopen() = runTest {
        val fs = Filesystem()
        val log = open(fs)
        for (i in 1L..5L) log.append(entry(i))
        fs.failAt = "replaceDirectorySync"
        assertFailsWith<FsException> { log.compactThrough(SnapshotMetadata(3, 2), 3) }

        // rename 後 dir fsync 前の crash。新しいファイルが見えるので reopen の同期で確定する
        fs.failAt = "recoverySync"
        assertFailsWith<FsException> { open(fs) }
        fs.failAt = null
        val recovered = open(fs)
        assertEquals(SnapshotMetadata(3, 2), recovered.snapshotMetadata())
        assertEquals(5L, recovered.lastIndex())
        assertNull(recovered.get(3))
        assertEquals(entry(4), recovered.get(4))

        fs.powerLoss()
        val afterRestart = open(fs)
        assertEquals(SnapshotMetadata(3, 2), afterRestart.snapshotMetadata())
        assertEquals(entry(4), afterRestart.get(4))
    }

    /**
     * Durable/visible の 2 層でファイルを模擬する。fsync / directorySync が成功した時点で
     * durable に反映され、powerLoss は visible を durable に戻す。
     */
    private class Filesystem : RaftLogFileAccess {
        private val file = Fs.getPath("log").toFile()
        private val temporary = Fs.getPath("log.snapshot-tmp").toFile()
        var visible = mutableMapOf<FortisFile, ByteArray>()
        var durable = mutableMapOf<FortisFile, ByteArray>()
        val events = mutableListOf<String>()
        var failAt: String? = null

        fun powerLoss() {
            visible = durable.mapValues { it.value.copyOf() }.toMutableMap()
        }

        private fun fail(stage: String) {
            if (failAt == stage) throw FsException("Injected $stage failure")
        }

        override suspend fun readAll(file: FortisFile): ByteArray? = visible[file]?.copyOf()

        override suspend fun readExact(file: FortisFile, offset: Long, length: Int): ByteArray {
            val data = visible[file] ?: throw FsException("Missing file: ${file.path}")
            val start = offset.toInt()
            return data.copyOfRange(start, start + length)
        }

        override suspend fun createEmpty(file: FortisFile) {
            events.add("create")
            fail("create")
            visible[file] = ByteArray(0)
            durable[file] = ByteArray(0)
        }

        override suspend fun appendAndSync(file: FortisFile, offset: Long, data: ByteArray) {
            events.add("append:$offset")
            val current = visible[file] ?: ByteArray(0)
            val prefix = current.copyOf(offset.toInt())
            fail("appendWrite")
            visible[file] = prefix + data.copyOf(maxOf(1, data.size / 2))
            fail("appendPartialWrite")
            visible[file] = prefix + data
            fail("appendFsync")
            durable[file] = visible.getValue(file).copyOf()
        }

        override suspend fun truncateAndSync(file: FortisFile, size: Long) {
            events.add("truncate:$size")
            val current = visible[file] ?: ByteArray(0)
            fail("truncateWrite")
            visible[file] = current.copyOf(size.toInt())
            fail("truncateFsync")
            durable[file] = visible.getValue(file).copyOf()
        }

        override suspend fun replaceAndSync(file: FortisFile, data: ByteArray) {
            events.add("replace")
            fail("replaceWrite")
            visible[temporary] = data.copyOf(maxOf(1, data.size / 2))
            fail("replacePartialWrite")
            visible[temporary] = data.copyOf()
            fail("replaceFsync")
            durable[temporary] = data.copyOf()
            fail("replaceRename")
            visible[file] = data.copyOf()
            visible.remove(temporary)
            fail("replaceDirectorySync")
            durable = visible.mapValues { it.value.copyOf() }.toMutableMap()
        }

        override suspend fun syncExistingAndDirectory(file: FortisFile) {
            events.add("recoverySync")
            fail("recoverySync")
            durable = visible.mapValues { it.value.copyOf() }.toMutableMap()
        }
    }
}
