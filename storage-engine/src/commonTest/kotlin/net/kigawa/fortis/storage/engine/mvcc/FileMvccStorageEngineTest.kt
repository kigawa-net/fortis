package net.kigawa.fortis.storage.engine.mvcc

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FsFileNotFoundException
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite

/**
 * 永続 MVCC エンジンの復元と契約。ファイルは作業ディレクトリに一時名で作り、終了後に削除する。
 * 復元後の読み取り契約（floor 未満の getAt / scanPrefixAt / retain）がメモリ実装と同じことを担保する。
 */
class FileMvccStorageEngineTest {
    private class Files {
        private val id = Random.nextLong()
        val base = Fs.getPath("mvcc-test-$id.base").toFile()
        val tail = Fs.getPath("mvcc-test-$id.tail").toFile()
        val baseTmp = Fs.getPath("mvcc-test-$id.base${FileMvccStorageEngine.BASE_TMP_SUFFIX}").toFile()
        val tailTmp = Fs.getPath("mvcc-test-$id.tail${FileMvccStorageEngine.TAIL_TMP_SUFFIX}").toFile()

        suspend fun cleanup() {
            base.deleteIfExists()
            tail.deleteIfExists()
            baseTmp.deleteIfExists()
            tailTmp.deleteIfExists()
        }
    }

    private suspend fun withFiles(block: suspend (Files) -> Unit) {
        val files = Files()
        try {
            block(files)
        } finally {
            files.cleanup()
        }
    }

    private suspend fun readAll(file: FortisFile): ByteArray {
        var bytes = ByteArray(0)
        file.openRead { input ->
            bytes = ByteArray(input.size().toInt())
            val read = input.readAt(0L, bytes, 0, bytes.size)
            check(read == bytes.size) { "short read: $read of ${bytes.size}" }
        }
        return bytes
    }

    private suspend fun overwrite(file: FortisFile, bytes: ByteArray) {
        file.openWrite(isCreate = true) { output ->
            output.truncate(0)
            output.writeAt(0L, bytes, 0, bytes.size)
            output.sync()
        }
    }

    private fun key(index: Int) = "key-$index".encodeToByteArray()
    private fun value(index: Int) = "value-$index".encodeToByteArray()

    /** [MvccHistoryRecord] は equals を持たないので、比較可能な形に整える。 */
    private fun signature(records: List<MvccHistoryRecord>): List<Triple<List<Byte>, Long, List<Byte>?>> =
        records.map { Triple(it.key.toList(), it.version, it.value?.toList()) }

    @Test
    fun reopenRestoresHistoryAndVersions() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            assertEquals(0, engine.generation())
            engine.putAt(key(1), value(1), 1)
            engine.putAt(key(1), value(2), 2)
            engine.putAt(key(2), value(3), 2)
            assertTrue(engine.deleteAt(key(1), 3))
            val history = signature(engine.exportHistory())
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertContentEquals(value(1), reopened.getAt(key(1), 1))
                assertContentEquals(value(2), reopened.getAt(key(1), 2))
                assertNull(reopened.getAt(key(1), 3))
                assertNull(reopened.get(key(1)))
                assertContentEquals(value(3), reopened.get(key(2)))
                assertEquals(3, reopened.versionOf(key(1)))
                assertEquals(2, reopened.versionOf(key(2)))
                assertEquals(3, reopened.latestVersion())
                assertEquals(history, signature(reopened.exportHistory()))
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun localWritesContinueIssuedTimestampAfterReopen() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.put(key(1), value(1))
            engine.delete(key(2))
            val first = engine.latestVersion()
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertEquals(first, reopened.latestVersion())
                assertNull(reopened.get(key(2)))
                reopened.put(key(3), value(3))
                assertTrue(reopened.versionOf(key(3)) > first)

                // floor も発行済み版に数える。compact(10) の次の書き込みは 11 以降
                reopened.compact(10)
                reopened.put(key(4), value(4))
                assertEquals(11, reopened.versionOf(key(4)))
            } finally {
                reopened.close()
            }

            val again = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertEquals(11, again.latestVersion())
                assertContentEquals(value(4), again.get(key(4)))
                assertContentEquals(value(3), again.get(key(3)))
            } finally {
                again.close()
            }
        }
    }

    @Test
    fun compactRecordsFloorAndContractSurvivesReopen() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.putAt(key(1), value(2), 2)
            engine.putAt(key(2), value(3), 1)
            engine.compact(1)
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                // floor 未満は例外、floor 自体は読める、最新は変わらない
                assertFailsWith<IllegalArgumentException> { reopened.getAt(key(1), 0) }
                assertContentEquals(value(1), reopened.getAt(key(1), 1))
                assertContentEquals(value(2), reopened.get(key(1)))
                assertContentEquals(value(3), reopened.get(key(2)))
                val compacted = assertIs<MvccScanResult.Compacted>(reopened.scanPrefixAt(ByteArray(0), 0, null, 10))
                assertEquals(1, compacted.floor)
                assertFailsWith<IllegalArgumentException> { reopened.retain(1) }
                assertEquals(2, reopened.latestVersion())
                // 各キーの floor 以下の最新 1 件は残る（版順: key-1@1, key-2@1, key-1@2）
                assertEquals(listOf(1L, 1L, 2L), reopened.exportHistory().map { it.version })
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun rewriteBaseStartsEmptyTailOfNextGeneration() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.putAt(key(2), value(2), 2)

            engine.rewriteBase()
            assertEquals(1, engine.generation())
            val tailBytes = readAll(files.tail)
            assertEquals(MvccWalFormat.TAIL_HEADER_LENGTH, tailBytes.size)
            assertEquals(1, MvccWalFormat.parseTailHeader(tailBytes))
            val (baseGeneration, checkpoint) = MvccWalFormat.parseBase(readAll(files.base))
            assertEquals(1, baseGeneration)
            assertEquals(2, checkpoint.records.size)
            assertEquals(2, checkpoint.latest)

            engine.putAt(key(3), value(3), 3)
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertEquals(1, reopened.generation())
                assertEquals(3, reopened.latestVersion())
                assertContentEquals(value(1), reopened.get(key(1)))
                assertContentEquals(value(3), reopened.get(key(3)))
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun rewriteBasePhysicallyRemovesCompactedHistory() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.putAt(key(1), value(2), 2)
            engine.putAt(key(1), value(3), 3)
            engine.compact(2)
            // tail には 3 版すべてのレコードが残っている
            assertTrue(readAll(files.tail).size > MvccWalFormat.TAIL_HEADER_LENGTH + 3 * 19)

            engine.rewriteBase()
            engine.close()

            val (_, checkpoint) = MvccWalFormat.parseBase(readAll(files.base))
            // v1 は floor 以下で最新ではないので物理的に除去される
            assertEquals(listOf(2L, 3L), checkpoint.records.filter { it.value != null }.map { it.version })
            assertEquals(2, checkpoint.floor)

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertContentEquals(value(2), reopened.getAt(key(1), 2))
                assertContentEquals(value(3), reopened.get(key(1)))
                assertFailsWith<IllegalArgumentException> { reopened.getAt(key(1), 1) }
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun tornTailIsTruncatedOnReopen() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.putAt(key(2), value(2), 2)
            engine.close()
            val intact = readAll(files.tail)

            // クラッシュ時の部分書き込みを模倣して、不完全なレコードを末尾に追加する
            overwrite(files.tail, intact + byteArrayOf(1, 0, 0, 0, 0, 0, 0, 0, 3))

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertEquals(2, reopened.latestVersion())
                assertContentEquals(value(1), reopened.get(key(1)))
                assertEquals(intact.size.toLong(), readAll(files.tail).size.toLong())
                reopened.putAt(key(3), value(3), 3)
            } finally {
                reopened.close()
            }

            val again = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertEquals(3, again.latestVersion())
                assertContentEquals(value(3), again.get(key(3)))
            } finally {
                again.close()
            }
        }
    }

    @Test
    fun badCrcInCompleteRecordIsRejected() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.close()

            val bytes = readAll(files.tail)
            // key 領域の 1 バイトを壊す（長さは変わらないので完全なレコードになる）
            bytes[MvccWalFormat.TAIL_HEADER_LENGTH + 12] = (bytes[MvccWalFormat.TAIL_HEADER_LENGTH + 12] + 1).toByte()
            overwrite(files.tail, bytes)

            assertFailsWith<MvccCorruptionException> { FileMvccStorageEngine.open(files.base, files.tail) }
        }
    }

    @Test
    fun badTailMagicIsRejected() = runTest {
        withFiles { files ->
            overwrite(files.tail, "not-a-mvcc-tail".encodeToByteArray())
            assertFailsWith<MvccCorruptionException> { FileMvccStorageEngine.open(files.base, files.tail) }
        }
    }

    @Test
    fun badBaseIsRejected() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.rewriteBase()
            engine.close()

            val bytes = readAll(files.base)
            bytes[MvccWalFormat.BASE_HEADER_LENGTH + 40] = (bytes[MvccWalFormat.BASE_HEADER_LENGTH + 40] + 1).toByte()
            overwrite(files.base, bytes)

            // base が壊れていても tail で誤魔化さず、empty state にもしない
            assertFailsWith<MvccCorruptionException> { FileMvccStorageEngine.open(files.base, files.tail) }
        }
    }

    @Test
    fun staleTailOlderThanBaseIsDiscarded() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.putAt(key(2), value(2), 2)
            val staleTail = readAll(files.tail)
            assertEquals(0, MvccWalFormat.parseTailHeader(staleTail))

            // base は置き換えたが tail は置き換える前に中断した、という状態を作る
            engine.rewriteBase()
            engine.putAt(key(3), value(3), 3)
            engine.close()
            overwrite(files.tail, staleTail)

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                // 世代 0 の tail は base（世代 1）に含まれるので破棄され、base の状態だけが残る
                assertEquals(1, reopened.generation())
                assertContentEquals(value(1), reopened.get(key(1)))
                assertContentEquals(value(2), reopened.get(key(2)))
                assertNull(reopened.get(key(3)))
                assertEquals(2, reopened.latestVersion())
                assertEquals(1, MvccWalFormat.parseTailHeader(readAll(files.tail)))
                assertEquals(MvccWalFormat.TAIL_HEADER_LENGTH, readAll(files.tail).size)
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun leftoverTmpFilesAreCleanedOnOpen() = runTest {
        withFiles { files ->
            overwrite(files.baseTmp, "leftover".encodeToByteArray())
            overwrite(files.tailTmp, "leftover".encodeToByteArray())

            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertEquals(0, engine.latestVersion())
                assertFailsWith<FsFileNotFoundException> { readAll(files.baseTmp) }
                assertFailsWith<FsFileNotFoundException> { readAll(files.tailTmp) }
            } finally {
                engine.close()
            }
        }
    }

    @Test
    fun compactProtectsRetainedSnapshotAndRecordsFloorAfterRelease() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            engine.putAt(key(1), value(2), 2)
            val retained = engine.retain(1)
            assertFailsWith<IllegalArgumentException> { engine.compact(2) }
            assertContentEquals(value(1), engine.getAt(key(1), 1))
            engine.release(retained)
            engine.compact(2)
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                // pin は復元時に持ち越さない。floor は tail の FLOOR レコードから復元される
                assertFailsWith<IllegalArgumentException> { reopened.getAt(key(1), 1) }
                assertContentEquals(value(2), reopened.getAt(key(1), 2))
                assertEquals(listOf(2L), reopened.exportHistory().map { it.version })
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun explicitFlushPolicyStillRestoresAfterFlushAndClose() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail, syncEveryWrite = false)
            engine.putAt(key(1), value(1), 1)
            engine.flush()
            engine.putAt(key(2), value(2), 2)
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail, syncEveryWrite = false)
            try {
                assertContentEquals(value(1), reopened.get(key(1)))
                assertContentEquals(value(2), reopened.get(key(2)))
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun operationsAfterCloseFail() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.close()
            assertFailsWith<IllegalStateException> { engine.putAt(key(1), value(1), 1) }
            assertFailsWith<IllegalStateException> { engine.put(key(1), value(1)) }
            assertFailsWith<IllegalStateException> { engine.compact(1) }
            assertFailsWith<IllegalStateException> { engine.rewriteBase() }
            // 読み取りは閉じた後もできる（メモリ状態を壊さない）
            assertEquals(0, engine.latestVersion())
        }
    }

    @Test
    fun oversizedKeyIsRejectedBeforeAppending() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            val before = readAll(files.tail).size
            assertFailsWith<IllegalArgumentException> {
                engine.putAt(ByteArray(MvccWalFormat.MAX_KEY_BYTES + 1), value(1), 1)
            }
            assertEquals(before, readAll(files.tail).size)
            assertEquals(0, engine.latestVersion())
            engine.close()
        }
    }

    @Test
    fun tailThresholdTriggersAutomaticBaseRewrite() = runTest {
        withFiles { files ->
            // PUT レコード（key 5 バイト / value 7 バイト）は 31 バイト。
            // 閾値 113 = ヘッダ 13 + 100 なので、4 件目（106→137）の追記を越えた
            // 5 件目の追記の开始前に書き直しが発火する
            val threshold = MvccWalFormat.TAIL_HEADER_LENGTH.toLong() + 100
            val engine = FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = threshold)
            for (i in 1..5) engine.putAt(key(i), value(i), i.toLong())
            assertEquals(1, engine.generation())
            // 書き直しの後に追記された 1 件だけが残る
            assertEquals(MvccWalFormat.TAIL_HEADER_LENGTH + 31, readAll(files.tail).size)
            for (i in 1..5) assertContentEquals(value(i), engine.get(key(i)))
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = threshold)
            try {
                assertEquals(1, reopened.generation())
                assertEquals(5, reopened.latestVersion())
                for (i in 1..5) assertContentEquals(value(i), reopened.get(key(i)))
                // 閾値を越えるごとに書き直しが繰り返し発火する
                reopened.putAt(key(6), value(6), 6)
                reopened.putAt(key(7), value(7), 7)
                reopened.putAt(key(8), value(8), 8)
                reopened.putAt(key(9), value(9), 9)
                reopened.putAt(key(10), value(10), 10)
                assertTrue(reopened.generation() >= 2)
                assertContentEquals(value(10), reopened.get(key(10)))
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun belowThresholdTailIsNotRewritten() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            for (i in 1..5) engine.putAt(key(i), value(i), i.toLong())
            // 既定閾値（1 MiB）未満なので base は書き直されない
            assertEquals(0, engine.generation())
            assertEquals(0, MvccWalFormat.parseTailHeader(readAll(files.tail)))
            engine.close()
        }
    }

    @Test
    fun thresholdMustExceedTailHeader() = runTest {
        withFiles { files ->
            assertFailsWith<IllegalArgumentException> {
                FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = MvccWalFormat.TAIL_HEADER_LENGTH.toLong())
            }
            assertFailsWith<IllegalArgumentException> {
                FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = 0)
            }
        }
    }
}
