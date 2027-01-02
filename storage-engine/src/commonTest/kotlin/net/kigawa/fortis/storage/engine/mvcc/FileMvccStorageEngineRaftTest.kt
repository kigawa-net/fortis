package net.kigawa.fortis.storage.engine.mvcc

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.deleteIfExists
import net.kigawa.fortis.io.fs.openRead
import net.kigawa.fortis.io.fs.openWrite

/**
 * 永続 MVCC エンジンの Raft 管理モード。版は log index、条件付き batch は変更と受付記録を
 * 1 レコードにまとめ、スナップショットの置き換えと publish で base を書き直すことを検証する。
 */
class FileMvccStorageEngineRaftTest {
    private class Files {
        private val id = Random.nextLong()
        val base = Fs.getPath("mvcc-raft-test-$id.base").toFile()
        val tail = Fs.getPath("mvcc-raft-test-$id.tail").toFile()
        val baseTmp = Fs.getPath("mvcc-raft-test-$id.base${FileMvccStorageEngine.BASE_TMP_SUFFIX}").toFile()
        val tailTmp = Fs.getPath("mvcc-raft-test-$id.tail${FileMvccStorageEngine.TAIL_TMP_SUFFIX}").toFile()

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
    private val side = "receipt".encodeToByteArray()

    /** [ByteArray] は等価比較を持たないので、付随記録は内容で比べる。 */
    private fun assertSides(expected: Map<Long, ByteArray>, actual: Map<Long, ByteArray>) {
        assertEquals(expected.keys, actual.keys)
        for ((index, bytes) in expected) assertContentEquals(bytes, actual.getValue(index))
    }
    private fun put(index: Int, valueIndex: Int = index) = MvccMutation(key(index), value(valueIndex))

    @Test
    fun raftModeRejectsLocalWritesAndLateBindingAfterLocalWrites() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            assertFailsWith<IllegalStateException> { engine.put(key(1), value(1)) }
            assertFailsWith<IllegalStateException> { engine.delete(key(1)) }
            assertFailsWith<IllegalStateException> { engine.compact(1) }
            assertFailsWith<IllegalStateException> { engine.bindToRaft() }
            // Raft 管理下でも明示版 API と applyEntry は使える
            engine.putAt(key(1), value(1), 1)
            engine.applyEntry(2, listOf(put(2)), side)
            assertContentEquals(value(1), engine.get(key(1)))
            engine.close()

            // ローカル書き込み後に Raft へ結び付けることはできない
            val local = FileMvccStorageEngine.open(files.base, files.tail)
            local.put(key(9), value(9))
            assertFailsWith<IllegalStateException> { local.bindToRaft() }
            local.close()
        }
    }

    @Test
    fun applyEntryPersistsMutationsAndSideRecordTogether() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail, syncEveryWrite = false)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1), MvccMutation(key(2), null)), side)
            assertSides(mapOf(1L to side), engine.sideRecords())
            assertContentEquals(value(1), engine.get(key(1)))
            assertNull(engine.get(key(2)))
            assertEquals(1, engine.versionOf(key(2)))
            engine.applyEntry(2, listOf(put(3)), null)
            assertSides(mapOf(1L to side), engine.sideRecords())
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail, syncEveryWrite = false)
            try {
                assertContentEquals(value(1), reopened.get(key(1)))
                assertNull(reopened.get(key(2)))
                assertEquals(1, reopened.versionOf(key(2)))
                assertContentEquals(value(3), reopened.get(key(3)))
                assertEquals(2, reopened.latestVersion())
                assertSides(mapOf(1L to side), reopened.sideRecords())
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun applyEntryWithOnlySideRecordIsPersisted() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            // PREPARE や拒否された batch は変更を持たず、受付記録だけを残す
            engine.applyEntry(4, emptyList(), side)
            assertEquals(0, engine.latestVersion())
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertSides(mapOf(4L to side), reopened.sideRecords())
                assertEquals(0, reopened.latestVersion())
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun applyEntryRequiresIncreasingIndex() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            engine.applyEntry(5, listOf(put(1)), null)
            assertFailsWith<IllegalStateException> { engine.applyEntry(5, listOf(put(2)), null) }
            assertFailsWith<IllegalStateException> { engine.applyEntry(3, emptyList(), side) }
            // 変更も付随記録も無いエントリは何も書かない
            engine.applyEntry(6, emptyList(), null)
            assertEquals(5, engine.latestVersion())
            assertEquals(emptyMap(), engine.sideRecords())
            engine.applyEntry(6, listOf(put(2)), null)
            assertEquals(6, engine.latestVersion())
            engine.close()
        }
    }

    @Test
    fun replicatedGcBoundaryRecordsFloor() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1, 1)), null)
            engine.applyEntry(2, listOf(put(1, 2)), null)
            engine.applyEntry(3, listOf(put(2)), null)
            // safe point 2 は版 1 までを圧縮する
            engine.applyReplicatedGcBoundary(2)
            assertEquals(listOf(1L, 2L, 3L), engine.exportHistory().map { it.version })
            assertFailsWith<IllegalArgumentException> { engine.getAt(key(1), 0) }
            val checkpoint = engine.checkpoint()
            assertEquals(1, checkpoint.compactedFloor)
            assertEquals(listOf(1L, 2L, 3L), checkpoint.history.map { it.version })
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertFailsWith<IllegalArgumentException> { reopened.getAt(key(1), 0) }
                assertContentEquals(value(1), reopened.getAt(key(1), 1))
                // 適用済み最大版を超える境界は最大版までしか圧縮しない（Raft 管理下で呼ぶ）
                reopened.bindToRaft()
                reopened.applyReplicatedGcBoundary(10)
                assertEquals(listOf(2L, 3L), reopened.exportHistory().map { it.version })
                assertFailsWith<IllegalArgumentException> { reopened.getAt(key(1), 1) }
            } finally {
                reopened.close()
            }

            val again = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertFailsWith<IllegalArgumentException> { again.getAt(key(1), 1) }
                assertEquals(3, again.checkpoint().compactedFloor)
            } finally {
                again.close()
            }
        }
    }

    @Test
    fun installCommittedSnapshotRewritesBaseAndDropsSides() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1)), side)
            engine.applyEntry(2, listOf(put(2)), side)

            engine.installCommittedSnapshot(
                listOf(MvccHistoryRecord(key(3), 7, value(3))),
                floor = 3,
                issuedTimestamp = 7,
            )
            // 置き換えは即座に base に反映され、tail は空になる
            assertEquals(1, engine.generation())
            assertEquals(MvccWalFormat.TAIL_HEADER_LENGTH, readAll(files.tail).size)
            assertNull(engine.get(key(1)))
            assertContentEquals(value(3), engine.get(key(3)))
            assertEquals(emptyMap(), engine.sideRecords())
            assertEquals(7, engine.latestVersion())
            engine.applyEntry(8, listOf(put(4)), side)
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertEquals(1, reopened.generation())
                assertNull(reopened.get(key(1)))
                assertNull(reopened.get(key(2)))
                assertContentEquals(value(3), reopened.get(key(3)))
                assertContentEquals(value(4), reopened.get(key(4)))
                assertFailsWith<IllegalArgumentException> { reopened.getAt(key(3), 2) }
                // floor は読めるが、key-3 は版 7 で初めて現れる
                assertNull(reopened.getAt(key(3), 3))
                assertContentEquals(value(3), reopened.getAt(key(3), 7))
                assertSides(mapOf(8L to side), reopened.sideRecords())
                assertEquals(8, reopened.latestVersion())
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun onSnapshotPublishedClearsSidesAndKeepsData() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1)), side)
            engine.applyEntry(2, listOf(put(2)), side)

            engine.onSnapshotPublished()
            assertEquals(1, engine.generation())
            assertEquals(MvccWalFormat.TAIL_HEADER_LENGTH, readAll(files.tail).size)
            assertEquals(emptyMap(), engine.sideRecords())
            assertContentEquals(value(2), engine.get(key(2)))
            engine.applyEntry(3, listOf(put(3)), side)
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertContentEquals(value(1), reopened.get(key(1)))
                assertContentEquals(value(3), reopened.get(key(3)))
                assertSides(mapOf(3L to side), reopened.sideRecords())
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun rewriteBaseWithoutSnapshotKeepsSides() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1)), side)
            engine.rewriteBase()
            assertEquals(1, engine.generation())
            assertSides(mapOf(1L to side), engine.sideRecords())
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertSides(mapOf(1L to side), reopened.sideRecords())
                assertContentEquals(value(1), reopened.get(key(1)))
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun tornEntryRecordIsDroppedWhole() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail, syncEveryWrite = false)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1)), side)
            engine.close()
            val intact = readAll(files.tail)

            // 2 つ目の ENTRY の書き込みが途中で止まった状態（kind と index と count だけ）
            val partial = intact + byteArrayOf(4, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 1)
            overwrite(files.tail, partial)

            val reopened = FileMvccStorageEngine.open(files.base, files.tail, syncEveryWrite = false)
            try {
                // 変更も付随記録も書き込まれていないので、片方だけが復元されることはない
                assertSides(mapOf(1L to side), reopened.sideRecords())
                assertEquals(1, reopened.latestVersion())
                assertNull(reopened.get(key(2)))
                assertEquals(intact.size, readAll(files.tail).size)
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun badEntrySideLengthIsRejected() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1)), side)
            engine.close()
            val bytes = readAll(files.tail)
            // 1 つ目の ENTRY: kind(1) index(8) count(4) mutation(1+2+5+4+7=19) sideLen(4) side(7) crc(4)
            val sideLengthOffset = MvccWalFormat.TAIL_HEADER_LENGTH + 1 + 8 + 4 + 19
            assertEquals(7, MvccWalFormat.readInt(bytes, sideLengthOffset))
            MvccWalFormat.writeInt(bytes, sideLengthOffset, -2)
            // crc を合わせて完全なレコードにする
            val crcOffset = MvccWalFormat.TAIL_HEADER_LENGTH + 1 + 8 + 4 + 19 + 4 + 7
            MvccWalFormat.writeInt(bytes, crcOffset, net.kigawa.fortis.storage.engine.segment.Crc32.value(bytes, MvccWalFormat.TAIL_HEADER_LENGTH, crcOffset - MvccWalFormat.TAIL_HEADER_LENGTH))
            overwrite(files.tail, bytes)
            assertFailsWith<MvccCorruptionException> { FileMvccStorageEngine.open(files.base, files.tail) }
        }
    }

    @Test
    fun standalonePutsStillRoundTripAfterFormatChange() = runTest {
        withFiles { files ->
            val engine = FileMvccStorageEngine.open(files.base, files.tail)
            engine.putAt(key(1), value(1), 1)
            assertTrue(engine.deleteAt(key(1), 2))
            engine.close()
            val reopened = FileMvccStorageEngine.open(files.base, files.tail)
            try {
                assertNull(reopened.get(key(1)))
                assertContentEquals(value(1), reopened.getAt(key(1), 1))
                assertNull(reopened.getAt(key(1), 2))
                assertEquals(emptyMap(), reopened.sideRecords())
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun tailThresholdRewriteKeepsSideRecords() = runTest {
        withFiles { files ->
            // ENTRY レコード（1 mutation + side 7 バイト）は 47 バイト。
            // 閾値 63 = ヘッダ 13 + 50 なので、3 件目の追記の开始前に書き直しが発火する
            val threshold = MvccWalFormat.TAIL_HEADER_LENGTH.toLong() + 50
            val engine = FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = threshold)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1)), side)
            engine.applyEntry(2, listOf(put(2)), side)
            engine.applyEntry(3, listOf(put(3)), side)
            assertEquals(1, engine.generation())
            assertEquals(MvccWalFormat.TAIL_HEADER_LENGTH + 47, readAll(files.tail).size)
            assertSides(mapOf(1L to side, 2L to side, 3L to side), engine.sideRecords())
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = threshold)
            try {
                assertEquals(1, reopened.generation())
                assertContentEquals(value(1), reopened.get(key(1)))
                assertContentEquals(value(3), reopened.get(key(3)))
                assertEquals(3, reopened.latestVersion())
                assertSides(mapOf(1L to side, 2L to side, 3L to side), reopened.sideRecords())
            } finally {
                reopened.close()
            }
        }
    }

    @Test
    fun tailThresholdRewriteIsConsistentWithReplicatedGc() = runTest {
        withFiles { files ->
            val threshold = MvccWalFormat.TAIL_HEADER_LENGTH.toLong() + 50
            val engine = FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = threshold)
            engine.bindToRaft()
            engine.applyEntry(1, listOf(put(1, 1)), null)
            engine.applyEntry(2, listOf(put(1, 2)), null)
            engine.applyEntry(3, listOf(put(1, 3)), null)
            // 3 件目の追記の开始前に閾値書き直しが発火する（base には floor 0 の全履歴）
            assertEquals(1, engine.generation())
            // safe point 3 は版 2 までを圧縮する。メモリでは版 1 が物理削除され、
            // FLOOR レコードは書き直しの新しい tail に追記される
            engine.applyReplicatedGcBoundary(3)
            assertEquals(listOf(2L, 3L), engine.exportHistory().map { it.version })
            engine.close()

            val reopened = FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = threshold)
            try {
                // base（版 1,2）+ tail の ENTRY(3) と FLOOR(2)。FLOOR の再生は
                // compactLocked を伴うので、版 1 はメモリから物理削除される
                assertEquals(2, reopened.checkpoint().compactedFloor)
                assertEquals(listOf(2L, 3L), reopened.exportHistory().map { it.version })
                assertFailsWith<IllegalArgumentException> { reopened.getAt(key(1), 1) }
                assertContentEquals(value(2), reopened.getAt(key(1), 2))
                assertContentEquals(value(3), reopened.get(key(1)))
                assertEquals(3, reopened.latestVersion())
                // 書き直し後は base にも圧縮後の履歴だけが残る
                reopened.rewriteBase()
                reopened.close()
                val again = FileMvccStorageEngine.open(files.base, files.tail, tailRewriteThresholdBytes = threshold)
                try {
                    assertEquals(listOf(2L, 3L), again.exportHistory().map { it.version })
                    assertFailsWith<IllegalArgumentException> { again.getAt(key(1), 1) }
                } finally {
                    again.close()
                }
            } finally {
                reopened.close()
            }
        }
    }
}
