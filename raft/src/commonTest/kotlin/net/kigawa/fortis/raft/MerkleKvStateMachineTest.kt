package net.kigawa.fortis.raft

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import net.kigawa.fortis.kv.engine.KvEngine
import net.kigawa.fortis.kv.engine.MemoryKvRecordStore
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.storage.engine.merkle.MemoryMerkleNodeStore

class MerkleKvStateMachineTest {
    private fun key(name: String): ByteArray = name.encodeToByteArray()

    private fun put(name: String, value: String): RaftCommand.Put =
        RaftCommand.Put(key(name), value.encodeToByteArray())

    private fun delete(name: String): RaftCommand.Delete = RaftCommand.Delete(key(name))

    private fun sm(namespace: Long = 0L): MerkleKvStateMachine = MerkleKvStateMachine(
        KvEngine(MemoryKvRecordStore(), MemoryMerkleNodeStore()),
        NamespaceId(namespace),
    )

    @Test
    fun putDeleteAndGet() = runTest {
        val sm = sm()
        sm.applyAt(put("a", "value-1"), 7)

        assertContentEquals("value-1".encodeToByteArray(), sm.get(key("a")))
        assertEquals(7L, sm.getRecord(key("a"))!!.revision)

        sm.applyAt(delete("a"), 8)
        assertNull(sm.get(key("a")))
        // 削除は tombstone として記録される（削除時の revision が確認できる）
        val tombstone = sm.getRecord(key("a"))!!
        assertTrue(tombstone.deleted)
        assertEquals(8L, tombstone.revision)
    }

    @Test
    fun sameCommandsProduceIdenticalStateAcrossReplicas() = runTest {
        val shared = "shared-value-" + "x".repeat(2000)
        val commands = listOf(
            put("a", shared) to 1L,
            put("b", shared) to 2L, // 同じ Value → 同じ Root（重複排除）
            put("c", "other-" + "y".repeat(1500)) to 3L,
            delete("c") to 4L,
        )
        val replicas = listOf(sm(), sm())
        for (replica in replicas) {
            for ((command, version) in commands) {
                replica.applyAt(command, version)
            }
        }

        val exports = replicas.map { it.kv.exportRecordsAndNodes() }
        // レプリカ間でノード集合とレコードが一致する
        assertEquals(exports[0].second.map { it.first }.toSet(), exports[1].second.map { it.first }.toSet())
        assertEquals(exports[0].first.map { it.root }.toSet(), exports[1].first.map { it.root }.toSet())
        // Key A と B は同じ Value → 同じ Root を共有
        val recordsByName = exports[0].first.associateBy { it.key.key.decodeToString() }
        assertEquals(recordsByName["a"]!!.root, recordsByName["b"]!!.root)
    }

    @Test
    fun snapshotRoundtripRestoresRecordsAndNodes() = runTest {
        val sm = sm()
        val shared = "payload-" + "z".repeat(3000)
        sm.applyAt(put("a", shared), 1)
        sm.applyAt(put("b", shared), 2)
        sm.applyAt(put("c", "gone"), 3)
        sm.applyAt(delete("c"), 4)
        val snapshot = sm.snapshotData()

        val restored = sm()
        restored.restoreSnapshot(snapshot)

        assertContentEquals(shared.encodeToByteArray(), restored.get(key("a")))
        assertContentEquals(shared.encodeToByteArray(), restored.get(key("b")))
        assertNull(restored.get(key("c")))
        val original = sm.kv.exportRecordsAndNodes()
        val rebuilt = restored.kv.exportRecordsAndNodes()
        assertEquals(original.first.map { it.root }.toSet(), rebuilt.first.map { it.root }.toSet())
        assertEquals(original.second.map { it.first }.toSet(), rebuilt.second.map { it.first }.toSet())
    }

    @Test
    fun restoreRequiresEmptyTarget() = runTest {
        val sm = sm()
        sm.applyAt(put("a", "v"), 1)
        val snapshot = sm.snapshotData()

        val target = sm()
        target.restoreSnapshot(snapshot)
        assertFailsWith<IllegalStateException> { target.restoreSnapshot(snapshot) }
    }

    @Test
    fun conditionalBatchIsRejected() = runTest {
        val sm = sm()
        val request = ConditionalBatchRequest(
            "principal",
            "req-1",
            emptyList(),
            listOf(KvMutation.Put(key("a"), byteArrayOf(1))),
        )
        assertFailsWith<IllegalStateException> { sm.applyAt(RaftCommand.ConditionalBatch(request), 1) }
    }

    @Test
    fun namespacesAreIsolated() = runTest {
        val ns1 = sm(namespace = 1L)
        val ns2 = sm(namespace = 2L)
        ns1.applyAt(put("a", "one"), 1)
        ns2.applyAt(put("a", "two"), 1)

        assertContentEquals("one".encodeToByteArray(), ns1.get(key("a")))
        assertContentEquals("two".encodeToByteArray(), ns2.get(key("a")))
    }
}
