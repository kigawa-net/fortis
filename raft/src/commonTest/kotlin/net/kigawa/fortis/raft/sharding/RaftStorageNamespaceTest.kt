package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.io.fs.Fs
import net.kigawa.fortis.io.fs.FsPath
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals

// Node・レンジごとに永続ストレージのパスが分離されることを確認する
class RaftStorageNamespaceTest {
    @Test
    fun includesNodeIdAndRangeIdInPaths() {
        val root = Fs.getPath("fortis-data")
        val node = RaftStorageNamespace(root, "node-1")
        val left = node.range("left")
        val right = node.range("right")

        assertEquals("fortis-data/nodes/node-1", node.nodeDirectory.toString())
        assertEquals("fortis-data/nodes/node-1/ranges/left", left.directory.toString())
        assertEquals("fortis-data/nodes/node-1/ranges/left/raft.log", left.log.path.toString())
        assertEquals("fortis-data/nodes/node-1/ranges/left/raft.state", left.state.path.toString())
        assertEquals("fortis-data/nodes/node-1/ranges/left/raft.snapshot", left.snapshot.path.toString())
        assertEquals("fortis-data/nodes/node-1/ranges/left/mvcc/base", left.mvccBase.path.toString())
        assertEquals("fortis-data/nodes/node-1/ranges/left/mvcc/tail", left.mvccTail.path.toString())
        assertNotEquals(left.log, right.log)
        assertNotEquals(left.state, right.state)
        assertNotEquals(left.snapshot, right.snapshot)
        assertNotEquals(left.mvccBase, right.mvccBase)
        assertNotEquals(left.mvccTail, right.mvccTail)
    }

    @Test
    fun separatesNodesOnSharedRoot() {
        val root = FsPath(
            listOf("var", "lib", "fortis").map { FsPath.Element.Name(it) },
            isAbsolute = true,
        )
        val first = RaftStorageNamespace(root, "node-1").range("range-a")
        val second = RaftStorageNamespace(root, "node-2").range("range-a")

        assertEquals("/var/lib/fortis/nodes/node-1/ranges/range-a/raft.log", first.log.path.toString())
        assertEquals("/var/lib/fortis/nodes/node-2/ranges/range-a/raft.log", second.log.path.toString())
        assertNotEquals(first.log, second.log)
    }

    @Test
    fun rejectsUnsafePathSegments() {
        val root = Fs.getPath("fortis-data")
        for (bad in listOf("", ".", "..", "a/b", "a\\b", "a\u0000b")) {
            assertFailsWith<IllegalArgumentException> { RaftStorageNamespace(root, bad) }
            assertFailsWith<IllegalArgumentException> { RaftStorageNamespace(root, "node").range(bad) }
        }
    }

    @Test
    fun equalityUsesNodeAndRangeIdentity() {
        val root = Fs.getPath("fortis-data")
        assertEquals(
            RaftStorageNamespace(root, "node").range("range"),
            RaftStorageNamespace(root, "node").range("range"),
        )
        assertNotEquals(
            RaftStorageNamespace(root, "node").range("range"),
            RaftStorageNamespace(root, "node").range("other"),
        )
        assertNotEquals(
            RaftStorageNamespace(root, "node").range("range"),
            RaftStorageNamespace(root, "other").range("range"),
        )
    }
}
