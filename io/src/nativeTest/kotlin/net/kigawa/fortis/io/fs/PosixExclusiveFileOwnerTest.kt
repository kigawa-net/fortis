@file:OptIn(kotlinx.cinterop.ExperimentalForeignApi::class)

package net.kigawa.fortis.io.fs

import kotlinx.cinterop.addressOf
import kotlinx.cinterop.alloc
import kotlinx.cinterop.convert
import kotlinx.cinterop.memScoped
import kotlinx.cinterop.ptr
import kotlinx.cinterop.toKString
import kotlinx.cinterop.usePinned
import platform.posix.O_CREAT
import platform.posix.O_WRONLY
import platform.posix.close
import platform.posix.free
import platform.posix.getenv
import platform.posix.lstat
import platform.posix.mkdir
import platform.posix.mkdtemp
import platform.posix.open
import platform.posix.realpath
import platform.posix.rmdir
import platform.posix.stat
import platform.posix.symlink
import platform.posix.unlink
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class PosixExclusiveFileOwnerTest {
    @Test
    fun secondOwnerRejectedAndNewOwnerAllowedAfterClose() {
        val directory = tempDir("fortis-native-owner")
        try {
            val first = PosixExclusiveFileOwner.tryAcquire(pathOf(directory))
            try {
                assertFailsWith<WriterAlreadyOwned> {
                    PosixExclusiveFileOwner.tryAcquire(pathOf(directory))
                }
                assertTrue(exists("$directory/.fortis-writer.lock"))
            } finally {
                first.close()
                first.close() // closing a held owner must be idempotent
            }
            PosixExclusiveFileOwner.tryAcquire(pathOf(directory)).use { reopened ->
                assertEquals(realPath(directory), reopened.dataDirectory.toString())
            }
        } finally {
            unlink("$directory/.fortis-writer.lock")
            rmdir(directory)
        }
    }

    @Test
    fun symlinkLockIsRejectedBeforeFileOpen() {
        val directory = tempDir("fortis-native-symlink")
        val otherDir = tempDir("fortis-native-other")
        val other = "$otherDir/other"
        try {
            createFile(other)
            check(symlink(other, "$directory/.fortis-writer.lock") == 0) { "symlink failed" }
            assertFailsWith<IllegalArgumentException> {
                PosixExclusiveFileOwner.tryAcquire(pathOf(directory))
            }
        } finally {
            unlink("$directory/.fortis-writer.lock")
            unlink(other)
            rmdir(otherDir)
            rmdir(directory)
        }
    }

    @Test
    fun parentSymlinkAliasesResolveToTheSameOwnerDirectory() {
        val parent = tempDir("fortis-native-parent")
        val real = "$parent/real"
        val replica = "$real/replica"
        val alias = "$parent/alias"
        try {
            check(mkdir(real, 493.convert()) == 0) { "mkdir real failed" }
            check(mkdir(replica, 493.convert()) == 0) { "mkdir replica failed" }
            check(symlink(real, alias) == 0) { "symlink failed" }
            PosixExclusiveFileOwner.tryAcquire(pathOf("$alias/replica")).use { first ->
                assertEquals(realPath(replica), first.dataDirectory.toString())
                assertFailsWith<WriterAlreadyOwned> {
                    PosixExclusiveFileOwner.tryAcquire(pathOf(replica))
                }
            }
        } finally {
            unlink("$replica/.fortis-writer.lock")
            unlink(alias)
            rmdir(replica)
            rmdir(real)
            rmdir(parent)
        }
    }

    @Test
    fun missingDirectoryIsRejectedWithoutCreatingDataRoot() {
        val parent = tempDir("fortis-native-missing")
        val missing = "$parent/not-created"
        try {
            assertFailsWith<IllegalArgumentException> {
                PosixExclusiveFileOwner.tryAcquire(pathOf(missing))
            }
            assertTrue(!exists(missing))
        } finally {
            rmdir(parent)
        }
    }

    @Test
    fun symlinkDataRootIsRejected() {
        val parent = tempDir("fortis-native-root-symlink")
        val real = "$parent/real"
        val alias = "$parent/alias"
        try {
            check(mkdir(real, 493.convert()) == 0) { "mkdir real failed" }
            check(symlink(real, alias) == 0) { "symlink failed" }
            assertFailsWith<IllegalArgumentException> {
                PosixExclusiveFileOwner.tryAcquire(pathOf(alias))
            }
        } finally {
            unlink(alias)
            rmdir(real)
            rmdir(parent)
        }
    }

    @Test
    fun verifyLockFileIdentityDetectsReplacementAndClosedOwner() {
        val directory = tempDir("fortis-native-identity")
        val lockPath = "$directory/.fortis-writer.lock"
        val owner = PosixExclusiveFileOwner.tryAcquire(pathOf(directory))
        try {
            owner.verifyLockFileIdentity()
            unlink(lockPath)
            createFile(lockPath)
            assertFailsWith<FsException> { owner.verifyLockFileIdentity() }
            unlink(lockPath)
            owner.close()
            assertFailsWith<FsException> { owner.verifyLockFileIdentity() }
        } finally {
            owner.close()
            unlink(lockPath)
            rmdir(directory)
        }
    }

    private fun tempDir(prefix: String): String {
        val base = getenv("TMPDIR")?.toKString() ?: "/tmp"
        val template = "$base/$prefix-XXXXXX".encodeToByteArray() + byteArrayOf(0)
        return template.usePinned {
            mkdtemp(it.addressOf(0))?.toKString() ?: error("mkdtemp failed")
        }
    }

    private fun pathOf(value: String): FsPath {
        val absolute = value.startsWith("/")
        val body = if (absolute) value.removePrefix("/") else value
        return Fs.getPath(body.split("/"), absolute)
    }

    private fun realPath(value: String): String {
        val resolved = realpath(value, null) ?: error("realpath failed")
        try {
            return resolved.toKString()
        } finally {
            free(resolved)
        }
    }

    private fun exists(value: String): Boolean = memScoped {
        val info = alloc<stat>()
        lstat(value, info.ptr) == 0
    }

    private fun createFile(value: String) {
        val fd = open(value, O_CREAT or O_WRONLY, 420)
        check(fd >= 0) { "open failed: $value" }
        close(fd)
    }
}
