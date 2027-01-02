@file:OptIn(kotlinx.cinterop.ExperimentalForeignApi::class, kotlin.concurrent.atomics.ExperimentalAtomicApi::class)

package net.kigawa.fortis.io.fs

import kotlinx.cinterop.alloc
import kotlinx.cinterop.convert
import kotlinx.cinterop.memScoped
import kotlinx.cinterop.ptr
import kotlinx.cinterop.toKString
import platform.posix.EACCES
import platform.posix.EAGAIN
import platform.posix.ELOOP
import platform.posix.F_SETLK
import platform.posix.F_UNLCK
import platform.posix.F_WRLCK
import platform.posix.O_CREAT
import platform.posix.O_NOFOLLOW
import platform.posix.O_RDWR
import platform.posix.SEEK_SET
import platform.posix.S_IFDIR
import platform.posix.S_IFLNK
import platform.posix.S_IFMT
import platform.posix.S_IFREG
import platform.posix.close
import platform.posix.errno
import platform.posix.fcntl
import platform.posix.flock
import platform.posix.free
import platform.posix.fstat
import platform.posix.lstat
import platform.posix.open
import platform.posix.realpath
import platform.posix.stat
import kotlin.concurrent.atomics.AtomicReference

/**
 * POSIX (Native) filesystem writer ownership (fortis#53), the Native counterpart of
 * JVM `JvmExclusiveFileOwner`. Used to keep a single durable writer per replica directory.
 *
 * Advisory lock (`fcntl` write lock) plus a fail-closed identity check, not a fencing token:
 * Native interoperability, network filesystems and aliasing are outside this class's scope.
 */
class PosixExclusiveFileOwner private constructor(
    val dataDirectory: FsPath,
    private val lockPath: String,
    private val fd: Int,
    private val device: Long,
    private val inode: Long,
) : AutoCloseable {
    private var closed = false

    /**
     * Advisory diagnostic/fail-closed check, not an atomic fencing mechanism:
     * a malicious replacement can race with the following disk operation.
     */
    fun verifyLockFileIdentity() {
        if (closed) {
            throw FsException("Replica writer lock is no longer held: $dataDirectory")
        }
        try {
            memScoped {
                val held = alloc<stat>()
                if (fstat(fd, held.ptr) != 0) {
                    throw FsException("Replica writer lock is no longer held: $dataDirectory (errno=$errno)")
                }
                if (held.st_dev.toLong() != device || held.st_ino.toLong() != inode) {
                    throw FsException("Replica writer lock file identity has changed: $dataDirectory")
                }
                val current = alloc<stat>()
                if (lstat(lockPath, current.ptr) != 0) {
                    throw FsException("Replica writer lock path is unavailable: $dataDirectory (errno=$errno)")
                }
                val regular = (current.st_mode.toInt() and S_IFMT) == S_IFREG
                if (!regular || current.st_dev.toLong() != device || current.st_ino.toLong() != inode) {
                    throw FsException("Replica writer lock file identity has changed: $dataDirectory")
                }
            }
        } catch (failure: FsException) {
            throw failure
        } catch (failure: Throwable) {
            throw FsException("Replica writer lock check failed: $dataDirectory", failure)
        }
    }

    override fun close() {
        if (!closed) {
            closed = true
            try {
                applyLock(fd, F_UNLCK)
            } finally {
                try {
                    close(fd)
                } finally {
                    PosixWriterLockRegistry.release(lockPath)
                }
            }
        }
    }

    companion object {
        private const val LOCK_FILE = ".fortis-writer.lock"

        /**
         * Never opens WAL, RaftLog or Snapshot before acquiring ownership.
         * Only accepts an already-existing real directory; does not resolve/permit
         * a symlinked data root or pre-existing symlinked lock file.
         */
        fun tryAcquire(directory: FsPath): PosixExclusiveFileOwner {
            val requested = directory.toString().ifEmpty { "." }
            memScoped {
                val dirStat = alloc<stat>()
                val isRealDirectory = lstat(requested, dirStat.ptr) == 0 &&
                    (dirStat.st_mode.toInt() and S_IFMT) == S_IFDIR
                if (!isRealDirectory) {
                    throw IllegalArgumentException("Replica data root must be an existing non-symlink directory")
                }
            }
            // The leaf directory is already rejected if symlinked. Resolve symlinked
            // ANCESTORS to a stable physical path so distinct path aliases cannot
            // masquerade as different replica directories.
            val canonicalPath = try {
                resolveRealPath(requested)
            } catch (failure: Throwable) {
                throw FsException("Cannot resolve replica data root: $directory", failure)
            }
            val canonicalDirectory = absoluteFsPath(canonicalPath)
            val lockPath = lockPath(canonicalPath)
            memScoped {
                val lockStat = alloc<stat>()
                if (lstat(lockPath, lockStat.ptr) == 0 &&
                    (lockStat.st_mode.toInt() and S_IFMT) == S_IFLNK
                ) {
                    throw IllegalArgumentException("Symlinked writer lock file is not allowed")
                }
            }
            // fcntl locks are per-process, so the in-process registry mirrors the JVM
            // FileLock overlapping-lock rejection before any descriptor is opened.
            if (!PosixWriterLockRegistry.claim(lockPath)) {
                throw WriterAlreadyOwned(canonicalDirectory)
            }
            var fd = -1
            try {
                fd = open(lockPath, O_RDWR or O_CREAT or O_NOFOLLOW, 420) // 0644, restricted further by umask.
                if (fd < 0) {
                    val failure = errno
                    if (failure == ELOOP) {
                        throw IllegalArgumentException("Symlinked writer lock file is not allowed")
                    }
                    throw FsException("open failed for $lockPath: errno=$failure")
                }
                val lockFailure = applyLock(fd, F_WRLCK)
                if (lockFailure != 0) {
                    if (lockFailure == EAGAIN || lockFailure == EACCES) {
                        throw WriterAlreadyOwned(canonicalDirectory)
                    }
                    throw FsException("fcntl lock failed for $lockPath: errno=$lockFailure")
                }
                memScoped {
                    val opened = alloc<stat>()
                    if (fstat(fd, opened.ptr) != 0) {
                        throw FsException("fstat failed for $lockPath: errno=$errno")
                    }
                    val pathStat = alloc<stat>()
                    if (lstat(lockPath, pathStat.ptr) != 0) {
                        throw FsException("Writer lock path is unavailable: $canonicalDirectory (errno=$errno)")
                    }
                    val openedRegular = (opened.st_mode.toInt() and S_IFMT) == S_IFREG
                    val pathMatches = pathStat.st_dev.toLong() == opened.st_dev.toLong() &&
                        pathStat.st_ino.toLong() == opened.st_ino.toLong()
                    if (!openedRegular || !pathMatches) {
                        throw FsException("Writer lock path is not the opened regular file: $lockPath")
                    }
                    return PosixExclusiveFileOwner(
                        canonicalDirectory,
                        lockPath,
                        fd,
                        opened.st_dev.toLong(),
                        opened.st_ino.toLong(),
                    ).also { it.verifyLockFileIdentity() }
                }
            } catch (failure: Throwable) {
                if (fd >= 0) {
                    try {
                        applyLock(fd, F_UNLCK)
                    } catch (_: Throwable) {
                        // Keep the original failure.
                    }
                    try {
                        close(fd)
                    } catch (closeFailure: Throwable) {
                        failure.addSuppressed(closeFailure)
                    }
                }
                PosixWriterLockRegistry.release(lockPath)
                throw failure
            }
        }

        private fun applyLock(fd: Int, type: Int): Int = memScoped {
            val descriptor = alloc<flock>()
            descriptor.l_type = type.convert()
            descriptor.l_whence = SEEK_SET.convert()
            descriptor.l_start = 0
            descriptor.l_len = 1
            if (fcntl(fd, F_SETLK, descriptor.ptr) == 0) 0 else errno
        }

        private fun lockPath(directory: String): String =
            if (directory.endsWith("/")) directory + LOCK_FILE else "$directory/$LOCK_FILE"

        private fun resolveRealPath(path: String): String {
            val resolved = realpath(path, null)
                ?: throw FsException("realpath failed for $path: errno=$errno")
            try {
                return resolved.toKString()
            } finally {
                free(resolved)
            }
        }

        private fun absoluteFsPath(path: String): FsPath {
            val isAbsolute = path.startsWith("/")
            val body = if (isAbsolute) path.removePrefix("/") else path
            return Fs.getPath(body.split("/"), isAbsolute)
        }
    }
}

/**
 * Thrown when another writer already holds the advisory lock for a replica directory.
 */
class WriterAlreadyOwned(directory: FsPath) :
    FsException("Another durable writer owns replica directory: $directory")

private object PosixWriterLockRegistry {
    private val held = AtomicReference<Set<String>>(emptySet())

    fun claim(path: String): Boolean {
        while (true) {
            val current = held.load()
            if (path in current) return false
            if (held.compareAndSet(current, current + path)) return true
        }
    }

    fun release(path: String) {
        while (true) {
            val current = held.load()
            if (path !in current) return
            if (held.compareAndSet(current, current - path)) return
        }
    }
}
