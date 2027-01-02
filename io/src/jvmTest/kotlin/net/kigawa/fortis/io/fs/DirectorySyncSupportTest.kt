package net.kigawa.fortis.io.fs

import java.nio.file.Files
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertFailsWith

class DirectorySyncSupportTest {
    @Test
    fun acceptsExistingDirectory() = runBlocking {
        val directory = Files.createTempDirectory("fortis-dir-sync-")
        try {
            Fs.getPath(directory.toString()).toFile().verifyDirectorySyncSupport()
        } finally {
            Files.deleteIfExists(directory)
        }
    }

    @Test
    fun missingDirectoryFailsClosed() = runBlocking<Unit> {
        val parent = Files.createTempDirectory("fortis-dir-sync-missing-")
        try {
            val missing = Fs.getPath(parent.resolve("not-created").toString()).toFile()
            assertFailsWith<FsException> {
                missing.verifyDirectorySyncSupport()
            }
        } finally {
            Files.deleteIfExists(parent)
        }
    }
}
