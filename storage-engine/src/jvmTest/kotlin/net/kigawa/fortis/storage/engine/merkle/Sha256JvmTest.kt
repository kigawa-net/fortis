package net.kigawa.fortis.storage.engine.merkle

import java.security.MessageDigest
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertTrue

/** JVM の MessageDigest と照合して純 Kotlin 実装の SHA-256 を検証する。 */
class Sha256JvmTest {
    @Test
    fun matchesJvmMessageDigest() {
        val random = Random(42)
        for (size in listOf(0, 1, 31, 32, 54, 55, 56, 57, 63, 64, 65, 111, 112, 127, 128, 129, 255, 256, 257, 1000, 1024, 4097)) {
            val data = ByteArray(size).also { random.nextBytes(it) }
            val expected = MessageDigest.getInstance("SHA-256").digest(data)
            assertTrue(
                expected.contentEquals(Sha256.digest(data)),
                "SHA-256 mismatch at $size bytes",
            )
        }
    }
}
