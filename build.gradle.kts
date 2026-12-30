import org.gradle.api.tasks.testing.logging.TestExceptionFormat
import org.gradle.api.tasks.testing.logging.TestLogEvent

plugins {
    kotlin("multiplatform") version "2.3.20"
}

kotlin {
    macosArm64("macos") {
        binaries {
            executable()
        }
    }
    linuxX64("linux") {
        binaries {
            executable()
        }
    }

    sourceSets {
        val commonMain = getByName("commonMain")
        val nativeMain = create("nativeMain") {
            dependsOn(commonMain)
            kotlin.srcDirs("src/nativeMain/kotlin")
        }
        val macosMain = getByName("macosMain") {
            dependsOn(nativeMain)
        }
        val linuxMain = getByName("linuxMain") {
            dependsOn(nativeMain)
        }
    }
}

// 失敗した JVM テストはメッセージとスタックトレースをログに出す。
// Forgejo の CI では test report の artifact を取得できないため、ログだけで切り分けられるようにする。
subprojects {
    tasks.withType<Test>().configureEach {
        testLogging {
            events(TestLogEvent.FAILED)
            exceptionFormat = TestExceptionFormat.FULL
        }
    }
}
