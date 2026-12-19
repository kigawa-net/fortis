plugins {
    kotlin("multiplatform") version "2.3.20"
}

kotlin {
    jvm()
    macosArm64()
    linuxX64()

    sourceSets {
        commonMain.dependencies {
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
            // KvRecord が storage-engine の NodeHash を公開 API として持つため api で公開する
            api(project(":storage-engine"))
        }

        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.11.0")
            // Segment ストアを使うテストから io（FortisFile / Fs）を参照する
            implementation(project(":io"))
        }
    }
}
