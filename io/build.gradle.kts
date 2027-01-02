plugins {
    kotlin("multiplatform") version "2.5.0"
}

kotlin {
    jvm()
    macosArm64()
    linuxX64()

    sourceSets {
        val nativeMain = create("nativeMain") {
            dependsOn(commonMain.get())
        }
        macosArm64Main.get().dependsOn(nativeMain)
        linuxX64Main.get().dependsOn(nativeMain)

        val nativeTest = create("nativeTest") {
            dependsOn(commonTest.get())
        }
        macosArm64Test.get().dependsOn(nativeTest)
        linuxX64Test.get().dependsOn(nativeTest)

        commonMain.dependencies {
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
        }
        jvmTest.dependencies {
            implementation(kotlin("test-junit"))
        }
    }
}
