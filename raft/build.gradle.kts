plugins {
    kotlin("multiplatform") version "2.3.20"
}

kotlin {
    jvm()
    macosArm64()
    linuxX64()

    sourceSets {
        val nativeTest = create("nativeTest") {
            dependsOn(commonTest.get())
        }
        macosArm64Test.get().dependsOn(nativeTest)
        linuxX64Test.get().dependsOn(nativeTest)

        commonMain.dependencies {
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")
            implementation(project(":io"))
            implementation(project(":storage-engine"))
            implementation(project(":kv-engine"))
            implementation(project(":graph-engine"))
            implementation(project(":query-engine"))
        }

        jvmMain.dependencies {
            implementation("io.netty:netty-codec-classes-quic:4.2.18.Final")
            runtimeOnly("io.netty:netty-codec-native-quic:4.2.18.Final:linux-x86_64")
            runtimeOnly("io.netty:netty-codec-native-quic:4.2.18.Final:osx-aarch_64")
        }

        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.10.1")
        }

        jvmTest.dependencies {
            implementation("org.bouncycastle:bcpkix-jdk18on:1.86")
            implementation("org.bouncycastle:bcprov-jdk18on:1.86")
        }
    }
}
