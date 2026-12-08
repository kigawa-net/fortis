plugins {
    kotlin("jvm")
    kotlin("plugin.serialization") version "2.3.20"
    application
}

kotlin {
    jvmToolchain(25)
}

application {
    mainClass.set("net.kigawa.fortis.backup.MainKt")
}

dependencies {
    implementation(project(":raft"))
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.9.0")

    testImplementation(project(":server"))
    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.12.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    // テスト専用: クライアント/サーバ証明書をその場で作る
    testImplementation("org.bouncycastle:bcpkix-jdk18on:1.86")
    testImplementation("org.bouncycastle:bcprov-jdk18on:1.87")
}

tasks.test {
    useJUnitPlatform()
}
