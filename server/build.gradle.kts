plugins {
    kotlin("jvm")
    application
}

kotlin {
    jvmToolchain(25)
}

application {
    mainClass.set("net.kigawa.fortis.server.MainKt")
}

dependencies {
    implementation(project(":raft"))
    implementation(project(":io"))
    implementation(project(":storage-engine"))
    implementation(project(":kv-engine"))
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")

    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.12.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    // テスト専用: クライアント/サーバ証明書をその場で作る
    testImplementation("org.bouncycastle:bcpkix-jdk18on:1.87")
    testImplementation("org.bouncycastle:bcprov-jdk18on:1.86")
}

tasks.test {
    useJUnitPlatform()
}
