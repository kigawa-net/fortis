package net.kigawa.fortis.server

import kotlinx.coroutines.runBlocking

/**
 * Fortis KV サーバのエントリポイント。
 *
 * ```sh
 * FORTIS_DATA_DIR=/var/lib/fortis \
 * FORTIS_NODE_ID=node-1 \
 * FORTIS_TLS_CERT=/etc/fortis/tls/server.pem \
 * FORTIS_TLS_KEY=/etc/fortis/tls/server-key.pem \
 * FORTIS_TLS_CA=/etc/fortis/tls/ca.pem \
 * FORTIS_ALLOWED_PRINCIPALS=recl \
 * ./fortis-server
 * ```
 *
 * 設定はすべて環境変数（[ServerConfig]）。SIGTERM / SIGINT で [FortisKvServer.close] が走る。
 */
fun main() {
    val config = try {
        ServerConfig.fromEnv()
    } catch (failure: IllegalArgumentException) {
        System.err.println("refused to start: ${failure.message}")
        kotlin.system.exitProcess(2)
    }

    val server = try {
        runBlocking { FortisKvServer.start(config) }
    } catch (failure: Throwable) {
        System.err.println("refused to start: ${failure.message}")
        failure.printStackTrace()
        kotlin.system.exitProcess(1)
    }

    Runtime.getRuntime().addShutdownHook(Thread {
        try {
            server.close()
        } catch (failure: Throwable) {
            System.err.println("shutdown failed: ${failure.message}")
        }
    })

    // メインスレッドは閉じるまで待つ（shutdown hook が SIGTERM で走る）
    Thread.currentThread().join()
}
