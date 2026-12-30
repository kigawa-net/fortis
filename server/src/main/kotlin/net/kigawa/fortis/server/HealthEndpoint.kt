package net.kigawa.fortis.server

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.util.concurrent.Executors

/**
 * k8s の liveness / readiness プローブ用の最小 HTTP エンドポイント。
 *
 * - `GET /health` → 常に 200（プロセスが応答できること）
 * - `GET /ready` → リーダーで KV サーバが受け付け中なら 200、そうでなければ 503
 * - `GET /metrics` → [metrics] を渡したときだけ Prometheus text 形式のメトリクス（[PrometheusText.CONTENT_TYPE]）
 *
 * QUIC は UDP のため kubelet から直接は確かめられないので、TCP で別ポートを出す。
 * このポートは認証しない。プローブとスクレイプが届く範囲にだけ公開すること。
 */
internal class HealthEndpoint(
    host: String,
    port: Int,
    private val ready: () -> Boolean,
    private val metrics: (() -> String?)? = null,
) {
    private val server: HttpServer = HttpServer.create(InetSocketAddress(host, port), 0)
    private val executor = Executors.newFixedThreadPool(2)

    /** 実際に待ち受けたポート（ポート0指定時は割り当て後の値）。 */
    val boundPort: Int
        get() = server.address.port

    /** `/metrics` を待ち受けるか。 */
    val servesMetrics: Boolean
        get() = metrics != null

    fun start() {
        server.createContext("/health") { exchange -> respond(exchange, 200, "ok") }
        server.createContext("/ready") {
            respond(it, if (ready()) 200 else 503, if (ready()) "ready" else "not ready")
        }
        if (metrics != null) {
            server.createContext("/metrics") { exchange ->
                val body = metrics()
                if (body == null) {
                    respond(exchange, 503, "metrics unavailable")
                } else {
                    respond(exchange, 200, body, PrometheusText.CONTENT_TYPE)
                }
            }
        }
        server.executor = executor
        server.start()
    }

    fun close() {
        server.stop(0)
        executor.shutdown()
    }

    private fun respond(exchange: HttpExchange, status: Int, body: String, contentType: String = "text/plain; charset=utf-8") {
        val bytes = body.encodeToByteArray()
        exchange.responseHeaders.add("Content-Type", contentType)
        exchange.sendResponseHeaders(status, bytes.size.toLong())
        exchange.responseBody.use { it.write(bytes) }
    }
}
