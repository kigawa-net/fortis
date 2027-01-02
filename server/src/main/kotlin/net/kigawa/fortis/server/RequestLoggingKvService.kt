package net.kigawa.fortis.server

import java.util.Locale
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.KvService
import net.kigawa.fortis.raft.logging.LogLevel
import net.kigawa.fortis.raft.logging.RaftLogger

/**
 * KV API の要求単位の構造化ログを出す [KvService] 装飾。
 *
 * `FORTIS_REQUEST_LOG=true` のときだけ有効にして使う。要求 1 件ごとに
 * `kv request request_id=... kind=... response=... code=... duration_ms=... principal=...` を
 * INFO で出す。クライアント側の `requestId` と突き合わせることで、失敗した要求が
 * サーバでどう扱われたかを追跡できる。span の伝播（分散 tracing）は対象外。
 *
 * 例外が抜けた場合は `response=Throwable error=<例外クラス名>` を出して再送出する。
 * 値そのもの（key / value）は出さない。
 */
internal class RequestLoggingKvService(
    private val delegate: KvService,
    private val logger: RaftLogger,
    private val clock: () -> Long = System::nanoTime,
) : KvService {
    override suspend fun handle(principal: String, request: KvRequest): KvResponse =
        logged(principal, request) { delegate.handle(principal, request) }

    /** 転送された要求も通常の要求と同じ形式で記録する。1 ホップ制限は委譲先が担う。 */
    override suspend fun handleForwarded(principal: String, request: KvRequest): KvResponse =
        logged(principal, request) { delegate.handleForwarded(principal, request) }

    private suspend fun logged(
        principal: String,
        request: KvRequest,
        call: suspend () -> KvResponse,
    ): KvResponse {
        val started = clock()
        try {
            val response = call()
            log(principal, request, started) {
                put("response", response::class.simpleName ?: "Unknown")
                (response as? KvResponse.Error)?.let { put("code", it.code.name) }
            }
            return response
        } catch (cause: Throwable) {
            if (cause is kotlinx.coroutines.CancellationException) throw cause
            log(principal, request, started) {
                put("response", "Throwable")
                put("error", cause::class.simpleName ?: "Unknown")
            }
            throw cause
        }
    }

    private fun log(
        principal: String,
        request: KvRequest,
        startedNanos: Long,
        fields: MutableMap<String, String>.() -> Unit,
    ) {
        val durationMs = (clock() - startedNanos) / 1_000_000.0
        logger.log(
            LogLevel.INFO,
            COMPONENT,
            EVENT,
            buildMap {
                put("request_id", request.requestId)
                put("kind", request::class.simpleName ?: "Unknown")
                fields()
                put("duration_ms", String.format(Locale.ROOT, "%.3f", durationMs))
                put("principal", principal)
            },
        )
    }

    private companion object {
        const val COMPONENT = "kv"
        const val EVENT = "request"
    }
}
