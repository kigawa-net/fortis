package net.kigawa.fortis.raft.kv

/**
 * 受信フレームを [KvResponse] に変換する共通通処理（サーバの応答ロジック）。
 *
 * - バージョン不一致は [KvErrorCode.PROTOCOL_VERSION_UNSUPPORTED]
 * - デコード不能なフレームは [KvErrorCode.INVALID_ARGUMENT]
 * - ハンドラの例外は [KvErrorCode.INTERNAL]
 */
internal object KvApiResponder {
    suspend fun respond(
        handle: suspend (principal: String, request: KvRequest) -> KvResponse,
        principal: String,
        frame: ByteArray,
    ): KvResponse = try {
        when (val version = KvApiCodec.versionOf(frame)) {
            null, KvApiCodec.VERSION -> handle(principal, KvApiCodec.decodeRequest(frame))
            else -> KvResponse.Error(
                KvErrorCode.PROTOCOL_VERSION_UNSUPPORTED,
                "server speaks KV API version ${KvApiCodec.VERSION}, client sent $version",
            )
        }
    } catch (cause: IllegalArgumentException) {
        KvResponse.Error(KvErrorCode.INVALID_ARGUMENT, cause.message ?: "invalid request")
    } catch (cause: Throwable) {
        KvResponse.Error(KvErrorCode.INTERNAL, cause.message ?: "internal error")
    }
}
