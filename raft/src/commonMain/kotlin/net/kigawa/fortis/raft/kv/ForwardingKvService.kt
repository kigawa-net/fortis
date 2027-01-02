package net.kigawa.fortis.raft.kv

/**
 * フォロワーに届いた単一レンジの `Submit` を、応答のリーダーヒントが指すノードへ
 * 1 ホップ転送する KV サービス（docs/kv-transaction-protocol.md 5 節 案 2）。
 *
 * [delegate] が `NOT_LEADER` と [KvResponse.Error.leaderHint] を返したときだけ [forward] を呼ぶ。
 * ヒントがこのノード自身・ヒント無し・転送経路が無い構成では、そのまま `NOT_LEADER` を返す。
 * 転送された要求を処理する側（[handleForwarded]）は再転送しない。
 *
 * 転送の対象は書き込みの `Submit` のみ。読み取りはクライアントがヒント先へ再送する
 * （[docs/kv-api-protocol.md] 6 節）。
 */
class ForwardingKvService(
    private val delegate: KvService,
    private val nodeId: String,
    private val forward: (suspend (nodeId: String, principal: String, request: KvRequest.Submit) -> KvResponse)?,
) : KvService {
    override suspend fun handle(principal: String, request: KvRequest): KvResponse {
        val response = delegate.handle(principal, request)
        if (request !is KvRequest.Submit || forward == null) return response
        val hint = (response as? KvResponse.Error)
            ?.takeIf { it.code == KvErrorCode.NOT_LEADER }
            ?.leaderHint
            ?: return response
        if (hint == nodeId) return response
        return forward(hint, principal, request)
    }

    override suspend fun handleForwarded(principal: String, request: KvRequest): KvResponse =
        delegate.handleForwarded(principal, request)
}
