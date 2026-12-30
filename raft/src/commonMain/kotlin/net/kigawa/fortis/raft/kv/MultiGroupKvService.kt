package net.kigawa.fortis.raft.kv

import net.kigawa.fortis.raft.sharding.MultiRaftRouter

/**
 * 静的なレンジ構成で、単一 Group の [KvService] に要求を振り分けるサービス。
 *
 * - `GetWithRevision`: キーの担当レンジへ
 * - `Submit` / `Lookup`: 条件と変更の全キーが同一レンジならそこへ。跨ぐ場合は
 *   `INVALID_ARGUMENT`（レンジをまたぐ atomic batch はトランザクション API の範囲）
 * - `Scan`: prefix が単一レンジに収まるならそこへ。複数レンジ構成での空 prefix や、
 *   境界を跨ぐ prefix は `INVALID_ARGUMENT`（複数レンジの走査は `RangeScan` を使う）
 * - `RangeScan`: [rangeScan] に委譲
 *
 * リーダーでないノードへの要求は、委譲先のサービスが `NOT_LEADER`（ヒント付き）で返す。
 * 認証と allow-list の認可はここで行い、委譲先でもう一度検証される。
 */
class MultiGroupKvService(
    private val router: MultiRaftRouter,
    private val groups: Map<String, KvService>,
    private val rangeScan: KvService,
    private val allowedPrincipals: Set<String>? = null,
) : KvService {
    init {
        require(groups.keys == router.groups.keys) {
            "services must cover exactly the router ranges: router=${router.groups.keys} services=${groups.keys}"
        }
    }

    override suspend fun handle(principal: String, request: KvRequest): KvResponse {
        if (principal.isEmpty()) {
            return KvResponse.Error(KvErrorCode.UNAUTHENTICATED, "client certificate carries no principal")
        }
        if (allowedPrincipals != null && principal !in allowedPrincipals) {
            return KvResponse.Error(KvErrorCode.PERMISSION_DENIED, "principal is not allowed")
        }
        if (request is KvRequest.RangeScan) return rangeScan.handle(principal, request)
        if (request is KvRequest.Scan) return handleScan(principal, request)

        val keys = when (request) {
            is KvRequest.GetWithRevision -> listOf(request.key)
            is KvRequest.Submit -> request.batch.keys()
            is KvRequest.Lookup -> request.batch.keys()
            is KvRequest.Scan -> error("handled above")
            is KvRequest.RangeScan -> error("handled above")
        }
        val rangeIds = keys.map(router::rangeIdOf).toSet()
        if (rangeIds.size != 1) {
            return invalid("batch spans ${rangeIds.size} ranges; a conditional batch must target a single range")
        }
        return groups.getValue(rangeIds.single()).handle(principal, request)
    }

    private suspend fun handleScan(principal: String, request: KvRequest.Scan): KvResponse {
        // 単一レンジ構成なら空 prefix でもレンジを跨がない
        if (request.prefix.isEmpty() && router.groups.size > 1) {
            return invalid("Scan with an empty prefix spans multiple ranges; use RangeScan")
        }
        val slices = router.planScan(request.prefix, prefixEnd(request.prefix))
        if (slices.size != 1) {
            return invalid("Scan prefix spans ${slices.size} ranges; use RangeScan")
        }
        return groups.getValue(slices.single().route.rangeId.value).handle(principal, request)
    }

    private fun invalid(reason: String) = KvResponse.Error(KvErrorCode.INVALID_ARGUMENT, reason)

    private fun KvConditionalBatch.keys(): List<ByteArray> =
        conditions.map { it.key } + mutations.map { it.key }

    /** [prefix] に続く最小のキー。全バイトが 0xFF の場合は上限なし。 */
    private fun prefixEnd(prefix: ByteArray): ByteArray? {
        val end = prefix.copyOf()
        for (index in end.indices.reversed()) {
            if (end[index] != 0xFF.toByte()) {
                end[index] = (end[index] + 1).toByte()
                return end.copyOf(index + 1)
            }
        }
        return null
    }
}
