package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.TimeoutCancellationException
import net.kigawa.fortis.raft.scan.MultiRangeScanClient
import net.kigawa.fortis.raft.scan.OpaqueCursor
import net.kigawa.fortis.raft.scan.RangeScanRequest
import net.kigawa.fortis.raft.scan.RangeScanResult
import net.kigawa.fortis.raft.sharding.MultiRaftRouter
import net.kigawa.fortis.raft.sharding.RaftGroupManager

/**
 * 複数 Range / 複数 Group 構成の公開 KV API ハンドラ（MVP）。
 *
 * 現在は [KvRequest.RangeScan] のみを扱い、`MultiRangeScanClient` に委譲する。
 * それ以外の操作は `Unsupported` を返す。認可は [SingleGroupKvService] と同じ
 * principal allow-list のみ。サーバ（QUIC transport）への配線は別段階。
 */
class MultiRangeKvService(
    private val manager: RaftGroupManager,
    private val routerProvider: () -> MultiRaftRouter,
    private val allowedPrincipals: Set<String>? = null,
) : KvService {
    constructor(
        manager: RaftGroupManager,
        router: MultiRaftRouter,
        allowedPrincipals: Set<String>? = null,
    ) : this(manager, { router }, allowedPrincipals)

    private val client = MultiRangeScanClient(manager)

    override suspend fun handle(principal: String, request: KvRequest): KvResponse {
        if (principal.isEmpty()) {
            return KvResponse.Error(KvErrorCode.UNAUTHENTICATED, "client certificate carries no principal")
        }
        if (allowedPrincipals != null && principal !in allowedPrincipals) {
            return KvResponse.Error(KvErrorCode.PERMISSION_DENIED, "principal is not allowed")
        }
        if (request !is KvRequest.RangeScan) {
            return KvResponse.Unsupported("multi-range service only supports RangeScan")
        }
        return try {
            rangeScan(request)
        } catch (cause: TimeoutCancellationException) {
            KvResponse.Unavailable("TIMEOUT")
        } catch (cause: IllegalArgumentException) {
            KvResponse.Error(KvErrorCode.INVALID_ARGUMENT, cause.message ?: "invalid argument")
        } catch (cause: Exception) {
            KvResponse.Error(KvErrorCode.INTERNAL, cause.message ?: "internal error")
        }
    }

    private suspend fun rangeScan(request: KvRequest.RangeScan): KvResponse {
        val response = client.scan(
            routerProvider(),
            RangeScanRequest(
                startInclusive = request.startInclusive,
                endExclusive = request.endExclusive,
                prefix = request.prefix,
                readRevisions = request.readRevisions,
                cursor = request.cursor?.let(::OpaqueCursor),
                pageSize = request.pageSize,
            ),
        )
        return when (response) {
            is RangeScanResult.Page -> KvResponse.RangeScanPage(
                entries = response.entries.map {
                    KvRangeScanEntry(it.key, it.value, it.revision, it.rangeId)
                },
                revisions = response.revisions,
                nextCursor = response.nextCursor?.toBytes(),
            )

            is RangeScanResult.RevisionCompacted ->
                KvResponse.RangeRevisionCompacted(response.rangeId, response.floor)
            is RangeScanResult.RevisionUnavailable ->
                KvResponse.RangeRevisionUnavailable(response.rangeId, response.revision, response.latest)
            is RangeScanResult.InvalidCursor -> KvResponse.InvalidCursor(response.reason)
            is RangeScanResult.Unavailable -> KvResponse.RangeUnavailable(response.rangeId, response.reason)
            is RangeScanResult.InvalidRangeChange -> KvResponse.InvalidRangeChange(response.rangeId)
            is RangeScanResult.Unsupported -> KvResponse.Unsupported(response.reason)
        }
    }
}
