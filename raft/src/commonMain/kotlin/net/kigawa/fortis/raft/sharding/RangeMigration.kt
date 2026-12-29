package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.raft.scan.ScanEntry

/** split / merge のデータ移行が継続不能な状態になった（リダイレクト先不明・リーダー不在・ループ）。 */
class RangeMigrationException(message: String) : IllegalStateException(message)

/** split / merge 移行の既定ページサイズ（レコード件数）。 */
const val DEFAULT_MIGRATION_PAGE_SIZE: Int = 256

/**
 * 移行ループの I/O: 移行元レンジからの quorum 確認ページ読み取りと、移行先への Put。
 *
 * - 非リーダーなら [RedirectResponse] のリーダーへ追従する
 * - リーダーをまだ知らないノード（[RangeResponse.LeaderUnavailable]）は次のノードへローテーションする
 */
internal class MigrationIo(private val managers: Map<String, RaftGroupManager>) {
    private val nodeIds = managers.keys.toList()

    /** 移行元の 1 ページを読む。 */
    suspend fun readPage(
        nodeId: String,
        route: RangeRoute,
        after: ByteArray?,
        limit: Int,
    ): List<ScanEntry> {
        var current = nodeId
        repeat(MAX_ATTEMPTS) {
            val manager = managers[current]
                ?: throw RangeMigrationException("unknown node while reading ${route.rangeId.value}: $current")
            when (val response = manager.migrationSource(route, after, limit)) {
                is RangeResponse.Success -> return response.value
                is RedirectResponse -> current = response.leaderId
                is RangeResponse.LeaderUnavailable -> current = nextNode(current)
            }
        }
        throw RangeMigrationException(
            "range ${route.rangeId.value} has no reachable leader while reading; retry the migration",
        )
    }

    /** 移行先へ 1 件書く。 */
    suspend fun write(nodeId: String, route: RangeRoute, key: ByteArray, value: ByteArray) {
        var current = nodeId
        repeat(MAX_ATTEMPTS) {
            val manager = managers[current]
                ?: throw RangeMigrationException("unknown node while writing ${route.rangeId.value}: $current")
            when (val response = manager.put(route, key, value)) {
                is RangeResponse.Success -> return
                is RedirectResponse -> current = response.leaderId
                is RangeResponse.LeaderUnavailable -> current = nextNode(current)
            }
        }
        throw RangeMigrationException(
            "range ${route.rangeId.value} has no reachable leader while writing; elect before migrating",
        )
    }

    /**
     * [sources]（リーダー想定ノードと移行元の経路）の全レコードを [target] へ移す。
     * ページングで読み、1 件ずつ書く。移動したレコード数を返す。
     */
    suspend fun copyAll(
        sources: List<Pair<String, RangeRoute>>,
        target: RangeRoute,
        pageSize: Int,
    ): Int {
        var moved = 0
        for ((nodeId, route) in sources) {
            var after: ByteArray? = null
            while (true) {
                val page = readPage(nodeId, route, after, pageSize)
                if (page.isEmpty()) break
                for (entry in page) {
                    write(nodeId, target, entry.key, entry.value)
                    moved++
                }
                after = page.last().key
            }
        }
        return moved
    }

    /** ローテーションで次のノード（リーダー知識のないノードを回避するため）。 */
    private fun nextNode(current: String): String {
        val index = nodeIds.indexOf(current)
        return if (index < 0 || nodeIds.size == 1) nodeIds.first() else nodeIds[(index + 1) % nodeIds.size]
    }

    companion object {
        private const val MAX_ATTEMPTS: Int = 8
    }
}
