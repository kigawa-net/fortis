package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.raft.scan.ScanEntry

/** split のデータ移行が継続不能な状態になった（リダイレクト先不明・リーダー不在・ループ）。 */
class SplitMigrationException(message: String) : IllegalStateException(message)

/**
 * split 時の実データ移行（全体設計 §6/§7）。
 *
 * Meta の `splitRange` はメタデータだけを原子的に切り替え、「データとグループの準備は
 * 呼び出し側が行う」。この移行器はそのデータ部分を担当する:
 *
 * 1. 親レンジを SPLITTING にしてクライアント書き込みを止める（[managers] の全ノードを fence）
 * 2. 子レンジの境界を確定する（Meta の split と同じ世代計算: 親 epoch + 2）
 * 3. [prepareChildren] で呼び出し側に子グループの作成させる
 * 4. 親の全レコードをクォーラ確認読み取りで子へ Put する（リダイレクト追従）
 * 5. 呼び出し側が Meta で split を確定し、`reconcile` で親を retire する
 *
 * 親が SPLITTING のあいだのクライアント書き込みは `RangeUnavailable` / `StaleRangeEpoch`
 * で拒否されるため、コピー完了 → Meta split → ルーティング切替の順でデータ欠損が起きない。
 *
 * - tombstone は移行しない（子レンジでは不在と同じ扱い）
 * - revision は子レンジの Raft log index として振り直される（レンジごとにログは独立）
 * - 同じ Value は Content Hash で重複排除されるので、移行前後でノード数は増えない
 *
 * プロセスをまたぐ fence は Meta の `beginSplit`（`MetaCommand.BeginSplit`）で配信する:
 *
 * ```
 * meta.beginSplit(parent, epoch)            // 全レプリカへ SPLITTING 配信
 * for (node in replicas) reconcile(...)     // snapshot を渡してローカル fence
 * migrator.migrate(...)                     // データ移行（ローカル fence ループは冪等の保険）
 * meta.splitRange(parent, epoch + 1, ...)   // 原子切替（expectedEpoch = SPLITTING の世代）
 * for (node in replicas) reconcile(...)     // 親 retire + 子のルーティング確定
 * ```
 *
 * [managers] には親レプリカ全ノードのマネージャを渡すこと（単一プロセス内構成）。
 * Meta fence + reconcile が済んでいればローカル fence ループは冪等で何もしない。
 */
class RangeSplitMigrator(
    private val managers: Map<String, RaftGroupManager>,
) {
    init {
        require(managers.isNotEmpty()) { "at least one node manager is required" }
    }

    /** 移行の結果。[parent] は SPLITTING の親経路（epoch + 1）、子は Meta split と同じ epoch。 */
    data class Result(
        val parent: RangeRoute,
        val left: RangeMetadata,
        val right: RangeMetadata,
        val moved: Int,
    )

    /**
     * [parent] を [splitKey] で分割し、全レコードを子へ移す。
     *
     * [leaderNodeId] は親レンジのリーダーのノード ID。[prepareChildren] は子レンジの
     * メタデータを受け取り、全ノードで子グループを作る際に呼ぶ（子のリーダー選出もここで）。
     * 冪等: 途中失敗しても同じ [parent] 経路で呼び直せる（beginSplit は再開可能）。
     */
    suspend fun migrate(
        leaderNodeId: String,
        parent: RangeRoute,
        splitKey: ByteArray,
        left: RangeId,
        right: RangeId,
        pageSize: Int = DEFAULT_PAGE_SIZE,
        prepareChildren: suspend (left: RangeMetadata, right: RangeMetadata) -> Unit,
    ): Result {
        require(pageSize > 0) { "page size must be positive" }
        // 1. fence: 親レプリカ全ノードのローカル metadata を SPLITTING にする（冪等）。
        //    リーダー交代しても新しいリーダーが書き込みを受けないことを保証する。
        for (manager in managers.values) {
            try {
                manager.beginSplit(parent)
            } catch (expected: RangeUnavailableException) {
                // このノードは親グループを持たない（fence 不要）
            }
        }
        val leader = managers[leaderNodeId]
            ?: throw SplitMigrationException("unknown leader node: $leaderNodeId")
        val splitting = leader.beginSplit(parent)
        val splittingRoute = RangeRoute(GroupHandle(splitting.rangeId.value), splitting.epoch)
        val (leftMeta, rightMeta) = splitting.splitAt(splitKey, left, right)

        // 2. 子グループの準備（呼び出し側が全ノードで作る）
        prepareChildren(leftMeta, rightMeta)

        // 3. 親の全レコードを子へ転送する
        val leftRoute = RangeRoute(GroupHandle(leftMeta.rangeId.value), leftMeta.epoch)
        val rightRoute = RangeRoute(GroupHandle(rightMeta.rangeId.value), rightMeta.epoch)
        var after: ByteArray? = null
        var moved = 0
        while (true) {
            val page = readPage(leaderNodeId, splittingRoute, after, pageSize)
            if (page.isEmpty()) break
            for (entry in page) {
                val child = if (leftMeta.keyRange.contains(entry.key)) leftRoute else rightRoute
                write(leaderNodeId, child, entry.key, entry.value)
                moved++
            }
            after = page.last().key
        }
        return Result(splittingRoute, leftMeta, rightMeta, moved)
    }

    /**
     * 親の 1 ページを読む。非リーダーなら既知のリーダーへ追従し、
     * リーダーをまだ知らないノード（[RangeResponse.LeaderUnavailable]）は次のノードを試す。
     */
    private suspend fun readPage(
        nodeId: String,
        route: RangeRoute,
        after: ByteArray?,
        limit: Int,
    ): List<ScanEntry> {
        var current = nodeId
        repeat(MAX_REDIRECTS) {
            val manager = managers[current]
                ?: throw SplitMigrationException("unknown node while reading ${route.rangeId.value}: $current")
            when (val response = manager.splitSource(route, after, limit)) {
                is RangeResponse.Success -> return response.value
                is RedirectResponse -> current = response.leaderId
                is RangeResponse.LeaderUnavailable -> current = nextNode(current)
            }
        }
        throw SplitMigrationException(
            "parent range ${route.rangeId.value} has no reachable leader; retry the migration",
        )
    }

    /**
     * 子レンジへ 1 件書く。子のリーダーが別ノードなら追従する。
     * リーダーをまだ知らないノードは [RangeResponse.LeaderUnavailable] になるので、
     * 次のノード（子のリーダー自身を含む）を試す。
     */
    private suspend fun write(nodeId: String, route: RangeRoute, key: ByteArray, value: ByteArray) {
        var current = nodeId
        repeat(MAX_REDIRECTS) {
            val manager = managers[current]
                ?: throw SplitMigrationException("unknown node while writing ${route.rangeId.value}: $current")
            when (val response = manager.put(route, key, value)) {
                is RangeResponse.Success -> return
                is RedirectResponse -> current = response.leaderId
                is RangeResponse.LeaderUnavailable -> current = nextNode(current)
            }
        }
        throw SplitMigrationException(
            "child range ${route.rangeId.value} has no reachable leader; elect before migrating",
        )
    }

    /** ローテーションで次のノード（リーダー知識のないノードを回避するため）。 */
    private fun nextNode(current: String): String {
        val nodes = managers.keys.toList()
        val index = nodes.indexOf(current)
        return if (index < 0 || nodes.size == 1) nodes.first() else nodes[(index + 1) % nodes.size]
    }

    companion object {
        const val DEFAULT_PAGE_SIZE: Int = 256
        private const val MAX_REDIRECTS: Int = 8
    }
}
