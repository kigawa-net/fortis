package net.kigawa.fortis.raft.sharding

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

    private val io = MigrationIo(managers)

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
     *
     * [drainTransactions] は fence の前に呼ばれる。確定処理中のトランザクションがレンジへ
     * commit できるうちに片付けるためで、新しい `begin` を止めるのは呼び出し側の責務
     * （[net.kigawa.fortis.raft.txn.KvTransactionCoordinator.drainForReconfiguration] を渡す）。
     */
    suspend fun migrate(
        leaderNodeId: String,
        parent: RangeRoute,
        splitKey: ByteArray,
        left: RangeId,
        right: RangeId,
        pageSize: Int = DEFAULT_PAGE_SIZE,
        drainTransactions: suspend () -> Unit = {},
        prepareChildren: suspend (left: RangeMetadata, right: RangeMetadata) -> Unit,
    ): Result {
        require(pageSize > 0) { "page size must be positive" }
        // 0. 未確定トランザクションの片付け（新しい begin は呼び出し側が止めておく）。
        //    fence 後は確定処理中の取引がレンジへ commit できないため、フェンス前に呼ぶ。
        drainTransactions()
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
            ?: throw RangeMigrationException("unknown leader node: $leaderNodeId")
        val splitting = leader.beginSplit(parent)
        val splittingRoute = RangeRoute(GroupHandle(splitting.rangeId.value), splitting.epoch)
        val (leftMeta, rightMeta) = splitting.splitAt(splitKey, left, right)

        // 2. 子グループの準備（呼び出し側が全ノードで作る）
        prepareChildren(leftMeta, rightMeta)

        // 3. 親の全レコードを子へ転送する
        val leftRoute = RangeRoute(GroupHandle(leftMeta.rangeId.value), leftMeta.epoch)
        val rightRoute = RangeRoute(GroupHandle(rightMeta.rangeId.value), rightMeta.epoch)
        var moved = 0
        var after: ByteArray? = null
        while (true) {
            val page = io.readPage(leaderNodeId, splittingRoute, after, pageSize)
            if (page.isEmpty()) break
            for (entry in page) {
                val child = if (leftMeta.keyRange.contains(entry.key)) leftRoute else rightRoute
                io.write(leaderNodeId, child, entry.key, entry.value)
                moved++
            }
            after = page.last().key
        }
        return Result(splittingRoute, leftMeta, rightMeta, moved)
    }

    companion object {
        const val DEFAULT_PAGE_SIZE: Int = DEFAULT_MIGRATION_PAGE_SIZE
    }
}
