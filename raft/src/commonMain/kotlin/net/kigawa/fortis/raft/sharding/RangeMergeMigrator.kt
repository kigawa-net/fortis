package net.kigawa.fortis.raft.sharding

/**
 * merge 時の実データ移行（全体設計 §6/§7）。split の逆。
 *
 * Meta の `merge` はメタデータだけを原子的に切り替える。この移行器はデータ部分を担当する:
 *
 * 1. 隣接する二つのレンジを MERGING にしてクライアントアクセスを止める（[managers] の全ノードを fence）
 * 2. 統合先レンジの境界を確定する（Meta の merge と同じ世代計算: `max(left, right) + 2`）
 * 3. [prepareMerged] で呼び出し側に統合先グループを作らせる
 * 4. 左右両レンジの全レコードを統合先へ Put する（リダイレクト追従・ローテーション）
 * 5. 呼び出し側が Meta で merge を確定し、`reconcile` で左右を retire する
 *
 * キー区間は交わらないので、左右から同じキーが来ることはない。tombstone は移行しない
 * （統合先では不在と同じ扱い）。revision は統合先の Raft log index として振り直される。
 * 同じ Value は Content Hash で重複排除されるので、移行前後でノード数は増えない。
 *
 * プロセスをまたぐ fence は Meta の `beginMerge`（`MetaCommand.BeginMerge`）で配信する:
 *
 * ```
 * meta.beginMerge(left, lEpoch, right, rEpoch)   // 全レプリカへ MERGING 配信
 * for (node in replicas) reconcile(...)          // snapshot を渡してローカル fence
 * migrator.migrate(...)                          // データ移行（ローカル fence ループは冪等の保険）
 * meta.merge(left, lEpoch + 1, right, rEpoch + 1, merged)  // 原子切替
 * for (node in replicas) reconcile(...)          // 左右を retire + 統合先のルーティング確定
 * ```
 */
class RangeMergeMigrator(
    private val managers: Map<String, RaftGroupManager>,
) {
    init {
        require(managers.isNotEmpty()) { "at least one node manager is required" }
    }

    private val io = MigrationIo(managers)

    /** 移行の結果。[left]・[right] は MERGING の経路（epoch + 1）、[merged] は Meta merge と同じ世代。 */
    data class Result(
        val left: RangeRoute,
        val right: RangeRoute,
        val merged: RangeMetadata,
        val moved: Int,
    )

    /**
     * 隣接する [left] と [right] を [merged] にまとめ、全レコードを移す。
     *
     * [leftLeaderNodeId]・[rightLeaderNodeId] は各レンジのリーダーのノード ID。
     * [prepareMerged] は統合先のメタデータを受け取り、全ノードでグループを作る際に呼ぶ
     * （リーダー選出もここで）。冪等: 途中失敗しても同じ経路で呼び直せる（beginMerge は再開可能）。
     *
     * [drainTransactions] は fence の前に呼ばれる。確定処理中のトランザクションがレンジへ
     * commit できるうちに片付けるためで、新しい `begin` を止めるのは呼び出し側の責務
     * （[net.kigawa.fortis.raft.txn.KvTransactionCoordinator.drainForReconfiguration] を渡す）。
     */
    suspend fun migrate(
        leftLeaderNodeId: String,
        rightLeaderNodeId: String,
        left: RangeRoute,
        right: RangeRoute,
        merged: RangeId,
        pageSize: Int = RangeSplitMigrator.DEFAULT_PAGE_SIZE,
        drainTransactions: suspend () -> Unit = {},
        prepareMerged: suspend (RangeMetadata) -> Unit,
    ): Result {
        require(pageSize > 0) { "page size must be positive" }
        // 0. 未確定トランザクションの片付け（新しい begin は呼び出し側が止めておく）。
        //    fence 後は確定処理中の取引がレンジへ commit できないため、フェンス前に呼ぶ。
        drainTransactions()
        // 1. fence: 左右レプリカ全ノードのローカル metadata を MERGING にする（冪等）。
        for (manager in managers.values) {
            for (route in listOf(left, right)) {
                try {
                    manager.beginMerge(route)
                } catch (expected: RangeUnavailableException) {
                    // このノードはそのグループを持たない（fence 不要）
                }
            }
        }
        val leftLeader = managers[leftLeaderNodeId]
            ?: throw RangeMigrationException("unknown left leader node: $leftLeaderNodeId")
        val rightLeader = managers[rightLeaderNodeId]
            ?: throw RangeMigrationException("unknown right leader node: $rightLeaderNodeId")
        val mergingLeft = leftLeader.beginMerge(left)
        val mergingRight = rightLeader.beginMerge(right)
        val mergedMeta = mergedRange(mergingLeft, mergingRight, merged)
        val leftRoute = RangeRoute(GroupHandle(mergingLeft.rangeId.value), mergingLeft.epoch)
        val rightRoute = RangeRoute(GroupHandle(mergingRight.rangeId.value), mergingRight.epoch)

        // 2. 統合先グループの準備（呼び出し側が全ノードで作る）
        prepareMerged(mergedMeta)

        // 3. 左右の全レコードを統合先へ移す
        val mergedRoute = RangeRoute(GroupHandle(mergedMeta.rangeId.value), mergedMeta.epoch)
        val moved = io.copyAll(
            sources = listOf(leftLeaderNodeId to leftRoute, rightLeaderNodeId to rightRoute),
            target = mergedRoute,
            pageSize = pageSize,
        )
        return Result(leftRoute, rightRoute, mergedMeta, moved)
    }
}
