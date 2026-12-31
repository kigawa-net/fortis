package net.kigawa.fortis.raft.metrics

/** メトリクス名の定数集。文字列リテラルの散在を防ぐ。 */
object RaftMetrics {
    /** 適用済みログエントリ数（カウンタ）。 */
    const val APPLIED_ENTRIES = "raft.applied_entries"

    /** 受理した提案数（カウンタ）。 */
    const val PROPOSALS_SUBMITTED = "raft.proposals_submitted"

    /** ReadIndex 要求数（カウンタ）。 */
    const val READ_INDEX_REQUESTS = "raft.read_index_requests"

    /** 確定したトランザクション数（カウンタ）。 */
    const val TXN_COMMITTED = "raft.txn_committed"

    /** 中断したトランザクション数（カウンタ）。 */
    const val TXN_ABORTED = "raft.txn_aborted"

    /** 全参加者の prepare が成功したトランザクション数（カウンタ）。 */
    const val TXN_PREPARED = "raft.txn_prepared"

    /** presumed-abort で回復したトランザクション数（カウンタ）。 */
    const val TXN_RECOVERED = "raft.txn_recovered"

    /** トランザクションロックの取得待ちが発生した回数（カウンタ）。 */
    const val TXN_LOCK_WAITS = "raft.txn_lock_waits"

    /** 取得したスナップショット数（カウンタ）。 */
    const val SNAPSHOTS_TAKEN = "raft.snapshots_taken"

    /** フォロワーへ送信したスナップショット数（カウンタ）。 */
    const val SNAPSHOTS_SENT = "raft.snapshots_sent"

    /** フォロワーでインストールしたスナップショット数（カウンタ）。 */
    const val SNAPSHOTS_INSTALLED = "raft.snapshots_installed"

    /** ログ圧縮の実行回数（カウンタ）。 */
    const val COMPACTIONS = "raft.compactions"

    /** 現在のターム（ゲージ）。 */
    const val CURRENT_TERM = "raft.current_term"

    /** 確定インデックス（ゲージ）。 */
    const val COMMIT_INDEX = "raft.commit_index"

    /** 適用済みインデックス（ゲージ）。 */
    const val LAST_APPLIED = "raft.last_applied"

    /** 新リーダー就任の回数（カウンタ）。 */
    const val LEADER_CHANGES = "raft.leader_changes"

    /** 追記したログエントリ数（カウンタ）。 */
    const val LOG_ENTRIES_APPENDED = "raft.log_entries_appended"

    /** ログへ書き込んだバイト数（カウンタ）。 */
    const val LOG_BYTES_WRITTEN = "raft.log_bytes_written"

    /** ログの fsync 実行回数（カウンタ）。 */
    const val LOG_FSYNCS = "raft.log_fsyncs"

    /** ログの切り詰め回数（カウンタ）。 */
    const val LOG_TRUNCATIONS = "raft.log_truncations"

    /** リーダーから見たフォロワーの最大複製遅延（ゲージ）。 */
    const val REPLICATION_LAG = "raft.replication_lag"

    /** 現在のロール（ゲージ、[ROLE_FOLLOWER]/[ROLE_CANDIDATE]/[ROLE_LEADER]）。 */
    const val CURRENT_ROLE = "raft.current_role"

    /** フォロワーのロール値。 */
    const val ROLE_FOLLOWER = 0L

    /** 候補者のロール値。 */
    const val ROLE_CANDIDATE = 1L

    /** リーダーのロール値。 */
    const val ROLE_LEADER = 2L
}
