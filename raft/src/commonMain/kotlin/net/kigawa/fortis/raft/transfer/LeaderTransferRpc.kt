package net.kigawa.fortis.raft.transfer

/**
 * リーダー移行のため、現在のリーダーから対象フォロワーへ即時選挙を促す要求。
 *
 * 任期が現在以下なら拒否される。レプリカ移行とは別の操作として扱う。
 */
data class TimeoutNowRequest(
    val term: Long,
    val leaderId: String,
) {
    init {
        require(term >= 0) { "term must not be negative" }
        require(leaderId.isNotBlank()) { "leaderId must not be blank" }
    }
}

/** [TimeoutNowRequest] の応答。accepted が true なら対象は選挙を開始した。 */
data class TimeoutNowResponse(
    val term: Long,
    val accepted: Boolean,
)
