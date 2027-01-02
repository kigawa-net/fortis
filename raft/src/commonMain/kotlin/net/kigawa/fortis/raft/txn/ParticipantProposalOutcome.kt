package net.kigawa.fortis.raft.txn

/**
 * 参加レンジのリーダーへ転送した 2PC の参加者提案の結果
 * （docs/kv-transaction-protocol.md 5 節 案 2）。
 */
sealed interface ParticipantProposalOutcome {
    /** 参加者レンジで確定した。`applied = false` は条件不成立による拒否。 */
    data class Settled(val applied: Boolean) : ParticipantProposalOutcome

    /** 同じ requestId で別内容の参加者提案が記録されている。 */
    data object DigestMismatch : ParticipantProposalOutcome

    /**
     * 結果を確認できない（転送先がリーダーでない・タイムアウト等）。
     * 同じ要求を再送して照合すること。
     */
    data object OutcomeUnknown : ParticipantProposalOutcome
}
