package net.kigawa.fortis.raft.transport.codec

object RaftRpcMessageType {
    const val GROUP: Byte = 9
    const val INSTALL_SNAPSHOT_CHUNK: Byte = 7
    const val INSTALL_SNAPSHOT_CHUNK_RESPONSE: Byte = 8

    const val REQUEST_VOTE_REQUEST: Byte = 1
    const val REQUEST_VOTE_RESPONSE: Byte = 2
    const val APPEND_ENTRIES_REQUEST: Byte = 3
    const val APPEND_ENTRIES_RESPONSE: Byte = 4

    /** 単一メッセージの InstallSnapshot 要求・応答。 */
    const val INSTALL_SNAPSHOT_REQUEST: Byte = 5
    const val INSTALL_SNAPSHOT_RESPONSE: Byte = 6

    /** リーダー移行の TimeoutNow 要求・応答。 */
    const val TIMEOUT_NOW_REQUEST: Byte = 10
    const val TIMEOUT_NOW_RESPONSE: Byte = 11

    /** リーダーへの提案転送（1 ホップ）の要求・応答。 */
    const val FORWARD_PROPOSAL_REQUEST: Byte = 12
    const val FORWARD_PROPOSAL_RESPONSE: Byte = 13

    /** 参加者レンジのリーダーへの提案転送（1 ホップ）の要求・応答。 */
    const val FORWARD_PARTICIPANT_PROPOSAL_REQUEST: Byte = 14
    const val FORWARD_PARTICIPANT_PROPOSAL_RESPONSE: Byte = 15
}
