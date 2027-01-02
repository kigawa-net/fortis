package net.kigawa.fortis.raft.kv

/**
 * 公開 KV API のハンドラ。
 *
 * `SingleGroupKvService`（MVCC）と `MerkleSingleGroupKvService`（Merkle KV）が実装する。
 * トランスポート（QUIC + mTLS）はこのインターフェース越しにリクエストを渡す。
 */
fun interface KvService {
    suspend fun handle(principal: String, request: KvRequest): KvResponse

    /**
     * ピア RPC で他ノードから転送された要求（docs/kv-transaction-protocol.md 5 節）を処理する。
     * 既定は [handle] と同じ。1 ホップ制限（転送済みの要求を再転送しない）は
     * 実装側の責務なので、転送を起こす実装はこのメソッドで制限すること。
     */
    suspend fun handleForwarded(principal: String, request: KvRequest): KvResponse = handle(principal, request)
}
