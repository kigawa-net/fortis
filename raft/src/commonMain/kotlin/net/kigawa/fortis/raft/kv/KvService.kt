package net.kigawa.fortis.raft.kv

/**
 * 公開 KV API のハンドラ。
 *
 * `SingleGroupKvService`（MVCC）と `MerkleSingleGroupKvService`（Merkle KV）が実装する。
 * トランスポート（QUIC + mTLS）はこのインターフェース越しにリクエストを渡す。
 */
fun interface KvService {
    suspend fun handle(principal: String, request: KvRequest): KvResponse
}
