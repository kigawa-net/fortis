package net.kigawa.fortis.raft.sharding

/**
 * 単一レプリカのローカル KV 読み取り。
 *
 * [RaftGroupManager.get] が状態機械の実装に依存せずにクォーラ確認読み取りを行うための抽象。
 * `StorageEngineStateMachine`（MVCC）と `MerkleKvStateMachine`（Merkle KV）が実装する。
 * Scan は現状 MVCC の範囲で、この抽象には含めない。
 */
interface LocalKvReader {
    /** ローカル適用済みの最新値。線形化可能読み取りの中で呼ぶこと。 */
    suspend fun get(key: ByteArray): ByteArray?
}
