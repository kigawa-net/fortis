package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.raft.scan.ScanEntry

/**
 * 単一レプリカのローカル KV 読み取り。
 *
 * [RaftGroupManager.get] が状態機械の実装に依存せずにクォーラ確認読み取りを行うための抽象。
 * `StorageEngineStateMachine`（MVCC）と `MerkleKvStateMachine`（Merkle KV）が実装する。
 */
interface LocalKvReader {
    /** ローカル適用済みの最新値。線形化可能読み取りの中で呼ぶこと。 */
    suspend fun get(key: ByteArray): ByteArray?

    /**
     * [bounds] 内で [after] より大きいキーを、キー順に最大 [limit] 件返す。
     * tombstone（削除済み）は返さない。線形化可能読み取りの中で呼ぶこと。
     *
     * [after] は split のデータ移行（ページング）と Scan の継続に使う。
     */
    suspend fun scanAfter(bounds: KeyRange, after: ByteArray?, limit: Int): List<ScanEntry>
}
