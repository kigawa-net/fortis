package net.kigawa.fortis.storage.engine.merkle

/**
 * 未永続のノードを書き出せる [MerkleNodeStore]。
 *
 * メモリ実装は常時永続（このインターフェースは不要）、Segment 実装は flush で
 * ファイルへ書き出して sync する。状態機械は InstallSnapshot や障害耐性のために
 * 適用後に呼び出してよい。
 */
interface FlushableMerkleStore {
    /** 溜まっているノードを永続化する。何もなければ何もしない。 */
    suspend fun flush()
}
