package net.kigawa.fortis.kv.engine

import net.kigawa.fortis.storage.engine.merkle.NodeHash

/**
 * KV のレコード。Value 本体は Merkle Storage に保持し、レコードは Root 参照のみを持つ。
 *
 * [revision] は版（Raft log index を想定した単調増加値）で、発行と順序は呼び出し側が担う。
 * Root 参照だけを扱うため、Value を読まずにレコード単位の処理（グラフ探索など）ができる。
 *
 * 削除は [deleted] = true のレコード（tombstone）として残る。tombstone の [root] は
 * データを参照しないマーカー（空 Leaf のハッシュ）であり、到達可能性 GC は辿らない。
 * 削除後もレコードが残るため、削除の事実と revision を Value なしで確認できる。
 */
class KvRecord(
    val key: KeyRef,
    val root: NodeHash,
    val revision: Long,
    val deleted: Boolean = false,
) {
    override fun equals(other: Any?): Boolean {
        return other is KvRecord && key == other.key && root == other.root &&
            revision == other.revision && deleted == other.deleted
    }

    override fun hashCode(): Int {
        var result = key.hashCode()
        result = 31 * result + root.hashCode()
        result = 31 * result + revision.hashCode()
        result = 31 * result + deleted.hashCode()
        return result
    }

    override fun toString(): String =
        "KvRecord(key=${key}, root=$root, revision=$revision${if (deleted) ", deleted" else ""})"
}
