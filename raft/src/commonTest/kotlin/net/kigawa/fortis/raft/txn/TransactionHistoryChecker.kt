package net.kigawa.fortis.raft.txn

import net.kigawa.fortis.storage.engine.ByteArrayKey

/** 履歴検証用の確定済みトランザクション観測。reads は書き込み前の読み取りを表す。 */
internal class ObservedTxn(
    val id: String,
    val beginOrder: Long,
    val endOrder: Long,
    reads: Map<ByteArrayKey, ByteArray?>,
    writes: Map<ByteArrayKey, ByteArray?>,
) {
    val reads: Map<ByteArrayKey, ByteArray?> = reads.mapValues { (_, value) -> value?.copyOf() }
    val writes: Map<ByteArrayKey, ByteArray?> = writes.mapValues { (_, value) -> value?.copyOf() }
}

/**
 * 小規模な履歴が Strict Serializability を満たすか総当たりで確認するテスト用チェッカー。
 *
 * - 実時間制約: A.endOrder < B.beginOrder なら A は B より前に並ぶ。
 * - 各トランザクションの読み取りは、順序上の直前までの書き込み状態と一致すること。
 * - reads は同じトランザクションの writes より前に観測されたものとみなす。
 */
internal class TransactionHistoryChecker(
    initial: Map<ByteArrayKey, ByteArray?>,
) {
    private val initial: Map<ByteArrayKey, ByteArray?> = initial.mapValues { (_, value) -> value?.copyOf() }

    fun isStrictSerializable(history: List<ObservedTxn>): Boolean {
        require(history.size <= 8) { "Brute-force history checker supports at most 8 transactions" }
        return permutations(history).any(::isValid)
    }

    private fun isValid(order: List<ObservedTxn>): Boolean {
        for (i in order.indices) {
            for (j in i + 1 until order.size) {
                if (order[i].endOrder < order[j].beginOrder) continue
                if (order[j].endOrder < order[i].beginOrder) return false
            }
        }
        val state = initial.mapValues { (_, value) -> value?.copyOf() }.toMutableMap()
        for (txn in order) {
            for ((key, expected) in txn.reads) {
                if (!nullableContentEquals(state[key], expected)) return false
            }
            for ((key, value) in txn.writes) {
                state[key] = value?.copyOf()
            }
        }
        return true
    }

    private fun nullableContentEquals(a: ByteArray?, b: ByteArray?): Boolean =
        if (a == null || b == null) a == null && b == null else a.contentEquals(b)

    private fun <T> permutations(items: List<T>): Sequence<List<T>> = sequence {
        if (items.size <= 1) {
            yield(items)
            return@sequence
        }
        for (i in items.indices) {
            val rest = items.take(i) + items.drop(i + 1)
            for (tail in permutations(rest)) yield(listOf(items[i]) + tail)
        }
    }
}
