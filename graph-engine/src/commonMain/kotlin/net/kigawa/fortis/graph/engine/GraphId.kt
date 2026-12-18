package net.kigawa.fortis.graph.engine

/** Graph の識別子。Graph ごとに Edge と頂点の関係を分離する。 */
class GraphId(
    val value: Long,
) {
    override fun equals(other: Any?): Boolean {
        return other is GraphId && value == other.value
    }

    override fun hashCode(): Int {
        return value.hashCode()
    }

    override fun toString(): String = "GraphId($value)"
}

/** Edge の識別子。Graph 内で一意とする（グローバル一意は要求しない）。 */
class EdgeId(
    val value: Long,
) {
    override fun equals(other: Any?): Boolean {
        return other is EdgeId && value == other.value
    }

    override fun hashCode(): Int {
        return value.hashCode()
    }

    override fun toString(): String = "EdgeId($value)"
}
