package net.kigawa.fortis.kv.engine

/**
 * データの名前空間。
 *
 * KV と Graph で Key を分離するために使う。値の意味付けは呼び出し側に委ねる。
 */
class NamespaceId(
    val value: Long,
) {
    override fun equals(other: Any?): Boolean {
        return other is NamespaceId && value == other.value
    }

    override fun hashCode(): Int {
        return value.hashCode()
    }

    override fun toString(): String = "NamespaceId($value)"
}

/**
 * KV のキー参照。グラフの頂点もこれで表す。
 *
 * Key はバイナリで、内容による等価性を持つ。
 */
class KeyRef(
    val namespaceId: NamespaceId,
    val key: ByteArray,
) {
    override fun equals(other: Any?): Boolean {
        return other is KeyRef && namespaceId == other.namespaceId && key.contentEquals(other.key)
    }

    override fun hashCode(): Int {
        var result = namespaceId.hashCode()
        result = 31 * result + key.contentHashCode()
        return result
    }

    override fun toString(): String = "KeyRef(namespace=${namespaceId.value}, key=${key.size} bytes)"
}

/** [KeyRef] をマップのキーにするための合成キー。内容による等価性を持つ。 */
class NamespaceKey(
    val namespaceId: NamespaceId,
    val key: ByteArray,
) {
    constructor(ref: KeyRef) : this(ref.namespaceId, ref.key)

    override fun equals(other: Any?): Boolean {
        return other is NamespaceKey && namespaceId == other.namespaceId && key.contentEquals(other.key)
    }

    override fun hashCode(): Int {
        var result = namespaceId.hashCode()
        result = 31 * result + key.contentHashCode()
        return result
    }
}
