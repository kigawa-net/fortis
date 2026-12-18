package net.kigawa.fortis.graph.engine

import net.kigawa.fortis.kv.engine.KeyRef

/**
 * Key 間の有向関係。
 *
 * 頂点は KV の Key（[KeyRef]）そのもの。Value を持たない頂点を許可し、
 * 同一 Key が複数の Graph に所属できる。多重 Edge・自己ループも許可する。
 *
 * Vertex・Edge の属性データは KV に保存され、[attributeKey] はその参照（任意）。
 * Edge 本体は Value や属性を読まずに扱える。
 */
data class Edge(
    val id: EdgeId,
    val graphId: GraphId,
    val source: KeyRef,
    val target: KeyRef,
    val type: String,
    val attributeKey: KeyRef?,
)
