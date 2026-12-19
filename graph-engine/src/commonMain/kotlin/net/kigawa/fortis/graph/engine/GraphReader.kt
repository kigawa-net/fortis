package net.kigawa.fortis.graph.engine

import net.kigawa.fortis.kv.engine.KeyRef

/**
 * グラフ探索（クエリ層）から Edge を読むための最小インターフェース。
 *
 * [GraphEngine] と、Raft で複製される状態機械（`MerkleGraphStateMachine`）が実装する。
 * クエリは Value 本体や属性を読まず、このインターフェース越しに Edge の参照だけを辿る。
 */
interface GraphReader {
    suspend fun getEdge(graphId: GraphId, edgeId: EdgeId): Edge?

    suspend fun outEdges(graphId: GraphId, vertex: KeyRef): List<Edge>

    suspend fun inEdges(graphId: GraphId, vertex: KeyRef): List<Edge>
}
