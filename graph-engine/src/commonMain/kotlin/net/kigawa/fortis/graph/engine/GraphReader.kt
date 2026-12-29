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

/**
 * 読み取り時点を固定したビュー（スナップショット）を返せる [GraphReader]。
 *
 * 返したスナップショットは以後の更新の影響を受けない。取得時点の一貫したビューが
 * 得られるため、ページングや複数クエリの実行に使う。
 * `GraphEngine` と Raft 複製の `MerkleGraphStateMachine` が実装する。
 */
interface SnapshotGraphReader : GraphReader {
    /** 現在の内容を固定した不変のリーダーを返す。 */
    suspend fun snapshot(): GraphReader
}
