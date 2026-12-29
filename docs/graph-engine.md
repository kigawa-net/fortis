# Graph Engine

全体設計 §4（Graph Engine）のコア実装の契約。`graph-engine` モジュールの `net.kigawa.fortis.graph.engine` パッケージについて記述する。

## データモデル

- 頂点は KV の Key（`KeyRef`）そのもの。Value を持たない頂点を許可する。
- Edge は Key 間の有向関係:

```kotlin
Edge(
    id: EdgeId,             // Graph 内で一意（グローバル一意は要求しない）
    graphId: GraphId,
    source: KeyRef,
    target: KeyRef,
    type: String,           // 型ごとの探索に使う
    attributeKey: KeyRef?,  // 属性データの参照（本体は KV）。任意
    weight: Long = 1,       // 重み付き最短経路のコスト（非負）。既定 1（ホップ数と同じ）
)
```

## 仕様と実装の対応

| 仕様（全体設計 §4） | 実装 |
| --- | --- |
| 有向グラフ | `outEdges` / `inEdges` で方向を区別 |
| 多重 Edge・自己ループ | 同じ (source, target) に複数 Edge。`source == target` を許可 |
| 同一 Key の複数 Graph への所属 | 索引は `(graphId, vertex)` 単位で分離 |
| Value を持たない頂点を許可 | Graph Engine は KV / Merkle ストアを要求しない |
| KV 削除時も Edge を維持 | Edge は KV と独立した `EdgeStore` に保持。KV 削除の影響を受けない |
| Vertex・Edge の属性データは KV に保存 | `attributeKey` は参照のみ。属性の読み書きは `KvEngine` が担う |
| Value を読まずにグラフ探索が可能 | 探索（`neighbors` など）は Edge の参照だけを辿る |

## API

- `putEdge(edge)`: 登録。同じ `(graphId, id)` への再 put は置き換え（索引も整合）。
- `getEdge(graphId, id)` / `removeEdge(graphId, id)`: 取得・削除。`removeEdge` は KV の Key を削除しない。
- `outEdges(graphId, vertex)` / `inEdges(graphId, vertex)`: 出力 / 入力 Edge。
- `neighbors(graphId, vertex)`: 隣接頂点の集合（出力先 ＋ 入力元）。
- `edgesByType(graphId, type)`: 型で絞り込む（型付き探索の制約に使う）。
- `snapshot()`（`SnapshotGraphReader`）: 現在の Edge 集合を写した不変の `GraphReader`（`GraphSnapshot`）を返す。以後の put / remove は反映されない。`EdgeStore.allEdges()` が写し元。

## KV と Graph の独立性

| 操作 | KV | Graph |
| --- | --- | --- |
| Value 作成 / 更新 / 削除 | 更新 / 変更なし | 変更なし（Edge は維持） |
| Edge 作成 / 削除 | 変更なし | 更新 |

属性の参照先が削除されると `attributeKey` は無効な参照になる（`readRecord` が null を返す）。Edge 本体は壊れない。

## 現状の実装範囲と残件

- 実装: メモリ上の `MemoryEdgeStore`（出力・入力・型の索引付き）、`GraphEngine` ファサード。
- 残件（全体設計 §10 の未決定事項に対応）:
  - EdgeStore の物理化（Raft 状態機械への載せ替え、Graph ID・Key による Partition 分割）
  - Graph の分割・再配置アルゴリズム
  - 孤立頂点（Edge を持たない Key）の所属情報の管理方式
  - グラフクエリ言語: 実装済み（`query-engine` の `GraphQuery` プリミティブ + `GraphQueryParser` / `QueryPlan` / `QueryExecutor`。仕様は [クエリ言語](query-language.md)。`GraphReader` により Graph Engine / Raft 複製の状態機械のどちらも同じクエリコードで探索できる）。属性フィルタ（`ATTR` 節）・重み付き最短経路（`WEIGHTED`）・ページング / ストリーミング・スナップショット一貫性のある読み取り（`SnapshotGraphReader` / `GraphSnapshot`）まで実装済み（残件は集約・複合パターン等、[クエリ言語](query-language.md) §6）
  - 属性データのトランザクション（Edge と属性の原子的更新）
