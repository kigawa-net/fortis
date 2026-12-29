# 宣言的クエリ言語（Graph Query Language）

全体設計 §9（クエリ層）の宣言的クエリ言語の暫定仕様。`query-engine` の `net.kigawa.fortis.query` パッケージ。

## 1. 位置づけ

- Fortis は SQL を非目標とする（[アーキテクチャ](architecture.md) §2）。この言語はグラフ探索に限定した小さな宣言的 DSL で、SQL 互換・JOIN・集約は対象外。
- 実行は既存の探索プリミティブ（`GraphQuery.breadthFirst` / `shortestPath`）に委譲する。`GraphReader` 実装（`GraphEngine` と Raft 複製の `MerkleGraphStateMachine`）のどちらでも同じクエリが動く。Value や属性は読まない。
- 構文・セマンティクスは**暫定決定**（設計 §10 の未決定事項）。テキストは AST（`QueryPlan`）へ変換し、AST を直接組み立てることもできる。

## 2. 構文

```text
query      := "GRAPH" <graph-id> statement clause*
statement  := "WALK" "FROM" key
            | "PATH" "FROM" key "TO" key
key        := "KEY" [ "NS" <long> ] <string>
clause     := "DIRECTION" ( "OUTBOUND" | "INBOUND" | "BOTH" )
            | "TYPE" <string>
            | "MAXDEPTH" <int: 0..>
            | "LIMIT" <int: 1..>          (WALK のみ)
            | "ATTR" ( "EXISTS" | "EQ" <string> )
            | "WEIGHTED"                  (PATH のみ)
```

- 節は任意の順で書けるが、同じ節は 1 回だけ。
- キーワードは大文字小文字を区別しない。文字列・Key の中身は区別する。
- 空白・改行は自由。コメント構文はない。
- `<string>` はダブルクォート。エスケープは `\"` `\\` `\n` `\r` `\t` `\uXXXX`。生の制御文字は不可。
  `KEY` と `ATTR EQ` のリテラルに限り `\xNN`（16 進 2 桁）で任意の 1 バイトを書ける
  （`TYPE` では使えない）。
- `<key>` の中身はリテラルのバイト列（通常文字は UTF-8、`\xNN` は生の 1 バイト）。`NS` は名前空間 ID（省略時 0）。
  したがって任意のバイナリ Key をテキスト構文で書ける（例: `KEY "\xff\x01"`）。

## 3. セマンティクス

### WALK

- 開始点を深さ 0 として幅優先探索し、訪問順に頂点（`KeyRef`）と深さを返す（`QueryResult.Walk`）。
- 同じ頂点は最初の到達時のみ訪問する（循環・往復を抑止）。
- `DIRECTION`: `OUTBOUND`（既定、出力 Edge） / `INBOUND`（入力 Edge を逆に辿る） / `BOTH`（両方）。
- `TYPE`: 一致する型の Edge だけを辿る。省略時は全型。
- `MAXDEPTH`: 深さの上限（開始点が 0）。省略時は無制限。
- `LIMIT`: 訪問結果の先頭から最大 N 件だけ返す（探索自体は打ち切らない。BFS 順の先頭 N 件）。

### PATH

- 開始点から終了点までの最短経路を重みなし BFS で求め、通過した `Edge` の順序リストを返す（`QueryResult.Path`）。
- 到達できなければ `edges = null`。開始 == 終了なら空リスト。
- `DIRECTION` / `TYPE` / `MAXDEPTH` / `ATTR` は WALK と同じ。
- 経路の向きは探索方向に従って解釈する（`INBOUND` では Edge を逆に辿った順序）。
- `WEIGHTED`: Edge の `weight`（非負の `Long`、既定 1）の合計が最小の経路を Dijkstra で求める。
  重みが同じなら先に発見した経路を選ぶ。`totalWeight` に総重みが入り、到達不能なら `edges`・
  `totalWeight` とも null。開始 == 終了なら空リスト + 総重み 0。
  `MAXDEPTH` は最大ホップ数として働く（深さごとに状態を分けて探索するため、
  ホップ数制限下で最小重みの経路が選ばれる）。
  省略時は重みなし BFS（ホップ数最小、`totalWeight` は null）。

### 属性フィルタ（ATTR）

- Edge の `attributeKey`（KV のキー参照）が指す値を `AttributeReader` で読み、
  条件を満たす Edge だけを辿る（WALK / PATH の両方に効く）。
- `ATTR EXISTS`: `attributeKey` があり、KV に値が存在する（null でない）Edge。
- `ATTR EQ "..."`: KV の値がリテラルのバイト列（UTF-8、`\xNN` で任意バイト）と完全一致する Edge。
  Value の形式は Fortis が強制しないため、条件は生バイト列の一致で定義する。
  JSON などの解釈は呼び出し側の `AttributeReader` の実装に委ねる。
- `attributeKey` が無い Edge はどの条件にも一致しない。
- 属性フィルタを使うクエリは `AttributeReader` が必須。無い場合は実行時に
  `IllegalArgumentException`。`ATTR` 節の無いクエリは従来どおり Value を読まない。

### ページング / ストリーミング（WALK）

- `GraphQuery.walkFlow` は BFS の訪問を 1 件ずつ流す（`Flow<VertexVisit>`）。
  全件を保持せず、コレクタが `take(n)` などで打ち切れば残りの探索をスキップする。
  訪問順・循環抑止・フィルタの規則は `breadthFirst` と同じ。
- `QueryExecutor.streamWalk(plan)` は `WALK` を流す。`LIMIT` はこの Flow で適用する。
- `QueryExecutor.executePage(plan, pageSize, cursor?)` はページ単位で取得する。
  `cursor` は訪問順（0 始まり）の次に返す位置を表す `WalkCursor`。続きが無ければ
  `WalkPage.next` は null。`LIMIT` も尊重し、端を越えたカーソルは空ページを返す。
- カーソルは探索状態を保存しない（ページ取得のたびに先頭から再走査する）。
  ページ間でグラフが変わると境界がずれ得る。一貫したスナップショットが必要なら
  あらかじめ全件を取得するか、呼び出し側で読み取り時点を固定すること。
- `GraphQuery.walkSession(graph, start, options?, edgeFilter?, limit?)` /
  `QueryExecutor.openWalk(plan)` は状態保持型の `WalkSession` を開く。訪問済み集合・
  展開待ちキュー・発見済みバッファを保持し、`nextPage(pageSize)` はページごとに
  先頭から再走査しない（各頂点の展開は最大 1 回）。ページは 1 回の走査を順に区切ったもので、
  訪問順・循環抑止・フィルタ・`LIMIT` の規則は `streamWalk` と同じ。
  `WalkPage.next` は続きがあればこれまでに返した件数の [WalkCursor]、無ければ null。
  ページ間にグラフが変わると、まだ展開していない部分の探索にはその変更が反映される
  （読み取り時点の固定は次節のスナップショットを使う）。

### スナップショット一貫性（読み取り時点の固定）

- `GraphReader` の実装が `SnapshotGraphReader` の場合、`snapshot()` が現在の内容を写した
  不変の `GraphReader`（`GraphSnapshot`）を返す。以後の更新は反映されない。
  `GraphEngine` と Raft 複製の `MerkleGraphStateMachine` が実装する。
- `GraphQuery.snapshot()` は固定ビューの `GraphQuery`（非対応リーダーなら null）を、
  `QueryExecutor.snapshot()` は固定ビューの `QueryExecutor` を返す（非対応なら
  `IllegalStateException`）。セッション・ページング・複数クエリを同じスナップショット上で
  実行すれば、途中のグラフ更新に影響されず一貫した結果が得られる。
- スナップショットは取得時点のコピーであり、Raft の log index など版で固定した読み取り
  ではない。Raft 複製の状態機械では線形化可能読み取りの文脈で取得すること。

## 4. API

| 要素 | 役割 |
| --- | --- |
| `GraphQueryParser.parse(text)` | テキスト → `QueryPlan`。誤りは `QuerySyntaxException`（0 始まりの文字オフセット `position`） |
| `QueryExecutor(query, attributes?).execute(text \| plan)` | プランを `GraphQuery` で実行 → `QueryResult` |
| `QueryExecutor.run(reader, text, attributes?)` | パースと実行を一度に行う |
| `AttributeReader` | `suspend fun get(key: KeyRef): ByteArray?`。属性値を KV から読む（`ATTR` 利用時のみ） |
| `AttributePredicate.Exists` / `Equals(value)` | `ATTR` 節の条件 |
| `QueryPlan.Walk(graph, start, options, limit, attribute)` | `WALK` の AST（`limit > 0`） |
| `QueryPlan.Path(graph, from, to, options, attribute, weighted)` | `PATH` の AST（`weighted = true` で Dijkstra） |
| `GraphQuery.shortestPathWeighted(graph, start, goal, options?, edgeFilter?)` | 重み付き最短経路 → `WeightedPath(edges, totalWeight)?`（Dijkstra、非負重み） |
| `QueryResult.Walk(visits)` | 訪問順の `VertexVisit`（頂点 + 深さ） |
| `QueryResult.Path(edges, totalWeight?)` | 経路の Edge 列（到達不能は null）。`totalWeight` は `WEIGHTED` のときだけ |
| `GraphQuery.walkFlow(graph, start, options?, edgeFilter?)` | BFS を訪問順に流す `Flow<VertexVisit>`（遅延・全件保持しない） |
| `QueryExecutor.streamWalk(plan)` | `WALK` のストリーミング（`LIMIT` 適用、`ATTR` は `attributes` 必須） |
| `QueryExecutor.executePage(plan, pageSize, cursor?)` | `WALK` の 1 ページ → `WalkPage(visits, next)`（ステートレスなカーソル） |
| `GraphQuery.walkSession(...)` / `QueryExecutor.openWalk(plan)` | 状態保持型の走査セッション `WalkSession` を開く（再走査しない） |
| `WalkSession.nextPage(pageSize)` | セッションの次のページ → `WalkPage(visits, next)` |
| `WalkCursor(index)` / `WalkPage(visits, next)` | ページングのカーソル（訪問順インデックス）と結果 |
| `SnapshotGraphReader.snapshot()` / `GraphSnapshot` | 読み取り時点を固定した不変の `GraphReader`（`GraphEngine` / `MerkleGraphStateMachine` が実装） |
| `GraphQuery.snapshot()` / `QueryExecutor.snapshot()` | 固定ビューのクエリ / エグゼキュータ（非対応リーダーは null / `IllegalStateException`） |

## 5. 例

```text
GRAPH 1
WALK FROM KEY NS 7 "user/42" DIRECTION BOTH TYPE "follows" MAXDEPTH 2 LIMIT 100
```

```text
GRAPH 1 PATH FROM KEY "a" TO KEY "b" DIRECTION INBOUND
```

```text
GRAPH 1 WALK FROM KEY NS 7 "user/42" TYPE "follows" ATTR EQ "gold"
```

```text
GRAPH 1 PATH FROM KEY "a" TO KEY "d" WEIGHTED
```

```text
GRAPH 1 WALK FROM KEY "\xff\x01" TYPE "rel"
```

## 6. 残件

- 集約・複合パターン（SQL 非目標の方針と整合させる）
- 版で固定した読み取り（Raft の log index / MVCC revision に紐づくスナップショット。現状は取得時点のコピー）
