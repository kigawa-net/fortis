# Raft 安全性モデルと決定論的シミュレーション（#57）

Raft 単一グループの安全性と KV の正しさを、実ネットワーク（QUIC）と実時間（wall clock）に
依存せず検証する決定論的なシミュレーション harness の現状を示す。これは #43
（スナップショット / ログの crash injection）とは別のレーンであり、モデルベースの検証を
提供するものである。既存の `RaftNetworkPartitionTest` は分断の個別シナリオを検証するが、
本 harness はシードで決まる故障の混合を繰り返し注入し、不変条件を各ステップで検査する。

## 1. harness の構成（`raft/.../sim/`、commonTest）

| 部品 | 役割 |
| --- | --- |
| `SimCluster` | 仮想時間（`runTest`）の上で 3 / 5 voter の Raft を動かすクラスタ。`start()` / `pause()` / `resume()` / `crashAndRestart()` 以降のすべての操作は決定的 |
| `FaultPolicy` | RPC ごとの故障の確率（喪失・重複・遅延）。0 なら正規経路 |
| `SimNetwork` | ノード対ごとの分断（双方向の `cut` / `isolate`、一方向の `cutOneWay` / `isolateOutgoing`、`heal`） |
| `FaultyTransport` | シードで決まる喪失（`RaftPeerUnavailableException`）・重複（同じ要求を 2 回）・遅延（仮想時間で 20〜80ms）を注入し、票とリーダーの観測を記録する |
| `SimStateMachine` | 適用履歴を記録する状態機械。再起動後の log リプレイによる再適用は冪等に無視する |

- 乱数はノードごとにシードされ、選挙タイムアウトも非対称に決める。仮想時間の進み方も含めて
  同じ seed は同じ実行になる（replay 可能）。`RaftRuntime` の `proposalCoroutineContext` も
  `TestScope` に揃えており、readIndex の確認 RPC が実スレッドで動いて仮想時間と競合しない
- `pause()` / `resume()` でフォロワーやリーダーを一時停止・再開できる（状態とログは保持し、
  タイマ・RPC・クライアント操作からだけ外す）
- `SimCluster(..., timerSkewMs = mapOf(nodeId to ms))` でノードごとに選挙タイムアウトの基準値を
  ずらせる（非負。大きいノードほど選挙を起こしにくい）。偏りを与えても安全性不変条件と
  収束検査は同じように適用できる
- クラッシュ再起動は `crashAndRestart()` で行う。揮発状態（commitIndex / lastApplied）は失われ、
  durable な term / vote と log は残る。再起動のたびに generation が進む

## 2. 検査する不変条件

`SimCluster.checkInvariants()` が各ステップで次を検査する（違反は種として返す）。

1. **選挙安全性**: 同一 (投票者, term) は高々 1 候補に票を渡す。同一 term のリーダーは高々 1 台
2. **commit 済み接頭辞の一貫性**: 任意の 2 ノードで、両方が commit 済みとみなしている範囲
   （min(commitIndex) まで）の log の term は同一。commit 済みエントリは上書きされない
3. **適用の接頭辞一貫性**: 任意の 2 ノードの適用履歴は片方が他方の接頭辞（適用の分岐がない）
4. **進行の単調性**: 同一 generation 内で term / commitIndex / lastApplied は非減少

`checkLedgerCoverage()` は収束後に使う: 一度適用（= commit 確定）が観測されたコマンドの台帳は、
すべてのノードの適用履歴に残る。未知の結果（`UNKNOWN`）は台帳に入らず、失敗とも確定とも
扱わない（タイムアウトした提案は後から commit するかもしれないため）

なお、同一 index に異なる term が一時的に共存するのは Raft の正規の挙動であるため、
log matching は commit 済み範囲に限定して検査する（1 の選挙安全性と合わせて
leader completeness の必要条件を検査する）。

## 3. harness 効果の証明（壊れた実装は検出される）

`RaftSimSafetyTest` は、不変条件が空検査でないことを 2 通りで示す。

- **fsync 前の追記を失うディスク**: リーダーと 1 フォロワーだけで commit したエントリを、
  両ノードの喪失（フォロワーは log だけ破壊）で失わせる。クラスタは回復して機能し続けるが、
  `checkLedgerCoverage()` が commit 済みコマンドの喪失を検出する
- **再起動で vote の記憶を失う実装**: 同一 (投票者, term) に 2 候補の票を観測記録へ注入し、
  選挙安全性の検査が検出することを確認する

## 4. 実行方法と CI 上限

```
./gradlew :raft:jvmTest --tests "net.kigawa.fortis.raft.sim.*"
```

- 3 voter × seed 1〜3（25 ステップ）、5 voter × seed 1〜2（15 ステップ）。故障は
  drop 8% / duplicate 8% / delay 20% で混合注入する
- 決定論的な非対称分断のテストもある（`asymmetricNetworkCutOnlyBlocksOneDirection`）:
  リーダーからの送信だけを落とすと、受信した RequestVote で旧リーダーが降格し、
  残りの多数派が新リーダーを選び、回復後に台帳へ収束する
- 1 実行は仮想時間で完結し wall clock の sleep がない。CI での実行時間は既存の
  `RaftNetworkPartitionTest` と同程度（数秒）に収まる
- 選挙タイムアウトの偏り（`timerSkewSteersElectionAndPreservesSafety`）も検証する:
  大きな偏りを入れたノードは他ノードが生きている間は初期選挙で勝たず、偏り + 故障混在でも
  不変条件・台帳網羅が保たれる
- seed の追加は `RaftSimSafetyTest` のループ範囲を広げるだけでよい。CI の実行時間上限を
  守るため、seed 数の大幅な増加は別 PR で段階的に行う

## 5. クライアント履歴の線形化検査（`LinearizabilityChecker`）

`raft/.../sim/LinearizabilityChecker.kt` に、Put / Delete / PutIfAbsent / Read の単一キー
KV 逐次仕様（初期値は存在しない）に対する線形化チェッカーを追加した（#57 の受け入れ条件 3）。

- 履歴は `HistoryOperation(requestId, operation, invoke, complete, result)` の列で表す。
  `invoke` は呼び出し時刻、`complete` は応答時刻（仮想時間の論理 tick）。
  `result` は `Ok`（Put / Delete）、`ReadValue(value)`（Read、`null` は不在）、
  `Unknown`（タイムアウトなどで結果不明）
- **完了操作**（`complete` と `Unknown` 以外の `result` があるもの）は、応答時刻までの間に
  線形化点を持ち、実時間順（ある操作の応答が次の操作の呼び出しより前なら先に線形化）を
  守らなければならない。操作順の候補ごとに各操作を最も早い可能時刻へ置いて期限と照合する
  深さ優先探索で、逐次仕様と照合する
- **UNKNOWN / pending 操作**（`result == Unknown` または `complete == null`）は失敗ではなく、
  呼び出し以降いつ線形化されてもよく、線形化されないことも許す。pending の書き込みは
  「効果を及ぼす / 及ぼさない」の両方を探索し、pending の読み取りは状態に影響しないため
  無視する。そのため UNKNOWN の書き込みがあっても、後続の読み取りが旧値でも新値でも
  整合する場合は線形化可能と判定される
- `requestId` は #44 の冪等再送と同じ安定した要求識別子。同じ `requestId` の試行は同じ操作で、
  完了した `result` が一致しなければならない（不一致は違反として返す）。同じ `requestId` の
  複数試行は 1 つの論理操作にまとめ、最初の呼び出しから最初の完了応答までの区間で線形化点を探す
- `PutIfAbsent` はキーが不在（削除済みを含む）のときだけ書き込み、成功なら `Ok`、キーが
  存在すると `ConditionFailed` を返す単一キー条件付き batch（#44 の `KvCondition.Absent` +
  `KvMutation.Put`）のモデル。UNKNOWN は条件の成立次第で適用・条件不一致の両方を探索する
- 結果は `LinearizabilityCheck(linearization, violation)`。成功時は `requestId` の
  線形化順を返し、失敗時は探索の対象履歴を含む違反理由を返す。履歴が大きいと探索が
  指数的になるため、CI では小さなトレース（テストでは 8 操作 × seed 1〜5）に限定する

テストは `LinearizabilityCheckerTest`（逐次例・実時間矛盾の検出・並発読み取り・
UNKNOWN 書き込み/削除の任意効果・pending 読み取り・再送識別子・不正な完了記録・
seed 固定のランダム履歴と改変した非線形化可能履歴）にある。

`SimCluster` には Put / Delete / PutIfAbsent / Read をクライアントとして実行し `HistoryOperation` を
`clientKvPut` / `clientKvDelete` / `clientKvPutIfAbsent` / `clientKvRead` で記録する経路を追加した
（`history` で取得）。`clientKvPutIfAbsent` は単一キーの `Absent` 条件付き batch を
`RaftCommand.ConditionalBatch` として提案し、受付記録（principal と requestId）があれば再適用せず
同じ結果を返す。`RaftSimSafetyTest.recordedClientHistoryIsLinearizableUnderFaults` は seed 固定の
故障シナリオ（分断・回復・クラッシュ再起動、drop/duplicate/delay 混在）で履歴を記録し、
`LinearizabilityChecker` が実装履歴を受理することを検査する。`conditionalBatchHistoryAndRetryIdempotencyAreChecked`
は不在時の適用・存在時の `ConditionFailed`・同じ requestId の再送が再適用されないこと・
それらを含む履歴の線形化を確認する。状態機械の重複判定はコマンド内容ベースのため、
シミュレーションでは同じキーへの Delete は 1 回までとしている。複数キー・`RevisionEquals` 条件の
条件付き batch 履歴は次のスライスとする。

## 6. リグレッション方針

- 安全性不変条件の違反は、原因の切り分けに使える最小の反例（seed・ステップ・違反内容）を
  一時的なテストとして再現してから修正する
- 新しい故障種別（非対称分断、timer の偏り、スナップショット境界）を足す場合は
  `FaultPolicy` / `SimNetwork` の拡張として行い、既存の seed の再現性を壊さない
- 本 harness は単一グループの安全性のモデル検証であり、実 QUIC での 3 ノード E2E
  （`MultiRangeHaServerTest`）やファイルシステムの電源断資格（#55）を代替しない

## 7. 未実装（次のスライス）

- [x] クライアント視点の履歴を記録し、逐次仕様に対して linearizability を検査する checker（invocation / completion 区間の記録、UNKNOWN は pending として扱う）
- [x] `SimCluster` の実際のクライアント操作（Put / Delete / Read）を履歴として記録し、seed 実行で検査する接続（条件付き batch は次スライス）
- [x] 非対称分断（一方向切断）とフォロワー / リーダーの一時停止・再開のシミュレーション
- [ ] timer の偏り・スナップショット境界（#40〜#43）との接続フック（timer の偏りは `timerSkewMs` として実装済み。スナップショット境界は未実装）
- [ ] 条件付き batch（#44）のモデルへの追加と、その冪等性契約の検査（単一キー `Absent` の `PutIfAbsent` と retry の冪等性は実装済み。複数キーと `RevisionEquals` 条件が残り）
- [ ] 反例の自動最小化と成果物（artifact）としての保存
