# Raft 安全性モデルと決定論的シミュレーション（#57）

Raft 単一グループの安全性と KV の正しさを、実ネットワーク（QUIC）と実時間（wall clock）に
依存せず検証する決定論的なシミュレーション harness の現状を示す。これは #43
（スナップショット / ログの crash injection）とは別のレーンであり、モデルベースの検証を
提供するものである。既存の `RaftNetworkPartitionTest` は分断の個別シナリオを検証するが、
本 harness はシードで決まる故障の混合を繰り返し注入し、不変条件を各ステップで検査する。

## 1. harness の構成（`raft/.../sim/`、commonTest）

| 部品 | 役割 |
| --- | --- |
| `SimCluster` | 仮想時間（`runTest`）の上で 3 / 5 voter の Raft を動かすクラスタ。`start()` 以降のすべての操作は決定的 |
| `FaultPolicy` | RPC ごとの故障の確率（喪失・重複・遅延）。0 なら正規経路 |
| `SimNetwork` | ノード対ごとの双方向分断（`cut` / `isolate` / `heal`） |
| `FaultyTransport` | シードで決まる喪失（`RaftPeerUnavailableException`）・重複（同じ要求を 2 回）・遅延（仮想時間で 20〜80ms）を注入し、票とリーダーの観測を記録する |
| `SimStateMachine` | 適用履歴を記録する状態機械。再起動後の log リプレイによる再適用は冪等に無視する |

- 乱数はノードごとにシードされ、選挙タイムアウトも非対称に決める。仮想時間の進み方も含めて
  同じ seed は同じ実行になる（replay 可能）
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
- 1 実行は仮想時間で完結し wall clock の sleep がない。CI での実行時間は既存の
  `RaftNetworkPartitionTest` と同程度（数秒）に収まる
- seed の追加は `RaftSimSafetyTest` のループ範囲を広げるだけでよい。CI の実行時間上限を
  守るため、seed 数の大幅な増加は別 PR で段階的に行う

## 5. リグレッション方針

- 安全性不変条件の違反は、原因の切り分けに使える最小の反例（seed・ステップ・違反内容）を
  一時的なテストとして再現してから修正する
- 新しい故障種別（非対称分断、timer の偏り、スナップショット境界）を足す場合は
  `FaultPolicy` / `SimNetwork` の拡張として行い、既存の seed の再現性を壊さない
- 本 harness は単一グループの安全性のモデル検証であり、実 QUIC での 3 ノード E2E
  （`MultiRangeHaServerTest`）やファイルシステムの電源断資格（#55）を代替しない

## 6. 未実装（次のスライス）

- [ ] クライアント視点の履歴を記録し、逐次仕様に対して linearizability を検査する checker（invocation / completion 区間の記録、UNKNOWN は pending として扱う）
- [ ] 非対称分断・timer の偏り・スナップショット境界（#40〜#43）との接続フック
- [ ] 条件付き batch（#44）のモデルへの追加と、その冪等性契約の検査
- [ ] 反例の自動最小化と成果物（artifact）としての保存
