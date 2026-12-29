# Meta Raft の運用設計（#23）

クラスタ構成（メンバー・ノード登録・レンジ配置・再配置操作ジャーナル）を複製する
専用 Raft グループの bootstrap、quorum 配置、disaster recovery の方針を記述する。

## 1. Bootstrap

- Meta Raft はデータグループとは別の Raft グループで、各ノードが同じ `initialVoterId` を指定して
  `MetaRaft.open` する。
- 初期構成は `initialVoterId` だけの 1 voter（config version 0）。`MetaRaft.bootstrap` は
  `initialVoterId` のノードからのみ実行でき、2 回目以降は冪等に成功する。
- bootstrap 後は `addLearner` → `catchUpLearner` → `promoteLearner` で voter を増やす。
  learner がログ末尾まで追いついていることを確認せずに投票構成を変更してはならない。
- voter の除外は `removeVoter` が旧構成と新構成の両方の多数派を要求する joint 構成
  （`BeginRemoveVoter` → `FinishRemoveVoter`）で行う。最後の voter は除外できない。

## 2. Quorum 配置

- `f` 個の同時障害に耐えるには `2f + 1` の voter が必要（`MetaQuorumPlacement.quorumSize`）。
- voter は障害ドメインをまたいで配置し、単一障害ドメインに過半数を置かない。
  `MetaQuorumPlacement.plan` は候補からドメインを優先して決定的に初期 voter を選び、
  `MetaQuorumPlacement.validate` は voter 数・一意性・ドメイン集中を検証する。
- 3 voter（f=1）を標準とし、変更時は 1 台ずつ learner 経由で入れ替える。
  Meta Raft の停機はデータグループの読み書きを止めないが、metadata 変更は止まる。

## 3. 障害時の動作範囲

- Meta Raft の多数派を失うと、新しい metadata 更新（レンジ・配置・membership・操作ジャーナル）と
  Meta の quorum 読み取りは失敗またはタイムアウトする。
- 既存のデータグループは、各グループ自身の quorum が生きていれば最後にコミット済みの
  `MetaRaftSnapshot` / `MultiRaftRouter` を使って読み書きを継続できる。
  この間、ルーティング構成は変わらない（split / merge / replica migration は実行できない）。
- 多数派が復旧すれば、同じ Meta Raft グループで未確定だった更新を再試行できる。
- 既存の `MetaRaftSnapshot.toRouter()` は `DELETED` 以外のレンジから不変のルーターを作るため、
  Meta 停止中もクライアント側の経路計算に使える。

## 4. Disaster recovery

Meta Raft の状態は永続ログ（`RaftLog`）とスナップショット（`FileRaftSnapshotStore`）で復旧する。

1. **通常の再起動**: 同じノード ID・同じログ・同じ persistence store・同じ snapshot store で
   `MetaRaft.open` し直す。保存済みスナップショット境界とログを照合して状態機械を復元し、
   未適用のコミット済みエントリを再生する。`bootstrap` は冪等に成功する。
2. **遅延ノードの追従**: リーダーがスナップショットを InstallSnapshot で送り、その後ろの
   ログを再生して追いつかせる。スナップショットの復元境界より古い任期状態は起動時に拒否される。
3. **ノード全損からの置き換え**: 同じ node ID と `initialVoterId` で新しいホストに永続ログ・
   スナップショットを復元して起動するか、残存 voter から learner として追加して catch-up 後に
   voter へ昇格する。既存 voter の一覧と `initialVoterId` はスナップショットに含まれる。
4. **多数派の永久喪失**: 最後のコミット済みスナップショットとログをバックアップから復元し、
   旧 `initialVoterId` のノード ID で起動する。旧構成の metadata を新しい初期構成で
   bootstrap し直すとレンジ epoch の連続性が失われるため、既存データグループを再利用する場合は
   新しい範囲・epoch で再構成するまでデータグループへの書き込みを止める。復旧手順を実行する前に
   `MetaRaftSnapshot` のレンジ境界・epoch・replica 集合を検証すること。
5. **操作ジャーナルの復旧**: Meta snapshot に含まれる `MetaOperation` のうち終端でないものは、
   `RebalanceController.resume` で現在 Phase から再開する。Meta の配置切替前の失敗は旧レプリカが
   残っているため `RangeReplicaMigrator` の冪等な再実行でやり直せる。
6. **バックアップと復元の自動化**: `MetaRaft.createBackup()` が適用済みスナップショットと
   その直後のログ末尾・term/votedFor を `MetaBackup` として取得する。`MetaBackupCodec` で
   符号化・検証（破損や非連続ログは `RaftBackupCorruptionException`）し、
   `MetaBackupProcedures.restore` が空のログ・スナップショットストアへ復元する。
   復元後は同じノード ID・`initialVoterId` で `MetaRaft.open` し、選挙でリーダーを復帰させる。
