# ベースライン計測（benchmark）

issue #58 のスライス。単一 Raft Group の KV API について、再実行可能なランナーと機械可読な
成果物（JSON）を提供する。**この成果物から SLO を導かない。** 数値は記録した環境とセットで
しか意味を持たない。

## 実行方法

```console
$ ./gradlew :benchmark:run --args="--ops 2000 --concurrency 4 --value-bytes 1024 --keys 1024 --output bench-result.json"
```

| 引数 | 既定 | 内容 |
| --- | --- | --- |
| `--config` | 全部 | `memory` / `file-log` / `memory-3voter` / `file-log-3voter` / `file-log-mvcc` / `file-log-mvcc-3voter` のいずれかを指定して 1 構成だけ計測する |
| `--ops` | 2000 | 1 フェーズの測定対象操作数 |
| `--concurrency` | 4 | 並列フェーズのワーカー数 |
| `--value-bytes` | 1024 | PUT する値のバイト数 |
| `--keys` | 1024 | 使用するキー数（この個数で輪番する。キーを無制限に増やさない） |
| `--warmup` | 64 | 測定前に捨てる操作数（成果物には件数だけ記録） |
| `--output` | 無し | JSON の書き出し先。未指定なら標準出力だけ |
| `--workdir` | システムの一時領域 | log / state を書く作業ディレクトリの親。**実ディスク（PV）上のパスを渡すこと**（下記「tmpfs の罠」） |
| `--commit-sha` | 環境変数 / git | 記録するコミット SHA。`FORTIS_BENCHMARK_COMMIT_SHA` → `git rev-parse HEAD` の順で決める |

結果は常に標準出力にも JSON で出る。CI では `:benchmark:test` のスモーク
（小規模パラメータでランナーが完了し成果物の形式を満たすこと）だけを検証する。

## 構成の定義

| 構成 | voter | Raft ログ | term/vote | KV エンジン | 意味 |
| --- | --- | --- | --- | --- | --- |
| `memory` | 1 | メモリ | メモリ | メモリ | 同期 I/O の影響が無い、この API の上限に近い値 |
| `file-log` | 1 | 1 提案ごとに fsync | 1 保存ごとに fsync | メモリ | 耐久ログ込みの単一ノード値。KV エンジンは耐久でない |
| `memory-3voter` | 3 | メモリ | メモリ | メモリ | 過半数承認の合意パス（ネットワーク無し）の純粋なオーバーヘッド |
| `file-log-3voter` | 3 | 1 提案ごとに fsync | 1 保存ごとに fsync | メモリ | 耐久ログ込みの 3 voter 合意。**3 replica 構成の参照値はこれ** |
| `file-log-mvcc` | 1 | 1 提案ごとに fsync | 1 保存ごとに fsync | 永続 MVCC（base + tail、適用ごとに fsync） | 耐久ログ + 耐久 KV エンジンの単一ノード |
| `file-log-mvcc-3voter` | 3 | 1 提案ごとに fsync | 1 保存ごとに fsync | 永続 MVCC（base + tail、適用ごとに fsync） | 耐久ログ + 耐久 MVCC の 3 voter 合意。**永続 MVCC の 3 replica 参照値はこれ** |

構成は**別々の実行として**出力され、混ぜて比較しない。`file-log` / `file-log-3voter` は KV エンジンが
メモリで、`file-log-mvcc*` だけが耐久 MVCC エンジン（`FileMvccStorageEngine`、設計は
[persistent-mvcc-engine.md](persistent-mvcc-engine.md)）を含む点に注意。`file-log-mvcc*` の
`mvcc/base` と `mvcc/tail` は各ノードの作業ディレクトリに書かれ、適用のたびに fsync する。

### 3 voter 構成の前提

3 voter は同一プロセス内で [LocalRaftTransport]（メソッド呼び出し）で結ぶ。**QUIC・ネットワーク・
別プロセスを含まない**ため、WAN の値ではない。タイマーは動かさず、選挙は先頭ノードの
選挙タイムアウトを 1 回だけ手動で起こして決める。ハートビートは無く、フォロワーはタイムアウト
しない。PUT はリーダーの fsync と過半数のフォロワー承認（それぞれ fsync）で確定し、GET は
ReadIndex の過半数確認を経る。別プロセス 3 voter（QUIC mTLS）での計測は未対応で、issue #58 の
残りを受入とする。

### tmpfs の罠

作業ディレクトリの既定は `java.io.tmpdir`（多くの環境で `/tmp`）。**`/tmp` が tmpfs の環境では
`file-log*` 構成の fsync が実質コストゼロになり、耐久構成の意味が無くなる。** 計測は対象の
ファイルシステム（PV と同じもの）上のパスを `--workdir` で渡して行い、成果物の `workdir_root` で
確認する。

## 計測フェーズ

`sequential_put` / `concurrent_put` / `sequential_get` / `concurrent_get` の 4 フェーズ。
PUT は条件無し batch（1 ミューテーション）、GET は ReadIndex による線形化可能読み取り。
レイテンシは KV API（`SingleGroupKvService.handle`）の壁時計時間で、p50 / p95 / p99 / max
（nearest-rank、ミリ秒小数 3 桁）とスループット（ops/sec）を出す。

## 成果物のスキーマ

| フィールド | 内容 |
| --- | --- |
| `config` / `voters` / `durable_log` | 構成 ID とその形状（voter 数、ログを永続化するか） |
| `value_engine` | KV エンジン種別（`memory` / `mvcc-disk`） |
| `started_at` | 実行開始時刻（UTC） |
| `workdir_root` | log / state を書いた作業ディレクトリの親（`system temp` または指定パス） |
| `jvm_version` / `os` / `available_cores` | 実行環境。記録時にハードウェアと FS / PV も併記すること |
| `payload_bytes` / `distinct_keys` / `ops_per_phase` / `warmup_ops` / `concurrency` | 負荷の形状 |
| `commit_sha` | 計測対象のコミット |
| `notes` | 構成の解釈に関する固定文言 |
| `phases[]` | `name` / `ops` / `errors` / `concurrency` / `p50_ms` / `p95_ms` / `p99_ms` / `max_ms` / `ops_per_sec` |

## baseline の記録テンプレート

数値は例示ではない（実測値をここに書くときは、環境を必ずセットで記録する）。

| 日付 | commit | 構成 | 環境 | payload | phase | p50 | p95 | p99 | ops/sec |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| | | memory / file-log / *-3voter / file-log-mvcc* | （CPU・メモリ・FS・PV） | | | | | | |

回帰のしきい値は baseline のレビュー後に決める（issue #58 の受入）。この文書に
しきい値を先に書かない。
