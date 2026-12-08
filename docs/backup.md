# バックアップ / リストア（`backup` モジュール）

フルスキャンでダンプを取り、空のサーバに書き戻す CLI。サーバを止めない。
mTLS と revision 固定 scan の契約は [kv-api-protocol.md](kv-api-protocol.md) と
[revision-scan-contract.md](revision-scan-contract.md) を参照。

```sh
./gradlew :backup:installDist
# バックアップ（revision 固定のフルスキャンを JSONL に書く）
FORTIS_NODES=kv-server=fortis:7443 FORTIS_TLS_CERT=/certs/client.pem \
FORTIS_TLS_KEY=/certs/client-key.pem FORTIS_TLS_CA=/certs/ca.pem \
FORTIS_BACKUP_OUTPUT=/backup/fortis-20261208.jsonl ./backup/build/install/backup/bin/backup backup
# リストア（空のサーバに書き戻し、全キーの値を照合）
FORTIS_NODES=kv-server=fortis-test:7443 ... FORTIS_BACKUP_INPUT=/backup/fortis-20261208.jsonl \
./backup/build/install/backup/bin/backup restore
```

コンテナイメージ（`Dockerfile`）は server と同じイメージに同梱する
（`/opt/fortis-backup/bin/backup`）。CronJob から別イメージを引かずに済む。

## 設定

すべて環境変数。必須が欠けると fail-closed で起動しない。

| 変数 | 必須 | 内容 |
| --- | --- | --- |
| `FORTIS_NODES` | ✅ | `nodeId=host:port` のカンマ区切り |
| `FORTIS_NODE_ID` | | 接続先 nodeId（既定は `FORTIS_NODES` の先頭。サーバ証明書の `fortis://raft/<nodeId>` と照合する） |
| `FORTIS_TLS_CERT` | ✅ | クライアント証明書チェーンの PEM（SAN `fortis://client/<principal>` を 1 つ持つこと） |
| `FORTIS_TLS_KEY` | ✅ | 上記の **PKCS#8** 秘密鍵 PEM |
| `FORTIS_TLS_CA` | ✅ | サーバ証明書を署名するルート CA の PEM |
| `FORTIS_BACKUP_PREFIX` | | 走査する prefix（既定は空＝全件。recl のキーは `recl/` 配下） |
| `FORTIS_BACKUP_PAGE_SIZE` | | scan の pageSize（既定 `500`、範囲 `1..1000`） |
| `FORTIS_BACKUP_OUTPUT` | backup で必須 | ダンプの書き出し先 |
| `FORTIS_BACKUP_INPUT` | restore で必須 | ダンプの読み込み元 |
| `FORTIS_CONNECT_TIMEOUT_MS` | | QUIC 接続タイムアウト（既定 `5000`） |
| `FORTIS_REQUEST_TIMEOUT_MS` | | 1 リクエストのタイムアウト（既定 `30000`） |

## ダンプ形式 `fortis-backup/1`（JSON Lines、UTF-8）

- 1 行目: ヘッダ（`format`・`mode: full`・ダンプ開始時の revision・nodeId・作成時刻・件数）
- 中間行: エントリ（key / value は base64、revision は取得時の版）
- 最終行: 完了マーカー（`complete: true` と件数。無いものは不完全とみなす）

revision は取得時の版の記録であり、リストアで再現はされない（新しい版で書き直す）。
値のバイト列が一致することが保証の内容。読み込み時は形式・件数・完了マーカー・
key/value の上限（key `1..1024` B、value `<= 1MiB`）・revision の範囲を検証する。

## 挙動

- **backup**: 1 ページ目で版を固定（`readRevision = 0` は最新版に固定する指定）し、
  以降のページはその版を指定して走査する。書き出したファイルは即座に読み直して検証する。
  版がページ間で動いたら失敗させる（再実行する）。
- **restore**: 条件なし Put のみで書き戻す（受付記録は作り直す）。requestId は決定的
  （`restore-<batchIndex>`、1 batch 最大 64 件）なので、失敗時の再実行は受付記録の照合で
  安全に再開できる。終了後に全キーを読み直して値を照合する（版は比較しない）。
- どちらもネットワーク越しの読み書きのみで、サーバは止めない。

## k8s へのデプロイ

マニフェストは kigawa-net-k8s の `recl/` にある（`fortis-backup-pvc.yaml`、
`fortis-backup-cronjob.yaml`、`fortis-restore-test-cronjob.yaml` を参照）。

- 毎日 03:00 JST に CronJob がダンプを取り、別 PVC（`fortis-backup-pvc`）に保存する。
  直近 7 世代を残す。本体の PVC とは別だが、同じ Ceph の中にある（クラスタ外へのコピーは未対応）。
- リストア試験は手動実行専用（`suspend: true`）。使い捨ての検証手順は Job の説明を参照。
