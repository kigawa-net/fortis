# Fortis

Fortis は、Raft・MVCC・Range Sharding・Transaction を備えた強整合な分散 Key-Value Store を目指す Kotlin Multiplatform プロジェクトです。SQL 層は対象外で、データモデルはバイナリの Key-Value です。

重複排除型 Merkle Storage Engine（[docs/merkle-storage.md](docs/merkle-storage.md)）、それを基盤とする KV Engine、KV の Key を頂点とする Graph Engine（[docs/graph-engine.md](docs/graph-engine.md)）を実装済みです。分散構成への統合（Raft 状態機械・Partition 分割）は全体設計の方針に沿って進めます。

> 開発中です。各フェーズの実装状況は [docs/roadmap.md](docs/roadmap.md) を参照してください。

## モジュール構成

`settings.gradle.kts` で定義されているモジュールは次の 3 つです。

| モジュール | 役割 | ターゲット |
| --- | --- | --- |
| `io` | ファイル I/O 抽象（`fs`）とディスク操作（`disk`）。JVM / Linux / macOS 向けの実装を持つ | jvm, linuxX64, macosArm64 |
| `storage-engine` | ストレージエンジン。Memory / WAL / Disk 実装と MVCC（`mvcc`）、重複排除型 Merkle Storage Engine（`merkle`）、その物理 I/O（`segment`）と到達可能性 GC（`gc`）を持つ。`io` に依存 | jvm, linuxX64, macosArm64 |
| `kv-engine` | KV Engine。Key → Root 参照のレコードを管理し、Value 本体を Merkle Storage に保持する（重複排除）。`storage-engine` に依存 | jvm, linuxX64, macosArm64 |
| `graph-engine` | Graph Engine。KV の Key を頂点とする有向グラフ（Edge・多重 Edge・自己ループ）を KV と独立に管理する。`kv-engine` に依存 | jvm, linuxX64, macosArm64 |
| `query-engine` | グラフ探索クエリ（幅優先探索・最短経路）。`GraphReader` 経由で Graph Engine / Raft 複製の状態機械を直接読む。`graph-engine` に依存 | jvm, linuxX64, macosArm64 |
| `raft` | Raft 実装（選挙・ログ複製・スナップショット・永続化）と、sharding / meta / txn / scan / batch 等の上位機能。JVM では Netty QUIC をトランスポートに使う。`io` と `storage-engine` に依存 | jvm, linuxX64, macosArm64 |
| `server` | 単一ノードの KV サーバ（Raft ＋ 公開 KV API ＋ health probe）とそのエントリポイント。`raft` に依存 | jvm |
| `backup` | フルスキャンのダンプ（`backup`）と空サーバへの書き戻し（`restore`）を行う CLI。`raft` と `server`（テストのみ）に依存 | jvm |

`server` は JVM 向けの実行可能モジュールで、環境変数で構成する単一ノード KV サーバです（[docs/kv-server.md](docs/kv-server.md)）。リポジトリ直下の `Dockerfile` でコンテナイメージもビルドできます。

```sh
./gradlew :server:installDist
FORTIS_DATA_DIR=... FORTIS_NODE_ID=... FORTIS_TLS_CERT=... FORTIS_TLS_KEY=... \
FORTIS_TLS_CA=... FORTIS_ALLOWED_PRINCIPALS=recl ./server/build/install/server/bin/server
```

ルート直下の `src/nativeMain` は、Linux / macOS 向けネイティブ実行ファイル用のエントリポイント（`Main.kt`）です。

## 前提条件

- JDK 25（CI の `.github/workflows/gradle-ci.yml` で `java-version: "25"` を使用）
- Gradle は同梱の Wrapper（`./gradlew`、Gradle 9.7.1）を使用
- Kotlin 2.3.20（Multiplatform プラグイン）
- Linux / macOS のネイティブテストは、それぞれ対応するホスト OS が必要

## ビルド・テスト

CI で実行されているタスクと同じものです。

```sh
# JVM テスト（io / storage-engine / raft / server / backup）
./gradlew :io:jvmTest :storage-engine:jvmTest :raft:jvmTest :server:test :backup:test

# Linux ネイティブ（raft）
./gradlew :raft:compileTestKotlinLinuxX64 :raft:linuxX64Test

# macOS ネイティブ（raft、macOS 上で実行）
./gradlew :raft:macosArm64Test
```

## ドキュメント

- [docs/architecture.md](docs/architecture.md) — アーキテクチャと設計方針
- [docs/roadmap.md](docs/roadmap.md) — フェーズ別の実装状況と残件
- [docs/merkle-storage.md](docs/merkle-storage.md) — Merkle Storage Engine と KV Engine の契約
- [docs/graph-engine.md](docs/graph-engine.md) — Graph Engine の契約
- [docs/conditional-batch-contract.md](docs/conditional-batch-contract.md) — 条件付きバッチの契約
- [docs/revision-scan-contract.md](docs/revision-scan-contract.md) — revision 固定 prefix scan の契約
- [docs/kv-api-protocol.md](docs/kv-api-protocol.md) — 公開 KV API（QUIC + mTLS）のプロトコル
- [docs/kv-server.md](docs/kv-server.md) — KV サーバ（単一ノード / HA / 複数レンジ）の起動と設定
- [docs/operations.md](docs/operations.md) — KV サーバの運用手順（日常確認・警報・障害時・構成変更・証明書）
- [docs/backup.md](docs/backup.md) — ダンプ（backup）と書き戻し（restore）の手順と形式
