package net.kigawa.fortis.backup

import java.nio.file.Path
import kotlinx.coroutines.runBlocking
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsMaterial

/**
 * フルスキャンでダンプを取る。ネットワーク越しの読み取りのみで、サーバを止めない。
 *
 * まず複数レンジ対応の [KvRequest.RangeScan] を試す（単一レンジのサーバも既定レンジ
 * `default` で応答する）。`Unsupported` が返ったサーバ（RangeScan を持たない旧サーバ）だけ
 * 単一レンジの [KvRequest.Scan] に落ちる。どちらも 1 ページ目で版を固定し、以降のページは
 * その版を指定して走査する。書き出したファイルは即座に読み直して検証する。
 */
object BackupRunner {
    fun run(config: BackupConfig): BackupSummary {
        val output = config.outputPath
            ?: throw IllegalArgumentException("FORTIS_BACKUP_OUTPUT is required for backup")
        val client = connect(config)
        try {
            return runBlocking { dump(client, config, output) }
        } finally {
            runBlocking { client.close() }
        }
    }

    private suspend fun dump(client: NettyQuicKvClient, config: BackupConfig, output: Path): BackupSummary {
        val first = client.call(
            config.nodeId,
            KvRequest.RangeScan("backup-0", null, null, config.prefix, null, null, config.pageSize),
        )
        return when (first) {
            is KvResponse.RangeScanPage -> dumpAcrossRanges(client, config, output, first)
            is KvResponse.Unsupported -> dumpWithinRange(client, config, output, first.reason)
            is KvResponse.Error -> throw IllegalStateException(
                "backup scan failed: ${first.code} ${first.message}",
            )
            else -> throw IllegalStateException("unexpected response for the first backup page: $first")
        }
    }

    /** 複数レンジの走査（[KvRequest.RangeScan]）。版はレンジごとに固定され、カーソルが運ぶ。 */
    private suspend fun dumpAcrossRanges(
        client: NettyQuicKvClient,
        config: BackupConfig,
        output: Path,
        first: KvResponse.RangeScanPage,
    ): BackupSummary {
        val revisions = first.revisions
        val pages = mutableListOf(first)
        var cursor = first.nextCursor
        while (cursor != null) {
            val page = client.call(
                config.nodeId,
                KvRequest.RangeScan("backup-${pages.size}", null, null, config.prefix, null, cursor, config.pageSize),
            )
            when (page) {
                is KvResponse.RangeScanPage -> {
                    check(page.revisions == revisions) {
                        "pinned revisions changed mid-backup ($revisions -> ${page.revisions}); retry the backup"
                    }
                    pages += page
                    cursor = page.nextCursor
                }
                is KvResponse.RangeRevisionCompacted -> throw IllegalStateException(
                    "range ${page.rangeId} compacted its pinned revision ${page.floor} during backup; retry the backup",
                )
                is KvResponse.RangeUnavailable -> throw IllegalStateException(
                    if (page.reason == "NOT_LEADER") {
                        "range ${page.rangeId} is served by another node; run the backup against the leader"
                    } else {
                        "range ${page.rangeId} is unavailable during backup: ${page.reason}; retry the backup"
                    },
                )
                is KvResponse.InvalidRangeChange -> throw IllegalStateException(
                    "range layout changed during backup (range ${page.rangeId}); retry the backup",
                )
                is KvResponse.InvalidCursor -> throw IllegalStateException(
                    "backup cursor was rejected: ${page.reason}",
                )
                is KvResponse.Error -> throw IllegalStateException(
                    "range scan failed during backup: ${page.code} ${page.message}",
                )
                else -> throw IllegalStateException("unexpected range scan response during backup: $page")
            }
        }
        val entries = pages.flatMap { page ->
            page.entries.map { BackupEntry(it.key.toBase64(), it.value.toBase64(), it.revision) }
        }
        val revision = revisions.values.maxOrNull() ?: 0L
        // 単一レンジのダンプは旧 CLI が書いた形（revisions 無し）と同じにする
        val recorded = if (revisions.size <= 1) emptyMap() else revisions
        val header = BackupHeader(
            revision = revision,
            nodeId = config.nodeId,
            createdAt = nowIso(),
            count = entries.size,
            revisions = recorded,
        )
        writeBackup(output, header, entries)
        // 書き出したものを読み直して検証する（件数・マーカー・版の整合性）
        val verified = readBackup(output)
        check(verified.header.revision == revision && verified.header.revisions == recorded &&
            verified.entries.size == entries.size) {
            "backup verification failed for $output"
        }
        return BackupSummary(output, revision, entries.size, pages.size, revisions.keys.toList())
    }

    /** 単一レンジの走査（[KvRequest.Scan]）。RangeScan を持たない旧サーバ向け。テストからも直接使う。 */
    internal suspend fun dumpWithinRange(
        client: NettyQuicKvClient,
        config: BackupConfig,
        output: Path,
        unsupportedReason: String,
    ): BackupSummary {
        var cursor: ByteArray? = null
        var revision = 0L
        var pages = 0
        val entries = mutableListOf<BackupEntry>()
        while (true) {
            val page = client.call(
                config.nodeId,
                KvRequest.Scan("backup-$pages", config.prefix, revision, cursor, config.pageSize),
            )
            when (page) {
                is KvResponse.ScanPage -> {
                    pages++
                    if (pages == 1) revision = page.revision
                    check(page.revision == revision) {
                        "scan revision moved mid-backup (${revision} -> ${page.revision}); retry the backup"
                    }
                    entries += page.entries.map {
                        BackupEntry(it.key.toBase64(), it.value.toBase64(), it.revision)
                    }
                    cursor = page.nextCursor
                    if (cursor == null) break
                }
                is KvResponse.Unsupported -> throw IllegalStateException(
                    "this server supports neither RangeScan nor Scan; " +
                        "backing it up is not supported ($unsupportedReason / ${page.reason})",
                )
                is KvResponse.Error -> throw IllegalStateException(
                    "scan failed during backup: ${page.code} ${page.message}" +
                        if (page.code == net.kigawa.fortis.raft.kv.KvErrorCode.INVALID_ARGUMENT) {
                            " (a multi-range server with the merkle engine cannot be backed up with this tool)"
                        } else {
                            ""
                        },
                )
                else -> throw IllegalStateException("unexpected scan response during backup: $page")
            }
        }
        val header = BackupHeader(
            revision = revision,
            nodeId = config.nodeId,
            createdAt = nowIso(),
            count = entries.size,
        )
        writeBackup(output, header, entries)
        // 書き出したものを読み直して検証する（件数・マーカー・版の整合性）
        val verified = readBackup(output)
        check(verified.header.revision == revision && verified.entries.size == entries.size) {
            "backup verification failed for $output"
        }
        return BackupSummary(output, revision, entries.size, pages)
    }

    internal fun connect(config: BackupConfig): NettyQuicKvClient {
        val tls = NettyRaftTlsMaterial.config(
            certificatePath = config.tlsCertificatePath,
            privateKeyPath = config.tlsPrivateKeyPath,
            caPath = config.tlsCaPath,
        )
        return NettyQuicKvClient(
            KvNodeResolver { id ->
                val (host, port) = config.nodes[id]
                    ?: throw IllegalArgumentException("unknown Fortis node: $id")
                RaftPeerAddress(host, port)
            },
            NettyRaftTlsConfig(tls.identity, tls.trustedCertificates),
            connectTimeout = config.connectTimeout,
            requestTimeout = config.requestTimeout,
        )
    }
}

data class BackupSummary(
    val path: Path,
    val revision: Long,
    val keys: Int,
    val pages: Int,
    /** ダンプ対象のレンジ ID。単一レンジの Scan では空。 */
    val ranges: List<String> = emptyList(),
)
