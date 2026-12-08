package net.kigawa.fortis.backup

import java.nio.file.Path
import kotlinx.coroutines.runBlocking
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsIdentity
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsMaterial

/**
 * フルスキャンでダンプを取る。ネットワーク越しの読み取りのみで、サーバを止めない。
 *
 * 1 ページ目で版を固定し（`readRevision = 0` は最新版に固定する指定）、
 * 以降のページはその版を指定して走査する。書き出したファイルは即座に読み直して検証する。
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
                is KvResponse.Error -> throw IllegalStateException(
                    "scan failed during backup: ${page.code} ${page.message}",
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

data class BackupSummary(val path: Path, val revision: Long, val keys: Int, val pages: Int)
