package net.kigawa.fortis.backup

import java.nio.file.Path
import kotlinx.coroutines.runBlocking
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvNodeResolver
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.kv.NettyQuicKvClient
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsMaterial

/**
 * ダンプを空のサーバに書き戻す。条件なし Put のみで、受付記録は作り直す。
 *
 * requestId は決定的（`restore-<fileIndex>-<batchIndex>`）なので、失敗時の再実行は
 * 受付記録の照合で安全に再開できる。版は再現されない（新しい版が付く） — 値の一致が保証の内容。
 * リストア後は全キーを読み直して値を照合する。
 */
object RestoreRunner {
    fun run(config: BackupConfig): RestoreSummary {
        val input = config.inputPath
            ?: throw IllegalArgumentException("FORTIS_BACKUP_INPUT is required for restore")
        val dump = readBackup(input)
        val client = BackupRunner.connect(config)
        try {
            return runBlocking { restore(client, config, dump) }
        } finally {
            runBlocking { client.close() }
        }
    }

    private suspend fun restore(
        client: NettyQuicKvClient,
        config: BackupConfig,
        dump: BackupFile,
    ): RestoreSummary {
        var batches = 0
        for ((batchIndex, chunk) in dump.entries.chunked(MAX_RESTORE_BATCH).withIndex()) {
            val requestId = "restore-$batchIndex"
            val response = client.call(
                config.nodeId,
                KvRequest.Submit(
                    requestId,
                    KvConditionalBatch(
                        conditions = emptyList(),
                        mutations = chunk.map { KvMutation.Put(it.key.fromBase64(), it.value.fromBase64()) },
                    ),
                ),
            )
            when (response) {
                is KvResponse.Stored -> batches++
                is KvResponse.Error -> throw IllegalStateException(
                    "restore batch $batchIndex failed: ${response.code} ${response.message}",
                )
                else -> throw IllegalStateException(
                    "restore batch $batchIndex got unexpected response: $response (retry with the same dump; requestIds are deterministic)",
                )
            }
        }
        // 全キーを読み直して値を照合する（版は比較しない — 付け直されるため）
        val expected = dump.entries.associate { it.key to it.value }
        var verified = 0
        for ((index, entry) in dump.entries.withIndex()) {
            when (val got = client.call(config.nodeId, KvRequest.GetWithRevision("restore-verify-$index", entry.key.fromBase64()))) {
                is KvResponse.Value -> {
                    val want = expected[entry.key] ?: error("missing entry for key $index")
                    check(got.value.contentEquals(want.fromBase64())) {
                        "restored value differs for entry $index"
                    }
                    verified++
                }
                else -> throw IllegalStateException("restored key $index is not readable: $got")
            }
        }
        return RestoreSummary(dump.entries.size, batches, verified)
    }

    private const val MAX_RESTORE_BATCH = 64
}

data class RestoreSummary(val keys: Int, val batches: Int, val verified: Int)
