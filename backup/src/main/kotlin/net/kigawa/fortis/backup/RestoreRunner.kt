package net.kigawa.fortis.backup

import java.nio.file.Path
import kotlinx.coroutines.runBlocking
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvOutcome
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
 * requestId は決定的（`restore-<batchIndex>`、レンジを跨いで `INVALID_ARGUMENT` になった
 * batch は `restore-<batchIndex>-a/b` に分割）なので、失敗時の再実行は受付記録の照合で
 * 安全に再開できる。**同じダンプと同じレンジ構成**に対して再実行すること（構成が変わると
 * 分割位置が変わり、同じ requestId に別の内容が届いて `DigestMismatch` になる）。
 * 版は再現されない（新しい版が付く） — 値の一致が保証の内容。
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
            // 複数レンジのサーバでは 1 batch がレンジを跨ぐと INVALID_ARGUMENT になるので分割する
            batches += putChunk(client, config.nodeId, "restore-$batchIndex", chunk)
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

    /**
     * 1 batch を提出する。レンジを跨いで拒否された場合は半分に分けて再試行する
     * （requestId は分割木で決定的なので、再実行でも同じ内容に届く）。
     * @return 受け付けた batch 数（分割の深さで増える）。
     */
    private suspend fun putChunk(
        client: NettyQuicKvClient,
        nodeId: String,
        requestId: String,
        chunk: List<BackupEntry>,
    ): Int {
        val response = client.call(
            nodeId,
            KvRequest.Submit(
                requestId,
                KvConditionalBatch(
                    conditions = emptyList(),
                    mutations = chunk.map { KvMutation.Put(it.key.fromBase64(), it.value.fromBase64()) },
                ),
            ),
        )
        return when (response) {
            is KvResponse.Stored -> {
                check(response.receipt.outcome is KvOutcome.Applied) {
                    "restore batch $requestId was recorded as ${response.receipt.outcome}; " +
                        "a restore batch has no conditions, so this is unexpected"
                }
                1
            }
            is KvResponse.Error -> {
                if (response.code == KvErrorCode.INVALID_ARGUMENT && chunk.size > 1) {
                    val mid = chunk.size / 2
                    putChunk(client, nodeId, "$requestId-a", chunk.subList(0, mid)) +
                        putChunk(client, nodeId, "$requestId-b", chunk.subList(mid, chunk.size))
                } else {
                    throw IllegalStateException(
                        "restore batch $requestId failed: ${response.code} ${response.message}",
                    )
                }
            }
            is KvResponse.DigestMismatch -> throw IllegalStateException(
                "restore batch $requestId was already used with different content; " +
                    "restore into an empty server with the same dump and the same range configuration",
            )
            else -> throw IllegalStateException(
                "restore batch $requestId got unexpected response: $response (retry with the same dump; requestIds are deterministic)",
            )
        }
    }

    private const val MAX_RESTORE_BATCH = 64
}

data class RestoreSummary(val keys: Int, val batches: Int, val verified: Int)
