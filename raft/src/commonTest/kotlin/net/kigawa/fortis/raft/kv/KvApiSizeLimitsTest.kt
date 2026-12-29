package net.kigawa.fortis.raft.kv

import net.kigawa.fortis.raft.batch.ConditionalBatchRequest
import net.kigawa.fortis.raft.batch.KvMutation
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertIs

// 公開 KV API のキー・値サイズ上限の境界を確認する
class KvApiSizeLimitsTest {
    @Test
    fun keyLimitIsOneTo1024Bytes() {
        val maxKey = ByteArray(ConditionalBatchRequest.MAX_KEY_BYTES) { 1 }
        val encoded = KvApiCodec.encodeRequest(KvRequest.GetWithRevision("r1", maxKey))
        assertIs<KvRequest.GetWithRevision>(KvApiCodec.decodeRequest(encoded))

        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(KvRequest.GetWithRevision("r1", ByteArray(0)))
        }
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(
                KvRequest.GetWithRevision("r1", ByteArray(ConditionalBatchRequest.MAX_KEY_BYTES + 1)),
            )
        }
    }

    @Test
    fun scanPrefixLimitIs1024Bytes() {
        val maxPrefix = ByteArray(ConditionalBatchRequest.MAX_KEY_BYTES) { 2 }
        KvApiCodec.encodeRequest(KvRequest.Scan("s1", maxPrefix, 0, null, 10))
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(
                KvRequest.Scan("s1", ByteArray(ConditionalBatchRequest.MAX_KEY_BYTES + 1), 0, null, 10),
            )
        }
    }

    @Test
    fun valueLimitIsOneMiBInConditionalBatch() {
        val key = byteArrayOf(1)
        val maxValue = ByteArray(ConditionalBatchRequest.MAX_VALUE_BYTES) { 3 }
        val accepted = ConditionalBatchRequest(
            "principal",
            "r1",
            emptyList(),
            listOf(KvMutation.Put(key, maxValue)),
        )
        assertIs<ByteArray>(accepted.requestDigest)

        assertFailsWith<IllegalArgumentException> {
            ConditionalBatchRequest(
                "principal",
                "r1",
                emptyList(),
                listOf(KvMutation.Put(key, ByteArray(ConditionalBatchRequest.MAX_VALUE_BYTES + 1))),
            )
        }
    }

    @Test
    fun identityAndItemLimits() {
        val key = byteArrayOf(1)
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(KvRequest.GetWithRevision("", key))
        }
        assertFailsWith<IllegalArgumentException> {
            KvApiCodec.encodeRequest(
                KvRequest.GetWithRevision("x".repeat(ConditionalBatchRequest.MAX_IDENTITY_LENGTH + 1), key),
            )
        }
        val tooMany = List(ConditionalBatchRequest.MAX_ITEMS + 1) { index ->
            KvMutation.Put(byteArrayOf(index.toByte()), byteArrayOf(1))
        }
        assertFailsWith<IllegalArgumentException> {
            ConditionalBatchRequest("principal", "r1", emptyList(), tooMany)
        }
        assertFailsWith<IllegalArgumentException> {
            KvRequest.Scan("s1", byteArrayOf(), 0, null, KvRequest.Scan.MAX_SCAN_PAGE_SIZE + 1)
        }
    }
}
