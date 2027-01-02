package net.kigawa.fortis.server

import kotlinx.coroutines.runBlocking
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.kv.KvConditionalBatch
import net.kigawa.fortis.raft.kv.KvErrorCode
import net.kigawa.fortis.raft.kv.KvOutcome
import net.kigawa.fortis.raft.kv.KvReceipt
import net.kigawa.fortis.raft.kv.KvRequest
import net.kigawa.fortis.raft.kv.KvResponse
import net.kigawa.fortis.raft.metrics.RaftMetrics
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ServerMetricsTest {
    @Test
    fun rendersRaftMetricsPerRangeWithStableNames() = runBlocking<Unit> {
        val metrics = ServerMetrics("n1")
        val left = metrics.register("left")
        val right = metrics.register("right")
        left.incrementCounter(RaftMetrics.PROPOSALS_SUBMITTED, 3)
        left.setGauge(RaftMetrics.CURRENT_TERM, 2)
        right.setGauge(RaftMetrics.CURRENT_ROLE, RaftMetrics.ROLE_FOLLOWER)
        left.incrementCounter(RaftMetrics.LOG_FSYNCS, 5)

        val lines = metrics.render(leader = { it == "left" }, ready = false).lines()

        // カウンタは _total 付き、未記録のレンジは 0 で出る
        assertTrue("# TYPE fortis_raft_proposals_submitted_total counter" in lines)
        assertTrue("fortis_raft_proposals_submitted_total{range=\"left\"} 3" in lines)
        assertTrue("fortis_raft_proposals_submitted_total{range=\"right\"} 0" in lines)
        assertTrue("fortis_raft_log_fsyncs_total{range=\"left\"} 5" in lines)
        assertTrue("fortis_raft_current_term{range=\"left\"} 2" in lines)
        assertTrue("fortis_raft_current_role{range=\"right\"} 0" in lines)
        // ヘルプは HELP 行に載る
        assertTrue("# HELP fortis_raft_current_role 現在のロール（0=フォロワー、1=候補者、2=リーダー）" in lines)
        // ノード単位のゲージ
        assertTrue("fortis_kv_is_leader{range=\"left\"} 1" in lines)
        assertTrue("fortis_kv_is_leader{range=\"right\"} 0" in lines)
        assertTrue("fortis_kv_ready 0" in lines)
        assertTrue("fortis_kv_info{node=\"n1\"} 1" in lines)
        // 要求が無ければ KV の要求数は出ない
        assertFalse(lines.any { it.startsWith("fortis_kv_requests_total") })

        // 表に無い名前も、記録されていれば同じ規則で出る
        left.incrementCounter("raft.future_counter")
        left.setGauge("raft.future_gauge", 7)
        val extended = metrics.render({ false }, true, mapOf("peers" to "2")).lines()
        assertTrue("fortis_raft_future_counter_total{range=\"left\"} 1" in extended)
        assertTrue("fortis_raft_future_gauge{range=\"left\"} 7" in extended)
        assertTrue("fortis_raft_future_gauge{range=\"right\"} 0" in extended)
        assertTrue("fortis_kv_info{node=\"n1\",peers=\"2\"} 1" in extended)
    }

    @Test
    fun rendersTransactionMetricsWithoutRangeLabel() = runBlocking<Unit> {
        val metrics = ServerMetrics("n1")
        metrics.register("left")
        metrics.transactionMetrics.incrementCounter(RaftMetrics.TXN_PREPARED, 2)
        metrics.transactionMetrics.incrementCounter(RaftMetrics.TXN_COMMITTED, 1)
        metrics.transactionMetrics.incrementCounter(RaftMetrics.TXN_ABORTED, 3)
        metrics.transactionMetrics.incrementCounter(RaftMetrics.TXN_LOCK_WAITS, 4)

        val lines = metrics.render({ true }, true).lines()
        // ノード単位なので range ラベルなしで出る
        assertTrue("# TYPE fortis_raft_txn_committed_total counter" in lines)
        assertTrue("fortis_raft_txn_prepared_total 2" in lines)
        assertTrue("fortis_raft_txn_committed_total 1" in lines)
        assertTrue("fortis_raft_txn_aborted_total 3" in lines)
        assertTrue("fortis_raft_txn_lock_waits_total 4" in lines)
        assertFalse(lines.any { it.startsWith("fortis_raft_txn_committed_total{") })
        // 旧 TxnCoordinator 用の recovered はサーバでは出さない
        assertFalse(lines.any { it.startsWith("fortis_raft_txn_recovered_total") })

        // 未記録でも 0 で出る
        val fresh = ServerMetrics("n2").render({ true }, true).lines()
        assertTrue("fortis_raft_txn_committed_total 0" in fresh)
    }

    @Test
    fun countsKvRequestsByKindAndResponse() = runBlocking<Unit> {
        val metrics = ServerMetrics("n1")
        metrics.register("default")
        val submit = KvRequest.Submit("r1", KvConditionalBatch(emptyList(), listOf(KvMutation.Put(byteArrayOf(1), byteArrayOf(2)))))
        val get = KvRequest.GetWithRevision("g1", byteArrayOf(1))
        repeat(3) { metrics.countRequest(submit, KvResponse.Stored(KvReceipt(1, KvOutcome.Applied))) }
        metrics.countRequest(get, KvResponse.Absent)
        metrics.countRequest(get, KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader"))

        val lines = metrics.render({ true }, true).lines()
        val requests = lines.filter { it.startsWith("fortis_kv_requests_total") }
        assertEquals(
            listOf(
                "fortis_kv_requests_total{kind=\"GetWithRevision\",response=\"Absent\"} 1",
                "fortis_kv_requests_total{kind=\"GetWithRevision\",response=\"Error\"} 1",
                "fortis_kv_requests_total{kind=\"Submit\",response=\"Stored\"} 3",
            ),
            requests,
        )
    }

    @Test
    fun countsKvErrorsByCodeAndOmitsFamilyWithoutErrors() = runBlocking<Unit> {
        val metrics = ServerMetrics("n1")
        metrics.register("default")
        val get = KvRequest.GetWithRevision("g1", byteArrayOf(1))
        val submit = KvRequest.Submit("r1", KvConditionalBatch(emptyList(), listOf(KvMutation.Put(byteArrayOf(1), byteArrayOf(2)))))

        // エラーが無ければ family ごと出ない
        metrics.countRequest(get, KvResponse.Absent)
        assertFalse(metrics.render({ true }, true).lines().any { it.startsWith("fortis_kv_errors_total") })

        metrics.countRequest(get, KvResponse.Error(KvErrorCode.NOT_LEADER, "not the group leader"))
        repeat(2) {
            metrics.countRequest(submit, KvResponse.Error(KvErrorCode.PERMISSION_DENIED, "denied"))
        }
        // 型付きエラー以外は数えない
        metrics.countRequest(get, KvResponse.Unavailable("quorum lost"))

        val lines = metrics.render({ true }, true).lines()
        assertTrue("# HELP fortis_kv_errors_total KV API の型付きエラー応答数（kind=要求の型、code=[KvErrorCode]。[KvResponse.Error] のみ）" in lines)
        assertTrue("# TYPE fortis_kv_errors_total counter" in lines)
        assertEquals(
            listOf(
                "fortis_kv_errors_total{kind=\"GetWithRevision\",code=\"NOT_LEADER\"} 1",
                "fortis_kv_errors_total{kind=\"Submit\",code=\"PERMISSION_DENIED\"} 2",
            ),
            lines.filter { it.startsWith("fortis_kv_errors_total{") },
        )
    }

    @Test
    fun rendersKvRequestDurationHistogramWithCumulativeBuckets() = runBlocking<Unit> {
        val metrics = ServerMetrics("n1")
        metrics.register("default")
        val get = KvRequest.GetWithRevision("g1", byteArrayOf(1))
        val submit = KvRequest.Submit("r1", KvConditionalBatch(emptyList(), listOf(KvMutation.Put(byteArrayOf(1), byteArrayOf(2)))))

        // 所要時間を渡さない要求はヒストグラムに載らない
        metrics.countRequest(get, KvResponse.Absent)
        assertFalse(metrics.render({ true }, true).lines().any { it.startsWith("fortis_kv_request_duration_seconds") })

        // 0.5ms（境界ちょうど）・2ms・3s
        metrics.countRequest(get, KvResponse.Value(byteArrayOf(1), 1), 500_000)
        metrics.countRequest(get, KvResponse.Value(byteArrayOf(1), 1), 2_000_000)
        metrics.countRequest(get, KvResponse.Value(byteArrayOf(1), 2), 3_000_000_000)
        metrics.countRequest(submit, KvResponse.Error(KvErrorCode.NOT_LEADER, "x"), 100_000)

        val lines = metrics.render({ true }, true).lines()
        assertTrue("# TYPE fortis_kv_request_duration_seconds histogram" in lines)
        val getPrefix = "fortis_kv_request_duration_seconds_bucket{kind=\"GetWithRevision\",response=\"Value\",le="
        // 累積バケット: 0.5ms ちょうどは le="0.0005" に入る
        assertTrue("${getPrefix}\"0.0005\"} 1" in lines)
        assertTrue("${getPrefix}\"0.001\"} 1" in lines)
        assertTrue("${getPrefix}\"0.0025\"} 2" in lines)
        assertTrue("${getPrefix}\"2.5\"} 2" in lines)
        // 3 秒は 5 秒バケットに入る
        assertTrue("${getPrefix}\"5\"} 3" in lines)
        assertTrue("${getPrefix}\"+Inf\"} 3" in lines)
        assertTrue("fortis_kv_request_duration_seconds_sum{kind=\"GetWithRevision\",response=\"Value\"} 3.0025" in lines)
        assertTrue("fortis_kv_request_duration_seconds_count{kind=\"GetWithRevision\",response=\"Value\"} 3" in lines)
        // kind / response 別に分かれる
        assertTrue("fortis_kv_request_duration_seconds_bucket{kind=\"Submit\",response=\"Error\",le=\"+Inf\"} 1" in lines)
        assertTrue("fortis_kv_request_duration_seconds_sum{kind=\"Submit\",response=\"Error\"} 0.0001" in lines)
    }

    @Test
    fun formatsSampleValuesWithoutTrailingNoise() {
        assertEquals("0", PrometheusText.formatValue(0.0))
        assertEquals("3", PrometheusText.formatValue(3.0))
        assertEquals("0.0005", PrometheusText.formatValue(0.0005))
        assertEquals("3.0025", PrometheusText.formatValue(3.0025))
    }

    @Test
    fun prometheusTextEscapesLabelValuesAndHelp() {
        val text = PrometheusText.render(
            listOf(
                Family("demo_quotes", "gauge", "path with \"quotes\" and\nnewline", listOf(Sample(mapOf("path" to "a\"b\\c\nd"), 1.0))),
                Family("demo_empty", "gauge", null, emptyList()),
                Family("demo_plain", "counter", null, listOf(Sample(emptyMap(), 42.0))),
            ),
        )
        assertEquals(
            listOf(
                "# HELP demo_quotes path with \"quotes\" and\\nnewline",
                "# TYPE demo_quotes gauge",
                "demo_quotes{path=\"a\\\"b\\\\c\\nd\"} 1",
                "# TYPE demo_plain counter",
                "demo_plain 42",
            ),
            text.lines().dropLast(1),
        )
    }
}
