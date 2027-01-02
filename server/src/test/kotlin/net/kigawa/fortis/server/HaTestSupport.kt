package net.kigawa.fortis.server

import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.fail
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * HA 系テスト共通の待ち合わせ。
 *
 * CI ランナーは他のジョブの影響で大きく遅れることがある（同じジョブが 2 分のときも 12 分のときもあった）。
 * 正しさは速さに依存しないので、待ち時間は余裕を見て、タイムアウト時は各ノードの状態を例外に載せる
 * （CI の test report は Forgejo では取得できないため、ログだけで切り分けられるようにする）。
 */
internal object HaTestSupport {
    /**
     * リーダー選出など 1 フェーズの上限。CI runner は他の Gradle ジョブと並走して
     * CPU が枯渇することがあり、実 QUIC の選挙と提出が 180 秒で間に合わない観測が
     * あるため（PR #46 / #47 の CI 失敗）、上限を広げて取りこぼしを防ぐ。
     */
    val AWAIT: Duration = 300.seconds

    /** そのレンジのリーダーがちょうど 1 台になるまで待つ。揺れている間は待ち続ける。 */
    suspend fun awaitSingleLeader(servers: Map<String, FortisKvServer>, rangeId: String): String {
        val leader = withTimeoutOrNull(AWAIT) { pollSingleLeader(servers, rangeId) }
        if (leader == null) {
            fail("no single leader for range $rangeId within $AWAIT: ${describe(servers)}")
        }
        return leader
    }

    /** そのレンジのリーダーがちょうど 1 台ならその nodeId。0 / 複数のときは null。 */
    fun singleLeader(servers: Map<String, FortisKvServer>, rangeId: String): String? =
        servers.filterValues { runCatching { it.isLeader(rangeId) }.getOrDefault(false) }.keys.singleOrNull()

    private suspend fun pollSingleLeader(servers: Map<String, FortisKvServer>, rangeId: String): String {
        while (true) {
            singleLeader(servers, rangeId)?.let { return it }
            delay(100.milliseconds)
        }
    }

    /** 各ノードのレンジ別の Raft 状態（タイムアウト時の診断用）。 */
    suspend fun describe(servers: Map<String, FortisKvServer>): String {
        val parts = mutableListOf<String>()
        for ((nodeId, server) in servers) {
            val ranges = mutableListOf<String>()
            for (rangeId in server.rangeIds) {
                ranges += runCatching { server.rangeDiagnostics(rangeId) }
                    .getOrElse { "$rangeId:error=${it::class.simpleName}" }
            }
            parts += "$nodeId={${ranges.joinToString(";")}}"
        }
        return parts.joinToString(" ")
    }
}
