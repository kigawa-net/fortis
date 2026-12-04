package net.kigawa.fortis.raft.kv

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import net.kigawa.fortis.raft.MemoryRaftPersistentStateStore
import net.kigawa.fortis.raft.RaftPersistentState
import net.kigawa.fortis.raft.StorageEngineStateMachine
import net.kigawa.fortis.raft.batch.KvMutation
import net.kigawa.fortis.raft.leader.LeaderNode
import net.kigawa.fortis.raft.log.MemoryRaftLog
import net.kigawa.fortis.raft.node.RaftNodeBuilder
import net.kigawa.fortis.raft.runtime.RaftRuntime
import net.kigawa.fortis.raft.transport.LocalRaftTransport
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.RaftTransportException
import net.kigawa.fortis.raft.transport.netty.NettyQuicRaftRpcChannel
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.TestRaftCertificateAuthority
import net.kigawa.fortis.raft.transport.RaftPeerResolver
import net.kigawa.fortis.raft.vote.RaftVolatileState
import net.kigawa.fortis.storage.engine.mvcc.MemoryMvccStorageEngine
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.time.Duration.Companion.seconds

/**
 * KV API の QUIC ループバック統合テスト（mTLS、principal 導出、ALPN 分離を含む）。
 * 認可の詳細は [SingleGroupKvServiceTest]、codec は [KvApiCodecTest]。
 */
class NettyQuicKvApiIntegrationTest {
    private val key = "t/a".encodeToByteArray()
    private val value = "v1".encodeToByteArray()

    @Test
    fun clientReadsWritesLooksUpAndScansOverMutualTlsQuic() = runNetworkTest {
        val authority = TestRaftCertificateAuthority.create()
        val runtime = leaderRuntime()
        val service = SingleGroupKvService(runtime, allowedPrincipals = setOf("recl"))
        val server = NettyQuicKvServer(
            RaftPeerAddress("127.0.0.1", 0),
            nodeTls(authority, "kv-server"),
            service,
        )
        val client = NettyQuicKvClient(
            KvNodeResolver { server.boundAddress },
            clientTls(authority, "recl"),
            connectTimeout = 5.seconds,
            requestTimeout = 10.seconds,
        )
        try {
            server.start()

            assertEquals(
                KvResponse.Absent,
                client.call("kv-server", KvRequest.GetWithRevision("g1", key)),
            )

            val stored = assertIs<KvResponse.Stored>(
                client.callWithRedirect("kv-server", KvRequest.Submit("s1", putBatch())),
            )
            assertEquals(KvOutcome.Applied, stored.receipt.outcome)

            val read = assertIs<KvResponse.Value>(
                client.call("kv-server", KvRequest.GetWithRevision("g2", key)),
            )
            assertContentEquals(value, read.value)
            assertEquals(stored.receipt.logIndex, read.revision)

            assertIs<KvResponse.Found>(
                client.call("kv-server", KvRequest.Lookup("s1", putBatch())),
            )
            assertEquals(
                KvResponse.DigestMismatch,
                client.call(
                    "kv-server",
                    KvRequest.Lookup("s1", putBatch(KvMutation.Put(key, "other".encodeToByteArray()))),
                ),
            )
            assertEquals(
                KvResponse.ReceiptExpiredOrUnknown,
                client.call("kv-server", KvRequest.Lookup("never", putBatch())),
            )

            val page = assertIs<KvResponse.ScanPage>(
                client.call(
                    "kv-server",
                    KvRequest.Scan("c1", "t/".encodeToByteArray(), 0L, null, 10),
                ),
            )
            assertEquals(1, page.entries.size)
            assertContentEquals(key, page.entries.single().key)
            assertEquals(null, page.nextCursor)
        } finally {
            client.close()
            server.stop()
            runtime.stop()
        }
    }

    @Test
    fun allowListDeniesUnknownPrincipalsOverTheWire() = runNetworkTest {
        val authority = TestRaftCertificateAuthority.create()
        val runtime = leaderRuntime()
        val service = SingleGroupKvService(runtime, allowedPrincipals = setOf("allowed"))
        val server = NettyQuicKvServer(RaftPeerAddress("127.0.0.1", 0), nodeTls(authority, "kv-server"), service)
        val client = NettyQuicKvClient(KvNodeResolver { server.boundAddress }, clientTls(authority, "recl"))
        try {
            server.start()
            val error = assertIs<KvResponse.Error>(
                client.call("kv-server", KvRequest.GetWithRevision("g1", key)),
            )
            assertEquals(KvErrorCode.PERMISSION_DENIED, error.code)
        } finally {
            client.close()
            server.stop()
            runtime.stop()
        }
    }

    @Test
    fun raftPeerCertificateIsNotAClientIdentity() = runNetworkTest {
        val authority = TestRaftCertificateAuthority.create()
        val runtime = leaderRuntime()
        val service = SingleGroupKvService(runtime)
        val server = NettyQuicKvServer(RaftPeerAddress("127.0.0.1", 0), nodeTls(authority, "kv-server"), service)
        // peer 用証明書（fortis://raft/... SAN）は principal を導出できない。
        val client = NettyQuicKvClient(
            KvNodeResolver { server.boundAddress },
            NettyRaftTlsConfig(authority.identity("recl"), listOf(authority.certificate)),
        )
        try {
            server.start()
            val error = assertIs<KvResponse.Error>(
                client.call("kv-server", KvRequest.GetWithRevision("g1", key)),
            )
            assertEquals(KvErrorCode.UNAUTHENTICATED, error.code)
        } finally {
            client.close()
            server.stop()
            runtime.stop()
        }
    }

    @Test
    fun raftPeerProtocolCannotTalkToTheKvServer() = runNetworkTest {
        val authority = TestRaftCertificateAuthority.create()
        val runtime = leaderRuntime()
        val service = SingleGroupKvService(runtime)
        val server = NettyQuicKvServer(RaftPeerAddress("127.0.0.1", 0), nodeTls(authority, "kv-server"), service)
        // ALPN もフレーム形式も違うので、Raft peer クライアントは KV サーバと話せない。
        val raftChannel = NettyQuicRaftRpcChannel(
            RaftPeerResolver { server.boundAddress },
            nodeTls(authority, "node-1"),
            connectTimeout = 5.seconds,
            requestTimeout = 5.seconds,
        )
        try {
            server.start()
            val frame = KvApiCodec.encodeRequest(KvRequest.GetWithRevision("g1", key))
            assertFailsWith<RaftTransportException> {
                raftChannel.request("kv-server", frame)
            }
        } finally {
            raftChannel.close()
            server.stop()
            runtime.stop()
        }
    }

    private fun putBatch(vararg mutations: KvMutation): KvConditionalBatch {
        val list = if (mutations.isEmpty()) listOf(KvMutation.Put(key, value)) else mutations.toList()
        return KvConditionalBatch(conditions = emptyList(), mutations = list)
    }

    private suspend fun leaderRuntime(): RaftRuntime {
        val machine = StorageEngineStateMachine(MemoryMvccStorageEngine())
        val node = RaftNodeBuilder(
            nodeId = "node-1",
            peerIds = emptySet(),
            persistentStateStore = MemoryRaftPersistentStateStore(RaftPersistentState(0)),
            volatileState = RaftVolatileState(),
            log = MemoryRaftLog(),
            stateMachine = machine,
        ).build()
        val runtime = RaftRuntime(node, LocalRaftTransport())
        runtime.onElectionTimeout()
        check(runtime.currentNode is LeaderNode) { "single node must become leader" }
        return runtime
    }

    private fun nodeTls(authority: TestRaftCertificateAuthority, nodeId: String) =
        NettyRaftTlsConfig(authority.identity(nodeId), listOf(authority.certificate))

    private fun clientTls(authority: TestRaftCertificateAuthority, principal: String) =
        NettyRaftTlsConfig(authority.clientIdentity(principal), listOf(authority.certificate))

    // Netty は実時間の deadline を使うので、コルーチンのタイムアウトも実時間で進める。
    private fun runNetworkTest(block: suspend CoroutineScope.() -> Unit) = runTest {
        withContext(Dispatchers.Default, block)
    }
}
