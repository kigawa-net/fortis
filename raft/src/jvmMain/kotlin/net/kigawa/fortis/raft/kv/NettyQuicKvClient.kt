package net.kigawa.fortis.raft.kv

import io.netty.bootstrap.Bootstrap
import io.netty.buffer.Unpooled
import io.netty.channel.Channel
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.channel.ChannelInitializer
import io.netty.channel.EventLoopGroup
import io.netty.channel.MultiThreadIoEventLoopGroup
import io.netty.channel.nio.NioIoHandler
import io.netty.channel.socket.nio.NioDatagramChannel
import io.netty.handler.codec.quic.QuicChannel
import io.netty.handler.codec.quic.QuicClientCodecBuilder
import io.netty.handler.codec.quic.QuicStreamChannel
import io.netty.handler.codec.quic.QuicStreamType
import java.net.InetSocketAddress
import java.security.cert.X509Certificate
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.netty.NettyFrameHandler
import net.kigawa.fortis.raft.transport.netty.NettyQuicSslContextFactory
import net.kigawa.fortis.raft.transport.netty.NettyRaftCertificateIdentity
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.awaitCompletion
import net.kigawa.fortis.raft.transport.netty.awaitResult

/** nodeId から KV API サーバのアドレスへ解決する。 */
fun interface KvNodeResolver {
    fun resolve(nodeId: String): RaftPeerAddress
}

/**
 * KV API の QUIC クライアント（docs/kv-api-protocol.md 2・6 節）。
 *
 * [call] は 1 ノードへの unary 呼び出し。[callWithRedirect] は `NOT_LEADER` のヒントを追う（最大 [maxRedirects] 回）。
 * ヒント先へは接続時にサーバ証明書の nodeId を照合するので、改ざんされたヒントは使えない。
 * 書き込みが `OutcomeUnknown` を返した場合、再送は同じ requestId・内容で行うこと（冪等）。
 */
class NettyQuicKvClient(
    private val resolver: KvNodeResolver,
    tlsConfig: NettyRaftTlsConfig,
    private val connectTimeout: Duration = 5.seconds,
    private val requestTimeout: Duration = 10.seconds,
    private val idleTimeoutMillis: Long = DEFAULT_IDLE_TIMEOUT_MILLIS,
) {
    init {
        require(connectTimeout.isPositive() && connectTimeout.isFinite()) { "connect timeout must be positive and finite" }
        require(requestTimeout.isPositive() && requestTimeout.isFinite()) { "request timeout must be positive and finite" }
    }

    private val sslContext = NettyQuicSslContextFactory.client(tlsConfig, NettyQuicKvServer.ALPN)
    private val eventLoopGroup: EventLoopGroup =
        MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory())
    private val mutex = Mutex()
    private val connections = mutableMapOf<String, QuicChannel>()
    private val connectionMutexes = mutableMapOf<String, Mutex>()
    private var datagramChannel: Channel? = null
    private var closed = false

    suspend fun call(nodeId: String, request: KvRequest): KvResponse {
        val frame = KvApiCodec.encodeRequest(request)
        val response = CompletableDeferred<KvResponse>()
        var connection: QuicChannel? = null
        var stream: QuicStreamChannel? = null
        try {
            val activeConnection = withTimeoutOrNull(connectTimeout) { connection(nodeId) }
                ?: throw KvApiTransportException("KV connection to $nodeId timed out after $connectTimeout")
            connection = activeConnection
            val result = withTimeoutOrNull(requestTimeout) {
                val requestStream = activeConnection.createStream(
                    QuicStreamType.BIDIRECTIONAL,
                    ResponseHandler(response),
                ).awaitResult()
                stream = requestStream
                requestStream.writeAndFlush(Unpooled.wrappedBuffer(frame)).awaitCompletion()
                requestStream.shutdownOutput().awaitCompletion()
                response.await()
            }
            if (result != null) return result
            // タイムアウトした接続は破棄するが close の完了は待たない（イベントループ不調時に
            // 返らないと、以降の KV 呼び出しが永久に詰まる）。次の呼び出しで新規接続を張る。
            evict(nodeId, activeConnection)
            activeConnection.close()
            throw KvApiTransportException("KV request to $nodeId timed out after $requestTimeout")
        } catch (cause: Throwable) {
            connection?.takeIf { !it.isActive }?.let { evict(nodeId, it) }
            if (cause is CancellationException) throw cause
            if (cause is KvApiTransportException) throw cause
            throw KvApiTransportException("KV request to $nodeId failed", cause)
        } finally {
            stream?.close()
        }
    }

    /**
     * `NOT_LEADER` の [KvResponse.Error.leaderHint] を追って再送する。ヒントが無い・同じノードなら打ち切る。
     * 幂等なため Submit の再送も安全（`OutcomeUnknown` はそのまま返す）。
     */
    suspend fun callWithRedirect(
        nodeId: String,
        request: KvRequest,
        maxRedirects: Int = DEFAULT_MAX_REDIRECTS,
    ): KvResponse {
        var current = nodeId
        repeat(maxRedirects) {
            val response = call(current, request)
            if (response !is KvResponse.Error || response.code != KvErrorCode.NOT_LEADER) return response
            val hint = response.leaderHint ?: return response
            if (hint == current) return response
            current = hint
        }
        return call(current, request)
    }

    suspend fun close() {
        val resources = mutex.withLock {
            if (closed) return
            closed = true
            val currentConnections = connections.values.toList()
            connections.clear()
            connectionMutexes.clear()
            val currentDatagramChannel = datagramChannel
            datagramChannel = null
            currentConnections to currentDatagramChannel
        }
        resources.first.forEach { it.close().awaitCompletion() }
        resources.second?.close()?.awaitCompletion()
        eventLoopGroup.shutdownGracefully().awaitCompletion()
    }

    private suspend fun connection(nodeId: String): QuicChannel {
        val connectionMutex = mutex.withLock {
            check(!closed) { "KV client is closed" }
            connectionMutexes.getOrPut(nodeId) { Mutex() }
        }
        return connectionMutex.withLock {
            val datagram = mutex.withLock {
                check(!closed) { "KV client is closed" }
                connections[nodeId]?.takeIf { it.isActive }?.let { return it }
                connections.remove(nodeId)?.close()
                datagramChannel()
            }
            val address = resolver.resolve(nodeId)
            require(address.port != 0) { "KV node port must not be zero: $nodeId" }
            val pendingConnection = AtomicReference<QuicChannel>()
            val abandoned = java.util.concurrent.atomic.AtomicBoolean(false)
            try {
                val connection = QuicChannel.newBootstrap(datagram)
                    .handler(object : ChannelInitializer<QuicChannel>() {
                        override fun initChannel(channel: QuicChannel) {
                            pendingConnection.set(channel)
                            if (abandoned.get()) channel.close()
                        }
                    })
                    .streamHandler(object : ChannelInboundHandlerAdapter() {
                        override fun channelActive(context: ChannelHandlerContext) {
                            context.close()
                        }
                    })
                    .remoteAddress(InetSocketAddress(address.host, address.port))
                    .connect()
                    .awaitResult()
                verifyServer(connection, nodeId)
                mutex.withLock {
                    check(!closed) { "KV client is closed" }
                    connections[nodeId] = connection
                }
                connection
            } catch (cause: Throwable) {
                abandoned.set(true)
                pendingConnection.get()?.close()
                throw cause
            }
        }
    }

    private suspend fun datagramChannel(): Channel {
        datagramChannel?.takeIf { it.isActive }?.let { return it }
        val handler = QuicClientCodecBuilder()
            .sslContext(sslContext)
            .maxIdleTimeout(idleTimeoutMillis, TimeUnit.MILLISECONDS)
            .initialMaxData(MAX_CONNECTION_DATA)
            .initialMaxStreamDataBidirectionalLocal(KvApiCodec.MAX_PAYLOAD_LENGTH.toLong())
            .build()
        return Bootstrap()
            .group(eventLoopGroup)
            .channel(NioDatagramChannel::class.java)
            .handler(handler)
            .bind(0)
            .let { future ->
                future.awaitCompletion()
                future.channel()
            }
            .also { channel -> datagramChannel = channel }
    }

    private suspend fun evict(nodeId: String, connection: QuicChannel) {
        mutex.withLock {
            if (connections[nodeId] === connection) connections.remove(nodeId)
        }
    }

    /** リダイレクト先を無条件に信頼しない（docs/kv-api-protocol.md 6 節）。 */
    private fun verifyServer(connection: QuicChannel, expectedNodeId: String) {
        val certificate = connection.sslEngine()
            ?.session
            ?.peerCertificates
            ?.firstOrNull() as? X509Certificate
            ?: throw KvApiTransportException("KV TLS server did not provide an X.509 certificate")
        try {
            NettyRaftCertificateIdentity.requirePeer(certificate, expectedNodeId)
        } catch (cause: Exception) {
            throw KvApiTransportException(cause.message ?: "KV TLS server identity mismatch", cause)
        }
    }

    private class ResponseHandler(
        private val response: CompletableDeferred<KvResponse>,
    ) : NettyFrameHandler(
        KvApiCodec.MAX_PAYLOAD_LENGTH.toLong(),
        { null },
        { message -> KvApiTransportException(message) },
    ) {
        override fun onFrame(context: ChannelHandlerContext, frame: ByteArray) {
            try {
                response.complete(KvApiCodec.decodeResponse(frame))
            } catch (cause: Throwable) {
                response.completeExceptionally(KvApiTransportException("Malformed KV response", cause))
            }
        }

        override fun onFailure(cause: Throwable) {
            response.completeExceptionally(cause)
        }
    }

    companion object {
        private const val DEFAULT_IDLE_TIMEOUT_MILLIS = 30_000L
        private const val MAX_CONNECTION_DATA = 64L * 1024L * 1024L
        const val DEFAULT_MAX_REDIRECTS = 3
    }
}
