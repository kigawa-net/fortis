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
import io.netty.handler.codec.quic.QuicServerCodecBuilder
import io.netty.handler.codec.quic.QuicStreamChannel
import java.net.InetSocketAddress
import java.security.cert.X509Certificate
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import net.kigawa.fortis.raft.transport.RaftPeerAddress
import net.kigawa.fortis.raft.transport.netty.NettyFrameHandler
import net.kigawa.fortis.raft.transport.netty.NettyQuicSslContextFactory
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsConfig
import net.kigawa.fortis.raft.transport.netty.awaitCompletion

/**
 * クライアント向け KV API の QUIC サーバ（docs/kv-api-protocol.md 2・3 節）。
 *
 * ALPN は [ALPN]。mTLS 必須で、principal はクライアント証明書の `fortis://client/<principal>` SAN から導出する。
 * Raft peer RPC のサーバとは別プロトコルなので、peer としての参加権限が無くても KV は呼べない（逆も同じ）。
 */
class NettyQuicKvServer private constructor(
    private val address: RaftPeerAddress,
    tlsConfig: NettyRaftTlsConfig,
    private val handle: suspend (principal: String, request: KvRequest) -> KvResponse,
    dispatcher: CoroutineDispatcher,
    private val idleTimeoutMillis: Long,
) {
    constructor(
        address: RaftPeerAddress,
        tlsConfig: NettyRaftTlsConfig,
        service: SingleGroupKvService,
        dispatcher: CoroutineDispatcher = Dispatchers.Default,
        idleTimeoutMillis: Long = DEFAULT_IDLE_TIMEOUT_MILLIS,
    ) : this(address, tlsConfig, service::handle, dispatcher, idleTimeoutMillis)

    private val sslContext = NettyQuicSslContextFactory.server(tlsConfig, ALPN)
    private val eventLoopGroup: EventLoopGroup =
        MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory())
    private val scope = CoroutineScope(SupervisorJob() + dispatcher)
    private val mutex = Mutex()
    @Volatile
    private var channel: Channel? = null
    private var stopped = false

    val boundAddress: RaftPeerAddress
        get() {
            val socketAddress = channel?.localAddress() as? InetSocketAddress
                ?: error("KV API server is not started")
            return RaftPeerAddress(
                socketAddress.address?.hostAddress ?: socketAddress.hostString,
                socketAddress.port,
            )
        }

    suspend fun start() {
        mutex.withLock {
            check(!stopped) { "KV API server has been stopped" }
            if (channel?.isActive == true) return

            val serverCodec = QuicServerCodecBuilder()
                .sslContext(sslContext)
                .maxIdleTimeout(idleTimeoutMillis, TimeUnit.MILLISECONDS)
                .initialMaxData(MAX_CONNECTION_DATA)
                .initialMaxStreamDataBidirectionalLocal(KvApiCodec.MAX_PAYLOAD_LENGTH.toLong())
                .initialMaxStreamDataBidirectionalRemote(KvApiCodec.MAX_PAYLOAD_LENGTH.toLong())
                .initialMaxStreamsBidirectional(MAX_CONCURRENT_STREAMS)
                .activeMigration(false)
                .handler(object : ChannelInboundHandlerAdapter() {
                    override fun isSharable(): Boolean = true
                })
                .streamHandler(object : ChannelInitializer<QuicStreamChannel>() {
                    override fun initChannel(stream: QuicStreamChannel) {
                        stream.pipeline().addLast(RequestHandler())
                    }
                })
                .build()

            channel = Bootstrap()
                .group(eventLoopGroup)
                .channel(NioDatagramChannel::class.java)
                .handler(serverCodec)
                .bind(InetSocketAddress(address.host, address.port))
                .let { future ->
                    future.awaitCompletion()
                    future.channel()
                }
        }
    }

    suspend fun stop() {
        val currentChannel = mutex.withLock {
            if (stopped) return
            stopped = true
            channel.also { channel = null }
        }
        currentChannel?.close()?.awaitCompletion()
        scope.cancel()
        eventLoopGroup.shutdownGracefully().awaitCompletion()
    }

    private inner class RequestHandler : NettyFrameHandler(
        KvApiCodec.MAX_PAYLOAD_LENGTH.toLong(),
        { null },
        { message -> KvApiTransportException(message) },
    ) {
        override fun onFrame(context: ChannelHandlerContext, frame: ByteArray) {
            scope.launch {
                val principal = try {
                    authenticatedPrincipal(context)
                } catch (cause: Throwable) {
                    write(context, KvResponse.Error(KvErrorCode.UNAUTHENTICATED, cause.message ?: "unauthenticated"))
                    return@launch
                }
                write(context, KvApiResponder.respond(handle, principal, frame))
            }
        }

        override fun onFailure(cause: Throwable) = Unit

        private fun write(context: ChannelHandlerContext, response: KvResponse) {
            val bytes = try {
                KvApiCodec.encodeResponse(response)
            } catch (cause: IllegalArgumentException) {
                // 応答が大きすぎる場合など。ここではエラー応答すら失敗しうるので接続を閉じる。
                context.close()
                return
            }
            context.writeAndFlush(Unpooled.wrappedBuffer(bytes))
                .addListener(QuicStreamChannel.SHUTDOWN_OUTPUT)
        }
    }

    private fun authenticatedPrincipal(context: ChannelHandlerContext): String {
        val connection = context.channel().parent() as? QuicChannel
            ?: throw KvApiTransportException("KV stream has no QUIC connection")
        val certificate = connection.sslEngine()
            ?.session
            ?.peerCertificates
            ?.firstOrNull() as? X509Certificate
            ?: throw KvApiTransportException("KV TLS client did not provide an X.509 certificate")
        return NettyKvClientIdentity.principal(certificate)
    }

    companion object {
        const val ALPN = "fortis-kv/1"
        private const val DEFAULT_IDLE_TIMEOUT_MILLIS = 30_000L
        private const val MAX_CONNECTION_DATA = 64L * 1024L * 1024L
        private const val MAX_CONCURRENT_STREAMS = 100L
    }
}
