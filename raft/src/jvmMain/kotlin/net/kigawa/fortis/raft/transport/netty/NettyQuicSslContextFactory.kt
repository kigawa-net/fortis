package net.kigawa.fortis.raft.transport.netty

import io.netty.handler.codec.quic.QuicSslContext
import io.netty.handler.codec.quic.QuicSslContextBuilder
import io.netty.handler.ssl.ClientAuth

object NettyQuicSslContextFactory {
    /** [alpn] は Raft peer（[NettyQuicRaftRpcChannel.ALPN]）とクライアント向け KV API で分ける。 */
    fun client(config: NettyRaftTlsConfig, alpn: String = NettyQuicRaftRpcChannel.ALPN): QuicSslContext =
        QuicSslContextBuilder.forClient()
            .keyManager(
                config.identity.privateKey,
                null,
                *config.identity.certificateChain.toTypedArray(),
            )
            .trustManager(*config.trustedCertificates.toTypedArray())
            .endpointIdentificationAlgorithm(null)
            .applicationProtocols(alpn)
            .build()

    fun server(config: NettyRaftTlsConfig, alpn: String = NettyQuicRaftRpcChannel.ALPN): QuicSslContext =
        QuicSslContextBuilder.forServer(
            config.identity.privateKey,
            null,
            *config.identity.certificateChain.toTypedArray(),
        )
            .trustManager(*config.trustedCertificates.toTypedArray())
            .clientAuth(ClientAuth.REQUIRE)
            .applicationProtocols(alpn)
            .build()
}
