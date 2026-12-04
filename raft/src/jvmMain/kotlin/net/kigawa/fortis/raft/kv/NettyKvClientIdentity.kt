package net.kigawa.fortis.raft.kv

import java.net.URI
import java.security.cert.X509Certificate

/** KV API の接続で使う例外。Raft peer の [net.kigawa.fortis.raft.transport.RaftTransportException] とは分離する。 */
class KvApiTransportException(message: String, cause: Throwable? = null) : Exception(message, cause)

/**
 * KV クライアント証明書の識別子（principal）。
 *
 * `fortis://client/<principal>` の SAN を 1 つだけ持つ証明書が KV クライアントである。
 * Raft peer の `fortis://raft/<nodeId>` とは役割が違うので、peer 証明書を KV クライアントとして使わない。
 */
internal object NettyKvClientIdentity {
    fun uri(principal: String): String {
        require(principal.isNotBlank()) { "KV principal must not be blank" }
        return URI(SCHEME, AUTHORITY, "/$principal", null).toASCIIString()
    }

    fun principal(certificate: X509Certificate): String {
        val identities = certificate.subjectAlternativeNames.orEmpty()
            .asSequence()
            .filter { it.size >= 2 && it[0] == URI_SAN_TYPE }
            .mapNotNull { it[1] as? String }
            .mapNotNull(::parse)
            .toList()
        if (identities.size != 1) {
            throw KvApiTransportException(
                "KV client certificate must contain exactly one $SCHEME://$AUTHORITY identity",
            )
        }
        return identities.single()
    }

    private fun parse(value: String): String? {
        val uri = runCatching { URI(value) }.getOrNull() ?: return null
        if (uri.scheme != SCHEME || uri.host != AUTHORITY) return null
        if (uri.port != -1 || uri.userInfo != null || uri.query != null || uri.fragment != null) return null
        val path = uri.path ?: return null
        return path.removePrefix("/").takeIf { path.startsWith('/') && it.isNotBlank() }
    }

    private const val URI_SAN_TYPE = 6
    private const val SCHEME = "fortis"
    private const val AUTHORITY = "client"
}
