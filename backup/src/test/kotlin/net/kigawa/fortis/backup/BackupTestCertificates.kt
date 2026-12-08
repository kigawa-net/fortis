package net.kigawa.fortis.backup

import java.math.BigInteger
import java.security.KeyPair
import java.security.KeyPairGenerator
import java.security.PrivateKey
import java.security.cert.X509Certificate
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Base64
import java.util.Date
import java.util.concurrent.atomic.AtomicLong
import net.kigawa.fortis.raft.transport.netty.NettyRaftTlsIdentity
import org.bouncycastle.asn1.x500.X500Name
import org.bouncycastle.asn1.x509.BasicConstraints
import org.bouncycastle.asn1.x509.ExtendedKeyUsage
import org.bouncycastle.asn1.x509.Extension
import org.bouncycastle.asn1.x509.GeneralName
import org.bouncycastle.asn1.x509.GeneralNames
import org.bouncycastle.asn1.x509.KeyPurposeId
import org.bouncycastle.asn1.x509.KeyUsage
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder
import java.io.File

/** テスト専用の CA（server モジュールのテストと同型。SAN 規則は同じ）。 */
internal class BackupTestCertificates private constructor(
    val caCertificate: X509Certificate,
    private val caKey: PrivateKey,
) {
    fun serverTls(nodeId: String): NettyRaftTlsIdentity = identity(nodeId, "fortis://raft/$nodeId")

    fun clientTls(principal: String): NettyRaftTlsIdentity = identity(principal, "fortis://client/$principal")

    fun writeServerMaterial(directory: File, nodeId: String): Triple<String, String, String> {
        val identity = serverTls(nodeId)
        val ca = File(directory, "ca.pem")
        val cert = File(directory, "server.pem")
        val key = File(directory, "server-key.pem")
        ca.writeText(pem("CERTIFICATE", caCertificate.encoded))
        cert.writeText(identity.certificateChain.joinToString("") { pem("CERTIFICATE", it.encoded) })
        key.writeText(pem("PRIVATE KEY", identity.privateKey.encoded))
        return Triple(ca.absolutePath, cert.absolutePath, key.absolutePath)
    }

    fun writeClientMaterial(directory: File, principal: String): Triple<String, String, String> {
        val identity = clientTls(principal)
        val ca = File(directory, "client-ca.pem")
        val cert = File(directory, "client.pem")
        val key = File(directory, "client-key.pem")
        ca.writeText(pem("CERTIFICATE", caCertificate.encoded))
        cert.writeText(identity.certificateChain.joinToString("") { pem("CERTIFICATE", it.encoded) })
        key.writeText(pem("PRIVATE KEY", identity.privateKey.encoded))
        return Triple(ca.absolutePath, cert.absolutePath, key.absolutePath)
    }

    private fun identity(name: String, sanUri: String): NettyRaftTlsIdentity {
        val keyPair = keyPair()
        val builder = JcaX509v3CertificateBuilder(
            X500Name(caCertificate.subjectX500Principal.name),
            serial(),
            Date.from(Instant.now().minus(1, ChronoUnit.DAYS)),
            Date.from(Instant.now().plus(1, ChronoUnit.DAYS)),
            X500Name("CN=$name"),
            keyPair.public,
        )
            .addExtension(Extension.basicConstraints, true, BasicConstraints(false))
            .addExtension(Extension.keyUsage, true, KeyUsage(KeyUsage.digitalSignature))
            .addExtension(
                Extension.extendedKeyUsage,
                false,
                ExtendedKeyUsage(arrayOf(KeyPurposeId.id_kp_serverAuth, KeyPurposeId.id_kp_clientAuth)),
            )
            .addExtension(
                Extension.subjectAlternativeName,
                false,
                GeneralNames(GeneralName(GeneralName.uniformResourceIdentifier, sanUri)),
            )
        val certificate = JcaX509CertificateConverter()
            .getCertificate(builder.build(JcaContentSignerBuilder("SHA256withRSA").build(caKey)))
        return NettyRaftTlsIdentity(listOf(certificate, caCertificate), keyPair.private)
    }

    private fun pem(label: String, der: ByteArray): String {
        val body = Base64.getEncoder().encodeToString(der).chunked(64).joinToString("\n")
        return "-----BEGIN $label-----\n$body\n-----END $label-----\n"
    }

    companion object {
        private val serial = AtomicLong(1)

        fun create(): BackupTestCertificates {
            val caKeyPair = keyPair()
            val name = X500Name("CN=Fortis Backup Test CA")
            val certificate = JcaX509CertificateConverter().getCertificate(
                JcaX509v3CertificateBuilder(
                    name,
                    serial(),
                    Date.from(Instant.now().minus(1, ChronoUnit.DAYS)),
                    Date.from(Instant.now().plus(1, ChronoUnit.DAYS)),
                    name,
                    caKeyPair.public,
                )
                    .addExtension(Extension.basicConstraints, true, BasicConstraints(true))
                    .addExtension(
                        Extension.keyUsage,
                        true,
                        KeyUsage(KeyUsage.keyCertSign or KeyUsage.cRLSign),
                    )
                    .build(JcaContentSignerBuilder("SHA256withRSA").build(caKeyPair.private)),
            )
            return BackupTestCertificates(certificate, caKeyPair.private)
        }

        private fun keyPair(): KeyPair = KeyPairGenerator.getInstance("RSA").run {
            initialize(2048)
            generateKeyPair()
        }

        private fun serial(): BigInteger = BigInteger.valueOf(serial.getAndIncrement())
    }
}
