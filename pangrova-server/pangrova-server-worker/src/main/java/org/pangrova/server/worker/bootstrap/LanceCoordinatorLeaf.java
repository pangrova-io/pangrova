package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;

/** One provisioned original Coordinator certificate for a private Lance role. */
final class LanceCoordinatorLeaf {
    private static final int MAX_CERT_BYTES = 64 * 1024;

    private LanceCoordinatorLeaf() {}

    static String read(Path peer) throws IOException, GeneralSecurityException {
        if (!peer.isAbsolute() || !Files.isRegularFile(peer)) {
            throw new IOException("Expected a mounted original Coordinator TLS leaf");
        }
        try (var input = Files.newInputStream(peer)) {
            var bytes = input.readNBytes(MAX_CERT_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_CERT_BYTES) {
                throw new IOException("Invalid original Coordinator TLS leaf size");
            }
            var entries = CertificateFactory.getInstance("X.509")
                    .generateCertificates(new java.io.ByteArrayInputStream(bytes));
            if (entries.size() != 1) {
                throw new IOException("Expected exactly one original Coordinator TLS leaf");
            }
            return Sha256Digests.sha256Hex(entries.iterator().next().getEncoded());
        }
    }

    static void require(X509Certificate certificate, String expectedSha256) {
        try {
            if (!Sha256Digests.matchesSha256(certificate.getEncoded(), expectedSha256)) {
                throw new IllegalStateException("Lance Coordinator certificate differs from deployment");
            }
        } catch (CertificateEncodingException failure) {
            throw new IllegalStateException("Cannot validate original Lance Coordinator", failure);
        }
    }
}
