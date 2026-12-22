package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;

/** Test-only peer identity for the Coordinator fixture private listener. */
final class FrozenStageFixturePeer {
    private static final int MAX_PEER_CREDENTIAL_BYTES = 4096;

    private FrozenStageFixturePeer() {}

    static String peerCredential(Path file) throws IOException {
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(MAX_PEER_CREDENTIAL_BYTES + 1);
            String value = new String(bytes, StandardCharsets.UTF_8).strip();
            if (value.isEmpty() || bytes.length > MAX_PEER_CREDENTIAL_BYTES) {
                throw new IOException("Invalid exact Stage peer credential file");
            }
            return value;
        }
    }

    static String originalCertificateDigest(Path file) throws Exception {
        try (var input = Files.newInputStream(file)) {
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(leaf.getEncoded());
        }
    }

    static boolean matchesCertificate(X509Certificate certificate, String expected) {
        try {
            return Sha256Digests.equalSha256(expected, Sha256Digests.sha256Hex(certificate.getEncoded()));
        } catch (CertificateEncodingException unavailable) {
            return false;
        }
    }
}
