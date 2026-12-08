package org.pangrova.transport.http.tls;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Objects;

/** Explicit PEM root trust for a scoped service client, without the JVM-wide default root store. */
public final class PemTlsTrust {
    private static final char[] IN_MEMORY_PASSWORD = new char[0];

    private PemTlsTrust() {}

    /** Trusts only the configured roots; endpoint identity verification remains with the HTTPS client. */
    public static SSLContext context(Path rootCa) {
        try {
            var context = SSLContext.getInstance("TLS");
            context.init(null, managers(rootCa), null);
            return context;
        } catch (Exception failure) {
            throw new IllegalArgumentException("Invalid explicit TLS trust roots", failure);
        }
    }

    static TrustManager[] managers(Path rootCa) throws Exception {
        var roots = certificates(rootCa);
        var store = KeyStore.getInstance("PKCS12");
        store.load(null, IN_MEMORY_PASSWORD);
        for (int index = 0; index < roots.length; index++) {
            store.setCertificateEntry("root-" + index, roots[index]);
        }
        var authorities = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        authorities.init(store);
        return authorities.getTrustManagers();
    }

    static Certificate[] certificates(Path path) throws Exception {
        Objects.requireNonNull(path, "TLS certificate path");
        if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new IllegalArgumentException("TLS material is not a readable regular file");
        }
        try (InputStream input = Files.newInputStream(path)) {
            List<? extends Certificate> certificates = List.copyOf(
                    CertificateFactory.getInstance("X.509").generateCertificates(input));
            if (certificates.isEmpty() || certificates.stream().anyMatch(
                    certificate -> !(certificate instanceof X509Certificate))) {
                throw new IllegalArgumentException("TLS certificate chain is empty or invalid");
            }
            return certificates.toArray(Certificate[]::new);
        }
    }
}
