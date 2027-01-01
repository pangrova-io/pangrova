package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;
import java.net.Socket;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;

/** Standard PKIX validation followed by the exact trusted directory leaf pin. */
final class MetaPeerTrust extends X509ExtendedTrustManager {
    private final X509ExtendedTrustManager delegate;
    private final String leafSha256;

    private MetaPeerTrust(X509ExtendedTrustManager delegate, String leafSha256) {
        this.delegate = delegate;
        this.leafSha256 = leafSha256;
    }

    static MetaPeerTrust create(MetaClientConfig config) throws Exception {
        return create(config.rootCa(),config.peerCertificateSha256());
    }

    static MetaPeerTrust create(java.nio.file.Path rootsFile,String expectedLeafSha256) throws Exception {
        var store = KeyStore.getInstance("PKCS12");
        store.load(null, new char[0]);
        try (var input = Files.newInputStream(rootsFile)) {
            var roots = CertificateFactory.getInstance("X.509").generateCertificates(input);
            if (roots.isEmpty()) {
                throw new CertificateException("No Meta trust roots");
            }
            int index = 0;
            for (var root : roots) {
                store.setCertificateEntry("root-" + index++, root);
            }
        }
        var factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(store);
        for (var trust : factory.getTrustManagers()) {
            if (trust instanceof X509ExtendedTrustManager standard) {
                return new MetaPeerTrust(standard, expectedLeafSha256);
            }
        }
        throw new CertificateException("No standard extended PKIX trust manager");
    }

    private void pin(X509Certificate[] chain) throws CertificateException {
        if (chain == null || chain.length == 0 || !Sha256Digests.matchesSha256(chain[0].getEncoded(), leafSha256)) {
            throw new CertificateException("Meta peer identity does not match trusted directory");
        }
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
            throws CertificateException {
        delegate.checkServerTrusted(chain, authType, engine);
        pin(chain);
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
            throws CertificateException {
        delegate.checkServerTrusted(chain, authType, socket);
        pin(chain);
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
        delegate.checkServerTrusted(chain, authType);
        pin(chain);
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
            throws CertificateException {
        delegate.checkClientTrusted(chain, authType, engine);
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
            throws CertificateException {
        delegate.checkClientTrusted(chain, authType, socket);
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
        delegate.checkClientTrusted(chain, authType);
    }

    @Override
    public X509Certificate[] getAcceptedIssuers() { return delegate.getAcceptedIssuers(); }
}
