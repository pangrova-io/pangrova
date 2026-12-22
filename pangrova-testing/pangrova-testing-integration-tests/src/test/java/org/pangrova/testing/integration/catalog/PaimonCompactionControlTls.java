package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.common.enums.StorageType;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;

/** Local test identities only: the independent Worker verifies the control and provider certificates separately. */
final class PaimonCompactionControlTls {
    private PaimonCompactionControlTls() {}

    static Path workerTrust(Path directory) { return directory.resolve("worker-control-provider-trust.jks"); }
    static Path stageTrust(Path directory) { return directory.resolve("worker-stage-control-root.pem"); }

    static HttpsServer create(Path directory, Path providerTrust, StorageType provider) throws Exception {
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("coordinator", "localhost", false);
            var tls = TestHttpsEndpoint.serverContext(authority.root(), identity);
            var store = KeyStore.getInstance("JKS");
            char[] password = "test-fixture".toCharArray();
            var certificates = CertificateFactory.getInstance("X.509");
            try (var input = Files.newInputStream(providerTrust)) {
                if (provider == StorageType.S3) {
                    store.load(input, password);
                } else {
                    store.load(null, password);
                    store.setCertificateEntry("oss-provider", certificates.generateCertificate(input));
                }
            }
            try (var root = Files.newInputStream(authority.root());
                    var output = Files.newOutputStream(workerTrust(directory))) {
                store.setCertificateEntry("compaction-control", certificates.generateCertificate(root));
                store.store(output, password);
            }
            Files.copy(authority.root(), stageTrust(directory));
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 4);
            server.setHttpsConfigurator(new HttpsConfigurator(tls));
            return server;
        }
    }
}
