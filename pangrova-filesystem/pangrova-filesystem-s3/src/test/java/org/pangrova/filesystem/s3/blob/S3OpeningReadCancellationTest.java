package org.pangrova.filesystem.s3.blob;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3OpeningReadCancellationTest {
    @TempDir Path directory;

    @Test
    void originalSdkGetAbortsBeforeHeadersWithoutDisturbingAnotherReadOrRetryingTheGet() throws Exception {
        byte[] blockedBytes = {1, 2, 3};
        byte[] independentBytes = {4, 5, 6};
        int fixtureTimeoutSeconds = 8;
        var blocked = new BlobObjectId("a".repeat(64), Sha256Digests.sha256Hex(blockedBytes), 3);
        var independent = new BlobObjectId("b".repeat(64), Sha256Digests.sha256Hex(independentBytes), 3);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var requests = new AtomicInteger();
        var authority = new TestTlsAuthority(directory);
        var serverPool = Executors.newFixedThreadPool(2);
        var sender = Executors.newSingleThreadExecutor();
        var server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
        try {
            server.setExecutor(serverPool);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(),
                    authority.issue("s3-opening-read", "localhost", false))));
            server.createContext("/", exchange -> {
                try (exchange) {
                    String path = exchange.getRequestURI().getPath();
                    boolean first = path.endsWith(blocked.checksum());
                    if (first) {
                        requests.incrementAndGet();
                        entered.countDown();
                        try {
                            if (!release.await(fixtureTimeoutSeconds, TimeUnit.SECONDS)) return;
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    byte[] bytes = first ? blockedBytes : independentBytes;
                    var headers = exchange.getResponseHeaders();
                    headers.set("x-amz-meta-sha256", Sha256Digests.sha256Hex(bytes));
                    headers.set("x-amz-meta-content-length", Integer.toString(bytes.length));
                    headers.set("x-amz-server-side-encryption", "AES256");
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                }
            });
            server.start();
            var endpoint = URI.create("https://localhost:" + server.getAddress().getPort());
            var route = new S3BlobStorage.Settings("bucket", "us-east-1", endpoint, "files",
                    new S3BlobStorage.Encryption(ServerSideEncryption.AES256, ""), "", true);
            var client = S3ClientRoutes.syncBuilder(route.region(), endpoint, true,
                    StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")));
            var trust = trust(authority.root());
            client.httpClientBuilder(S3OpeningReadTransport.wrap(Apache5HttpClient.builder()
                    .tlsTrustManagersProvider(trust::getTrustManagers)
                    .socketTimeout(Duration.ofSeconds(fixtureTimeoutSeconds))));
            try (var sdk = S3ClientRoutes.openSync(client, route.bucket(), route.region(), endpoint, true);
                    var storage = new S3BlobStorage(sdk, route)) {
                var abort = new AtomicReference<Runnable>();
                var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
                var attempt = sender.submit(() -> {
                    try (var source = storage.openCancellable(blocked, action -> {
                        abort.set(action);
                        if (cancelled.get()) action.run();
                    })) {
                        return source.readAllBytes();
                    }
                });
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                try (var source = storage.open(independent)) {
                    assertThat(source.readAllBytes()).containsExactly(independentBytes);
                }
                assertThat(attempt).isNotDone();
                cancelled.set(true);
                abort.get().run();
                assertThatThrownBy(() -> attempt.get(4, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(IOException.class);
                assertThat(requests).hasValue(1);
                release.countDown();
                try (var source = storage.open(blocked)) {
                    assertThat(source.readAllBytes()).containsExactly(blockedBytes);
                }
                assertThat(requests).hasValue(2);
            }
        } finally {
            release.countDown();
            server.stop(0);
            sender.shutdownNow();
            serverPool.shutdownNow();
            assertThat(sender.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(serverPool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            authority.close();
        }
    }

    private static TrustManagerFactory trust(Path certificate) throws Exception {
        var keyStore = KeyStore.getInstance("JKS");
        keyStore.load(null, null);
        try (var input = Files.newInputStream(certificate)) {
            keyStore.setCertificateEntry("ca", CertificateFactory.getInstance("X.509").generateCertificate(input));
        }
        var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(keyStore);
        return managers;
    }
}
