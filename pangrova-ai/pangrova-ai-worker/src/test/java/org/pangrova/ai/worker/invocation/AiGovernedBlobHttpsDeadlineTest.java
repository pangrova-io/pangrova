package org.pangrova.ai.worker.invocation;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.ai.api.capability.AiRequestConstraints;
import org.pangrova.ai.api.enums.AiFailureCategory;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.api.invocation.AiProviderCallContext;
import org.pangrova.ai.worker.blob.GovernedBlobStore;
import org.pangrova.ai.worker.context.AiTestTaskAuthority;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobStorage;
import org.pangrova.filesystem.oss.blob.OssBlobStorage;
import org.pangrova.filesystem.oss.client.OssStorageSettings;
import org.pangrova.filesystem.s3.blob.S3BlobStorage;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AiGovernedBlobHttpsDeadlineTest {
    private static final int MIB = 1024 * 1024;
    @TempDir Path directory;

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void absoluteDeadlineJoinsOriginalHttpsReadAndPreservesIndependentWork(boolean s3, boolean beforeHeaders)
            throws Exception {
        byte[] slowBytes = new byte[128 * 1024];
        Arrays.fill(slowBytes, (byte) 7);
        byte[] otherBytes = {4, 6, 9, 11};
        var workers = Executors.newFixedThreadPool(2);
        var manager = new AiInvocationBudgetManager();
        try (var https = new Backend(directory, s3, beforeHeaders);
                var store = new GovernedBlobStore(https.openStorage(), directory.resolve("staging"),
                        new byte[32], MIB, Set.of("image/png"));
                var first = admission(manager, "tenant-a");
                var successor = admission(manager, "tenant-b")) {
            var slow = task("tenant-a", () -> store.persist(slowBytes, "image/png"));
            var other = task("tenant-b", () -> store.persist(otherBytes, "image/png"));
            https.slowChecksum = slow.checksum();
            var firstRead = workers.submit(() -> {
                try {
                    first.prepareInlineMedia();
                    return task("tenant-a", () -> AiProviderCallContext.callWith("lease", Instant.now().plusMillis(900),
                            () -> store.read(slow)));
                } finally {
                    first.close();
                }
            });
            assertThat(https.entered.await(3, TimeUnit.SECONDS)).isTrue();
            var next = workers.submit(() -> {
                successor.prepareInlineMedia();
                return task("tenant-b", () -> store.read(other));
            });
            assertThat(task("tenant-b", () -> store.read(other))).containsExactly(otherBytes);
            assertThatThrownBy(() -> firstRead.get(4, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(AiInvocationException.class)
                    .cause().satisfies(failure -> assertThat(((AiInvocationException) failure).category())
                            .isEqualTo(AiFailureCategory.TIMEOUT));
            assertThat(next.get(3, TimeUnit.SECONDS)).containsExactly(otherBytes);
            assertThat(https.slowRequests).hasValue(1);
            assertThat(successor.usage().getProviderAttempts()).isZero();
        } finally {
            workers.shutdownNow();
            assertThat(workers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static <T> T task(String tenant, Supplier<T> operation) {
        return AiTestTaskAuthority.callWithRegisteredTask(tenant, "alice",
                Instant.now().plusSeconds(15).toEpochMilli(), MIB, operation);
    }

    private static AiTransportTestAdmission admission(AiInvocationBudgetManager manager, String tenant) {
        var constraints = new AiRequestConstraints(1024, 1024, MIB, MIB);
        return new AiTransportTestAdmission(manager, tenant, AiOperation.TEXT_GENERATION,
                0, 1, 1, new AiTransportTestAdmission.Limits(1, 8, 8, MIB, MIB, MIB, constraints),
                Instant.now().plusSeconds(15));
    }

    private static final class Backend implements AutoCloseable {
        private final boolean s3;
        private final boolean beforeHeaders;
        private final TestTlsAuthority authority;
        private final TrustManagerFactory trust;
        private final HttpsServer server;
        private final ExecutorService executor = Executors.newFixedThreadPool(3);
        private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch finishSlow = new CountDownLatch(1);
        private final AtomicInteger slowRequests = new AtomicInteger();
        private final URI endpoint;
        private volatile String slowChecksum;

        Backend(Path directory, boolean s3, boolean beforeHeaders) throws Exception {
            this.s3 = s3;
            this.beforeHeaders = beforeHeaders;
            authority = new TestTlsAuthority(directory);
            var keyStore = KeyStore.getInstance("JKS");
            keyStore.load(null, null);
            try (var certificate = Files.newInputStream(authority.root())) {
                keyStore.setCertificateEntry("fixture-ca",
                        CertificateFactory.getInstance("X.509").generateCertificate(certificate));
            }
            trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(keyStore);
            server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            server.setExecutor(executor);
            var identity = authority.issue("governed-file", "localhost", false);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/", this::handle);
            server.start();
            endpoint = URI.create("https://localhost:" + server.getAddress().getPort());
        }

        BlobStorage openStorage() throws Exception {
            if (s3) {
                return new S3BlobStorage(new S3BlobStorage.Settings("bucket", "us-east-1", endpoint, "files",
                        new S3BlobStorage.Encryption(ServerSideEncryption.AES256, ""), "", true),
                        StaticCredentialsProvider.create(AwsBasicCredentials.create("test-key", "test-secret")),
                        Apache5HttpClient.builder().tlsTrustManagersProvider(trust::getTrustManagers)
                                .socketTimeout(Duration.ofSeconds(6)));
            }
            var context = SSLContext.getInstance("TLS");
            context.init(null, trust.getTrustManagers(), null);
            return new OssBlobStorage(new OssStorageSettings("bucket", "cn-hangzhou", endpoint, "files",
                    new OssStorageSettings.Encryption("AES256", ""), true, Duration.ofSeconds(2), Duration.ofSeconds(6)),
                    new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("test-key", "test-secret"),
                    context);
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                if ("versioning=".equals(exchange.getRequestURI().getRawQuery())) {
                    byte[] result = "<VersioningConfiguration/>".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, result.length);
                    exchange.getResponseBody().write(result);
                    return;
                }
                if ("PUT".equals(exchange.getRequestMethod())) {
                    objects.put(path, exchange.getRequestBody().readAllBytes());
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                byte[] bytes = objects.get(path);
                if (bytes == null) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                respond(exchange, bytes);
            }
        }

        private void respond(HttpExchange exchange, byte[] bytes) throws IOException {
            String prefix = s3 ? "x-amz-" : "x-oss-";
            String checksum = Sha256Digests.sha256Hex(bytes);
            var headers = exchange.getResponseHeaders();
            headers.set("Content-Length", Integer.toString(bytes.length));
            headers.set(prefix + "meta-sha256", checksum);
            headers.set(prefix + (s3 ? "meta-content-length" : "meta-size"), Integer.toString(bytes.length));
            headers.set(prefix + "server-side-encryption", "AES256");
            if ("HEAD".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            boolean slow = checksum.equals(slowChecksum);
            if (slow) {
                slowRequests.incrementAndGet();
                if (beforeHeaders) {
                    entered.countDown();
                    if (awaitRelease()) return;
                }
            }
            exchange.sendResponseHeaders(200, bytes.length);
            if (slow && !beforeHeaders) {
                entered.countDown();
                for (int offset = 0; offset < bytes.length; offset += 4096) {
                    exchange.getResponseBody().write(bytes, offset, Math.min(4096, bytes.length - offset));
                    exchange.getResponseBody().flush();
                    if (awaitNextChunk()) return;
                }
            } else {
                exchange.getResponseBody().write(bytes);
            }
        }

        private boolean awaitRelease() throws IOException {
            try {
                return finishSlow.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException(failure);
            }
        }

        private boolean awaitNextChunk() throws IOException {
            try {
                return finishSlow.await(120, TimeUnit.MILLISECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException(failure);
            }
        }

        @Override
        public void close() throws Exception {
            finishSlow.countDown();
            server.stop(0);
            executor.shutdownNow();
            try {
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                authority.close();
            }
        }
    }
}
