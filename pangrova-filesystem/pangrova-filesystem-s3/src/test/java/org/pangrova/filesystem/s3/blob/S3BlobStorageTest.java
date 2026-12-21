package org.pangrova.filesystem.s3.blob;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.filesystem.api.blob.BlobObjectId;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3BlobStorageTest {

    @TempDir
    Path temporaryDirectory;

    @Test
    void conditionalContentAddressedPublicationIsReadableAcrossWorkers() throws Exception {
        FakeS3Client client = new FakeS3Client();
        S3BlobStorage first = new S3BlobStorage(client, settings());
        S3BlobStorage second = new S3BlobStorage(client, settings());
        Path staged = Files.write(temporaryDirectory.resolve("content.part"),
                "distributed-content".getBytes(StandardCharsets.UTF_8));
        String checksum = sha256(staged);
        long size = Files.size(staged);

        first.publish(new BlobObjectId("a".repeat(64), checksum, size), staged);
        second.publish(new BlobObjectId("a".repeat(64), checksum, size), staged);

        try (var input = second.open(new BlobObjectId("a".repeat(64), checksum, size))) {
            assertThat(input.readAllBytes())
                    .isEqualTo("distributed-content".getBytes(StandardCharsets.UTF_8));
        }
        assertThat(client.objects).hasSize(1);
        assertThat(client.putRequests).hasSize(2);
        PutObjectRequest request = client.putRequests.get(0);
        assertThat(request.key()).startsWith("pangrova/ai-files/tenants/")
                .endsWith(checksum);
        assertThat(request.serverSideEncryption()).isEqualTo(ServerSideEncryption.AES256);
        assertThat(request.metadata()).containsEntry("sha256", checksum);
        assertThat(request.overrideConfiguration().orElseThrow().headers().entrySet())
                .anySatisfy(entry -> {
                    assertThat(entry.getKey()).isEqualToIgnoringCase("If-None-Match");
                    assertThat(entry.getValue()).containsExactly("*");
                });
    }

    @Test
    void publicationFailsClosedWhenBackendDoesNotHonorEncryption() throws Exception {
        FakeS3Client client = new FakeS3Client();
        client.reportedEncryption = null;
        S3BlobStorage storage = new S3BlobStorage(client, settings());
        Path staged = Files.write(temporaryDirectory.resolve("content.part"), new byte[] {1});

        assertThatThrownBy(() -> storage.publish(new BlobObjectId("a".repeat(64), sha256(staged), 1), staged))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("encryption policy");
    }

    @Test
    void publicationFailsClosedWhenBackendUsesDifferentKmsKey() throws Exception {
        FakeS3Client client = new FakeS3Client();
        client.reportedEncryption = ServerSideEncryption.AWS_KMS;
        client.reportedKmsKey = "arn:aws:kms:us-east-1:123456789012:key/other";
        S3BlobStorage.Settings kms = new S3BlobStorage.Settings(
                "governed-files", "us-east-1", null, "pangrova/ai-files",
                new S3BlobStorage.Encryption(ServerSideEncryption.AWS_KMS,
                        "arn:aws:kms:us-east-1:123456789012:key/expected"),
                "123456789012", false);
        S3BlobStorage storage = new S3BlobStorage(client, kms);
        Path staged = Files.write(temporaryDirectory.resolve("kms.part"), new byte[] {1});

        assertThatThrownBy(() -> storage.publish(new BlobObjectId("a".repeat(64), sha256(staged), 1), staged))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("configured KMS key");
    }

    @Test
    void settingsRejectInsecureEndpointPathAndIncompleteKmsPolicy() {
        assertThatThrownBy(() -> new S3BlobStorage.Settings(
                "governed-files", "us-east-1", URI.create("http://store.example"),
                "prefix", new S3BlobStorage.Encryption(
                        ServerSideEncryption.AES256, ""), "", true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("HTTPS origin");
        assertThatThrownBy(() -> new S3BlobStorage.Settings(
                "governed-files", "us-east-1", URI.create("https://store.example/api"),
                "prefix", new S3BlobStorage.Encryption(
                        ServerSideEncryption.AES256, ""), "", true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("HTTPS origin");
        assertThatThrownBy(() -> new S3BlobStorage.Encryption(
                ServerSideEncryption.AWS_KMS, ""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("key id");
    }

    @Test
    void backendIdentityBindsPhysicalOriginEvenWhenLogicalRootMatches() {
        var encryption = new S3BlobStorage.Encryption(ServerSideEncryption.AES256, "");
        var firstSettings = new S3BlobStorage.Settings("governed-files", "us-east-1",
                URI.create("https://STORE-A.example:443/"), "pangrova/ai-files",
                encryption, "", true);
        var sameOrigin = new S3BlobStorage.Settings("governed-files", "us-east-1",
                URI.create("https://store-a.example"), "pangrova/ai-files",
                encryption, "", true);
        var otherOrigin = new S3BlobStorage.Settings("governed-files", "us-east-1",
                URI.create("https://store-b.example"), "pangrova/ai-files",
                encryption, "", true);
        try (var first = new S3BlobStorage(firstSettings);
                var canonical = new S3BlobStorage(sameOrigin);
                var other = new S3BlobStorage(otherOrigin)) {
            assertThat(first.rootUri()).isEqualTo(other.rootUri());
            assertThat(first.backendIdentitySha256()).isEqualTo(canonical.backendIdentitySha256());
            assertThat(first.backendIdentitySha256()).isNotEqualTo(other.backendIdentitySha256());
        }
    }

    @Test
    void copyBackendIdentityRejectsImplicitSdkEndpointOverrides() {
        String previous = System.getProperty("aws.endpointUrl.s3");
        System.setProperty("aws.endpointUrl.s3", "https://unexpected-store.example");
        try (var storage = new S3BlobStorage(settings())) {
            assertThatThrownBy(storage::backendIdentitySha256)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("explicit HTTPS endpoint override");
        } finally {
            if (previous == null) {
                System.clearProperty("aws.endpointUrl.s3");
            } else {
                System.setProperty("aws.endpointUrl.s3", previous);
            }
        }
    }

    @Test
    void ordinaryBlobReadUsesBoundedWindowsAndReturnsTheCompleteOriginalContent() throws Exception {
        try (var fixture = new ReadFixture(false)) {
            var digest = Sha256Digests.sha256();
            long count = 0;
            try (var input = fixture.storage.open(fixture.object)) {
                byte[] consumer = new byte[1024 * 1024];
                int amount;
                while ((amount = input.read(consumer)) != -1) {
                    assertThat(amount).isBetween(1, ReadFixture.BLOCK_BYTES);
                    count += amount;
                    digest.update(consumer, 0, amount);
                }
            }
            assertThat(count).isEqualTo(fixture.object.size());
            assertThat(HexFormat.of().formatHex(digest.digest())).isEqualTo(fixture.object.checksum());
            assertThat(fixture.requests).hasValue(1);
        }
    }

    @Test
    void ordinaryBlobPartialCloseReleasesTheLiveSdkResponseWithoutDraining() throws Exception {
        try (var fixture = new ReadFixture(true)) {
            var executor = Executors.newSingleThreadExecutor();
            try (var input = fixture.storage.open(fixture.object)) {
                assertThat(input.readNBytes(32)).containsOnly(ReadFixture.CONTENT);
                assertThat(fixture.prefixSent.await(5, TimeUnit.SECONDS)).isTrue();
                var closed = executor.submit(() -> {
                    input.close();
                    return true;
                });
                // Provider pauses before its remaining legitimate data. Partial close
                // is cancellation; it must not wait for that producer to finish.
                try {
                    assertThat(closed.get(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(fixture.continueBody.getCount()).isEqualTo(1);
                } finally {
                    fixture.continueBody.countDown();
                    // Let a failing legacy close finish draining after releasing the producer,
                    // otherwise try-with-resources would race a second close.
                    closed.get(10, TimeUnit.SECONDS);
                }
                assertThat(fixture.requests).hasValue(1);
            } finally {
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    /** Real SDK + Apache transport; bounded synthetic byte stream, not a cloud provider qualification. */
    private static final class ReadFixture implements AutoCloseable {
        private static final int BLOCK_BYTES = 64 * 1024;
        private static final int BLOCK_COUNT = 128;
        private static final byte CONTENT = 42;
        private final CountDownLatch prefixSent = new CountDownLatch(1);
        private final CountDownLatch continueBody = new CountDownLatch(1);
        private final AtomicInteger requests = new AtomicInteger();
        private final HttpServer server;
        private final S3Client client;
        private final S3BlobStorage storage;
        private final BlobObjectId object;

        private ReadFixture(boolean pause) throws IOException {
            byte[] block = new byte[BLOCK_BYTES];
            java.util.Arrays.fill(block, CONTENT);
            var digest = Sha256Digests.sha256();
            for (int index = 0; index < BLOCK_COUNT; index++) digest.update(block);
            object = new BlobObjectId("a".repeat(64), HexFormat.of().formatHex(digest.digest()),
                    (long) BLOCK_BYTES * BLOCK_COUNT);
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    requests.incrementAndGet();
                    assertThat(exchange.getRequestMethod()).isEqualTo("GET");
                    var headers = exchange.getResponseHeaders();
                    headers.set("x-amz-meta-sha256", object.checksum());
                    headers.set("x-amz-meta-content-length", Long.toString(object.size()));
                    headers.set("x-amz-server-side-encryption", "AES256");
                    exchange.sendResponseHeaders(200, object.size());
                    for (int index = 0; index < BLOCK_COUNT; index++) {
                        exchange.getResponseBody().write(block);
                        if (index == 0) {
                            exchange.getResponseBody().flush();
                            prefixSent.countDown();
                            if (pause && !continueBody.await(15, TimeUnit.SECONDS)) {
                                throw new IOException("Fixture body was not released");
                            }
                        }
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }
            });
            server.start();
            client = S3Client.builder().region(Region.US_EAST_1)
                    .endpointOverride(URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                    .httpClientBuilder(Apache5HttpClient.builder()).build();
            storage = new S3BlobStorage(client, settings());
        }

        @Override
        public void close() {
            continueBody.countDown();
            client.close();
            server.stop(0);
        }
    }

    private static S3BlobStorage.Settings settings() {
        return new S3BlobStorage.Settings(
                "governed-files", "us-east-1", null, "pangrova/ai-files",
                new S3BlobStorage.Encryption(ServerSideEncryption.AES256, ""),
                "123456789012", false);
    }

    private static String sha256(Path path) throws Exception {
        return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }

    private static final class FakeS3Client implements S3Client {
        private final Map<String, StoredObject> objects = new ConcurrentHashMap<>();
        private final List<PutObjectRequest> putRequests =
                java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        private ServerSideEncryption reportedEncryption = ServerSideEncryption.AES256;
        private String reportedKmsKey;

        @Override
        public PutObjectResponse putObject(PutObjectRequest request, RequestBody body) {
            putRequests.add(request);
            StoredObject object = new StoredObject(read(body), request.metadata(),
                    request.serverSideEncryption(), request.ssekmsKeyId());
            if (objects.putIfAbsent(request.key(), object) != null) {
                throw S3Exception.builder().statusCode(412)
                        .message("precondition failed").build();
            }
            return PutObjectResponse.builder().build();
        }

        @Override
        public HeadObjectResponse headObject(HeadObjectRequest request) {
            StoredObject object = requireObject(request.key());
            return HeadObjectResponse.builder()
                    .contentLength((long) object.content().length)
                    .metadata(object.metadata())
                    .serverSideEncryption(reportedEncryption)
                    .ssekmsKeyId(reportedKmsKey == null
                            ? object.kmsKeyId() : reportedKmsKey)
                    .build();
        }

        @Override
        public ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest request) {
            StoredObject object = requireObject(request.key());
            GetObjectResponse response = GetObjectResponse.builder()
                    .contentLength((long) object.content().length)
                    .metadata(object.metadata())
                    .serverSideEncryption(reportedEncryption)
                    .ssekmsKeyId(reportedKmsKey == null
                            ? object.kmsKeyId() : reportedKmsKey)
                    .build();
            return new ResponseInputStream<>(
                    response, new ByteArrayInputStream(object.content()));
        }

        @Override
        public String serviceName() {
            return "s3";
        }

        @Override
        public void close() {}

        private StoredObject requireObject(String key) {
            StoredObject object = objects.get(key);
            if (object == null) {
                throw S3Exception.builder().statusCode(404).message("missing").build();
            }
            return object;
        }

        private static byte[] read(RequestBody body) {
            try (var input = body.contentStreamProvider().newStream()) {
                return input.readAllBytes();
            } catch (IOException failure) {
                throw new IllegalStateException("Failed to read request body", failure);
            }
        }
    }

    private record StoredObject(
            byte[] content,
            Map<String, String> metadata,
            ServerSideEncryption encryption,
            String kmsKeyId) {}
}
