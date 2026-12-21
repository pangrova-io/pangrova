package org.pangrova.filesystem.s3.object;

// behaviour: storage.canonical-object-key
// behaviour: storage.reserved-object-write

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.testing.testkit.file.S3UploadWire;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3ExactConditionalCreateTest {
    private static final byte[] OLD = "immutable metadata".getBytes(StandardCharsets.UTF_8);
    private static final String VERSION = "version-one";

    @TempDir java.nio.file.Path directory;

    @Test
    void conditionalCreateReturnsExactVersionAndHistoricalRangeNeverHeadsLatest() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertThat(fixture.accessor.supportsExactConditionalCreate(fixture.location)).isTrue();
            var receipt = fixture.create().orElseThrow();
            assertThat(receipt.immutableVersionId()).isEqualTo(VERSION);
            assertThat(receipt.size()).isEqualTo(OLD.length);
            fixture.mode = Mode.CONFLICT;
            assertThat(fixture.create()).isEmpty();
            var revision = fixture.location.exactRevision(receipt.path(), receipt.immutableVersionId(), receipt.size());
            try (var range = fixture.accessor.openRevisionRange(fixture.location, revision, 2, 5)) {
                assertThat(range.readAllBytes()).isEqualTo(java.util.Arrays.copyOfRange(OLD, 2, 7));
            }
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT *", "HEAD versionId=" + VERSION,
                    "GET versioning", "PUT *", "GET versionId=" + VERSION + " bytes=2-6");
        }
    }

    @Test
    void typedRevisionReadsTheAcknowledgedVersionAndRejectsOtherRoutesBeforeIo() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertThat(fixture.accessor.supportsExactVersionReads()).isTrue();
            var receipt = fixture.accessor.headExactVersion(fixture.location, "schema");
            assertThat(receipt.provider()).isEqualTo(StorageType.S3);
            assertThat(receipt.objectKey()).isEqualTo("root/schema");
            assertThat(receipt.versionId()).isEqualTo(VERSION);
            assertThat(fixture.calls).containsExactly("HEAD null");
            var wrongProvider = new ExactObjectRevision(StorageType.OSS, receipt.scopeSha256(),
                    receipt.objectKey(), receipt.versionId(), receipt.sizeBytes());
            assertThatThrownBy(() -> fixture.accessor.openRevisionRange(fixture.location, wrongProvider, 0, 0))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> fixture.accessor.openRevisionRange(
                    new ObjectLocation(fixture.location.profile(), "root/other"), receipt, 0, 0))
                    .isInstanceOf(PangrovaException.class);
            var alienProfile = new StorageProfile("foreign", StorageType.S3, "bucket", "root",
                    "https://other.example", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            var alien = new ObjectLocation(alienProfile, "root");
            assertThatThrownBy(() -> fixture.accessor.openRevisionRange(alien,
                    alien.exactRevision("schema", VERSION, OLD.length), 0, 0)).isInstanceOf(PangrovaException.class);
            assertThat(fixture.calls).containsExactly("HEAD null");
            var stat = fixture.accessor.statRevision(fixture.location, receipt);
            assertThat(stat.immutableVersionId()).isEqualTo(VERSION);
            assertThat(stat.etag()).isEqualTo("\"etag-one\"");
            assertThat(stat.size()).isEqualTo(OLD.length);
            try (var range = fixture.accessor.openRevisionRange(fixture.location, receipt, 2, 5)) {
                assertThat(range.readAllBytes()).isEqualTo(java.util.Arrays.copyOfRange(OLD, 2, 7));
            }
            assertThat(fixture.calls).containsExactly("HEAD null", "HEAD versionId=" + VERSION,
                    "GET versionId=" + VERSION + " bytes=2-6");
            fixture.mode = Mode.MISMATCHED_HEAD;
            assertThatThrownBy(() -> fixture.accessor.statRevision(fixture.location, receipt))
                    .isInstanceOf(PangrovaException.class);
            fixture.mode = Mode.ZERO_HEAD;
            var empty = fixture.location.exactRevision("schema", VERSION, 0);
            assertThat(fixture.accessor.statRevision(fixture.location, empty).size()).isZero();
            fixture.mode = Mode.FORGED_RANGE_OK;
            assertThatThrownBy(() -> fixture.accessor.openRevisionRange(fixture.location, receipt, 2, 5))
                    .hasMessageContaining("partial content");
            fixture.mode = Mode.RETRYABLE_GET;
            fixture.calls.clear();
            assertThatThrownBy(() -> fixture.accessor.openRevisionRange(fixture.location, receipt, 2, 5))
                    .isInstanceOf(PangrovaException.class);
            assertThat(fixture.calls).containsExactly("GET versionId=" + VERSION + " bytes=2-6");
            fixture.mode = Mode.MUTABLE_HEAD;
            assertThatThrownBy(() -> fixture.accessor.headExactVersion(fixture.location, "schema"))
                    .isInstanceOf(PangrovaException.class);
        }
    }

    @Test
    void borrowedRealSdkClientUsesExplicitScopeAndSameSingleAttemptPolicy() throws Exception {
        try (var fixture = new Fixture(true)) {
            var profile = fixture.location.profile();
            var builder = S3Client.builder().region(Region.US_EAST_1)
                    .endpointOverride(URI.create(profile.endpoint()))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "secret")))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
            ObjectStoreS3ClientPolicy.configure(builder);
            try (var client = builder.build()) {
                var accessor = S3ObjectStoreAccessor.forScopedClient(client, profile);
                var receipt = accessor.headExactVersion(fixture.location, "schema");
                assertThat(accessor.statRevision(fixture.location, receipt).immutableVersionId()).isEqualTo(VERSION);
                fixture.mode = Mode.RETRYABLE_GET;
                fixture.calls.clear();
                assertThatThrownBy(() -> accessor.openRevisionRange(fixture.location, receipt, 2, 5))
                        .isInstanceOf(PangrovaException.class);
                assertThat(fixture.calls).containsExactly("GET versionId=" + VERSION + " bytes=2-6");
            }
        }
    }

    @Test
    void reservedPutRequiresItsScopedAdapterAndSupportedEncryptionPolicy() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertThat(fixture.accessor.supportsReservedPut(fixture.location)).isTrue();
            assertThat(fixture.accessor.requireReservedPutTarget(fixture.location, "op", OLD.length))
                    .isEqualTo(fixture.location.exactTarget("op", OLD.length));
            assertThatThrownBy(() -> fixture.accessor.requireReservedPutTarget(fixture.location, "op",
                    5L * 1024 * 1024 * 1024 + 1)).isInstanceOf(IllegalArgumentException.class);
            for (var options : List.of(Map.of("sse-type", "unsupported"),
                    Map.of("sse-type", "AES256", "sse-kms-key-id", "unexpected-key"))) {
                var profile = new StorageProfile("other", StorageType.S3, "bucket", "root",
                        fixture.location.profile().endpoint(), "us-east-1", Map.of(), options);
                var location = new ObjectLocation(profile, "root");
                var accessor = fixture.provider.accessor(profile);
                assertThat(accessor.supportsExactVersionReads()).isTrue();
                assertThat(accessor.supportsReservedPut(location)).isFalse();
                assertThat(fixture.accessor.supportsReservedPut(location)).isFalse();
                assertThatThrownBy(() -> accessor.requireReservedPutTarget(location, "op", 1))
                        .hasMessageContaining("encryption");
            }
            try (var client = S3Client.builder().region(Region.US_EAST_1)
                    .endpointOverride(URI.create(fixture.location.profile().endpoint()))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "secret")))
                    .build()) {
                assertThat(new S3ObjectStoreAccessor(client).supportsReservedPut(fixture.location)).isFalse();
            }
            assertThat(fixture.calls).isEmpty();
        }
    }

    @Test
    void reservedWritesRetainOriginalReceiptBeforeExactKmsVerification() throws Exception {
        try (var fixture = new Fixture(true)) {
            String kms = "arn:aws:kms:us-east-1:111122223333:key/test-key";
            var profile = new StorageProfile("other", StorageType.S3, "bucket", "root",
                    fixture.location.profile().endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true",
                    "sse-type", "aws:kms", "sse-kms-key-id", kms));
            var location = new ObjectLocation(profile, "root");
            var storage = fixture.provider.accessor(profile);
            assertThat(storage.supportsReservedPut(location)).isTrue();
            var receipt = storage.putReservedRevision(location, "op", new ByteArrayInputStream(OLD),
                    OLD.length, null);
            assertThat(receipt.versionId()).isEqualTo(VERSION);
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT null");
            assertThatThrownBy(() -> storage.statReservedRevision(location, receipt))
                    .hasMessageContaining("encryption");
            fixture.acknowledgeSse = true;
            assertThat(storage.statReservedRevision(location, receipt).immutableVersionId()).isEqualTo(VERSION);
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT null", "HEAD versionId=" + VERSION,
                    "HEAD versionId=" + VERSION);
        }
    }

    @Test
    void reservedWriteValidatesTargetBeforeAnyProviderCall() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertThatThrownBy(() -> fixture.accessor.putReservedRevision(fixture.location, "/legacy",
                    new ByteArrayInputStream(OLD), OLD.length, null)).isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> fixture.accessor.putReservedRevision(fixture.location, "é".repeat(513),
                    new ByteArrayInputStream(OLD), OLD.length, null)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> fixture.accessor.putReservedRevision(fixture.location, "negative",
                    new ByteArrayInputStream(OLD), -1, null)).isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> fixture.accessor.putReservedRevision(fixture.location, "missing-input",
                    null, 1, null)).isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> fixture.accessor.putReservedRevision(fixture.location, "nested/key name",
                    new ByteArrayInputStream(OLD), OLD.length, null)).isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.calls).isEmpty();

            var receipt = fixture.accessor.putReservedRevision(fixture.location, "nested/key-name",
                    new ByteArrayInputStream(OLD), OLD.length, null);
            assertThat(receipt).isEqualTo(fixture.location.exactRevision("nested/key-name", VERSION, OLD.length));
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT null");
        }
    }

    @Test
    void shortReservedWriteDoesNotReturnAnAcknowledgement() throws Exception {
        try (var fixture = new Fixture(true)) {
            var profile = fixture.location.profile();
            var builder = S3Client.builder().region(Region.US_EAST_1)
                    .endpointOverride(URI.create(profile.endpoint()))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "secret")))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
            ObjectStoreS3ClientPolicy.configure(builder);
            // Bound this ordinary short-input regression independently of the production timeouts.
            builder.overrideConfiguration(config -> config.apiCallTimeout(java.time.Duration.ofSeconds(5))
                    .apiCallAttemptTimeout(java.time.Duration.ofSeconds(3)));
            try (var client = builder.build()) {
                var accessor = S3ObjectStoreAccessor.forScopedClient(client, profile);
                assertThatThrownBy(() -> accessor.putReservedRevision(fixture.location, "short",
                        new ByteArrayInputStream(new byte[]{1}), 2, null))
                        .isInstanceOfAny(PangrovaException.class, IllegalStateException.class);
                assertThat(fixture.calls).startsWith("GET versioning");
                assertThat(fixture.calls.stream().filter(call -> call.startsWith("PUT")).count()).isLessThanOrEqualTo(1);
                assertThat(fixture.calls.stream().noneMatch(call -> call.startsWith("HEAD"))).isTrue();
            }
        }
    }

    @Test
    void reservationKeyIsUnconditionalSingleAttemptAndUsesOnlyThisPutsReply() throws Exception {
        try (var fixture = new Fixture(true)) {
            var receipt = fixture.accessor.putReservedRevision(fixture.location, "op1",
                    new ByteArrayInputStream(OLD), OLD.length, null);
            assertThat(receipt).isEqualTo(fixture.location.exactRevision("op1", VERSION, OLD.length));
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT null");
            for (var mode : List.of(Mode.MISSING_VERSION, Mode.AMBIGUOUS, Mode.LOST, Mode.UNVERSIONED)) {
                fixture.calls.clear();
                fixture.mode = mode;
                assertThatThrownBy(() -> fixture.accessor.putReservedRevision(fixture.location, "op-" + mode,
                        new ByteArrayInputStream(OLD), OLD.length, null)).isInstanceOf(PangrovaException.class);
                if (mode == Mode.UNVERSIONED) {
                    assertThat(fixture.calls).containsExactly("GET versioning");
                } else {
                    assertThat(fixture.calls).containsExactly("GET versioning", "PUT null");
                }
            }
        }
    }

    @Test
    void reservedWriteStreamsLargeBorrowedMarkableInput() throws Exception {
        // The same real SDK test is qualified separately under -Xmx64m.
        long size = 96L * 1024 * 1024;
        var source = new RepeatedInput(size + 1);
        try (var fixture = new Fixture(true); var input = noMark(source)) {
            var receipt = fixture.accessor.putReservedRevision(fixture.location, "large", input, size, null);
            assertThat(receipt).isEqualTo(fixture.location.exactRevision("large", VERSION, size));
            assertThat(fixture.uploadBytes).isEqualTo(size);
            var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
            byte[] chunk = new byte[64 * 1024];
            Arrays.fill(chunk, (byte) 42);
            for (long offset = 0; offset < size; offset += chunk.length) digest.update(chunk);
            assertThat(fixture.uploadSha256).isEqualTo(HexFormat.of().formatHex(digest.digest()));
            assertThat(source.closed).isFalse();
            assertThat(input.read()).isEqualTo(42);
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT null");
        }
        assertThat(source.closed).isTrue();
    }

    @Test
    void conditionalWriteBorrowsOneExactWindowWithoutMarkingOrReplay() throws Exception {
        var source = new RepeatedInput(OLD.length + 1);
        try (var fixture = new Fixture(true); var input = noMark(source)) {
            var result = fixture.accessor.createIfAbsent(fixture.location, "schema", input, OLD.length, null);
            assertThat(result.orElseThrow().immutableVersionId()).isEqualTo(VERSION);
            assertThat(fixture.uploadBytes).isEqualTo(OLD.length);
            assertThat(source.closed).isFalse();
            assertThat(input.read()).isEqualTo(42);
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT *", "HEAD versionId=" + VERSION);
        }
        assertThat(source.closed).isTrue();
    }

    @Test
    void exactReservedWriteUsesTheSameNonReplayWindowThroughTls() throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var identity = ca.issue("s3", "localhost", false);
            var server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(ca.root(), identity)));
            try (var fixture = new Fixture(false, server, "https://localhost")) {
                var trust = java.security.KeyStore.getInstance("JKS");
                trust.load(null, null);
                try (var certificate = java.nio.file.Files.newInputStream(ca.root())) {
                    trust.setCertificateEntry("test-ca", java.security.cert.CertificateFactory.getInstance("X.509")
                            .generateCertificate(certificate));
                }
                var managers = javax.net.ssl.TrustManagerFactory.getInstance(
                        javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
                managers.init(trust);
                var profile = fixture.location.profile();
                var builder = S3ClientRoutes.syncBuilder(profile.region(), URI.create(profile.endpoint()), true,
                        StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "secret")));
                ObjectStoreS3ClientPolicy.configure(builder);
                builder.httpClientBuilder(software.amazon.awssdk.http.apache5.Apache5HttpClient.builder()
                        .tlsTrustManagersProvider(managers::getTrustManagers));
                var source = new RepeatedInput(1024 * 1024 + 1);
                try (var client = S3ClientRoutes.openSync(builder, profile); var input = noMark(source)) {
                    var accessor = S3ObjectStoreAccessor.forScopedClient(client, profile);
                    var receipt = accessor.putReservedRevision(fixture.location, "tls-object", input, 1024 * 1024, null);
                    assertThat(receipt.versionId()).isEqualTo(VERSION);
                    assertThat(fixture.uploadBytes).isEqualTo(1024 * 1024);
                    assertThat(fixture.calls).containsExactly("GET versioning", "PUT null");
                    assertThat(source.closed).isFalse();
                    assertThat(input.read()).isEqualTo(42);
                }
            }
        }
    }

    private static BufferedInputStream noMark(InputStream source) {
        return new BufferedInputStream(source, 8192) {
            @Override public synchronized void mark(int readLimit) {
                throw new AssertionError("S3 SDK must not mark caller-owned buffered input");
            }
        };
    }

    private static final class RepeatedInput extends InputStream {
        private long remaining;
        private boolean closed;

        private RepeatedInput(long remaining) { this.remaining = remaining; }
        @Override public int read() {
            if (remaining == 0) return -1;
            remaining--;
            return 42;
        }
        @Override public int read(byte[] bytes, int offset, int length) {
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            int count = (int) Math.min(remaining, length);
            Arrays.fill(bytes, offset, offset + count, (byte) 42);
            remaining -= count;
            return count;
        }
        @Override public void close() { closed = true; }
    }

    @Test
    void ambiguousWriteIsNeverRetriedOrClassifiedAsConflict() throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.mode = Mode.AMBIGUOUS;
            assertThatThrownBy(fixture::create).hasMessageContaining("unacknowledged");
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT *");
            fixture.calls.clear();
            fixture.mode = Mode.LOST;
            assertThatThrownBy(fixture::create).hasMessageContaining("unacknowledged");
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT *");
        }
    }

    @Test
    void listingRejectsForeignKeysAndTruncatedPageWithoutContinuation() throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.mode = Mode.FOREIGN_LIST;
            assertThatThrownBy(() -> fixture.accessor.list(fixture.location, "schema", null, 10))
                    .hasMessageContaining("outside its exact scope");
            fixture.mode = Mode.INVALID_PAGE;
            assertThatThrownBy(() -> fixture.accessor.list(fixture.location, "schema", null, 10))
                    .hasMessageContaining("no continuation token");
            for (Mode mode : List.of(Mode.MISSING_TERMINAL, Mode.REPEATED_CURSOR, Mode.FALSE_TERMINAL)) {
                fixture.mode = mode;
                assertThatThrownBy(() -> fixture.accessor.list(fixture.location, "schema", "page-2", 10))
                        .as("directory sweep must reject %s", mode)
                        .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
            }
        }
    }

    @Test
    void unqualifiedEndpointUnversionedBucketAndMissingAckFailClosed() throws Exception {
        try (var fixture = new Fixture(false)) {
            assertThat(fixture.accessor.supportsExactConditionalCreate(fixture.location)).isFalse();
            assertThatThrownBy(fixture::create).isInstanceOf(UnsupportedOperationException.class);
            assertThat(fixture.calls).isEmpty();
        }
        try (var fixture = new Fixture(true)) {
            fixture.mode = Mode.UNVERSIONED;
            assertThatThrownBy(fixture::create).hasMessageContaining("enabled bucket versioning");
            assertThat(fixture.calls).containsExactly("GET versioning");
            fixture.calls.clear();
            fixture.mode = Mode.MISSING_VERSION;
            assertThatThrownBy(fixture::create).hasMessageContaining("no immutable version");
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT *");
        }
    }

    private enum Mode { SUCCESS, CONFLICT, AMBIGUOUS, LOST, UNVERSIONED, MISSING_VERSION, FOREIGN_LIST,
        INVALID_PAGE, REPEATED_CURSOR, MISSING_TERMINAL, FALSE_TERMINAL, MUTABLE_HEAD, MISMATCHED_HEAD, ZERO_HEAD, RETRYABLE_GET, FORGED_RANGE_OK }

    private static final class Fixture implements AutoCloseable {
        final HttpServer server;
        final S3ObjectStoreAccessorProvider provider;
        final org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor;
        final ObjectLocation location;
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile Mode mode = Mode.SUCCESS;
        volatile boolean acknowledgeSse;
        volatile String storedEncryption;
        volatile String storedKmsKey;
        volatile long uploadBytes;
        volatile String uploadSha256;

        Fixture(boolean qualified) throws IOException {
            this(qualified, HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0), "http://127.0.0.1");
        }

        Fixture(boolean qualified, HttpServer server, String origin) {
            this.server = server;
            server.createContext("/", this::handle);
            server.start();
            String endpoint = origin + ":" + server.getAddress().getPort();
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "secret"));
            provider = new S3ObjectStoreAccessorProvider(credentials, Set.of(),
                    qualified ? Set.of(endpoint) : Set.of());
            var profile = new StorageProfile("fixture", StorageType.S3, "bucket", "root",
                    endpoint, "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            location = new ObjectLocation(profile, "root");
            accessor = provider.accessor(profile);
        }

        java.util.Optional<org.pangrova.filesystem.api.object.FileStat> create() throws IOException {
            return accessor.createIfAbsent(location, "schema", new ByteArrayInputStream(OLD),
                    OLD.length, "application/octet-stream");
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                String method = exchange.getRequestMethod();
                String query = exchange.getRequestURI().getRawQuery();
                if ("versioning".equals(query) || "versioning=".equals(query)) {
                    calls.add("GET versioning");
                    String status = mode == Mode.UNVERSIONED ? "Suspended" : "Enabled";
                    send(exchange, 200, "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                            + "<Status>" + status + "</Status></VersioningConfiguration>");
                } else if (query != null && query.contains("list-type=2")) {
                    String key = mode == Mode.FOREIGN_LIST ? "root/schema-sibling/file" : "root/schema/file";
                    send(exchange, 200, "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                            + switch (mode) {
                                case MISSING_TERMINAL -> "";
                                case INVALID_PAGE -> "<IsTruncated>true</IsTruncated>";
                                case REPEATED_CURSOR, FALSE_TERMINAL -> "<IsTruncated>"
                                        + (mode == Mode.REPEATED_CURSOR) + "</IsTruncated>"
                                        + "<NextContinuationToken>page-2</NextContinuationToken>";
                                default -> "<IsTruncated>false</IsTruncated>";
                            }
                            + "<Contents><Key>" + key + "</Key><Size>1</Size>"
                            + "<LastModified>2024-01-01T00:00:00Z</LastModified><ETag>etag</ETag>"
                            + "</Contents></ListBucketResult>");
                } else if ("PUT".equals(method)) {
                    calls.add("PUT " + exchange.getRequestHeaders().getFirst("If-None-Match"));
                    recordUpload(exchange);
                    storedEncryption = exchange.getRequestHeaders().getFirst("x-amz-server-side-encryption");
                    storedKmsKey = exchange.getRequestHeaders().getFirst("x-amz-server-side-encryption-aws-kms-key-id");
                    if (mode == Mode.CONFLICT) {
                        send(exchange, 412, "<Error><Code>PreconditionFailed</Code></Error>");
                    } else if (mode == Mode.AMBIGUOUS) {
                        send(exchange, 500, "<Error><Code>InternalError</Code></Error>");
                    } else if (mode != Mode.LOST) {
                        if (mode != Mode.MISSING_VERSION) {
                            exchange.getResponseHeaders().set("x-amz-version-id", VERSION);
                        }
                        exchange.getResponseHeaders().set("ETag", "\"etag-one\"");
                        encryptionHeaders(exchange);
                        exchange.sendResponseHeaders(200, -1);
                    }
                } else if ("HEAD".equals(method)) {
                    calls.add("HEAD " + query);
                    metadata(exchange);
                    encryptionHeaders(exchange);
                    if (mode == Mode.MUTABLE_HEAD) exchange.getResponseHeaders().set("x-amz-version-id", "null");
                    if (mode == Mode.MISMATCHED_HEAD) {
                        exchange.getResponseHeaders().set("x-amz-version-id", "other");
                    }
                    if (mode == Mode.ZERO_HEAD) exchange.getResponseHeaders().set("Content-Length", "0");
                    exchange.sendResponseHeaders(200, -1);
                } else if ("GET".equals(method)) {
                    String range = exchange.getRequestHeaders().getFirst("Range");
                    calls.add("GET " + query + " " + range);
                    if (mode == Mode.RETRYABLE_GET) {
                        send(exchange, 503, "<Error><Code>SlowDown</Code></Error>");
                        return;
                    }
                    metadata(exchange);
                    exchange.getResponseHeaders().set("Content-Length", "5");
                    exchange.getResponseHeaders().set("Content-Range", "bytes 2-6/" + OLD.length);
                    exchange.sendResponseHeaders(mode == Mode.FORGED_RANGE_OK ? 200 : 206, 5);
                    exchange.getResponseBody().write(OLD, 2, 5);
                } else {
                    exchange.sendResponseHeaders(405, -1);
                }
            }
        }

        private void encryptionHeaders(HttpExchange exchange) {
            if (!acknowledgeSse || storedEncryption == null) return;
            exchange.getResponseHeaders().set("x-amz-server-side-encryption", storedEncryption);
            if (storedKmsKey != null) {
                exchange.getResponseHeaders().set("x-amz-server-side-encryption-aws-kms-key-id", storedKmsKey);
            }
        }

        private void recordUpload(HttpExchange exchange) throws IOException {
            var recorded = S3UploadWire.read(exchange);
            uploadSha256 = recorded.sha256();
            uploadBytes = recorded.bytes();
        }

        private static void metadata(HttpExchange exchange) {
            var headers = exchange.getResponseHeaders();
            headers.set("x-amz-version-id", VERSION);
            headers.set("ETag", "\"etag-one\"");
            headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
            headers.set("Content-Length", Integer.toString(OLD.length));
        }

        private static void send(HttpExchange exchange, int status, String message) throws IOException {
            byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }

        @Override
        public void close() {
            provider.close();
            server.stop(0);
        }
    }
}
