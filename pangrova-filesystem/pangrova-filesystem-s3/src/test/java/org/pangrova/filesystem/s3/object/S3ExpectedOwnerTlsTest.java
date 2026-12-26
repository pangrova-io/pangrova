package org.pangrova.filesystem.s3.object;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactMetadataObjectTransfer;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.testing.testkit.file.S3UploadWire;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.TrustManagerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK HTTPS requests against isolated temporary object protocol fixtures. */
class S3ExpectedOwnerTlsTest {
    private static final String OWNER = "123456789012";
    private static final String VERSION = "original-version";
    private static final byte[] DATA = "test-object".getBytes(StandardCharsets.UTF_8);
    private static final String ETAG = "\"fixture-etag\"";
    private static final String MODIFIED = "Mon, 01 Jan 2024 00:00:00 GMT";

    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sharedTransferPreservesTheOriginalS3AckAndVersionedReadback(boolean prepared) throws Exception {
        try (var fixture = new Fixture(directory); var writer = fixture.client()) {
            var location = fixture.location;
            var storage = S3ObjectStoreAccessor.forScopedClient(writer, location.profile());
            var intent = ReservedObjectTransfer.preflight(storage, location, "object", DATA.length,
                    Sha256Digests.sha256Hex(DATA));
            assertThat(fixture.calls).isEmpty();
            var transitions = new java.util.ArrayList<String>();
            // Test-only owner oracle; actual provider TLS observes the original version, not latest.
            var reservation = new ReservedObjectTransfer.OriginalReservation() {
                private ExactObjectRevision original;
                @Override public ReservedObjectTransfer.Intent intent() { return intent; }
                @Override public void requireCurrent() {}
                @Override public void start() {
                    assertThat(transitions).isEmpty();
                    transitions.add("START");
                }
                @Override public void acknowledge(ExactObjectRevision revision) {
                    assertThat(fixture.calls).containsExactly("VERSIONING", "PUT");
                    assertThat(transitions).containsExactly("START");
                    original = revision;
                    transitions.add("ACK");
                }
                @Override public ExactObjectRevision acknowledged() { return original; }
                @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String digest) {
                    assertThat(revision).isEqualTo(original);
                    transitions.add("VERIFY");
                    return new ReservedObjectTransfer.Verified(revision, digest);
                }
            };
            ReservedObjectTransfer.Verified verified;
            if (prepared) {
                var spool = Files.write(directory.resolve("prepared-spool.bin"), DATA);
                try (var source = FileChannel.open(spool)) {
                    verified = ReservedObjectTransfer.submitPrepared(storage, location, "object", reservation,
                            source, "application/octet-stream");
                    assertThat(source.isOpen()).isTrue();
                }
            } else {
                verified = ReservedObjectTransfer.submit(storage, location, "object", reservation,
                        input(), "application/octet-stream");
            }
            assertThat(verified).isEqualTo(new ReservedObjectTransfer.Verified(
                    location.exactRevision("object", VERSION, DATA.length), intent.sha256()));
            assertThat(transitions).containsExactly("START", "ACK", "VERIFY");
            try (var recoveredClient = fixture.client()) {
                var recovered = S3ObjectStoreAccessor.forScopedClient(recoveredClient, location.profile());
                assertThat(ReservedObjectTransfer.recoverAcknowledged(recovered, location, "object", reservation))
                        .isEqualTo(verified);
            }
            assertThat(transitions).containsExactly("START", "ACK", "VERIFY", "VERIFY");
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "RANGE", "HEAD", "RANGE");
            assertThat(fixture.uploads).hasSize(1);
            fixture.verifyOwner();
        }
    }

    @Test
    void sharedMetadataTransferJoinsEachRealS3OwnerAndKeepsOneOriginal() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var location = fixture.location;
            String uri = "s3://bucket/root/object";
            var owners = new AtomicInteger();
            var closed = new AtomicInteger();
            var transfer = new ExactMetadataObjectTransfer("s3://bucket/root/", location, () -> {
                var client = fixture.client();
                owners.incrementAndGet();
                return new ObjectStoreAccessorProvider() {
                    @Override public StorageType storageType() { return StorageType.S3; }
                    @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
                        assertThat(profile).isEqualTo(location.profile());
                        return S3ObjectStoreAccessor.forScopedClient(client, profile);
                    }
                    @Override public void close() {
                        client.close();
                        closed.incrementAndGet();
                    }
                };
            });
            var intent = new ReservedObjectTransfer.Intent(location.exactTarget("object", DATA.length),
                    Sha256Digests.sha256Hex(DATA));
            transfer.requireTarget(uri, intent.target());
            assertThat(owners).hasValue(0);
            var transitions = new ArrayList<String>();
            var original = new ReservedObjectTransfer.OriginalReservation() {
                private ExactObjectRevision receipt;
                @Override public ReservedObjectTransfer.Intent intent() { return intent; }
                @Override public void requireCurrent() {}
                @Override public void start() { transitions.add("START"); }
                @Override public void acknowledge(ExactObjectRevision revision) {
                    assertThat(fixture.calls).containsExactly("VERSIONING", "PUT");
                    transitions.add("ACK");
                    receipt = revision;
                }
                @Override public ExactObjectRevision acknowledged() { return receipt; }
                @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String digest) {
                    assertThat(revision).isEqualTo(receipt);
                    transitions.add("VERIFY");
                    return new ReservedObjectTransfer.Verified(revision, digest);
                }
            };
            var verified = transfer.submit(uri, DATA, original);
            assertThat(verified.revision()).isEqualTo(location.exactRevision("object", VERSION, DATA.length));
            assertThat(closed).hasValue(1);
            assertThat(transfer.recoverAcknowledged(uri, original)).isEqualTo(verified);
            assertThat(closed).hasValue(2);
            assertThat(transfer.read(uri, verified.revision(), verified.sha256(), DATA.length, () -> {}))
                    .isEqualTo(DATA);
            assertThat(owners).hasValue(3);
            assertThat(closed).hasValue(3);
            assertThat(transitions).containsExactly("START", "ACK", "VERIFY", "VERIFY");
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "RANGE",
                    "HEAD", "RANGE", "HEAD", "RANGE");
            assertThat(fixture.uploads).hasSize(1);
            fixture.verifyOwner();
        }
    }

    @Test
    void boundedVerifiedMetadataReadsTheOriginalS3OwnerReceipt() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var location = fixture.location;
            var storage = S3ObjectStoreAccessor.forScopedClient(client, location.profile());
            var original = storage.putReservedRevision(location, "object", input(), DATA.length,
                    "application/octet-stream");
            assertThat(original).isEqualTo(location.exactRevision("object", VERSION, DATA.length));
            assertThat(ExactObjectRangeTransfer.readVerified(storage, location, original,
                    Sha256Digests.sha256Hex(DATA), DATA.length, () -> {})).isEqualTo(DATA);
            var target = ByteBuffer.allocateDirect(6).position(2).limit(4);
            int candidate = ExactObjectRangeTransfer.copy(storage, location, original, 1, 2, target, () -> {});
            assertThat(candidate).isEqualTo(4);
            assertThat(target.position()).isEqualTo(2);
            assertThat(target.get(2)).isEqualTo(DATA[1]);
            assertThat(target.get(3)).isEqualTo(DATA[2]);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "RANGE", "RANGE");
            assertThat(fixture.uploads).hasSize(1);
            fixture.verifyOwner();
        }
    }

    @Test
    void boundedReservationKeepsOneVersioningPutAckAndNeverReplaysUnknown() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var location = fixture.location;
            var storage = S3ObjectStoreAccessor.forScopedClient(client, location.profile());
            var setup = java.time.Duration.ofSeconds(5);
            var original = storage.putReservedRevision(location, "object", input(), DATA.length, null, setup);
            assertThat(storage.statReservedRevision(location, original, setup).size()).isEqualTo(DATA.length);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD");
            fixture.calls.clear();

            try (var block = fixture.block("VERSIONING")) {
                long start = System.nanoTime();
                assertThatThrownBy(() -> storage.putReservedRevision(location, "attempt2", input(), DATA.length,
                        null, java.time.Duration.ofMillis(500))).isInstanceOf(RuntimeException.class);
                assertThat(block.entered.getCount()).isZero();
                assertThat(java.time.Duration.ofNanos(System.nanoTime() - start)).isLessThan(setup);
                assertThat(fixture.calls).containsExactly("VERSIONING");
            }
            fixture.calls.clear();
            try (var block = fixture.block("PUT")) {
                assertThatThrownBy(() -> storage.putReservedRevision(location, "attempt3", input(), DATA.length,
                        null, java.time.Duration.ofSeconds(1))).isInstanceOf(RuntimeException.class);
                assertThat(block.entered.getCount()).isZero();
                assertThat(fixture.calls).containsExactly("VERSIONING", "PUT");
                assertThat(fixture.uploads).hasSize(2);
            }
            fixture.calls.clear();
            try (var block = fixture.block("HEAD")) {
                assertThatThrownBy(() -> storage.statReservedRevision(location, original,
                        java.time.Duration.ofMillis(500))).isInstanceOf(RuntimeException.class);
                assertThat(block.entered.getCount()).isZero();
                assertThat(fixture.calls).containsExactly("HEAD");
            }
            assertThat(storage.statReservedRevision(location, original, setup).size()).isEqualTo(DATA.length);
        }
    }

    @Test
    void boundedAcknowledgedMetadataReadPrechargesAndNeverReentersPut() throws Exception {
        var cancellation = new java.util.concurrent.ScheduledThreadPoolExecutor(1);
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var location = fixture.location;
            var storage = S3ObjectStoreAccessor.forScopedClient(client, location.profile());
            var budget = java.time.Duration.ofSeconds(5);
            var target = location.exactTarget("object", DATA.length);
            assertThatThrownBy(() -> org.pangrova.filesystem.api.object.ReservedObjectTransfer.putOriginal(
                    storage, location, "object", target, input(), null, java.time.Duration.ZERO))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.calls).isEmpty();
            var original = org.pangrova.filesystem.api.object.ReservedObjectTransfer.putOriginal(
                    storage, location, "object", target, input(), null, budget);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT");
            var charged = new java.util.concurrent.atomic.AtomicLong();
            String sha = Sha256Digests.sha256Hex(DATA);
            assertThat(ExactObjectRangeTransfer.readVerifiedReserved(storage, location, original, sha,
                    DATA.length, charged::addAndGet, () -> budget, cancellation, () -> {})).isEqualTo(DATA);
            assertThat(charged.get()).isEqualTo(DATA.length);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "RANGE");
            assertThatThrownBy(() -> ExactObjectRangeTransfer.readVerifiedReserved(storage, location, original,
                    sha, DATA.length, ignored -> { throw new IllegalStateException("budget denied"); },
                    () -> budget, cancellation, () -> {})).isInstanceOf(IllegalStateException.class);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "RANGE");
            assertThatThrownBy(() -> ExactObjectRangeTransfer.readVerifiedReserved(storage, location, original,
                    Sha256Digests.sha256Hex(new byte[]{1}), DATA.length, charged::addAndGet,
                    () -> budget, cancellation, () -> {})).isInstanceOf(IOException.class);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "RANGE", "HEAD", "RANGE");
            assertThat(fixture.uploads).hasSize(1);
            fixture.verifyOwner();
        } finally {
            cancellation.shutdownNow();
        }
    }

    @Test
    void normalObjectOperationsPreserveTheDeclaredBucketOwner() throws Exception {
        try (var fixture = new Fixture(directory);
                var client = fixture.client()) {
            var location = fixture.location;
            var storage = S3ObjectStoreAccessor.forScopedClient(client, location.profile());

            var stat = storage.head(location, "object");
            assertThat(stat.immutableVersionId()).isEqualTo(VERSION);
            var original = storage.headExactVersion(location, "object");
            assertThat(storage.statRevision(location, original).size()).isEqualTo(DATA.length);
            try (var bytes = storage.openRevisionRange(location, original, 1, 3)) {
                assertThat(bytes.readAllBytes()).isEqualTo(Arrays.copyOfRange(DATA, 1, 4));
            }
            try (var bytes = storage.openRange(location, "object", 1, 3, VERSION)) {
                assertThat(bytes.readAllBytes()).isEqualTo(Arrays.copyOfRange(DATA, 1, 4));
            }
            var put = storage.put(location, "object", input(), DATA.length, "application/octet-stream");
            assertThat(put.immutableVersionId()).isEqualTo(VERSION);
            var reserved = storage.putReservedRevision(location, "object", input(), DATA.length, null);
            assertThat(reserved.versionId()).isEqualTo(VERSION);
            assertThat(storage.statReservedRevision(location, reserved).size()).isEqualTo(DATA.length);

            var upload = storage.beginMultipart(location, "object", null);
            var part = storage.uploadPart(upload, 1, input(), DATA.length);
            assertThat(storage.completeMultipart(upload, List.of(part)).size()).isEqualTo(DATA.length);
            storage.abortMultipart(storage.beginMultipart(location, "object", null));
            assertThat(storage.list(location, "", null, 10).files()).hasSize(1);
            // This is ordinary deletion of a synthetic object within the ephemeral fixture, not a cloud action.
            storage.delete(location, "object", VERSION);

            assertThat(fixture.calls).containsExactly("HEAD", "HEAD", "HEAD", "RANGE", "HEAD", "RANGE",
                    "PUT", "HEAD", "VERSIONING", "PUT", "HEAD", "BEGIN", "PART", "COMPLETE", "HEAD", "BEGIN",
                    "ABORT", "ABORT_PROBE", "LIST", "HEAD", "DELETE");
            assertThat(fixture.uploads).containsOnly(new S3UploadWire.Recorded(DATA.length,
                    Sha256Digests.sha256Hex(DATA)));
            fixture.verifyOwner();
        }
    }

    @Test
    void originalConditionalReceiptAndExistingExactReclaimKeepTheOwner() throws Exception {
        try (var fixture = new Fixture(directory);
                var client = fixture.client();
                var conditional = fixture.client(true)) {
            var location = fixture.location;
            var storage = new S3ObjectStoreAccessor(client, null, Set.of(), () -> conditional,
                    Set.of(location.profile().endpoint()), location.profile());
            var committed = storage.createIfAbsent(location, "object", input(), DATA.length, null).orElseThrow();
            var receipt = location.exactRevision("object", committed.immutableVersionId(), committed.size());
            var result = storage.reclaimRevisionWithEvidence(location, receipt, Sha256Digests.sha256Hex(DATA));
            assertThat(result.revision()).isEqualTo(receipt);
            assertThat(result.observation()).isEqualTo(
                    org.pangrova.common.enums.ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "GET", "DELETE", "GET");
            fixture.verifyOwner();
        }
    }

    @Test
    void missingVersionHeaderCannotProveAnImmutableVersionOrAReplacedNullSlot() throws Exception {
        try (var fixture = new Fixture(directory);
                var namespace = S3VersionedObjectNamespace.takeOwnership(fixture.client(), fixture.location)) {
            var original = namespace.firstPage("retired/", 10).versions().get(0);
            var slot = new org.pangrova.filesystem.api.object.VersionedObjectNamespace.Version(
                    original.scopeSha256(), original.key(), "null", false);
            fixture.omitHeadVersion = true;
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> namespace.metadata(original))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("different object version");
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> namespace.metadata(slot))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("different object version");
            assertThat(fixture.versionQueries).containsExactly("versionId=" + VERSION, "versionId=null");
            assertThat(fixture.calls).containsExactly("VERSIONS", "HEAD", "HEAD", "VERSIONS");
            fixture.verifyOwner();
        }
    }

    @Test
    void ordinaryVersionedNamespaceUsesTheSameOwnerIdentity() throws Exception {
        try (var fixture = new Fixture(directory);
                var namespace = S3VersionedObjectNamespace.takeOwnership(fixture.client(), fixture.location)) {
            var digest = Sha256Digests.sha256().digest(DATA);
            assertThat(namespace.create("retired/object", S3ExpectedOwnerTlsTest::input, DATA.length, digest, Map.of()))
                    .isEqualTo(org.pangrova.filesystem.api.object.enums.ObjectNamespaceCreateOutcome.CREATED);
            assertThat(namespace.matches("retired/object", DATA.length, digest)).isTrue();
            try (var bytes = namespace.open("retired/object", DATA.length)) {
                assertThat(bytes.readAllBytes()).isEqualTo(DATA);
            }
            var page = namespace.firstPage("retired/", 10);
            assertThat(page.versions()).hasSize(1);
            assertThat(namespace.metadata(page.versions().get(0))).isPresent();
            namespace.deleteRetiredVersions("retired/", page.versions());
            assertThat(fixture.calls).containsExactly("PUT", "HEAD", "GET", "VERSIONS", "HEAD", "BULK_DELETE");
            fixture.verifyOwner();
        }
    }

    private static ByteArrayInputStream input() {
        return new ByteArrayInputStream(DATA);
    }

    private static final class Fixture implements AutoCloseable {
        private final TestTlsAuthority ca;
        private final HttpsServer server;
        private final ObjectLocation location;
        private final TrustManagerFactory managers;
        private final List<String> calls = new CopyOnWriteArrayList<>();
        private final List<String> owners = new CopyOnWriteArrayList<>();
        private final List<Boolean> signedOwners = new CopyOnWriteArrayList<>();
        private final List<S3UploadWire.Recorded> uploads = new CopyOnWriteArrayList<>();
        private final List<String> versionQueries = new CopyOnWriteArrayList<>();
        private volatile boolean omitHeadVersion;
        private volatile boolean deleted;
        private volatile Block deadlineBlock;

        Block block(String operation) {
            var value = new Block(operation);
            deadlineBlock = value;
            return value;
        }

        private final class Block implements AutoCloseable {
            final String operation;
            final java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);

            private Block(String operation) { this.operation = operation; }

            @Override public void close() {
                deadlineBlock = null;
                release.countDown();
            }
        }

        private void awaitBlock(String operation) throws IOException {
            var block = deadlineBlock;
            if (block == null || !operation.equals(block.operation)) return;
            block.entered.countDown();
            try {
                if (!block.release.await(6, java.util.concurrent.TimeUnit.SECONDS)) {
                    throw new IOException("Fixture request not released");
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException(failure);
            }
        }

        Fixture(Path directory) throws Exception {
            ca = new TestTlsAuthority(directory);
            var identity = ca.issue("s3-owner", "localhost", false);
            var trust = KeyStore.getInstance("JKS");
            trust.load(null, null);
            try (var certificate = Files.newInputStream(ca.root())) {
                trust.setCertificateEntry("test-ca", CertificateFactory.getInstance("X.509")
                        .generateCertificate(certificate));
            }
            managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(trust);
            server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(ca.root(), identity)));
            server.createContext("/", this::handle);
            server.start();
            var profile = new StorageProfile("owner-fixture", StorageType.S3, "bucket", "root",
                    "https://localhost:" + server.getAddress().getPort(), "us-east-1",
                    Map.of(), Map.of("path-style-access", "true", StorageProfile.EXPECTED_BUCKET_OWNER, OWNER));
            location = new ObjectLocation(profile, "root");
        }

        S3Client client() {
            return client(false);
        }

        S3Client client(boolean singleAttempt) {
            var profile = location.profile();
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "secret"));
            var builder = S3ClientRoutes.syncBuilder(profile.region(), URI.create(profile.endpoint()), true, credentials);
            ObjectStoreS3ClientPolicy.configure(builder, singleAttempt);
            builder.httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(managers::getTrustManagers));
            return S3ClientRoutes.openSync(builder, profile);
        }

        void verifyOwner() {
            assertThat(owners).hasSize(calls.size()).containsOnly(OWNER);
            assertThat(signedOwners).hasSize(calls.size()).containsOnly(true);
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                String operation = operation(exchange);
                calls.add(operation);
                owners.add(exchange.getRequestHeaders().getFirst("x-amz-expected-bucket-owner"));
                String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                signedOwners.add(authorization != null && authorization.contains("SignedHeaders=")
                        && authorization.contains("x-amz-expected-bucket-owner"));
                if (!"PUT".equals(operation)) awaitBlock(operation);
                switch (operation) {
                    case "HEAD" -> {
                        metadata(exchange);
                        if (omitHeadVersion) {
                            versionQueries.add(exchange.getRequestURI().getRawQuery());
                            exchange.getResponseHeaders().remove("x-amz-version-id");
                        }
                        exchange.getResponseHeaders().set("Content-Length", Long.toString(DATA.length));
                        exchange.getResponseHeaders().set("x-amz-checksum-sha256",
                                java.util.Base64.getEncoder().encodeToString(Sha256Digests.sha256().digest(DATA)));
                        exchange.sendResponseHeaders(200, -1);
                    }
                    case "RANGE" -> range(exchange);
                    case "GET" -> get(exchange);
                    case "VERSIONING" -> xml(exchange, "<VersioningConfiguration><Status>Enabled</Status>"
                            + "</VersioningConfiguration>");
                    case "PUT", "PART" -> {
                        uploads.add(S3UploadWire.read(exchange));
                        awaitBlock(operation);
                        metadata(exchange);
                        exchange.sendResponseHeaders(200, -1);
                    }
                    case "BEGIN" -> xml(exchange, "<InitiateMultipartUploadResult><Bucket>bucket</Bucket>"
                            + "<Key>root/object</Key><UploadId>upload</UploadId></InitiateMultipartUploadResult>");
                    case "COMPLETE" -> {
                        exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
                        metadata(exchange);
                        xml(exchange, "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>root/object</Key>"
                                + "<ETag>" + ETAG + "</ETag></CompleteMultipartUploadResult>");
                    }
                    case "ABORT" -> exchange.sendResponseHeaders(204, -1);
                    case "ABORT_PROBE" -> xml(exchange, 404, "<Error><Code>NoSuchUpload</Code></Error>");
                    case "DELETE" -> {
                        deleted = true;
                        metadata(exchange);
                        exchange.sendResponseHeaders(204, -1);
                    }
                    case "LIST" -> xml(exchange, "<ListBucketResult><IsTruncated>false</IsTruncated><Contents>"
                            + "<Key>root/object</Key><LastModified>2024-01-01T00:00:00Z</LastModified><ETag>" + ETAG
                            + "</ETag><Size>" + DATA.length + "</Size></Contents></ListBucketResult>");
                    case "VERSIONS" -> xml(exchange, "<ListVersionsResult><IsTruncated>false</IsTruncated>"
                            + "<Version><Key>root/retired/object</Key><VersionId>" + VERSION + "</VersionId>"
                            + "<IsLatest>true</IsLatest><LastModified>2024-01-01T00:00:00Z</LastModified>"
                            + "<ETag>" + ETAG + "</ETag><Size>" + DATA.length + "</Size></Version></ListVersionsResult>");
                    case "BULK_DELETE" -> {
                        exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
                        xml(exchange, "<DeleteResult/>");
                    }
                    default -> throw new IOException("Unexpected object operation");
                }
            }
        }

        private static void range(HttpExchange exchange) throws IOException {
            String requested = exchange.getRequestHeaders().getFirst("Range");
            if (!contains(exchange.getRequestURI().getRawQuery(), "versionId=" + VERSION)
                    || requested == null || !requested.startsWith("bytes=")) {
                throw new IOException("Fixture range requires its exact original object version");
            }
            String[] interval = requested.substring("bytes=".length()).split("-");
            if (interval.length != 2) throw new IOException("Invalid fixture range");
            int first = Integer.parseInt(interval[0]);
            int last = Integer.parseInt(interval[1]);
            if (first < 0 || last < first || last >= DATA.length) {
                throw new IOException("Fixture range is outside its original data");
            }
            int count = last - first + 1;
            metadata(exchange);
            exchange.getResponseHeaders().set("Content-Range", "bytes " + first + "-" + last + "/" + DATA.length);
            exchange.sendResponseHeaders(206, count);
            exchange.getResponseBody().write(DATA, first, count);
        }

        private void get(HttpExchange exchange) throws IOException {
            if (deleted) {
                xml(exchange, 404, "<Error><Code>NoSuchVersion</Code></Error>");
                return;
            }
            metadata(exchange);
            exchange.sendResponseHeaders(200, DATA.length);
            exchange.getResponseBody().write(DATA);
        }

        private static String operation(HttpExchange exchange) {
            String query = exchange.getRequestURI().getRawQuery();
            String method = exchange.getRequestMethod();
            return switch (method) {
                case "HEAD" -> "HEAD";
                case "PUT" -> contains(query, "partNumber=") ? "PART" : "PUT";
                case "DELETE" -> contains(query, "uploadId=") ? "ABORT" : "DELETE";
                case "POST" -> postOperation(query);
                case "GET" -> getOperation(query, exchange.getRequestHeaders().containsKey("Range"));
                default -> throw new IllegalArgumentException("Unexpected object protocol method");
            };
        }

        private static String postOperation(String query) {
            if (contains(query, "uploads")) return "BEGIN";
            return contains(query, "delete") ? "BULK_DELETE" : "COMPLETE";
        }

        private static String getOperation(String query, boolean range) {
            if (contains(query, "versioning")) return "VERSIONING";
            if (contains(query, "list-type=")) return "LIST";
            if (contains(query, "versions")) return "VERSIONS";
            if (contains(query, "uploadId=")) return "ABORT_PROBE";
            return range ? "RANGE" : "GET";
        }

        private static boolean contains(String query, String token) {
            return query != null && query.contains(token);
        }

        private static void metadata(HttpExchange exchange) {
            exchange.getResponseHeaders().set("ETag", ETAG);
            exchange.getResponseHeaders().set("Last-Modified", MODIFIED);
            exchange.getResponseHeaders().set("x-amz-version-id", VERSION);
        }

        private static void xml(HttpExchange exchange, String message) throws IOException {
            xml(exchange, 200, message);
        }

        private static void xml(HttpExchange exchange, int status, String message) throws IOException {
            byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }

        @Override
        public void close() throws IOException {
            server.stop(0);
            ca.close();
        }
    }
}
