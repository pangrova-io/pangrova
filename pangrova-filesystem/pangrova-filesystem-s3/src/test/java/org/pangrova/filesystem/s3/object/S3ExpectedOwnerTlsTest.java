package org.pangrova.filesystem.s3.object;

import org.pangrova.testing.testkit.file.S3UploadWire;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.S3Client;

import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/** Real SDK HTTPS requests against isolated temporary object protocol fixtures. */
class S3ExpectedOwnerTlsTest {
    private static final String OWNER = "123456789012";
    private static final String VERSION = "original-version";
    private static final byte[] DATA = "test-object".getBytes(StandardCharsets.UTF_8);
    private static final String ETAG = "\"fixture-etag\"";
    private static final String MODIFIED = "Mon, 01 Jan 2024 00:00:00 GMT";

    @TempDir Path directory;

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
                    org.pangrova.common.file.ExactObjectReclaimEvidence.Observation.AFTER_DELETE_REQUEST);
            assertThat(fixture.calls).containsExactly("VERSIONING", "PUT", "HEAD", "GET", "DELETE", "GET");
            fixture.verifyOwner();
        }
    }

    @Test
    void ordinaryVersionedNamespaceUsesTheSameOwnerIdentity() throws Exception {
        try (var fixture = new Fixture(directory);
                var namespace = S3VersionedObjectNamespace.takeOwnership(fixture.client(), fixture.location)) {
            var digest = Sha256Digests.sha256().digest(DATA);
            assertThat(namespace.create("retired/object", S3ExpectedOwnerTlsTest::input, DATA.length, digest, Map.of()))
                    .isEqualTo(org.pangrova.filesystem.api.object.VersionedObjectNamespace.CreateOutcome.CREATED);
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
        private volatile boolean deleted;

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
            var builder = S3SdkClients.syncBuilder(profile.region(), URI.create(profile.endpoint()), true, credentials);
            ObjectStoreS3ClientPolicy.configure(builder, singleAttempt);
            builder.httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(managers::getTrustManagers));
            return S3SdkClients.openSync(builder, profile);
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
                switch (operation) {
                    case "HEAD" -> {
                        metadata(exchange);
                        exchange.getResponseHeaders().set("Content-Length", Long.toString(DATA.length));
                        exchange.getResponseHeaders().set("x-amz-checksum-sha256",
                                java.util.Base64.getEncoder().encodeToString(Sha256Digests.sha256().digest(DATA)));
                        exchange.sendResponseHeaders(200, -1);
                    }
                    case "RANGE" -> {
                        metadata(exchange);
                        exchange.getResponseHeaders().set("Content-Range", "bytes 1-3/" + DATA.length);
                        exchange.sendResponseHeaders(206, 3);
                        exchange.getResponseBody().write(DATA, 1, 3);
                    }
                    case "GET" -> get(exchange);
                    case "VERSIONING" -> xml(exchange, "<VersioningConfiguration><Status>Enabled</Status>"
                            + "</VersioningConfiguration>");
                    case "PUT", "PART" -> {
                        uploads.add(S3UploadWire.read(exchange));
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
