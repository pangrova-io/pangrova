package org.pangrova.filesystem.s3.object;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.S3Client;

import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.zip.CRC32;
import java.util.zip.CheckedOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual pinned SDK TLS, ordinary original multipart request/ACK and file-backed provider fixture. */
class S3ReservedMultipartTlsTest {
    private static final long FIRST = 8L * 1024 * 1024;
    private static final long TAIL = 37;
    private static final long TOTAL = FIRST + TAIL;
    private static final String OWNER = "123456789012";
    private static final String KMS = "arn:aws:kms:us-east-1:123456789012:key/fixture-key";
    private static final String PATH = "object";
    private static final String KEY = "root/object";
    private static final String UPLOAD = "original-upload";
    private static final String VERSION = "original-version";

    @TempDir Path directory;

    @Test
    void originalMultipartResumesAcrossIndependentClientsAndReadsActualHistoricalBytes() throws Exception {
        try (var fixture = new Fixture(directory)) {
            ReservedMultipartUpload original;
            try (var client = fixture.client()) {
                var store = fixture.store(client);
                assertThat(store.supportsReservedMultipart(fixture.location)).isTrue();
                assertThat(store.requireReservedMultipartTarget(fixture.location, PATH, TOTAL))
                        .isEqualTo(fixture.location.exactTarget(PATH, TOTAL));
                original = store.beginReservedMultipart(fixture.location, PATH, TOTAL, "application/octet-stream");
                assertThat(original.uploadId()).isEqualTo(UPLOAD);
            }
            var restored = new ReservedMultipartUpload(original.target(), original.uploadId());
            UploadedPart first;
            UploadedPart last;
            try (var client = fixture.client(); var data = new PatternInput(FIRST + 1, 4)) {
                first = fixture.store(client).uploadReservedPart(fixture.location, PATH, restored, 1, data, FIRST);
                assertThat(data.read()).isEqualTo(4);
                assertThat(data.closed).isFalse();
                assertThat(data.largestRead).isLessThanOrEqualTo(64 * 1024);
            }
            try (var client = fixture.client(); var data = new PatternInput(TAIL, 7)) {
                last = fixture.store(client).uploadReservedPart(fixture.location, PATH, restored, 2, data, TAIL);
            }
            ExactObjectRevision acknowledgement;
            try (var client = fixture.client()) {
                var store = fixture.store(client);
                acknowledgement = store.completeReservedMultipart(fixture.location, PATH, restored, List.of(last, first));
                assertThat(acknowledgement).isEqualTo(fixture.location.exactRevision(PATH, VERSION, TOTAL));
                assertThat(fixture.calls).containsExactly("versioning", "initiate", "part-1", "part-2", "complete");
            }
            try (var client = fixture.client()) {
                var store = fixture.store(client);
                assertThat(store.statReservedRevision(fixture.location, acknowledgement).size()).isEqualTo(TOTAL);
                try (var range = store.openRevisionRange(fixture.location, acknowledgement, FIRST - 2, 5)) {
                    assertThat(range.readAllBytes()).isEqualTo(new byte[]{4, 4, 7, 7, 7});
                }
                try (var range = store.openRevisionRange(fixture.location, acknowledgement, 0, TOTAL)) {
                    var digest = Sha256Digests.sha256();
                    byte[] buffer = new byte[64 * 1024];
                    for (int count; (count = range.read(buffer)) != -1;) digest.update(buffer, 0, count);
                    assertThat(java.util.HexFormat.of().formatHex(digest.digest())).isEqualTo(expectedSha256());
                }
            }
            assertThat(fixture.calls).containsExactly("versioning", "initiate", "part-1", "part-2", "complete",
                    "head:" + VERSION, "range:" + VERSION, "range:" + VERSION);
            assertThat(fixture.negotiated).containsExactly("CRC32/FULL_OBJECT", "CRC32", "CRC32", "FULL_OBJECT");
            fixture.requireSignedOwner();
        }
    }

    @Test
    void originalCompletionReceiptSurvivesIndependentUnavailableEncryptionMetadata() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var store = fixture.store(client);
            var handle = store.beginReservedMultipart(fixture.location, PATH, TAIL, null);
            var part = store.uploadReservedPart(fixture.location, PATH, handle, 1, new PatternInput(TAIL, 7), TAIL);
            var receipt = store.completeReservedMultipart(fixture.location, PATH, handle, List.of(part));
            fixture.encryptionAvailable = false;
            assertThatThrownBy(() -> store.statReservedRevision(fixture.location, receipt))
                    .hasMessageContaining("encryption policy");
            assertThat(receipt.versionId()).isEqualTo(VERSION);
            fixture.encryptionAvailable = true;
            assertThat(store.statReservedRevision(fixture.location, receipt).immutableVersionId()).isEqualTo(VERSION);
            assertThat(fixture.calls).containsExactly("versioning", "initiate", "part-1", "complete",
                    "head:" + VERSION, "head:" + VERSION);
            fixture.requireSignedOwner();
        }
    }

    @Test
    void absentOriginalVersionIsNotACompletionReceiptAndDoesNotCauseAnotherRequest() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var store = fixture.store(client);
            var handle = store.beginReservedMultipart(fixture.location, PATH, TAIL, null);
            var part = store.uploadReservedPart(fixture.location, PATH, handle, 1, new PatternInput(TAIL, 7), TAIL);
            fixture.acknowledgeVersion = false;
            assertThatThrownBy(() -> store.completeReservedMultipart(fixture.location, PATH, handle, List.of(part)))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("original version ACK");
            assertThat(fixture.calls).containsExactly("versioning", "initiate", "part-1", "complete");
            fixture.requireSignedOwner();
        }
    }

    @Test
    void originalPartRequiresAcknowledgedCrcAndExactManifestAndAbortConfirmsUploadAbsence() throws Exception {
        try (var fixture = new Fixture(directory); var client = fixture.client()) {
            var store = fixture.store(client);
            var handle = store.beginReservedMultipart(fixture.location, PATH, TOTAL, null);
            fixture.acknowledgeChecksum = false;
            assertThatThrownBy(() -> store.uploadReservedPart(fixture.location, PATH, handle, 1,
                    new PatternInput(FIRST, 4), FIRST)).hasMessageContaining("checksum ACK");
            assertThatThrownBy(() -> store.completeReservedMultipart(fixture.location, PATH, handle,
                    List.of(new UploadedPart(1, "ordinary-fixture", FIRST)))).isInstanceOf(PangrovaException.class);
            store.abortMultipart(handle.resolve(fixture.location, PATH));
            assertThat(fixture.calls).containsExactly("versioning", "initiate", "part-1", "abort", "probe");
            assertThat(Files.exists(fixture.object)).isFalse();
            fixture.requireSignedOwner();
        }
    }

    private static String expectedSha256() {
        var digest = Sha256Digests.sha256();
        byte[] buffer = new byte[64 * 1024];
        Arrays.fill(buffer, (byte) 4);
        for (long offset = 0; offset < FIRST; offset += buffer.length) digest.update(buffer);
        Arrays.fill(buffer, 0, (int) TAIL, (byte) 7);
        digest.update(buffer, 0, (int) TAIL);
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static final class PatternInput extends InputStream {
        private long remaining;
        private final int value;
        private boolean closed;
        private int largestRead;

        PatternInput(long size, int value) {
            remaining = size;
            this.value = value;
        }

        @Override public int read() {
            if (remaining == 0) return -1;
            remaining--;
            return value;
        }

        @Override public int read(byte[] bytes, int offset, int length) {
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            largestRead = Math.max(largestRead, length);
            int count = (int) Math.min(remaining, length);
            Arrays.fill(bytes, offset, offset + count, (byte) value);
            remaining -= count;
            return count;
        }

        @Override public void close() { closed = true; }
    }

    private static final class Fixture implements AutoCloseable {
        private final TestTlsAuthority ca;
        private final HttpsServer server;
        private final TrustManagerFactory managers;
        private final ObjectLocation location;
        private final Path storage;
        private final Path object;
        private final Map<Integer, Path> parts = new TreeMap<>();
        private final List<String> calls = new CopyOnWriteArrayList<>();
        private final List<String> owners = new CopyOnWriteArrayList<>();
        private final List<Boolean> signed = new CopyOnWriteArrayList<>();
        private final List<String> negotiated = new CopyOnWriteArrayList<>();
        private volatile boolean acknowledgeChecksum = true;
        private volatile boolean acknowledgeVersion = true;
        private volatile boolean encryptionAvailable = true;

        Fixture(Path directory) throws Exception {
            storage = Files.createTempDirectory(directory, "multipart-data-");
            object = storage.resolve("completed");
            ca = new TestTlsAuthority(directory);
            var identity = ca.issue("reserved-s3", "localhost", false);
            var trust = KeyStore.getInstance("JKS");
            trust.load(null, null);
            try (var cert = Files.newInputStream(ca.root())) {
                trust.setCertificateEntry("test-ca", CertificateFactory.getInstance("X.509").generateCertificate(cert));
            }
            managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(trust);
            server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(ca.root(), identity)));
            server.createContext("/", this::handle);
            server.start();
            var profile = new StorageProfile("reserved", StorageType.S3, "bucket", "root",
                    "https://localhost:" + server.getAddress().getPort(), "us-east-1", Map.of(),
                    Map.of("path-style-access", "true", StorageProfile.EXPECTED_BUCKET_OWNER, OWNER,
                            "sse-type", "aws:kms", "sse-kms-key-id", KMS));
            location = new ObjectLocation(profile, "root");
        }

        S3Client client() {
            var profile = location.profile();
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
            var builder = S3SdkClients.syncBuilder(profile.region(), URI.create(profile.endpoint()), true, credentials);
            ObjectStoreS3ClientPolicy.configure(builder);
            builder.httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(managers::getTrustManagers));
            return S3SdkClients.openSync(builder, profile);
        }

        S3ObjectStoreAccessor store(S3Client client) {
            return S3ObjectStoreAccessor.forScopedClient(client, location.profile());
        }

        void requireSignedOwner() {
            assertThat(owners).hasSize(calls.size()).containsOnly(OWNER);
            assertThat(signed).hasSize(calls.size()).containsOnly(true);
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                var headers = exchange.getRequestHeaders();
                String query = exchange.getRequestURI().getRawQuery();
                owners.add(headers.getFirst("x-amz-expected-bucket-owner"));
                var authorization = headers.getFirst("Authorization");
                signed.add(authorization != null && authorization.contains("SignedHeaders=")
                        && authorization.contains("x-amz-expected-bucket-owner"));
                switch (operation(exchange.getRequestMethod(), query)) {
                    case "versioning" -> {
                        calls.add("versioning");
                        xml(exchange, 200, "<VersioningConfiguration><Status>Enabled</Status>"
                                + "</VersioningConfiguration>");
                    }
                    case "initiate" -> initiate(exchange);
                    case "part" -> part(exchange, query);
                    case "complete" -> complete(exchange);
                    case "head" -> head(exchange, query);
                    case "range" -> range(exchange, query);
                    case "abort" -> {
                        calls.add("abort");
                        exchange.sendResponseHeaders(204, -1);
                    }
                    case "probe" -> {
                        calls.add("probe");
                        xml(exchange, 404, "<Error><Code>NoSuchUpload</Code></Error>");
                    }
                    default -> throw new IOException("Unexpected fixture operation");
                }
            }
        }

        private void initiate(HttpExchange exchange) throws IOException {
            calls.add("initiate");
            var headers = exchange.getRequestHeaders();
            if (!"aws:kms".equals(headers.getFirst("x-amz-server-side-encryption"))
                    || !KMS.equals(headers.getFirst("x-amz-server-side-encryption-aws-kms-key-id"))) {
                throw new IOException("Expected the configured test encryption policy");
            }
            negotiated.add(headers.getFirst("x-amz-checksum-algorithm") + "/"
                    + headers.getFirst("x-amz-checksum-type"));
            xml(exchange, 200, "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>" + KEY + "</Key>"
                    + "<UploadId>" + UPLOAD + "</UploadId></InitiateMultipartUploadResult>");
        }

        private void part(HttpExchange exchange, String query) throws IOException {
            int number = Integer.parseInt(value(query, "partNumber"));
            calls.add("part-" + number);
            negotiated.add(exchange.getRequestHeaders().getFirst("x-amz-sdk-checksum-algorithm"));
            Path data = storage.resolve("part-" + number);
            var checksum = new CRC32();
            try (var output = new CheckedOutputStream(Files.newOutputStream(data), checksum)) {
                S3UploadWire.read(exchange, output);
            }
            parts.put(number, data);
            var headers = exchange.getResponseHeaders();
            headers.set("ETag", "\"part-" + number + "\"");
            if (acknowledgeChecksum) {
                headers.set("x-amz-checksum-crc32", Base64.getEncoder().encodeToString(
                        ByteBuffer.allocate(Integer.BYTES).putInt((int) checksum.getValue()).array()));
            }
            exchange.sendResponseHeaders(200, -1);
        }

        private void complete(HttpExchange exchange) throws IOException {
            calls.add("complete");
            negotiated.add(exchange.getRequestHeaders().getFirst("x-amz-checksum-type"));
            String request = new String(exchange.getRequestBody().readNBytes(16 * 1024), StandardCharsets.UTF_8);
            try (var output = Files.newOutputStream(object)) {
                for (var part : parts.entrySet()) {
                    if (!request.contains("<PartNumber>" + part.getKey() + "</PartNumber>")) {
                        throw new IOException("Expected each originally acknowledged part");
                    }
                    try (var input = Files.newInputStream(part.getValue())) {
                        input.transferTo(output);
                    }
                }
            }
            if (acknowledgeVersion) exchange.getResponseHeaders().set("x-amz-version-id", VERSION);
            xml(exchange, 200, "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>" + KEY
                    + "</Key><ETag>\"complete\"</ETag></CompleteMultipartUploadResult>");
        }

        private void head(HttpExchange exchange, String query) throws IOException {
            calls.add("head:" + value(query, "versionId"));
            metadata(exchange);
            exchange.getResponseHeaders().set("Content-Length", Long.toString(Files.size(object)));
            exchange.sendResponseHeaders(200, -1);
        }

        private void range(HttpExchange exchange, String query) throws IOException {
            calls.add("range:" + value(query, "versionId"));
            metadata(exchange);
            String range = exchange.getRequestHeaders().getFirst("Range").substring("bytes=".length());
            String[] values = range.split("-");
            long offset = Long.parseLong(values[0]);
            long last = Long.parseLong(values[1]);
            long remaining = last - offset + 1;
            exchange.getResponseHeaders().set("Content-Range", "bytes " + range + "/" + Files.size(object));
            exchange.sendResponseHeaders(206, remaining);
            try (var input = Files.newInputStream(object)) {
                input.skipNBytes(offset);
                byte[] buffer = new byte[64 * 1024];
                while (remaining > 0) {
                    int read = input.read(buffer, 0, (int) Math.min(remaining, buffer.length));
                    if (read <= 0) throw new IOException("Incomplete test object");
                    exchange.getResponseBody().write(buffer, 0, read);
                    remaining -= read;
                }
            }
        }

        private void metadata(HttpExchange exchange) {
            var headers = exchange.getResponseHeaders();
            headers.set("x-amz-version-id", VERSION);
            headers.set("ETag", "\"complete\"");
            headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
            if (encryptionAvailable) {
                headers.set("x-amz-server-side-encryption", "aws:kms");
                headers.set("x-amz-server-side-encryption-aws-kms-key-id", KMS);
            }
        }

        private static String operation(String method, String query) {
            return switch (method) {
                case "HEAD" -> "head";
                case "PUT" -> "part";
                case "DELETE" -> "abort";
                case "POST" -> query.startsWith("uploads") ? "initiate" : "complete";
                case "GET" -> getOperation(query);
                default -> "";
            };
        }

        private static String getOperation(String query) {
            if (query.startsWith("versioning")) return "versioning";
            return query.contains("uploadId=") ? "probe" : "range";
        }

        private static String value(String query, String key) {
            return Arrays.stream(query.split("&")).filter(s -> s.startsWith(key + "="))
                    .findFirst().orElseThrow().substring(key.length() + 1);
        }

        private static void xml(HttpExchange exchange, int status, String text) throws IOException {
            byte[] body = text.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
        }

        @Override public void close() throws IOException {
            server.stop(0);
            ca.close();
        }
    }
}
