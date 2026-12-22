package org.pangrova.filesystem.s3.object;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.testing.testkit.file.S3UploadWire;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.services.s3.S3Client;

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
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual pinned SDK multipart transport; no claim of remote cloud or durable publication authority. */
class S3MultipartTransferHttpTest {
    private static final String VERSION = "original-version";
    private static final String UPLOAD_ID = "original-upload";
    private static final String ETAG = "\"etag-multipart\"";
    private static final String PART = "\"part-etag\"";
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private S3Client client;
    private S3ObjectStoreAccessor storage;
    private ObjectLocation location;
    private volatile String rejectedOperation = "";
    private volatile String reportedVersion = VERSION;
    private volatile String headVersion = VERSION;
    private volatile long headSize = 4;
    private volatile S3UploadWire.Recorded uploaded;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        var profile = new StorageProfile("multipart", StorageType.S3, "bucket", "root", endpoint, "us-east-1",
                Map.of(), Map.of("path-style-access", "true"));
        var builder = S3ClientRoutes.syncBuilder(profile.region(), URI.create(endpoint), true,
                StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "secret")));
        ObjectStoreS3ClientPolicy.configure(builder);
        builder.overrideConfiguration(config -> config.retryStrategy(
                software.amazon.awssdk.retries.StandardRetryStrategy.builder().maxAttempts(3).build()));
        client = S3ClientRoutes.openSync(builder, profile);
        storage = S3ObjectStoreAccessor.forScopedClient(client, profile);
        location = new ObjectLocation(profile, "root");
    }

    @AfterEach
    void close() {
        try {
            if (client != null) client.close();
        } finally {
            if (server != null) server.stop(0);
        }
    }

    @Test
    void largePartStreamsOneExactBorrowedWindowAndCompletionUsesItsOriginalVersion() throws Exception {
        long size = 96L * 1024 * 1024;
        headSize = size;
        var upload = storage.beginMultipart(location, "object", null);
        assertThat(upload.uploadId()).isEqualTo(UPLOAD_ID);
        var source = new RepeatedInput(size + 1);
        try (var input = new BufferedInputStream(source, 8192) {
            @Override public synchronized void mark(int readLimit) {
                throw new AssertionError("S3 multipart must not mark the borrowed stream");
            }
        }) {
            var part = storage.uploadPart(upload, 1, input, size);
            assertThat(part).isEqualTo(new UploadedPart(1, PART, size));
            assertThat(source.closed).isFalse();
            assertThat(input.read()).isEqualTo(42);
            var completed = storage.completeMultipart(upload, List.of(part));
            assertThat(completed.immutableVersionId()).isEqualTo(VERSION);
            assertThat(completed.size()).isEqualTo(size);
        }
        assertThat(source.closed).isTrue();
        assertThat(uploaded.bytes()).isEqualTo(size);
        byte[] block = new byte[64 * 1024];
        Arrays.fill(block, (byte) 42);
        var digest = Sha256Digests.sha256();
        for (long offset = 0; offset < size; offset += block.length) digest.update(block);
        assertThat(uploaded.sha256()).isEqualTo(HexFormat.of().formatHex(digest.digest()));
        assertThat(calls).containsExactly("begin", "part", "complete", "head:" + VERSION);
    }

    @Test
    void ordinarySinglePutStreamsOneExactBorrowedWindowAndReturnsTheOriginalVersion() throws Exception {
        long size = 96L * 1024 * 1024 + 137;
        headSize = size;
        var source = new RepeatedInput(size + 1);
        try (var input = new BufferedInputStream(source, 8192) {
            @Override public synchronized void mark(int readLimit) {
                throw new AssertionError("S3 single PUT must not mark or replay the borrowed stream");
            }
        }) {
            var receipt = storage.put(location, "object", input, size, "application/octet-stream");
            assertThat(receipt.immutableVersionId()).isEqualTo(VERSION);
            assertThat(receipt.size()).isEqualTo(size);
            assertThat(source.closed).isFalse();
            assertThat(input.read()).isEqualTo(42);
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(source.closed).isTrue();
        assertThat(source.maximumRead).isLessThanOrEqualTo(64 * 1024);
        assertThat(uploaded.bytes()).isEqualTo(size);
        byte[] block = new byte[64 * 1024];
        Arrays.fill(block, (byte) 42);
        var digest = Sha256Digests.sha256();
        for (long offset = 0; offset < size; offset += block.length) {
            digest.update(block, 0, (int) Math.min(block.length, size - offset));
        }
        assertThat(uploaded.sha256()).isEqualTo(HexFormat.of().formatHex(digest.digest()));
        assertThat(calls).containsExactly("put", "head:" + VERSION);
    }

    @Test
    void eachMultipartOperationHasOnlyOneProviderAttemptOnOrdinaryServiceFailure() {
        var upload = new MultipartUpload(UPLOAD_ID, location, "object");
        var part = new UploadedPart(1, PART, 4);
        rejectedOperation = "begin";
        assertThatThrownBy(() -> storage.beginMultipart(location, "object", null))
                .isInstanceOf(PangrovaException.class);
        rejectedOperation = "part";
        assertThatThrownBy(() -> storage.uploadPart(upload, 1, new ByteArrayInputStream(new byte[4]), 4))
                .isInstanceOf(PangrovaException.class);
        rejectedOperation = "complete";
        assertThatThrownBy(() -> storage.completeMultipart(upload, List.of(part)))
                .isInstanceOf(PangrovaException.class);
        rejectedOperation = "abort";
        assertThatThrownBy(() -> storage.abortMultipart(new MultipartUpload("abort-upload", location, "abort")))
                .isInstanceOf(PangrovaException.class);
        assertThat(calls).containsExactly("begin", "part", "complete", "abort", "abort-probe");
    }

    @Test
    void invalidPartCohortNeverCompletesAndWrongConfirmedLengthIsUnacknowledged() {
        var upload = new MultipartUpload(UPLOAD_ID, location, "object");
        assertThatThrownBy(() -> storage.completeMultipart(upload, List.of(new UploadedPart(2, PART, 4))))
                .isInstanceOfSatisfying(PangrovaException.class,
                        failure -> assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID));
        assertThat(calls).isEmpty();
        headSize = 3;
        assertThatThrownBy(() -> storage.completeMultipart(upload, List.of(new UploadedPart(1, PART, 4))))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("committed");
        assertThat(calls).containsExactly("complete", "head:" + VERSION);
    }

    @Test
    void missingOriginalVersionDoesNotBecomeTheCurrentImmutableVersionAndLegacyStillWorks() {
        var upload = new MultipartUpload(UPLOAD_ID, location, "object");
        var parts = List.of(new UploadedPart(1, PART, 4));
        reportedVersion = null;
        assertThatThrownBy(() -> storage.completeMultipart(upload, parts))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("committed");
        assertThat(calls).containsExactly("complete", "head:null");
        headVersion = "null";
        // A distinct legacy transfer, not a resubmission of the earlier unknown completion.
        var legacy = storage.completeMultipart(new MultipartUpload("legacy-upload", location, "legacy"), parts);
        assertThat(legacy.immutableVersionId()).isNull();
        assertThat(legacy.providerVersion()).isEqualTo(ETAG);
        assertThat(legacy.size()).isEqualTo(4);
    }

    @Test
    void successfulAbortDoesNotReadOrPublishCurrentObject() {
        storage.abortMultipart(new MultipartUpload(UPLOAD_ID, location, "object"));
        assertThat(calls).containsExactly("abort", "abort-probe");
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String query = exchange.getRequestURI().getRawQuery();
            String operation = operation(exchange.getRequestMethod(), query);
            if ("head".equals(operation)) {
                calls.add("head:" + (query == null ? "null" : query.substring("versionId=".length())));
                head(exchange);
                return;
            }
            calls.add(operation);
            if ("part".equals(operation) || "put".equals(operation)) uploaded = S3UploadWire.read(exchange);
            else exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
            if (operation.equals(rejectedOperation)) {
                xml(exchange, 503, "<Error><Code>SlowDown</Code></Error>");
                return;
            }
            switch (operation) {
                case "begin" -> xml(exchange, 200, "<InitiateMultipartUploadResult><Bucket>bucket</Bucket>"
                        + "<Key>root/object</Key><UploadId>" + UPLOAD_ID + "</UploadId></InitiateMultipartUploadResult>");
                case "put" -> {
                    exchange.getResponseHeaders().set("x-amz-version-id", VERSION);
                    exchange.getResponseHeaders().set("ETag", ETAG);
                    exchange.sendResponseHeaders(200, -1);
                }
                case "part" -> {
                    exchange.getResponseHeaders().set("ETag", PART);
                    exchange.sendResponseHeaders(200, -1);
                }
                case "complete" -> {
                    if (reportedVersion != null) exchange.getResponseHeaders().set("x-amz-version-id", reportedVersion);
                    xml(exchange, 200, "<CompleteMultipartUploadResult><Bucket>bucket</Bucket>"
                            + "<Key>root/object</Key><ETag>" + ETAG + "</ETag></CompleteMultipartUploadResult>");
                }
                case "abort" -> exchange.sendResponseHeaders(204, -1);
                case "abort-probe" -> {
                    if ("abort".equals(rejectedOperation)) {
                        xml(exchange, 200, "<ListPartsResult><Bucket>bucket</Bucket><Key>root/object</Key>"
                                + "<UploadId>" + UPLOAD_ID + "</UploadId><MaxParts>1</MaxParts>"
                                + "<IsTruncated>false</IsTruncated></ListPartsResult>");
                    } else {
                        xml(exchange, 404, "<Error><Code>NoSuchUpload</Code></Error>");
                    }
                }
                default -> throw new IOException("Unexpected multipart protocol operation");
            }
        }
    }

    private void head(HttpExchange exchange) throws IOException {
        var headers = exchange.getResponseHeaders();
        if (headVersion != null) headers.set("x-amz-version-id", headVersion);
        headers.set("ETag", ETAG);
        headers.set("Content-Length", Long.toString(headSize));
        headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
        exchange.sendResponseHeaders(200, -1);
    }

    private static String operation(String method, String query) {
        if ("HEAD".equals(method)) return "head";
        if ("GET".equals(method)) return "abort-probe";
        if ("DELETE".equals(method)) return "abort";
        if ("PUT".equals(method)) return query == null ? "put" : "part";
        if ("POST".equals(method) && query != null && query.startsWith("uploads")) return "begin";
        return "complete";
    }

    private static void xml(HttpExchange exchange, int status, String message) throws IOException {
        byte[] response = message.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(status, response.length);
        exchange.getResponseBody().write(response);
    }

    private static final class RepeatedInput extends InputStream {
        private long remaining;
        private boolean closed;
        private int maximumRead;

        private RepeatedInput(long remaining) { this.remaining = remaining; }
        @Override public int read() {
            if (remaining == 0) return -1;
            remaining--;
            return 42;
        }
        @Override public int read(byte[] bytes, int offset, int length) {
            maximumRead = Math.max(maximumRead, length);
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            int count = (int) Math.min(remaining, length);
            Arrays.fill(bytes, offset, offset + count, (byte) 42);
            remaining -= count;
            return count;
        }
        @Override public void close() { closed = true; }
    }
}
