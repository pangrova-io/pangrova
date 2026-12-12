package org.pangrova.filesystem.s3.blob;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.enums.ManagedMultipartDisposition;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real pinned SDK request/response protocol fixture; remote provider qualification is separate. */
class S3ManagedMultipartHttpTest {
    @TempDir Path directory;
    private static final int MIB = 1024 * 1024;

    @Test
    void exactAdmittedPartsAndConditionalManagedCompletionOnRealSdk() throws Exception {
        try (var fixture = new Fixture(directory)) {
            fixture.storage.publishMultipart(fixture.object, fixture.draft, fixture.admitted::addAndGet, fixture);
            assertThat(fixture.parts).containsExactly(8 * MIB, MIB);
            assertThat(fixture.admitted).hasValue(9L * MIB);
            assertThat(fixture.opened).isNotNull();
            assertThat(fixture.resolutions).containsExactly(new ManagedBlobStorage.MultipartResolution(fixture.opened,
                    ManagedMultipartDisposition.OWN_COMPLETED, "authored-version"));
            assertThat(fixture.complete).isEqualTo(1);
            assertThat(fixture.abort).isZero();
        }
    }

    @Test
    void unsuccessfulPartCannotRetryUnchargedAndExactAbortIsRetained() throws Exception {
        try (var fixture = new Fixture(directory)) {
            fixture.rejectPart = true;
            assertThatThrownBy(() -> fixture.storage.publishMultipart(fixture.object, fixture.draft,
                    fixture.admitted::addAndGet, fixture)).isInstanceOf(IOException.class);
            assertThat(fixture.parts).containsExactly(8 * MIB);
            assertThat(fixture.admitted).hasValue(8L * MIB);
            assertThat(fixture.abort).isEqualTo(1);
            assertThat(fixture.list).isEqualTo(1);
            assertThat(fixture.resolutions).containsExactly(new ManagedBlobStorage.MultipartResolution(fixture.opened,
                    ManagedMultipartDisposition.ABORTED, null));
        }
    }

    @Test
    void conditionalConflictNeverClaimsAnAuthoredStorageVersion() throws Exception {
        try (var fixture = new Fixture(directory)) {
            fixture.conflict = true;
            fixture.storage.publishMultipart(fixture.object, fixture.draft, fixture.admitted::addAndGet, fixture);
            assertThat(fixture.abort).isEqualTo(1);
            assertThat(fixture.resolutions).containsExactly(new ManagedBlobStorage.MultipartResolution(fixture.opened,
                    ManagedMultipartDisposition.EXISTING, null));
        }
    }

    @Test
    void unknownAbortNeverResolvesAnAcknowledgedUpload() throws Exception {
        try (var fixture = new Fixture(directory)) {
            fixture.rejectPart = true;
            fixture.rejectAbort = true;
            assertThatThrownBy(() -> fixture.storage.publishMultipart(fixture.object, fixture.draft,
                    fixture.admitted::addAndGet, fixture)).isInstanceOf(IOException.class);
            assertThat(fixture.opened).isNotNull();
            assertThat(fixture.resolutions).isEmpty();
            assertThat(fixture.list).isZero();
            fixture.rejectAbort = false;
            fixture.storage.abortMultipart(fixture.opened);
            assertThat(fixture.abort).isEqualTo(2);
            assertThat(fixture.list).isEqualTo(1);
        }
    }

    @Test
    void ambiguousAbortWithDefinitiveUploadAbsenceRetainsOnlyTerminalTransferResolution() throws Exception {
        try (var fixture = new Fixture(directory)) {
            fixture.rejectPart = true;
            fixture.ambiguousAbort = true;
            assertThatThrownBy(() -> fixture.storage.publishMultipart(fixture.object, fixture.draft,
                    fixture.admitted::addAndGet, fixture)).isInstanceOf(IOException.class);
            assertThat(fixture.opened).isNotNull();
            assertThat(fixture.abort).isEqualTo(1);
            assertThat(fixture.list).isEqualTo(1);
            assertThat(fixture.resolutions).containsExactly(new ManagedBlobStorage.MultipartResolution(fixture.opened,
                    ManagedMultipartDisposition.ABORTED, null));
        }
    }

    @Test
    void partChecksumsDoNotSubstituteForTheWholeContentIdentity() throws Exception {
        try (var fixture = new Fixture(directory, true)) {
            assertThatThrownBy(() -> fixture.storage.publishMultipart(fixture.object, fixture.draft,
                    fixture.admitted::addAndGet, fixture)).isInstanceOf(IOException.class)
                    .hasMessageContaining("whole-object SHA-256");
            assertThat(fixture.parts).containsExactly(8 * MIB, MIB);
            assertThat(fixture.complete).isZero();
            assertThat(fixture.abort).isEqualTo(1);
            assertThat(fixture.resolutions).containsExactly(new ManagedBlobStorage.MultipartResolution(fixture.opened,
                    ManagedMultipartDisposition.ABORTED, null));
        }
    }

    private static final class Fixture implements ManagedBlobStorage.MultipartObserver, AutoCloseable {
        final Path draft;
        final BlobObjectId object;
        final HttpServer server;
        final S3Client client;
        final S3BlobStorage storage;
        final AtomicLong admitted = new AtomicLong();
        final List<Integer> parts = new ArrayList<>();
        final List<ManagedBlobStorage.MultipartResolution> resolutions = new ArrayList<>();
        volatile ManagedBlobStorage.MultipartHandle opened;
        boolean present;
        boolean rejectPart;
        boolean rejectAbort;
        boolean ambiguousAbort;
        boolean conflict;
        int complete;
        int abort;
        int list;

        Fixture(Path directory) throws IOException {
            this(directory, false);
        }

        Fixture(Path directory, boolean wrongObjectIdentity) throws IOException {
            byte[] data = new byte[9 * MIB];
            new java.util.Random(42).nextBytes(data);
            draft = Files.write(Files.createTempFile(directory, "draft", ".part"), data);
            object = new BlobObjectId("a".repeat(64),
                    wrongObjectIdentity ? "b".repeat(64) : Sha256Digests.sha256Hex(data), data.length);
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::request);
            server.start();
            client = S3Client.builder().region(Region.US_EAST_1)
                    .endpointOverride(URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                    .build();
            storage = new S3BlobStorage(client, new S3BlobStorage.Settings("managed-copy", "us-east-1", null,
                    "copy", new S3BlobStorage.Encryption(ServerSideEncryption.AES256, ""), "", true));
        }

        private void request(HttpExchange exchange) throws IOException {
            try (exchange) {
                String method = exchange.getRequestMethod();
                String query = exchange.getRequestURI().getRawQuery();
                var headers = exchange.getResponseHeaders();
                if ("HEAD".equals(method)) {
                    if (!present) {
                        exchange.sendResponseHeaders(404, -1);
                        return;
                    }
                    headers.set("Content-Length", Long.toString(object.size()));
                    headers.set("x-amz-meta-sha256", object.checksum());
                    headers.set("x-amz-meta-content-length", Long.toString(object.size()));
                    headers.set("x-amz-server-side-encryption", "AES256");
                    exchange.sendResponseHeaders(200, -1);
                } else if ("POST".equals(method) && query.startsWith("uploads")) {
                    if (!object.checksum().equals(exchange.getRequestHeaders().getFirst("x-amz-meta-sha256"))
                            || !"AES256".equals(exchange.getRequestHeaders().getFirst("x-amz-server-side-encryption"))) {
                        throw new IOException("Multipart initiation lost managed publication metadata");
                    }
                    xml(exchange, 200, "<InitiateMultipartUploadResult><Bucket>managed-copy</Bucket>"
                            + "<Key>copy</Key><UploadId>opaque-upload</UploadId></InitiateMultipartUploadResult>");
                } else if ("PUT".equals(method) && query.contains("partNumber")) {
                    if (opened == null) throw new IOException("Part preceded durable upload owner");
                    var digest = Sha256Digests.sha256();
                    var body = exchange.getRequestBody();
                    long bytes = "aws-chunked".equals(exchange.getRequestHeaders().getFirst("Content-Encoding"))
                            ? hashAwsChunks(body, digest) : hash(body, digest, Long.MAX_VALUE);
                    parts.add(Math.toIntExact(bytes));
                    String checksum = Base64.getEncoder().encodeToString(digest.digest());
                    if (!checksum.equals(exchange.getRequestHeaders().getFirst("x-amz-checksum-sha256"))) {
                        throw new IOException("Multipart bytes differ from exact part checksum");
                    }
                    if (rejectPart) {
                        xml(exchange, 500, "<Error><Code>InternalError</Code></Error>");
                        return;
                    }
                    headers.set("ETag", "\"part-" + parts.size() + "\"");
                    headers.set("x-amz-checksum-sha256", checksum);
                    exchange.sendResponseHeaders(200, -1);
                } else if ("POST".equals(method) && query.contains("uploadId")) {
                    complete++;
                    if (!"*".equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                        throw new IOException("Managed completion is not conditional");
                    }
                    String completionBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    if (!completionBody.contains("ChecksumSHA256") || !completionBody.contains("PartNumber")) {
                        throw new IOException("Completion is missing acknowledged exact parts");
                    }
                    present = true;
                    if (conflict) {
                        xml(exchange, 412, "<Error><Code>PreconditionFailed</Code></Error>");
                        return;
                    }
                    headers.set("x-amz-version-id", "authored-version");
                    xml(exchange, 200, "<CompleteMultipartUploadResult><ETag>\"object\"</ETag>"
                            + "</CompleteMultipartUploadResult>");
                } else if ("DELETE".equals(method)) {
                    abort++;
                    abortResponse(exchange);
                } else if ("GET".equals(method) && query.contains("uploadId")) {
                    list++;
                    xml(exchange, 404, "<Error><Code>NoSuchUpload</Code></Error>");
                } else {
                    throw new IOException("Unexpected S3 multipart protocol request");
                }
            }
        }

        private void abortResponse(HttpExchange exchange) throws IOException {
            if (rejectAbort) {
                xml(exchange, 403, "<Error><Code>AccessDenied</Code></Error>");
            } else if (ambiguousAbort) {
                xml(exchange, 500, "<Error><Code>InternalError</Code></Error>");
            } else {
                exchange.sendResponseHeaders(204, -1);
            }
        }

        @Override public void opened(ManagedBlobStorage.MultipartHandle handle) { opened = handle; }
        @Override public void resolved(ManagedBlobStorage.MultipartResolution resolution) { resolutions.add(resolution); }
        @Override public void close() {
            client.close();
            server.stop(0);
        }
    }

    private static void xml(HttpExchange exchange, int status, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static long hash(InputStream input, java.security.MessageDigest digest, long max) throws IOException {
        byte[] buffer = new byte[64 * 1024];
        long total = 0;
        while (total < max) {
            int read = input.read(buffer, 0, (int) Math.min(buffer.length, max - total));
            if (read < 0) break;
            digest.update(buffer, 0, read);
            total += read;
        }
        return total;
    }

    private static long hashAwsChunks(InputStream input, java.security.MessageDigest digest) throws IOException {
        long size = 0;
        while (true) {
            var header = new java.io.ByteArrayOutputStream();
            int next;
            while ((next = input.read()) >= 0 && next != '\r') header.write(next);
            if (next < 0 || input.read() != '\n') throw new IOException("Bad AWS chunk header");
            long length = Long.parseLong(header.toString(StandardCharsets.US_ASCII).split(";", 2)[0], 16);
            if (length == 0) return size;
            if (hash(input, digest, length) != length || input.read() != '\r' || input.read() != '\n') {
                throw new IOException("Truncated AWS chunk");
            }
            size += length;
        }
    }
}
