package org.pangrova.worker.file;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.FileAccessSignature;
import org.pangrova.filesystem.api.object.FileDeleteCondition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.enums.AuditEventType;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Worker range endpoint using the actual OSS SDK, exact revision SPI, and verified local TLS. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class FileSpaceOssExactReadTest {
    private static final String SECRET = "oss-file-endpoint-test";
    private static final long EXPIRY = 2_000_000_000_000L;
    private static final String FIRST = "first-version";
    private static final String SECOND = "second-version";
    private static final byte[] FIRST_BYTES = "0123456789".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SECOND_BYTES = "abcdefghij".getBytes(StandardCharsets.US_ASCII);

    @TempDir
    static Path directory;

    private final java.util.Queue<AuditEvent> downloads = new java.util.concurrent.ConcurrentLinkedQueue<>();
    private final AtomicInteger heads = new AtomicInteger();
    private final AtomicInteger gets = new AtomicInteger();
    private final AtomicLong clock = new AtomicLong();
    private TestTlsAuthority authority;
    private HttpsServer server;
    private FileSpaceFileResource worker;
    private FileAccessDescriptor grant;
    private String descriptor;
    private volatile String current;
    private volatile String deletedVersion;
    private final AtomicInteger deleteEvents = new AtomicInteger();
    private volatile String readVersion;
    private volatile boolean advance;
    private volatile boolean missing;
    private volatile boolean empty;
    private volatile boolean expire;

    @BeforeAll
    void startProvider() throws Exception {
        authority = new TestTlsAuthority(directory);
        var identity = authority.issue("oss", "localhost", false);
        server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
        server.createContext("/test-bucket/files/data.bin", this::serve);
        server.start();
    }

    @AfterAll
    void stopProvider() throws IOException {
        if (server != null) server.stop(0);
        if (authority != null) authority.close();
    }

    @BeforeEach
    void createWorker() throws Exception {
        downloads.clear();
        heads.set(0);
        gets.set(0);
        clock.set(1);
        current = FIRST;
        deletedVersion = null;
        deleteEvents.set(0);
        readVersion = null;
        advance = false;
        missing = false;
        empty = false;
        expire = false;
        var provider = new OssObjectStoreAccessorProvider(
                new StaticCredentialsProvider("test-id", "test-secret"),
                TestHttpsEndpoint.trustContext(authority.root()));
        var mapper = JsonMapperFactory.create();
        worker = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(provider)),
                SECRET, mapper, clock::get, event -> {
                    if (event.eventType() == AuditEventType.FILE_DOWNLOADED) downloads.add(event);
                    if (event.eventType() == AuditEventType.FILE_DELETED) deleteEvents.incrementAndGet();
                });
        grant = new FileAccessDescriptor("oss", StorageType.OSS, "test-bucket", "files",
                "https://localhost:" + server.getAddress().getPort(), "cn-hangzhou", true,
                "files", "data.bin", "read", EXPIRY, "00000000-0000-0000-0000-000000000001",
                "alice", "tenant-a", "00000000-0000-0000-0000-000000000002", 1);
        descriptor = Base64.getUrlEncoder().withoutPadding().encodeToString(mapper.writeValueAsBytes(grant));
    }

    @AfterEach
    void stopWorker() {
        if (worker != null) worker.close();
    }

    @Test
    void retirementJoinsTheSelectedVersionThroughFinalFlushAndDownloadAudit() throws Exception {
        var flushing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var retiring = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        var sink = new ByteArrayOutputStream() {
            @Override public void flush() throws IOException {
                flushing.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) throw new IOException("Download flush timed out");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException(interrupted);
                }
            }
        };
        advance = true;
        try (var response = get(FIRST, "bytes=2-4", tag(FIRST), tag(FIRST))) {
            var stream = (StreamingOutput) response.getEntity();
            var delivery = pool.submit(() -> {
                stream.write(sink);
                return sink.toString(StandardCharsets.US_ASCII);
            });
            assertThat(flushing.await(5, TimeUnit.SECONDS)).isTrue();
            var close = pool.submit(() -> {
                retiring.countDown();
                worker.close();
                return List.copyOf(downloads);
            });
            assertThat(retiring.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> close.get(150, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            assertThat(downloads).isEmpty();
            release.countDown();
            assertThat(delivery.get(5, TimeUnit.SECONDS)).isEqualTo("234");
            assertThat(close.get(5, TimeUnit.SECONDS)).extracting(AuditEvent::bytesRead).containsExactly(3L);
            assertThat(heads).hasValue(1);
            assertThat(gets).hasValue(1);
            assertThat(readVersion).isEqualTo(FIRST);
            assertThat(current).isEqualTo(SECOND);
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void retirementClosesTheOpenedVersionBeforeTheHttpWriterEnters() throws IOException {
        advance = true;
        try (var response = get(FIRST, "bytes=2-4", tag(FIRST), tag(FIRST))) {
            assertThat(response.getStatus()).isEqualTo(206);
            assertThat(heads).hasValue(1);
            assertThat(gets).hasValue(1);
            assertThat(readVersion).isEqualTo(FIRST);
            assertThat(current).isEqualTo(SECOND);

            // The provider was opened before Jersey invoked the entity writer.
            // Shutdown must also retire the stream that never entered delivery.
            worker.close();
            var sink = new ByteArrayOutputStream();
            var stream = (StreamingOutput) response.getEntity();
            assertThatThrownBy(() -> stream.write(sink)).isInstanceOf(IllegalStateException.class);
            assertThat(sink.size()).isZero();
            assertThat(downloads).isEmpty();
            assertThat(gets).hasValue(1);
            assertThat(deleteEvents).hasValue(0);
        }
    }

    @Test
    void streamsOneAdmittedImmutableVersionWithoutAnotherMetadataLookup() throws IOException {
        advance = true;
        try (var response = get(FIRST, "bytes=2-4", tag(FIRST), tag(FIRST))) {
            assertThat(response.getStatus()).isEqualTo(206);
            assertThat(response.getHeaderString("ETag")).isEqualTo(tag(FIRST));
            assertThat(response.getHeaderString("Content-Range")).isEqualTo("bytes 2-4/10");
            assertThat(response.getHeaderString("Content-Length")).isEqualTo("3");
            assertThat(body(response)).isEqualTo("234");
        }
        assertThat(heads).hasValue(1);
        assertThat(gets).hasValue(1);
        assertThat(readVersion).isEqualTo(FIRST);
        assertThat(current).isEqualTo(SECOND);
        try (var response = get(null, null, null, null)) {
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(response.getHeaderString("ETag")).isEqualTo(tag(SECOND));
            assertThat(body(response)).isEqualTo("abcdefghij");
        }
        assertThat(heads).hasValue(2);
        assertThat(gets).hasValue(2);
        assertThat(readVersion).isEqualTo(SECOND);
    }

    @Test
    void admittedWindowPreservesTheImmutableGenerationProvenByHead() throws IOException {
        advance = true;
        var window = worker.read(grant, 2, 3, FIRST);
        try (var input = window.stream()) {
            assertThat(window.stat().providerVersion()).isEqualTo(FIRST);
            assertThat(window.stat().immutableVersionId()).isEqualTo(FIRST);
            assertThat(window.stat().size()).isEqualTo(3);
            assertThat(window.totalSize()).isEqualTo(10);
            assertThat(new String(input.readAllBytes(), StandardCharsets.US_ASCII)).isEqualTo("234");
        }
        assertThat(readVersion).isEqualTo(FIRST);
        assertThat(current).isEqualTo(SECOND);
    }

    @Test
    void staleProviderVersionAndEntityTagAreRejectedBeforeBodyOpen() {
        current = SECOND;
        assertThatThrownBy(() -> get(FIRST, null, null, null))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED));
        assertThatThrownBy(() -> get(null, null, tag(FIRST), null))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED));
        assertThat(heads).hasValue(2);
        assertThat(gets).hasValue(0);
    }

    @Test
    void staleIfRangeReturnsWholeObservedRepresentation() throws IOException {
        current = SECOND;
        try (var response = get(null, "bytes=2-4", null, tag(FIRST))) {
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(response.getHeaderString("Content-Range")).isNull();
            assertThat(body(response)).isEqualTo("abcdefghij");
        }
        assertThat(heads).hasValue(1);
        assertThat(gets).hasValue(1);
        assertThat(readVersion).isEqualTo(SECOND);
    }

    @Test
    void missingSelectedVersionDoesNotOpenTheReplacement() {
        advance = true;
        missing = true;
        assertThatThrownBy(() -> get(null, null, null, null))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND));
        assertThat(heads).hasValue(1);
        assertThat(gets).hasValue(1);
        assertThat(readVersion).isEqualTo(FIRST);
        assertThat(current).isEqualTo(SECOND);
    }

    @Test
    void emptySelectedVersionNeedsNoBodyRequest() throws IOException {
        empty = true;
        try (var response = get(FIRST, null, null, null)) {
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(response.getHeaderString("Content-Length")).isEqualTo("0");
            assertThat(body(response)).isEmpty();
        }
        assertThat(heads).hasValue(1);
        assertThat(gets).hasValue(0);
    }

    @Test
    void metadataLookupStillRechecksTheOriginalGrantDeadline() {
        expire = true;
        assertThatThrownBy(() -> get(FIRST, null, null, null))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
        assertThat(heads).hasValue(1);
        assertThat(gets).hasValue(0);
    }

    @Test
    void listedValidatorPinsTheVersionBeforeConcurrentReplacement() throws Exception {
        advance = true;
        try (var removed = delete(new FileDeleteCondition(null, tag(FIRST)))) {
            assertThat(removed.getStatus()).isEqualTo(204);
        }
        assertThat(current).isEqualTo(SECOND);
        assertThat(deletedVersion).isEqualTo(FIRST);
        assertThat(deleteEvents).hasValue(1);
    }

    @Test
    void staleMissingAndAmbiguousIdentitiesCannotAuthorizeDeletion() {
        assertThatThrownBy(() -> delete(null)).isInstanceOf(PangrovaException.class);
        assertThatThrownBy(() -> delete(new FileDeleteCondition(FIRST, tag(FIRST))))
                .isInstanceOf(PangrovaException.class);
        assertThatThrownBy(() -> delete(new FileDeleteCondition(null, " "))).isInstanceOf(PangrovaException.class);
        assertThat(heads).hasValue(0);
        current = SECOND;
        assertThatThrownBy(() -> delete(new FileDeleteCondition(null, tag(FIRST))))
                .isInstanceOfSatisfying(PangrovaException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED));
        expire = true;
        assertThatThrownBy(() -> delete(new FileDeleteCondition(null, tag(SECOND))))
                .isInstanceOfSatisfying(PangrovaException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
        assertThat(deletedVersion).isNull();
        assertThat(deleteEvents).hasValue(0);
    }

    private Response delete(FileDeleteCondition condition) throws IOException {
        var mapper = JsonMapperFactory.create();
        var body = mapper.valueToTree(grant);
        ((com.fasterxml.jackson.databind.node.ObjectNode) body).put("operation", "delete");
        var encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(mapper.writeValueAsBytes(body));
        return worker.delete(encoded, FileAccessSignature.sign(SECRET, encoded), condition);
    }

    private Response get(String version, String range, String ifMatch, String ifRange) throws IOException {
        return worker.get(descriptor, FileAccessSignature.sign(SECRET, descriptor),
                null, null, version, range, ifMatch, ifRange);
    }

    private static String body(Response response) throws IOException {
        var output = new ByteArrayOutputStream();
        ((StreamingOutput) response.getEntity()).write(output);
        return output.toString(StandardCharsets.US_ASCII);
    }

    private static String tag(String version) {
        return "\"" + version + "-tag\"";
    }

    private void serve(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!exchange.getRequestHeaders().getFirst("Authorization").startsWith("OSS4-HMAC-SHA256")) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            String query = exchange.getRequestURI().getRawQuery();
            if ("HEAD".equals(exchange.getRequestMethod()) && query == null) {
                heads.incrementAndGet();
                String selected = current;
                metadata(exchange, selected, bytes(selected).length);
                if (advance) current = SECOND;
                if (expire) clock.set(EXPIRY);
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if ("HEAD".equals(exchange.getRequestMethod()) && ("versionId=" + FIRST).equals(query)) {
                metadata(exchange, FIRST, FIRST_BYTES.length);
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if ("DELETE".equals(exchange.getRequestMethod())) {
                deletedVersion = query == null ? "UNCONDITIONAL" : query.substring("versionId=".length());
                exchange.getResponseHeaders().set("x-oss-version-id", deletedVersion);
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            if (!"GET".equals(exchange.getRequestMethod()) || query == null || !query.startsWith("versionId=")) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            gets.incrementAndGet();
            String version = query.substring("versionId=".length());
            readVersion = version;
            if (missing && FIRST.equals(version)) {
                byte[] error = "<Error><Code>NoSuchVersion</Code><Message>Version expired</Message></Error>"
                        .getBytes(StandardCharsets.US_ASCII);
                exchange.getResponseHeaders().set("Content-Type", "application/xml");
                exchange.sendResponseHeaders(404, error.length);
                exchange.getResponseBody().write(error);
                return;
            }
            if ((!FIRST.equals(version) && !SECOND.equals(version))
                    || !"standard".equals(exchange.getRequestHeaders().getFirst("x-oss-range-behavior"))) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            byte[] content = bytes(version);
            String[] bounds = exchange.getRequestHeaders().getFirst("Range").substring("bytes=".length()).split("-");
            int start = Integer.parseInt(bounds[0]);
            int end = Integer.parseInt(bounds[1]);
            byte[] slice = Arrays.copyOfRange(content, start, end + 1);
            metadata(exchange, version, slice.length);
            exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + content.length);
            exchange.sendResponseHeaders(206, slice.length);
            exchange.getResponseBody().write(slice);
        }
    }

    private byte[] bytes(String version) {
        if (empty) return new byte[0];
        return FIRST.equals(version) ? FIRST_BYTES : SECOND_BYTES;
    }

    private static void metadata(HttpExchange exchange, String version, int length) {
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Length", Integer.toString(length));
        headers.set("Content-Type", "application/octet-stream");
        headers.set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
        headers.set("ETag", tag(version));
        headers.set("x-oss-version-id", version);
    }
}
