package org.pangrova.filesystem.s3.object;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3ExactConditionalCreateTest {
    private static final byte[] OLD = "immutable metadata".getBytes(StandardCharsets.UTF_8);
    private static final String VERSION = "version-one";

    @Test
    void conditionalCreateReturnsExactVersionAndHistoricalRangeNeverHeadsLatest() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertThat(fixture.accessor.supportsExactConditionalCreate(fixture.location)).isTrue();
            var receipt = fixture.create().orElseThrow();
            assertThat(receipt.immutableVersionId()).isEqualTo(VERSION);
            assertThat(receipt.size()).isEqualTo(OLD.length);
            fixture.mode = Mode.CONFLICT;
            assertThat(fixture.create()).isEmpty();
            try (var range = fixture.accessor.openExactVersionRange(fixture.location, receipt, 2, 5)) {
                assertThat(range.readAllBytes()).isEqualTo(java.util.Arrays.copyOfRange(OLD, 2, 7));
            }
            assertThat(fixture.calls).containsExactly("GET versioning", "PUT *", "HEAD versionId=" + VERSION,
                    "GET versioning", "PUT *", "GET versionId=" + VERSION + " bytes=2-6");
        }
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

    private enum Mode { SUCCESS, CONFLICT, AMBIGUOUS, LOST, UNVERSIONED, MISSING_VERSION, FOREIGN_LIST, INVALID_PAGE }

    private static final class Fixture implements AutoCloseable {
        final HttpServer server;
        final S3ObjectStoreAccessorProvider provider;
        final org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor;
        final ObjectLocation location;
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile Mode mode = Mode.SUCCESS;

        Fixture(boolean qualified) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::handle);
            server.start();
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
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
                            + "<IsTruncated>" + (mode == Mode.INVALID_PAGE) + "</IsTruncated>"
                            + "<Contents><Key>" + key + "</Key><Size>1</Size>"
                            + "<LastModified>2024-01-01T00:00:00Z</LastModified><ETag>etag</ETag>"
                            + "</Contents></ListBucketResult>");
                } else if ("PUT".equals(method)) {
                    calls.add("PUT " + exchange.getRequestHeaders().getFirst("If-None-Match"));
                    exchange.getRequestBody().readAllBytes();
                    if (mode == Mode.CONFLICT) {
                        send(exchange, 412, "<Error><Code>PreconditionFailed</Code></Error>");
                    } else if (mode == Mode.AMBIGUOUS) {
                        send(exchange, 500, "<Error><Code>InternalError</Code></Error>");
                    } else if (mode != Mode.LOST) {
                        if (mode != Mode.MISSING_VERSION) {
                            exchange.getResponseHeaders().set("x-amz-version-id", VERSION);
                        }
                        exchange.getResponseHeaders().set("ETag", "\"etag-one\"");
                        exchange.sendResponseHeaders(200, -1);
                    }
                } else if ("HEAD".equals(method)) {
                    calls.add("HEAD " + query);
                    metadata(exchange);
                    exchange.sendResponseHeaders(200, -1);
                } else if ("GET".equals(method)) {
                    String range = exchange.getRequestHeaders().getFirst("Range");
                    calls.add("GET " + query + " " + range);
                    metadata(exchange);
                    exchange.getResponseHeaders().set("Content-Length", "5");
                    exchange.getResponseHeaders().set("Content-Range", "bytes 2-6/" + OLD.length);
                    exchange.sendResponseHeaders(206, 5);
                    exchange.getResponseBody().write(OLD, 2, 5);
                } else {
                    exchange.sendResponseHeaders(405, -1);
                }
            }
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
