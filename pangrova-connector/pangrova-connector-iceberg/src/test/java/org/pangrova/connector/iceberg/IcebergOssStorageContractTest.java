package org.pangrova.connector.iceberg;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergOssStorageContractTest {
    private static final String BUCKET = "fixture-bucket";
    private static final String ROOT = "oss://" + BUCKET + "/root";
    private static final String ACCESS = "fixture-access";
    private static final String TOKEN = "fixture-token";
    private static final byte[] CONTENT = "metadata".getBytes(StandardCharsets.UTF_8);

    @Test
    void exactScopeAndNoNativeOrAmbientFallback() {
        var config = configuration("https://storage.example");
        try (var io = IcebergOssStorage.create(config)) {
            assertThatThrownBy(() -> io.initialize(Map.of("oss.endpoint", "https://other.example")))
                    .hasMessageContaining("cannot be replaced");
            for (String path : List.of("s3://" + BUCKET + "/root/a", "oss://other/root/a",
                    ROOT + "-sibling/a", ROOT + "/a/../b", ROOT + "/a%2fb", ROOT)) {
                assertThatThrownBy(() -> io.newInputFile(path)).isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> io.deletePrefix(ROOT)).hasMessageContaining("entire catalog warehouse");
        }
        var alternate = new HashMap<>(config);
        alternate.put("io-impl", "org.apache.iceberg.aliyun.oss.OSSFileIO");
        assertThatThrownBy(() -> IcebergOssStorage.validate(alternate)).hasMessageContaining("only native.storage");
        alternate.remove("io-impl");
        alternate.put("type", "rest");
        assertThatThrownBy(() -> IcebergOssStorage.validate(alternate)).hasMessageContaining("JDBC catalog");
        // Metadata candidate does not turn on an unqualified Native OSS table route.
        assertThatThrownBy(() -> new IcebergConnectorFactory().validateConfiguration(config))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @Timeout(30)
    void actualPinnedIcebergOssSdkUsesV4AndExactScopedPagination() throws Exception {
        try (var wire = new MetadataWire(); var io = IcebergOssStorage.create(configuration(wire.endpoint()))) {
            var file = io.newInputFile(ROOT + "/index/a");
            assertThat(file.getLength()).isEqualTo(CONTENT.length);
            try (var input = file.newStream()) {
                assertThat(input.readAllBytes()).isEqualTo(CONTENT);
            }
            var listed = StreamSupport.stream(io.listPrefix(ROOT + "/index").spliterator(), false).toList();
            assertThat(listed).extracting(org.apache.iceberg.io.FileInfo::location)
                    .containsExactly(ROOT + "/index/a", ROOT + "/index/b");
            assertThat(wire.requests).anySatisfy(request -> {
                assertThat(request.path()).endsWith("/root/index/a");
                assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256");
                assertThat(request.authorization()).contains(ACCESS, "cn-hangzhou");
                assertThat(request.token()).isEqualTo(TOKEN);
            });
            assertThat(wire.requests.stream().filter(request -> request.query() != null)
                    .map(MetadataRequest::query)).anyMatch(query -> query.contains("continuation-token="));
            wire.foreign = true;
            assertThatThrownBy(() -> io.listPrefix(ROOT + "/index").iterator().hasNext())
                    .hasMessageContaining("escaped its exact directory");
        }
    }

    private static Map<String, String> configuration(String endpoint) {
        String prefix = "native.storage.oss.";
        var config = new HashMap<String, String>();
        config.put("warehouse", ROOT);
        config.put("type", "jdbc");
        config.put("uri", "jdbc:postgresql://fixture");
        config.put(prefix + "endpoint", endpoint);
        config.put(prefix + "region", "cn-hangzhou");
        config.put(prefix + "tls-enabled", Boolean.toString(endpoint.startsWith("https:")));
        config.put(prefix + "path-style-access", "true");
        config.put(prefix + "access-key", ACCESS);
        config.put(prefix + "secret-key", "fixture-secret");
        config.put(prefix + "security-token", TOKEN);
        return Map.copyOf(config);
    }

    private record MetadataRequest(String path, String query, String authorization, String token) {}

    private static final class MetadataWire implements AutoCloseable {
        private final HttpServer server;
        private final List<MetadataRequest> requests = new CopyOnWriteArrayList<>();
        private volatile boolean foreign;

        private MetadataWire() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::handle);
            server.start();
        }

        private String endpoint() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                String query = exchange.getRequestURI().getQuery();
                requests.add(new MetadataRequest(path, query, exchange.getRequestHeaders().getFirst("Authorization"),
                        exchange.getRequestHeaders().getFirst("x-oss-security-token")));
                var headers = exchange.getResponseHeaders();
                headers.set("x-oss-request-id", "fixture-request");
                if (query != null && query.contains("list-type=2")) {
                    boolean second = query.contains("continuation-token=");
                    String key = foreign ? "root/index-sibling/a" : second ? "root/index/b" : "root/index/a";
                    byte[] response = listing(key, second || foreign).getBytes(StandardCharsets.UTF_8);
                    headers.set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    return;
                }
                headers.set("Content-Type", "application/octet-stream");
                headers.set("ETag", "\"0123456789abcdef0123456789abcdef\"");
                headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                headers.set("Content-Length", Integer.toString(CONTENT.length));
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(200, -1);
                } else if (exchange.getRequestHeaders().containsKey("Range")) {
                    headers.set("Content-Range", "bytes 0-" + (CONTENT.length - 1) + "/" + CONTENT.length);
                    exchange.sendResponseHeaders(206, CONTENT.length);
                    exchange.getResponseBody().write(CONTENT);
                } else {
                    exchange.sendResponseHeaders(200, CONTENT.length);
                    exchange.getResponseBody().write(CONTENT);
                }
            }
        }

        private static String listing(String key, boolean last) {
            return "<ListBucketResult><Name>" + BUCKET + "</Name><Prefix>root/index/</Prefix>"
                    + "<MaxKeys>1000</MaxKeys><KeyCount>1</KeyCount><IsTruncated>" + !last + "</IsTruncated>"
                    + (last ? "" : "<NextContinuationToken>next-token</NextContinuationToken>")
                    + "<Contents><Key>" + key + "</Key><LastModified>2024-01-01T00:00:00.000Z</LastModified>"
                    + "<ETag>\"0123456789abcdef0123456789abcdef\"</ETag><Size>" + CONTENT.length
                    + "</Size><StorageClass>Standard</StorageClass></Contents></ListBucketResult>";
        }

        @Override public void close() { server.stop(0); }
    }
}
