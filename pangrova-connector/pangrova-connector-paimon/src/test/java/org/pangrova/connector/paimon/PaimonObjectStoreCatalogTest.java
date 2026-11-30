package org.pangrova.connector.paimon;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonObjectStoreCatalogTest {
    private static final String BUCKET = "fixture-bucket";
    private static final String ACCESS = "fixture-access";
    private static final String SECRET = "fixture-secret";
    private static final String TOKEN = "fixture-token";
    private static final byte[] CONTENT = "metadata".getBytes(StandardCharsets.UTF_8);

    @Test
    void exactOfficialLoadersAndNoAlternativeConfiguration() throws Exception {
        assertThat(FileIO.discoverLoaders().keySet()).contains("s3", "oss");
        for (String scheme : List.of("s3", "oss")) {
            var config = configuration(scheme, "https://storage.example");
            var mapped = PaimonObjectStoreCatalog.mappedOptions(config);
            try (var io = PaimonObjectStoreCatalog.fileIO(config);
                 var catalog = PaimonObjectStoreCatalog.create(config)) {
                assertThat(io.isObjectStore()).isTrue();
                assertThat(catalog.warehouse()).isEqualTo(config.get("warehouse"));
                for (String foreign : List.of("s3://other/root/x", "oss://other/root/x",
                        scheme + "://" + BUCKET + "/root-other/x", "file:///tmp/x")) {
                    assertThatThrownBy(() -> io.exists(new Path(foreign)))
                            .isInstanceOf(IllegalArgumentException.class);
                }
                assertThatThrownBy(() -> io.delete(new Path(config.get("warehouse")), true))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> io.rename(new Path(config.get("warehouse") + "/x"),
                        new Path(scheme + "://" + BUCKET + "/root-other/x")))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> io.setRuntimeContext(Map.of("token", "override")))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThat(mapped.values()).contains(ACCESS, SECRET, TOKEN, "https://storage.example");
            assertThat(mapped.keySet()).noneMatch(key -> key.startsWith("native.storage."));
            var bad = new HashMap<>(config);
            bad.put(scheme.equals("s3") ? "s3.access-key" : "fs.oss.accessKeyId", "other");
            assertThatThrownBy(() -> PaimonObjectStoreCatalog.mappedOptions(bad))
                    .hasMessageContaining("native storage authority");
        }
        for (String scheme : List.of("s3", "oss")) {
            assertThatThrownBy(() -> new PaimonConnectorFactory().validateConfiguration(
                    configuration(scheme, "https://storage.example"))).hasMessageContaining("not qualified");
        }
    }

    @Test
    @Timeout(30)
    void realS3SdkMetadataRequestUsesConfiguredRouteAndTemporaryCredentials() throws Exception {
        try (var wire = new MetadataWire(); var io = PaimonObjectStoreCatalog.fileIO(
                configuration("s3", wire.endpoint()))) {
            var path = new Path("s3://" + BUCKET + "/root/schema");
            assertThat(io.getFileStatus(path).getLen()).isEqualTo(CONTENT.length);
            try (var input = io.newInputStream(path)) {
                assertThat(input.readAllBytes()).isEqualTo(CONTENT);
            }
            assertThat(wire.requests).anySatisfy(request -> {
                assertThat(request.path()).endsWith("/root/schema");
                assertThat(request.authorization()).startsWith("AWS4-HMAC-SHA256");
                assertThat(request.authorization()).contains(ACCESS);
                assertThat(request.token()).isEqualTo(TOKEN);
            });
        }
    }

    @Test
    @Timeout(30)
    void realOssSdkMetadataRequestExposesPinnedLegacySignerWithoutClaimingV4() throws Exception {
        try (var wire = new MetadataWire(); var io = PaimonObjectStoreCatalog.fileIO(
                configuration("oss", wire.endpoint()))) {
            var path = new Path("oss://" + BUCKET + "/root/schema");
            assertThat(io.getFileStatus(path).getLen()).isEqualTo(CONTENT.length);
            assertThat(wire.requests).anySatisfy(request -> {
                assertThat(request.path()).endsWith("/root/schema");
                // The exact 1.4.1 Hadoop OSS plugin uses the legacy OSS signer.
                // This is candidate evidence, NOT approval to enable OSS Native.
                assertThat(request.authorization()).startsWith("OSS " + ACCESS + ":");
                assertThat(request.token()).isEqualTo(TOKEN);
            });
        }
    }

    private static Map<String, String> configuration(String scheme, String endpoint) {
        var config = new HashMap<String, String>();
        var prefix = "native.storage." + scheme + ".";
        config.put("warehouse", scheme + "://" + BUCKET + "/root");
        config.put(prefix + "endpoint", endpoint);
        config.put(prefix + "region", scheme.equals("s3") ? "us-east-1" : "cn-hangzhou");
        config.put(prefix + "tls-enabled", Boolean.toString(endpoint.startsWith("https:")));
        config.put(prefix + "path-style-access", Boolean.toString(scheme.equals("s3")));
        config.put(prefix + "access-key", ACCESS);
        config.put(prefix + "secret-key", SECRET);
        config.put(prefix + "security-token", TOKEN);
        return Map.copyOf(config);
    }

    private record MetadataRequest(String path, String authorization, String token) {}

    private static final class MetadataWire implements AutoCloseable {
        private final HttpServer server;
        private final List<MetadataRequest> requests = new CopyOnWriteArrayList<>();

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
                var path = exchange.getRequestURI().getPath();
                requests.add(new MetadataRequest(path, exchange.getRequestHeaders().getFirst("Authorization"),
                        java.util.Objects.requireNonNullElse(
                                exchange.getRequestHeaders().getFirst("x-amz-security-token"),
                                java.util.Objects.requireNonNullElse(
                                        exchange.getRequestHeaders().getFirst("x-oss-security-token"), ""))));
                var headers = exchange.getResponseHeaders();
                if ("location".equals(exchange.getRequestURI().getQuery())) {
                    byte[] response = ("<LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                            + "</LocationConstraint>").getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    return;
                }
                headers.set("Content-Type", "application/octet-stream");
                headers.set("ETag", "\"metadata\"");
                headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                headers.set("Content-Length", Integer.toString(CONTENT.length));
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(200, -1);
                } else if (path.endsWith("/root/schema")) {
                    if (exchange.getRequestHeaders().containsKey("Range")) {
                        headers.set("Content-Range", "bytes 0-" + (CONTENT.length - 1) + "/" + CONTENT.length);
                        exchange.sendResponseHeaders(206, CONTENT.length);
                    } else {
                        exchange.sendResponseHeaders(200, CONTENT.length);
                    }
                    exchange.getResponseBody().write(CONTENT);
                } else {
                    exchange.sendResponseHeaders(200, -1);
                }
            }
        }

        @Override public void close() { server.stop(0); }
    }
}
