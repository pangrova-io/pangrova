package org.pangrova.testing.integration.catalog;

import com.aliyun.oss.common.utils.BinaryUtil;
import com.aliyun.oss.common.utils.CRC64;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestJvmTrustStore;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Bounded current-object fixture exclusively for the ordinary official Iceberg OSS v1 FileIO.
 * This does not support retained objects, exact-version reclamation or production admission.
 */
final class IcebergOrdinaryOssV1WireFixture implements AutoCloseable {
    private static final int MAX_OBJECT_BYTES = 4 * 1024 * 1024;
    private static final int MAX_TOTAL_BYTES = 16 * 1024 * 1024;
    private final HttpsServer server;
    private final String prefix;
    private final Map<String, byte[]> objects = new HashMap<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private long bytes;

    @FunctionalInterface
    interface Exercise {
        void run(IcebergOrdinaryOssV1WireFixture fixture) throws Exception;
    }

    static void exercise(Path directory, String prefix, Exercise exercise) throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var fixture = new IcebergOrdinaryOssV1WireFixture(prefix,
                        TestHttpsEndpoint.serverContext(ca.root(), ca.issue("ordinary-iceberg-oss", "localhost", false)))) {
            Path trust = directory.resolve("ordinary-oss-v1-trust.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            try (var ignored = TestJvmTrustStore.install(trust, "test-fixture")) {
                exercise.run(fixture);
            }
        }
    }

    private IcebergOrdinaryOssV1WireFixture(String prefix, javax.net.ssl.SSLContext tls) throws IOException {
        this.prefix = prefix;
        server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.createContext("/", this::serve);
        server.start();
    }

    String endpoint() { return "https://localhost:" + server.getAddress().getPort(); }

    record Request(String method, String path, String query, String authorization) {}

    List<Request> requests() { return List.copyOf(requests); }

    private synchronized void serve(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            String method = exchange.getRequestMethod();
            String query = exchange.getRequestURI().getQuery();
            requests.add(new Request(method, path, query, authorization));
            // The official v1 getSimplifiedObjectMeta operation uses a HEAD objectMeta subresource.
            boolean ordinaryMeta = "HEAD".equals(method) && "objectMeta".equals(query);
            exchange.getResponseHeaders().set("x-oss-request-id", "ordinary-iceberg-oss");
            if (!path.startsWith(prefix) || path.length() == prefix.length()
                    || (query != null && !ordinaryMeta)
                    || authorization == null || !authorization.startsWith("OSS4-HMAC-SHA256")) {
                respondError(exchange, 400, "InvalidArgument");
                return;
            }
            switch (method) {
                case "PUT" -> put(exchange, path);
                case "HEAD", "GET" -> read(exchange, path, method);
                default -> respondError(exchange, 405, "MethodNotAllowed");
            }
        }
    }

    private void put(HttpExchange exchange, String path) throws IOException {
        byte[] content = exchange.getRequestBody().readNBytes(MAX_OBJECT_BYTES + 1);
        byte[] previous = objects.get(path);
        long updated = bytes - (previous == null ? 0 : previous.length) + content.length;
        if (content.length > MAX_OBJECT_BYTES || updated > MAX_TOTAL_BYTES) {
            respondError(exchange, 400, "EntityTooLarge");
            return;
        }
        var crc = new CRC64();
        crc.update(content, 0, content.length);
        var response = exchange.getResponseHeaders();
        response.set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
        response.set("ETag", etag(content));
        objects.put(path, content);
        bytes = updated;
        exchange.sendResponseHeaders(200, -1);
    }

    private void read(HttpExchange exchange, String path, String method) throws IOException {
        byte[] content = objects.get(path);
        if (content == null) {
            respondError(exchange, 404, "NoSuchKey");
            return;
        }
        var response = exchange.getResponseHeaders();
        response.set("ETag", etag(content));
        response.set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
        response.set("Content-Type", "application/octet-stream");
        if ("HEAD".equals(method)) {
            response.set("Content-Length", Integer.toString(content.length));
            exchange.sendResponseHeaders(200, -1);
            return;
        }
        String range = exchange.getRequestHeaders().getFirst("Range");
        if (range == null) {
            var crc = new CRC64();
            crc.update(content, 0, content.length);
            response.set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
            exchange.sendResponseHeaders(200, content.length);
            exchange.getResponseBody().write(content);
            return;
        }
        String[] bounds = range.substring("bytes=".length()).split("-", -1);
        int start = Integer.parseInt(bounds[0]);
        int end = bounds[1].isEmpty() ? content.length - 1
                : Math.min(content.length - 1, Integer.parseInt(bounds[1]));
        if (start < 0 || end < start) {
            respondError(exchange, 416, "InvalidRange");
            return;
        }
        int length = end - start + 1;
        response.set("Content-Range", "bytes " + start + "-" + end + "/" + content.length);
        exchange.sendResponseHeaders(206, length);
        exchange.getResponseBody().write(content, start, length);
    }

    private static String etag(byte[] bytes) {
        // This fixture models small single PUTs only; ETag is not an immutable content identity.
        return "\"" + BinaryUtil.toHex(BinaryUtil.calculateMd5(bytes)) + "\"";
    }

    private static void respondError(HttpExchange exchange, int status, String code) throws IOException {
        byte[] content = ("<Error><Code>" + code + "</Code></Error>").getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        if ("HEAD".equals(exchange.getRequestMethod())) exchange.sendResponseHeaders(status, -1);
        else {
            exchange.sendResponseHeaders(status, content.length);
            exchange.getResponseBody().write(content);
        }
    }

    @Override public void close() { server.stop(0); }
}
