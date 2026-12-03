package org.pangrova.shuffle.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.S3UploadWire;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

final class ReservedShuffleObjectHttpFixture implements AutoCloseable {
    private final HttpServer server;
    private final S3ObjectStoreAccessorProvider provider;
    private final Map<String, byte[]> revisions = new ConcurrentHashMap<>();
    final AtomicInteger puts = new AtomicInteger();
    final AtomicInteger deletes = new AtomicInteger();
    final AtomicInteger ranges = new AtomicInteger();
    final AtomicInteger heads = new AtomicInteger();
    final AtomicInteger mutableReads = new AtomicInteger();
    final ObjectLocation location;
    final ObjectStoreAccessor storage;
    volatile boolean loseReply;
    volatile boolean ignoreDelete;
    volatile java.util.concurrent.CountDownLatch deleteStarted;
    volatile java.util.concurrent.CountDownLatch releaseDelete;

    ReservedShuffleObjectHttpFixture() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::serve);
        server.start();
        var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        var profile = new StorageProfile("shuffle", StorageType.S3, "bucket", "warehouse",
                endpoint.toString(), "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        location = new ObjectLocation(profile, "warehouse");
        provider = new S3ObjectStoreAccessorProvider(StaticCredentialsProvider.create(
                AwsBasicCredentials.create("local", "fixture")));
        storage = provider.accessor(profile);
    }

    private void serve(HttpExchange exchange) throws IOException {
        try (exchange) {
            String query = exchange.getRequestURI().getRawQuery();
            String key = exchange.getRequestURI().getPath();
            if ("versioning".equals(query) || "versioning=".equals(query)) {
                byte[] xml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, xml.length);
                exchange.getResponseBody().write(xml);
            } else if ("PUT".equals(exchange.getRequestMethod())) {
                String version = "v" + puts.incrementAndGet();
                var content = new ByteArrayOutputStream();
                S3UploadWire.read(exchange, content);
                revisions.put(key + "?versionId=" + version, content.toByteArray());
                if (!loseReply) {
                    exchange.getResponseHeaders().set("x-amz-version-id", version);
                    exchange.sendResponseHeaders(200, -1);
                }
            } else if (query == null || !query.startsWith("versionId=")) {
                mutableReads.incrementAndGet();
                exchange.sendResponseHeaders(409, -1);
            } else {
                byte[] payload = revisions.get(key + "?" + query);
                if (payload == null) {
                    byte[] xml = "<Error><Code>NoSuchVersion</Code></Error>".getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(404, xml.length);
                    exchange.getResponseBody().write(xml);
                    return;
                }
                var header = exchange.getResponseHeaders();
                header.set("x-amz-version-id", query.substring("versionId=".length()));
                header.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                header.set("ETag", "\"etag\"");
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    heads.incrementAndGet();
                    header.set("Content-Length", Integer.toString(payload.length));
                    exchange.sendResponseHeaders(200, -1);
                } else if ("DELETE".equals(exchange.getRequestMethod())) {
                    deletes.incrementAndGet();
                    if (deleteStarted != null) {
                        deleteStarted.countDown();
                        try {
                            if (!releaseDelete.await(20, java.util.concurrent.TimeUnit.SECONDS)) {
                                throw new IOException("Timed out waiting at deletion barrier");
                            }
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IOException(interrupted);
                        }
                    }
                    if (!ignoreDelete) revisions.remove(key + "?" + query);
                    exchange.sendResponseHeaders(204, -1);
                } else if (exchange.getRequestHeaders().getFirst("Range") == null) {
                    header.set("Content-Length", Integer.toString(payload.length));
                    exchange.sendResponseHeaders(200, payload.length == 0 ? -1 : payload.length);
                    exchange.getResponseBody().write(payload);
                } else {
                    ranges.incrementAndGet();
                    String range = exchange.getRequestHeaders().getFirst("Range");
                    String[] bounds = range.substring(6).split("-");
                    int from = Integer.parseInt(bounds[0]);
                    int to = Integer.parseInt(bounds[1]);
                    int length = to - from + 1;
                    header.set("Content-Range", "bytes " + from + "-" + to + "/" + payload.length);
                    exchange.sendResponseHeaders(206, length);
                    exchange.getResponseBody().write(payload, from, length);
                }
            }
        }
    }

    @Override
    public void close() {
        try {
            provider.close();
        } finally {
            server.stop(0);
        }
    }
}
