package org.pangrova.metadata.file;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

/** Real SSL-verified official SDK protocol fixture; never substitutes for actual cloud qualification. */
public final class StageExactOssFixture implements AutoCloseable {
    private final TestTlsAuthority authority;
    private final HttpsServer server;
    private final ExecutorService executor = Executors.newFixedThreadPool(4);
    private final Map<String, Stored> current = new ConcurrentHashMap<>();
    private final Map<String, Stored> history = new ConcurrentHashMap<>();
    private final AtomicLong versions = new AtomicLong();
    private final AtomicInteger puts = new AtomicInteger();
    private final AtomicInteger requests = new AtomicInteger();
    private final AtomicLong largestRange = new AtomicLong();
    private final AtomicLong largestSourceRange = new AtomicLong();
    private final AtomicLong largestManagedRange = new AtomicLong();
    private final Map<String, Upload> uploads = new ConcurrentHashMap<>();
    private final AtomicInteger multipartInitiations = new AtomicInteger();
    private final AtomicInteger multipartParts = new AtomicInteger();
    private final AtomicInteger multipartCompletions = new AtomicInteger();
    private volatile boolean omitCompletionVersion;
    private volatile boolean omitInitiationId;
    private volatile boolean omitPartEtag;
    private final AtomicInteger managedReads = new AtomicInteger();
    private final AtomicInteger managedLatestHeads = new AtomicInteger();
    private final Map<String, Integer> managedExactHeads = new ConcurrentHashMap<>();
    private volatile String unavailableHistory;
    private volatile ResponseGate responseGate;

    public enum ResponseKind { PUT, INIT, PART, COMPLETE }

    /** Pauses only the original response, after the isolated provider accepts the ordinary operation. */
    public static final class ResponseGate {
        private final ResponseKind kind;
        private final java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
        private final java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);

        private ResponseGate(ResponseKind kind) { this.kind = kind; }
        public boolean awaitEntered(long seconds) throws InterruptedException {
            return entered.await(seconds, TimeUnit.SECONDS);
        }
        public void release() { release.countDown(); }

        private void pause() throws IOException {
            entered.countDown();
            try {
                if (!release.await(20, TimeUnit.SECONDS)) throw new IOException("fixture original ACK gate timed out");
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException("fixture interrupted", failure);
            }
        }
    }

    public ResponseGate pauseManaged(ResponseKind kind) {
        var gate = new ResponseGate(kind);
        responseGate = gate;
        return gate;
    }

    private void pauseResponse(String path, ResponseKind kind) throws IOException {
        var gate = responseGate;
        if (gate != null && gate.kind == kind && path.startsWith("/test-bucket/managed/")) gate.pause();
    }
    private volatile boolean failNextExactHead;

    public StageExactOssFixture(Path directory) throws Exception {
        authority = new TestTlsAuthority(directory);
        HttpsServer opened = null;
        try {
            var identity = authority.issue("oss", "localhost", false);
            opened = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            opened.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            opened.setExecutor(executor);
            opened.createContext("/", this::serve);
            opened.start();
            server = opened;
        } catch (Exception | Error failure) {
            if (opened != null) opened.stop(0);
            executor.shutdownNow();
            try {
                authority.close();
            } catch (IOException cleanup) {
                if (failure != cleanup) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    public ObjectLocation location(String prefix) {
        return location(prefix, Map.of("path-style-access", "true", "sse-type", "AES256"));
    }

    ObjectLocation location(String prefix, Map<String, String> options) {
        return new ObjectLocation(new StorageProfile(prefix, StorageType.OSS, "test-bucket", prefix,
                "https://localhost:" + server.getAddress().getPort(), "cn-hangzhou", Map.of(), options), prefix);
    }

    /** Public CA certificate for a separate local test JVM; contains no private key. */
    public Path trustRoot() { return authority.root(); }

    public OssObjectStoreAccessorProvider provider() throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                TestHttpsEndpoint.trustContext(authority.root()));
    }

    public int writes() { return puts.get(); }
    public int requestCount() { return requests.get(); }
    public int managedReads() { return managedReads.get(); }
    int managedLatestHeads() { return managedLatestHeads.get(); }
    int managedExactHeads(ExactObjectRevision revision) {
        return managedExactHeads.getOrDefault(historyKey("/test-bucket/" + revision.objectKey(),
                revision.versionId()), 0);
    }
    void leaveHistoricalVersionUnavailable(ExactObjectRevision revision) {
        // Model the provider's normal missing historical generation response without deleting any object.
        unavailableHistory = historyKey("/test-bucket/" + revision.objectKey(), revision.versionId());
    }
    public long largestRangeBytes() { return largestRange.get(); }
    public long largestSourceRangeBytes() { return largestSourceRange.get(); }
    public long largestManagedRangeBytes() { return largestManagedRange.get(); }
    public int multipartInitiations() { return multipartInitiations.get(); }
    public int multipartParts() { return multipartParts.get(); }
    public int multipartCompletions() { return multipartCompletions.get(); }
    void omitCompletionVersion(boolean value) { omitCompletionVersion = value; }
    void omitInitiationId(boolean value) { omitInitiationId = value; }
    void omitPartEtag(boolean value) { omitPartEtag = value; }
    void failNextExactHead() { failNextExactHead = true; }

    private void serve(HttpExchange exchange) throws IOException {
        requests.incrementAndGet();
        try (exchange) {
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if (auth == null || !auth.startsWith("OSS4-HMAC-SHA256")) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            String path = exchange.getRequestURI().getRawPath();
            String query = exchange.getRequestURI().getRawQuery();
            if (query != null && query.startsWith("versioning")) {
                bucketVersioning(exchange);
            } else if (!path.startsWith("/test-bucket/")) {
                exchange.sendResponseHeaders(400, -1);
            } else if (query != null && multipartControl(query)) {
                multipart(exchange, path, query);
            } else if ("PUT".equals(exchange.getRequestMethod()) && query == null) {
                put(exchange, path);
            } else if ("DELETE".equals(exchange.getRequestMethod())) {
                deleteVersion(exchange, path, query);
            } else {
                read(exchange, path, query);
            }
        }
    }

    private static void bucketVersioning(HttpExchange exchange) throws IOException {
        byte[] xml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                .getBytes(StandardCharsets.US_ASCII);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(200, xml.length);
        exchange.getResponseBody().write(xml);
    }

    private void put(HttpExchange exchange, String path) throws IOException {
        String encryption = exchange.getRequestHeaders().getFirst("x-oss-server-side-encryption");
        String kmsKey = exchange.getRequestHeaders().getFirst("x-oss-server-side-encryption-key-id");
        if (!"AES256".equals(encryption) && !("KMS".equals(encryption) && "exact-key".equals(kmsKey))) {
            exchange.sendResponseHeaders(400, -1);
            return;
        }
        // This local protocol fixture retains modest test objects, not a real cloud load benchmark.
        byte[] content = exchange.getRequestBody().readAllBytes();
        var stored = store(path, content, encryption, kmsKey);
        puts.incrementAndGet();
        pauseResponse(path, ResponseKind.PUT);
        var crc = new CRC64();
        crc.update(content, 0, content.length);
        exchange.getResponseHeaders().set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
        // PutObject returns the encryption algorithm; only exact HEAD returns the configured CMK.
        exchange.getResponseHeaders().set("x-oss-server-side-encryption", encryption);
        exchange.getResponseHeaders().set("x-oss-version-id", stored.version());
        exchange.getResponseHeaders().set("ETag", stored.tag());
        exchange.sendResponseHeaders(200, -1);
    }

    private Stored store(String path, byte[] content) {
        return store(path, content, "AES256", null);
    }

    private Stored store(String path, byte[] content, String encryption, String kmsKey) {
        String version = "version-" + versions.incrementAndGet();
        var stored = new Stored(version, content, encryption, kmsKey);
        history.put(path + "#" + version, stored);
        current.put(path, stored);
        return stored;
    }

    private static boolean multipartControl(String query) {
        return Arrays.stream(query.split("&")).anyMatch(value -> value.equals("uploads")
                || value.startsWith("uploads=") || value.startsWith("uploadId="));
    }

    private void multipart(HttpExchange exchange, String path, String query) throws IOException {
        String method = exchange.getRequestMethod();
        var parameters = new java.util.HashMap<String, String>();
        for (String item : query.split("&")) {
            String[] pair = item.split("=", 2);
            parameters.put(pair[0], pair.length == 2 ? pair[1] : "");
        }
        if (parameters.containsKey("uploads") && "POST".equals(method)) {
            if (!"AES256".equals(exchange.getRequestHeaders().getFirst("x-oss-server-side-encryption"))) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            String id = UUID.randomUUID().toString();
            uploads.put(id, new Upload(path, new ConcurrentHashMap<>()));
            multipartInitiations.incrementAndGet();
            pauseResponse(path, ResponseKind.INIT);
            String uploadAck = omitInitiationId ? "" : "<UploadId>" + id + "</UploadId>";
            xml(exchange, "<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>"
                    + objectKey(path) + "</Key>" + uploadAck + "</InitiateMultipartUploadResult>");
            return;
        }
        String id = parameters.get("uploadId");
        if ("POST".equals(method)) multipartCompletions.incrementAndGet();
        var upload = uploads.get(id);
        if (upload == null || !path.equals(upload.path())) {
            exchange.sendResponseHeaders(404, -1);
            return;
        }
        if ("PUT".equals(method)) {
            multipartParts.incrementAndGet();
            byte[] part = exchange.getRequestBody().readAllBytes();
            int number = Integer.parseInt(parameters.get("partNumber"));
            upload.parts().put(number, part);
            pauseResponse(path, ResponseKind.PART);
            var crc = new CRC64();
            crc.update(part, 0, part.length);
            exchange.getResponseHeaders().set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
            if (!omitPartEtag) exchange.getResponseHeaders().set("ETag", partTag(number));
            exchange.sendResponseHeaders(200, -1);
        } else {
            complete(exchange, path, id, upload);
        }
    }

    private void complete(HttpExchange exchange, String path, String id, Upload upload) throws IOException {
        String manifest = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        var combined = new java.io.ByteArrayOutputStream();
        int previous = -1;
        for (var part : new TreeMap<>(upload.parts()).entrySet()) {
            int number = part.getKey();
            int position = manifest.indexOf("<PartNumber>" + number + "</PartNumber>");
            if (position <= previous || !manifest.contains(partTag(number))) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            previous = position;
            combined.write(part.getValue());
        }
        var stored = store(path, combined.toByteArray());
        uploads.remove(id);
        pauseResponse(path, ResponseKind.COMPLETE);
        exchange.getResponseHeaders().set("x-oss-server-side-encryption", "AES256");
        if (!omitCompletionVersion) exchange.getResponseHeaders().set("x-oss-version-id", stored.version());
        xml(exchange, "<CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>"
                + objectKey(path) + "</Key><ETag>" + stored.tag() + "</ETag></CompleteMultipartUploadResult>");
    }

    private static String objectKey(String path) {
        return path.substring("/test-bucket/".length());
    }

    private static String partTag(int number) { return "\"part-" + number + "\""; }

    private static void xml(HttpExchange exchange, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private record Upload(String path, Map<Integer, byte[]> parts) {}

    private static String historyKey(String path, String version) { return path + "#" + version; }

    private void deleteVersion(HttpExchange exchange, String path, String query) throws IOException {
        if (!path.startsWith("/test-bucket/managed/") || query == null || !query.matches("versionId=version-[0-9]+")) {
            exchange.sendResponseHeaders(400, -1);
            return;
        }
        String version = query.substring("versionId=".length());
        var removed = history.remove(historyKey(path, version));
        if (removed != null) current.remove(path, removed);
        exchange.getResponseHeaders().set("x-oss-version-id", version);
        exchange.sendResponseHeaders(204, -1);
    }

    private static void noSuchVersion(HttpExchange exchange) throws IOException {
        byte[] bytes = "<Error><Code>NoSuchVersion</Code><Message>Historical version absent</Message></Error>"
                .getBytes(StandardCharsets.US_ASCII);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(404, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private void read(HttpExchange exchange, String path, String query) throws IOException {
        String historical = query != null && query.startsWith("versionId=")
                ? historyKey(path, query.substring("versionId=".length())) : null;
        recordManagedRead(exchange.getRequestMethod(), path, query, historical);
        Stored stored = query == null ? current.get(path)
                : historical == null || historical.equals(unavailableHistory) ? null : history.get(historical);
        if (stored == null) {
            if (historical != null && "GET".equals(exchange.getRequestMethod())) noSuchVersion(exchange);
            else exchange.sendResponseHeaders(404, -1);
            return;
        }
        if ("HEAD".equals(exchange.getRequestMethod())) {
            if (query != null && failNextExactHead) {
                failNextExactHead = false;
                exchange.sendResponseHeaders(503, -1);
                return;
            }
            metadata(exchange, stored, stored.bytes().length);
            exchange.sendResponseHeaders(200, -1);
            return;
        }
        if (historical != null && "GET".equals(exchange.getRequestMethod())
                && exchange.getRequestHeaders().getFirst("Range") == null) {
            metadata(exchange, stored, stored.bytes().length);
            exchange.sendResponseHeaders(200, stored.bytes().length);
            exchange.getResponseBody().write(stored.bytes());
            return;
        }
        if (!"GET".equals(exchange.getRequestMethod()) || query == null
                || !"standard".equals(exchange.getRequestHeaders().getFirst("x-oss-range-behavior"))) {
            exchange.sendResponseHeaders(400, -1);
            return;
        }
        String[] bounds = exchange.getRequestHeaders().getFirst("Range").substring("bytes=".length()).split("-");
        int start = Integer.parseInt(bounds[0]);
        int end = Integer.parseInt(bounds[1]);
        byte[] slice = Arrays.copyOfRange(stored.bytes(), start, end + 1);
        largestRange.accumulateAndGet(slice.length, Math::max);
        (path.startsWith("/test-bucket/managed/") ? largestManagedRange : largestSourceRange)
                .accumulateAndGet(slice.length, Math::max);
        metadata(exchange, stored, slice.length);
        exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + stored.bytes().length);
        exchange.sendResponseHeaders(206, slice.length);
        exchange.getResponseBody().write(slice);
    }

    private void recordManagedRead(String method, String path, String query, String historical) {
        if (!path.startsWith("/test-bucket/managed/")) return;
        managedReads.incrementAndGet();
        if ("HEAD".equals(method)) {
            if (historical != null) {
                managedExactHeads.merge(historical, 1, Integer::sum);
            } else if (query == null) {
                managedLatestHeads.incrementAndGet();
            }
        }
    }

    private static void metadata(HttpExchange exchange, Stored stored, int length) {
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Length", Integer.toString(length));
        headers.set("Content-Type", "application/octet-stream");
        headers.set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
        headers.set("ETag", stored.tag());
        headers.set("x-oss-server-side-encryption", stored.encryption());
        if (stored.kmsKey() != null) headers.set("x-oss-server-side-encryption-key-id", stored.kmsKey());
        headers.set("x-oss-version-id", stored.version());
    }

    @Override
    public void close() throws Exception {
        server.stop(0);
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("OSS fixture workers did not close");
            }
        } finally {
            authority.close();
        }
    }

    private record Stored(String version, byte[] bytes, String encryption, String kmsKey) {
        String tag() { return "\"" + version + "-tag\""; }
    }
}
