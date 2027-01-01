package org.pangrova.testing.testkit.file;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.testing.testkit.enums.OssResponseHoldPhase;

import javax.net.ssl.SSLContext;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamWriter;
import java.io.IOException;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/**
 * Isolated HTTPS object protocol fixture for official OSS SDK users. The client is real; this
 * server is not a cloud service. By default it accepts only versioned metadata/range reads.
 */
public final class OssVersionedObjectFixture implements AutoCloseable {
    private static final int MAX_FIXTURE_OBJECT_BYTES = 32 * 1024 * 1024;
    private final HttpsServer server;
    private final ToLongFunction<byte[]> checksum;
    private final boolean discovery;
    private final boolean retirement;
    private final boolean requireExplicitSse;
    private final Optional<Function<byte[], String>> nativeContentMd5;
    private final AtomicInteger sequence = new AtomicInteger();
    private final Map<Version, byte[]> historical = new ConcurrentHashMap<>();
    private final Map<String, CurrentObject> current = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<Request> requests = new ConcurrentLinkedQueue<>();
    private static final Duration MAX_RESPONSE_HOLD = Duration.ofSeconds(30);
    private final Map<Version, Instant> complianceRetention = new ConcurrentHashMap<>();
    private final AtomicReference<RangedGetHold> responseHold = new AtomicReference<>();
    private volatile String sdkPrefix;
    private volatile boolean omitPutVersion;
    private volatile boolean loseRetentionAcknowledgement;
    private volatile String defaultRetentionXml;
    private volatile boolean loseRetainedPutAcknowledgement;

    public void defaultRetentionXml(String value) { defaultRetentionXml = value; }
    public void loseRetainedPutAcknowledgement(boolean value) { loseRetainedPutAcknowledgement = value; }


    public OssVersionedObjectFixture(SSLContext tls, ToLongFunction<byte[]> checksum) throws IOException {
        this(tls, checksum, false, false, Optional.empty());
    }

    /** Only the metadata-discovery fixture may select current metadata and list the current namespace. */
    public static OssVersionedObjectFixture metadataDiscovery(SSLContext tls, ToLongFunction<byte[]> checksum)
            throws IOException {
        return new OssVersionedObjectFixture(tls, checksum, true, false, Optional.empty());
    }

    /** Opt-in historical exact-version verification and retirement; ordinary fixtures remain range-only. */
    public static OssVersionedObjectFixture exactRetirement(SSLContext tls, ToLongFunction<byte[]> checksum)
            throws IOException {
        return new OssVersionedObjectFixture(tls, checksum, false, true, Optional.empty());
    }

    /**
     * Independent Native ordered-artifact fixture with versioned storage and default bucket encryption.
     * The separate official SDK component suite owns signature verification; this records exact I/O,
     * never retains a presigned bearer, and is not a cloud authorization oracle.
     * The provider-owned checksum callback implements the OSS Content-MD5 transport header;
     * the independent exact-version identity proof remains SHA-256.
     */
    public static OssVersionedObjectFixture nativeArtifacts(SSLContext tls, ToLongFunction<byte[]> checksum,
            Function<byte[], String> contentMd5) throws IOException {
        return new OssVersionedObjectFixture(tls, checksum, false, true, Optional.of(contentMd5));
    }

    private OssVersionedObjectFixture(SSLContext tls, ToLongFunction<byte[]> checksum, boolean discovery,
            boolean retirement, Optional<Function<byte[], String>> nativeContentMd5) throws IOException {
        this(tls, checksum, discovery, retirement, nativeContentMd5, false);
    }

    /** An ordinary original CREATE must send its declared AES256 policy on each actual PUT. */
    public static OssVersionedObjectFixture nativeOrdinary(SSLContext tls, ToLongFunction<byte[]> checksum,
            Function<byte[], String> contentMd5) throws IOException {
        return new OssVersionedObjectFixture(tls, checksum, false, true, Optional.of(contentMd5), true);
    }

    private OssVersionedObjectFixture(SSLContext tls, ToLongFunction<byte[]> checksum, boolean discovery,
            boolean retirement, Optional<Function<byte[], String>> nativeContentMd5, boolean requireExplicitSse)
            throws IOException {
        this.requireExplicitSse = requireExplicitSse;
        this.discovery = discovery;
        this.retirement = retirement;
        this.nativeContentMd5 = nativeContentMd5;
        this.checksum = java.util.Objects.requireNonNull(checksum);
        server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.createContext("/", this::serve);
        server.start();
    }

    /** Opt in to signed ordinary Iceberg SDK metadata IO only in an isolated warehouse directory. */
    public void allowOrdinarySdkIo(String prefix) {
        if (discovery || retirement || nativeContentMd5.isPresent() || requireExplicitSse || sdkPrefix != null
                || !current.isEmpty() || prefix == null || !prefix.matches("/[a-z0-9-]+/([a-zA-Z0-9_-]+/)+")) {
            throw new IllegalArgumentException("Ordinary SDK IO requires a fresh fixture and scoped bucket path");
        }
        sdkPrefix = prefix;
    }

    public String endpoint() { return "https://localhost:" + server.getAddress().getPort(); }
    public List<Request> requests() { return List.copyOf(requests); }
    public void clearRequests() { requests.clear(); }
    public void omitPutVersion(boolean value) { omitPutVersion = value; }
    public List<CurrentObject> currentObjects() { return List.copyOf(current.values()); }

    public void loseRetentionAcknowledgement(boolean value) { loseRetentionAcknowledgement = value; }

    /** Explicit fixture-only fixed retention of an existing exact immutable version. */
    public void protectComplianceVersion(String path, String version, Instant until) {
        var identity = new Version(path, version);
        if (!historical.containsKey(identity) || complianceRetention.putIfAbsent(identity, until) != null) {
            throw new IllegalArgumentException("Compliance fixture requires an existing unsealed version");
        }
    }

    /** Independently observes fixture-stored historical bytes without opening a provider route. */
    public Optional<StoredObject> historicalObject(String path, String version) {
        byte[] bytes = historical.get(new Version(path, version));
        return bytes == null ? Optional.empty() : Optional.of(new StoredObject(bytes.length,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes)));
    }

    /** Fixture-only absence of one exact historical version, independently of the current key. */
    public AutoCloseable withdraw(String path, String version) {
        var key = new Version(path, version);
        byte[] bytes = historical.remove(key);
        if (bytes == null) throw new IllegalArgumentException("Fixture historical version is unavailable");
        return () -> {
            if (historical.putIfAbsent(key, bytes) != null) {
                throw new IllegalStateException("Fixture historical version was recreated");
            }
        };
    }

    private void serve(HttpExchange exchange) throws IOException {
        try (exchange) {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            var scope = requestScope(exchange);
            String query = scope.operationQuery();
            String range = exchange.getRequestHeaders().getFirst("Range");
            boolean sdk = sdkPrefix != null && path.startsWith(sdkPrefix)
                    && (query == null || "HEAD".equals(method) && "objectMeta".equals(query))
                    && !scope.nativeSigned() && scope.authorization() != null
                    && scope.authorization().startsWith("OSS4-HMAC-SHA256 ");
            var object = sdk ? current.get(path) : null;
            int[] bounds = range == null ? null : object == null ? parseRange(range)
                    : sdkRange(range, object.bytes());
            int count = bounds == null ? 0 : bounds[1] - bounds[0] + 1;
            requests.add(new Request(method, path, scope.observedQuery(), scope.authorization(), scope.token(), count));
            if ("GET".equals(method) && query != null && query.startsWith("versioning")) {
                sendXml(exchange, 200, "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>");
            } else if ("GET".equals(method) && query != null && query.startsWith("objectWorm")) {
                if (defaultRetentionXml == null || scope.authorization() == null) {
                    sendXml(exchange, 403, "<Error><Code>AccessDenied</Code></Error>");
                } else {
                    sendXml(exchange, 200, defaultRetentionXml);
                }
            } else if ("GET".equals(method) && query != null
                    && Arrays.stream(query.split("&"))
                            .anyMatch(q -> q.equals("retention") || q.startsWith("retention="))) {
                serveRetention(exchange, path, parameters(query).get("versionId"));
            } else if ("PUT".equals(method) && query != null
                    && Arrays.stream(query.split("&"))
                            .anyMatch(q -> q.equals("retention") || q.startsWith("retention="))) {
                extendRetention(exchange, path, parameters(query).get("versionId"));
            } else if ("PUT".equals(method)) {
                put(exchange, path, scope.nativeSigned(), sdk);
            } else if (retirement && "DELETE".equals(method)) {
                deleteOriginal(exchange, path, query);
            } else if (discovery && "GET".equals(method) && query != null
                    && "2".equals(parameters(query).get("list-type"))) {
                listCurrent(exchange, path, parameters(query));
            } else if (sdk && ("HEAD".equals(method) || "GET".equals(method))) {
                if (object == null) sendXml(exchange, 404, "<Error><Code>NoSuchKey</Code></Error>");
                else read(exchange, method, path, "versionId=" + object.version(), bounds, true);
            } else if (discovery && "HEAD".equals(method) && query == null) {
                var selected = current.get(path);
                if (selected == null) sendXml(exchange, 404, "<Error><Code>NoSuchKey</Code></Error>");
                else read(exchange, method, path, "versionId=" + selected.version(), null, false);
            } else {
                read(exchange, method, path, query, bounds, false);
            }
        }
    }

    private synchronized void extendRetention(HttpExchange exchange, String path, String version) throws IOException {
        var identity = new Version(path, version);
        var prior = complianceRetention.get(identity);
        var required = ExactVersionRetentionFixtureBody.read(exchange);
        if (prior == null || !prior.isAfter(Instant.now()) || !required.isAfter(prior)) {
            sendXml(exchange, 403, "<Error><Code>AccessDenied</Code></Error>");
            return;
        }
        complianceRetention.put(identity, required);
        if (!loseRetentionAcknowledgement) {
            exchange.getResponseHeaders().set("x-oss-version-id", version);
            exchange.sendResponseHeaders(200, -1);
        }
    }

    private void serveRetention(HttpExchange exchange, String path, String version) throws IOException {
        var identity = new Version(path, version);
        if (!historical.containsKey(identity)) {
            sendXml(exchange, 404, "<Error><Code>NoSuchVersion</Code></Error>");
            return;
        }
        var until = complianceRetention.get(identity);
        if (until == null) {
            sendXml(exchange, 200, "<Retention><Mode/><RetainUntilDate/></Retention>");
        } else {
            sendXml(exchange, 200, "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>"
                    + until + "</RetainUntilDate></Retention>");
        }
    }

    private record RequestScope(String operationQuery, String observedQuery, String authorization, String token,
            boolean nativeSigned) {}

    private RequestScope requestScope(HttpExchange exchange) {
        String query = exchange.getRequestURI().getRawQuery();
        var headers = exchange.getRequestHeaders();
        String authorization = headers.getFirst("Authorization");
        var parsed = query == null ? Map.<String, String>of() : parameters(query);
        String version = parsed.get("versionId");
        String exactQuery = version == null ? null : "versionId=" + version;
        boolean signedNative = "OSS4-HMAC-SHA256".equals(parsed.get("x-oss-signature-version"))
                && parsed.containsKey("x-oss-signature");
        if (signedNative) {
            // Native presigned reads and Java SDK writes share a versioned namespace.
            // Never retain a bearer URL or turn a missing revision into a current HEAD.
            if (nativeContentMd5.isEmpty() && (!discovery || version == null || version.isBlank()
                    || !("GET".equals(exchange.getRequestMethod()) || "HEAD".equals(exchange.getRequestMethod())))) {
                throw new IllegalArgumentException("Expected original versioned Native metadata fixture read");
            }
            return new RequestScope(exactQuery, exactQuery, "NATIVE_OSS_PRESIGNED", null, true);
        }
        if (nativeContentMd5.isEmpty()) {
            return new RequestScope(query, query, authorization, headers.getFirst("x-oss-security-token"), false);
        }
        String observed = exactQuery != null || query == null ? exactQuery
                : query.startsWith("versioning") ? "versioning" : "<other>";
        return new RequestScope(query, observed, authorization == null ? null : "JAVA_OSS_SDK", null, false);
    }

    private static Map<String, String> parameters(String query) {
        var result = new HashMap<String, String>();
        for (String pair : query.split("&")) {
            int equals = pair.indexOf('=');
            if (equals >= 0) {
                result.put(URLDecoder.decode(pair.substring(0, equals), StandardCharsets.UTF_8),
                        URLDecoder.decode(pair.substring(equals + 1), StandardCharsets.UTF_8));
            }
        }
        return result;
    }

    /** Small deterministic current listing for the metadata oracle; never claims pagination qualification. */
    private void listCurrent(HttpExchange exchange, String path, Map<String, String> params) throws IOException {
        String bucketPath = path.endsWith("/") ? path : path + "/";
        String prefix = bucketPath + params.getOrDefault("prefix", "");
        var entries = current.values().stream().filter(object -> object.path().startsWith(prefix))
                .sorted(Comparator.comparing(CurrentObject::path)).toList();
        int limit = Integer.parseInt(params.getOrDefault("max-keys", "1000"));
        if (entries.size() > limit || params.containsKey("continuation-token")) {
            throw new IOException("Fixture current listing exceeds its single-page scope");
        }
        var xml = new StringWriter();
        try {
            var writer = XMLOutputFactory.newFactory().createXMLStreamWriter(xml);
            writer.writeStartElement("ListBucketResult");
            element(writer, "IsTruncated", "false");
            for (var object : entries) {
                byte[] bytes = historical.get(new Version(object.path(), object.version()));
                if (bytes == null) throw new IOException("Fixture current version unavailable");
                writer.writeStartElement("Contents");
                element(writer, "Key", object.path().substring(bucketPath.length()));
                element(writer, "LastModified", "2026-11-30T00:00:00.000Z");
                element(writer, "ETag", etag(bytes));
                element(writer, "Size", Integer.toString(object.bytes()));
                writer.writeEndElement();
            }
            writer.writeEndElement();
            writer.close();
        } catch (XMLStreamException failure) {
            throw new IOException("Fixture could not serialize current listing", failure);
        }
        sendXml(exchange, 200, xml.toString());
    }

    private static void element(XMLStreamWriter writer, String tag, String value) throws XMLStreamException {
        writer.writeStartElement(tag);
        writer.writeCharacters(value);
        writer.writeEndElement();
    }

    private void put(HttpExchange exchange, String path, boolean signedNative, boolean sdk) throws IOException {
        byte[] bytes = exchange.getRequestBody().readNBytes(MAX_FIXTURE_OBJECT_BYTES + 1);
        var request = exchange.getRequestHeaders();
        boolean ordinaryEncrypted = "AES256".equals(request.getFirst("x-oss-server-side-encryption"));
        if (bytes.length > MAX_FIXTURE_OBJECT_BYTES || (requireExplicitSse && !ordinaryEncrypted)
                || (signedNative ? !validNativePayload(exchange, bytes) : !ordinaryEncrypted && !sdk)) {
            throw new IOException("Unexpected fixture upload");
        }
        var mode = request.getFirst("x-oss-object-worm-mode");
        var until = request.getFirst("x-oss-object-worm-retain-until-date");
        if ((mode != null || until != null) && (!"COMPLIANCE".equals(mode) || until == null
                || request.getFirst("Authorization") == null)) {
            throw new IOException("Invalid signed fixed-retention PUT");
        }
        String version = "v" + sequence.incrementAndGet();
        historical.put(new Version(path, version), bytes);
        current.put(path, new CurrentObject(path, version, bytes.length));
        if (until != null) {
            complianceRetention.put(new Version(path, version), Instant.parse(until));
            if (loseRetainedPutAcknowledgement) return;
        }
        var response = exchange.getResponseHeaders();
        if (!omitPutVersion) response.set("x-oss-version-id", version);
        response.set("x-oss-server-side-encryption", "AES256");
        response.set("x-oss-hash-crc64ecma", Long.toUnsignedString(checksum.applyAsLong(bytes)));
        response.set("ETag", etag(bytes));
        exchange.sendResponseHeaders(200, -1);
    }

    private boolean validNativePayload(HttpExchange exchange, byte[] bytes) {
        var headers = exchange.getRequestHeaders();
        return "application/octet-stream".equals(headers.getFirst("Content-Type"))
                && Integer.toString(bytes.length).equals(headers.getFirst("Content-Length"))
                && nativeContentMd5.orElseThrow().apply(bytes).equals(headers.getFirst("Content-MD5"));
    }

    private void deleteOriginal(HttpExchange exchange, String path, String query) throws IOException {
        if (query == null || !query.startsWith("versionId=")) {
            sendXml(exchange, 400, "<Error><Code>InvalidArgument</Code></Error>");
            return;
        }
        String version = parameters(query).get("versionId");
        var protectedUntil = complianceRetention.get(new Version(path, version));
        if (protectedUntil != null && Instant.now().isBefore(protectedUntil)) {
            sendXml(exchange, 403, "<Error><Code>AccessDenied</Code></Error>");
            return;
        }
        if (historical.remove(new Version(path, version)) == null) {
            sendXml(exchange, 404, "<Error><Code>NoSuchVersion</Code></Error>");
            return;
        }
        current.computeIfPresent(path, (key, selected) -> selected.version().equals(version) ? null : selected);
        exchange.getResponseHeaders().set("x-oss-version-id", version);
        exchange.getResponseHeaders().set("x-oss-delete-marker", "false");
        exchange.sendResponseHeaders(204, -1);
    }

    private void read(HttpExchange exchange, String method, String path, String query, int[] bounds, boolean sdk)
            throws IOException {
        if (query == null || !query.startsWith("versionId=")) {
            sendXml(exchange, 400, "<Error><Code>InvalidArgument</Code></Error>");
            return;
        }
        String version = query.substring("versionId=".length());
        byte[] bytes = historical.get(new Version(path, version));
        if (bytes == null) {
            sendXml(exchange, 404, "<Error><Code>NoSuchVersion</Code></Error>");
            return;
        }
        var response = exchange.getResponseHeaders();
        response.set("x-oss-version-id", version);
        response.set("x-oss-server-side-encryption", "AES256");
        response.set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
        response.set("ETag", etag(bytes));
        response.set("Content-Type", "application/octet-stream");
        if ("HEAD".equals(method)) {
            response.set("Content-Length", Integer.toString(bytes.length));
            exchange.sendResponseHeaders(200, -1);
        } else if ((retirement || sdk) && "GET".equals(method) && bounds == null) {
            response.set("x-oss-hash-crc64ecma", Long.toUnsignedString(checksum.applyAsLong(bytes)));
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
        } else {
            if (!"GET".equals(method) || bounds == null
                    || !sdk && !"standard".equals(exchange.getRequestHeaders().getFirst("x-oss-range-behavior"))) {
                throw new IOException("Expected exact bounded SDK read");
            }
            int start = bounds[0];
            int end = bounds[1];
            if (start < 0 || end >= bytes.length || end < start) throw new IOException("Unexpected range");
            int count = end - start + 1;
            var hold = responseHold.get();
            if (hold != null) hold.beforeResponse(path, version);
            response.set("Content-Range", "bytes " + start + "-" + end + "/" + bytes.length);
            exchange.sendResponseHeaders(206, count);
            exchange.getResponseBody().write(bytes, start, count);
        }
    }

    private static int[] sdkRange(String range, int bytes) {
        var selected = parseRange(range.endsWith("-") ? range + (bytes - 1) : range);
        selected[1] = Math.min(selected[1], bytes - 1);
        return selected;
    }

    private static int[] parseRange(String range) {
        String[] bounds = range.substring("bytes=".length()).split("-");
        return new int[]{Integer.parseInt(bounds[0]), Integer.parseInt(bounds[1])};
    }

    private static String etag(byte[] bytes) {
        return "\"" + Integer.toHexString(Arrays.hashCode(bytes)) + "\"";
    }

    private static void sendXml(HttpExchange exchange, int status, String xml) throws IOException {
        byte[] bytes = xml.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        if ("HEAD".equals(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    /** Withholds one exact successful 206 response on this isolated server only. */
    public RangedGetHold holdNextRangedGet(String path, String version) {
        var selected = new Version(path, version);
        if (!historical.containsKey(selected)) {
            throw new IllegalArgumentException("No exact historical fixture object to hold");
        }
        var hold = new RangedGetHold(selected);
        if (!responseHold.compareAndSet(null, hold)) {
            throw new IllegalStateException("An OSS response hold is already installed");
        }
        return hold;
    }

    /** A single bounded response observation with deterministic release. */
    public final class RangedGetHold implements AutoCloseable {
        private final Version selected;
        private final AtomicBoolean entered = new AtomicBoolean();
        private final AtomicReference<OssResponseHoldPhase> phase = new AtomicReference<>(OssResponseHoldPhase.HELD);
        private volatile long enteredNanos;
        private final CountDownLatch response = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private RangedGetHold(Version selected) { this.selected = selected; }

        private void beforeResponse(String path, String version) throws IOException {
            if (!selected.equals(new Version(path, version)) || !entered.compareAndSet(false, true)) return;
            enteredNanos = System.nanoTime();
            response.countDown();
            try {
                if (!release.await(MAX_RESPONSE_HOLD.toMillis(), TimeUnit.MILLISECONDS)
                        && phase.compareAndSet(OssResponseHoldPhase.HELD, OssResponseHoldPhase.TIMED_OUT)) {
                    throw new IOException("Timed out withholding original OSS range response");
                }
            } catch (InterruptedException interrupted) {
                phase.compareAndSet(OssResponseHoldPhase.HELD, OssResponseHoldPhase.CLOSED_EARLY);
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while withholding original OSS range response", interrupted);
            }
        }

        /** Waits for the exact historical request to enter the bounded response hold. */
        public void requireProviderResponse(Duration timeout) throws InterruptedException {
            if (!response.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Original OSS range GET never entered the response hold");
            }
        }

        /** Records that the test, rather than teardown or the watchdog, released the held response. */
        public void releaseBeforeDeadline() {
            try {
                if (response.getCount() != 0 || System.nanoTime() - enteredNanos >= MAX_RESPONSE_HOLD.toNanos()
                        || !phase.compareAndSet(OssResponseHoldPhase.HELD, OssResponseHoldPhase.RELEASED)) {
                    throw new IllegalStateException("Original OSS response was not held through cancellation");
                }
            } finally {
                close();
            }
        }

        @Override public void close() {
            phase.compareAndSet(OssResponseHoldPhase.HELD, OssResponseHoldPhase.CLOSED_EARLY);
            release.countDown();
            responseHold.compareAndSet(this, null);
        }
    }

    @Override public void close() {
        var hold = responseHold.getAndSet(null);
        if (hold != null) hold.close();
        server.stop(0);
    }

    private record Version(String path, String version) {}

    public record CurrentObject(String path, String version, int bytes) {}

    public record StoredObject(int bytes, String sha256) {}

    public record Request(String method, String path, String query, String authorization, String token, int bytes) {}
}
