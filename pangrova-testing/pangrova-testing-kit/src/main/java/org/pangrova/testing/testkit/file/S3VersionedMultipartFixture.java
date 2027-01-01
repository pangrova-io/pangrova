package org.pangrova.testing.testkit.file;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestJvmTrustStore;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.zip.CRC32;
import java.util.zip.CheckedOutputStream;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

/**
 * Isolated, file-backed S3 protocol fixture for actual SDK clients and original multipart receipts.
 * No provider SDK dependency, credential resolution, production access or real cloud qualification.
 */
public final class S3VersionedMultipartFixture implements AutoCloseable {
    private static final String FIRST_UPLOAD = "original-upload";
    private static final String FIRST_VERSION = "original-version";
    private static final int COPY_WINDOW = 64 * 1024;
    private final TestTlsAuthority ca;
    private final HttpsServer server;
    private final TrustManagerFactory managers;
    private final Path storage;
    private final String bucket;
    private final String owner;
    private final Map<String, Upload> uploads = new HashMap<>();
    private final Map<String, Stored> current = new HashMap<>();
    private final Map<Revision, Stored> revisions = new HashMap<>();
    private final Map<Revision, Instant> complianceRetention = new HashMap<>();
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final List<String> owners = new CopyOnWriteArrayList<>();
    private final List<Boolean> signed = new CopyOnWriteArrayList<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final List<String> negotiated = new CopyOnWriteArrayList<>();
    private int uploadSequence;
    private int versionSequence;
    private volatile boolean acknowledgeChecksum = true;
    private volatile boolean omitPutVersion;
    private volatile boolean loseRetentionAcknowledgement;
    private volatile String defaultRetentionXml;
    private volatile boolean loseRetainedPutAcknowledgement;

    public void defaultRetentionXml(String value) { defaultRetentionXml = value; }
    public void loseRetainedPutAcknowledgement(boolean value) { loseRetainedPutAcknowledgement = value; }

    private volatile boolean omitCurrentHeadVersion;
    private volatile String ordinaryCurrentReadPrefix;
    private volatile boolean acknowledgeVersion = true;
    private volatile boolean encryptionAvailable = true;
    private volatile long largestRange;

    /** Starts a dedicated actual HTTPS fixture under the caller-owned temporary directory. */
    public S3VersionedMultipartFixture(Path directory, String bucket, String owner) throws Exception {
        this.bucket = bucket;
        this.owner = owner;
        storage = Files.createTempDirectory(directory, "s3-multipart-data-");
        ca = new TestTlsAuthority(directory);
        var identity = ca.issue("reserved-s3", "localhost", false);
        var trust = KeyStore.getInstance("JKS");
        trust.load(null, null);
        try (var cert = Files.newInputStream(ca.root())) {
            trust.setCertificateEntry("test-ca", CertificateFactory.getInstance("X.509").generateCertificate(cert));
        }
        managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(trust);
        server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(ca.root(), identity)));
        server.createContext("/", this::handle);
        server.start();
    }

    /** Actual trusted local HTTPS origin. */
    public String endpoint() { return "https://localhost:" + server.getAddress().getPort(); }

    /** Copy the actual fixture public CA for an isolated process using the official Native trust verifier. */
    public void copyTrustAnchor(Path destination) throws IOException {
        Files.copy(ca.root(), destination);
    }

    /** Test CA trust only; callers create and own their official SDK clients. */
    public TrustManager[] trustManagers() { return managers.getTrustManagers().clone(); }

    /** Isolated JKS store for a test owning the actual provider factory. */
    public void writeTrustStore(Path destination, char[] password) throws Exception {
        TestHttpsEndpoint.writeTrustStore(destination, ca.root(), password);
    }

    /** Configures only this fixture's CA for the duration of an isolated test or dedicated JVM. */
    public TestJvmTrustStore trustInIsolatedJvm() throws Exception {
        Path trust = storage.resolve("provider-client.jks");
        writeTrustStore(trust, "test-fixture".toCharArray());
        return TestJvmTrustStore.install(trust, "test-fixture");
    }

    /** Ordinary SDK request observations, independent of the protocol method counters. */
    public List<Request> requests() { return List.copyOf(requests); }

    /** Independently inspect the fixture's current immutable version inventory. */
    public synchronized List<CurrentObject> currentObjects() {
        return current.entrySet().stream().map(entry -> new CurrentObject(entry.getKey(),
                entry.getValue().version(), entry.getValue().size())).toList();
    }

    public void loseRetentionAcknowledgement(boolean value) { loseRetentionAcknowledgement = value; }

    /** Models an independently retained exact fixture version, never the mutable current key. */
    public synchronized void protectComplianceVersion(String key, String version, Instant retainUntil) {
        var revision = new Revision(key, version);
        if (!revisions.containsKey(revision) || complianceRetention.putIfAbsent(revision, retainUntil) != null) {
            throw new IllegalArgumentException("Compliance retention requires an existing previously unsealed version");
        }
    }

    /** Read fixture-owned bytes using bounded scratch, independent of provider requests. */
    public synchronized Optional<StoredObject> historicalObject(String key, String version) throws IOException {
        var stored = revisions.get(new Revision(key, version));
        if (stored == null) return Optional.empty();
        var digest = Sha256Digests.sha256();
        try (var bytes = Files.newInputStream(stored.file())) {
            byte[] buffer = new byte[COPY_WINDOW];
            for (int count; (count = bytes.read(buffer)) != -1;) digest.update(buffer, 0, count);
        }
        return Optional.of(new StoredObject(stored.size(), java.util.HexFormat.of().formatHex(digest.digest())));
    }

    /** Only temporarily withdraw one version in the isolated test inventory, not a provider DELETE. */
    public synchronized AutoCloseable withdraw(String key, String version) {
        var identity = new Revision(key, version);
        var stored = revisions.remove(identity);
        if (stored == null) throw new IllegalArgumentException("Fixture historical version is unavailable");
        return () -> {
            synchronized (this) {
                if (revisions.putIfAbsent(identity, stored) != null) {
                    throw new IllegalStateException("Fixture historical version was recreated");
                }
            }
        };
    }

    /** Omit only the immediate ordinary PUT receipt, not the exact historical metadata. */
    public void omitPutVersion(boolean value) { omitPutVersion = value; }

    /** Test-only positive current metadata response without an immutable version header. */
    public void omitCurrentHeadVersion(boolean value) { omitCurrentHeadVersion = value; }

    /** Allows ordinary current-object GET only under the explicitly selected test-table object prefix. */
    public void allowOrdinaryCurrentReads(String prefix) {
        if (prefix == null || prefix.isBlank() || prefix.startsWith("/") || !prefix.endsWith("/")) {
            throw new IllegalArgumentException("Ordinary fixture reads require a table object prefix");
        }
        ordinaryCurrentReadPrefix = prefix;
    }

    public record Request(String method, String path, String query, String authorization, long rangeBytes) {}

    public record CurrentObject(String key, String version, long bytes) {}

    public record StoredObject(long bytes, String sha256) {}

    /** Original provider protocol observations, in arrival order. */
    public List<String> calls() { return List.copyOf(calls); }

    /** Observed actual SDK checksum negotiation. */
    public List<String> negotiated() { return List.copyOf(negotiated); }

    /** Positive assertion data for expected-owner propagation on all actual fixture calls. */
    public boolean observedSignedOwner() {
        return !calls.isEmpty() && owners.size() == calls.size() && signed.size() == calls.size()
                && owners.stream().allMatch(owner::equals) && signed.stream().allMatch(Boolean.TRUE::equals);
    }

    /** Number of originally authored immutable fixture versions, not open uploads. */
    public synchronized int completedObjects() { return revisions.size(); }

    /** Largest byte window actually served by the provider fixture. */
    public long largestRangeBytes() { return largestRange; }

    /** Test-only ordinary provider response omission, never a replacement receipt. */
    public void acknowledgeChecksum(boolean value) { acknowledgeChecksum = value; }

    /** Test-only ordinary original completion response omission. */
    public void acknowledgeVersion(boolean value) { acknowledgeVersion = value; }

    /** Test-only independent metadata observation availability. */
    public void encryptionAvailable(boolean value) { encryptionAvailable = value; }

    private synchronized void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            var headers = exchange.getRequestHeaders();
            String query = exchange.getRequestURI().getRawQuery();
            owners.add(headers.getFirst("x-amz-expected-bucket-owner"));
            var authorization = headers.getFirst("Authorization");
            signed.add(authorization != null && authorization.contains("SignedHeaders=")
                    && authorization.contains("x-amz-expected-bucket-owner"));
            var range = headers.getFirst("Range");
            boolean ordinaryOpenRange = range != null && range.endsWith("-")
                    && ordinaryCurrentRead(key(exchange), query);
            long rangeBytes = range == null || ordinaryOpenRange ? 0 : rangeBytes(range);
            requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI().getPath(),
                    query, authorization, rangeBytes));
            if (query != null && query.startsWith("versioning")) {
                calls.add("versioning");
                xml(exchange, 200, "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>");
                return;
            }
            if (query != null && query.startsWith("object-lock")) {
                calls.add("object-lock");
                if (!"GET".equals(exchange.getRequestMethod())
                        || !owner.equals(headers.getFirst("x-amz-expected-bucket-owner"))
                        || defaultRetentionXml == null) {
                    xml(exchange, 403, "<Error><Code>AccessDenied</Code></Error>");
                } else {
                    xml(exchange, 200, defaultRetentionXml);
                }
                return;
            }
            String key = key(exchange);
            switch (operation(exchange.getRequestMethod(), query)) {
                case "put" -> put(exchange, key);
                case "retention-put" -> extendRetention(exchange, key, query);
                case "initiate" -> initiate(exchange, key);
                case "part" -> part(exchange, key, query);
                case "complete" -> complete(exchange, key, query);
                case "head" -> head(exchange, key, query);
                case "range" -> range(exchange, key, query);
                case "abort" -> abort(exchange, key, query);
                case "delete-version" -> deleteVersion(exchange, key, query);
                case "probe" -> probe(exchange, key, query);
                default -> throw new IOException("Unexpected fixture operation");
            }
        }
    }

    private String key(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String root = "/" + bucket + "/";
        if (!path.startsWith(root) || path.length() == root.length()) {
            throw new IOException("Unexpected fixture bucket or empty key");
        }
        return path.substring(root.length());
    }

    private void extendRetention(HttpExchange exchange, String key, String query) throws IOException {
        calls.add("retention-put");
        var identity = new Revision(key, value(query, "versionId"));
        var prior = complianceRetention.get(identity);
        var required = ExactVersionRetentionFixtureBody.read(exchange);
        if (prior == null || !prior.isAfter(Instant.now()) || !required.isAfter(prior)
                || exchange.getRequestHeaders().getFirst("x-amz-bypass-governance-retention") != null) {
            xml(exchange, 403, "<Error><Code>AccessDenied</Code></Error>");
            return;
        }
        complianceRetention.put(identity, required);
        if (!loseRetentionAcknowledgement) exchange.sendResponseHeaders(200, -1);
    }

    private void put(HttpExchange exchange, String key) throws IOException {
        calls.add("put");
        Path file = Files.createTempFile(storage, "put-", ".data");
        try (var output = Files.newOutputStream(file)) {
            S3UploadWire.read(exchange, output);
        }
        var policy = policy(exchange);
        var mode = exchange.getRequestHeaders().getFirst("x-amz-object-lock-mode");
        var until = exchange.getRequestHeaders().getFirst("x-amz-object-lock-retain-until-date");
        var auth = exchange.getRequestHeaders().getFirst("Authorization");
        if ((mode != null || until != null) && (!"COMPLIANCE".equals(mode) || until == null || auth == null
                || !auth.contains("x-amz-object-lock-mode") || !auth.contains("x-amz-object-lock-retain-until-date")
                || !"SHA256".equals(exchange.getRequestHeaders().getFirst("x-amz-sdk-checksum-algorithm")))) {
            throw new IOException("Invalid signed fixed-retention PUT");
        }
        var object = store(key, file, policy);
        if (until != null) {
            complianceRetention.put(new Revision(key, object.version()), Instant.parse(until));
            if (loseRetainedPutAcknowledgement) return;
        }
        metadata(exchange, object);
        if (omitPutVersion) exchange.getResponseHeaders().remove("x-amz-version-id");
        exchange.sendResponseHeaders(200, -1);
    }

    private void initiate(HttpExchange exchange, String key) throws IOException {
        calls.add("initiate");
        var headers = exchange.getRequestHeaders();
        negotiated.add(headers.getFirst("x-amz-checksum-algorithm") + "/"
                + headers.getFirst("x-amz-checksum-type"));
        String id = nextId(FIRST_UPLOAD, ++uploadSequence);
        uploads.put(id, new Upload(key, policy(exchange), new TreeMap<>(),
                "CRC32".equals(headers.getFirst("x-amz-checksum-algorithm"))));
        xml(exchange, 200, "<InitiateMultipartUploadResult><Bucket>" + bucket + "</Bucket><Key>" + key
                + "</Key><UploadId>" + id + "</UploadId></InitiateMultipartUploadResult>");
    }

    private Upload requireUpload(String key, String query) throws IOException {
        var upload = uploads.get(value(query, "uploadId"));
        if (upload == null || !key.equals(upload.key())) throw new IOException("Expected the original fixture upload");
        return upload;
    }

    private void part(HttpExchange exchange, String key, String query) throws IOException {
        var upload = requireUpload(key, query);
        int number = Integer.parseInt(value(query, "partNumber"));
        calls.add("part-" + number);
        negotiated.add(exchange.getRequestHeaders().getFirst("x-amz-sdk-checksum-algorithm"));
        Path data = Files.createTempFile(storage, "part-", ".data");
        var checksum = new CRC32();
        try (var output = new CheckedOutputStream(Files.newOutputStream(data), checksum)) {
            S3UploadWire.read(exchange, output);
        }
        String etag = "\"part-" + number + "\"";
        var encoded = Base64.getEncoder().encodeToString(
                ByteBuffer.allocate(Integer.BYTES).putInt((int) checksum.getValue()).array());
        upload.parts().put(number, new Part(data, etag, encoded));
        var headers = exchange.getResponseHeaders();
        headers.set("ETag", etag);
        if (acknowledgeChecksum) headers.set("x-amz-checksum-crc32", encoded);
        exchange.sendResponseHeaders(200, -1);
    }

    private void complete(HttpExchange exchange, String key, String query) throws IOException {
        var upload = requireUpload(key, query);
        calls.add("complete");
        negotiated.add(exchange.getRequestHeaders().getFirst("x-amz-checksum-type"));
        // The SDK XML writer can escape quotes around the original provider ETag.
        String request = new String(exchange.getRequestBody().readNBytes(16 * 1024), StandardCharsets.UTF_8)
                .replace("&quot;", "\"");
        Path file = Files.createTempFile(storage, "completed-", ".data");
        int position = -1;
        try (var output = Files.newOutputStream(file)) {
            for (var part : upload.parts().entrySet()) {
                position = request.indexOf("<PartNumber>" + part.getKey() + "</PartNumber>", position + 1);
                int start = request.lastIndexOf("<Part>", position);
                int end = request.indexOf("</Part>", position);
                if (start < 0 || end < position) throw new IOException("Missing ordered part");
                var entry = request.substring(start, end);
                if (!entry.contains(part.getValue().etag()) || upload.crc32() && !entry.contains(
                        "<ChecksumCRC32>" + part.getValue().crc32() + "</ChecksumCRC32>")) {
                    throw new IOException("Expected the complete ordered originally acknowledged fixture parts");
                }
                try (var input = Files.newInputStream(part.getValue().file())) {
                    input.transferTo(output);
                }
            }
        }
        var object = store(key, file, upload.policy());
        uploads.remove(value(query, "uploadId"));
        if (acknowledgeVersion) exchange.getResponseHeaders().set("x-amz-version-id", object.version());
        xml(exchange, 200, "<CompleteMultipartUploadResult><Bucket>" + bucket + "</Bucket><Key>" + key
                + "</Key><ETag>" + object.etag() + "</ETag></CompleteMultipartUploadResult>");
    }

    private Stored store(String key, Path file, Encryption policy) throws IOException {
        String version = nextId(FIRST_VERSION, ++versionSequence);
        var object = new Stored(file, Files.size(file), version, "\"complete\"", policy);
        current.put(key, object);
        revisions.put(new Revision(key, version), object);
        return object;
    }

    private static String nextId(String base, int seq) {
        return seq == 1 ? base : base + "-" + seq;
    }

    private void head(HttpExchange exchange, String key, String query) throws IOException {
        var object = object(key, query);
        calls.add("head:" + value(query, "versionId"));
        if (object == null) {
            exchange.sendResponseHeaders(404, -1);
            return;
        }
        metadata(exchange, object);
        var retainedUntil = complianceRetention.get(new Revision(key, object.version()));
        if (retainedUntil != null) {
            exchange.getResponseHeaders().set("x-amz-object-lock-mode", "COMPLIANCE");
            exchange.getResponseHeaders().set("x-amz-object-lock-retain-until-date", retainedUntil.toString());
        }
        if (omitCurrentHeadVersion && value(query, "versionId") == null) {
            exchange.getResponseHeaders().remove("x-amz-version-id");
        }
        exchange.getResponseHeaders().set("Content-Length", Long.toString(object.size()));
        exchange.sendResponseHeaders(200, -1);
    }

    private void range(HttpExchange exchange, String key, String query) throws IOException {
        var object = object(key, query);
        calls.add("range:" + value(query, "versionId"));
        if (object == null) {
            xml(exchange, 404, "<Error><Code>NoSuchVersion</Code></Error>");
            return;
        }
        metadata(exchange, object);
        String range = exchange.getRequestHeaders().getFirst("Range");
        boolean ordinary = ordinaryCurrentRead(key, query);
        if (range == null) {
            if (!ordinary && value(query, "versionId") == null) {
                throw new IOException("Fixture requires an exact version or enabled ordinary read");
            }
            exchange.sendResponseHeaders(200, object.size());
            stream(exchange, object, 0, object.size());
            return;
        }
        String window = range.substring("bytes=".length());
        String[] values = window.split("-", -1);
        if (values.length != 2) throw new IOException("Invalid fixture range");
        long offset = Long.parseLong(values[0]);
        long last = values[1].isEmpty() && ordinary ? object.size() - 1 : Long.parseLong(values[1]);
        if (ordinary) last = Math.min(last, object.size() - 1);
        long remaining = last - offset + 1;
        if (offset < 0 || last >= object.size() || remaining <= 0) throw new IOException("Invalid fixture range");
        largestRange = Math.max(largestRange, remaining);
        exchange.getResponseHeaders().set("Content-Range", "bytes " + offset + "-" + last + "/" + object.size());
        exchange.sendResponseHeaders(206, remaining);
        stream(exchange, object, offset, remaining);
    }

    private static void stream(HttpExchange exchange, Stored object, long offset, long remaining)
            throws IOException {
        try (var input = Files.newInputStream(object.file())) {
            input.skipNBytes(offset);
            byte[] buffer = new byte[COPY_WINDOW];
            while (remaining > 0) {
                int read = input.read(buffer, 0, (int) Math.min(remaining, buffer.length));
                if (read <= 0) throw new IOException("Incomplete test object");
                exchange.getResponseBody().write(buffer, 0, read);
                remaining -= read;
            }
        }
    }

    private boolean ordinaryCurrentRead(String key, String query) {
        String prefix = ordinaryCurrentReadPrefix;
        return prefix != null && key.startsWith(prefix) && value(query, "versionId") == null;
    }

    private Stored object(String key, String query) {
        String version = value(query, "versionId");
        return version == null ? current.get(key) : revisions.get(new Revision(key, version));
    }

    private void deleteVersion(HttpExchange exchange, String key, String query) throws IOException {
        String version = value(query, "versionId");
        calls.add("delete-version:" + version);
        if (!owner.equals(exchange.getRequestHeaders().getFirst("x-amz-expected-bucket-owner"))
                || !key.startsWith("managed/publications/") || version == null || version.isBlank()) {
            xml(exchange, 403, "<Error><Code>AccessDenied</Code></Error>");
            return;
        }
        var removed = revisions.remove(new Revision(key, version));
        if (removed != null) current.remove(key, removed);
        exchange.getResponseHeaders().set("x-amz-version-id", version);
        exchange.sendResponseHeaders(204, -1);
    }

    private void abort(HttpExchange exchange, String key, String query) throws IOException {
        calls.add("abort");
        requireUpload(key, query);
        uploads.remove(value(query, "uploadId"));
        exchange.sendResponseHeaders(204, -1);
    }

    private void probe(HttpExchange exchange, String key, String query) throws IOException {
        calls.add("probe");
        if (uploads.containsKey(value(query, "uploadId"))) {
            requireUpload(key, query);
            xml(exchange, 200, "<ListPartsResult><Bucket>" + bucket + "</Bucket><Key>" + key + "</Key>"
                    + "<UploadId>" + value(query, "uploadId") + "</UploadId><IsTruncated>false</IsTruncated>"
                    + "</ListPartsResult>");
        } else {
            xml(exchange, 404, "<Error><Code>NoSuchUpload</Code></Error>");
        }
    }

    private void metadata(HttpExchange exchange, Stored object) {
        var headers = exchange.getResponseHeaders();
        headers.set("x-amz-version-id", object.version());
        headers.set("ETag", object.etag());
        headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
        if (encryptionAvailable && object.policy().algorithm() != null) {
            headers.set("x-amz-server-side-encryption", object.policy().algorithm());
            if (object.policy().key() != null) {
                headers.set("x-amz-server-side-encryption-aws-kms-key-id", object.policy().key());
            }
        }
    }

    private static Encryption policy(HttpExchange exchange) {
        var headers = exchange.getRequestHeaders();
        return new Encryption(headers.getFirst("x-amz-server-side-encryption"),
                headers.getFirst("x-amz-server-side-encryption-aws-kms-key-id"));
    }

    private static long rangeBytes(String range) throws IOException {
        if (!range.startsWith("bytes=")) throw new IOException("Unexpected fixture Range header");
        String[] bounds = range.substring("bytes=".length()).split("-");
        if (bounds.length != 2) throw new IOException("Unexpected fixture range bounds");
        return Long.parseLong(bounds[1]) - Long.parseLong(bounds[0]) + 1;
    }

    private static String operation(String method, String query) {
        return switch (method) {
            case "HEAD" -> "head";
            case "PUT" -> query != null && Arrays.stream(query.split("&"))
                    .anyMatch(q -> q.equals("retention") || q.startsWith("retention="))
                    ? "retention-put" : value(query, "partNumber") == null ? "put" : "part";
            case "DELETE" -> value(query, "versionId") == null ? "abort" : "delete-version";
            case "POST" -> query.startsWith("uploads") ? "initiate" : "complete";
            case "GET" -> value(query, "uploadId") == null ? "range" : "probe";
            default -> "";
        };
    }

    private static String value(String query, String key) {
        if (query == null) return null;
        return Arrays.stream(query.split("&")).filter(s -> s.startsWith(key + "="))
                .findFirst().map(s -> s.substring(key.length() + 1)).orElse(null);
    }

    private static void xml(HttpExchange exchange, int status, String text) throws IOException {
        byte[] body = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
    }

    private record Encryption(String algorithm, String key) {}

    private record Part(Path file, String etag, String crc32) {}

    private record Upload(String key, Encryption policy, Map<Integer, Part> parts, boolean crc32) {}

    private record Revision(String key, String version) {}

    private record Stored(Path file, long size, String version, String etag, Encryption policy) {}

    @Override public void close() throws IOException {
        server.stop(0);
        ca.close();
    }
}
