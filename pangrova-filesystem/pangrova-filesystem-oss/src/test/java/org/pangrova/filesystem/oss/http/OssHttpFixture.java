package org.pangrova.filesystem.oss.http;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.filesystem.oss.client.OssStorageSettings;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/** Actual SDK/TLS/HTTP protocol fixture. Its object map is not an Alibaba Cloud OSS qualification. */
final class OssHttpFixture implements AutoCloseable {
    final Map<String, Stored> objects = new ConcurrentHashMap<>();
    final Map<String, Stored> immutableVersions = new ConcurrentHashMap<>();
    final AtomicInteger deletes = new AtomicInteger();
    volatile boolean versionedMode;
    volatile boolean filePlaneMode;
    volatile boolean blobMultipartMode;
    volatile boolean forgedRangeStatus;
    volatile boolean ignoreExactDelete;
    volatile boolean absentDeleteMarker;
    volatile String missingVersionCode = "NoSuchVersion";
    final Map<String, Map<Integer, byte[]>> multipart = new ConcurrentHashMap<>();
    private final Map<String, MultipartAdmission> multipartAdmissions = new ConcurrentHashMap<>();
    final AtomicInteger multipartInitiations = new AtomicInteger();
    final AtomicInteger multipartParts = new AtomicInteger();
    final AtomicInteger multipartCompletions = new AtomicInteger();
    volatile String lastCompletionBody;
    volatile String lastCompletedUpload;
    volatile boolean omitMultipartCompletionVersion;
    volatile boolean loseMultipartCompletionResponse;
    final AtomicInteger abortedUploads = new AtomicInteger();
    final AtomicInteger abortRequests = new AtomicInteger();
    final AtomicInteger multipartProbes = new AtomicInteger();
    volatile int multipartAbortStatus = 204;
    volatile int multipartPartFailureNumber;
    volatile String multipartAbortCode;
    volatile boolean retainMultipart;
    volatile boolean loseAbortResponse;
    volatile int multipartProbeStatus;
    volatile String multipartProbeCode;
    volatile MultipartControl lastAbort;
    volatile MultipartControl lastProbe;
    volatile String deleteVersion;
    volatile int exactDeleteStatus = 204;
    volatile String exactDeleteCode;
    volatile boolean loseExactDeleteResponse;

    record ExactGet(String version, String range) {}

    final ConcurrentLinkedQueue<ExactGet> exactGets = new ConcurrentLinkedQueue<>();
    final AtomicInteger exactGetRequests = new AtomicInteger();

    record ListRequest(String token, int maxKeys, int responseBytes) {}

    final ConcurrentLinkedQueue<ListRequest> listRequests = new ConcurrentLinkedQueue<>();
    volatile int listErrorStatus;
    volatile String listResponse;
    volatile String lastExactGetVersion;
    final AtomicInteger puts = new AtomicInteger();
    final AtomicInteger gets = new AtomicInteger();
    final AtomicInteger heads = new AtomicInteger();
    final Map<String, String> fixedRetention = new ConcurrentHashMap<>();
    final AtomicInteger retentionReads = new AtomicInteger();
    volatile String lastRetentionVersion;

    final AtomicInteger versions = new AtomicInteger();
    final URI endpoint;
    volatile String versioning;
    volatile int errorStatus;
    volatile String errorCode;
    volatile String putVersion;
    volatile String duplicatePutVersion;
    volatile int putStatus = 200;
    volatile boolean omitPutEncryption;
    volatile boolean wrongStoredKmsKey;
    volatile boolean streamPut;
    volatile long streamedBytes;
    volatile String streamedSha256;
    volatile int headErrorStatus;
    volatile String lastHeadVersion;
    volatile String lastHeadAuthorization;
    volatile boolean badUploadCrc;
    volatile Runnable onVersioning;
    volatile PutEvidence lastPut;
    volatile BodyBlock bodyBlock;
    volatile BodyBlock rangeBodyBlock;
    volatile BodyBlock headerBlock;
    volatile String headerBlockPath;
    volatile BodyBlock controlBlock;
    volatile BodyBlock retentionHeadBlock;
    volatile BodyBlock retentionBodyBlock;
    volatile BodyBlock putAckBlock;
    volatile long retentionHeadDelayMillis;
    private TestTlsAuthority authority;
    private HttpsServer server;
    private final ExecutorService executor = ManagedExecutorFactory.newFixedThreadPool("oss-http-fixture", 2);

    OssHttpFixture(Path directory) throws Exception {
        this(directory, "localhost");
    }

    OssHttpFixture(Path directory, String hostname) throws Exception {
        try {
            authority = new TestTlsAuthority(directory);
            var identity = authority.issue("oss", hostname, false);
            SSLContext serverTls = serverContext(identity);
            String listenHost = "localhost".equals(hostname) ? hostname : "127.0.0.1";
            server = HttpsServer.create(new InetSocketAddress(listenHost, 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(serverTls));
            server.setExecutor(executor);
            server.createContext("/", this::serve);
            server.start();
            endpoint = URI.create("https://" + hostname + ":" + server.getAddress().getPort());
        } catch (Exception | Error failure) {
            try {
                close();
            } catch (Exception | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    void reset() {
        if (bodyBlock != null) bodyBlock.close();
        if (rangeBodyBlock != null) rangeBodyBlock.close();
        if (headerBlock != null) headerBlock.close();
        if (controlBlock != null) controlBlock.close();
        if (retentionHeadBlock != null) retentionHeadBlock.close();
        if (retentionBodyBlock != null) retentionBodyBlock.close();
        if (putAckBlock != null) putAckBlock.close();
        objects.clear();
        immutableVersions.clear();
        deletes.set(0);
        versionedMode = false;
        filePlaneMode = false;
        blobMultipartMode = false;
        forgedRangeStatus = false;
        ignoreExactDelete = false;
        absentDeleteMarker = false;
        missingVersionCode = "NoSuchVersion";
        multipart.clear();
        multipartAdmissions.clear();
        multipartInitiations.set(0);
        multipartParts.set(0);
        multipartCompletions.set(0);
        lastCompletionBody = null;
        lastCompletedUpload = null;
        omitMultipartCompletionVersion = false;
        loseMultipartCompletionResponse = false;
        abortedUploads.set(0);
        abortRequests.set(0);
        multipartProbes.set(0);
        multipartAbortStatus = 204;
        multipartPartFailureNumber = 0;
        multipartAbortCode = null;
        retainMultipart = false;
        loseAbortResponse = false;
        multipartProbeStatus = 0;
        multipartProbeCode = null;
        lastAbort = null;
        lastProbe = null;
        deleteVersion = null;
        exactDeleteStatus = 204;
        exactDeleteCode = null;
        loseExactDeleteResponse = false;
        exactGetRequests.set(0);
        exactGets.clear();
        listRequests.clear();
        listErrorStatus = 0;
        listResponse = null;
        lastExactGetVersion = null;
        puts.set(0);
        gets.set(0);
        heads.set(0);
        fixedRetention.clear();
        retentionReads.set(0);
        lastRetentionVersion = null;
        versions.set(0);
        versioning = null;
        errorStatus = 0;
        errorCode = null;
        putVersion = null;
        duplicatePutVersion = null;
        putStatus = 200;
        omitPutEncryption = false;
        wrongStoredKmsKey = false;
        streamPut = false;
        streamedBytes = 0;
        streamedSha256 = null;
        headErrorStatus = 0;
        lastHeadVersion = null;
        lastHeadAuthorization = null;
        badUploadCrc = false;
        onVersioning = null;
        lastPut = null;
        bodyBlock = null;
        rangeBodyBlock = null;
        headerBlock = null;
        headerBlockPath = null;
        controlBlock = null;
        retentionHeadBlock = null;
        retentionBodyBlock = null;
        putAckBlock = null;
        retentionHeadDelayMillis = 0;
    }

    OssStorageSettings settings(OssStorageSettings.Encryption encryption) {
        return new OssStorageSettings("test-bucket", "cn-hangzhou", endpoint, "files", encryption,
                true, Duration.ofSeconds(1), Duration.ofSeconds(5));
    }

    private void serve(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (exchange.getRequestURI().getRawQuery() != null
                    && exchange.getRequestURI().getRawQuery().contains("versioning")) {
                sendVersioning(exchange);
                return;
            }
            String key = exchange.getRequestURI().getPath();
            String query = exchange.getRequestURI().getRawQuery();
            if ((filePlaneMode || blobMultipartMode) && serveFileControl(exchange, key, query)) return;
            if ("PUT".equals(exchange.getRequestMethod())) {
                put(exchange, key);
                return;
            }
            String version = queryValue(query, "versionId");
            if (versionedMode && version != null && "DELETE".equals(exchange.getRequestMethod())) {
                exactDelete(exchange, key, version);
                return;
            }
            recordExactGet(exchange, version);
            Stored object = versionedMode && version != null
                    ? immutableVersions.get(key + "#" + version) : objects.get(key);
            if (object == null) {
                missingObject(exchange, version);
                return;
            }
            serveStored(exchange, object, version);
        }
    }

    /** SDK header and presigned exact-version requests may have different query ordering. */
    private static String queryValue(String query, String name) {
        if (query == null) return null;
        for (String component : query.split("&")) {
            String[] pair = component.split("=", 2);
            if (pair[0].equals(name) && pair.length == 2) {
                return java.net.URLDecoder.decode(pair[1], StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private void recordExactGet(HttpExchange exchange, String version) {
        if (versionedMode && version != null && "GET".equals(exchange.getRequestMethod())) {
            exactGetRequests.incrementAndGet();
            exactGets.add(new ExactGet(version, exchange.getRequestHeaders().getFirst("Range")));
            lastExactGetVersion = version;
        }
    }

    private void sendVersioning(HttpExchange exchange) throws IOException {
        versions.incrementAndGet();
        if (onVersioning != null) onVersioning.run();
        BodyBlock block = controlBlock;
        if (block != null) {
            exchange.sendResponseHeaders(200, 64 * 1024 + 2);
            exchange.getResponseBody().write(new byte[1024]);
            exchange.getResponseBody().flush();
            block.awaitRelease();
            return;
        }
        String status = versioning == null ? "" : "<Status>" + versioning + "</Status>";
        send(exchange, 200, "<VersioningConfiguration>" + status + "</VersioningConfiguration>");
    }

    private void serveStored(HttpExchange exchange, Stored object, String version) throws IOException {
        if ("HEAD".equals(exchange.getRequestMethod())) {
            heads.incrementAndGet();
            lastHeadVersion = version;
            lastHeadAuthorization = exchange.getRequestHeaders().getFirst("Authorization");
            var retentionHeader = retentionHeadBlock;
            if (retentionHeader != null) retentionHeader.awaitRelease();
            if (retentionHeadDelayMillis > 0) {
                try {
                    TimeUnit.MILLISECONDS.sleep(retentionHeadDelayMillis);
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }
            }
            if (headErrorStatus != 0) {
                exchange.sendResponseHeaders(headErrorStatus, -1);
                return;
            }
            setStoredHeaders(exchange, object);
            exchange.sendResponseHeaders(200, -1);
        } else {
            setStoredHeaders(exchange, object);
            gets.incrementAndGet();
            var beforeHeaders = headerBlock;
            if (beforeHeaders != null && exchange.getRequestURI().getPath().equals(headerBlockPath)) {
                beforeHeaders.awaitRelease();
            }
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (filePlaneMode && range != null) {
                if (!"standard".equals(exchange.getRequestHeaders().getFirst("x-oss-range-behavior"))) {
                    throw new IOException("OSS bounded range requires standard behavior");
                }
                String[] bounds = range.substring("bytes=".length()).split("-");
                int start = Integer.parseInt(bounds[0]);
                int end = Integer.parseInt(bounds[1]);
                byte[] slice = Arrays.copyOfRange(object.bytes(), start, end + 1);
                exchange.getResponseHeaders().set("Content-Length", Integer.toString(slice.length));
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + end + "/" + object.length());
                exchange.sendResponseHeaders(forgedRangeStatus ? 200 : 206, slice.length);
                BodyBlock blockedRange = rangeBodyBlock;
                if (blockedRange != null) blockedRange.awaitRelease();
                exchange.getResponseBody().write(slice);
                return;
            }
            exchange.sendResponseHeaders(200, object.length() == 0 ? -1 : object.length());
            BodyBlock block = bodyBlock;
            if (block != null) block.awaitRelease();
            exchange.getResponseBody().write(object.bytes());
        }
    }

    private static void setStoredHeaders(HttpExchange exchange, Stored object) throws IOException {
        object.metadata().forEach((name, value) -> exchange.getResponseHeaders().set("x-oss-meta-" + name, value));
        exchange.getResponseHeaders().set("Content-Length", Long.toString(object.length()));
        exchange.getResponseHeaders().set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
        exchange.getResponseHeaders().set("ETag", etag(object.bytes()));
        exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
        if (object.encryption() != null) {
            exchange.getResponseHeaders().set("x-oss-server-side-encryption", object.encryption());
        }
        if (object.kmsKey() != null) {
            exchange.getResponseHeaders().set("x-oss-server-side-encryption-key-id", object.kmsKey());
        }
        if (object.version() != null) exchange.getResponseHeaders().set("x-oss-version-id", object.version());
    }

    private void exactDelete(HttpExchange exchange, String key, String version) throws IOException {
        deletes.incrementAndGet();
        if (!ignoreExactDelete && (exactDeleteStatus == 204 || exactDeleteStatus >= 500)) {
            immutableVersions.remove(key + "#" + version);
        }
        if (loseExactDeleteResponse) return;
        if (exactDeleteStatus != 204) {
            error(exchange, exactDeleteStatus, exactDeleteCode);
            return;
        }
        exchange.getResponseHeaders().set("x-oss-version-id", deleteVersion == null ? version : deleteVersion);
        exchange.sendResponseHeaders(204, -1);
    }

    private void missingObject(HttpExchange exchange, String version) throws IOException {
        if (absentDeleteMarker) exchange.getResponseHeaders().set("x-oss-delete-marker", "true");
        error(exchange, 404, version == null ? "NoSuchKey" : missingVersionCode);
    }

    private void put(HttpExchange exchange, String key) throws IOException {
        puts.incrementAndGet();
        var headers = exchange.getRequestHeaders();
        lastPut = new PutEvidence(key, headers.getFirst("Authorization"), headers.getFirst("x-oss-forbid-overwrite"),
                headers.getFirst("Content-Md5"), headers.getFirst("Content-Length"));
        if (streamPut) {
            streamPut(exchange);
            return;
        }
        byte[] content = exchange.getRequestBody().readAllBytes();
        if (errorStatus != 0) {
            error(exchange, errorStatus, errorCode);
            return;
        }
        if (!versionedMode && objects.containsKey(key)) {
            error(exchange, 409, "FileAlreadyExists");
            return;
        }
        String expectedMd5 = contentMd5(content);
        if ((!filePlaneMode || lastPut.md5() != null) && !expectedMd5.equals(lastPut.md5())
                || (!versionedMode && !"true".equals(lastPut.forbidOverwrite()))) {
            error(exchange, 400, "InvalidArgument");
            return;
        }
        var stored = new Stored(content, content.length,
                filePlaneMode ? Map.of() : Map.of("sha256", headers.getFirst("x-oss-meta-sha256"),
                        "size", headers.getFirst("x-oss-meta-size")),
                headers.getFirst("x-oss-server-side-encryption"), wrongStoredKmsKey
                        ? "wrong-key" : headers.getFirst("x-oss-server-side-encryption-key-id"), putVersion);
        objects.put(key, stored);
        if (versionedMode && putVersion != null) immutableVersions.put(key + "#" + putVersion, stored);
        var crc = new CRC64();
        crc.update(content, 0, content.length);
        sendPutAcknowledgement(exchange, etag(content), crc);
    }

    private void streamPut(HttpExchange exchange) throws IOException {
        var crc = new CRC64();
        var sha = org.pangrova.common.crypto.Sha256Digests.sha256();
        var buffer = new byte[64 * 1024];
        long bytes = 0;
        int count;
        while ((count = exchange.getRequestBody().read(buffer)) != -1) {
            crc.update(buffer, 0, count);
            sha.update(buffer, 0, count);
            bytes += count;
        }
        streamedBytes = bytes;
        streamedSha256 = HexFormat.of().formatHex(sha.digest());
        // Reserved PUT does not use ETag as authority. SDK validates the original CRC.
        sendPutAcknowledgement(exchange, "\"stream-ack\"", crc);
    }

    private void sendPutAcknowledgement(HttpExchange exchange, String etag, CRC64 crc) throws IOException {
        if (putAckBlock != null) putAckBlock.awaitRelease();
        var headers = exchange.getResponseHeaders();
        if (putVersion != null) headers.set("x-oss-version-id", putVersion);
        if (duplicatePutVersion != null) headers.add("x-oss-version-id", duplicatePutVersion);
        if (!omitPutEncryption) {
            headers.set("x-oss-server-side-encryption",
                    exchange.getRequestHeaders().getFirst("x-oss-server-side-encryption"));
        }
        headers.set("ETag", etag);
        headers.set("x-oss-hash-crc64ecma", badUploadCrc ? "0" : Long.toUnsignedString(crc.getValue()));
        exchange.sendResponseHeaders(putStatus, -1);
    }

    private boolean serveFileControl(HttpExchange exchange, String key, String query) throws IOException {
        if (query == null) return false;
        String method = exchange.getRequestMethod();
        Map<String, String> params = new java.util.HashMap<>();
        for (String component : query.split("&")) {
            String[] pair = component.split("=", 2);
            params.put(pair[0], pair.length == 2 ? java.net.URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : "");
        }
        if (params.containsKey("retention") && "GET".equals(method)) {
            serveRetention(exchange, key, params.get("versionId"));
            return true;
        }
        if (params.containsKey("uploads") && "POST".equals(method)) {
            initiateMultipart(exchange, key);
            return true;
        }
        if (params.containsKey("uploadId")) {
            String id = params.get("uploadId");
            if ("POST".equals(method)) multipartCompletions.incrementAndGet();
            var parts = multipart.get(id);
            if ("DELETE".equals(method)) {
                multipartAbort(exchange, key, id, parts != null);
                return true;
            }
            if ("GET".equals(method)) {
                multipartProbe(exchange, key, id, params.get("max-parts"), parts != null);
                return true;
            }
            if (parts == null) {
                error(exchange, 404, "NoSuchUpload");
                return true;
            }
            var admitted = multipartAdmissions.get(id);
            if (admitted == null || !admitted.key().equals(key)) {
                error(exchange, 404, "NoSuchUpload");
                return true;
            }
            if ("PUT".equals(method)) {
                uploadMultipartPart(exchange, parts, Integer.parseInt(params.get("partNumber")));
            } else {
                completeFileMultipart(exchange, key, id, parts, admitted);
            }
            return true;
        }
        if (params.containsKey("list-type")) {
            listObjects(exchange, params);
            return true;
        }
        return false;
    }

    private void serveRetention(HttpExchange exchange, String key, String version) throws IOException {
        retentionReads.incrementAndGet();
        lastRetentionVersion = version;
        String identity = key + "#" + version;
        if (!immutableVersions.containsKey(identity)) {
            error(exchange, 404, "NoSuchVersion");
            return;
        }
        String retained = fixedRetention.get(identity);
        if (retained == null) {
            send(exchange, 200, "<Retention><Mode/><RetainUntilDate/></Retention>");
            return;
        }
        String body = "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>"
                + retained + "</RetainUntilDate></Retention>";
        var block = retentionBodyBlock;
        if (block == null) {
            send(exchange, 200, body);
        } else {
            byte[] encoded = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            exchange.sendResponseHeaders(200, encoded.length);
            int half = encoded.length / 2;
            exchange.getResponseBody().write(encoded, 0, half);
            exchange.getResponseBody().flush();
            block.awaitRelease();
            exchange.getResponseBody().write(encoded, half, encoded.length - half);
        }
    }

    private void listObjects(HttpExchange exchange, Map<String, String> params) throws IOException {
        String prefix = "/test-bucket/" + params.getOrDefault("prefix", "");
        int limit = Integer.parseInt(params.getOrDefault("max-keys", "1000"));
        String token = params.get("continuation-token");
        if (listResponse != null) {
            listRequests.add(new ListRequest(token, limit, listResponse.getBytes(StandardCharsets.UTF_8).length));
            send(exchange, 200, listResponse);
            return;
        }
        if (listErrorStatus != 0) {
            listRequests.add(new ListRequest(token, limit, 0));
            error(exchange, listErrorStatus, "ServiceUnavailable");
            return;
        }
        String cursorPrefix = "listing+cursor/";
        int start = token == null ? 0 : Integer.parseInt(token.substring(cursorPrefix.length()));
        var selected = objects.entrySet().stream().filter(entry -> entry.getKey().startsWith(prefix))
                .sorted(Map.Entry.comparingByKey()).toList();
        int end = Math.min(start + limit, selected.size());
        StringBuilder xml = new StringBuilder("<ListBucketResult><IsTruncated>")
                .append(end < selected.size()).append("</IsTruncated>");
        if (end < selected.size()) {
            xml.append("<NextContinuationToken>").append(cursorPrefix).append(end).append("</NextContinuationToken>");
        }
        for (var entry : selected.subList(start, end)) {
            var obj = entry.getValue();
            xml.append("<Contents><Key>").append(entry.getKey().substring("/test-bucket/".length()))
                    .append("</Key><LastModified>2026-11-30T00:00:00.000Z</LastModified><ETag>")
                    .append(etag(obj.bytes())).append("</ETag><Size>").append(obj.length())
                    .append("</Size></Contents>");
        }
        String body = xml.append("</ListBucketResult>").toString();
        listRequests.add(new ListRequest(token, limit, body.getBytes(StandardCharsets.UTF_8).length));
        send(exchange, 200, body);
    }

    private void initiateMultipart(HttpExchange exchange, String key) throws IOException {
        var headers = exchange.getRequestHeaders();
        if (blobMultipartMode && !"true".equals(headers.getFirst("x-oss-forbid-overwrite"))) {
            error(exchange, 400, "InvalidArgument");
            return;
        }
        String id = UUID.randomUUID().toString();
        multipart.put(id, new ConcurrentHashMap<>());
        multipartInitiations.incrementAndGet();
        multipartAdmissions.put(id, new MultipartAdmission(key,
                headers.getFirst("x-oss-server-side-encryption"),
                headers.getFirst("x-oss-server-side-encryption-key-id"),
                blobMultipartMode ? Map.of("sha256", headers.getFirst("x-oss-meta-sha256"),
                        "size", headers.getFirst("x-oss-meta-size")) : Map.of()));
        send(exchange, 200, "<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>"
                + multipartObjectKey(key) + "</Key><UploadId>" + id + "</UploadId></InitiateMultipartUploadResult>");
    }

    private static String contentMd5(byte[] bytes) throws IOException {
        try {
            return Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException failure) {
            throw new IOException(failure);
        }
    }

    private void uploadMultipartPart(HttpExchange exchange, Map<Integer, byte[]> parts, int number) throws IOException {
        multipartParts.incrementAndGet();
        byte[] bytes = exchange.getRequestBody().readAllBytes();
        if (blobMultipartMode) {
            String expectedMd5 = contentMd5(bytes);
            if (!expectedMd5.equals(exchange.getRequestHeaders().getFirst("Content-MD5"))) {
                error(exchange, 400, "InvalidDigest");
                return;
            }
        }
        if (number == multipartPartFailureNumber) {
            error(exchange, 503, "ServiceUnavailable");
            return;
        }
        parts.put(number, bytes);
        exchange.getResponseHeaders().set("ETag", etag(bytes));
        var crc = new CRC64();
        crc.update(bytes, 0, bytes.length);
        exchange.getResponseHeaders().set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
        exchange.sendResponseHeaders(200, -1);
    }

    private record MultipartAdmission(String key, String encryption, String kmsKey,
                                      Map<String, String> metadata) {}

    private static String multipartObjectKey(String key) {
        return URI.create(key).getPath().substring("/test-bucket/".length())
                .replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }

    private void completeFileMultipart(HttpExchange exchange, String key, String id,
            Map<Integer, byte[]> parts, MultipartAdmission admitted) throws IOException {
        lastCompletedUpload = id;
        lastCompletionBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        if (blobMultipartMode && !"true".equals(exchange.getRequestHeaders().getFirst("x-oss-forbid-overwrite"))) {
            error(exchange, 400, "InvalidArgument");
            return;
        }
        var buffer = new java.io.ByteArrayOutputStream();
        for (var part : new java.util.TreeMap<>(parts).entrySet()) {
            if (blobMultipartMode && (!lastCompletionBody.contains("<PartNumber>" + part.getKey() + "</PartNumber>")
                    || !lastCompletionBody.contains(etag(part.getValue())))) {
                error(exchange, 400, "InvalidPart");
                return;
            }
            buffer.write(part.getValue());
        }
        byte[] data = buffer.toByteArray();
        var stored = new Stored(data, data.length, admitted.metadata(), admitted.encryption(),
                wrongStoredKmsKey ? "wrong-key" : admitted.kmsKey(), putVersion);
        if (blobMultipartMode) {
            if (objects.putIfAbsent(key, stored) != null) {
                error(exchange, 409, "FileAlreadyExists");
                return;
            }
        } else {
            objects.put(key, stored);
            immutableVersions.put(key + "#" + putVersion, stored);
        }
        multipart.remove(id);
        multipartAdmissions.remove(id);
        if (loseMultipartCompletionResponse) return;
        if (!omitMultipartCompletionVersion && putVersion != null) {
            exchange.getResponseHeaders().set("x-oss-version-id", putVersion);
        }
        exchange.getResponseHeaders().set("x-oss-server-side-encryption", admitted.encryption());
        send(exchange, 200, "<CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>"
                + multipartObjectKey(key) + "</Key><ETag>" + etag(data) + "</ETag></CompleteMultipartUploadResult>");
    }

    private void multipartAbort(HttpExchange exchange, String key, String id, boolean exists) throws IOException {
        abortRequests.incrementAndGet();
        lastAbort = new MultipartControl(key, id, null, exchange.getRequestHeaders().getFirst("Authorization"));
        if (!exists) {
            error(exchange, 404, "NoSuchUpload");
            return;
        }
        if (!retainMultipart && (multipartAbortStatus == 204 || multipartAbortStatus >= 500)) {
            multipart.remove(id);
            multipartAdmissions.remove(id);
            abortedUploads.incrementAndGet();
        }
        if (loseAbortResponse) return;
        if (multipartAbortStatus == 204) {
            exchange.sendResponseHeaders(204, -1);
        } else {
            error(exchange, multipartAbortStatus, multipartAbortCode);
        }
    }

    private void multipartProbe(HttpExchange exchange, String key, String id, String maxParts, boolean exists)
            throws IOException {
        multipartProbes.incrementAndGet();
        lastProbe = new MultipartControl(key, id, maxParts, exchange.getRequestHeaders().getFirst("Authorization"));
        if (multipartProbeStatus != 0) {
            error(exchange, multipartProbeStatus, multipartProbeCode);
        } else if (!exists) {
            error(exchange, 404, "NoSuchUpload");
        } else {
            send(exchange, 200, "<ListPartsResult><Bucket>test-bucket</Bucket><Key>" + key
                    + "</Key><UploadId>" + id + "</UploadId><MaxParts>1</MaxParts><IsTruncated>false</IsTruncated>"
                    + "</ListPartsResult>");
        }
    }

    record MultipartControl(String key, String uploadId, String maxParts, String authorization) { }


    private static String etag(byte[] bytes) {
        return "\"" + Integer.toHexString(Arrays.hashCode(bytes)) + "\"";
    }

    private static void error(HttpExchange exchange, int status, String code) throws IOException {
        send(exchange, status, "<Error><Code>" + code + "</Code><Message>protocol fixture</Message></Error>");
    }

    private static void send(HttpExchange exchange, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private SSLContext serverContext(TestTlsAuthority.Identity identity) throws Exception {
        char[] password = UUID.randomUUID().toString().toCharArray();
        String pem = Files.readString(identity.privateKey()).replace("-----BEGIN PRIVATE KEY-----", "")
                .replace("-----END PRIVATE KEY-----", "");
        byte[] keyBytes = Base64.getMimeDecoder().decode(pem);
        try {
            var key = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(keyBytes));
            var store = KeyStore.getInstance("PKCS12");
            store.load(null, password);
            store.setKeyEntry("server", key, password,
                    new Certificate[]{certificate(identity.certificateChain()), certificate(authority.root())});
            var keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keys.init(store, password);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keys.getKeyManagers(), null, null);
            return context;
        } finally {
            Arrays.fill(keyBytes, (byte) 0);
            Arrays.fill(password, '\0');
        }
    }

    KeyStore trustedRoots() throws Exception {
        var roots = KeyStore.getInstance("JKS");
        roots.load(null, null);
        roots.setCertificateEntry("test-ca", certificate(authority.root()));
        return roots;
    }

    private X509TrustManager trustManager() throws Exception {
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(trustedRoots());
        return (X509TrustManager) trust.getTrustManagers()[0];
    }

    SSLContext trustContext() throws Exception {
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, new javax.net.ssl.TrustManager[]{trustManager()}, null);
        return context;
    }

    private static Certificate certificate(Path file) throws Exception {
        try (var input = Files.newInputStream(file)) {
            return CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
    }

    @Override
    public void close() throws Exception {
        if (bodyBlock != null) bodyBlock.close();
        if (rangeBodyBlock != null) rangeBodyBlock.close();
        if (headerBlock != null) headerBlock.close();
        if (controlBlock != null) controlBlock.close();
        if (retentionHeadBlock != null) retentionHeadBlock.close();
        if (retentionBodyBlock != null) retentionBodyBlock.close();
        if (putAckBlock != null) putAckBlock.close();
        Throwable failure = null;
        for (AutoCloseable owner : new AutoCloseable[]{() -> { if (server != null) server.stop(0); },
                () -> {
                    executor.shutdownNow();
                    try {
                        if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("OSS fixture requests did not exit");
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw interrupted;
                    }
                }, authority}) {
            if (owner == null) continue;
            try {
                owner.close();
            } catch (Exception | Error cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else if (failure != cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure instanceof Exception checked) throw checked;
        if (failure instanceof Error fatal) throw fatal;
    }

    record Stored(byte[] bytes, long length, Map<String, String> metadata,
                  String encryption, String kmsKey, String version) {}

    record PutEvidence(String key, String authorization, String forbidOverwrite, String md5, String length) {}

    static final class BodyBlock implements AutoCloseable {
        final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private void awaitRelease() throws IOException {
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("OSS fixture body remained blocked");
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException(failure);
            }
        }

        @Override public void close() { release.countDown(); }
    }
}
