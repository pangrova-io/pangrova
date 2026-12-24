package org.pangrova.client.http;

import org.pangrova.client.http.exception.MultipartPartNotAdmitted;
import org.pangrova.client.http.file.FileVersion;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.MultipartLimits;
import org.pangrova.client.http.file.MultipartPart;
import org.pangrova.client.http.file.MultipartReceipt;
import org.pangrova.client.http.constants.HttpStatusCodes;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.net.UriComponents;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Independent external Worker HTTP owner. No Coordinator headers, provider credentials or redirects. */
final class WorkerFileTransport implements AutoCloseable {
    private static final String ROOT = "/v1/file-space/";
    private static final int HTTP_PARTIAL_CONTENT = 206;
    private static final long CLOSE_TIMEOUT_SECONDS = 5;
    private final FileTransportConfig config;
    private final HttpClient client;
    private final ScheduledExecutorService deadlines;
    private final Set<FileRangeReader> readers = new HashSet<>();
    private final Set<FileUploadSource> uploads = new HashSet<>();
    private final Set<FileRequestLifetime> mutations = new HashSet<>();
    private boolean closed;

    WorkerFileTransport(FileTransportConfig config) {
        this.config = config;
        this.client = createClient(config);
        deadlines = ManagedExecutorFactory.newSingleThreadScheduledExecutor("pangrova-file-read-deadline");
    }

    synchronized void requireOpen() {
        if (closed) throw new IllegalStateException("FILE client is closed");
    }

    FileStat metadata(AuthorizedFileRequest grant, FileLocation location) {
        requireOpen();
        Duration budget = grant.remaining(config.timeout());
        var request = request(grant, "head", true, budget).header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        var response = BoundedHttpExchange.bytes(client, request, FileWire.METADATA_BYTES, budget,
                HttpExchangePurpose.FILE);
        FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
        grant.remaining(config.timeout());
        requireOpen();
        return FileWire.metadata(response.body(), location);
    }

    FileListing list(AuthorizedFileRequest grant, String prefix, String pageToken, int pageSize) {
        requireOpen();
        Duration budget = grant.remaining(config.timeout());
        var body = new LinkedHashMap<String, Object>();
        body.put("descriptor", grant.descriptor());
        body.put("signature", grant.signature());
        body.put("pageToken", pageToken);
        body.put("pageSize", pageSize);
        var request = request(grant, "list", false, budget).header("Accept", "application/json")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(FileWire.json(body))).build();
        var response = BoundedHttpExchange.bytes(client, request, FileWire.LIST_BYTES, budget,
                HttpExchangePurpose.FILE);
        FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
        grant.remaining(config.timeout());
        requireOpen();
        return FileWire.listing(response.body(), prefix, pageToken, pageSize);
    }

    void delete(AuthorizedFileRequest grant, FileVersion version) {
        var request = request(grant, "object", true, grant.remaining(config.timeout()))
                .header("Content-Type", "application/json")
                .method("DELETE", HttpRequest.BodyPublishers.ofByteArray(
                        FileWire.json(Map.of("expectedVersion", version.version())))).build();
        mutate(grant, request, HttpStatusCodes.NO_CONTENT);
    }

    FileUploadSource beginPut(SeekableByteChannel source, long size) throws IOException {
        return beginSource(source, size, 0, size, FileUploadSource.MAX_SINGLE_PUT_BYTES, null);
    }

    FileUploadSource beginManifest(SeekableByteChannel source, MultipartReceipt receipt) throws IOException {
        return beginSource(source, receipt.totalBytes(), 0, receipt.totalBytes(),
                MultipartLimits.MAX_TOTAL_BYTES, null);
    }

    FileUploadSource beginPart(SeekableByteChannel source, MultipartReceipt receipt) throws IOException {
        long start = receipt.acceptedBytes();
        long length = Math.min(receipt.partSize(), receipt.totalBytes() - start);
        String digest = receipt.sourceManifest().partSha256().get(receipt.parts().size());
        return beginSource(source, receipt.totalBytes(), start, length, MultipartLimits.MAX_TOTAL_BYTES, digest);
    }

    private FileUploadSource beginSource(SeekableByteChannel source, long total, long start, long length,
            long maxSourceBytes, String digest) throws IOException {
        var upload = new FileUploadSource(source, total, start, length, maxSourceBytes, config.chunkBytes(),
                digest, this::release);
        try {
            register(upload);
            upload.validate();
            return upload;
        } catch (IOException | RuntimeException failure) {
            try {
                upload.close();
            } catch (IOException | RuntimeException cleanup) {
                if (failure != cleanup) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    FileVersion put(AuthorizedFileRequest grant, FileLocation location, FileUploadSource upload) throws IOException {
        requireOpen();
        Duration budget = grant.remaining(config.timeout());
        var request = HttpRequest.newBuilder(URI.create(grant.origin() + ROOT + "object?length=" + upload.size()))
                .timeout(budget).header("Accept", "application/json")
                .header("Content-Type", "application/octet-stream")
                .header("X-Pangrova-File-Descriptor", grant.descriptor())
                .header("X-Pangrova-File-Signature", grant.signature())
                .PUT(upload.publisher()).build();
        var response = BoundedHttpExchange.bytes(client, request, FileWire.METADATA_BYTES, budget, upload::bind,
                HttpExchangePurpose.FILE);
        FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
        grant.remaining(config.timeout());
        requireOpen();
        upload.verifyComplete();
        var stat = FileWire.metadata(response.body(), location);
        if (stat.size() != upload.size()) throw FileWire.invalid();
        try {
            return FileVersion.fromStat(location, stat);
        } catch (IllegalArgumentException unavailable) {
            throw FileWire.invalid();
        }
    }

    MultipartReceipt beginMultipart(AuthorizedFileRequest grant, FileLocation location, long total, String mime) {
        Map<String, Object> payload = Map.of("descriptor", grant.descriptor(), "signature", grant.signature(),
                "contentType", mime);
        var request = controlRequest(grant, "multipart/begin", payload);
        var response = mutate(grant, request, HttpStatusCodes.OK);
        return FileWire.multipartReceipt(response, grant, location, total, mime);
    }

    HttpRequest preparePart(AuthorizedFileRequest grant, MultipartReceipt receipt, FileUploadSource source) {
        requireOpen();
        String uri = grantUri(grant, "multipart/part") + "&uploadId=" + UriComponents.encode(receipt.uploadId())
                + "&partNumber=" + (receipt.parts().size() + 1) + "&length=" + source.size();
        return HttpRequest.newBuilder(URI.create(uri)).timeout(grant.remaining(config.timeout()))
                .header("Accept", "application/json").header("Content-Type", "application/octet-stream")
                .PUT(source.publisher()).build();
    }

    MultipartPart uploadPart(AuthorizedFileRequest grant, MultipartReceipt receipt, FileUploadSource source,
            HttpRequest request) throws IOException {
        requireOpen();
        var response = BoundedHttpExchange.bytes(client, request, FileWire.METADATA_BYTES,
                grant.remaining(config.timeout()), source::bind, HttpExchangePurpose.FILE);
        if (response.statusCode() == HttpStatusCodes.TOO_MANY_REQUESTS
                && FileWire.multipartPartNotAdmitted(response.body())) {
            throw new MultipartPartNotAdmitted(receipt);
        }
        FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
        grant.remaining(config.timeout());
        requireOpen();
        String verified = source.verifyDigest();
        return FileWire.multipartPart(response.body(), receipt.parts().size() + 1, source.size(), verified);
    }

    HttpRequest prepareCompletion(AuthorizedFileRequest grant, MultipartReceipt receipt) {
        return controlRequest(grant, "multipart/complete", Map.of("descriptor", grant.descriptor(),
                "signature", grant.signature(), "uploadId", receipt.uploadId(),
                "parts", receipt.parts().stream().map(MultipartPart::wire).toList()));
    }

    FileVersion completeMultipart(AuthorizedFileRequest grant, MultipartReceipt receipt, HttpRequest request) {
        byte[] response = mutate(grant, request, HttpStatusCodes.OK);
        var stat = FileWire.metadata(response, receipt.location());
        if (stat.size() != receipt.totalBytes()) throw FileWire.invalid();
        try {
            return FileVersion.fromStat(receipt.location(), stat);
        } catch (IllegalArgumentException unavailable) {
            throw FileWire.invalid();
        }
    }

    void abortMultipart(AuthorizedFileRequest grant, MultipartReceipt receipt) {
        String uri = grantUri(grant, "multipart") + "&uploadId=" + UriComponents.encode(receipt.uploadId());
        var request = HttpRequest.newBuilder(URI.create(uri)).timeout(grant.remaining(config.timeout()))
                .DELETE().build();
        mutate(grant, request, HttpStatusCodes.NO_CONTENT);
    }

    private HttpRequest controlRequest(AuthorizedFileRequest grant, String resource, Map<String, Object> payload) {
        requireOpen();
        return request(grant, resource, false, grant.remaining(config.timeout())).header("Accept", "application/json")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(FileWire.json(payload))).build();
    }

    private byte[] mutate(AuthorizedFileRequest grant, HttpRequest request, int expectedStatus) {
        var lifetime = new FileRequestLifetime();
        register(lifetime);
        try (lifetime) {
            var response = BoundedHttpExchange.bytes(client, request, FileWire.METADATA_BYTES,
                    grant.remaining(config.timeout()), lifetime::bind, HttpExchangePurpose.FILE);
            FileWire.requireStatus(response.statusCode(), expectedStatus);
            grant.remaining(config.timeout());
            requireOpen();
            return response.body();
        } finally {
            release(lifetime);
        }
    }

    FileRangeReader range(AuthorizedFileRequest grant, FileVersion version, long start, long stop) {
        requireOpen();
        long expected = stop - start;
        Duration budget = grant.remaining(config.timeout());
        long started = System.nanoTime();
        String suffix = "&version=" + UriComponents.encode(version.version());
        var builder = HttpRequest.newBuilder(URI.create(grantUri(grant, "object") + suffix)).timeout(budget)
                .header("Accept", "application/octet-stream").header("Accept-Encoding", "identity");
        if (version.strongEtag() != null) builder.header("If-Match", version.strongEtag());
        if (version.size() != 0) builder.header("Range", "bytes=" + start + "-" + (stop - 1));
        var response = BoundedHttpExchange.stream(client, builder.GET().build(), budget, HttpExchangePurpose.FILE);
        return acceptRange(grant, version, start, stop, expected, started, budget, response);
    }

    private FileRangeReader acceptRange(AuthorizedFileRequest grant, FileVersion version, long start,
            long stop, long expected, long started, Duration budget, HttpResponse<InputStream> response) {
        InputStream body = response.body();
        FileRangeReader reader = null;
        try {
            requireRangeHeaders(version, start, stop, expected, response);
            grant.remaining(config.timeout());
            long left = budget.toNanos() - (System.nanoTime() - started);
            if (left <= 0) throw BoundedHttpExchange.timeout(HttpExchangePurpose.FILE);
            reader = new FileRangeReader(body, expected, config.chunkBytes(), started, budget.toNanos(),
                    grant.expiresAt(), this::release);
            register(reader, left);
            if (expected == 0) reader.close();
            return reader;
        } catch (RuntimeException failure) {
            closeRejected(body, reader);
            throw failure;
        }
    }

    private static void closeRejected(InputStream body, FileRangeReader reader) {
        try {
            if (reader != null) reader.close();
            else body.close();
        } catch (IOException | RuntimeException ignored) {
            // Preserve the primary protocol/deadline failure without signed URI diagnostics.
        }
    }

    private static void requireRangeHeaders(FileVersion version, long start, long stop, long expected,
            HttpResponse<InputStream> response) {
        if (version.size() == 0) {
            FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
            if (!response.headers().allValues("Content-Range").isEmpty()) throw FileWire.invalid();
        } else {
            FileWire.requireStatus(response.statusCode(), HTTP_PARTIAL_CONTENT);
            requireHeader(response, "Content-Range", "bytes " + start + "-" + (stop - 1) + "/" + version.size());
        }
        // Exact FILE reads use a fixed length, never competing transfer framing.
        if (!response.headers().allValues("Transfer-Encoding").isEmpty()) throw FileWire.invalid();
        requireHeader(response, "Content-Length", Long.toString(expected));
        List<String> encodings = response.headers().allValues("Content-Encoding");
        if (!encodings.isEmpty() && !encodings.equals(List.of("identity"))) throw FileWire.invalid();
        if (version.strongEtag() != null) requireHeader(response, "ETag", version.strongEtag());
    }

    private static void requireHeader(HttpResponse<?> response, String name, String expected) {
        if (!response.headers().allValues(name).equals(List.of(expected))) throw FileWire.invalid();
    }

    private synchronized void register(FileRangeReader reader, long nanos) {
        requireOpen();
        readers.add(reader);
        reader.arm(deadlines.schedule(reader::expire, nanos, TimeUnit.NANOSECONDS));
    }

    private synchronized void release(FileRangeReader reader) {
        readers.remove(reader);
    }

    private synchronized void register(FileUploadSource upload) {
        requireOpen();
        uploads.add(upload);
    }

    private synchronized void release(FileUploadSource upload) {
        uploads.remove(upload);
    }

    private synchronized void register(FileRequestLifetime lifetime) {
        requireOpen();
        mutations.add(lifetime);
    }

    private synchronized void release(FileRequestLifetime lifetime) {
        mutations.remove(lifetime);
    }

    private static HttpRequest.Builder request(AuthorizedFileRequest grant, String resource,
            boolean queryGrant, Duration budget) {
        String uri = queryGrant ? grantUri(grant, resource) : grant.origin() + ROOT + resource;
        return HttpRequest.newBuilder(URI.create(uri)).timeout(budget);
    }

    private static String grantUri(AuthorizedFileRequest grant, String resource) {
        return grant.origin() + ROOT + resource + "?descriptor=" + UriComponents.encode(grant.descriptor())
                + "&signature=" + UriComponents.encode(grant.signature());
    }

    private static HttpClient createClient(FileTransportConfig config) {
        var builder = HttpClient.newBuilder().connectTimeout(config.timeout())
                .followRedirects(HttpClient.Redirect.NEVER).proxy(ProxySelector.of(null));
        if (config.rootCaPath() != null) builder.sslContext(trustContext(config));
        return builder.build();
    }

    private static SSLContext trustContext(FileTransportConfig config) {
        try (var input = Files.newInputStream(config.rootCaPath())) {
            var certs = CertificateFactory.getInstance("X.509").generateCertificates(input);
            if (certs.isEmpty()) throw new IllegalArgumentException("FILE trust roots are empty");
            var store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null, null);
            int index = 0;
            for (var cert : certs) store.setCertificateEntry("file-root-" + index++, cert);
            var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(store);
            var context = SSLContext.getInstance("TLS");
            context.init(null, trust.getTrustManagers(), null);
            return context;
        } catch (IOException | GeneralSecurityException invalid) {
            throw new IllegalArgumentException("Could not load explicit FILE Worker trust roots");
        }
    }

    @Override
    public void close() {
        List<FileRangeReader> active;
        List<FileUploadSource> activeUploads;
        List<FileRequestLifetime> activeMutations;
        synchronized (this) {
            closed = true;
            active = new ArrayList<>(readers);
            activeUploads = new ArrayList<>(uploads);
            activeMutations = new ArrayList<>(mutations);
        }
        for (FileRequestLifetime mutation : activeMutations) {
            mutation.close();
            release(mutation);
        }
        RuntimeException failure = closeOwnedSources(active, activeUploads);
        deadlines.shutdown();
        try {
            if (!deadlines.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("FILE deadline cleanup is still owned; retry close");
            }
            synchronized (this) {
                if (!readers.isEmpty() || !uploads.isEmpty()) {
                    throw new IllegalStateException("FILE transfer cleanup is retained; retry close");
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            var cleanup = new IllegalStateException("FILE cleanup was interrupted; retry close");
            if (failure != null) cleanup.addSuppressed(failure);
            throw cleanup;
        } catch (RuntimeException cleanup) {
            if (failure != null) cleanup.addSuppressed(failure);
            throw cleanup;
        }
        if (failure != null) throw failure;
    }
    private static RuntimeException closeOwnedSources(List<FileRangeReader> active, List<FileUploadSource> uploads) {
        RuntimeException failure = null;
        for (FileRangeReader reader : active) {
            try {
                reader.close();
            } catch (RuntimeException closeFailure) {
                if (failure == null) failure = closeFailure;
                else failure.addSuppressed(closeFailure);
            }
        }
        for (FileUploadSource upload : uploads) {
            try {
                upload.close();
            } catch (IOException | RuntimeException closeFailure) {
                var retained = new IllegalStateException("FILE upload cleanup is retained; retry close", closeFailure);
                if (failure == null) failure = retained;
                else failure.addSuppressed(retained);
            }
        }
        return failure;
    }

}
