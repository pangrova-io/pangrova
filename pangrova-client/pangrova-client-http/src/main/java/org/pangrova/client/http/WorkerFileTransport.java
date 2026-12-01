package org.pangrova.client.http;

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
    private final Set<FilePutSource> uploads = new HashSet<>();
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
        var response = BoundedHttpExchange.bytes(client, request, FileWire.METADATA_BYTES, budget);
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
        var response = BoundedHttpExchange.bytes(client, request, FileWire.LIST_BYTES, budget);
        FileWire.requireStatus(response.statusCode(), HttpStatusCodes.OK);
        grant.remaining(config.timeout());
        requireOpen();
        return FileWire.listing(response.body(), prefix, pageToken, pageSize);
    }

    FilePutSource beginPut(SeekableByteChannel source, long size) throws IOException {
        var upload = new FilePutSource(source, size, config.chunkBytes(), this::release);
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

    FileVersion put(AuthorizedFileRequest grant, FileLocation location, FilePutSource upload) throws IOException {
        requireOpen();
        Duration budget = grant.remaining(config.timeout());
        var request = HttpRequest.newBuilder(URI.create(grant.origin() + ROOT + "object?length=" + upload.size()))
                .timeout(budget).header("Accept", "application/json")
                .header("Content-Type", "application/octet-stream")
                .header("X-Pangrova-File-Descriptor", grant.descriptor())
                .header("X-Pangrova-File-Signature", grant.signature())
                .PUT(upload.publisher()).build();
        var response = BoundedHttpExchange.bytes(client, request, FileWire.METADATA_BYTES, budget, upload::bind);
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
        var response = BoundedHttpExchange.stream(client, builder.GET().build(), budget);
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
            if (left <= 0) throw BoundedHttpExchange.timeout();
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
        } else {
            FileWire.requireStatus(response.statusCode(), HTTP_PARTIAL_CONTENT);
            requireHeader(response, "Content-Range", "bytes " + start + "-" + (stop - 1) + "/" + version.size());
        }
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

    private synchronized void register(FilePutSource upload) {
        requireOpen();
        uploads.add(upload);
    }

    private synchronized void release(FilePutSource upload) {
        uploads.remove(upload);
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
        List<FilePutSource> activeUploads;
        synchronized (this) {
            closed = true;
            active = new ArrayList<>(readers);
            activeUploads = new ArrayList<>(uploads);
        }
        RuntimeException failure = null;
        for (FileRangeReader reader : active) {
            try {
                reader.close();
            } catch (RuntimeException closeFailure) {
                if (failure == null) failure = closeFailure;
                else failure.addSuppressed(closeFailure);
            }
        }
        for (FilePutSource upload : activeUploads) {
            try {
                upload.close();
            } catch (IOException | RuntimeException closeFailure) {
                var retained = new IllegalStateException("FILE upload cleanup is retained; retry close", closeFailure);
                if (failure == null) failure = retained;
                else failure.addSuppressed(retained);
            }
        }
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
}
