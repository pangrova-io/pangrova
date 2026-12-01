package org.pangrova.testing.integration.control.file;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.common.enums.StorageType;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Synthetic sparse local objects and actual HTTPS range framing; no managed receipt or real provider service. */
final class SparseExactRangeFixture implements AutoCloseable {
    static final long SIZE = 100L * 1024 * 1024 * 1024;
    static final long HIGH_OFFSET = 5L * 1024 * 1024 * 1024 + 19;
    static final long TAIL_OFFSET = SIZE - 8;
    private static final int BUFFER_BYTES = 64 * 1024;
    private static final String ORIGINAL = "original";
    private static final String REPLACEMENT = "replacement";
    private static final String PATH = "/bucket/root/sparse.bin";
    private static final byte[] HIGH = {11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47};
    private static final byte[] TAIL = {53, 59, 61, 67, 71, 73, 79, 83};

    private final StorageType provider;
    private final Path original;
    private final Path replacement;
    private final TestTlsAuthority ca;
    private final HttpsServer server;
    private final TrustManagerFactory managers;
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private volatile String current = ORIGINAL;

    SparseExactRangeFixture(Path directory, StorageType provider) throws Exception {
        if (provider != StorageType.S3 && provider != StorageType.OSS) {
            throw new IllegalArgumentException("Expected a versioned object provider");
        }
        this.provider = provider;
        original = sparse(directory.resolve("original.sparse"), HIGH, TAIL);
        replacement = sparse(directory.resolve("replacement.sparse"), new byte[HIGH.length], new byte[TAIL.length]);
        ca = new TestTlsAuthority(directory);
        HttpsServer started = null;
        try {
            var trust = KeyStore.getInstance("JKS");
            trust.load(null, null);
            try (var certificate = Files.newInputStream(ca.root())) {
                trust.setCertificateEntry("test-ca",
                        CertificateFactory.getInstance("X.509").generateCertificate(certificate));
            }
            managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(trust);
            started = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            started.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(
                    ca.root(), ca.issue("sparse-range", "localhost", false))));
            started.createContext("/", this::serve);
            started.start();
            server = started;
        } catch (Exception | Error failure) {
            if (started != null) started.stop(0);
            try {
                ca.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static Path sparse(Path path, byte[] high, byte[] tail) throws IOException {
        Files.createFile(path);
        try (var file = new RandomAccessFile(path.toFile(), "rw")) {
            file.setLength(SIZE);
            file.seek(HIGH_OFFSET);
            file.write(high);
            file.seek(TAIL_OFFSET);
            file.write(tail);
        }
        return path;
    }

    String endpoint() { return "https://localhost:" + server.getAddress().getPort(); }
    SSLContext trustContext() throws Exception { return TestHttpsEndpoint.trustContext(ca.root()); }
    TrustManager[] trustManagers() { return managers.getTrustManagers().clone(); }
    List<Request> requests() { return List.copyOf(requests); }
    long originalSize() throws IOException { return Files.size(original); }
    long replacementSize() throws IOException { return Files.size(replacement); }
    byte[] highBytes() { return HIGH.clone(); }
    byte[] tailBytes() { return TAIL.clone(); }
    void replaceCurrent() { current = REPLACEMENT; }

    private void serve(HttpExchange exchange) throws IOException {
        try (exchange) {
            String method = exchange.getRequestMethod();
            String version = version(exchange.getRequestURI().getRawQuery());
            String selected = version == null ? current : version;
            Path file = ORIGINAL.equals(selected) ? original : REPLACEMENT.equals(selected) ? replacement : null;
            if (!PATH.equals(exchange.getRequestURI().getPath()) || file == null) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            var headers = exchange.getResponseHeaders();
            headers.set(provider == StorageType.S3 ? "x-amz-version-id" : "x-oss-version-id", selected);
            headers.set("ETag", "\"" + selected + "\"");
            headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
            headers.set("Content-Type", "application/octet-stream");
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if ("HEAD".equals(method)) {
                requests.add(new Request(method, version, 0, 0, auth));
                headers.set("Content-Length", Long.toString(SIZE));
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            serveRange(exchange, method, version, file, auth);
        }
    }

    private void serveRange(HttpExchange exchange, String method, String version, Path file, String auth)
            throws IOException {
        String range = exchange.getRequestHeaders().getFirst("Range");
        if (!"GET".equals(method) || version == null || range == null || !range.startsWith("bytes=")
                || (provider == StorageType.OSS
                        && !"standard".equals(exchange.getRequestHeaders().getFirst("x-oss-range-behavior")))) {
            exchange.sendResponseHeaders(400, -1);
            return;
        }
        String[] bounds = range.substring("bytes=".length()).split("-");
        if (bounds.length != 2) throw new IOException("Missing fixture range bounds");
        long start = Long.parseLong(bounds[0]);
        long last = Long.parseLong(bounds[1]);
        if (start < 0 || last < start || last >= SIZE || last - start >= BUFFER_BYTES) {
            throw new IOException("Unexpected isolated range");
        }
        int count = (int) (last - start + 1);
        requests.add(new Request(method, version, start, count, auth));
        exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + last + "/" + SIZE);
        exchange.sendResponseHeaders(206, count);
        copy(file, start, count, exchange);
    }

    private static String version(String query) {
        return query == null ? null : Arrays.stream(query.split("&")).filter(pair -> pair.startsWith("versionId="))
                .map(pair -> pair.substring("versionId=".length())).findFirst().orElse(null);
    }

    private static void copy(Path file, long start, int count, HttpExchange exchange) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.READ)) {
            channel.position(start);
            ByteBuffer buffer = ByteBuffer.allocate(Math.min(count, BUFFER_BYTES));
            int left = count;
            while (left > 0) {
                buffer.clear().limit(Math.min(left, buffer.capacity()));
                int read = channel.read(buffer);
                if (read <= 0) throw new IOException("Sparse fixture ended before the requested window");
                exchange.getResponseBody().write(buffer.array(), 0, read);
                left -= read;
            }
        }
    }

    record Request(String method, String version, long offset, int bytes, String authorization) {}

    @Override public void close() throws IOException {
        server.stop(0);
        ca.close();
    }
}
