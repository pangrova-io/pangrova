package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.testing.testkit.network.TestNetworkAddresses;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Per-test TLS route to one local versioned MinIO bucket. The SDK signs the normal regional path-style
 * authority, and MinIO checks that signature. The fixture enforces its own expected owner on every
 * request before forwarding it. This does not certify any AWS account or qualify a custom endpoint.
 */
@ThreadSafe
final class FrozenStageS3Route implements AutoCloseable {
    private static final String HOST = "s3.us-east-1.amazonaws.com";
    private static final String OWNER_HEADER = "x-amz-expected-bucket-owner";
    private static final int TIMEOUT = 15_000;
    private static final int MAX_UPLOAD_WIRE = 2 * 1024 * 1024;
    static final String OWNER = "123456789012";
    static final URI ENDPOINT = URI.create("https://" + HOST);

    private final SSLContext server;
    private final SSLContext upstream;
    private final int minioPort;
    private final String bucketPath;
    private final String root;
    private final Path hosts;
    private final String local;
    private final ServerSocket listener;
    private final ExecutorService workers = ManagedExecutorFactory.newBoundedThreadPool("stage-owner", 5, 8);
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicInteger denied = new AtomicInteger();
    private final AtomicInteger admitted = new AtomicInteger();
    private final AtomicInteger writes = new AtomicInteger();
    private final AtomicInteger reads = new AtomicInteger();
    private final Set<String> writeTargets = ConcurrentHashMap.newKeySet();
    private final AtomicReference<Displaced> displaced = new AtomicReference<>();
    private final AtomicInteger deletes = new AtomicInteger();
    private final AtomicInteger retirementReads = new AtomicInteger();

    private record Displaced(String path, String version) {}

    FrozenStageS3Route(Path directory, URI minio, String bucket, String prefix) throws Exception {
        if (!"localhost".equals(minio.getHost()) || !"https".equals(minio.getScheme()) || minio.getPort() < 1) {
            throw new IllegalArgumentException("Expected mapped local MinIO TLS endpoint");
        }
        minioPort = minio.getPort();
        bucketPath = "/" + bucket;
        root = bucketPath + "/" + prefix + "/";
        local = TestNetworkAddresses.routableIpv4().getHostAddress();
        // A child which loses the proxy cannot resolve the regional name to an external address.
        hosts = Files.writeString(directory.resolve("stage-hosts"), "127.0.0.1 localhost " + HOST + "\n");
        try (var issuer = new TestTlsAuthority(directory)) {
            server = TestHttpsEndpoint.serverContext(issuer.root(), issuer.issue("stage-owner", HOST, false));
            Files.copy(issuer.root(), directory.resolve("stage-owner.pem"));
        }
        upstream = TestHttpsEndpoint.trustContext(directory.resolve("minio.pem"));
        listener = new ServerSocket(0, 8, java.net.InetAddress.getByName("127.0.0.1"));
        workers.execute(this::accept);
    }

    URI proxy() { return URI.create("http://127.0.0.1:" + listener.getLocalPort()); }

    List<String> options() {
        // The SDK's Apache5 HTTP proxy uses CONNECT for TLS destinations. Private peer and source
        // traffic never passes through this route. No process-global DNS, proxy or CA changes.
        return List.of("-Djdk.net.hosts.file=" + hosts, "-Dhttp.proxyHost=127.0.0.1",
                "-Dhttp.proxyPort=" + listener.getLocalPort(), "-Dhttp.nonProxyHosts=localhost|127.*|[::1]|" + local);
    }

    void requireOriginalTraffic() {
        assertThat(failure.get()).as("TLS Stage route").isNull();
        assertThat(denied.get()).as("missing and mismatched owner probes").isEqualTo(2);
        assertThat(writes.get()).as("one original managed PUT, even after restart").isOne();
        assertThat(writeTargets).hasSize(1);
        assertThat(deletes.get()).isZero();
        assertThat(reads.get()).as("version-bound managed GET").isPositive();
    }

    int retainedMediaRequests() { return admitted.get(); }

    void requireRetainedMediaTraffic() {
        assertThat(failure.get()).as("Retained media TLS route").isNull();
        assertThat(reads.get()).as("Version-bound protected media GET").isPositive();
        assertThat(writes.get()).isZero();
        assertThat(deletes.get()).isZero();
    }

    void allowRetirement(String key, String version) {
        var path = bucketPath + "/" + key;
        assertThat(path).startsWith(root);
        assertThat(writeTargets).hasSize(2).contains(path);
        assertThat(version).matches("[a-zA-Z0-9-]+");
        assertThat(displaced.compareAndSet(null, new Displaced(path, version))).isTrue();
    }

    void requireRetirementTraffic() {
        assertThat(failure.get()).as("TLS Stage route").isNull();
        assertThat(denied.get()).as("missing and mismatched owner probes").isEqualTo(2);
        assertThat(writes.get()).as("original FILE and one distinct displaced candidate").isEqualTo(2);
        assertThat(writeTargets).hasSize(2);
        assertThat(deletes.get()).as("one exact version delete including replay").isOne();
        assertThat(retirementReads.get()).as("verification, confirmed absence and replay").isGreaterThanOrEqualTo(3);
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket socket = listener.accept();
                connections.add(socket);
                workers.execute(() -> serve(socket));
            } catch (IOException | RuntimeException error) {
                if (!listener.isClosed()) failure.compareAndSet(null, error);
                return;
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            socket.setSoTimeout(TIMEOUT);
            String[] connect = headers(socket.getInputStream());
            if (!connect[0].equals("CONNECT " + HOST + ":443 HTTP/1.1")
                    && !connect[0].equals("CONNECT " + HOST + ":443 HTTP/1.0")) {
                forbid(socket);
                return;
            }
            socket.getOutputStream().write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(US_ASCII));
            try (var tls = (SSLSocket) server.getSocketFactory().createSocket(socket, HOST, 443, true)) {
                tls.setUseClientMode(false);
                tls.setSoTimeout(TIMEOUT);
                tls.startHandshake();
                String[] request = headers(tls.getInputStream());
                if (!admit(request)) {
                    denied.incrementAndGet();
                    forbid(tls);
                    return;
                }
                relay(tls, request);
            }
        } catch (IOException | RuntimeException error) {
            if (!listener.isClosed()) failure.compareAndSet(null, error);
        } finally {
            connections.remove(socket);
        }
    }

    private static void forbid(Socket socket) throws IOException {
        socket.getOutputStream().write(("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n"
                + "Connection: close\r\n\r\n").getBytes(US_ASCII));
    }

    private boolean admit(String[] lines) {
        var fields = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 1; i < lines.length; i++) {
            int colon = lines[i].indexOf(':');
            if (colon < 1 || fields.put(lines[i].substring(0, colon), lines[i].substring(colon + 1).trim()) != null) {
                return false;
            }
        }
        if (!(HOST.equals(fields.get("Host")) || (HOST + ":443").equals(fields.get("Host")))
                || !OWNER.equals(fields.get(OWNER_HEADER))) return false;
        String auth = fields.getOrDefault("Authorization", "");
        int signed = auth.indexOf("SignedHeaders=");
        if (!auth.startsWith("AWS4-HMAC-SHA256 ") || signed < 0) return false;
        String list = auth.substring(signed + "SignedHeaders=".length()).split(",", 2)[0];
        if (!Arrays.asList(list.split(";")).contains(OWNER_HEADER)) return false;
        var parts = lines[0].split(" ");
        if (parts.length != 3 || !parts[2].equals("HTTP/1.1") || !parts[1].startsWith("/")) return false;
        var target = URI.create(parts[1]);
        if (target.getRawAuthority() != null || !target.normalize().equals(target)) return false;
        var path = target.getRawPath();
        var query = target.getRawQuery() == null ? List.<String>of() : List.of(target.getRawQuery().split("&"));
        if (path.equals(bucketPath) || path.equals(bucketPath + "/")) {
            return "GET".equals(parts[0]) && (query.contains("versioning") || query.contains("versioning="));
        }
        if (!path.startsWith(root) || path.contains("%")) return false;
        if ("PUT".equals(parts[0]) && "AES256".equals(fields.get("x-amz-server-side-encryption"))) {
            writeTargets.add(path);
            writes.incrementAndGet();
            return true;
        }
        if (query.stream().noneMatch(value -> value.matches("versionId=.+"))) return false;
        if ("HEAD".equals(parts[0])) return true;
        var allowed = displaced.get();
        if (allowed != null && allowed.path().equals(path)
                && query.stream().filter(value -> value.startsWith("versionId=")).toList()
                        .equals(List.of("versionId=" + allowed.version()))) {
            if ("DELETE".equals(parts[0])) return deletes.compareAndSet(0, 1);
            if ("GET".equals(parts[0]) && !fields.containsKey("Range")) {
                retirementReads.incrementAndGet();
                return true;
            }
        }
        if (!"GET".equals(parts[0]) || !fields.containsKey("Range")) return false;
        reads.incrementAndGet();
        return true;
    }

    private void relay(SSLSocket tls, String[] request) throws IOException {
        admitted.incrementAndGet();
        try (var remote = (SSLSocket) upstream.getSocketFactory().createSocket()) {
            connections.add(remote);
            try {
                remote.connect(new InetSocketAddress("localhost", minioPort), TIMEOUT);
                remote.setSoTimeout(TIMEOUT);
                var parameters = remote.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                remote.setSSLParameters(parameters);
                remote.startHandshake();
                // One admitted request per connection. Keep the signed Host, owner, request target,
                // headers and encoded SDK body intact, including any AWS streaming checksum trailer.
                var out = remote.getOutputStream();
                for (var line : request) {
                    if (!line.regionMatches(true, 0, "Connection:", 0, "Connection:".length())) {
                        out.write((line + "\r\n").getBytes(US_ASCII));
                    }
                }
                out.write("Connection: close\r\n\r\n".getBytes(US_ASCII));
                if (request[0].startsWith("PUT ")) {
                    workers.execute(() -> sendBody(tls, remote));
                }
                remote.getInputStream().transferTo(tls.getOutputStream());
            } finally {
                connections.remove(remote);
            }
        }
    }

    private void sendBody(SSLSocket client, SSLSocket remote) {
        // The SDK may use Expect: 100-continue and AWS-framed checksums. MinIO owns the HTTP framing.
        try {
            var source = client.getInputStream();
            var sink = remote.getOutputStream();
            byte[] buffer = new byte[32 * 1024];
            int sent = 0;
            for (int size; (size = source.read(buffer)) >= 0;) {
                sent += size;
                if (sent > MAX_UPLOAD_WIRE) throw new IOException("Oversize Stage fixture PUT");
                sink.write(buffer, 0, size);
            }
        } catch (IOException error) {
            // serve closes the SDK socket when the single provider response has finished.
            if (!client.isClosed() && !remote.isClosed()) failure.compareAndSet(null, error);
        }
    }

    private static String[] headers(InputStream source) throws IOException {
        byte[] buffer = new byte[16 * 1024];
        for (int i = 0; i < buffer.length; i++) {
            int next = source.read();
            if (next < 0) break;
            buffer[i] = (byte) next;
            if (i >= 3 && next == '\n' && buffer[i - 1] == '\r' && buffer[i - 2] == '\n' && buffer[i - 3] == '\r') {
                return new String(buffer, 0, i - 3, US_ASCII).split("\r\n");
            }
        }
        throw new IOException("Incomplete or oversized Stage request header");
    }

    @Override
    public void close() throws Exception {
        try {
            listener.close();
            for (var socket : connections) socket.close();
        } finally {
            workers.shutdownNow();
            try {
                if (!workers.awaitTermination(20, TimeUnit.SECONDS)) {
                    throw new IOException("Stage TLS route did not exit");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw interrupted;
            }
        }
    }
}
