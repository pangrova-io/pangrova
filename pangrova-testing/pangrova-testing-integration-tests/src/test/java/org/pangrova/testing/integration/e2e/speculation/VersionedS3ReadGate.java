package org.pangrova.testing.integration.e2e.speculation;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Test-only byte relay for the local, signed versioned S3 fixture. It never rewrites the request or response. */
final class VersionedS3ReadGate implements AutoCloseable {
    private static final int MAX_LINE = 16 * 1024;
    private final InetSocketAddress provider;
    private final ServerSocket listener;
    private final ExecutorService tasks = Executors.newCachedThreadPool(runnable -> {
        var thread = new Thread(runnable, "fixture-s3-read-gate");
        thread.setDaemon(true);
        return thread;
    });
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final AtomicReference<Hold> armed = new AtomicReference<>();
    private volatile boolean closed;

    VersionedS3ReadGate(URI upstream) throws IOException {
        if (!"http".equals(upstream.getScheme()) || upstream.getHost() == null || upstream.getPort() <= 0) {
            throw new IllegalArgumentException("Expected the fixture's HTTP endpoint");
        }
        provider = new InetSocketAddress(upstream.getHost(), upstream.getPort());
        listener = new ServerSocket();
        listener.bind(new InetSocketAddress("127.0.0.1", 0));
        tasks.execute(this::accept);
    }

    URI endpoint() {
        return URI.create("http://127.0.0.1:" + listener.getLocalPort());
    }

    Hold hold(String path, String version) {
        var chosen = new Hold(path, version);
        if (closed || !armed.compareAndSet(null, chosen)) {
            throw new IllegalStateException("Versioned fixture already has an active range hold");
        }
        return chosen;
    }

    private void accept() {
        while (!closed) {
            try {
                Socket client = listener.accept();
                sockets.add(client);
                tasks.execute(() -> relay(client));
            } catch (IOException failure) {
                if (!closed) failHold(failure);
                return;
            }
        }
    }

    private void relay(Socket client) {
        try (client; var upstream = new Socket()) {
            sockets.add(upstream);
            try {
                upstream.connect(provider, 5_000);
                var onConnection = new AtomicReference<Hold>();
                var upload = CompletableFuture.runAsync(() -> writeToProvider(client, upstream, onConnection), tasks);
                writeToClient(upstream.getInputStream(), client.getOutputStream(), onConnection);
                // Connection EOF is not part of the fixture evidence. Close both sides to release the upload pump.
                if (!upload.isDone()) client.shutdownInput();
            } finally {
                sockets.remove(upstream);
            }
        } catch (IOException ignored) {
            // An abandoned result/HTTP connection can close either side; the exact held response has its own witness.
        } finally {
            sockets.remove(client);
        }
    }

    private void writeToProvider(Socket client, Socket upstream, AtomicReference<Hold> selected) {
        var line = new RequestLine();
        try {
            InputStream source = client.getInputStream();
            OutputStream sink = upstream.getOutputStream();
            byte[] buffer = new byte[32 * 1024];
            for (int size; (size = source.read(buffer)) >= 0;) {
                for (int i = 0; i < size; ++i) {
                    var current = armed.get();
                    if (current != null) line.observe(buffer[i], current, selected);
                    else line.clear();
                }
                sink.write(buffer, 0, size);
            }
            upstream.shutdownOutput();
        } catch (IOException ignored) {
            // The client or backend owns transport cleanup.
        }
    }

    private static void writeToClient(InputStream upstream, OutputStream client, AtomicReference<Hold> selected)
            throws IOException {
        byte[] buffer = new byte[32 * 1024];
        for (int size; (size = upstream.read(buffer)) >= 0;) {
            var read = selected.getAndSet(null);
            if (read != null) {
                var first = new ByteArrayOutputStream();
                first.write(buffer, 0, size);
                byte[] response = first.toByteArray();
                int end = headerEnd(response);
                while (end < 0 && first.size() < MAX_LINE) {
                    int next = upstream.read();
                    if (next < 0) break;
                    first.write(next);
                    response = first.toByteArray();
                    end = headerEnd(response);
                }
                if (end < 0 || !read.exactResponse(response, end)) {
                    var failure = new IOException("Fixture did not return the expected immutable 206 range");
                    read.providerResponded.completeExceptionally(failure);
                    throw failure;
                }
                // No response bytes are given to the SDK until the real fixture signals release.
                read.providerResponded.complete(null);
                read.release.orTimeout(30, TimeUnit.SECONDS).join();
                client.write(response);
                continue;
            }
            client.write(buffer, 0, size);
        }
    }

    private static int headerEnd(byte[] bytes) {
        for (int i = 3; i < bytes.length && i < MAX_LINE; ++i) {
            if (bytes[i - 3] == '\r' && bytes[i - 2] == '\n' && bytes[i - 1] == '\r' && bytes[i] == '\n') {
                return i + 1;
            }
        }
        return -1;
    }

    private void failHold(IOException failure) {
        var read = armed.get();
        if (read != null) read.providerResponded.completeExceptionally(failure);
    }

    @Override
    public void close() throws IOException {
        closed = true;
        var read = armed.getAndSet(null);
        if (read != null) read.close();
        listener.close();
        for (Socket socket : sockets) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Closing the listener and all remaining fixture sockets takes precedence.
            }
        }
        tasks.shutdownNow();
    }

    final class Hold implements AutoCloseable {
        private final String path;
        private final String version;
        private final CompletableFuture<Void> providerResponded = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        private Hold(String path, String version) {
            this.path = path;
            this.version = version;
        }

        void requireProviderResponse(Duration timeout) throws Exception {
            providerResponded.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        private boolean matches(String line) {
            if (!line.startsWith("GET ") || !line.endsWith(" HTTP/1.1")) return false;
            String target = line.substring(4, line.length() - " HTTP/1.1".length());
            int query = target.indexOf('?');
            if (query < 0 || !path.equals(target.substring(0, query))) return false;
            for (String part : target.substring(query + 1).split("&")) {
                if (part.startsWith("versionId=") && version.equals(
                        URLDecoder.decode(part.substring("versionId=".length()), StandardCharsets.UTF_8))) {
                    return true;
                }
            }
            return false;
        }

        private boolean exactResponse(byte[] response, int end) {
            String header = new String(response, 0, end, StandardCharsets.US_ASCII);
            if (!header.startsWith("HTTP/1.1 206 ")) return false;
            boolean matchedVersion = false;
            boolean ranged = false;
            for (String field : header.split("\r\n")) {
                int separator = field.indexOf(':');
                if (separator <= 0) continue;
                String name = field.substring(0, separator);
                String value = field.substring(separator + 1).strip();
                if (name.equalsIgnoreCase("x-amz-version-id")) matchedVersion = version.equals(value);
                if (name.equalsIgnoreCase("content-range")) ranged = value.startsWith("bytes ");
            }
            return matchedVersion && ranged;
        }

        @Override
        public void close() {
            armed.compareAndSet(this, null);
            release.complete(null);
        }
    }

    private static final class RequestLine {
        private final ByteArrayOutputStream line = new ByteArrayOutputStream();
        private boolean overflow;

        void observe(byte next, Hold read, AtomicReference<Hold> selected) {
            if (next == '\n') {
                if (!overflow && read.matches(line.toString(StandardCharsets.US_ASCII).stripTrailing())) {
                    selected.compareAndSet(null, read);
                }
                clear();
            } else if (!overflow && line.size() < MAX_LINE) {
                line.write(next);
            } else {
                overflow = true;
            }
        }

        void clear() {
            overflow = false;
            line.reset();
        }
    }
}
