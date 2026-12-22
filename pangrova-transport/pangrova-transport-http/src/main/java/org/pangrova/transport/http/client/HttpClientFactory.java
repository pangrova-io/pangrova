package org.pangrova.transport.http.client;

import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Factory for creating managed internal RPC HTTP clients with connection pooling.
 * Cluster traffic uses direct connections so a host JVM proxy cannot intercept
 * Worker registration, task dispatch, status reports, or heartbeats.
 * Returns ManagedHttpClient so callers can shut down the backing thread pool.
 */
public final class HttpClientFactory {

    private HttpClientFactory() {}

    /** Creates a ManagedHttpClient with the given configuration. */
    public static ManagedHttpClient create(HttpClientConfig config) {
        return create(config, null);
    }

    /** Explicit per-service TLS trust, retaining the same direct internal transport and managed owner. */
    public static ManagedHttpClient create(HttpClientConfig config, javax.net.ssl.SSLContext tls) {
        int poolSize = Math.min(config.maxConnections(), Runtime.getRuntime().availableProcessors());
        String threadPrefix = config.name() + "-http-client";
        AtomicInteger counter = new AtomicInteger(0);
        // The transport owns its lazy executor threads, not the thread that first
        // submits a request or the independently managed connector's SDK scope.
        ClassLoader owner = Thread.currentThread().getContextClassLoader();
        ExecutorService executor = Executors.newFixedThreadPool(poolSize, r -> {
            Thread t = new Thread(r, threadPrefix + "-" + counter.getAndIncrement());
            t.setContextClassLoader(owner);
            t.setDaemon(true);
            return t;
        });
        var builder = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(config.connectTimeout())
                .executor(executor)
                .proxy(ProxySelector.of(null));
        try {
            if (tls != null) builder.sslContext(tls);
            return new ManagedHttpClient(builder.build(), executor);
        } catch (RuntimeException | Error failure) {
            executor.shutdown();
            throw failure;
        }
    }

    /** Creates a ManagedHttpClient with default configuration (64 connections, 5s connect, 30s request). */
    public static ManagedHttpClient createDefault() {
        return create(HttpClientConfig.DEFAULT);
    }
}
