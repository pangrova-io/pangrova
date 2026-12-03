package org.pangrova.client.http;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.concurrency.ExecutorDrain;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Owns both the real loopback listener and its non-daemon request workers. */
final class LoopbackHttpServer implements AutoCloseable {
    private static final int WORKERS = 4;
    private static final long DRAIN_TIMEOUT_MS = 5_000;

    private final HttpServer server;
    private final ExecutorService executor;
    private boolean stopped;

    private LoopbackHttpServer(HttpServer server, ExecutorService executor) {
        this.server = server;
        this.executor = executor;
    }

    static LoopbackHttpServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService executor = null;
        try {
            executor = Executors.newFixedThreadPool(WORKERS);
            server.setExecutor(executor);
            server.start();
            return new LoopbackHttpServer(server, executor);
        } catch (RuntimeException | Error failure) {
            try {
                stopAndDrain(() -> server.stop(0), executor);
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    HttpServer server() {
        return server;
    }

    int port() {
        return server.getAddress().getPort();
    }

    boolean executorTerminated() {
        return executor.isTerminated();
    }

    @Override
    public void close() {
        stopAndDrain(() -> {
            if (!stopped) {
                server.stop(0);
                stopped = true;
            }
        }, executor);
    }

    static void closeAll(LoopbackHttpServer... owners) {
        Throwable failure = null;
        for (var owner : owners) {
            if (owner == null) continue;
            try {
                owner.close();
            } catch (RuntimeException | Error cleanup) {
                failure = appendFailure(failure, cleanup);
            }
        }
        rethrow(failure);
    }

    private static void stopAndDrain(Runnable stop, ExecutorService executor) {
        Throwable failure = null;
        try {
            stop.run();
        } catch (RuntimeException | Error cleanup) {
            failure = cleanup;
        }
        try {
            if (executor != null) ExecutorDrain.shutdownAndAwait(executor, DRAIN_TIMEOUT_MS);
        } catch (RuntimeException | Error cleanup) {
            failure = appendFailure(failure, cleanup);
        }
        rethrow(failure);
    }

    private static Throwable appendFailure(Throwable failure, Throwable cleanup) {
        if (failure == null) return cleanup;
        if (failure != cleanup) failure.addSuppressed(cleanup);
        return failure;
    }

    private static void rethrow(Throwable failure) {
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
    }
}
