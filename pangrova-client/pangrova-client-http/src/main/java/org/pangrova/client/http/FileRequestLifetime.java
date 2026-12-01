package org.pangrova.client.http;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Owns cancellation of one admitted Worker exchange, without asserting remote rollback. */
final class FileRequestLifetime implements AutoCloseable {
    private final AtomicBoolean sealed = new AtomicBoolean();
    private final AtomicReference<CompletableFuture<?>> exchange = new AtomicReference<>();

    boolean isOpen() {
        return !sealed.get();
    }

    void bind(CompletableFuture<?> future) {
        exchange.set(future);
        if (!isOpen()) future.cancel(true);
    }

    @Override
    public void close() {
        sealed.set(true);
        CompletableFuture<?> future = exchange.get();
        if (future != null) future.cancel(true);
    }
}
