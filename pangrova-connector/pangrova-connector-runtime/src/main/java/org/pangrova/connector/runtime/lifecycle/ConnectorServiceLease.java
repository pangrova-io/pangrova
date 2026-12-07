package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/** Keeps one artifact-owned plugin service available, including deferred execution and joined resource close. */
@Internal
public final class ConnectorServiceLease<S> implements AutoCloseable {
    private final S service;
    private final ClassLoader owner;
    private final Runnable release;
    private int calls;
    private boolean closing;
    private boolean draining;
    private boolean released;

    ConnectorServiceLease(S service, ClassLoader owner, Runnable release) {
        this.service = Objects.requireNonNull(service);
        this.owner = Objects.requireNonNull(owner);
        this.release = Objects.requireNonNull(release);
    }

    /** All plugin entry points, including the close of objects obtained from the service, use this owner scope. */
    public <T> T call(Function<? super S, T> callback) {
        Objects.requireNonNull(callback);
        synchronized (this) {
            if (closing) throw new IllegalStateException("Connector service lease is closing");
            calls++;
        }
        try {
            return withContext(owner, () -> callback.apply(service));
        } finally {
            synchronized (this) {
                calls--;
            }
        }
    }

    static <T> T withContext(ClassLoader owner, Supplier<T> operation) {
        var thread = Thread.currentThread();
        var prior = thread.getContextClassLoader();
        thread.setContextClassLoader(owner);
        try {
            return operation.get();
        } finally {
            thread.setContextClassLoader(prior);
        }
    }

    /** Capture the host context before a plugin invokes this host-owned checkpoint. */
    public static Runnable hostCallback(Runnable callback) {
        Objects.requireNonNull(callback);
        var host = Thread.currentThread().getContextClassLoader();
        return () -> withContext(host, () -> {
            callback.run();
            return null;
        });
    }

    /** Closes the physical resource under its original context; a failed drain remains retryable. */
    public void closeAfter(Runnable drain) {
        Objects.requireNonNull(drain);
        synchronized (this) {
            if (released) return;
            closing = true;
            if (calls != 0 || draining) throw new IllegalStateException("Connector service still has active calls");
            draining = true;
        }
        // Never hold the ownership monitor while plugin code joins physical IO or calls back into the host.
        try {
            withContext(owner, () -> {
                drain.run();
                return null;
            });
            release.run();
            synchronized (this) {
                released = true;
            }
        } finally {
            synchronized (this) {
                draining = false;
            }
        }
    }

    @Override public void close() { closeAfter(() -> {}); }
}
