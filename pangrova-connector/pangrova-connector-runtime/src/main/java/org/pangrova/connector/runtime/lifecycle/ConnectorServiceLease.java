package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/** Keeps one artifact-owned plugin service available, including deferred execution and joined resource close. */
@Internal
public final class ConnectorServiceLease<S> implements AutoCloseable {
    private final Class<S> contract;
    private final S service;
    private final ClassLoader owner;
    private final Runnable release;
    private ConnectorInvocationScope scope;
    private int calls;
    private boolean closing;
    private boolean draining;
    private boolean released;

    ConnectorServiceLease(Class<S> contract, S service, ClassLoader owner, Runnable release) {
        this.contract = Objects.requireNonNull(contract);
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

    /**
     * Preserve the shared PageSink SPI and its real capabilities when the format service
     * returns a provider. Nested sinks remain owned by the lease until physically closed.
     */
    public synchronized ConnectorPageSinkProvider scopePageSinkProvider(ConnectorPageSinkProvider provider) {
        return invocationScope().pageSinkProvider(provider);
    }

    /** Exposes exactly the shared service selected by the host inventory, retaining its invocation lifetime. */
    public synchronized S scopedService() {
        return invocationScope().scopedService(contract, service);
    }

    private ConnectorInvocationScope invocationScope() {
        if (closing) throw new IllegalStateException("Connector service lease is closing");
        if (scope == null) scope = new ConnectorInvocationScope(owner, () -> {}, contract);
        return scope;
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
        return captureHostContext().callback(callback);
    }

    /** Captures the trusted host's context for typed, deferred authority callbacks. */
    public static HostContext captureHostContext() {
        return new HostContext(Thread.currentThread().getContextClassLoader());
    }

    public static final class HostContext {
        private final ClassLoader loader;

        private HostContext(ClassLoader loader) { this.loader = loader; }

        public <T> T call(Supplier<T> callback) {
            return withContext(loader, Objects.requireNonNull(callback));
        }

        public Runnable callback(Runnable callback) {
            Objects.requireNonNull(callback);
            return () -> run(callback);
        }

        /** Invokes the host-owned operation with its captured context. */
        public void run(Runnable callback) {
            Objects.requireNonNull(callback);
            call(() -> {
                callback.run();
                return null;
            });
        }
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
            if (scope != null) scope.closeServiceScope();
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
