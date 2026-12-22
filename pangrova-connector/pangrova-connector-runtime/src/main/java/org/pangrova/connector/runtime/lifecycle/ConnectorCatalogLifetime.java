package org.pangrova.connector.runtime.lifecycle;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;

/** Exact catalog invocations and caller-owned resources must drain before SDK shutdown. */
final class ConnectorCatalogLifetime {
    private final Map<Object, Resource> resources = new IdentityHashMap<>();
    private int invocations;
    private boolean stopping;
    private boolean shutdownInProgress;
    private boolean closed;

    synchronized void enter() {
        requireActive();
        invocations++;
    }

    synchronized void exit() {
        invocations--;
    }

    synchronized Resource own(Object delegate) {
        requireActive();
        return resources.computeIfAbsent(delegate, Resource::new);
    }

    synchronized boolean beginShutdown() {
        if (closed) return false;
        if (shutdownInProgress) throw new IllegalStateException("Connector shutdown is already in progress");
        if (invocations != 0 || !resources.isEmpty()) {
            throw new IllegalStateException("Connector catalog has undrained invocations or resources: "
                    + invocations + " invocations, " + resources.size() + " resources");
        }
        stopping = true;
        shutdownInProgress = true;
        return true;
    }

    synchronized void finishShutdown(boolean success) {
        closed = success;
        shutdownInProgress = false;
    }

    private void requireActive() {
        if (stopping) throw new IllegalStateException("Connector catalog is shutting down or closed");
    }

    final class Resource {
        private final Object delegate;
        private int users;
        private boolean closing;
        private boolean draining;
        private boolean released;

        private Resource(Object delegate) {
            this.delegate = Objects.requireNonNull(delegate);
        }

        boolean isReleased() {
            synchronized (ConnectorCatalogLifetime.this) {
                return released;
            }
        }

        boolean isDraining() {
            synchronized (ConnectorCatalogLifetime.this) {
                return draining;
            }
        }

        /** Admission and close are serialized against catalog shutdown and each other. */
        boolean enter(boolean close) {
            synchronized (ConnectorCatalogLifetime.this) {
                if (released) {
                    if (close) return false;
                    throw new IllegalStateException("Connector resource is closed");
                }
                requireActive();
                if (closing || (close && users != 0)) {
                    throw new IllegalStateException("Connector resource is in use or closing");
                }
                if (!close && draining) {
                    throw new IllegalStateException("Connector resource requires close retry");
                }
                if (close) {
                    draining = true;
                    closing = true;
                }
                users++;
                invocations++;
                return true;
            }
        }

        void exit(boolean close, boolean success) {
            synchronized (ConnectorCatalogLifetime.this) {
                users--;
                invocations--;
                if (close) {
                    if (success) {
                        released = true;
                        resources.remove(delegate);
                    }
                    closing = false;
                }
            }
        }
    }
}
