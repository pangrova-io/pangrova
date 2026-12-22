package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/** Process-local evidence of completed source ranges; the existing durable query and source owners decide release. */
@org.pangrova.common.concurrency.ThreadSafe
final class OriginalRetainedMediaHolds {
    private final ConcurrentHashMap<String, Held> holds = new ConcurrentHashMap<>();

    Attempt begin(ConnectorQueryAuthority authority, SourceTableKey key, SourceCatalogDeployment deployment,
            SourceRetentionIdentity identity, SourceExactClosureAuthority catalog) {
        Objects.requireNonNull(authority);
        var next = new Held(authority, key, deployment, identity, catalog);
        var existing = holds.putIfAbsent(authority.queryId(), next);
        var held = existing == null ? next : existing;
        if (held.owner != authority || !held.key.equals(key) || !held.deployment.equals(deployment)
                || !held.identity.equals(identity)) {
            throw new IllegalStateException("Original media hold differs from its actual query owner");
        }
        return held.begin();
    }

    void cleanup(ConnectorQueryAuthority authority, SourceCatalogDeployment deployment) {
        var held = holds.get(authority.queryId());
        if (held == null) return;
        if (held.owner != authority || !authority.isClosed()) {
            throw new IllegalStateException("Original media cleanup requires its closed query owner");
        }
        if (!held.deployment.equals(deployment)) return;
        authority.requireDrained();
        if (held.joined()) {
            try {
                // False is a valid retained outcome: no release when a durable
                // write exists or a terminal/no-issuance proof is absent.
                held.catalog.releaseOriginalMediaBeforeWrite(held.key, held.identity, authority.queryId());
            } catch (ExecutionOwnerLostException lost) {
                // The old process has no release authority. The original hold remains.
            }
        }
        holds.remove(authority.queryId(), held);
    }

    private static final class Held {
        private final ConnectorQueryAuthority owner;
        private final SourceTableKey key;
        private final SourceCatalogDeployment deployment;
        private final SourceRetentionIdentity identity;
        private final SourceExactClosureAuthority catalog;
        private int active;
        private boolean completed;
        private boolean uncertain;

        private Held(ConnectorQueryAuthority owner, SourceTableKey key, SourceCatalogDeployment deployment,
                SourceRetentionIdentity identity, SourceExactClosureAuthority catalog) {
            this.owner = owner;
            this.key = Objects.requireNonNull(key);
            this.deployment = Objects.requireNonNull(deployment);
            this.identity = Objects.requireNonNull(identity);
            this.catalog = Objects.requireNonNull(catalog);
        }

        synchronized Attempt begin() {
            active++;
            return new Attempt(this);
        }

        synchronized void exit(boolean joined) {
            if (active <= 0) throw new IllegalStateException("Original media operation is not owned");
            active--;
            completed |= joined;
            uncertain |= !joined;
        }

        synchronized boolean joined() {
            return active == 0 && completed && !uncertain;
        }
    }

    static final class Attempt implements AutoCloseable {
        private final Held held;
        private boolean joined;
        private boolean closed;

        private Attempt(Held held) { this.held = held; }

        synchronized void joined() { joined = true; }

        @Override public synchronized void close() {
            if (!closed) {
                closed = true;
                held.exit(joined);
            }
        }
    }
}
