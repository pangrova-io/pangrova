package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/** One retained index source per ordinary whole-root query. A closed owner releases only after its tasks exit. */
@org.pangrova.common.concurrency.ThreadSafe
public final class IndexReadHolds {
    private final ConcurrentHashMap<String, Held> reads = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ExtentQuery> extentReads = new ConcurrentHashMap<>();

    private record ExtentIdentity(SourceCatalogDeployment deployment, SourceTableKey key,
            SourceRetentionIdentity publication) {}

    private static final class ExtentQuery {
        private final ConnectorQueryAuthority owner;
        private final ConcurrentHashMap<ExtentIdentity, ExtentHeld> holds = new ConcurrentHashMap<>();

        private ExtentQuery(ConnectorQueryAuthority owner) {
            this.owner = owner;
        }
    }

    private static final class ExtentHeld {
        private final SnapshotPinOwner pin;
        private final ManagedSourceCatalog catalog;
        private boolean releaseNeeded;
        private boolean uncertain;

        private ExtentHeld(SnapshotPinOwner pin, ManagedSourceCatalog catalog) {
            this.pin = pin;
            this.catalog = catalog;
        }

        synchronized void acquired() {
            releaseNeeded = true;
        }

        synchronized void unconfirmed() {
            uncertain = true;
        }

        synchronized void release(ExtentIdentity identity) {
            if (releaseNeeded && !uncertain) {
                catalog.unpinRetainedSnapshot(identity.key(), identity.publication(), pin);
                releaseNeeded = false;
            }
        }
    }

    private record Held(ConnectorQueryAuthority owner, SourceCatalogDeployment deployment, SourceTableKey key,
            SourceRetentionIdentity publication, SnapshotPinOwner pin, ManagedSourceCatalog catalog,
            java.util.concurrent.atomic.AtomicBoolean releaseNeeded) {}

    /** Immutable selection tied to the original field and publication. */
    public record Selection(SourceRetentionIdentity publication, SnapshotPinOwner pin, int fieldId) {}

    /** Overlapping stage attempts use the same deterministic pin for the same durable owner. */
    public Optional<Selection> acquire(ConnectorQueryAuthority owner, SourceTableKey key,
            AcceptedSourceSnapshot source, ManagedSourceCatalog catalog,
            Function<SnapshotPinOwner, Optional<Integer>> pinObserved) {
        return acquireQualified(owner, key, source, catalog, pinObserved)
                .map(held -> new Selection(held.publication(), held.pin(), held.proof()));
    }

    public record QualifiedSelection<T>(SourceRetentionIdentity publication, SnapshotPinOwner pin, T proof) {}

    /** Carries evidence from the same original transaction that acquired the read hold. */
    public <T> Optional<QualifiedSelection<T>> acquireQualified(ConnectorQueryAuthority owner, SourceTableKey key,
            AcceptedSourceSnapshot source, ManagedSourceCatalog catalog,
            Function<SnapshotPinOwner, Optional<T>> pinObserved) {
        try (var permit = owner.enterOperation()) {
            var identity = SourceRetentionIdentity.from(source);
            var pin = new SnapshotPinOwner("index-read:" + owner.queryId(), 0, identity.membershipId());
            var candidate = new Held(owner, source.deployment(), key, identity, pin, catalog,
                    new java.util.concurrent.atomic.AtomicBoolean());
            var existing = reads.putIfAbsent(owner.queryId(), candidate);
            if (existing != null && (existing.owner() != owner || !existing.deployment().equals(source.deployment())
                    || !existing.key().equals(key) || !existing.publication().equals(identity))) {
                throw new IllegalStateException("Index read differs from its original retained owner");
            }
            var held = existing == null ? candidate : existing;
            try {
                return pinObserved.apply(pin).map(id -> {
                    held.releaseNeeded().set(true);
                    return new QualifiedSelection<>(identity, pin, id);
                });
            } catch (RuntimeException | LinkageError unconfirmed) {
                // The exact acquisition may have committed before its acknowledgement was lost.
                // Use the existing idempotent release only after this query's physical drain.
                held.releaseNeeded().set(true);
                throw unconfirmed;
            }
        }
    }

    /**
     * Holds the exact typed publication under the original durable query owner. Multiple tables and
     * versions in one query retain independent publication identities, not independent authorities.
     */
    public <T> QualifiedSelection<T> acquireExtent(ConnectorQueryAuthority owner, SourceTableKey key,
            AcceptedSourceSnapshot source, ManagedSourceCatalog catalog, Function<SnapshotPinOwner, T> pinObserved) {
        try (var permit = owner.enterOperation()) {
            var identity = extentIdentity(key, source);
            var query = extentReads.computeIfAbsent(owner.queryId(), ignored -> new ExtentQuery(owner));
            requireExtentOwner(query, owner);
            var held = query.holds.computeIfAbsent(identity, ignored ->
                    new ExtentHeld(SnapshotPinOwner.forBlobRead(owner.queryId()), catalog));
            try {
                T proof = Objects.requireNonNull(pinObserved.apply(held.pin), "Missing retained extent evidence");
                held.acquired();
                return new QualifiedSelection<>(identity.publication(), held.pin, proof);
            } catch (RuntimeException | LinkageError failure) {
                // The pin may have committed while its acknowledgement was in flight.
                held.acquired();
                throw failure;
            }
        }
    }

    /**
     * The caller records an unconfirmed standalone native operation before closing its original
     * query operation permit. Physical drain alone cannot prove a lost RPC acknowledgement.
     */
    public void markExtentUnconfirmed(ConnectorQueryAuthority owner, SourceTableKey key,
            AcceptedSourceSnapshot source) {
        var query = extentReads.get(owner.queryId());
        requireExtentOwner(query, owner);
        var held = query.holds.get(extentIdentity(key, source));
        if (held == null) throw new IllegalStateException("Missing original retained extent");
        held.unconfirmed();
    }

    private static ExtentIdentity extentIdentity(SourceTableKey key, AcceptedSourceSnapshot source) {
        return new ExtentIdentity(source.deployment(), key, SourceRetentionIdentity.from(source));
    }

    private static void requireExtentOwner(ExtentQuery query, ConnectorQueryAuthority owner) {
        if (query == null || query.owner != owner) {
            throw new IllegalStateException("Extent read differs from its original retained owner");
        }
    }

    void cleanup(ConnectorQueryAuthority owner, SourceCatalogDeployment deployment) {
        cleanupExtent(owner, deployment);
        cleanupIndex(owner, deployment);
    }

    private void cleanupExtent(ConnectorQueryAuthority owner, SourceCatalogDeployment deployment) {
        var query = extentReads.get(owner.queryId());
        if (query == null || query.holds.keySet().stream().noneMatch(key -> key.deployment().equals(deployment))) {
            return;
        }
        requireExtentOwner(query, owner);
        if (!owner.isClosed()) throw new IllegalStateException("Extent cleanup requires the original closed owner");
        owner.requireDrained();
        // Concurrent cleanup is idempotent, and release failures preserve the exact retry record.
        synchronized (query) {
            for (var entry : query.holds.entrySet()) {
                if (!entry.getKey().deployment().equals(deployment)) continue;
                entry.getValue().release(entry.getKey());
                query.holds.remove(entry.getKey(), entry.getValue());
            }
            if (query.holds.isEmpty()) extentReads.remove(owner.queryId(), query);
        }
    }

    private void cleanupIndex(ConnectorQueryAuthority owner, SourceCatalogDeployment deployment) {
        var held = reads.get(owner.queryId());
        if (held == null || !held.deployment().equals(deployment)) return;
        if (held.owner() != owner || !owner.isClosed()) {
            throw new IllegalStateException("Index cleanup requires the original closed owner");
        }
        owner.requireDrained();
        if (held.releaseNeeded().get()) {
            held.catalog().unpinRetainedSnapshot(held.key(), held.publication(), held.pin());
        }
        reads.remove(owner.queryId(), held);
    }
}
