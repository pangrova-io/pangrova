package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/** One retained index source per ordinary whole-root query. A closed owner releases only after its tasks exit. */
@org.pangrova.common.concurrency.ThreadSafe
public final class IndexReadHolds {
    private final ConcurrentHashMap<String, Held> reads = new ConcurrentHashMap<>();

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

    void cleanup(ConnectorQueryAuthority owner, SourceCatalogDeployment deployment) {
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
