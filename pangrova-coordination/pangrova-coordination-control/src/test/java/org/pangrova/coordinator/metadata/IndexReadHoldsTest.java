package org.pangrova.coordinator.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexReadHoldsTest {
    private final SourceCatalogDeployment deployment = new SourceCatalogDeployment("catalog", "incarnation", 1);
    private final SourceTableKey key = new SourceTableKey("tenant", new SchemaTableName("default", "records"));
    private final String membership = "ab".repeat(32);
    private final AcceptedSourceSnapshot source = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1,
            "s3://bucket/table", 2, "_pangrova/prepared/" + membership + ".manifest",
            new byte[32], new byte[32], 42, "V2", membership, 1, "cd".repeat(32));
    private final IndexReadHolds holds = new IndexReadHolds();
    private final Owner owner = new Owner();
    private final AtomicInteger releases = new AtomicInteger();
    private final ManagedSourceCatalog catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(
            ManagedSourceCatalog.class.getClassLoader(), new Class<?>[] {ManagedSourceCatalog.class},
            (proxy, method, args) -> {
                assertThat(method.getName()).isEqualTo("unpinRetainedSnapshot");
                assertThat(args[0]).isEqualTo(key);
                assertThat(args[1]).isEqualTo(SourceRetentionIdentity.from(source));
                assertThat(args[2]).isEqualTo(new SnapshotPinOwner("index-read:" + owner.queryId(), 0, membership));
                assertThat(owner.closed && owner.drained).isTrue();
                releases.incrementAndGet();
                return null;
            });

    @Test
    void repeatedPlansReleaseOnlyThroughTheOriginalDrainedOwner() {
        var first = holds.acquire(owner, key, source, catalog, pin -> Optional.of(7)).orElseThrow();
        assertThat(first.fieldId()).isEqualTo(7);
        assertThat(first.pin().attemptId()).isEqualTo(membership);
        assertThat(holds.acquire(owner, key, source, catalog, pin -> Optional.of(7))).contains(first);
        assertThatThrownBy(() -> holds.acquire(new Owner(), key, source, catalog, pin -> Optional.of(7)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> holds.cleanup(owner, deployment)).isInstanceOf(IllegalStateException.class);
        owner.closed = true;
        assertThatThrownBy(() -> holds.cleanup(owner, deployment)).isInstanceOf(IllegalStateException.class);
        owner.drained = true;
        holds.cleanup(owner, new SourceCatalogDeployment("other", "incarnation", 1));
        assertThat(releases).hasValue(0);
        holds.cleanup(owner, deployment);
        holds.cleanup(owner, deployment);
        assertThat(releases).hasValue(1);
    }

    @Test
    void unindexedPredicateCreatesNoReleaseTombstone() {
        assertThat(holds.acquire(owner, key, source, catalog, pin -> Optional.empty())).isEmpty();
        owner.closed = true;
        owner.drained = true;
        holds.cleanup(owner, deployment);
        assertThat(releases).hasValue(0);
    }

    @Test
    void unconfirmedAcquisitionStillReleasesItsOriginalHoldAfterDrain() {
        assertThatThrownBy(() -> holds.acquire(owner, key, source, catalog, pin -> {
            throw new IllegalStateException("Acquisition acknowledgement unavailable");
        })).isInstanceOf(IllegalStateException.class);
        owner.closed = true;
        assertThatThrownBy(() -> holds.cleanup(owner, deployment)).isInstanceOf(IllegalStateException.class);
        assertThat(releases).hasValue(0);
        owner.drained = true;
        holds.cleanup(owner, deployment);
        holds.cleanup(owner, deployment);
        assertThat(releases).hasValue(1);
    }

    @Test
    void unconfirmedLinkageFailurePreservesTheExactHoldUntilItsOwnerDrains() {
        var failure = new LinkageError("Index pin acknowledgement could not be linked");
        var acquired = new java.util.concurrent.atomic.AtomicReference<SnapshotPinOwner>();
        assertThatThrownBy(() -> holds.acquire(owner, key, source, catalog, pin -> {
            acquired.set(pin);
            throw failure;
        })).isSameAs(failure);
        assertThat(acquired.get()).isEqualTo(new SnapshotPinOwner("index-read:" + owner.queryId(), 0, membership));

        owner.closed = true;
        assertThatThrownBy(() -> holds.cleanup(owner, deployment)).isInstanceOf(IllegalStateException.class);
        assertThat(releases).hasValue(0);
        owner.drained = true;
        holds.cleanup(owner, deployment);
        holds.cleanup(owner, deployment);
        assertThat(releases).hasValue(1);
    }

    @Test
    void typedExtentRetainsEachPublicationAndReleasesExactlyOnceAfterPhysicalDrain() {
        var other = new SourceTableKey("tenant", new SchemaTableName("default", "another"));
        var otherSource = new AcceptedSourceSnapshot(deployment, "tenant", "another-table", 1,
                "s3://bucket/another", 3, "_pangrova/prepared/" + "ef".repeat(32) + ".manifest",
                new byte[32], new byte[32], 51, "V2", "ef".repeat(32), 1, "cd".repeat(32));
        var released = new ArrayList<List<Object>>();
        var typedCatalog = extentCatalog(released);
        var first = holds.acquireExtent(owner, key, source, typedCatalog, pin -> "first");
        assertThat(first.pin()).isEqualTo(SnapshotPinOwner.forBlobRead(owner.queryId()));
        assertThat(holds.acquireExtent(owner, key, source, typedCatalog, pin -> "first")).isEqualTo(first);
        var second = holds.acquireExtent(owner, other, otherSource, typedCatalog, pin -> "second");
        assertThat(second.pin()).isEqualTo(first.pin());
        assertThat(second.publication()).isNotEqualTo(first.publication());
        assertThatThrownBy(() -> holds.acquireExtent(new Owner(), other, otherSource, typedCatalog, pin -> "stale"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> holds.cleanup(owner, deployment)).isInstanceOf(IllegalStateException.class);
        owner.closed = true;
        assertThatThrownBy(() -> holds.cleanup(new Owner(), deployment)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> holds.cleanup(owner, deployment)).isInstanceOf(IllegalStateException.class);
        owner.drained = true;
        holds.cleanup(owner, new SourceCatalogDeployment("other", "incarnation", 1));
        assertThat(released).isEmpty();
        holds.cleanup(owner, deployment);
        holds.cleanup(owner, deployment);
        assertThat(released).containsExactlyInAnyOrder(List.of(key, first.publication(), first.pin()),
                List.of(other, second.publication(), second.pin()));
    }

    @Test
    void unconfirmedExtentRpcNeverUnpinsItsOriginalPublicationEvenAfterDrain() {
        var otherSource = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1,
                "s3://bucket/table", 3, "_pangrova/prepared/" + "ef".repeat(32) + ".manifest",
                new byte[32], new byte[32], 51, "V2", "ef".repeat(32), 1, "cd".repeat(32));
        var released = new ArrayList<List<Object>>();
        var typedCatalog = extentCatalog(released);
        holds.acquireExtent(owner, key, source, typedCatalog, pin -> "first");
        var confirmed = holds.acquireExtent(owner, key, otherSource, typedCatalog, pin -> "second");
        assertThatThrownBy(() -> holds.markExtentUnconfirmed(new Owner(), key, source))
                .isInstanceOf(IllegalStateException.class);
        holds.markExtentUnconfirmed(owner, key, source);
        holds.markExtentUnconfirmed(owner, key, source);
        // Subsequent successful operations cannot turn a lost RPC into a confirmed one.
        holds.acquireExtent(owner, key, source, typedCatalog, pin -> "third");
        owner.closed = true;
        owner.drained = true;
        holds.cleanup(owner, deployment);
        holds.cleanup(owner, deployment);
        assertThat(released).containsExactly(List.of(key, confirmed.publication(), confirmed.pin()));
    }

    @Test
    void unconfirmedExtentPinAcknowledgementReleasesOnlyAfterPhysicalDrain() {
        var released = new ArrayList<List<Object>>();
        var typedCatalog = extentCatalog(released);
        assertThatThrownBy(() -> holds.acquireExtent(owner, key, source, typedCatalog, pin -> {
            throw new IllegalStateException("Pin acknowledgement unavailable");
        })).isInstanceOf(IllegalStateException.class);
        owner.closed = true;
        assertThatThrownBy(() -> holds.cleanup(owner, deployment)).isInstanceOf(IllegalStateException.class);
        assertThat(released).isEmpty();
        owner.drained = true;
        holds.cleanup(owner, deployment);
        holds.cleanup(owner, deployment);
        assertThat(released).containsExactly(List.of(key, SourceRetentionIdentity.from(source),
                SnapshotPinOwner.forBlobRead(owner.queryId())));
    }

    private ManagedSourceCatalog extentCatalog(List<List<Object>> released) {
        return (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("unpinRetainedSnapshot");
                    assertThat(owner.closed && owner.drained).isTrue();
                    released.add(List.of(args));
                    return null;
                });
    }

    private static final class Owner implements ConnectorQueryAuthority {
        private boolean closed;
        private boolean drained;

        @Override public String queryId() { return "scalar-test"; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() {
            if (!drained) throw new IllegalStateException("Tasks are active");
        }
        @Override public ConnectorQueryOperation enterOperation() { return () -> { }; }
    }
}
