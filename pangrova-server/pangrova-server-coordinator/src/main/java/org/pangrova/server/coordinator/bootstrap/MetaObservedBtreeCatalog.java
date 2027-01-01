package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceScalarRead;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.NativeObservedIndexPins;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/** The Meta SELECT anchor owns this pin through physical drain. No extra writer or reader lease is minted. */
final class MetaObservedBtreeCatalog extends MetaNativeSourceCatalog
        implements NativeObservedIndexPins, SourceExactClosureAuthority {
    private final CatalogDescriptor catalog;
    private final SourceSnapshot held;
    private final LanceScalarRead.Btree index;
    private final ConnectorQueryAuthority owner;
    private final Runnable current;
    private final AcceptedSourceClosure closure;
    private final Map<String, ExactReceipt> members;

    MetaObservedBtreeCatalog(CatalogDescriptor catalog, MetaNativeDatasetAuthorities.EligibleReads roles,
            SourceSnapshot held, LanceScalarRead.Btree index, ConnectorQueryAuthority owner, Runnable current) {
        super(catalog, roles, new MetaStageFileAuthority());
        this.catalog = catalog;
        this.held = held;
        this.index = index;
        this.owner = owner;
        this.current = current;
        members = index.ordered().stream().collect(Collectors.toUnmodifiableMap(ExactReceipt::uri, row -> row));
        closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(held.reference()),
                index.members().head().parent().orElseThrow().manifest(), members.size(), index.membershipSha256());
    }

    private void requireSource(AcceptedSourceSnapshot selected) {
        var binding = CatalogExecutionBindingFactory.from(catalog);
        if (!SourceSnapshotCodec.encode(held.reference(), binding).equals(SourceSnapshotCodec.encode(selected, binding))) {
            throw denied();
        }
    }

    @Override public Optional<Integer> pinObservedScalarIndex(SourceTableKey key, AcceptedSourceSnapshot source,
            String field, String queryId, SnapshotPinOwner pin, int segments) {
        if (!owner.queryId().equals(queryId) || segments != 1 || !"id".equals(field)) throw denied();
        requireSource(source);
        validateRetainedSnapshot(key, SourceRetentionIdentity.from(source), pin);
        return Optional.of(index.fieldId());
    }

    @Override public SourceSnapshot validateRetainedSnapshot(SourceTableKey key, SourceRetentionIdentity identity,
            SnapshotPinOwner pin) {
        if (!key.equals(held.table().key()) || !identity.equals(closure.publication())
                || !new SnapshotPinOwner("index-read:" + owner.queryId(), 0, identity.membershipId()).equals(pin)) {
            throw denied();
        }
        current.run();
        return held;
    }

    @Override public Optional<AcceptedSourceClosure> acceptedExactClosure(AcceptedSourceSnapshot source) {
        requireSource(source);
        current.run();
        return Optional.of(closure);
    }

    @Override public SelectedMembers selectAcceptedExactMembers(AcceptedSourceSnapshot source, List<Required> selected) {
        if (selected.size() > MAX_SELECTED_MEMBERS) throw denied();
        requireSource(source);
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var rows = selected.stream().map(required -> {
            var receipt = members.get(required.uri());
            if (receipt == null) throw denied();
            return receipt;
        }).toList();
        var digest = CatalogObjectMembership.verifyExact(scope, selected.iterator(), rows.iterator()).digest(scope);
        current.run();
        return new SelectedMembers(closure, rows, digest);
    }

    @Override public void visitAcceptedExactMembers(AcceptedSourceSnapshot source, Consumer<ExactReceipt> visitor) {
        requireSource(source);
        current.run();
        index.ordered().forEach(visitor);
    }

    @Override public Optional<Integer> pinObservedSearchIndex(SourceTableKey key, AcceptedSourceSnapshot source,
            String field, String queryId, SnapshotPinOwner pin) { throw denied(); }
    @Override public Optional<Residual> pinObservedResidualScalarIndex(SourceTableKey key, AcceptedSourceSnapshot source,
            String field, String queryId, SnapshotPinOwner pin) { throw denied(); }
    @Override public void enrollExactClosure(SourcePublicationReservation reservation) { throw denied(); }
    @Override public void admitExactClosure(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long count, String digest,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts) { throw denied(); }

    private static SecurityException denied() {
        return new SecurityException("Expected the original query's single-segment OSS B-tree pin");
    }
}
