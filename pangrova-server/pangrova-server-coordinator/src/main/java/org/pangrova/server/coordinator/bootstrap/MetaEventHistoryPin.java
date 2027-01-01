package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.HistoryPin;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.HexFormat;
import java.util.Optional;
import java.util.Set;

/** Compile only the event declaration at the Dataset's pinned version. This does not grant a scan. */
final class MetaEventHistoryPin implements HistoryPin {
    private final CoordinatorMetaRuntime runtime;
    private final ConnectorQueryAuthority owner;
    private final ConnectorReadSelection binding;
    private final Set<String> names;
    private final Runnable recheck;
    private final SelectedTableRead evidence;

    private MetaEventHistoryPin(CoordinatorMetaRuntime runtime, ConnectorQueryAuthority owner,
            String principal, long authorizationRevision, SourceSnapshot original,
            ConnectorTableMetadata shape, RealtimeEventPublicationObservation row,
            ConnectorReadSelection binding, Runnable recheck) {
        this.runtime = runtime;
        this.owner = owner;
        this.binding = binding;
        this.names = Set.copyOf(shape.columns());
        this.recheck = recheck;
        var base = original.reference();
        var table = original.table().key().table();
        var name = new QualifiedTableName(base.deployment().catalog(), table.schema(), table.table());
        var identity = new TableIdentity("LANCE", base.tableId(), base.datasetUri(),
                HexFormat.of().formatHex(base.schemaSha256()));
        if (owner.isClosed() || base.version() != (row.hasMergedData() ? 3 : 2)
                || row.getRows() < 0 || row.hasMergedData() != (row.getRows() > 0)
                || binding.snapshotId().orElseThrow() != base.version() || binding.physicalOwner().isPresent()
                || !binding.statistics().equals(TableStatistics.UNKNOWN) || binding.statisticsVersion().isPresent()
                || !identity.equals(binding.handle().tableIdentity().orElseThrow())
                || !binding.sourceIdentity().equals("lance-v1:" + base.membershipId() + ":"
                        + HexFormat.of().formatHex(base.manifestSha256()))
                || !shape.equals(binding.declaration().requireExactDeclaration())
                || !table.equals(shape.table()) || names.isEmpty() || names.size() != shape.columns().size()) {
            throw denied();
        }
        var manifest = MetaRealtimeEventPublication.exact(row, row.getManifest(), base.manifestRelativePath());
        this.evidence = new SelectedTableRead(base.tenant(), principal, authorizationRevision, base.deployment(),
                name, identity, base.generation(), base.version(), base.membershipId(),
                new MetadataReceipt(manifest.uri(), manifest.revision(), manifest.sha256()), Optional.of(this));
    }

    static SelectedTableRead issue(CoordinatorMetaRuntime runtime, ConnectorQueryAuthority owner,
            String principal, long authorizationRevision, SourceSnapshot original,
            ConnectorTableMetadata shape, RealtimeEventPublicationObservation row,
            ConnectorReadSelection binding, Runnable recheck) {
        return new MetaEventHistoryPin(runtime, owner, principal, authorizationRevision, original,
                shape, row, binding, recheck).evidence;
    }

    /** Current read authority proves liveness. A renewal may advance only expiry. */
    static boolean sameAuthority(DdlOwner original, DdlOwner current) {
        var first = original.anchor();
        var live = current.anchor();
        return original.coordinatorCertificate().equals(current.coordinatorCertificate())
                && original.enrollmentRevision() == current.enrollmentRevision()
                && first.executionId().equals(live.executionId()) && first.ownerId().equals(live.ownerId())
                && first.ownerIncarnation().equals(live.ownerIncarnation())
                && first.fencingToken() == live.fencingToken() && first.acquiredAt().equals(live.acquiredAt())
                && !live.expiresAt().isBefore(first.expiresAt());
    }

    static boolean sameOriginal(RealtimeEventPublicationObservation initial,
            RealtimeEventPublicationObservation reopened) {
        return facts(initial).equals(facts(reopened));
    }

    private static RealtimeEventPublicationObservation facts(RealtimeEventPublicationObservation row) {
        return row.toBuilder().clearSelection().clearObservedAt().clearObservationExpiresAt().clearApplied().build();
    }

    @Override public String queryId() { return owner.queryId(); }

    @Override
    public void verify(ConnectorQueryAuthority current, ConnectorReadSelection selected, SelectedTableRead read) {
        if (current != owner || owner.isClosed() || selected != binding || evidence != read) throw denied();
        recheck.run();
        if (owner.isClosed()) throw denied();
    }

    Set<String> require(CoordinatorMetaCatalogAuthority.Access access, SelectedTableRead read) {
        var name = evidence.name();
        if (evidence != read || owner.isClosed() || access.runtime() != runtime
                || !read.tenant().equals(access.tenant()) || !read.principal().equals(access.principal())
                || read.authorizationRevision() != access.revision()
                || !access.canAccessSchema(name.catalog(), name.schema())
                || !access.canSelectTable(name.catalog(), name.schema(), name.table())) throw denied();
        var descriptor = access.catalog(name.catalog()).orElseThrow(MetaEventHistoryPin::denied);
        if (!"lance".equals(descriptor.provider()) || descriptor.revision() != read.deployment().revision()
                || !descriptor.incarnationId().equals(read.deployment().incarnation())) throw denied();
        access.requireLive();
        return names;
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("The original event history declaration is unavailable");
    }
}
