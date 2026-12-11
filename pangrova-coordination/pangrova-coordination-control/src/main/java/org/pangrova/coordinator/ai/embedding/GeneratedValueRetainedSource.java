package org.pangrova.coordinator.ai.embedding;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

/** Exact generated source read and physical hold through the original retained connector SPI. */
@Internal
public final class GeneratedValueRetainedSource {
    private GeneratedValueRetainedSource() {}

    /** Selects exactly the original source version or its positively proven empty declaration. */
    public static ConnectorReadSelection select(QualifiedTableName table, String snapshot,
            ConnectorSession session, ConnectorMetadata metadata) {
        var name = new SchemaTableName(table.schema(), table.table());
        var current = metadata.getPhysicalTableHandle(session, name);
        if (current == null) throw new IllegalStateException("Generated source table is unavailable");
        boolean empty = GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT.equals(snapshot);
        var handle = empty ? current : current.withTimeTravelSnapshot(snapshot);
        if (!empty && handle == current) throw new IllegalStateException("Generated source lacks an exact selection");
        var selected = metadata.bindRead(session, handle);
        boolean exact = empty ? selected.state() == ReadSnapshotState.EMPTY
                : selected.state() == ReadSnapshotState.SNAPSHOT
                        && snapshot.equals(Long.toString(selected.snapshotId().orElseThrow()));
        if (!exact || selected.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || !name.equals(selected.declaration().metadata().table())
                || selected.handle().incrementalRange().isPresent()
                || selected.schemaIdentity().isEmpty() || selected.physicalOwner().isEmpty()) {
            throw new IllegalStateException("Generated source lacks its fixed exact physical declaration");
        }
        metadata.validateReadBinding(session, selected);
        return selected;
    }

    static GeneratedValueSnapshotPin.Source source(WriteCommitEntry write, RetainedCatalogDeployment deployment,
            ConnectorReadSelection selection) {
        var table = selection.schemaIdentity().orElseThrow().tableIdentity();
        var owner = selection.physicalOwner().orElseThrow().identity();
        return new GeneratedValueSnapshotPin.Source(write.queryId(), write.commitFingerprint(),
                deployment.fingerprint(), table.format(), table.formatTableUuid(), table.location(),
                table.schemaFingerprint(), selection.sourceIdentity(), owner);
    }

    /** Compares the complete selected physical source with its original generation evidence. */
    public static boolean matches(GeneratedValueSnapshotPin.Source expected, RetainedCatalogDeployment deployment,
            ConnectorReadSelection selected) {
        var table = selected.schemaIdentity().orElseThrow().tableIdentity();
        var observed = new GeneratedValueSnapshotPin.Source(expected.queryId(), expected.commitFingerprint(),
                deployment.fingerprint(), table.format(), table.formatTableUuid(), table.location(),
                table.schemaFingerprint(), selected.sourceIdentity(),
                selected.physicalOwner().orElseThrow().identity());
        return expected.samePhysicalSource(observed);
    }

    static void acquire(QualifiedTableName table, ConnectorSession session, ConnectorMetadata metadata,
            GeneratedValueSnapshotPin.Reservation request, RetainedCatalogDeployment deployment) {
        var provider = metadata.getGeneratedValueSnapshotPinProvider(session).orElseThrow(() ->
                new IllegalStateException("Generated source lacks its original retained snapshot provider"));
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(request.ownerDigest());
        provider.pinRetainedSnapshot(table.catalog(), table.schema(), table.table(),
                request.sourceSnapshot(), owner, identity(request.source()));
        deployment.verifyCurrent();
        validate(table, session, metadata, request, deployment);
    }

    /** Independently validates the exact retained provider owner and selected physical read. */
    public static void validate(QualifiedTableName table, ConnectorSession session, ConnectorMetadata metadata,
            GeneratedValueSnapshotPin.Reservation request, RetainedCatalogDeployment deployment) {
        var provider = metadata.getGeneratedValueSnapshotPinProvider(session).orElseThrow(() ->
                new IllegalStateException("Generated source lacks its original retained snapshot provider"));
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(request.ownerDigest());
        provider.validateRetainedSnapshot(table.catalog(), table.schema(), table.table(),
                request.sourceSnapshot(), owner, identity(request.source()));
        var selected = select(table, request.sourceSnapshot(), session, metadata);
        if (!matches(request.source(), deployment, selected)) {
            throw new IllegalStateException("Generated source differs from its original retained physical identity");
        }
        deployment.verifyCurrent();
    }

    /** Releases exactly the independently claimed terminal generation's real connector owner. */
    static void release(GeneratedValueSnapshotPin.Reservation request,
            org.pangrova.metadata.catalog.registry.CatalogRegistry catalogs) {
        var tables = request.authority().authorizationScope().permissions().stream()
                .filter(permission -> permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT
                        && permission.table().toString().equals(request.sourceId()))
                .map(org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission::table)
                .distinct().toList();
        if (tables.size() != 1) throw new IllegalStateException("Generated retained cleanup source is ambiguous");
        var table = tables.get(0);
        var session = new ReleaseSession(table, request.authority().principal(), request.tenantId());
        try (var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation()) {
            compilation.execute(session, scoped -> {
                var deployment = RetainedCatalogDeployment.open(catalogs, table.catalog(), request.tenantId())
                        .requireExpected(request.source().catalogDeploymentSha256());
                var metadata = deployment.queryCatalog(scoped).metadata();
                var provider = metadata.getGeneratedValueSnapshotPinProvider(scoped).orElseThrow(() ->
                        new IllegalStateException("Generated retained owner has no physical release provider"));
                provider.unpinRetainedSnapshot(table.catalog(), table.schema(), table.table(),
                        request.sourceSnapshot(), SnapshotPinOwner.forGeneratedValueGeneration(request.ownerDigest()),
                        identity(request.source()));
                deployment.verifyCurrent();
                return Boolean.TRUE;
            });
        }
    }

    private record ReleaseSession(QualifiedTableName table, String principal, String tenant)
            implements ConnectorSession {
        @Override public String getUser() { return principal; }
        @Override public java.util.Optional<String> getCatalog() { return java.util.Optional.of(table.catalog()); }
        @Override public java.util.Optional<String> getSchema() { return java.util.Optional.of(table.schema()); }
        @Override public java.util.Map<String, String> getProperties() {
            return java.util.Map.of("tenant_id", tenant);
        }
        @Override public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }
    }

    private static TableIdentity identity(GeneratedValueSnapshotPin.Source source) {
        return new TableIdentity(source.format(), source.tableUuid(), source.location(), source.schemaFingerprint());
    }
}
