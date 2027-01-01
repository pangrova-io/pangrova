package org.pangrova.coordinator.ai.embedding;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence.Selection;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

/** Exact generated source read and physical hold through the original retained connector SPI. */
@Internal
public final class GeneratedValueRetainedSource {
    private GeneratedValueRetainedSource() {}

    public static GeneratedValueSnapshotPin.Source source(WriteCommitEntry write, RetainedCatalogDeployment deployment,
            Selection selection) {
        var table = selection.evidence().schema().tableIdentity();
        var owner = selection.evidence().owner().identity();
        return new GeneratedValueSnapshotPin.Source(write.queryId(), write.commitFingerprint(),
                deployment.fingerprint(), table.format(), table.formatTableUuid(), table.location(),
                table.schemaFingerprint(), selection.read().sourceIdentity(), owner);
    }

    public static void acquire(QualifiedTableName table, ConnectorSession session, ConnectorMetadata metadata,
            GeneratedValueSnapshotPin.Reservation request, RetainedCatalogDeployment deployment) {
        var provider = metadata.getGeneratedValueSnapshotPinProvider(session).orElseThrow(() ->
                new IllegalStateException("Generated source lacks its original retained snapshot provider"));
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(request.ownerDigest());
        provider.pinRetainedSnapshot(table.catalog(), table.schema(), table.table(),
                request.sourceSnapshot(), owner, identity(request.source()));
        deployment.verifyCurrent();
        GeneratedValueSourceEvidence.validate(table, session, metadata, request, deployment);
    }

    /** Releases exactly the independently claimed terminal generation's real connector owner. */
    public static void release(GeneratedValueSnapshotPin.Reservation request,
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
