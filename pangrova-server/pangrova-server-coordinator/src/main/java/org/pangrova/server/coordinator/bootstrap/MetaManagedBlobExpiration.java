package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;
import org.pangrova.metastore.client.LanceDeclarationClient.BlobAcceptance;
import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.protocol.catalog.LanceBlobRetention;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.types.value.TypedRow;

import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** Session-bound metadata from the live original Native Blob, never an ordinary or process-local catalog. */
record MetaManagedBlobExpiration(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection catalogs,
        Optional<Path> plugins) implements ControlledTableMaintenance.ManagedBlobExpiration {

    @Override public List<TypedRow> withOriginal(TableControlRecord record, ConnectorSession session,
            Function<ConnectorMetadata, List<TypedRow>> execute) {
        var cut = select(record, session);
        var original = cut.original();
        var proof = original.head().orElseThrow();
        var key = new SourceTableKey(cut.name().tenant(), new SchemaTableName(record.schema(), record.table()));
        var declared = new SourceTableState(key, proof.physicalId(), original.uri(), proof.generation(), 1,
                0, 0, proof.schema().toByteArray(), proof.declaration().toByteArray());
        // Keep the actual plugin/classloader alive for the complete SQL run.
        return MetaLanceCreation.installed(plugins, format -> {
            var source = format.project(record.catalog(), declared, original.version(), original.rows());
            if (source.revision() != proof.revision() || source.version() != original.version()) {
                throw new SecurityException("Native Blob metadata head differs from its declaration");
            }
            var snapshot = new AcceptedSourceSnapshot(cut.deployment(), key.tenant(), proof.physicalId(),
                    proof.generation(), original.uri(), original.version(), "_pangrova/prepared/"
                    + original.commitFingerprint() + ".manifest", HexFormat.of().parseHex(original.manifestSha256()),
                    proof.schema().toByteArray(), original.manifest().revision().sizeBytes(), "V2",
                    original.commitFingerprint(), cut.deployment().revision(), original.storageScope());
            Runnable revalidate = () -> same(cut, select(record, session));
            return execute.apply(format.retention(record.catalog(), source, snapshot, session,
                    (caller, request, fence) -> {
                        if (caller != session || !request.run().tableId().equals(record.tableId())
                                || !request.actor().equals(session.getUser())) throw new SecurityException("Changed retention owner");
                        fence.run();
                        var current = select(record, caller);
                        same(cut, current);
                        var access = current.access();
                        var runtime = access.runtime();
                        var end = access.deadline();
                        runtime.requireExistingExecutionLease(access.workflow());
                        var actor = runtime.readCoordinatorEnrollment(end);
                        if (!actor.getIdentity().equals(runtime.currentProcessFence().getIdentity()))
                            throw new SecurityException("Changed retention Coordinator");
                        runtime.tableMaintenance().requireProtectedBlob(actor, current.name(), request.run().runId(),
                                end, access.workflow());
                        access.requireLive();
                        return new LanceBlobRetention.Outcome(request.dryRun(), 0, 0);
                    }, revalidate));
        });
    }

    private record Cut(CoordinatorMetaCatalogAuthority.Access access, SourceCatalogDeployment deployment,
            Name name, BlobAcceptance original) {}

    private static void same(Cut expected, Cut current) {
        if (!expected.name().equals(current.name()) || !expected.deployment().equals(current.deployment())
                || !expected.original().equals(current.original())) {
            throw new SecurityException("Original Blob publication or admission changed");
        }
    }

    private Cut select(TableControlRecord record, ConnectorSession session) {
        var tenant = session.getProperties().get("tenant_id");
        if (!record.isUsable() || !"LANCE".equals(record.format()) || record.catalogRevision() == null
                || !record.catalog().equals(session.getCatalog().orElseThrow())
                || record.observationTenant() != null && !record.observationTenant().equals(tenant)) {
            throw new SecurityException("Managed Blob control scope changed");
        }
        var access = authority.compactionAccess(tenant, session.getUser(), record.catalog(), record.schema(), record.table());
        var selected = access.catalog(record.catalog()).orElseThrow();
        var deployment = new SourceCatalogDeployment(record.catalog(), record.catalogIncarnationId(), record.catalogRevision());
        var descriptor = catalogs.requireLancePublication(deployment, tenant);
        if (!selected.matches(descriptor)) throw new SecurityException("Changed original catalog");
        catalogs.requireCurrent(tenant, List.of(selected));
        var name = new Name(tenant, access.principal(), access.revision(), record.catalog(), deployment.incarnation(),
                deployment.revision(), record.schema(), record.table());
        var end = access.deadline();
        var runtime = access.runtime();
        var original = runtime.sourcePublicationAuthority().lanceDeclarations().currentBlobForRetention(
                runtime.sourceActor(end), name, end, access.workflow());
        var head = original.head().orElseThrow();
        if (!head.physicalId().equals(record.formatTableUuid()) || !original.uri().equals(record.formatLocation())
                || !original.storageScope().equals(OrdinaryPublicationStorage.declarationScope(descriptor, original.uri()))) {
            throw new SecurityException("Native Blob is not the original controlled table");
        }
        access.requireLive();
        return new Cut(access, deployment, name, original);
    }
}
