package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.PublicationVerification;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits.Capture;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits.GenerationOutput;
import org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver.PinnedPublication;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Bridges the actual producer and no-reader retirement to the connector-owned immutable output hold. */
final class CoordinatorGenerationOutputRetention {
    private final CatalogRegistry catalogs;

    CoordinatorGenerationOutputRetention(CatalogRegistry catalogs) {
        this.catalogs = Objects.requireNonNull(catalogs);
    }

    void acquire(PublicationVerification verification, Capture capture) {
        var generation = verification.generation();
        var table = generation.physicalTable();
        var tenant = generation.object().tenant().value();
        var scope = RetainedCatalogDeployment.open(catalogs, table.catalog(), tenant);
        var session = scopedSession(table, tenant, verification.attempt().definer().name());
        var metadata = scope.serving().getMetadata(session);
        metadata.generationOutputRetention(session).ifPresent(retention -> {
            requireConnector(scope, verification.evidence().connectorId());
            var output = new GenerationOutput(generation.producingAttempt().value(),
                    verification.evidence().connectorId(), capture.publishedVersion(),
                    capture.fingerprint(), capture.manifestSha256());
            retention.acquire(output.receipt(generation.id(), table));
        });
        scope.verifyCurrent();
    }

    record ReadSelection(RetainedGenerationOutput.Receipt receipt, PinnedPublication publication) {}

    Optional<ReadSelection> restore(PublishedMaterialization publication, GenerationOutput output,
            ConnectorSession reader) {
        var table = publication.physicalTable();
        var tenant = publication.object().tenant().value();
        if (!tenant.equals(reader.getProperties().get("tenant_id"))) {
            throw new SecurityException("Generation read differs from its original tenant");
        }
        var scope = RetainedCatalogDeployment.open(catalogs, table.catalog(), tenant);
        var session = scopedSession(table, tenant, reader);
        var metadata = scope.queryCatalog(session).metadata();
        var receipt = output.receipt(publication.generation(), table);
        var result = metadata.generationOutputRetention(session).map(retention -> {
            requireConnector(scope, output.connectorId());
            // Once a format owns the captured output, a missing hold is not an ordinary live read.
            var original = retention.restore(receipt).orElseThrow(() ->
                    MaterializationException.evidenceMismatch("Original generation hold is missing"));
            if (original.version() != receipt.version()) {
                throw MaterializationException.evidenceMismatch(
                        "Retained generation version differs from its committed output");
            }
            return new ReadSelection(receipt, new PinnedPublication(receipt.version(), selected -> {
                if (!original.readIdentity().equals(selected.sourceIdentity())) {
                    throw MaterializationException.evidenceMismatch(
                            "Selected output differs from its held identity");
                }
                retention.requireSelection(receipt, selected);
                scope.verifyCurrent();
            }));
        });
        scope.verifyCurrent();
        return result;
    }

    void retire(Generation generation, GenerationOutput output) {
        var table = generation.physicalTable();
        var tenant = generation.object().tenant().value();
        var scope = RetainedCatalogDeployment.open(catalogs, table.catalog(), tenant);
        requireConnector(scope, output.connectorId());
        var session = scopedSession(table, tenant, "system:materialization-gc");
        var metadata = scope.serving().getMetadata(session);
        requireAutomaticRetirement(metadata);
        var receipt = output.receipt(generation.id(), table);
        var retention = metadata.generationOutputRetention(session);
        var handle = metadata.getTableHandle(session, receipt.table());
        if (retention.isPresent()) {
            var owner = retention.orElseThrow();
            if (handle == null) {
                scope.verifyCurrent();
                if (!owner.finishRetirementWithoutHead(receipt)) {
                    throw MaterializationException.evidenceMismatch(
                            "Original generation head is absent; retirement acknowledgement is unproven");
                }
                scope.verifyCurrent();
                return;
            }
            var original = owner.restore(receipt).orElseThrow(() ->
                    MaterializationException.evidenceMismatch("Original generation retirement is not proven"));
            if (original.version() != receipt.version()) {
                throw MaterializationException.evidenceMismatch("Original generation receipt changed");
            }
            var live = metadata.bindRead(session, handle);
            if (live.snapshotId().orElse(-1L) != receipt.version()
                    || !original.readIdentity().equals(live.sourceIdentity())) {
                throw MaterializationException.evidenceMismatch("Live table is not the captured generation");
            }
            owner.requireSelection(receipt, live);
        }
        // A captured ordinary output, e.g. Iceberg, keeps its existing format's ordinary lifecycle.
        scope.verifyCurrent();
        if (handle != null) metadata.dropTable(session, handle);
        scope.verifyCurrent();
        retention.ifPresent(owner -> owner.release(receipt));
        scope.verifyCurrent();
    }

    static void requireAutomaticRetirement(ConnectorMetadata metadata) {
        if (!metadata.supportsAutomaticMaterializationRetirement()) {
            throw MaterializationException.evidenceMismatch(
                    "Connector does not support automatic materialization physical retirement");
        }
    }

    private static void requireConnector(RetainedCatalogDeployment scope, String connectorId) {
        if (!scope.descriptor().provider().equals(connectorId)) {
            throw MaterializationException.evidenceMismatch("Generation commit belongs to another connector");
        }
    }

    private static ConnectorSession scopedSession(PhysicalTableRef table, String tenant, String principal) {
        return DefaultConnectorSession.fromSessionContext(new MetadataSessionContext(principal, table.catalog(),
                table.schema(), null, null, Map.of(), tenant, null, null));
    }

    private static ConnectorSession scopedSession(PhysicalTableRef table, String tenant, ConnectorSession reader) {
        var authority = reader.getQueryAuthority();
        String queryId = authority.map(value -> value.queryId()).orElseThrow();
        return DefaultConnectorSession.fromSessionContext(new MetadataSessionContext(reader.getUser(), table.catalog(),
                table.schema(), null, null, reader.getProperties(), tenant, null, queryId, authority));
    }
}
