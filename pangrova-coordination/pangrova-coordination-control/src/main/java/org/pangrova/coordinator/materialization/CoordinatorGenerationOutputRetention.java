package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.enums.ReadSnapshotState;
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
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits.Capture;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits.GenerationOutput;
import org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver.PinnedPublication;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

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
                    capture.fingerprint(), capture.manifestSha256(), Optional.empty());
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
        var evidence = generation.evidence().orElseThrow(() ->
                MaterializationException.evidenceMismatch("Generation lacks original commit evidence"));
        if (!generation.producingAttempt().value().equals(output.attemptId())
                || !evidence.connectorId().equals(output.connectorId())
                || !evidence.commitFingerprint().equals(output.fingerprint())
                || !evidence.manifestHash().equals(output.manifestSha256())) {
            throw MaterializationException.evidenceMismatch("Generation differs from its original commit capture");
        }
        var table = generation.physicalTable();
        var tenant = generation.object().tenant().value();
        var scope = RetainedCatalogDeployment.open(catalogs, table.catalog(), tenant);
        requireConnector(scope, output.connectorId());
        var session = scopedSession(table, tenant, "system:materialization-gc");
        var metadata = scope.serving().getMetadata(session);
        requireAutomaticRetirement(metadata);
        var receipt = output.receipt(generation.id(), table);
        var retention = metadata.generationOutputRetention(session);
        var handle = metadata.getPhysicalTableHandle(session, receipt.table());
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
        } else {
            var allocated = requireAllocatedOutput(scope, metadata, session, handle, output);
            var registration = catalogs.tableControl().find(table.catalog(), table.schema(), table.table())
                    .orElseThrow(() -> MaterializationException.evidenceMismatch("Output registration is missing"));
            if (!registration.isUsable() || !tenant.equals(registration.observationTenant())
                    || registration.createdAt().isAfter(evidence.committedAt())
                    || registration.provenance() != org.pangrova.table.api.enums.TableControlProvenance.CREATED) {
                throw MaterializationException.evidenceMismatch("Output lacks its original managed CREATE");
            }
            catalogs.tableControl().requireActiveIdentity(registration, Optional.of(allocated), "output retirement");
            scope.verifyCurrent();
            metadata.retireMaterializationOutput(session, handle, allocated, OptionalLong.of(output.version()));
            scope.verifyCurrent();
            catalogs.tableControl().registrations().markDropped(registration);
            return;
        }
        scope.verifyCurrent();
        metadata.dropTable(session, handle);
        scope.verifyCurrent();
        retention.ifPresent(owner -> owner.release(receipt));
        scope.verifyCurrent();
    }

    private static TableIdentity requireAllocatedOutput(RetainedCatalogDeployment scope,
            ConnectorMetadata metadata, ConnectorSession session, ConnectorTableHandle handle,
            GenerationOutput output) {
        var allocation = output.physicalIdentity().orElseThrow(() ->
                MaterializationException.evidenceMismatch("Generation lacks its original physical allocation"));
        scope.requireExpected(allocation.catalogSha256());
        if (handle == null) {
            throw MaterializationException.evidenceMismatch("Missing physical output has no retirement receipt");
        }
        // Bind the current head, never the old time-travel selector. A schema-only change can keep the snapshot.
        var live = metadata.bindReadWithIdentityCheck(session, handle, handle, identity -> {
            var current = identity.orElseThrow(() ->
                    MaterializationException.evidenceMismatch("Generation live identity is missing"));
            if (!allocation.equals(MaterializationAdmissionEvidence.physical(scope.fingerprint(), current))) {
                throw MaterializationException.evidenceMismatch("Live generation differs from its physical allocation");
            }
        });
        var selected = live.schemaIdentity().orElseThrow(() ->
                MaterializationException.evidenceMismatch("Generation selected identity is missing"));
        if (live.snapshotId().orElse(-1L) != output.version()
                || !allocation.equals(MaterializationAdmissionEvidence.physical(
                        scope.fingerprint(), selected.tableIdentity()))) {
            throw MaterializationException.evidenceMismatch("Current generation differs from its captured output");
        }
        return selected.tableIdentity();
    }

    /** Before plan admission, only a pristine managed CREATE within the original reservation can be retired. */
    void retireUnused(Generation generation, NativeMaterializationCommits commits) {
        var table = generation.physicalTable();
        String tenant = generation.object().tenant().value();
        var scope = RetainedCatalogDeployment.open(catalogs, table.catalog(), tenant);
        var registration = catalogs.tableControl().find(table.catalog(), table.schema(), table.table())
                .orElseThrow(() -> MaterializationException.evidenceMismatch("Candidate registration is missing"));
        if (!registration.isUsable() || registration.metadataRevision() != 1
                || registration.provenance() != org.pangrova.table.api.enums.TableControlProvenance.CREATED
                || !tenant.equals(registration.observationTenant())
                || !commits.unusedCandidate(generation, registration.createdAt(), registration.ownerPrincipal())) {
            throw MaterializationException.evidenceMismatch("Candidate lacks its unused original CREATE");
        }
        var session = scopedSession(table, tenant, "system:materialization-gc");
        var metadata = scope.serving().getMetadata(session);
        requireAutomaticRetirement(metadata);
        var name = new org.pangrova.connector.api.metadata.table.SchemaTableName(table.schema(), table.table());
        var handle = metadata.getPhysicalTableHandle(session, name);
        if (handle == null) {
            throw MaterializationException.evidenceMismatch("Missing candidate has no retirement receipt");
        }
        var selected = metadata.bindRead(session, handle);
        var version = metadata.observeVersion(session, handle).orElseThrow(() ->
                MaterializationException.evidenceMismatch("Candidate has no immutable version"));
        if (selected.state() != ReadSnapshotState.EMPTY || !registration.format().equals(version.format())
                || !version.token().equals(registration.versionToken())) {
            throw MaterializationException.evidenceMismatch("Candidate changed after its original CREATE");
        }
        var original = selected.schemaIdentity().orElseThrow(() ->
                MaterializationException.evidenceMismatch("Candidate lacks its physical schema")).tableIdentity();
        catalogs.tableControl().requireActiveIdentity(registration, Optional.of(original), "candidate retirement");
        scope.verifyCurrent();
        metadata.retireMaterializationOutput(session, handle, original, OptionalLong.empty());
        scope.verifyCurrent();
        catalogs.tableControl().registrations().markDropped(registration);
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
