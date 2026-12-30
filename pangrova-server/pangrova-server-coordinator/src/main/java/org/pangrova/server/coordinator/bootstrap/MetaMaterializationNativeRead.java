package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Pin;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MaterializationReaderClient.Observation;
import org.pangrova.metastore.client.MaterializationReaderClient.Request;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.stream.Collectors;

/** Decode only the Native object committed by the original query's confirmed materialization pin. */
record MetaMaterializationNativeRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets,
        CoordinatorMetaCatalogAuthority.Access access) implements MetaMaterializationReadAuthority.NativeRead {

    @Override public PlanningCatalog.Selection select(Request original, Observation observed, Pin pin) {
        access.requireLive();
        var capture = pin.capture();
        var catalog = access.catalog(pin.physical().catalog()).orElseThrow(MetaMaterializationNativeRead::denied);
        if (!catalog.incarnationId().equals(capture.catalogIncarnation())
                || catalog.revision() != capture.catalogRevision()) {
            throw denied();
        }
        projection.requireCurrent(access.tenant(), java.util.List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(catalog.name()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg)
                .orElseThrow(MetaMaterializationNativeRead::denied);
        var location = observed.protectedLocation().orElseThrow(MetaMaterializationNativeRead::denied);
        var receipt = new MetadataReceipt(location.metadataUri(), capture.metadataRevision(), capture.metadataSha256());
        var metadata = MetaIcebergOriginals.open(descriptor.properties(), secrets, access,
                location.root(), receipt).primary();
        // The fields are obtained from the exact immutable SDK metadata, not
        // the user's SELECT list and not a current catalog resolve.
        var decoder = MetaIcebergOriginals.decoder();
        var fields = decoder.exactSnapshotFields(capture.tableUuid(), location.root(), capture.nativeSnapshot(), metadata);
        var target = new IcebergInputReader.Target(access.tenant(), access.principal(), access.revision(),
                capture.logical().catalog(), capture.catalogIncarnation(), capture.catalogRevision(),
                pin.physical().schema(), pin.physical().table());
        var snapshot = new IcebergInputReader.Snapshot(capture.nativeHeadRevision(), capture.nativeSnapshot(),
                capture.nativeHeadSha256());
        var result = access.runtime().managedIcebergCatalogAuthority().inputs().readMaterialization(
                target, capture.tableUuid(), snapshot, original, observed.pinRevision(), fields,
                access.deadline(), access.workflow());
        if (result instanceof IcebergInputReader.Unavailable rejection) {
            throw MetaMaterializationRejection.classify(rejection.reason());
        }
        var input = (IcebergInputReader.Input) result;
        if (!input.uuid().equals(capture.tableUuid()) || !input.snapshot().equals(snapshot)
                || !input.table().location().equals(location.root())
                || !input.table().metadataLocation().equals(location.metadataUri())
                || !input.metadata().equals(capture.metadataRevision())
                || !input.metadataSha256().equals(capture.metadataSha256())
                || input.membershipSha256().isEmpty() || input.signedRosterSha256().isPresent()
                || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(column -> !column.readable() || column.requiresMask())
                || !input.columns().stream().collect(Collectors.toUnmodifiableMap(
                        IcebergInputReader.Column::id, IcebergInputReader.Column::name)).equals(fields)) {
            throw denied();
        }
        access.workflow().limit(input.expiresAt());
        var declaration = decoder.bind(new SchemaTableName(pin.physical().schema(), pin.physical().table()),
                capture.tableUuid(), location.root(), capture.nativeSnapshot(), fields, metadata);
        var evidence = new SelectedTableRead(access.tenant(), access.principal(), access.revision(),
                new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision()),
                pin.physical(), declaration.schemaIdentity().orElseThrow().tableIdentity(),
                snapshot.headRevision(), snapshot.snapshotId(), snapshot.headSha256(), metadata.receipt());
        access.requireLive();
        projection.requireCurrent(access.tenant(), java.util.List.of(catalog));
        return new PlanningCatalog.Selection(declaration, evidence);
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Materialization Native input differs from the confirmed query pin");
    }
}
