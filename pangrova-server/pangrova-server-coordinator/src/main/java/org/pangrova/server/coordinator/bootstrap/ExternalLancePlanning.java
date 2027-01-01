package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection;
import org.pangrova.protocol.catalog.ExternalLanceReadQualification;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.types.enums.PangrovaType;

import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

/** A signed external declaration is scoped to one exact manifest, registration and physical schema. */
record ExternalLancePlanning(ExternalLanceReadQualification role, MetaExternalLanceRead.Selection current) {
    private record Handle(String registration, long version) implements ConnectorTableHandle {}

    DataSplit split() {
        return role.split(CatalogExecutionBindingFactory.from(current.descriptor()));
    }

    Selection declaration() {
        var inventory = role.inventory();
        var row = inventory.registration();
        var scope = current.scope();
        var data = split();
        var observation = role.declaration();
        var columns = observation.getReadDeclaration().getFieldsList().stream().map(field ->
                new ConnectorTableMetadata.Column(field.getName(), PangrovaType.valueOf(field.getSqlType()),
                        OptionalInt.of(field.getFieldId()))).toList();
        var metadata = new ConnectorTableReadMetadata(new ConnectorTableMetadata(row.key().table(),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of()),
                TableDeclarationEvidence.EXACT);
        var identity = new TableIdentity(ConnectorFormat.LANCE.formatName(), row.registrationId(),
                row.datasetUri(), HexFormat.of().formatHex(row.schemaSha256()));
        var schema = new ConnectorReadSchemaIdentity(identity, row.registrationId(), columns,
                FieldIdStability.SELECTED_SOURCE);
        var binding = new ConnectorReadSelection(new Handle(row.registrationId(), row.version()), metadata,
                snapshotEstimates(observation), ReadSnapshotState.SNAPSHOT, OptionalLong.of(row.version()),
                ExternalRegistrationReadDiscovery.lanceIdentity(inventory.registrationSha256(), role.closureSha256()),
                Optional.of(schema), Optional.empty(),
                Optional.of(new PhysicalSourceOwner(inventory.evidenceSha256())));
        String manifestUri = data.getOpaqueLocation() + "/" + role.declaration().getManifestRelativePath();
        var manifest = inventory.objects().stream().filter(item -> item.uri().equals(manifestUri))
                .findFirst().orElseThrow();
        var receipt = new MetadataReceipt(manifest.uri(), ExternalLanceObservation.revision(StorageType.OSS, manifest),
                manifest.sha256());
        return new Selection(binding, new SelectedTableRead(scope.tenant(), scope.principal(),
                scope.authorizationRevision(), inventory.deployment(), inventory.table(), identity, current.revision(),
                row.version(), inventory.evidenceSha256(), receipt));
    }

    /** The already selected ordinary manifest contributes costing estimates only. */
    static TableStatistics snapshotEstimates(LanceExternalManifestObservationResult observation) {
        long rows = observation.getRowCount();
        return observation.hasReadDeclaration() && rows > 0
                ? new TableStatistics(rows, -1) : TableStatistics.UNKNOWN;
    }
}
