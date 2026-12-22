package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.FrozenRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalLanceEvidence;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.ExternalLanceReadQualification;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

/** Reopens only the active immutable external observation, before and after SQL policy binding. */
record ExternalLancePlanning(ExternalLanceReadQualification role, CatalogDescriptor catalog,
        JdbcManagedSourceCatalog source, ExternalRegistrationQuery queries)
        implements ExternalRegistrationReadDiscovery {

    private record Handle(String registration, long version) implements ConnectorTableHandle {}

    private record Split(DataSplit toDataSplit) implements CanonicalConnectorSplit {
        @Override public long estimatedScanRows() {
            return toDataSplit.getFileDetail().getScanPartition().getPhysicalRows();
        }
        @Override public long estimatedScanBytes() {
            return toDataSplit.getFileDetail().getScanPartition().getExactReadReceipts()
                    .getObjects(0).getRevision().getSizeBytes();
        }
    }

    @Override public Optional<ConnectorReadSelection> declaration(ConnectorSession session, SchemaTableName table,
            ConnectorReadDiscovery.SelectCheck check) {
        var inventory = role.inventory();
        var key = inventory.registration().key();
        if (!inventory.deployment().catalog().equals(catalog.name()) || !table.equals(key.table())
                || !key.equals(ExternalRegistrationQuery.sessionKey(catalog, session, table))) {
            return Optional.empty();
        }
        check.require(session, inventory.table());
        var owner = queries.requireReadOwner(catalog, session, key);
        if (source.loadExternal(key).isEmpty()) return Optional.empty();
        requireActive();
        var columns = role.declaration().getReadDeclaration().getFieldsList().stream().map(field ->
                new ConnectorTableMetadata.Column(field.getName(), PangrovaType.valueOf(field.getSqlType()),
                        OptionalInt.of(field.getFieldId()))).toList();
        var metadata = new ConnectorTableReadMetadata(new ConnectorTableMetadata(table,
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of()),
                TableDeclarationEvidence.EXACT);
        owner.run();
        check.require(session, inventory.table());
        long version = inventory.registration().version();
        return Optional.of(new ConnectorReadSelection(new Handle(inventory.registration().registrationId(), version),
                metadata, TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(version),
                ExternalRegistrationReadDiscovery.lanceIdentity(inventory.registrationSha256(), role.closureSha256()),
                Optional.empty(),
                Optional.empty(), Optional.empty()));
    }

    @Override public FrozenRead plan(ConnectorSession session, SchemaTableName table,
            ConnectorReadDiscovery.SelectCheck check, ConnectorReadSelection selection, SplitPlanningBudget budget) {
        budget.check(1);
        if (declaration(session, table, check).filter(selection::equals).isEmpty()) throw denied();
        var data = requireActive();
        budget.check(1);
        check.require(session, role.inventory().table());
        return new FrozenRead(selection, List.of(new Split(data)));
    }

    DataSplit requireActive() {
        var inventory = role.inventory();
        var row = inventory.registration();
        var deployment = new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
        if (!inventory.deployment().equals(deployment) || !"lance".equals(catalog.provider())
                || !inventory.externalRoot().equals(catalog.properties().get("external_read_root"))) {
            throw denied();
        }
        var current = source.externalLanceEvidence().selectActive(new JdbcExternalLanceEvidence.Reference(
                deployment, row.key().tenant(), row.registrationId(), inventory.evidenceSha256()));
        if (!current.registration().sameRegistration(row) || !inventory.objects().equals(current.objects())) {
            throw denied();
        }
        var declaration = new SourceCatalogDeclaration(deployment, catalog.provider(), catalog.properties(),
                catalog.allowedTenants(), catalog.storageContract());
        return role.split(CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance")
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build());
    }

    private static SecurityException denied() {
        return new SecurityException("External Lance read differs from the current signed observation");
    }
}
