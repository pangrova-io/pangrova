package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;

import java.util.Optional;
import java.util.function.Function;

/** Decode the original document using the same format invariants as native table reads. */
public final class LanceManagedDeclarationFormat implements LanceDeclarationFormat {
    @Override
    public SourceTableState declare(String catalog, String tenant, String physicalId, String uri,
            ConnectorTableMetadata table, Function<NativeDatasetSchemaProfile, byte[]> fingerprint) {
        LanceMetadata.requireManagedDeclaration(table);
        var columns = LanceMetadata.createColumns(table);
        var profile = LanceOutputHandle.schemaProfile(uri, table.properties(), columns);
        if (profile != NativeDatasetSchemaProfile.STANDARD && profile != NativeDatasetSchemaProfile.ORDINARY_VECTOR) {
            throw new IllegalArgumentException("Expected an ordinary managed Lance table");
        }
        return LanceCatalogStore.state(new LanceTableHandle(catalog, tenant, table.table(), physicalId,
                uri, columns, table.properties(), fingerprint.apply(profile), 0, 1, 0));
    }

    @Override
    public ConnectorTableMetadata restore(String catalog, SourceTableState original) {
        return LanceReadSelection.declaration(initial(catalog, original));
    }

    @Override
    public SourceTableState project(String catalog, SourceTableState original, long version, long rows) {
        var base = initial(catalog, original);
        if (version < 0 || rows < 0 || version == 0 && rows != 0) {
            throw new IllegalArgumentException("Invalid ordinary Lance head");
        }
        return LanceCatalogStore.state(new LanceTableHandle(base.catalog(), base.tenantId(), base.table(),
                base.tableId(), base.datasetUri(), base.columns(), base.properties(), base.schemaFence(),
                version, Math.addExact(version, 1), rows));
    }

    @Override
    public ConnectorMetadata insert(String catalog, SourceTableState head, Optional<AcceptedSourceSnapshot> parent,
            Optional<ExactObjectRevision> manifest, ConnectorSession session, Runnable revalidate) {
        var table = LanceCatalogStore.decode(head);
        if (!table.catalog().equals(catalog) || parent.isPresent() != manifest.isPresent()
                || parent.filter(snapshot -> !catalog.equals(snapshot.deployment().catalog())).isPresent()
                || (table.version() > 0) != parent.isPresent()) {
            throw new IllegalArgumentException("Missing original managed Lance parent");
        }
        return new LanceManagedInsert(table, session, parent, manifest, revalidate);
    }

    @Override
    public ConnectorMetadata retention(String catalog, SourceTableState head, AcceptedSourceSnapshot snapshot,
            ConnectorSession session, org.pangrova.protocol.catalog.LanceBlobRetention.Controller controller,
            Runnable revalidate) {
        var table = LanceCatalogStore.decode(head);
        if (!table.catalog().equals(catalog) || !table.datasetUri().startsWith("s3://")
                || table.version() <= 0 || table.version() != snapshot.version()
                || !table.tableId().equals(snapshot.tableId()) || !table.datasetUri().equals(snapshot.datasetUri())
                || !LanceManagedBlobDeclaration.declared(table.properties())) {
            throw new IllegalArgumentException("Expiration requires the accepted managed S3 Blob declaration");
        }
        return new LanceRetentionSelection(table, session,
                new org.pangrova.connector.api.metadata.SourceSnapshot(head, snapshot), controller, revalidate);
    }

    private static LanceTableHandle initial(String catalog, SourceTableState original) {
        var table = LanceCatalogStore.decode(original);
        if (!table.catalog().equals(catalog) || table.version() != 0 || table.revision() != 1
                || table.rowCount() != 0) {
            throw new IllegalArgumentException("Lance declaration differs from the original empty table");
        }
        return table;
    }

    @Override
    public ConnectorMetadata events(org.pangrova.connector.api.metadata.table.SchemaTableName name,
            AcceptedSourceSnapshot base, long rows, String store, ConnectorSession session,
            org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl control, Runnable revalidate) {
        return new LanceEventWriter(name, base, rows, store, session, control, revalidate);
    }
}
