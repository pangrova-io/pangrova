package org.pangrova.connector.iceberg;

import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

/** Observe an explicit immutable Iceberg metadata object using the connector's official bounded decoder. */
public final class IcebergExternalTableMetadataFormat implements ExternalTableMetadataFormat {
    @Override
    public ConnectorReadSelection bindFrozenIcebergDeclaration(
            ExternalIcebergReadSnapshot original, MetadataReader reader, Consumer<Optional<TableIdentity>> check)
            throws IOException {
        return IcebergExternalFrozenPlanner.bindDeclaration(original, reader, check);
    }

    @Override
    public FrozenRead planFrozenIcebergRead(ExternalIcebergReadSnapshot original, SourceCatalogDeclaration catalog,
            ConnectorTableHandle selector, String externalRoot, SplitPlanningBudget budget, int maximumFooterBytes,
            FrozenRangeReader reader, Consumer<Optional<TableIdentity>> check) throws IOException {
        if (!(selector instanceof IcebergTableHandle iceberg)) {
            throw new IllegalArgumentException("External Iceberg requires an original data-table selector");
        }
        return IcebergExternalFrozenPlanner.plan(original, catalog, iceberg,
                externalRoot, budget, maximumFooterBytes, reader, check);
    }

    @Override
    public Observation observe(Selection selection, MetadataReader reader) throws IOException {
        var object = selection.read(reader, selection.metadataUri(), selection.maxBytes());
        var metadata = IcebergPublicationMetadata.read(new InMemoryInputFile(object.receipt().uri(), object.bytes()));
        var snapshot = metadata.snapshot(selection.version());
        if (snapshot == null || snapshot.schemaId() == null || metadata.uuid() == null) {
            throw new IllegalArgumentException("The selected Iceberg metadata does not contain the fixed snapshot");
        }
        var schema = metadata.schemasById().get(snapshot.schemaId());
        if (schema == null) {
            throw new IllegalArgumentException("The selected Iceberg snapshot has no captured schema");
        }
        return selection.observed(metadata.location(), Sha256Digests.sha256Hex(SchemaParser.toJson(schema)),
                Optional.of(metadata.uuid()), Long.toString(snapshot.snapshotId()), List.of(object.receipt()));
    }

    @Override
    public void verifyReadClosure(Selection selection, Observation metadata, long sequence,
            Map<String, MetadataReceipt> verifiedRoster, MetadataReader reader) throws IOException {
        selection.requireObservation(metadata);
        var primary = metadata.receipts().get(0);
        if (sequence <= 0 || !primary.equals(verifiedRoster.get(selection.metadataUri()))) {
            throw new IllegalArgumentException("External Iceberg roster differs from the observed metadata");
        }
        var expected = new IcebergRetainedSnapshotClosure.Selection(metadata.tableIdentity().orElseThrow(),
                metadata.tableRoot(), selection.metadataUri(), selection.version(), sequence);
        try (var io = new IcebergExternalClosureFileIO(selection, Map.copyOf(verifiedRoster), reader)) {
            IcebergRetainedSnapshotClosure.verifyExactRoster(expected, io, verifiedRoster.keySet());
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }
}
