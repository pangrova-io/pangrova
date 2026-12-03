package org.pangrova.connector.iceberg;

import java.util.Optional;

import org.apache.iceberg.HasTableOperations;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergFileTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergManifestTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergPartitionTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergSystemTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;

/** Captured physical authority for every immutable Iceberg metadata selector. */
record IcebergMetadataBase(IcebergTableHandle table, String uuid) {
    IcebergMetadataBase {
        if (uuid == null || uuid.isBlank()) {
            throw new IllegalArgumentException("Iceberg metadata base UUID is required");
        }
    }

    static Optional<IcebergMetadataBase> captured(ConnectorTableHandle handle) {
        if (handle instanceof IcebergSystemTableHandle system) {
            return Optional.of(new IcebergMetadataBase(system.baseTable(), system.tableUuid()));
        }
        if (handle instanceof IcebergManifestTableHandle manifests) {
            return Optional.of(new IcebergMetadataBase(manifests.baseTable(), manifests.tableUuid()));
        }
        if (handle instanceof IcebergFileTableHandle files) {
            return captured(files.manifestSelection());
        }
        if (handle instanceof IcebergPartitionTableHandle partitions) {
            var inputs = partitions.derivedQuery().inputs().stream().map(input ->
                    captured(input.binding().handle()).orElseThrow()).distinct().toList();
            if (inputs.size() != 1 || !inputs.get(0).table().equals(partitions.baseTable())) {
                throw new IllegalStateException("Iceberg metadata partition inputs differ in physical authority");
            }
            return Optional.of(inputs.get(0));
        }
        return Optional.empty();
    }

    TableIdentity requireCurrent(IcebergCatalogTables tables) {
        var observed = tables.resolveTable(table);
        if (!(observed instanceof HasTableOperations operations)) {
            throw new IllegalStateException("Iceberg metadata base requires actual catalog metadata");
        }
        var current = operations.operations().current();
        if (!uuid.equals(current.uuid()) || !table.tableLocation().equals(current.location())) {
            throw new IllegalStateException("Iceberg metadata base physical identity changed");
        }
        // The selected metadata source is already immutable; its captured schema may
        // legitimately predate a later schema evolution of the same physical table.
        return IcebergReadSchema.identity(current, table.schemaJson());
    }
}
