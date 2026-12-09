package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.system.IcebergFilesSystemTable;
import org.pangrova.connector.iceberg.system.IcebergHistorySystemTable;
import org.pangrova.connector.iceberg.system.IcebergManifestsSystemTable;
import org.pangrova.connector.iceberg.system.IcebergRefsSystemTable;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.Snapshot;

import java.util.Optional;

/**
 * Resolves Iceberg metadata (system) tables such as {@code snapshots},
 * {@code files}, and {@code history} for a given base table.
 */
final class IcebergSystemTables {

    private IcebergSystemTables() {}

    static boolean snapshotInventory(String name) {
        return "files".equals(name) || "manifests".equals(name);
    }

    /** Resolves metadata once; file inventories use the exact explicitly selected snapshot. */
    static Optional<ConnectorSystemTable> resolve(Table icebergTable, String systemTableName,
            Optional<Long> snapshotId) {
        return switch (systemTableName) {
            case "files" -> {
                var selected = selection(icebergTable, snapshotId);
                yield Optional.of(new IcebergFilesSystemTable(selected.table(), selected.snapshot()));
            }
            case "manifests" -> {
                var selected = selection(icebergTable, snapshotId);
                yield Optional.of(new IcebergManifestsSystemTable(selected.table(), selected.snapshot()));
            }
            case "history" -> Optional.of(new IcebergHistorySystemTable(icebergTable));
            case "refs" -> Optional.of(new IcebergRefsSystemTable(icebergTable));
            default -> Optional.empty();
        };
    }

    private record Selection(Table table, Snapshot snapshot) {}

    private static Selection selection(Table table, Optional<Long> snapshotId) {
        var frozen = IcebergFileReadSelector.frozen(table);
        var snapshot = snapshotId.isPresent() ? frozen.snapshot(snapshotId.orElseThrow()) : frozen.currentSnapshot();
        if (snapshotId.isPresent() && snapshot == null) {
            throw new IllegalArgumentException("Selected Iceberg snapshot is unavailable");
        }
        return new Selection(frozen, snapshot);
    }
}
