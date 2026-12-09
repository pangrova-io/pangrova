package org.pangrova.connector.iceberg.system;

import java.util.ArrayList;
import java.util.List;

import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.Table;

/**
 * Exposes Iceberg manifest files via {@code table$manifests}.
 *
 * <p>Lists all manifests from the current snapshot with path, length,
 * partition spec ID, added snapshot ID, and added data files count.</p>
 */
public final class IcebergManifestsSystemTable implements ConnectorSystemTable {

    private static final List<String> COLUMNS = List.of(
            "path", "length", "partition_spec_id", "added_snapshot_id", "added_data_files_count");

    private final Table table;
    private final Snapshot selected;

    public IcebergManifestsSystemTable(Table table) {
        this(table, null);
    }

    /** The connector passes a snapshot from its frozen SDK catalog view. */
    public IcebergManifestsSystemTable(Table table, Snapshot selected) {
        this.table = table;
        // Own an SDK snapshot reconstructed from its complete canonical metadata.
        this.selected = selected == null ? null : SnapshotParser.fromJson(SnapshotParser.toJson(selected, false));
    }

    @Override
    public List<String> columns() {
        return List.copyOf(COLUMNS);
    }

    @Override
    public List<TypedRow> rows() {
        Snapshot current = selected == null ? table.currentSnapshot() : selected;
        if (current == null) {
            return List.of();
        }
        List<TypedRow> rows = new ArrayList<>();
        for (ManifestFile manifest : current.allManifests(table.io())) {
            // The SDK MANIFESTS metadata table counts only DATA manifests
            // in added_data_files_count; deletes own a separate counter.
            Integer addedData = manifest.content() == ManifestContent.DATA
                    ? manifest.addedFilesCount() : Integer.valueOf(0);
            TypedRow row = TypedRow.builder()
                    .putString("path", manifest.path())
                    .putLong("length", manifest.length())
                    .putInt("partition_spec_id", manifest.partitionSpecId())
                    .putRaw("added_snapshot_id", manifest.snapshotId())
                    .putRaw("added_data_files_count", addedData)
                    .build();
            rows.add(row);
        }
        return List.copyOf(rows);
    }
}
