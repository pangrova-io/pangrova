package org.pangrova.connector.iceberg.system;

import org.apache.iceberg.Accessor;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.Table;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/** Exposes live data and delete file descriptors from the official snapshot metadata table. */
public final class IcebergFilesSystemTable implements ConnectorSystemTable {
    private static final List<String> COLUMNS = List.of(
            "content", "file_path", "file_format", "record_count", "file_size_in_bytes");

    private final Table table;
    private final Snapshot selected;

    public IcebergFilesSystemTable(Table table) {
        this(table, null);
    }

    /** The connector passes a snapshot from its frozen SDK catalog view. */
    public IcebergFilesSystemTable(Table table, Snapshot selected) {
        this.table = table;
        // Own an SDK snapshot reconstructed from its complete canonical metadata.
        this.selected = selected == null ? null : SnapshotParser.fromJson(SnapshotParser.toJson(selected, false));
    }

    @Override
    public List<String> columns() {
        return COLUMNS;
    }

    @Override
    public List<TypedRow> rows() {
        var snapshot = selected == null ? table.currentSnapshot() : selected;
        if (snapshot == null) return List.of();
        IcebergManifestCompatibility.requireSelected(table, snapshot);
        // A normal data scan attaches each applicable delete to a data task.
        // The SDK FILES metadata view selects live descriptors directly,
        // including shared delete files exactly once according to SDK metadata.
        var metadata = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.FILES);
        var scan = metadata.newScan().useSnapshot(snapshot.snapshotId()).select(COLUMNS);
        var projection = new Projection(scan.schema());
        var result = new ArrayList<TypedRow>();
        try (var tasks = scan.planFiles()) {
            for (var task : tasks) {
                if (!task.isDataTask()) {
                    throw new IllegalStateException("Iceberg FILES metadata requires SDK data tasks");
                }
                try (var rows = task.asDataTask().rows()) {
                    for (var row : rows) result.add(projection.row(row));
                }
            }
        } catch (IOException failure) {
            // Never publish a partial snapshot inventory as a successful lookup.
            throw new UncheckedIOException("Failed to read Iceberg FILES metadata", failure);
        }
        return List.copyOf(result);
    }

    private record Projection(Accessor<StructLike> content, Accessor<StructLike> path,
            Accessor<StructLike> format, Accessor<StructLike> records, Accessor<StructLike> bytes) {
        Projection(Schema schema) {
            this(accessor(schema, "content"), accessor(schema, "file_path"), accessor(schema, "file_format"),
                    accessor(schema, "record_count"), accessor(schema, "file_size_in_bytes"));
        }

        private static Accessor<StructLike> accessor(Schema schema, String name) {
            return schema.accessorForField(schema.findField(name).fieldId());
        }

        TypedRow row(StructLike row) {
            return TypedRow.builder()
                    .putString("content", FileContent.fromId((Integer) content.get(row)).name())
                    .putString("file_path", path.get(row).toString())
                    .putString("file_format", FileFormat.fromString(format.get(row).toString()).name())
                    .putLong("record_count", (Long) records.get(row))
                    .putLong("file_size_in_bytes", (Long) bytes.get(row))
                    .build();
        }
    }
}
